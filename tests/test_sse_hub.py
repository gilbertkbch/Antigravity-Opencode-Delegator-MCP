"""Tests for the shared per-daemon SSE hub (v0.4.0 Scope 3)."""

from __future__ import annotations

import asyncio
import contextlib
import time
from collections.abc import AsyncIterator, Callable
from pathlib import Path
from typing import Any

import httpx
import pytest

from agy_opencode_mcp.config import ServerConfig
from agy_opencode_mcp.contract.models import ModelSpec
from agy_opencode_mcp.daemon.credentials import EphemeralCredentials
from agy_opencode_mcp.daemon.http_client import OpenCodeClient
from agy_opencode_mcp.daemon.manager import DaemonManager
from agy_opencode_mcp.stream.hub import (
    HUB_DISCONNECTED_EVENT,
    SSEHub,
)
from agy_opencode_mcp.stream.token_guard import TokenGuard
from agy_opencode_mcp.tools.delegation.turns import TurnRunner, _TurnStream


async def _wait_until(predicate: Callable[[], bool], timeout: float = 2.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        await asyncio.sleep(0.01)
    raise AssertionError("Timed out waiting for condition")


def _make_stream(
    daemon: DaemonManager,
    client: OpenCodeClient,
    *,
    session_id: str = "ses_1",
    repo_root: Path,
) -> _TurnStream:
    runner = TurnRunner(daemon, client)
    return _TurnStream(
        runner,
        session_id=session_id,
        prompt_text=None,
        model=ModelSpec(provider="opencode", id="deepseek-v4.1-flash-free"),
        wall_clock_s=10.0,
        budget_wall_clock_s=10.0,
        repo_root=repo_root,
        guard=TokenGuard(session_id=session_id),
        on_progress=None,
        on_interaction=None,
        initial_since_ts=None,
        daemon_handle=daemon,
    )


class _FakeHub:
    """Minimal hub double for exercising `_TurnStream` hub consumption in isolation."""

    def __init__(self, events: list[dict[str, Any]]) -> None:
        self.events = list(events)
        self.connected_event = asyncio.Event()
        self.subscribed: list[tuple[str, Any]] = []

    async def subscribe(
        self, session_id: str, *, stream_factory: Any = None
    ) -> AsyncIterator[dict[str, Any]]:
        self.subscribed.append((session_id, stream_factory))
        for event in self.events:
            yield event

    @contextlib.asynccontextmanager
    async def subscription(
        self, session_id: str, *, stream_factory: Any = None
    ) -> AsyncIterator[AsyncIterator[dict[str, Any]]]:
        stream = self.subscribe(session_id, stream_factory=stream_factory)
        try:
            yield stream
        finally:
            with contextlib.suppress(Exception):
                await stream.aclose()


@pytest.mark.asyncio
async def test_hub_routes_events_strictly_by_session_and_ignores_sessionless() -> None:
    inbox: asyncio.Queue[dict[str, Any] | None] = asyncio.Queue()

    async def factory() -> AsyncIterator[dict[str, Any]]:
        yield {"type": "server.connected", "data": {}}
        while True:
            event = await inbox.get()
            if event is None:
                return
            yield event

    hub = SSEHub(stream_factory=factory)
    gen_a = hub.subscribe("ses_a")
    gen_b = hub.subscribe("ses_b")
    first_a = asyncio.create_task(gen_a.__anext__())
    first_b = asyncio.create_task(gen_b.__anext__())
    try:
        await asyncio.wait_for(hub.connected_event.wait(), timeout=1.0)
        assert hub.subscriber_count == 2

        await inbox.put(
            {
                "type": "message.part.updated",
                "data": {"part": {"sessionID": "ses_a", "type": "text"}, "delta": "A"},
            }
        )
        await inbox.put(
            {
                "type": "message.part.updated",
                "data": {"part": {"sessionID": "ses_b", "type": "text"}, "delta": "B"},
            }
        )
        # Session-less daemon events must never be dispatched to subscribers.
        await inbox.put({"type": "server.heartbeat", "data": {}})
        await inbox.put({"type": "session.idle", "data": {"sessionID": "ses_b"}})
        await inbox.put({"type": "session.idle", "data": {"sessionID": "ses_a"}})

        evt_a1 = await asyncio.wait_for(first_a, timeout=1.0)
        evt_b1 = await asyncio.wait_for(first_b, timeout=1.0)
        evt_a2 = await asyncio.wait_for(gen_a.__anext__(), timeout=1.0)
        evt_b2 = await asyncio.wait_for(gen_b.__anext__(), timeout=1.0)

        assert evt_a1["data"]["part"]["sessionID"] == "ses_a"
        assert evt_b1["data"]["part"]["sessionID"] == "ses_b"
        assert evt_a2 == {"type": "session.idle", "data": {"sessionID": "ses_a"}}
        assert evt_b2 == {"type": "session.idle", "data": {"sessionID": "ses_b"}}
    finally:
        await gen_a.aclose()
        await gen_b.aclose()
        await hub.close()


@pytest.mark.asyncio
async def test_hub_second_subscriber_connects_immediately_without_one_second_stall(
    tmp_path: Path,
) -> None:
    inbox: asyncio.Queue[dict[str, Any] | None] = asyncio.Queue()

    async def factory() -> AsyncIterator[dict[str, Any]]:
        yield {"type": "server.connected", "data": {}}
        while True:
            event = await inbox.get()
            if event is None:
                return
            yield event

    hub = SSEHub(stream_factory=factory)
    gen_first = hub.subscribe("ses_first")
    first_event = asyncio.create_task(gen_first.__anext__())
    cfg = ServerConfig.from_env(tmp_path)
    mgr = DaemonManager(cfg, EphemeralCredentials(), sse_hub=hub)
    client = OpenCodeClient(mgr)
    try:
        await asyncio.wait_for(hub.connected_event.wait(), timeout=1.0)
        await inbox.put(
            {
                "type": "message.part.updated",
                "data": {"part": {"sessionID": "ses_first", "type": "text"}, "delta": "hi"},
            }
        )
        evt = await asyncio.wait_for(first_event, timeout=1.0)
        assert evt["data"]["part"]["sessionID"] == "ses_first"

        # A second hub-mode turn stream must see the already-set connected_event and return
        # immediately instead of stalling for the legacy 1.0s connect timeout.
        stream = _make_stream(mgr, client, session_id="ses_second", repo_root=tmp_path)
        assert stream._use_hub is True
        assert stream._hub is hub
        started = time.monotonic()
        await stream._await_sse_connected()
        elapsed = time.monotonic() - started
        assert elapsed < 0.25, f"second subscriber stalled {elapsed:.3f}s on hub connect"
        assert hub.connected_event.is_set()
    finally:
        await gen_first.aclose()
        await client.close()
        await hub.close()


@pytest.mark.asyncio
async def test_turn_stream_hub_mode_waits_on_hub_connected_event(tmp_path: Path) -> None:
    async def factory() -> AsyncIterator[dict[str, Any]]:
        if False:  # pragma: no cover - never iterated
            yield {}

    hub = SSEHub(stream_factory=factory)
    cfg = ServerConfig.from_env(tmp_path)
    mgr = DaemonManager(cfg, EphemeralCredentials(), sse_hub=hub)
    client = OpenCodeClient(mgr)
    try:
        stream = _make_stream(mgr, client, session_id="ses_wait", repo_root=tmp_path)
        assert stream._use_hub is True
        waiter = asyncio.create_task(stream._await_sse_connected())
        await asyncio.sleep(0.05)
        assert not waiter.done()
        hub.connected_event.set()
        await asyncio.wait_for(waiter, timeout=0.5)
    finally:
        await client.close()
        await hub.close()


@pytest.mark.asyncio
async def test_hub_drops_oldest_events_when_subscriber_queue_is_full() -> None:
    inbox: asyncio.Queue[dict[str, Any] | None] = asyncio.Queue()

    async def factory() -> AsyncIterator[dict[str, Any]]:
        yield {"type": "server.connected", "data": {}}
        while True:
            event = await inbox.get()
            if event is None:
                return
            yield event

    hub = SSEHub(stream_factory=factory, queue_maxsize=2)
    gen = hub.subscribe("ses_a")
    first = asyncio.create_task(gen.__anext__())
    try:
        await asyncio.wait_for(hub.connected_event.wait(), timeout=1.0)
        for idx in range(1, 5):
            await inbox.put(
                {
                    "type": "message.part.updated",
                    "data": {
                        "part": {"sessionID": "ses_a", "type": "text"},
                        "delta": f"m{idx}",
                    },
                }
            )
        await _wait_until(lambda: hub.dropped_events == 2)
        first_evt = await asyncio.wait_for(first, timeout=1.0)
        second_evt = await asyncio.wait_for(gen.__anext__(), timeout=1.0)
        assert first_evt["data"]["delta"] == "m3"
        assert second_evt["data"]["delta"] == "m4"
        assert hub.dropped_events == 2
    finally:
        await gen.aclose()
        await hub.close()


@pytest.mark.asyncio
async def test_hub_broadcasts_disconnect_sentinel_and_reconnects() -> None:
    reconnect_gate = asyncio.Event()
    inbox: asyncio.Queue[dict[str, Any] | None] = asyncio.Queue()
    calls = 0

    async def factory() -> AsyncIterator[dict[str, Any]]:
        nonlocal calls
        calls += 1
        call = calls
        if call == 1:
            yield {"type": "server.connected", "data": {}}
            return
        await reconnect_gate.wait()
        yield {"type": "server.connected", "data": {}}
        while True:
            event = await inbox.get()
            if event is None:
                return
            yield event

    hub = SSEHub(
        stream_factory=factory, reconnect_initial_s=0.01, reconnect_max_s=0.02
    )
    gen = hub.subscribe("ses_a")
    first = asyncio.create_task(gen.__anext__())
    try:
        evt = await asyncio.wait_for(first, timeout=1.0)
        assert evt["type"] == HUB_DISCONNECTED_EVENT
        # While disconnected (reconnect blocked), connected_event must be cleared.
        assert not hub.connected_event.is_set()
        await _wait_until(lambda: calls >= 2)

        reconnect_gate.set()
        await asyncio.wait_for(hub.connected_event.wait(), timeout=1.0)
        await inbox.put({"type": "session.idle", "data": {"sessionID": "ses_a"}})
        evt2 = await asyncio.wait_for(gen.__anext__(), timeout=1.0)
        assert evt2 == {"type": "session.idle", "data": {"sessionID": "ses_a"}}
        assert hub.connected_event.is_set()
    finally:
        await gen.aclose()
        await hub.close()


@pytest.mark.asyncio
async def test_hub_close_broadcasts_sentinel_clears_subscribers_and_cancels_task() -> None:
    gate = asyncio.Event()

    async def factory() -> AsyncIterator[dict[str, Any]]:
        yield {"type": "server.connected", "data": {}}
        await gate.wait()
        yield {"type": "session.idle", "data": {"sessionID": "ses_a"}}

    hub = SSEHub(stream_factory=factory)
    gen = hub.subscribe("ses_a")
    first = asyncio.create_task(gen.__anext__())
    try:
        await asyncio.wait_for(hub.connected_event.wait(), timeout=1.0)
        assert hub.running
        assert hub.subscriber_count == 1

        await hub.close()
        assert hub.closed is True
        assert hub.subscriber_count == 0
        assert not hub.running
        assert not hub.connected_event.is_set()
        evt = await asyncio.wait_for(first, timeout=1.0)
        assert evt["type"] == HUB_DISCONNECTED_EVENT
    finally:
        await gen.aclose()


@pytest.mark.asyncio
async def test_hub_stops_when_last_subscriber_unsubscribes() -> None:
    gate = asyncio.Event()
    generator_closed = asyncio.Event()
    factory_calls = 0

    async def factory() -> AsyncIterator[dict[str, Any]]:
        nonlocal factory_calls
        factory_calls += 1
        try:
            yield {"type": "server.connected", "data": {}}
            await gate.wait()
            yield {"type": "session.idle", "data": {"sessionID": "ses_a"}}
        finally:
            generator_closed.set()

    hub = SSEHub(stream_factory=factory, reconnect_initial_s=0.01, reconnect_max_s=0.01)
    gen = hub.subscribe("ses_a")
    first = asyncio.create_task(gen.__anext__())
    try:
        await asyncio.wait_for(hub.connected_event.wait(), timeout=1.0)
        assert factory_calls == 1
        assert hub.running

        first.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await first
        await _wait_until(lambda: not hub.running)
        assert hub.subscriber_count == 0
        assert generator_closed.is_set()
        assert not hub.connected_event.is_set()
        assert factory_calls == 1  # idle hub never reconnects
    finally:
        await hub.close()


@pytest.mark.asyncio
async def test_hub_unsubscribe_delivers_sentinel_and_stops_idle_hub() -> None:
    gate = asyncio.Event()

    async def factory() -> AsyncIterator[dict[str, Any]]:
        yield {"type": "server.connected", "data": {}}
        await gate.wait()
        yield {"type": "session.idle", "data": {"sessionID": "ses_a"}}

    hub = SSEHub(stream_factory=factory)
    gen = hub.subscribe("ses_a")
    first = asyncio.create_task(gen.__anext__())
    try:
        await asyncio.wait_for(hub.connected_event.wait(), timeout=1.0)
        await hub.unsubscribe("ses_a")
        assert hub.subscriber_count == 0
        assert not hub.running
        evt = await asyncio.wait_for(first, timeout=1.0)
        assert evt["type"] == HUB_DISCONNECTED_EVENT
    finally:
        await gen.aclose()
        await hub.close()


@pytest.mark.asyncio
async def test_daemon_manager_stop_closes_hub_without_deadlock(tmp_path: Path) -> None:
    cfg = ServerConfig.from_env(tmp_path)
    mgr = DaemonManager(cfg)
    hub = mgr.sse_hub
    gate = asyncio.Event()

    async def factory() -> AsyncIterator[dict[str, Any]]:
        yield {"type": "server.connected", "data": {}}
        await gate.wait()
        yield {"type": "session.idle", "data": {"sessionID": "ses_a"}}

    gen = hub.subscribe("ses_a", stream_factory=factory)
    first = asyncio.create_task(gen.__anext__())
    try:
        await asyncio.wait_for(hub.connected_event.wait(), timeout=1.0)
        # A hub SSE stream must not hold an active-turn reference on the daemon.
        assert mgr.active_turns == 0
        assert mgr.paused_turns == 0

        await asyncio.wait_for(mgr.stop(), timeout=2.0)
        assert hub.closed is True
        assert hub.subscriber_count == 0
        assert not hub.running
        assert not hub.connected_event.is_set()
        evt = await asyncio.wait_for(first, timeout=1.0)
        assert evt["type"] == HUB_DISCONNECTED_EVENT
        assert mgr.active_turns == 0
    finally:
        await gen.aclose()
        await hub.close()


@pytest.mark.asyncio
async def test_turn_stream_consumes_hub_events_with_disconnect_and_reconnect(
    tmp_path: Path,
) -> None:
    events = [
        {"type": "server.connected", "data": {}},
        {"type": HUB_DISCONNECTED_EVENT},
        {"type": "server.connected", "data": {}},
        {
            "type": "message.part.updated",
            "data": {"part": {"sessionID": "ses_1", "type": "text"}, "delta": "hello"},
        },
        {"type": "session.idle", "data": {"sessionID": "ses_1"}},
    ]
    hub = _FakeHub(events)
    cfg = ServerConfig.from_env(tmp_path)
    mgr = DaemonManager(cfg, EphemeralCredentials(), sse_hub=hub)
    client = OpenCodeClient(mgr)
    try:
        stream = _make_stream(mgr, client, session_id="ses_1", repo_root=tmp_path)
        assert stream._use_hub is True
        await stream._consume_hub_events()
        assert hub.subscribed and hub.subscribed[0][0] == "ses_1"
        assert callable(hub.subscribed[0][1])
        assert stream._stream_done.is_set()
        assert stream._sse_ended.is_set()
        assert stream._connected.is_set()
        assert stream._guard.is_idle
        assert "hello" in stream._guard.build_summary(artifact_path="x").summary
    finally:
        await client.close()


@pytest.mark.asyncio
async def test_turn_stream_resolve_hub_falls_back_to_legacy_paths(tmp_path: Path) -> None:
    async def factory() -> AsyncIterator[dict[str, Any]]:
        if False:  # pragma: no cover
            yield {}

    hub = SSEHub(stream_factory=factory)
    cfg = ServerConfig.from_env(tmp_path)
    mgr = DaemonManager(cfg, EphemeralCredentials(), sse_hub=hub)

    # 1. Injected transport (tests / MockTransport) keeps the legacy per-turn SSE path.
    mock_client = OpenCodeClient(mgr, transport=httpx.MockTransport(lambda _req: httpx.Response(200)))
    stream_mock = _make_stream(mgr, mock_client, session_id="ses_mock", repo_root=tmp_path)
    assert stream_mock._resolve_hub() is None
    assert stream_mock._use_hub is False
    await mock_client.close()

    # 2. Instance-patched stream_events keeps the legacy per-turn SSE path.
    real_client = OpenCodeClient(mgr)

    async def patched_stream_events(directory: Path | None = None) -> AsyncIterator[dict[str, Any]]:
        if False:  # pragma: no cover
            yield {}

    real_client.stream_events = patched_stream_events  # type: ignore[method-assign]
    stream_patched = _make_stream(mgr, real_client, session_id="ses_patch", repo_root=tmp_path)
    assert stream_patched._resolve_hub() is None
    assert stream_patched._use_hub is False
    await real_client.close()


@pytest.mark.asyncio
async def test_turn_stream_hub_completion_unsubscribes_and_stops_idle_hub(
    tmp_path: Path,
) -> None:
    inbox: asyncio.Queue[dict[str, Any] | None] = asyncio.Queue()

    async def factory() -> AsyncIterator[dict[str, Any]]:
        yield {"type": "server.connected", "data": {}}
        while True:
            event = await inbox.get()
            if event is None:
                return
            yield event

    hub = SSEHub(stream_factory=factory)
    cfg = ServerConfig.from_env(tmp_path)
    mgr = DaemonManager(cfg, EphemeralCredentials(), sse_hub=hub)
    client = OpenCodeClient(mgr)
    try:
        stream = _make_stream(mgr, client, session_id="ses_done", repo_root=tmp_path)
        assert stream._use_hub is True
        run_task = asyncio.create_task(stream.run())
        await _wait_until(lambda: hub.subscriber_count == 1)
        await asyncio.wait_for(hub.connected_event.wait(), timeout=1.0)

        await inbox.put(
            {
                "type": "message.part.updated",
                "data": {"part": {"sessionID": "ses_done", "type": "text"}, "delta": "finished"},
            }
        )
        await inbox.put({"type": "session.idle", "data": {"sessionID": "ses_done"}})

        outcome = await asyncio.wait_for(run_task, timeout=3.0)
        assert outcome.pending_interaction is None
        assert outcome.timed_out is False
        assert stream._guard.is_idle

        # Deterministic subscription cleanup: idle completion closes the hub subscription and
        # stops the hub once no subscribers remain.
        await _wait_until(lambda: hub.subscriber_count == 0 and not hub.running)
        assert hub.subscriber_count == 0
        assert hub.running is False
        assert not hub.connected_event.is_set()
        assert hub.subscribed_sessions() == []
    finally:
        await inbox.put(None)
        await client.close()
        await hub.close()


@pytest.mark.asyncio
async def test_hub_register_preserves_injected_stream_factory() -> None:
    gate = asyncio.Event()

    async def hub_factory() -> AsyncIterator[dict[str, Any]]:
        yield {"type": "server.connected", "data": {}}
        await gate.wait()

    async def subscriber_factory() -> AsyncIterator[dict[str, Any]]:
        if False:  # pragma: no cover - must never be used
            yield {}

    hub = SSEHub(stream_factory=hub_factory)
    gen = hub.subscribe("ses_a", stream_factory=subscriber_factory)
    first = asyncio.create_task(gen.__anext__())
    try:
        await asyncio.wait_for(hub.connected_event.wait(), timeout=1.0)
        assert hub.stream_factory is hub_factory
        assert hub.stream_factory is not subscriber_factory
    finally:
        gate.set()
        first.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await first
        await gen.aclose()
        await hub.close()
