"""Tests for the time-gated soft-deadline wrap-up governor."""

from __future__ import annotations

import asyncio
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from agy_opencode_mcp.contract.models import LimitsSpec, ModelSpec, TargetFiles, VerificationSpec
from agy_opencode_mcp.stream.token_guard import TokenGuard
from agy_opencode_mcp.tools.delegation.turns import BudgetPolicy, TurnRunner
from test_pipeline_and_server import _init_repo, _wire_service

SID = "ses_12345678"
MODEL = ModelSpec(provider="opencode", id="deepseek-v4.1-flash-free", variant="high")


class _FakeDaemon:
    def has_exited(self) -> bool:
        return False


class _FakeClient:
    """Hand-written async fake matching the subset of OpenCodeClient TurnRunner uses."""

    def __init__(self) -> None:
        self.queues: list[asyncio.Queue[dict[str, Any] | None]] = []
        self.prompts: list[dict[str, Any]] = []
        self.aborts: list[str] = []
        self.messages: list[dict[str, Any]] = []
        self.messages_fn: Callable[[], list[dict[str, Any]]] | None = None
        self.session_meta: dict[str, Any] = {}
        self.sse_broken = False
        self.prompt_responses: list[dict[str, Any]] = []

    async def stream_events(self, directory: Path | None = None):  # type: ignore[no-untyped-def]
        q: asyncio.Queue[dict[str, Any] | None] = asyncio.Queue()
        self.queues.append(q)
        if self.sse_broken:
            raise RuntimeError("SSE down")
        q.put_nowait({"type": "server.connected", "data": {}})
        while True:
            event = await q.get()
            if event is None:
                return
            yield event

    async def send_prompt(self, session_id: str, text: str, **kwargs: Any) -> dict[str, Any]:
        self.prompts.append({"session_id": session_id, "text": text, **kwargs})
        if self.prompt_responses:
            return self.prompt_responses.pop(0)
        return {"id": "msg_u", "type": "user", "time": {"created": int(time.time() * 1000)}}

    async def switch_model(self, session_id: str, **kwargs: Any) -> dict[str, Any]:
        return {"id": session_id}

    async def abort_session(self, session_id: str, directory: Path | None = None) -> bool:
        self.aborts.append(session_id)
        for q in list(self.queues):
            q.put_nowait(
                {
                    "type": "session.execution.interrupted",
                    "data": {"sessionID": session_id, "message": "aborted"},
                }
            )
        return True

    async def get_session(self, session_id: str, **kwargs: Any) -> dict[str, Any]:
        return self.session_meta

    async def get_messages(self, session_id: str, **kwargs: Any) -> list[dict[str, Any]]:
        if self.messages_fn is not None:
            return self.messages_fn()
        return list(self.messages)

    async def list_permissions(self, session_id: str, **kwargs: Any) -> list[dict[str, Any]]:
        return []

    async def list_forms(self, session_id: str, **kwargs: Any) -> list[dict[str, Any]]:
        return []

    def push(self, event: dict[str, Any], *, queue_index: int = -1) -> None:
        self.queues[queue_index].put_nowait(event)


def _tiny_policy(**overrides: Any) -> BudgetPolicy:
    values: dict[str, Any] = {
        "enabled": True,
        "soft_deadline_fraction": 0.75,
        "wrapup_reserve_s": 0.05,
        "min_wall_clock_s": 0.0,
        "interrupt_settle_s": 0.05,
    }
    values.update(overrides)
    return BudgetPolicy(**values)


def _runner(client: _FakeClient, policy: BudgetPolicy | None, **overrides: Any) -> TurnRunner:
    intervals: dict[str, Any] = {
        "heartbeat_interval_s": 0.05,
        "fallback_poll_interval_s": 5.0,
        "broken_sse_poll_interval_s": 0.02,
    }
    intervals.update(overrides)
    return TurnRunner(_FakeDaemon(), client, budget_policy=policy, **intervals)  # type: ignore[arg-type]


async def _wait_for_queues(client: _FakeClient, count: int, *, timeout: float = 1.5) -> None:
    deadline = time.monotonic() + timeout
    while len(client.queues) < count:
        assert time.monotonic() < deadline, "timed out waiting for SSE subscription"
        await asyncio.sleep(0.005)


def test_budget_policy_reserve_window_s_examples() -> None:
    policy = BudgetPolicy()
    assert policy.reserve_window_s(1200) == pytest.approx(240.0)
    assert policy.reserve_window_s(300) == pytest.approx(75.0)
    assert policy.reserve_window_s(59) == 0.0
    assert BudgetPolicy(enabled=False).reserve_window_s(1200) == 0.0


@pytest.mark.asyncio
async def test_time_triggered_wrapup_aborts_once_and_completes(tmp_path: Path) -> None:
    client = _FakeClient()
    base = int(time.time() * 1000) - 50_000
    client.prompt_responses = [
        {"type": "user", "time": {"created": base}},
        {"type": "user", "time": {"created": base + 5_000}},
    ]
    guard = TokenGuard(session_id=SID)
    progress: list[tuple[float, str]] = []

    async def on_progress(step: float, msg: str) -> None:
        progress.append((step, msg))

    runner = _runner(client, _tiny_policy())
    task = asyncio.create_task(
        runner.run_streamed(
            session_id=SID,
            prompt_text="WORK",
            model=MODEL,
            wall_clock_s=1.2,
            repo_root=tmp_path,
            guard=guard,
            on_progress=on_progress,
        )
    )
    await _wait_for_queues(client, 2, timeout=1.5)
    client.push({"type": "session.idle", "data": {"sessionID": SID}})
    outcome = await asyncio.wait_for(task, timeout=2.0)

    assert outcome.timed_out is False
    assert outcome.wrapped_up is True
    assert outcome.wrapup_at_s is not None and outcome.wrapup_at_s > 0
    assert outcome.since_ts == base
    assert len(client.aborts) == 1
    assert len(client.prompts) == 2
    assert client.prompts[1]["session_id"] == SID
    assert client.prompts[1]["text"].startswith("BUDGET REACHED")
    assert client.prompts[1]["variant"] == "high"
    assert guard.is_interrupted is False
    assert guard.error_message is None
    assert any("[wrap-up] soft deadline reached at" in msg for _, msg in progress)


@pytest.mark.asyncio
async def test_wrapup_that_never_idles_times_out_with_wrapped_up(tmp_path: Path) -> None:
    client = _FakeClient()
    guard = TokenGuard(session_id=SID)
    runner = _runner(client, _tiny_policy())
    outcome = await asyncio.wait_for(
        runner.run_streamed(
            session_id=SID,
            prompt_text="WORK",
            model=MODEL,
            wall_clock_s=1.0,
            repo_root=tmp_path,
            guard=guard,
            on_progress=None,
        ),
        timeout=2.5,
    )

    assert outcome.timed_out is True
    assert outcome.wrapped_up is True
    assert outcome.wrapup_at_s is not None and outcome.wrapup_at_s > 0
    assert len(client.prompts) == 2
    assert len(client.aborts) == 2


@pytest.mark.asyncio
async def test_tool_events_during_wrapup_do_not_retrigger_abort(tmp_path: Path) -> None:
    client = _FakeClient()
    guard = TokenGuard(session_id=SID)
    runner = _runner(client, _tiny_policy())
    task = asyncio.create_task(
        runner.run_streamed(
            session_id=SID,
            prompt_text="WORK",
            model=MODEL,
            wall_clock_s=1.2,
            repo_root=tmp_path,
            guard=guard,
            on_progress=None,
        )
    )
    await _wait_for_queues(client, 2, timeout=1.5)
    assert len(client.aborts) == 1
    for idx in range(3):
        client.push(
            {
                "type": "message.part.updated",
                "data": {
                    "sessionID": SID,
                    "part": {
                        "type": "tool",
                        "tool": "bash",
                        "callID": f"call_{idx}",
                        "state": {"input": {"command": "echo hi"}},
                    },
                },
            }
        )
    await asyncio.sleep(0.05)
    assert len(client.aborts) == 1
    outcome = await asyncio.wait_for(task, timeout=2.5)
    assert outcome.timed_out is True
    assert outcome.wrapped_up is True
    assert len(client.aborts) == 2


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "policy",
    [None, BudgetPolicy(enabled=False, min_wall_clock_s=0.0, wrapup_reserve_s=0.05)],
)
async def test_policy_disabled_plain_timeout(tmp_path: Path, policy: BudgetPolicy | None) -> None:
    client = _FakeClient()
    guard = TokenGuard(session_id=SID)
    runner = _runner(client, policy)
    outcome = await asyncio.wait_for(
        runner.run_streamed(
            session_id=SID,
            prompt_text="WORK",
            model=MODEL,
            wall_clock_s=0.4,
            budget_wall_clock_s=0.4,
            repo_root=tmp_path,
            guard=guard,
            on_progress=None,
        ),
        timeout=2.0,
    )

    assert outcome.timed_out is True
    assert outcome.wrapped_up is False
    assert outcome.wrapup_at_s is None
    assert len(client.prompts) == 1
    assert len(client.aborts) == 1


@pytest.mark.asyncio
async def test_fallback_poll_after_wrapup_ignores_pre_wrapup_error(tmp_path: Path) -> None:
    client = _FakeClient()
    client.sse_broken = True
    now_ms = int(time.time() * 1000)
    client.prompt_responses = [{"type": "user", "time": {"created": now_ms - 20_000}}]

    errored_msg = {
        "id": "msg_err",
        "type": "assistant",
        "time": {"created": now_ms - 10_000},
        "error": "aborted",
        "content": [{"type": "text", "text": "interrupted"}],
    }
    idle_msg = {"id": "msg_idle", "type": "idle", "time": {"created": now_ms + 100_000}}
    client.messages_fn = lambda: [] if not client.aborts else [errored_msg, idle_msg]

    guard = TokenGuard(session_id=SID)
    runner = _runner(client, _tiny_policy())
    outcome = await asyncio.wait_for(
        runner.run_streamed(
            session_id=SID,
            prompt_text="WORK",
            model=MODEL,
            wall_clock_s=1.2,
            repo_root=tmp_path,
            guard=guard,
            on_progress=None,
        ),
        timeout=2.5,
    )

    assert outcome.timed_out is False
    assert outcome.wrapped_up is True
    assert outcome.since_ts == now_ms - 20_000
    assert guard.error_message is None
    assert guard.is_interrupted is False
    assert len(client.aborts) == 1
    assert len(client.prompts) == 2


@pytest.mark.asyncio
async def test_resume_guard_already_wrapped_does_not_wrap_again(tmp_path: Path) -> None:
    client = _FakeClient()
    since = int(time.time() * 1000) - 5_000
    guard = TokenGuard(session_id=SID)
    guard.begin_wrapup(wrapup_at_s=42.0, since_ts_ms=int(time.time() * 1000))
    runner = _runner(client, _tiny_policy())
    task = asyncio.create_task(
        runner.run_streamed(
            session_id=SID,
            prompt_text=None,
            model=MODEL,
            wall_clock_s=0.5,
            budget_wall_clock_s=1000.0,
            repo_root=tmp_path,
            guard=guard,
            on_progress=None,
            initial_since_ts=since,
        )
    )
    await _wait_for_queues(client, 1, timeout=1.0)
    client.push({"type": "session.idle", "data": {"sessionID": SID}})
    outcome = await asyncio.wait_for(task, timeout=2.0)

    assert outcome.timed_out is False
    assert outcome.wrapped_up is True
    assert outcome.wrapup_at_s == 42.0
    assert outcome.since_ts == since
    assert len(client.aborts) == 0
    assert len(client.prompts) == 0


@pytest.mark.asyncio
async def test_resume_inside_reserve_wraps_up_immediately(tmp_path: Path) -> None:
    client = _FakeClient()
    since = int(time.time() * 1000) - 5_000
    guard = TokenGuard(session_id=SID)
    runner = _runner(client, _tiny_policy())
    task = asyncio.create_task(
        runner.run_streamed(
            session_id=SID,
            prompt_text=None,
            model=MODEL,
            wall_clock_s=0.6,
            budget_wall_clock_s=1000.0,
            repo_root=tmp_path,
            guard=guard,
            on_progress=None,
            initial_since_ts=since,
        )
    )
    await _wait_for_queues(client, 2, timeout=1.5)
    assert len(client.prompts) == 1
    assert client.prompts[0]["session_id"] == SID
    assert client.prompts[0]["text"].startswith("BUDGET REACHED")
    client.push({"type": "session.idle", "data": {"sessionID": SID}})
    outcome = await asyncio.wait_for(task, timeout=2.0)

    assert outcome.timed_out is False
    assert outcome.wrapped_up is True
    assert outcome.wrapup_at_s is not None and outcome.wrapup_at_s > 900
    assert outcome.since_ts == since
    assert len(client.aborts) == 1


def test_build_summary_puts_post_wrapup_text_first_and_caps() -> None:
    guard = TokenGuard(session_id=SID, max_output_chars=120)
    guard.begin_wrapup(wrapup_at_s=60.0, since_ts_ms=2000)
    messages = [
        {
            "type": "assistant",
            "time": {"created": 1000},
            "tokens": {"input": 10},
            "content": [{"type": "text", "text": "EARLY " * 50}],
        },
        {
            "type": "assistant",
            "time": {"created": 2000},
            "tokens": {"input": 5},
            "content": [{"type": "text", "text": "WRAPUP SYNTHESIS"}],
        },
        {
            "type": "assistant",
            "time": {"created": 2500},
            "tokens": {"input": 7},
            "content": [{"type": "text", "text": "MORE WRAPUP"}],
        },
    ]
    capture = guard.build_summary(messages=messages, since_ts=500)
    assert capture.summary.startswith("WRAPUP SYNTHESIS\n\nMORE WRAPUP")
    assert len(capture.summary) <= 120
    assert capture.token_usage.input == 22


def test_build_summary_chunk_fallback_prefers_post_wrapup_chunks() -> None:
    guard = TokenGuard(session_id=SID, max_output_chars=120)
    guard._assistant_chunks.append("EARLY CHUNKS " * 30)
    guard.begin_wrapup(wrapup_at_s=60.0, since_ts_ms=2000)
    guard._assistant_chunks.append("WRAPUP TEXT")
    capture = guard.build_summary(since_ts=0)
    assert capture.summary.startswith("WRAPUP TEXT")
    assert len(capture.summary) <= 120


@pytest.mark.asyncio
async def test_external_interrupted_event_still_marks_interrupted(tmp_path: Path) -> None:
    client = _FakeClient()
    guard = TokenGuard(session_id=SID)
    runner = _runner(client, None)
    task = asyncio.create_task(
        runner.run_streamed(
            session_id=SID,
            prompt_text="WORK",
            model=MODEL,
            wall_clock_s=1.0,
            repo_root=tmp_path,
            guard=guard,
            on_progress=None,
        )
    )
    await _wait_for_queues(client, 1, timeout=1.0)
    client.push({"type": "session.execution.interrupted", "data": {"sessionID": SID}})
    outcome = await asyncio.wait_for(task, timeout=1.5)

    assert outcome.timed_out is False
    assert outcome.wrapped_up is False
    assert guard.is_interrupted is True
    assert len(client.aborts) == 0


@pytest.mark.asyncio
async def test_service_build_turn_wraps_up_and_returns_partial(tmp_path: Path) -> None:
    _init_repo(tmp_path)
    svc, backend = _wire_service(tmp_path)
    svc._turn_runner.budget_policy = _tiny_policy()
    svc._turn_runner.heartbeat_interval_s = 0.05
    svc._turn_runner.fallback_poll_interval_s = 30.0

    subscription = {"count": 0}

    async def gov_stream(directory: Path | None = None):  # type: ignore[no-untyped-def]
        subscription["count"] += 1
        if subscription["count"] == 1:
            yield {"type": "server.connected", "data": {}}
            await asyncio.sleep(5.0)
            return
        yield {"type": "server.connected", "data": {}}
        await asyncio.sleep(0.05)
        yield {"type": "session.idle", "data": {"sessionID": "ses_12345678"}}

    svc.client.stream_events = gov_stream  # type: ignore[method-assign]

    limits = LimitsSpec.model_construct(max_output_chars=5000, wall_clock_s=1.0)  # type: ignore[arg-type]
    res, err = await svc.delegate_build(
        objective="Update VALUE in app.py to 2 so test_app.py passes.",
        target_files=TargetFiles(modify=["app.py"], read_only=["test_app.py"]),
        verification=VerificationSpec(command="python test_app.py"),
        limits=limits,
        directory=str(tmp_path),
    )

    assert res.status == "partial"
    assert err is True
    assert res.telemetry.wrapup is True
    assert res.verification_results.exit_code == 0
    assert "Soft deadline reached" in res.summary
    assert len(backend.prompt_bodies) == 2
    assert backend.prompt_bodies[1]["text"].startswith("BUDGET REACHED")
    await svc.client.close()
