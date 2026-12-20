"""Unit tests for persistent delegator toggling and live MCP tool updates."""

from __future__ import annotations

import asyncio
import json
import time
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from agy_opencode_mcp.config import ServerConfig
from agy_opencode_mcp.daemon.manager import DaemonInfo, DaemonManager
from agy_opencode_mcp.server import create_server
from agy_opencode_mcp.state import (
    DelegatorState,
    cleanup_orphan_pid,
    read_delegator_enabled,
    read_pid_file,
    write_delegator_enabled,
    write_pid_file,
)

@pytest.fixture(autouse=True)
def _isolate_delegation_state(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Keep every test isolated from the user's real global state file."""
    monkeypatch.setenv("DELEGATION_STATE_FILE", str(tmp_path / "state" / "agy-opencode-state.json"))
    monkeypatch.setenv("DELEGATION_RUNTIME_DIR", str(tmp_path / "runtime"))
    monkeypatch.delenv("DELEGATION_DELEGATOR_STATE_FILE", raising=False)
    monkeypatch.delenv("OPENCODE_DELEGATOR_STATE_FILE", raising=False)
    monkeypatch.delenv("DELEGATION_PID_DIR", raising=False)


DELEGATION_TOOLS = {
    "delegate_build",
    "delegate_discover",
    "opencode_list_models",
    "opencode_reply_interaction",
    "opencode_worktree_control",
    "delegate_spawn",
    "delegate_status",
    "delegate_await",
    "delegate_abort",
}

EXPECTED_TOOL_META: dict[str, dict[str, Any]] = {
    "delegate_build": {
        "title": "Delegate Scoped Build/Fix/Refactor Work Order",
        "description": (
            "Execute a scoped work order in a persistent OpenCode session with pre/post git Scope Guard, "
            "live streaming Token Guard, independent verification, and automatic markdown archival. "
            "Pass `session_id` to continue an existing OpenCode session (scope is re-authorized every turn). "
            "`isolation='auto'` (default) uses the shared tree for a lone build and transparently upgrades "
            "to an isolated per-lane Git worktree when another build is active; `isolation='shared'` fails "
            "fast with `status='lease_conflict'` on overlapping file leases."
        ),
        "annotations": (False, True, False, True),
    },
    "delegate_discover": {
        "title": "Delegate Read-Only Codebase Discovery",
        "description": (
            "Offload read-only codebase exploration into an isolated OpenCode session without polluting "
            "the main context. Post-execution Scope Guard asserts zero working-tree changes."
        ),
        "annotations": (True, False, False, True),
    },
    "opencode_list_models": {
        "title": "List OpenCode Models",
        "description": "Enumerate available OpenCode models and providers from the running daemon.",
        "annotations": (True, False, True, False),
    },
    "opencode_reply_interaction": {
        "title": "Reply to OpenCode Interaction and Resume Turn",
        "description": (
            "Submit a user's reply (or cancellation) to a pending OpenCode permission or form interaction "
            "surfaced via `status: 'needs_input'`, then resume streaming, Scope Guard, verification, and archival. "
            "Works for both synchronous turns and background swarm workers; set `wait=True` to block until "
            "the resumed worker finishes or pauses again."
        ),
        "annotations": (False, True, False, True),
    },
    "opencode_worktree_control": {
        "title": "Manage OpenCode Worktree Lanes",
        "description": (
            "Inspect and integrate per-lane Git worktrees created for isolated parallel builds: "
            "'list' managed lanes, 'diff' a lane against the main HEAD, 'merge' a lane "
            "(`strategy='merge'|'squash'|'cherry-pick'`; dirty lane edits are auto-committed first), "
            "or 'cleanup' a lane and its `agy-oc/<lane_id>` branch (`force=True` for dirty or unmerged lanes)."
        ),
        "annotations": (False, True, False, False),
    },
    "delegate_spawn": {
        "title": "Spawn Background OpenCode Worker",
        "description": (
            "Launch a non-blocking background OpenCode worker (`mode='build'` or `'discover'`) and return "
            "its `worker_id` immediately. Build workers default to `isolation='worktree'` (pass "
            "`isolation='auto'` or `'shared'` to opt out); `isolation`, `base_ref`, and `worktree_id` are "
            "rejected for discover. Optional `parent_session_id` links the new session via OpenCode "
            "`parentID` only when the parent shares the worker's working tree; `name` labels the worker. "
            "Track it with `delegate_status`, wait with `delegate_await`, and stop it with `delegate_abort`."
        ),
        "annotations": (False, True, False, True),
    },
    "delegate_status": {
        "title": "Inspect Swarm Worker Status",
        "description": (
            "Return a non-blocking snapshot of background workers (`state`, `session_id`, `directory`, "
            "`isolation`, `latest_breadcrumb`, `elapsed_s`, `pending_interaction`, `result`), optionally "
            "filtered by `worker_ids`, `mode`, or `directory`."
        ),
        "annotations": (True, False, True, False),
    },
    "delegate_await": {
        "title": "Await Swarm Workers",
        "description": (
            "Block until the listed background workers satisfy `mode='any'` or `mode='all'` (default), or "
            "`timeout_s` (default 600s) elapses, emitting ~30s progress heartbeats. Any worker entering "
            "`needs_input` satisfies the wait immediately in both modes so you can answer via "
            "`opencode_reply_interaction`."
        ),
        "annotations": (True, False, True, False),
    },
    "delegate_abort": {
        "title": "Abort Background OpenCode Worker",
        "description": (
            "Cancel a background worker by `worker_id`, abort its OpenCode session, and release its file "
            "lease and daemon references. Safe to call on an already-finished worker (`aborted=false`)."
        ),
        "annotations": (False, True, True, True),
    },
}


class _FakeSession:
    def __init__(self) -> None:
        self.notifications = 0

    async def send_tool_list_changed(self) -> None:
        self.notifications += 1


def _fake_context(session: _FakeSession) -> Any:
    return SimpleNamespace(session=session)


async def _tool_names(server: Any) -> list[str]:
    return [tool.name for tool in await server.list_tools()]


async def _wait_until(predicate: Any, timeout: float = 3.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if await predicate():
            return
        await asyncio.sleep(0.05)
    raise AssertionError("Timed out waiting for condition")


def test_state_defaults_corrupt_fallback_and_atomic_roundtrip(tmp_path: Path) -> None:
    state_file = tmp_path / ".opencode-delegator-state.json"
    assert read_delegator_enabled(state_file) is True
    assert DelegatorState.from_file(state_file).enabled is True

    write_delegator_enabled(state_file, False)
    assert read_delegator_enabled(state_file) is False
    assert json.loads(state_file.read_text(encoding="utf-8")) == {"enabled": False}
    assert list(tmp_path.glob("*.tmp")) == []

    write_delegator_enabled(state_file, True)
    assert read_delegator_enabled(state_file) is True
    assert DelegatorState.from_file(state_file).enabled is True

    state_file.write_text("not-json", encoding="utf-8")
    assert read_delegator_enabled(state_file) is True
    state_file.write_text(json.dumps({"enabled": "false"}), encoding="utf-8")
    assert read_delegator_enabled(state_file) is False


def test_shared_pid_helpers_roundtrip_and_cleanup(tmp_path: Path) -> None:
    pid_file = tmp_path / ".opencode-serve.pid"
    write_pid_file(pid_file, 43210)
    assert read_pid_file(pid_file) == 43210

    terminated: list[int] = []
    cleanup_orphan_pid(pid_file, terminate_fn=terminated.append)
    assert terminated == [43210]
    assert not pid_file.exists()

    pid_file.write_text("bad-pid", encoding="utf-8")
    cleanup_orphan_pid(pid_file, terminate_fn=terminated.append)
    assert terminated == [43210]
    assert not pid_file.exists()

    cfg = ServerConfig.from_env(tmp_path)
    mgr = DaemonManager(cfg)
    mgr._write_pid_file(2468)
    assert read_pid_file(cfg.pid_file) == 2468
    mgr._remove_pid_file()
    assert not cfg.pid_file.exists()


@pytest.mark.asyncio
async def test_create_server_defaults_enabled_and_has_expected_tool_order(tmp_path: Path) -> None:
    cfg = ServerConfig.from_env(tmp_path)
    assert read_delegator_enabled(cfg.state_file) is True
    server = create_server(cfg)
    assert server.delegator_enabled is True
    assert await _tool_names(server) == [
        "delegate_build",
        "delegate_discover",
        "opencode_list_models",
        "opencode_server_control",
        "opencode_reply_interaction",
        "opencode_worktree_control",
        "delegate_spawn",
        "delegate_status",
        "delegate_await",
        "delegate_abort",
    ]


@pytest.mark.asyncio
async def test_persisted_disabled_startup_registers_only_control_and_status_never_spawns(
    tmp_path: Path,
) -> None:
    cfg = ServerConfig.from_env(tmp_path)
    write_delegator_enabled(cfg.state_file, False)
    server = create_server(cfg)
    assert server.delegator_enabled is False
    assert await _tool_names(server) == ["opencode_server_control"]

    async with server._lowlevel_server.lifespan(server._lowlevel_server) as app:  # type: ignore[attr-defined]
        ensure_calls: list[Any] = []

        async def fail_ensure(*args: Any, **kwargs: Any) -> DaemonInfo:
            ensure_calls.append((args, kwargs))
            raise AssertionError("status must not auto-spawn while the delegator is disabled")

        app.daemon.ensure_running = fail_ensure  # type: ignore[method-assign]
        res = await server.call_tool("opencode_server_control", {"action": "status"})
        assert res.is_error is False  # type: ignore[union-attr]
        payload = res.structured_content  # type: ignore[union-attr]
        assert payload["delegator_enabled"] is False
        assert payload["daemon"]["state"] == "stopped"
        assert ensure_calls == []


@pytest.mark.asyncio
async def test_status_preserves_auto_serve_when_enabled(tmp_path: Path) -> None:
    cfg = ServerConfig.from_env(tmp_path)
    server = create_server(cfg)
    async with server._lowlevel_server.lifespan(server._lowlevel_server) as app:  # type: ignore[attr-defined]
        ensure_calls: list[Any] = []
        ready = DaemonInfo("ready", 777, 55555, "127.0.0.1", str(tmp_path), 0.5, 0, "2.5.0")

        async def fake_ensure(directory: Path | None = None, *, verify_health: bool = True) -> DaemonInfo:
            ensure_calls.append(directory)
            return ready

        app.daemon.ensure_running = fake_ensure  # type: ignore[method-assign]
        app.daemon.info = lambda: ready if ensure_calls else DaemonInfo(  # type: ignore[method-assign]
            "stopped", None, None, "127.0.0.1", None, 0.0, 0
        )
        res = await server.call_tool("opencode_server_control", {"action": "status"})
        assert res.is_error is False  # type: ignore[union-attr]
        payload = res.structured_content  # type: ignore[union-attr]
        assert payload["delegator_enabled"] is True
        assert payload["daemon"]["state"] == "ready"
        assert ensure_calls == [None]


@pytest.mark.asyncio
async def test_enable_disable_tools_persist_state_stop_daemon_and_notify(tmp_path: Path) -> None:
    cfg = ServerConfig.from_env(tmp_path)
    write_delegator_enabled(cfg.state_file, False)
    server = create_server(cfg)
    fake_session = _FakeSession()
    ctx = _fake_context(fake_session)

    async with server._lowlevel_server.lifespan(server._lowlevel_server) as app:  # type: ignore[attr-defined]
        stop_calls: list[bool] = []

        async def fake_stop_all() -> None:
            stop_calls.append(True)

        async def fake_ensure(directory: Path | None = None, *, verify_health: bool = True) -> DaemonInfo:
            return DaemonInfo("ready", 1, 5555, "127.0.0.1", str(tmp_path), 0.1, 0, "2.5.0")

        app.daemon.stop_all = fake_stop_all  # type: ignore[method-assign]
        app.daemon.ensure_running = fake_ensure  # type: ignore[method-assign]

        enable_res = await server.call_tool("opencode_server_control", {"action": "enable"}, ctx)
        assert enable_res.is_error is False  # type: ignore[union-attr]
        enable_payload = enable_res.structured_content  # type: ignore[union-attr]
        assert enable_payload["message"] == "Opencode delegate has been successfully turned on."
        assert enable_payload["delegator_enabled"] is True
        assert read_delegator_enabled(cfg.state_file) is True
        assert set(await _tool_names(server)) == DELEGATION_TOOLS | {"opencode_server_control"}
        assert fake_session.notifications == 1

        tools_by_name = {tool.name: tool for tool in await server.list_tools()}
        for name, expected in EXPECTED_TOOL_META.items():
            tool = tools_by_name[name]
            assert tool.title == expected["title"]
            assert tool.description == expected["description"]
            ann = tool.annotations
            assert ann is not None
            assert (
                ann.read_only_hint,
                ann.destructive_hint,
                ann.idempotent_hint,
                ann.open_world_hint,
            ) == expected["annotations"]

        # Default scope is session: hides tools and stops this process's pool without writing the state file.
        disable_res = await server.call_tool("opencode_server_control", {"action": "disable"}, ctx)
        assert disable_res.is_error is False  # type: ignore[union-attr]
        disable_payload = disable_res.structured_content  # type: ignore[union-attr]
        assert disable_payload["message"] == "Opencode delegate has been successfully turned off."
        assert disable_payload["delegator_enabled"] is False
        assert read_delegator_enabled(cfg.state_file) is True
        assert await _tool_names(server) == ["opencode_server_control"]
        assert fake_session.notifications == 2
        assert len(stop_calls) == 1

        # Status must report the effective session state and must not re-enable tools.
        status_res = await server.call_tool("opencode_server_control", {"action": "status"}, ctx)
        assert status_res.is_error is False  # type: ignore[union-attr]
        assert status_res.structured_content["delegator_enabled"] is False  # type: ignore[union-attr]
        assert await _tool_names(server) == ["opencode_server_control"]
        assert fake_session.notifications == 2

        # Global disable persists the toggle for sibling MCP processes.
        enable_again = await server.call_tool("opencode_server_control", {"action": "enable"}, ctx)
        assert enable_again.structured_content["delegator_enabled"] is True  # type: ignore[union-attr]
        assert set(await _tool_names(server)) == DELEGATION_TOOLS | {"opencode_server_control"}
        global_disable = await server.call_tool(
            "opencode_server_control", {"action": "disable", "scope": "global"}, ctx
        )
        assert global_disable.is_error is False  # type: ignore[union-attr]
        assert global_disable.structured_content["delegator_enabled"] is False  # type: ignore[union-attr]
        assert read_delegator_enabled(cfg.state_file) is False
        assert await _tool_names(server) == ["opencode_server_control"]
        assert len(stop_calls) == 2

        # Disabling again ignores already-absent tools and remains successful.
        disable_again = await server.call_tool("opencode_server_control", {"action": "disable"}, ctx)
        assert disable_again.is_error is False  # type: ignore[union-attr]
        assert disable_again.structured_content["delegator_enabled"] is False  # type: ignore[union-attr]
        assert await _tool_names(server) == ["opencode_server_control"]
        assert len(stop_calls) == 3


@pytest.mark.asyncio
async def test_lifespan_watcher_syncs_external_state_and_cancels_cleanly(tmp_path: Path) -> None:
    cfg = ServerConfig.from_env(tmp_path)
    server = create_server(cfg)
    fake_session = _FakeSession()

    async with server._lowlevel_server.lifespan(server._lowlevel_server) as app:  # type: ignore[attr-defined]
        stop_calls: list[bool] = []

        async def fake_stop_all() -> None:
            stop_calls.append(True)

        async def fake_ensure(directory: Path | None = None, *, verify_health: bool = True) -> DaemonInfo:
            return DaemonInfo("ready", 1, 5555, "127.0.0.1", str(tmp_path), 0.1, 0, "2.5.0")

        app.daemon.stop_all = fake_stop_all  # type: ignore[method-assign]
        app.daemon.ensure_running = fake_ensure  # type: ignore[method-assign]

        # Calling status with a context registers the active session for notifications.
        await server.call_tool(
            "opencode_server_control",
            {"action": "status"},
            _fake_context(fake_session),
        )
        assert fake_session.notifications == 0

        write_delegator_enabled(cfg.state_file, False)
        await _wait_until(lambda: _names_equal(server, ["opencode_server_control"]))
        assert server.delegator_enabled is False
        assert len(stop_calls) == 1
        assert fake_session.notifications == 1

        write_delegator_enabled(cfg.state_file, True)
        await _wait_until(lambda: _names_equal(server, list(DELEGATION_TOOLS) + ["opencode_server_control"]))
        assert server.delegator_enabled is True
        assert set(await _tool_names(server)) == DELEGATION_TOOLS | {"opencode_server_control"}
        assert fake_session.notifications == 2

    # Exiting lifespan cancels and clears the background watcher task.
    assert server._state_watcher_task is None


async def _names_equal(server: Any, expected: list[str]) -> bool:
    return set(await _tool_names(server)) == set(expected)


@pytest.mark.asyncio
async def test_stdio_runner_advertises_tools_list_changed(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    cfg = ServerConfig.from_env(tmp_path)
    server = create_server(cfg)
    captured: dict[str, Any] = {}

    @asynccontextmanager
    async def fake_stdio_server() -> Any:
        yield (object(), object())

    async def fake_run(
        read_stream: Any,
        write_stream: Any,
        initialization_options: Any,
        *,
        raise_exceptions: bool = False,
    ) -> None:
        captured["read"] = read_stream
        captured["write"] = write_stream
        captured["options"] = initialization_options

    monkeypatch.setattr("agy_opencode_mcp.server.stdio_server", fake_stdio_server)
    monkeypatch.setattr(server._lowlevel_server, "run", fake_run)  # type: ignore[attr-defined]

    await server.run_stdio_async()  # type: ignore[attr-defined]
    options = captured["options"]
    assert options.capabilities.tools is not None
    assert options.capabilities.tools.list_changed is True


@pytest.mark.asyncio
async def test_status_after_session_disable_does_not_auto_spawn(tmp_path: Path) -> None:
    cfg = ServerConfig.from_env(tmp_path)
    server = create_server(cfg)
    async with server._lowlevel_server.lifespan(server._lowlevel_server) as app:  # type: ignore[attr-defined]
        ensure_calls: list[Any] = []

        async def fake_ensure(*args: Any, **kwargs: Any) -> DaemonInfo:
            ensure_calls.append((args, kwargs))
            raise AssertionError("status must not auto-spawn after a session-scoped disable")

        async def fake_stop_all() -> None:
            return None

        async def fake_wait(
            timeout_s: float | None = None, *, poll_interval_s: float = 0.05
        ) -> bool:
            return True

        app.daemon.ensure_running = fake_ensure  # type: ignore[method-assign]
        app.daemon.stop_all = fake_stop_all  # type: ignore[method-assign]
        app.daemon.wait_until_idle = fake_wait  # type: ignore[method-assign]

        disable_res = await server.call_tool("opencode_server_control", {"action": "disable"})
        assert disable_res.is_error is False  # type: ignore[union-attr]
        assert disable_res.structured_content["delegator_enabled"] is False  # type: ignore[union-attr]

        status_res = await server.call_tool("opencode_server_control", {"action": "status"})
        assert status_res.is_error is False  # type: ignore[union-attr]
        payload = status_res.structured_content  # type: ignore[union-attr]
        assert payload["delegator_enabled"] is False
        assert payload["daemon"]["state"] == "stopped"
        assert ensure_calls == []
        # Session-scoped disable must not persist, so the shared state file still says enabled.
        assert read_delegator_enabled(cfg.state_file) is True


@pytest.mark.asyncio
async def test_abort_and_status_stay_responsive_while_disable_drain_is_pending(
    tmp_path: Path,
) -> None:
    cfg = ServerConfig.from_env(tmp_path)
    server = create_server(cfg)
    async with server._lowlevel_server.lifespan(server._lowlevel_server) as app:  # type: ignore[attr-defined]
        drain_started = asyncio.Event()
        release_drain = asyncio.Event()
        stop_calls: list[bool] = []

        async def slow_wait(
            timeout_s: float | None = None, *, poll_interval_s: float = 0.05
        ) -> bool:
            drain_started.set()
            await release_drain.wait()
            return True

        async def fake_stop_all() -> None:
            stop_calls.append(True)

        abort_calls: list[tuple[str, Any]] = []

        async def fake_abort(session_id: str, *, directory: Any = None) -> bool:
            abort_calls.append((session_id, directory))
            return True

        app.daemon.wait_until_idle = slow_wait  # type: ignore[method-assign]
        app.daemon.stop_all = fake_stop_all  # type: ignore[method-assign]
        app.service.client.abort_session = fake_abort  # type: ignore[method-assign]

        disable_task = asyncio.create_task(
            server.call_tool("opencode_server_control", {"action": "disable"})
        )
        await drain_started.wait()
        assert not disable_task.done()

        status_res = await asyncio.wait_for(
            server.call_tool("opencode_server_control", {"action": "status"}),
            timeout=1.0,
        )
        assert status_res.is_error is False  # type: ignore[union-attr]
        assert status_res.structured_content["delegator_enabled"] is False  # type: ignore[union-attr]

        abort_res = await asyncio.wait_for(
            server.call_tool(
                "opencode_server_control",
                {"action": "abort", "session_id": "ses_abc12345"},
            ),
            timeout=1.0,
        )
        assert abort_res.is_error is False  # type: ignore[union-attr]
        assert abort_res.structured_content["aborted"] is True  # type: ignore[union-attr]
        assert abort_calls == [("ses_abc12345", None)]
        assert not disable_task.done()
        assert stop_calls == []

        release_drain.set()
        disable_res = await asyncio.wait_for(disable_task, timeout=1.0)
        assert disable_res.is_error is False  # type: ignore[union-attr]
        assert disable_res.structured_content["delegator_enabled"] is False  # type: ignore[union-attr]
        assert stop_calls == [True]


@pytest.mark.asyncio
async def test_lifespan_runs_periodic_idle_eviction_when_ttl_enabled(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("DELEGATION_DAEMON_IDLE_TTL_S", "1")
    cfg = ServerConfig.from_env(tmp_path)
    server = create_server(cfg)
    async with server._lowlevel_server.lifespan(server._lowlevel_server) as app:  # type: ignore[attr-defined]
        assert server._idle_evict_task is not None
        evicted: list[bool] = []

        async def fake_evict(
            *, force: bool = False, max_evictions: int | None = None
        ) -> int:
            evicted.append(True)
            return 0

        app.daemon.evict_idle = fake_evict  # type: ignore[method-assign]
        deadline = time.monotonic() + 2.5
        while time.monotonic() < deadline and not evicted:
            await asyncio.sleep(0.05)
        assert evicted
    assert server._idle_evict_task is None

    off_dir = tmp_path / "off"
    off_dir.mkdir()
    monkeypatch.setenv("DELEGATION_DAEMON_IDLE_TTL_S", "0")
    cfg_off = ServerConfig.from_env(off_dir)
    server_off = create_server(cfg_off)
    async with server_off._lowlevel_server.lifespan(server_off._lowlevel_server):  # type: ignore[attr-defined]
        assert server_off._idle_evict_task is None
