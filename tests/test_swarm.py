"""Tests for Scope 3 in-session background swarm workers (`delegate_spawn` and friends)."""

from __future__ import annotations

import asyncio
import dataclasses
import json
import os
import subprocess
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

import httpx
import pytest

from agy_opencode_mcp.config import ServerConfig
from agy_opencode_mcp.contract.models import (
    PendingInteraction,
    TargetFiles,
    VerificationSpec,
)
from agy_opencode_mcp.contract.validate import (
    ValidatedBuildOrder,
    ValidatedDiscoverOrder,
    ValidationError,
)
from agy_opencode_mcp.daemon.credentials import EphemeralCredentials
from agy_opencode_mcp.daemon.http_client import OpenCodeClient
from agy_opencode_mcp.daemon.manager import DaemonInfo, DaemonManager
from agy_opencode_mcp.server import create_server
from agy_opencode_mcp.tools.delegation import DelegationService
from agy_opencode_mcp.tools.delegation.swarm import (
    WORKER_RECORD_CAP,
    WorkerRecord,
)
from agy_opencode_mcp.tools.delegation.turns import StreamOutcome
from agy_opencode_mcp.util.git import WORKTREES_DIR_NAME
from agy_opencode_mcp.util.locks import FileLeaseRegistry


def _init_repo(repo: Path) -> None:
    subprocess.run(["git", "init"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.email", "t@e.com"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.name", "T"], cwd=repo, check=True, capture_output=True)
    (repo / "app.py").write_text("VALUE = 1\n", encoding="utf-8")
    (repo / "other.py").write_text("OTHER = 1\n", encoding="utf-8")
    (repo / "test_app.py").write_text("from app import VALUE\nassert VALUE == 2\n", encoding="utf-8")
    subprocess.run(["git", "add", "."], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "init"], cwd=repo, check=True, capture_output=True)


async def _wait_for(predicate: Callable[[], bool], timeout: float = 5.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        await asyncio.sleep(0.01)
    raise AssertionError("Timed out waiting for condition")


class _Backend:
    """Simulated OpenCode daemon for swarm tests (supports parentID and interaction replies)."""

    def __init__(self, repo: Path) -> None:
        self.repo = repo
        self.session_counter = 0
        self.sessions: dict[str, dict[str, Any]] = {}
        self.create_bodies: list[dict[str, Any]] = []
        self.prompt_sessions: list[str] = []
        self.reply_paths: list[str] = []
        self.aborted_sessions: list[str] = []
        self.prompt_hook: Callable[[str, dict[str, Any]], None] | None = None

    def handler(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path
        method = request.method
        if path == "/api/info":
            return httpx.Response(200, json={"version": "2.5.0"})
        if path == "/api/model":
            return httpx.Response(
                200,
                json={
                    "data": [
                        {
                            "id": "deepseek-v4.1-flash-free",
                            "modelID": "deepseek-v4.1-flash-free",
                            "providerID": "opencode",
                            "free": True,
                            "variants": [{"id": "low"}, {"id": "high"}],
                        }
                    ]
                },
            )
        if path == "/api/session" and method == "POST":
            body = json.loads(request.content.decode("utf-8"))
            self.create_bodies.append(body)
            self.session_counter += 1
            sid = f"ses_{self.session_counter:08d}"
            self.sessions[sid] = {
                "id": sid,
                "location": {"directory": body["location"]["directory"]},
                "permissions": body.get("permissions"),
                "parentID": body.get("parentID"),
                "tokens": {"input": 10, "output": 5},
                "cost": 0.0,
            }
            return httpx.Response(200, json={"data": self.sessions[sid]})
        if path.startswith("/api/session/"):
            parts = path[len("/api/session/") :].split("/")
            sid = parts[0]
            session = self.sessions.get(sid)
            if len(parts) == 1 and method == "GET":
                if session is None:
                    return httpx.Response(404, json={"message": "not found"})
                return httpx.Response(200, json={"data": session})
            if len(parts) == 2 and parts[1] == "model" and method == "POST":
                return httpx.Response(200, json={"data": session or {"id": sid}})
            if len(parts) == 2 and parts[1] == "prompt" and method == "POST":
                self.prompt_sessions.append(sid)
                if session is not None and self.prompt_hook is not None:
                    self.prompt_hook(sid, session)
                return httpx.Response(
                    200,
                    json={"data": {"id": "msg_u1", "type": "user", "time": {"created": 1000}}},
                )
            if len(parts) == 2 and parts[1] == "message" and method == "GET":
                return httpx.Response(
                    200,
                    json={
                        "data": [
                            {
                                "id": "msg_u1",
                                "type": "user",
                                "time": {"created": 1000},
                                "payload": {"text": "prompt"},
                            },
                            {
                                "id": "msg_a1",
                                "type": "assistant",
                                "time": {"created": 1001},
                                "tokens": {"input": 10, "output": 5},
                                "content": [{"type": "text", "text": "Done."}],
                            },
                            {"id": "msg_i1", "type": "idle", "time": {"created": 1002}},
                        ]
                    },
                )
            if len(parts) == 4 and parts[1] in {"permission", "form"} and parts[3] == "reply" and method == "POST":
                self.reply_paths.append(path)
                return httpx.Response(200, json={"data": True})
            if len(parts) == 2 and parts[1] in {"interrupt", "abort"} and method == "POST":
                self.aborted_sessions.append(sid)
                return httpx.Response(200, json={"data": True})
            if len(parts) == 2 and parts[1] in {"permission", "form"} and method == "GET":
                return httpx.Response(200, json={"data": []})
        if path == "/api/event":
            events: list[dict[str, Any]] = [{"type": "server.connected", "data": {}}]
            for sid in list(self.sessions):
                events.append({"type": "session.idle", "data": {"sessionID": sid}})
            sse = "".join(f"data: {json.dumps(evt)}\n\n" for evt in events).encode("utf-8")
            return httpx.Response(200, content=sse, headers={"Content-Type": "text/event-stream"})
        return httpx.Response(404, json={"message": f"Unknown route {path}"})


def _wire(
    tmp_path: Path, *, cfg: ServerConfig | None = None
) -> tuple[DelegationService, _Backend, DaemonManager]:
    cfg = cfg or ServerConfig.from_env(tmp_path)
    creds = EphemeralCredentials()
    creds.set_password("pw_demo")
    daemon = DaemonManager(cfg, creds)
    daemon._port = 51234

    async def fake_ensure(directory: Path | None = None, *, verify_health: bool = True) -> DaemonInfo:
        return DaemonInfo("ready", 111, 51234, "127.0.0.1", str(directory or tmp_path), 1.0, 0, "2.5.0")

    daemon.ensure_running = fake_ensure  # type: ignore[method-assign]
    backend = _Backend(tmp_path)
    client = OpenCodeClient(daemon, transport=httpx.MockTransport(backend.handler))
    return DelegationService(cfg, daemon, client), backend, daemon


def _build_kwargs(repo: Path, **overrides: Any) -> dict[str, Any]:
    kwargs: dict[str, Any] = {
        "objective": "Update other.py safely in a background worker.",
        "mode": "build",
        "target_files": TargetFiles(modify=["other.py"]),
        "verification": VerificationSpec(command='python -c "pass"'),
        "directory": str(repo),
    }
    kwargs.update(overrides)
    return kwargs


def _discover_kwargs(repo: Path, **overrides: Any) -> dict[str, Any]:
    kwargs: dict[str, Any] = {
        "objective": "Inspect app.py read-only in the background.",
        "mode": "discover",
        "read_only": ["app.py"],
        "directory": str(repo),
    }
    kwargs.update(overrides)
    return kwargs


def _done_outcome() -> StreamOutcome:
    return StreamOutcome(timed_out=False, since_ts=1000)


def _pause_outcome(session_id: str, request_id: str) -> StreamOutcome:
    return StreamOutcome(
        timed_out=False,
        since_ts=1000,
        pending_interaction=PendingInteraction(
            kind="permission",
            request_id=request_id,
            session_id=session_id,
            title=f"Allow {request_id}?",
        ),
    )


@pytest.mark.asyncio
async def test_spawn_build_defaults_to_worktree_isolation(tmp_path: Path) -> None:
    _init_repo(tmp_path)
    svc, backend, daemon = _wire(tmp_path)

    async def fake_stream(**kwargs: Any) -> StreamOutcome:
        return _done_outcome()

    svc._turn_runner.run_streamed = fake_stream  # type: ignore[method-assign]
    try:
        record = await svc.swarm.spawn(
            **_build_kwargs(tmp_path, target_files=TargetFiles(modify=["app.py"]))
        )
        assert isinstance(record.order, ValidatedBuildOrder)
        assert record.order.isolation == "worktree"
        assert record.isolation == "worktree"
        assert record.worktree_id is not None
        assert record.worktree_id == record.order.worktree_id
        info = svc.swarm.info(record)
        assert info.isolation == "worktree"
        assert info.worktree_path is not None
        assert WORKTREES_DIR_NAME in info.worktree_path
        assert info.branch_name == f"agy-oc/{record.worktree_id}"

        await _wait_for(lambda: record.state == "completed")
        assert record.result is not None
        assert record.result.status == "completed"
        assert record.result.isolation == "worktree"
        assert record.result.worktree_path == info.worktree_path
        assert record.result.branch_name == info.branch_name
        # Session was created against the worker's worktree directory.
        created_dir = Path(backend.create_bodies[-1]["location"]["directory"]).resolve()
        assert created_dir == Path(info.worktree_path or "").resolve()
        assert FileLeaseRegistry(tmp_path).list_leases() == ()
    finally:
        await svc.swarm.abort_all()
        await svc.client.close()


@pytest.mark.asyncio
async def test_spawn_discover_rejects_isolation_fields_and_defaults_none(tmp_path: Path) -> None:
    _init_repo(tmp_path)
    svc, backend, daemon = _wire(tmp_path)

    async def fake_stream(**kwargs: Any) -> StreamOutcome:
        return _done_outcome()

    svc._turn_runner.run_streamed = fake_stream  # type: ignore[method-assign]
    try:
        for bad in ({"isolation": "shared"}, {"base_ref": "HEAD"}, {"worktree_id": "lane-x"}):
            with pytest.raises(ValidationError):
                await svc.swarm.spawn(**_discover_kwargs(tmp_path, **bad))
        assert backend.create_bodies == []

        record = await svc.swarm.spawn(**_discover_kwargs(tmp_path))
        assert isinstance(record.order, ValidatedDiscoverOrder)
        assert record.isolation is None
        info = svc.swarm.info(record)
        assert info.mode == "discover"
        assert info.isolation is None
        assert info.worktree_id is None
        await _wait_for(lambda: record.state == "completed")
    finally:
        await svc.swarm.abort_all()
        await svc.client.close()


@pytest.mark.asyncio
async def test_spawn_rejects_duplicate_active_session_id(tmp_path: Path) -> None:
    _init_repo(tmp_path)
    svc, backend, daemon = _wire(tmp_path)
    gate = asyncio.Event()

    async def fake_stream(**kwargs: Any) -> StreamOutcome:
        await gate.wait()
        return _done_outcome()

    svc._turn_runner.run_streamed = fake_stream  # type: ignore[method-assign]
    existing = await svc.client.create_session(title="existing", directory=tmp_path)
    session_id = existing["id"]
    try:
        first = await svc.swarm.spawn(**_discover_kwargs(tmp_path, session_id=session_id))
        await _wait_for(lambda: first.state == "running")
        with pytest.raises(ValidationError, match="already active"):
            await svc.swarm.spawn(**_discover_kwargs(tmp_path, session_id=session_id))
        assert len(svc.swarm.records()) == 1
    finally:
        gate.set()
        await svc.swarm.abort_all()
        await svc.client.close()


@pytest.mark.asyncio
async def test_spawn_queues_when_concurrency_cap_saturated(tmp_path: Path) -> None:
    _init_repo(tmp_path)
    cfg = dataclasses.replace(ServerConfig.from_env(tmp_path), max_concurrent_workers=1)
    svc, backend, daemon = _wire(tmp_path, cfg=cfg)
    gate = asyncio.Event()
    started: list[str] = []

    async def fake_stream(**kwargs: Any) -> StreamOutcome:
        started.append(kwargs["session_id"])
        if len(started) == 1:
            await gate.wait()
        return _done_outcome()

    svc._turn_runner.run_streamed = fake_stream  # type: ignore[method-assign]
    try:
        first = await svc.swarm.spawn(**_discover_kwargs(tmp_path))
        await _wait_for(lambda: first.state == "running")
        second = await svc.swarm.spawn(
            **_discover_kwargs(tmp_path, objective="Second queued discovery worker.")
        )
        assert second.state == "queued"
        await asyncio.sleep(0.05)
        assert second.state == "queued"
        snapshot = svc.swarm.status(worker_ids=[first.worker_id, second.worker_id])
        assert snapshot.max_concurrent_workers == 1
        assert snapshot.active_count == 2

        gate.set()
        await _wait_for(lambda: first.state == "completed" and second.state == "completed")
        assert first.finished_at is not None and second.started_at is not None
        assert second.started_at >= first.finished_at
    finally:
        gate.set()
        await svc.swarm.abort_all()
        await svc.client.close()


@pytest.mark.asyncio
async def test_await_all_wakes_immediately_when_one_worker_needs_input(tmp_path: Path) -> None:
    _init_repo(tmp_path)
    svc, backend, daemon = _wire(tmp_path)
    release_blocked = asyncio.Event()
    claimed_pause = False

    async def fake_stream(**kwargs: Any) -> StreamOutcome:
        nonlocal claimed_pause
        sid = kwargs["session_id"]
        if not claimed_pause:
            claimed_pause = True
            return _pause_outcome(sid, "perm_1")
        await release_blocked.wait()
        return _done_outcome()

    svc._turn_runner.run_streamed = fake_stream  # type: ignore[method-assign]
    try:
        w1 = await svc.swarm.spawn(**_discover_kwargs(tmp_path, objective="First background discovery worker."))
        w2 = await svc.swarm.spawn(**_discover_kwargs(tmp_path, objective="Second background discovery worker."))
        started = time.monotonic()
        result = await asyncio.wait_for(
            svc.swarm.await_workers([w1.worker_id, w2.worker_id], mode="all", timeout_s=5.0),
            timeout=3.0,
        )
        elapsed = time.monotonic() - started
        assert result.mode == "all"
        assert result.satisfied is True
        assert result.timed_out is False
        assert elapsed < 2.0, f"delegate_await(mode='all') stalled {elapsed:.2f}s on needs_input"
        states = {info.worker_id: info.state for info in result.workers}
        assert "needs_input" in states.values()
    finally:
        release_blocked.set()
        await svc.swarm.abort_all()
        await svc.client.close()


@pytest.mark.asyncio
async def test_background_worker_second_needs_input_stays_off_service_paused_turns(
    tmp_path: Path,
) -> None:
    _init_repo(tmp_path)
    svc, backend, daemon = _wire(tmp_path)
    calls: dict[str, int] = {}

    async def fake_stream(**kwargs: Any) -> StreamOutcome:
        sid = kwargs["session_id"]
        calls[sid] = calls.get(sid, 0) + 1
        if calls[sid] == 1:
            return _pause_outcome(sid, "perm_1")
        if calls[sid] == 2:
            return _pause_outcome(sid, "perm_2")
        return _done_outcome()

    svc._turn_runner.run_streamed = fake_stream  # type: ignore[method-assign]
    try:
        record = await svc.swarm.spawn(**_build_kwargs(tmp_path, isolation="shared"))
        await _wait_for(lambda: record.state == "needs_input")
        assert record.paused is not None
        assert record.pending_interaction is not None
        assert record.pending_interaction.request_id == "perm_1"
        session_id = record.session_id
        assert session_id is not None
        assert svc._paused_turns == {}
        assert daemon.paused_turns == 1
        registry = FileLeaseRegistry(tmp_path)
        assert len(registry.list_leases()) == 1

        reply1, err1 = await svc.reply_interaction(
            session_id=session_id,
            interaction_kind="permission",
            request_id="perm_1",
            decision="once",
        )
        assert not err1
        assert reply1["status"] == "replied"
        assert reply1["worker_id"] == record.worker_id
        assert reply1["worker_state"] == "running"
        assert session_id not in svc._paused_turns

        await _wait_for(
            lambda: record.state == "needs_input"
            and record.pending_interaction is not None
            and record.pending_interaction.request_id == "perm_2"
        )
        # The second pause must live on the worker record, never on service._paused_turns.
        assert svc._paused_turns == {}
        assert record.paused is not None
        assert record.paused.pending_interaction.request_id == "perm_2"
        assert daemon.paused_turns == 1
        assert len(registry.list_leases()) == 1
        assert len(backend.reply_paths) == 1

        payload, is_err = await svc.reply_interaction(
            session_id=session_id,
            interaction_kind="permission",
            request_id="perm_2",
            decision="once",
            wait=True,
        )
        assert not is_err
        assert payload["status"] == "completed"
        assert record.state == "completed"
        assert record.result is not None and record.result.status == "completed"
        assert record.pending_interaction is None
        assert record.paused is None
        assert svc._paused_turns == {}
        assert daemon.paused_turns == 0
        assert daemon.active_turns == 0
        assert registry.list_leases() == ()
        assert len(backend.reply_paths) == 2
    finally:
        await svc.swarm.abort_all()
        await svc.client.close()


@pytest.mark.asyncio
async def test_abort_releases_lease_and_paused_ref_and_terminal_abort_is_noop(
    tmp_path: Path,
) -> None:
    _init_repo(tmp_path)
    svc, backend, daemon = _wire(tmp_path)

    async def fake_stream(**kwargs: Any) -> StreamOutcome:
        return _pause_outcome(kwargs["session_id"], "perm_1")

    svc._turn_runner.run_streamed = fake_stream  # type: ignore[method-assign]
    try:
        record = await svc.swarm.spawn(**_build_kwargs(tmp_path, isolation="shared"))
        await _wait_for(lambda: record.state == "needs_input")
        registry = FileLeaseRegistry(tmp_path)
        assert len(registry.list_leases()) == 1
        assert daemon.paused_turns == 1

        result = await svc.swarm.abort(record.worker_id, reason="test")
        assert result.aborted is True
        assert result.state == "aborted"
        assert "test" in result.message
        assert record.state == "aborted"
        assert record.paused is None
        assert record.pending_interaction is None
        assert record.result is not None and record.result.status == "aborted"
        assert registry.list_leases() == ()
        assert daemon.paused_turns == 0
        assert svc._paused_turns == {}
        assert record.session_id in backend.aborted_sessions

        again = await svc.swarm.abort(record.worker_id)
        assert again.aborted is False
        assert again.state == "aborted"
    finally:
        await svc.swarm.abort_all()
        await svc.client.close()


@pytest.mark.asyncio
async def test_abort_all_is_reversible_while_shutdown_blocks_spawn(tmp_path: Path) -> None:
    _init_repo(tmp_path)
    svc, backend, daemon = _wire(tmp_path)
    gate = asyncio.Event()

    async def fake_stream(**kwargs: Any) -> StreamOutcome:
        await gate.wait()
        return _done_outcome()

    svc._turn_runner.run_streamed = fake_stream  # type: ignore[method-assign]
    try:
        first = await svc.swarm.spawn(**_discover_kwargs(tmp_path))
        await _wait_for(lambda: first.state == "running")

        count = await svc.swarm.abort_all(reason="delegator disabled")
        assert count == 1
        assert svc.swarm.shutting_down is False
        assert first.state == "aborted"

        second = await svc.swarm.spawn(
            **_discover_kwargs(tmp_path, objective="Spawn after reversible abort_all.")
        )
        assert second.worker_id != first.worker_id
        await _wait_for(lambda: second.state == "running")

        await svc.swarm.shutdown(reason="server shutdown")
        assert svc.swarm.shutting_down is True
        assert second.state == "aborted"
        with pytest.raises(ValidationError, match="shutting down"):
            await svc.swarm.spawn(**_discover_kwargs(tmp_path))
    finally:
        gate.set()
        await svc.swarm.abort_all()
        await svc.client.close()


@pytest.mark.asyncio
async def test_parent_link_same_tree_sets_parent_id_and_cross_tree_omits_it(
    tmp_path: Path,
) -> None:
    _init_repo(tmp_path)
    other = tmp_path / "other_repo"
    other.mkdir()
    svc, backend, daemon = _wire(tmp_path)

    async def fake_stream(**kwargs: Any) -> StreamOutcome:
        return _done_outcome()

    svc._turn_runner.run_streamed = fake_stream  # type: ignore[method-assign]
    try:
        parent_same = await svc.client.create_session(title="parent-same", directory=tmp_path)
        before = len(backend.create_bodies)
        same_record = await svc.swarm.spawn(
            **_discover_kwargs(tmp_path, parent_session_id=parent_same["id"], name="same-tree")
        )
        await _wait_for(lambda: same_record.state == "completed")
        assert len(backend.create_bodies) == before + 1
        same_body = backend.create_bodies[-1]
        assert same_body["parentID"] == parent_same["id"]
        assert same_record.parent_linked is True
        assert same_record.parent_link_note is None
        same_info = svc.swarm.info(same_record)
        assert same_info.parent_linked is True
        assert same_info.parent_session_id == parent_same["id"]
        assert same_info.name == "same-tree"

        parent_other = await svc.client.create_session(title="parent-other", directory=other)
        cross_record = await svc.swarm.spawn(
            **_discover_kwargs(
                tmp_path,
                objective="Cross-tree discovery worker.",
                parent_session_id=parent_other["id"],
            )
        )
        await _wait_for(lambda: cross_record.state == "completed")
        cross_body = backend.create_bodies[-1]
        assert "parentID" not in cross_body
        assert cross_record.parent_linked is False
        assert cross_record.parent_link_note is not None
        assert "cross-tree" in cross_record.parent_link_note
        assert "parentID" in cross_record.parent_link_note
    finally:
        await svc.swarm.abort_all()
        await svc.client.close()


@pytest.mark.asyncio
async def test_parent_link_missing_parent_and_resumed_session_notes(tmp_path: Path) -> None:
    _init_repo(tmp_path)
    svc, backend, daemon = _wire(tmp_path)

    async def fake_stream(**kwargs: Any) -> StreamOutcome:
        return _done_outcome()

    svc._turn_runner.run_streamed = fake_stream  # type: ignore[method-assign]
    try:
        missing = await svc.swarm.spawn(
            **_discover_kwargs(
                tmp_path,
                objective="Worker with missing parent session.",
                parent_session_id="ses_missing01",
            )
        )
        await _wait_for(lambda: missing.state == "completed")
        assert missing.parent_linked is False
        assert missing.parent_link_note is not None
        assert "was not found" in missing.parent_link_note
        assert "parentID" not in backend.create_bodies[-1]

        existing = await svc.client.create_session(title="resume-me", directory=tmp_path)
        resumed = await svc.swarm.spawn(
            **_build_kwargs(
                tmp_path,
                objective="Resumed build worker with a parent session.",
                session_id=existing["id"],
                isolation="shared",
                parent_session_id="ses_whatever01",
            )
        )
        await _wait_for(lambda: resumed.state == "completed")
        assert resumed.parent_linked is False
        assert resumed.parent_link_note is not None
        assert "only applied when creating a new session" in resumed.parent_link_note
    finally:
        await svc.swarm.abort_all()
        await svc.client.close()


@pytest.mark.asyncio
async def test_worker_record_updates_after_auto_upgrade_to_worktree(tmp_path: Path) -> None:
    _init_repo(tmp_path)
    cfg = dataclasses.replace(ServerConfig.from_env(tmp_path), max_concurrent_workers=1)
    svc, backend, daemon = _wire(tmp_path, cfg=cfg)
    gate = asyncio.Event()

    async def fake_stream(**kwargs: Any) -> StreamOutcome:
        await gate.wait()
        return _done_outcome()

    svc._turn_runner.run_streamed = fake_stream  # type: ignore[method-assign]
    registry = FileLeaseRegistry(tmp_path)
    try:
        blocker = await svc.swarm.spawn(
            **_discover_kwargs(tmp_path, objective="Discovery worker occupying the single worker slot.")
        )
        await _wait_for(lambda: blocker.state == "running")
        record = await svc.swarm.spawn(
            **_build_kwargs(
                tmp_path,
                isolation="auto",
                target_files=TargetFiles(modify=["app.py"]),
            )
        )
        assert isinstance(record.order, ValidatedBuildOrder)
        assert record.order.isolation == "shared"
        assert record.isolation == "shared"
        assert record.state == "queued"

        assert registry.acquire(
            owner_id="lease-sibling",
            mcp_pid=os.getpid(),
            paths=["app.py"],
            worktree_path=None,
        ).acquired
        gate.set()
        await _wait_for(lambda: record.state == "completed")

        assert record.isolation == "worktree"
        assert record.worktree_id is not None
        assert record.worktree_path is not None
        assert WORKTREES_DIR_NAME in record.worktree_path
        assert record.branch_name == f"agy-oc/{record.worktree_id}"
        assert Path(record.directory).resolve() == Path(record.worktree_path).resolve()
        info = svc.swarm.info(record)
        assert info.isolation == "worktree"
        assert info.worktree_path == record.worktree_path
        assert info.worktree_id == record.worktree_id
        assert info.branch_name == record.branch_name
        assert record.result is not None
        assert record.result.status == "completed"
        assert record.result.isolation == "worktree"
    finally:
        gate.set()
        await svc.swarm.abort_all()
        registry.release("lease-sibling")
        await svc.client.close()


@pytest.mark.asyncio
async def test_prune_terminal_respects_cap_and_preserves_active_records(tmp_path: Path) -> None:
    svc, backend, daemon = _wire(tmp_path)
    swarm = svc.swarm
    assert WORKER_RECORD_CAP == 100
    now = time.time()
    for idx in range(105):
        wid = f"worker-terminal-{idx:03d}"
        swarm._workers[wid] = WorkerRecord(
            worker_id=wid,
            mode="discover",
            state="completed",
            objective="done",
            directory=str(tmp_path),
            created_at=now + idx,
            finished_at=now + idx,
        )
    active = WorkerRecord(
        worker_id="worker-active",
        mode="build",
        state="needs_input",
        objective="waiting",
        directory=str(tmp_path),
        created_at=now - 100,
    )
    swarm._workers[active.worker_id] = active
    swarm._prune_terminal(100)
    assert len(swarm._workers) == 100
    assert active.worker_id in swarm._workers
    assert "worker-terminal-000" not in swarm._workers
    assert "worker-terminal-004" not in swarm._workers
    assert "worker-terminal-005" not in swarm._workers
    assert "worker-terminal-006" in swarm._workers
    await svc.client.close()


@pytest.mark.asyncio
async def test_status_filters_by_ids_mode_and_directory(tmp_path: Path) -> None:
    svc, backend, daemon = _wire(tmp_path)
    swarm = svc.swarm
    repo_a = tmp_path / "repo_a"
    repo_b = tmp_path / "repo_b"
    repo_a.mkdir()
    repo_b.mkdir()
    records = [
        WorkerRecord(
            worker_id="worker-b1",
            mode="build",
            state="running",
            objective="b1",
            directory=str(repo_a),
            canonical_root=str(repo_a),
        ),
        WorkerRecord(
            worker_id="worker-b2",
            mode="build",
            state="completed",
            objective="b2",
            directory=str(repo_a),
            canonical_root=str(repo_a),
        ),
        WorkerRecord(
            worker_id="worker-d1",
            mode="discover",
            state="needs_input",
            objective="d1",
            directory=str(repo_b),
            canonical_root=str(repo_b),
        ),
    ]
    for record in records:
        swarm._workers[record.worker_id] = record

    all_res = swarm.status()
    assert {info.worker_id for info in all_res.workers} == {
        "worker-b1",
        "worker-b2",
        "worker-d1",
    }
    assert all_res.active_count == 2
    assert all_res.max_concurrent_workers == swarm.max_concurrent_workers

    builds = swarm.status(mode="build")
    assert {info.worker_id for info in builds.workers} == {"worker-b1", "worker-b2"}
    assert builds.active_count == 1

    one = swarm.status(worker_ids=["worker-d1", "worker-missing"])
    assert [info.worker_id for info in one.workers] == ["worker-d1"]

    by_dir = swarm.status(directory=str(repo_a))
    assert {info.worker_id for info in by_dir.workers} == {"worker-b1", "worker-b2"}

    with pytest.raises(ValidationError):
        swarm.status(mode="bogus")  # type: ignore[arg-type]
    await svc.client.close()


@pytest.mark.asyncio
async def test_spawn_worker_completes_end_to_end_with_legacy_sse(tmp_path: Path) -> None:
    _init_repo(tmp_path)
    svc, backend, daemon = _wire(tmp_path)

    def prompt_hook(sid: str, session: dict[str, Any]) -> None:
        directory = Path(session["location"]["directory"])
        (directory / "app.py").write_text("VALUE = 2\n", encoding="utf-8")

    backend.prompt_hook = prompt_hook
    try:
        record = await svc.swarm.spawn(
            objective="Update VALUE in app.py to 2 inside a worker worktree.",
            mode="build",
            target_files=TargetFiles(modify=["app.py"], read_only=["test_app.py"]),
            verification=VerificationSpec(command="python test_app.py"),
            directory=str(tmp_path),
        )
        await _wait_for(lambda: record.state == "completed", timeout=20.0)
        assert record.result is not None
        assert record.result.status == "completed"
        assert record.result.isolation == "worktree"
        assert record.result.verification_results.exit_code == 0
        assert record.result.diff_stat is not None and "app.py" in record.result.diff_stat
        assert record.worktree_path is not None
        worktree = Path(record.worktree_path)
        assert (worktree / "app.py").read_text(encoding="utf-8") == "VALUE = 2\n"
        assert (tmp_path / "app.py").read_text(encoding="utf-8") == "VALUE = 1\n"
        assert (tmp_path / record.result.artifact_path).is_file()
        assert FileLeaseRegistry(tmp_path).list_leases() == ()
    finally:
        await svc.swarm.abort_all()
        await svc.client.close()


@pytest.mark.asyncio
async def test_spawned_worker_holds_session_lock_for_existing_session(tmp_path: Path) -> None:
    _init_repo(tmp_path)
    svc, backend, daemon = _wire(tmp_path)
    entered = asyncio.Event()
    release = asyncio.Event()

    async def fake_stream(**kwargs: Any) -> StreamOutcome:
        entered.set()
        await release.wait()
        return _done_outcome()

    svc._turn_runner.run_streamed = fake_stream  # type: ignore[method-assign]
    existing = await svc.client.create_session(title="lock-me", directory=tmp_path)
    session_id = existing["id"]
    lock_acquired = asyncio.Event()

    async def contend_for_lock() -> None:
        async with svc.locks.get(session_id):
            lock_acquired.set()

    contender: asyncio.Task[None] | None = None
    try:
        record = await svc.swarm.spawn(**_discover_kwargs(tmp_path, session_id=session_id))
        await asyncio.wait_for(entered.wait(), timeout=3.0)
        contender = asyncio.create_task(contend_for_lock())
        await asyncio.sleep(0.05)
        assert not lock_acquired.is_set(), "worker must hold the session lock while executing"
        release.set()
        await _wait_for(lambda: record.state == "completed")
        await asyncio.wait_for(contender, timeout=3.0)
        assert lock_acquired.is_set()
    finally:
        release.set()
        if contender is not None and not contender.done():
            contender.cancel()
        await svc.swarm.abort_all()
        await svc.client.close()


@pytest.mark.asyncio
async def test_disable_then_enable_allows_spawn_again(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    _init_repo(repo)
    monkeypatch.setenv("DELEGATION_STATE_FILE", str(tmp_path / "state" / "agy-opencode-state.json"))
    monkeypatch.setenv("DELEGATION_RUNTIME_DIR", str(tmp_path / "runtime"))
    cfg = ServerConfig.from_env(repo)
    server = create_server(cfg)
    gate = asyncio.Event()

    async with server._lowlevel_server.lifespan(server._lowlevel_server) as app:  # type: ignore[attr-defined]
        stop_calls: list[bool] = []

        async def fake_stop_all() -> None:
            stop_calls.append(True)

        async def fake_wait(
            timeout_s: float | None = None, *, poll_interval_s: float = 0.05
        ) -> bool:
            return True

        async def fail_ensure(*args: Any, **kwargs: Any) -> DaemonInfo:
            raise AssertionError("disable/enable cycle must not spawn a daemon")

        async def fake_variants(*args: Any, **kwargs: Any) -> list[str]:
            return []

        async def fake_run_worker(record: WorkerRecord, order: Any) -> None:
            record.state = "running"
            await gate.wait()

        app.daemon.stop_all = fake_stop_all  # type: ignore[method-assign]
        app.daemon.wait_until_idle = fake_wait  # type: ignore[method-assign]
        app.daemon.ensure_running = fail_ensure  # type: ignore[method-assign]
        app.client.get_model_variants = fake_variants  # type: ignore[method-assign]
        app.workers._run_worker = fake_run_worker  # type: ignore[method-assign]
        try:
            disable_res = await server.call_tool("opencode_server_control", {"action": "disable"})
            assert disable_res.is_error is False  # type: ignore[union-attr]
            assert app.workers.shutting_down is False
            assert stop_calls == [True]

            enable_res = await server.call_tool("opencode_server_control", {"action": "enable"})
            assert enable_res.is_error is False  # type: ignore[union-attr]

            spawn_res = await server.call_tool(
                "delegate_spawn",
                {
                    "objective": "Spawn a worker after a disable then enable cycle.",
                    "mode": "build",
                    "target_files": {"modify": ["other.py"]},
                    "verification": {"command": 'python -c "pass"'},
                    "directory": str(repo),
                },
            )
            assert spawn_res.is_error is False  # type: ignore[union-attr]
            payload = spawn_res.structured_content  # type: ignore[union-attr]
            assert payload["worker_id"].startswith("worker-")
            assert payload["isolation"] == "worktree"
            assert payload["state"] in {"queued", "running"}
            assert len(app.workers.records()) == 1
        finally:
            gate.set()
            await app.workers.shutdown(reason="test cleanup")


# -- v0.4.0 code-review regression tests ------------------------------------


@pytest.mark.asyncio
async def test_reply_worker_wait_false_uses_no_interaction_and_tracks_breadcrumb(
    tmp_path: Path,
) -> None:
    _init_repo(tmp_path)
    svc, backend, daemon = _wire(tmp_path)
    resumed_entered = asyncio.Event()
    resume_release = asyncio.Event()
    calls: dict[str, int] = {}
    seen_interactions: list[Any] = []

    async def fake_stream(**kwargs: Any) -> StreamOutcome:
        sid = kwargs["session_id"]
        calls[sid] = calls.get(sid, 0) + 1
        seen_interactions.append(kwargs["on_interaction"])
        if calls[sid] == 1:
            return _pause_outcome(sid, "perm_1")
        resumed_entered.set()
        await resume_release.wait()
        progress = kwargs["on_progress"]
        assert progress is not None
        await progress(1.0, "resumed progress breadcrumb")
        return _done_outcome()

    svc._turn_runner.run_streamed = fake_stream  # type: ignore[method-assign]
    resume_calls: list[tuple[Any, Any]] = []
    original_resume = svc.swarm.resume_paused_worker

    def spy_resume(
        worker: WorkerRecord,
        *,
        on_progress: Any = None,
        on_interaction: Any = None,
    ) -> asyncio.Task[None]:
        resume_calls.append((on_progress, on_interaction))
        return original_resume(worker, on_progress=on_progress, on_interaction=on_interaction)

    svc.swarm.resume_paused_worker = spy_resume  # type: ignore[method-assign]
    rpc_progress_calls: list[str] = []

    async def rpc_progress(_step: float, message: str) -> None:
        rpc_progress_calls.append(message)

    def forbidden_interaction(_interaction: Any) -> Any:
        raise AssertionError("background workers must never use MCP Elicitation callbacks")

    try:
        record = await svc.swarm.spawn(
            **_discover_kwargs(tmp_path, objective="Paused worker for wait=False reply.")
        )
        await _wait_for(lambda: record.state == "needs_input")
        session_id = record.session_id
        assert session_id is not None

        payload, is_err = await svc.reply_interaction(
            session_id=session_id,
            interaction_kind="permission",
            request_id="perm_1",
            decision="once",
            wait=False,
            on_progress=rpc_progress,
            on_interaction=forbidden_interaction,
        )
        assert not is_err
        assert payload["status"] == "replied"
        assert payload["worker_id"] == record.worker_id
        assert payload["worker_state"] == "running"
        # wait=False must not hand a progress callback or an elicitation callback to the worker.
        assert len(resume_calls) == 1
        assert resume_calls[0][0] is None
        assert resume_calls[0][1] is None

        await asyncio.wait_for(resumed_entered.wait(), timeout=3.0)
        resume_release.set()
        await _wait_for(lambda: record.state == "completed")

        assert record.latest_breadcrumb == "resumed progress breadcrumb"
        assert rpc_progress_calls == []
        assert all(item is None for item in seen_interactions)
        assert len(backend.reply_paths) == 1
    finally:
        resume_release.set()
        await svc.swarm.abort_all()
        await svc.client.close()


@pytest.mark.asyncio
async def test_resume_worker_respects_concurrency_semaphore(tmp_path: Path) -> None:
    _init_repo(tmp_path)
    cfg = dataclasses.replace(ServerConfig.from_env(tmp_path), max_concurrent_workers=1)
    svc, backend, daemon = _wire(tmp_path, cfg=cfg)
    paused_sids: list[str] = []
    blocker_entered = asyncio.Event()
    blocker_gate = asyncio.Event()
    resume_started = asyncio.Event()
    resume_gate = asyncio.Event()
    calls: dict[str, int] = {}

    async def fake_stream(**kwargs: Any) -> StreamOutcome:
        sid = kwargs["session_id"]
        calls[sid] = calls.get(sid, 0) + 1
        if not paused_sids:
            paused_sids.append(sid)
            return _pause_outcome(sid, "perm_1")
        if sid == paused_sids[0]:
            resume_started.set()
            await resume_gate.wait()
            return _done_outcome()
        blocker_entered.set()
        await blocker_gate.wait()
        return _done_outcome()

    svc._turn_runner.run_streamed = fake_stream  # type: ignore[method-assign]
    resume_task: asyncio.Task[None] | None = None
    try:
        paused = await svc.swarm.spawn(
            **_discover_kwargs(tmp_path, objective="Worker that pauses and later resumes.")
        )
        await _wait_for(lambda: paused.state == "needs_input")

        blocker = await svc.swarm.spawn(
            **_discover_kwargs(tmp_path, objective="Blocker occupying the single worker slot.")
        )
        await asyncio.wait_for(blocker_entered.wait(), timeout=3.0)
        assert blocker.state == "running"

        resume_task = svc.swarm.resume_paused_worker(paused)
        await asyncio.sleep(0.05)
        assert paused.state == "running"
        assert not resume_started.is_set(), "resumed worker must wait for the concurrency semaphore"

        blocker_gate.set()
        await _wait_for(lambda: blocker.state == "completed")
        await asyncio.wait_for(resume_started.wait(), timeout=3.0)
        resume_gate.set()
        await asyncio.wait_for(resume_task, timeout=3.0)
        await _wait_for(lambda: paused.state == "completed")
        assert paused.result is not None and paused.result.status == "completed"
    finally:
        blocker_gate.set()
        resume_gate.set()
        await svc.swarm.abort_all()
        await svc.client.close()


@pytest.mark.asyncio
async def test_resume_worker_locks_on_newly_created_session_id(tmp_path: Path) -> None:
    _init_repo(tmp_path)
    svc, backend, daemon = _wire(tmp_path)
    resume_started = asyncio.Event()
    resume_gate = asyncio.Event()
    calls: dict[str, int] = {}

    async def fake_stream(**kwargs: Any) -> StreamOutcome:
        sid = kwargs["session_id"]
        calls[sid] = calls.get(sid, 0) + 1
        if calls[sid] == 1:
            return _pause_outcome(sid, "perm_1")
        resume_started.set()
        await resume_gate.wait()
        return _done_outcome()

    svc._turn_runner.run_streamed = fake_stream  # type: ignore[method-assign]
    contender: asyncio.Task[None] | None = None
    try:
        record = await svc.swarm.spawn(
            **_discover_kwargs(tmp_path, objective="New-session worker that pauses then resumes.")
        )
        await _wait_for(lambda: record.state == "needs_input")
        session_id = record.session_id
        assert session_id is not None
        # The order had no pre-existing session; only the live worker.session_id is lockable.
        assert record.order is not None and record.order.session_id is None

        lock_acquired = asyncio.Event()

        async def contend() -> None:
            async with svc.locks.get(session_id):
                lock_acquired.set()

        resume_task = svc.swarm.resume_paused_worker(record)
        await asyncio.wait_for(resume_started.wait(), timeout=3.0)
        contender = asyncio.create_task(contend())
        await asyncio.sleep(0.05)
        assert not lock_acquired.is_set(), "resumed worker must hold the lock on its live session_id"

        resume_gate.set()
        await asyncio.wait_for(resume_task, timeout=3.0)
        await asyncio.wait_for(contender, timeout=3.0)
        assert lock_acquired.is_set()
        assert record.state == "completed"
    finally:
        resume_gate.set()
        if contender is not None and not contender.done():
            contender.cancel()
        await svc.swarm.abort_all()
        await svc.client.close()


@pytest.mark.asyncio
async def test_live_session_id_visible_in_status_and_abort_targets_running_worker(
    tmp_path: Path,
) -> None:
    _init_repo(tmp_path)
    svc, backend, daemon = _wire(tmp_path)
    stream_entered = asyncio.Event()
    stream_gate = asyncio.Event()

    async def fake_stream(**kwargs: Any) -> StreamOutcome:
        stream_entered.set()
        await stream_gate.wait()
        return _done_outcome()

    svc._turn_runner.run_streamed = fake_stream  # type: ignore[method-assign]
    try:
        record = await svc.swarm.spawn(
            **_discover_kwargs(tmp_path, objective="Running worker with a freshly created session.")
        )
        await asyncio.wait_for(stream_entered.wait(), timeout=3.0)
        assert len(backend.sessions) == 1
        live_session_id = next(iter(backend.sessions))
        assert record.state == "running"
        assert record.session_id == live_session_id

        snapshot = svc.swarm.status()
        assert len(snapshot.workers) == 1
        assert snapshot.workers[0].session_id == live_session_id
        assert snapshot.workers[0].state == "running"
        assert svc.swarm.worker_for_session(live_session_id) is record

        abort_res = await svc.swarm.abort(record.worker_id, reason="host abort")
        assert abort_res.aborted is True
        assert abort_res.state == "aborted"
        assert record.state == "aborted"
        assert live_session_id in backend.aborted_sessions
        assert svc.swarm.worker_for_session(live_session_id) is None
    finally:
        stream_gate.set()
        await svc.swarm.abort_all()
        await svc.client.close()


@pytest.mark.asyncio
async def test_concurrent_worker_replies_send_single_http_reply(tmp_path: Path) -> None:
    _init_repo(tmp_path)
    svc, backend, daemon = _wire(tmp_path)
    resume_gate = asyncio.Event()
    calls: dict[str, int] = {}

    async def fake_stream(**kwargs: Any) -> StreamOutcome:
        sid = kwargs["session_id"]
        calls[sid] = calls.get(sid, 0) + 1
        if calls[sid] == 1:
            return _pause_outcome(sid, "perm_1")
        await resume_gate.wait()
        return _done_outcome()

    svc._turn_runner.run_streamed = fake_stream  # type: ignore[method-assign]
    try:
        record = await svc.swarm.spawn(**_discover_kwargs(tmp_path))
        await _wait_for(lambda: record.state == "needs_input")
        session_id = record.session_id
        assert session_id is not None

        results = await asyncio.gather(
            svc.reply_interaction(
                session_id=session_id,
                interaction_kind="permission",
                request_id="perm_1",
                decision="once",
                wait=False,
            ),
            svc.reply_interaction(
                session_id=session_id,
                interaction_kind="permission",
                request_id="perm_1",
                decision="once",
                wait=False,
            ),
        )
        ok = [item for item in results if not item[1]]
        failed = [item for item in results if item[1]]
        assert len(ok) == 1
        assert len(failed) == 1
        assert ok[0][0]["status"] == "replied"
        assert ok[0][0]["worker_id"] == record.worker_id
        assert failed[0][0]["status"] == "failed"
        assert failed[0][0]["worker_id"] == record.worker_id
        assert len(backend.reply_paths) == 1

        resume_gate.set()
        await _wait_for(lambda: record.state == "completed")
        assert len(backend.reply_paths) == 1
    finally:
        resume_gate.set()
        await svc.swarm.abort_all()
        await svc.client.close()


@pytest.mark.asyncio
async def test_concurrent_reply_and_abort_on_paused_worker_no_unhandled_validation_error(
    tmp_path: Path,
) -> None:
    _init_repo(tmp_path)
    svc, backend, daemon = _wire(tmp_path)
    reply_started = asyncio.Event()
    reply_release = asyncio.Event()

    async def fake_stream(**kwargs: Any) -> StreamOutcome:
        return _pause_outcome(kwargs["session_id"], "perm_1")

    svc._turn_runner.run_streamed = fake_stream  # type: ignore[method-assign]
    original_reply = svc.client.reply_permission

    async def slow_reply(*args: Any, **kwargs: Any) -> Any:
        reply_started.set()
        await reply_release.wait()
        return await original_reply(*args, **kwargs)

    svc.client.reply_permission = slow_reply  # type: ignore[method-assign]
    registry = FileLeaseRegistry(tmp_path)
    try:
        record = await svc.swarm.spawn(**_build_kwargs(tmp_path, isolation="shared"))
        await _wait_for(lambda: record.state == "needs_input")
        session_id = record.session_id
        assert session_id is not None
        assert len(registry.list_leases()) == 1
        assert daemon.paused_turns == 1

        reply_task = asyncio.create_task(
            svc.reply_interaction(
                session_id=session_id,
                interaction_kind="permission",
                request_id="perm_1",
                decision="once",
                wait=False,
            )
        )
        await asyncio.wait_for(reply_started.wait(), timeout=3.0)

        # Abort races the in-flight reply: the paused turn was already claimed by the reply.
        abort_res = await svc.swarm.abort(record.worker_id, reason="race")
        assert abort_res.aborted is True
        assert record.state == "aborted"

        reply_release.set()
        payload, is_err = await asyncio.wait_for(reply_task, timeout=3.0)
        assert is_err is True
        assert payload["status"] == "failed"
        assert payload["worker_id"] == record.worker_id
        assert len(backend.reply_paths) == 1
        assert daemon.paused_turns == 0
        assert daemon.active_turns == 0
        assert registry.list_leases() == ()
    finally:
        reply_release.set()
        await svc.swarm.abort_all()
        await svc.client.close()


@pytest.mark.asyncio
async def test_spawn_rejects_mode_mismatched_fields(tmp_path: Path) -> None:
    _init_repo(tmp_path)
    svc, backend, daemon = _wire(tmp_path)
    try:
        with pytest.raises(ValidationError, match="read_only"):
            await svc.swarm.spawn(**_build_kwargs(tmp_path, read_only=["app.py"]))
        for bad in (
            {"target_files": TargetFiles(modify=["app.py"])},
            {"verification": VerificationSpec(command='python -c "pass"')},
            {"invariants": ["keep tests passing"]},
        ):
            with pytest.raises(ValidationError, match="only supported for mode='build'"):
                await svc.swarm.spawn(**_discover_kwargs(tmp_path, **bad))
        assert backend.create_bodies == []
        assert svc.swarm.records() == []
    finally:
        await svc.swarm.abort_all()
        await svc.client.close()
