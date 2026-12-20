"""Tests for Scope 2 same-repo concurrency: worktrees, leases, permissions, and scope isolation."""

from __future__ import annotations

import asyncio
import json
import os
import subprocess
import time
from pathlib import Path
from typing import Any, Callable

import httpx
import pytest

from agy_opencode_mcp.config import ServerConfig
from agy_opencode_mcp.contract.models import (
    PendingInteraction,
    TargetFiles,
    VerificationSpec,
)
from agy_opencode_mcp.contract.validate import validate_build_order
from agy_opencode_mcp.daemon.credentials import EphemeralCredentials
from agy_opencode_mcp.daemon.http_client import OpenCodeClient
from agy_opencode_mcp.daemon.manager import DaemonInfo, DaemonManager
from agy_opencode_mcp.tools.delegation import DelegationService
from agy_opencode_mcp.tools.delegation.service import DISCOVER_PERMISSIONS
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


class _MultiBackend:
    """Simulated OpenCode daemon supporting multiple sessions bound to arbitrary directories."""

    def __init__(self, repo: Path) -> None:
        self.repo = repo
        self.session_counter = 0
        self.sessions: dict[str, dict[str, Any]] = {}
        self.create_bodies: list[dict[str, Any]] = []
        self.prompt_sessions: list[str] = []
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
                "tokens": {"input": 10, "output": 5},
                "cost": 0.0,
            }
            return httpx.Response(200, json={"data": self.sessions[sid]})
        if path.startswith("/api/session/"):
            parts = path[len("/api/session/"):].split("/")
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
                return httpx.Response(200, json={"data": {"id": "msg_u1", "type": "user", "time": {"created": 1000}}})
            if len(parts) == 2 and parts[1] == "message" and method == "GET":
                return httpx.Response(
                    200,
                    json={
                        "data": [
                            {"id": "msg_u1", "type": "user", "time": {"created": 1000}, "payload": {"text": "prompt"}},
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
            if len(parts) == 4 and parts[1] == "permission" and parts[3] == "reply" and method == "POST":
                return httpx.Response(200, json={"data": True})
            if len(parts) == 2 and parts[1] in {"interrupt", "abort"} and method == "POST":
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


def _wire(tmp_path: Path) -> tuple[DelegationService, _MultiBackend]:
    cfg = ServerConfig.from_env(tmp_path)
    creds = EphemeralCredentials()
    creds.set_password("pw_demo")
    daemon = DaemonManager(cfg, creds)
    daemon._port = 51234

    async def fake_ensure(directory: Path | None = None, *, verify_health: bool = True) -> DaemonInfo:
        return DaemonInfo("ready", 111, 51234, "127.0.0.1", str(directory or tmp_path), 1.0, 0, "2.5.0")

    daemon.ensure_running = fake_ensure  # type: ignore[method-assign]
    backend = _MultiBackend(tmp_path)
    client = OpenCodeClient(daemon, transport=httpx.MockTransport(backend.handler))
    return DelegationService(cfg, daemon, client), backend


def _write_app_in_session(session: dict[str, Any]) -> None:
    directory = Path(session["location"]["directory"])
    (directory / "app.py").write_text("VALUE = 2\n", encoding="utf-8")


@pytest.mark.asyncio
async def test_worktree_isolation_routes_turn_verification_diff_and_canonical_archive(tmp_path: Path) -> None:
    _init_repo(tmp_path)
    svc, backend = _wire(tmp_path)
    backend.prompt_hook = lambda _sid, session: _write_app_in_session(session)

    result, is_err = await svc.delegate_build(
        objective="Update VALUE in app.py to 2 inside an isolated worktree.",
        target_files=TargetFiles(modify=["app.py"], read_only=["test_app.py"]),
        verification=VerificationSpec(command="python test_app.py"),
        directory=str(tmp_path),
        isolation="worktree",
        worktree_id="lane-build",
    )
    assert not is_err
    assert result.status == "completed"
    assert result.isolation == "worktree"
    assert result.branch_name == "agy-oc/lane-build"
    assert result.base_ref == "HEAD"
    expected_wt = (tmp_path / ".git" / WORKTREES_DIR_NAME / "lane-build").resolve()
    assert Path(result.worktree_path or "").resolve() == expected_wt
    assert result.diff_stat is not None and "app.py" in result.diff_stat

    # Worker edits landed in the worktree, not the main tree.
    assert (expected_wt / "app.py").read_text(encoding="utf-8") == "VALUE = 2\n"
    assert (tmp_path / "app.py").read_text(encoding="utf-8") == "VALUE = 1\n"
    # Session was created against the worktree directory.
    assert Path(backend.create_bodies[-1]["location"]["directory"]).resolve() == expected_wt
    # Verification ran inside the worktree (would fail against the main tree).
    assert result.verification_results.exit_code == 0

    # Audit archive lands in the canonical main repo root, not the worktree.
    assert result.artifact_path.startswith(".agents/opencode/sessions/")
    assert (tmp_path / result.artifact_path).is_file()
    assert not (expected_wt / ".agents").exists()

    # Lease was released after the turn.
    registry = FileLeaseRegistry(tmp_path)
    assert registry.list_leases() == ()
    await svc.client.close()


@pytest.mark.asyncio
async def test_auto_isolation_upgrades_at_acquire_time_when_sibling_appears(tmp_path: Path) -> None:
    _init_repo(tmp_path)
    svc, backend = _wire(tmp_path)
    backend.prompt_hook = lambda _sid, session: _write_app_in_session(session)
    cfg = svc.config

    # Validation resolves `shared` because no build is active yet.
    order = await validate_build_order(
        objective="Auto build that races with a newly started sibling.",
        target_files=TargetFiles(modify=["app.py"]),
        verification=VerificationSpec(command='python -c "pass"'),
        session_id=None,
        invariants=[],
        model=None,
        limits=None,
        directory=str(tmp_path),
        config=cfg,
        client=svc.client,
        isolation="auto",
    )
    assert order.isolation == "shared"
    assert order.requested_isolation == "auto"

    # A sibling build starts before the lease is acquired.
    registry = FileLeaseRegistry(tmp_path)
    assert registry.acquire(owner_id="lease-sibling", mcp_pid=os.getpid(), paths=["other.py"], worktree_path=None).acquired

    setup = await svc._setup_build_isolation(order)
    try:
        assert setup.conflict_result is None
        assert setup.error is None
        assert setup.order.isolation == "worktree"
        assert setup.order.worktree_id is not None
        assert setup.order.worktree_path is not None and setup.order.worktree_path.is_dir()
        assert setup.order.repo_root == setup.order.worktree_path
        assert setup.order.branch_name == f"agy-oc/{setup.order.worktree_id}"
        active_owners = {entry.owner_id for entry in registry.list_leases()}
        assert "lease-sibling" in active_owners
        assert setup.owner_id in active_owners
    finally:
        if setup.owner_id:
            registry.release(setup.owner_id)
        registry.release("lease-sibling")
    await svc.client.close()


@pytest.mark.asyncio
async def test_simultaneous_auto_builds_resolve_shared_plus_worktree_without_conflict(tmp_path: Path) -> None:
    _init_repo(tmp_path)
    svc, backend = _wire(tmp_path)
    backend.prompt_hook = lambda _sid, session: _write_app_in_session(session)

    original = svc._turn_runner.run_streamed
    first_started = asyncio.Event()
    release_first = asyncio.Event()
    call_count = 0

    async def controlled(**kwargs: Any) -> StreamOutcome:
        nonlocal call_count
        call_count += 1
        if call_count == 1:
            first_started.set()
            await release_first.wait()
        return await original(**kwargs)

    svc._turn_runner.run_streamed = controlled  # type: ignore[method-assign]

    async def _build() -> Any:
        return await svc.delegate_build(
            objective="Parallel auto build touching app.py concurrently.",
            target_files=TargetFiles(modify=["app.py"]),
            verification=VerificationSpec(command='python -c "pass"'),
            directory=str(tmp_path),
            isolation="auto",
        )

    first_task = asyncio.create_task(_build())
    await first_started.wait()
    second_task = asyncio.create_task(_build())
    second_result, second_err = await second_task
    release_first.set()
    first_result, first_err = await first_task

    assert not first_err and not second_err, (
        first_result.status,
        first_result.summary,
        second_result.status,
        second_result.summary,
    )
    assert first_result.status == "completed"
    assert second_result.status == "completed"
    assert {first_result.isolation, second_result.isolation} == {"shared", "worktree"}
    worktree_result = first_result if first_result.isolation == "worktree" else second_result
    assert worktree_result.worktree_path is not None
    assert Path(worktree_result.worktree_path).is_dir()
    assert worktree_result.branch_name is not None and worktree_result.branch_name.startswith("agy-oc/")
    # Both sessions were created against distinct locations (main tree + worktree).
    locations = {Path(body["location"]["directory"]).resolve() for body in backend.create_bodies}
    assert tmp_path.resolve() in locations
    assert any(WORKTREES_DIR_NAME in str(path) for path in locations)
    await svc.client.close()


@pytest.mark.asyncio
async def test_explicit_shared_build_returns_lease_conflict_without_creating_session(tmp_path: Path) -> None:
    _init_repo(tmp_path)
    svc, backend = _wire(tmp_path)
    registry = FileLeaseRegistry(tmp_path)
    assert registry.acquire(
        owner_id="lease-sibling", mcp_pid=os.getpid(), paths=["app.py"], worktree_path=None
    ).acquired

    result, is_err = await svc.delegate_build(
        objective="Shared build overlapping an active sibling lease.",
        target_files=TargetFiles(modify=["app.py"]),
        verification=VerificationSpec(command='python -c "pass"'),
        directory=str(tmp_path),
        isolation="shared",
    )
    assert is_err
    assert result.status == "lease_conflict"
    assert result.isolation == "shared"
    assert result.conflicting_files == ["app.py"]
    assert "LEASE CONFLICT" in result.summary
    assert backend.create_bodies == []
    assert backend.prompt_sessions == []
    assert [entry.owner_id for entry in registry.list_leases()] == ["lease-sibling"]
    registry.release("lease-sibling")
    await svc.client.close()


@pytest.mark.asyncio
async def test_same_worktree_id_lease_conflict_blocks_second_build(tmp_path: Path) -> None:
    _init_repo(tmp_path)
    svc, backend = _wire(tmp_path)
    registry = FileLeaseRegistry(tmp_path)
    worktree_path = (tmp_path / ".git" / WORKTREES_DIR_NAME / "lane-shared").resolve()
    assert registry.acquire(
        owner_id="lease-sibling",
        mcp_pid=os.getpid(),
        paths=["app.py"],
        worktree_path=str(worktree_path),
    ).acquired

    result, is_err = await svc.delegate_build(
        objective="Second build must fail fast on the same worktree lane lease.",
        target_files=TargetFiles(modify=["app.py"]),
        verification=VerificationSpec(command='python -c "pass"'),
        directory=str(tmp_path),
        isolation="worktree",
        worktree_id="lane-shared",
    )
    assert is_err
    assert result.status == "lease_conflict"
    assert result.isolation == "worktree"
    assert result.worktree_path == str(worktree_path)
    assert result.branch_name == "agy-oc/lane-shared"
    assert result.conflicting_files == ["app.py"]
    assert "LEASE CONFLICT" in result.summary
    assert backend.create_bodies == []
    assert backend.prompt_sessions == []
    # The sibling's lease is untouched; the worktree itself may exist from preparation.
    assert [entry.owner_id for entry in registry.list_leases()] == ["lease-sibling"]
    registry.release("lease-sibling")
    await svc.client.close()


@pytest.mark.asyncio
async def test_sibling_released_before_post_snapshot_excluded_from_build_scope_guard(tmp_path: Path) -> None:
    _init_repo(tmp_path)
    svc, backend = _wire(tmp_path)
    registry = FileLeaseRegistry(tmp_path)
    assert registry.acquire(
        owner_id="lease-sibling", mcp_pid=os.getpid(), paths=["app.py"], worktree_path=None
    ).acquired

    original = svc._turn_runner.run_streamed

    async def sibling_finishes_mid_turn(**kwargs: Any) -> StreamOutcome:
        # Sibling writes its leased file and releases before our post-turn snapshot.
        (tmp_path / "app.py").write_text("VALUE = 99\n", encoding="utf-8")
        registry.release("lease-sibling")
        return await original(**kwargs)

    svc._turn_runner.run_streamed = sibling_finishes_mid_turn  # type: ignore[method-assign]
    backend.prompt_hook = lambda _sid, _session: None

    result, is_err = await svc.delegate_build(
        objective="Shared build that must ignore a sibling-leased file change.",
        target_files=TargetFiles(modify=["other.py"]),
        verification=VerificationSpec(command='python -c "pass"'),
        directory=str(tmp_path),
        isolation="shared",
    )
    assert not is_err
    assert result.status == "completed"
    assert result.files_changed == []
    assert result.scope_violations == []
    await svc.client.close()


@pytest.mark.asyncio
async def test_sibling_released_before_post_snapshot_excluded_from_discover_scope_guard(tmp_path: Path) -> None:
    _init_repo(tmp_path)
    svc, backend = _wire(tmp_path)
    registry = FileLeaseRegistry(tmp_path)
    assert registry.acquire(
        owner_id="lease-sibling", mcp_pid=os.getpid(), paths=["app.py"], worktree_path=None
    ).acquired

    original = svc._turn_runner.run_streamed

    async def sibling_finishes_mid_turn(**kwargs: Any) -> StreamOutcome:
        (tmp_path / "app.py").write_text("VALUE = 99\n", encoding="utf-8")
        registry.release("lease-sibling")
        return await original(**kwargs)

    svc._turn_runner.run_streamed = sibling_finishes_mid_turn  # type: ignore[method-assign]
    backend.prompt_hook = lambda _sid, _session: None

    result, is_err = await svc.delegate_discover(
        objective="Read-only discovery while a sibling build finishes in the shared tree.",
        read_only=["app.py"],
        directory=str(tmp_path),
    )
    assert not is_err
    assert result.status == "completed"
    assert result.files_changed == []
    assert result.scope_violations == []
    assert result.artifact_path.startswith(".agents/discovery/")
    assert (tmp_path / result.artifact_path).is_file()
    await svc.client.close()


@pytest.mark.asyncio
async def test_discover_creates_session_with_read_only_permissions_and_build_does_not(tmp_path: Path) -> None:
    _init_repo(tmp_path)
    svc, backend = _wire(tmp_path)
    backend.prompt_hook = lambda _sid, _session: None

    disc_result, disc_err = await svc.delegate_discover(
        objective="Inspect app.py read-only.",
        read_only=["app.py"],
        directory=str(tmp_path),
    )
    assert not disc_err and disc_result.status == "completed"
    disc_body = backend.create_bodies[-1]
    assert disc_body["permissions"] == DISCOVER_PERMISSIONS
    denied_actions = {rule["action"] for rule in disc_body["permissions"] if rule["effect"] == "deny"}
    allowed_actions = {rule["action"] for rule in disc_body["permissions"] if rule["effect"] == "allow"}
    assert {"edit", "shell", "subagent"} <= denied_actions
    assert {"read", "glob", "grep"} <= allowed_actions
    assert not any(rule["action"] in {"write", "patch", "bash", "task"} for rule in disc_body["permissions"])

    build_result, build_err = await svc.delegate_build(
        objective="Build turn must not pass discovery permissions.",
        target_files=TargetFiles(modify=["other.py"]),
        verification=VerificationSpec(command='python -c "pass"'),
        directory=str(tmp_path),
        isolation="shared",
    )
    assert not build_err and build_result.status == "completed"
    assert "permissions" not in backend.create_bodies[-1]
    await svc.client.close()


@pytest.mark.asyncio
async def test_paused_turn_retains_lease_until_resume_finishes(tmp_path: Path) -> None:
    _init_repo(tmp_path)
    svc, backend = _wire(tmp_path)
    backend.prompt_hook = lambda _sid, _session: None
    registry = FileLeaseRegistry(tmp_path)

    calls = 0

    async def fake_stream(**kwargs: Any) -> StreamOutcome:
        nonlocal calls
        calls += 1
        if calls == 1:
            return StreamOutcome(
                timed_out=False,
                since_ts=1000,
                pending_interaction=PendingInteraction(
                    kind="permission",
                    request_id="perm_1",
                    session_id=kwargs["session_id"],
                    title="Allow edit?",
                ),
            )
        return StreamOutcome(timed_out=False, since_ts=1000, worker_elapsed_s=1.0)

    svc._turn_runner.run_streamed = fake_stream  # type: ignore[method-assign]

    result, is_err = await svc.delegate_build(
        objective="Pause for input while holding the shared file lease.",
        target_files=TargetFiles(modify=["other.py"]),
        verification=VerificationSpec(command='python -c "pass"'),
        directory=str(tmp_path),
        isolation="shared",
    )
    assert not is_err
    assert result.status == "needs_input"
    assert result.isolation == "shared"
    session_id = result.session_id
    paused = svc._paused_turns[session_id]
    assert paused.lease_owner_id is not None
    assert [entry.owner_id for entry in registry.list_leases()] == [paused.lease_owner_id]

    payload, reply_err = await svc.reply_interaction(
        session_id=session_id,
        interaction_kind="permission",
        request_id="perm_1",
        decision="once",
        directory=str(tmp_path),
    )
    assert not reply_err
    assert payload["status"] == "completed"
    assert session_id not in svc._paused_turns
    assert registry.list_leases() == ()
    recent = json.loads((tmp_path / ".git" / "agy-opencode-leases.json").read_text(encoding="utf-8"))[
        "recent_releases"
    ]
    assert recent[-1]["owner_id"] == paused.lease_owner_id
    await svc.client.close()


@pytest.mark.asyncio
async def test_no_repo_wide_new_or_discover_locks_are_taken(tmp_path: Path) -> None:
    _init_repo(tmp_path)
    svc, backend = _wire(tmp_path)
    backend.prompt_hook = lambda _sid, _session: None

    build_result, build_err = await svc.delegate_build(
        objective="New-session build must not take a repo-wide lock.",
        target_files=TargetFiles(modify=["other.py"]),
        verification=VerificationSpec(command='python -c "pass"'),
        directory=str(tmp_path),
        isolation="shared",
    )
    disc_result, disc_err = await svc.delegate_discover(
        objective="New-session discovery must not take a repo-wide lock.",
        read_only=["app.py"],
        directory=str(tmp_path),
    )
    assert not build_err and build_result.status == "completed"
    assert not disc_err and disc_result.status == "completed"
    assert svc.locks._locks == {}
    await svc.client.close()


@pytest.mark.asyncio
async def test_external_linked_worktrees_run_concurrently_without_conflict_or_auto_upgrade(tmp_path: Path) -> None:
    from agy_opencode_mcp.util.git import list_worktrees_sync

    repo = tmp_path / "repo"
    repo.mkdir()
    _init_repo(repo)
    wt_a = tmp_path / "wt-a"
    wt_b = tmp_path / "wt-b"
    subprocess.run(
        ["git", "worktree", "add", "-b", "external-a", str(wt_a), "HEAD"],
        cwd=repo,
        check=True,
        capture_output=True,
    )
    subprocess.run(
        ["git", "worktree", "add", "-b", "external-b", str(wt_b), "HEAD"],
        cwd=repo,
        check=True,
        capture_output=True,
    )
    svc, backend = _wire(repo)
    backend.prompt_hook = lambda _sid, session: _write_app_in_session(session)

    original = svc._turn_runner.run_streamed
    started = 0
    both_started = asyncio.Event()

    async def barrier(**kwargs: Any) -> StreamOutcome:
        nonlocal started
        started += 1
        if started == 1:
            await both_started.wait()
        else:
            both_started.set()
        return await original(**kwargs)

    svc._turn_runner.run_streamed = barrier  # type: ignore[method-assign]

    async def _build(directory: Path) -> Any:
        return await svc.delegate_build(
            objective="External linked worktree build touching app.py.",
            target_files=TargetFiles(modify=["app.py"], read_only=["test_app.py"]),
            verification=VerificationSpec(command="python test_app.py"),
            directory=str(directory),
            isolation="auto",
        )

    task_a = asyncio.create_task(_build(wt_a))
    task_b = asyncio.create_task(_build(wt_b))
    result_a, err_a = await task_a
    result_b, err_b = await task_b

    assert not err_a and not err_b, (result_a.summary, result_b.summary)
    for result in (result_a, result_b):
        assert result.status == "completed"
        assert result.isolation == "shared"
        assert result.worktree_path is None
        assert result.branch_name is None
        assert result.verification_results.exit_code == 0

    # Each session ran in its own external linked worktree; no managed lanes were created.
    locations = {Path(body["location"]["directory"]).resolve() for body in backend.create_bodies}
    assert locations == {wt_a.resolve(), wt_b.resolve()}
    assert list_worktrees_sync(repo) == []
    # Main tree untouched; both worktrees contain their own edits.
    assert (repo / "app.py").read_text(encoding="utf-8") == "VALUE = 1\n"
    assert (wt_a / "app.py").read_text(encoding="utf-8") == "VALUE = 2\n"
    assert (wt_b / "app.py").read_text(encoding="utf-8") == "VALUE = 2\n"
    assert FileLeaseRegistry(repo).list_leases() == ()
    await svc.client.close()


@pytest.mark.asyncio
async def test_same_worktree_id_disjoint_files_still_conflict_with_lane_summary(tmp_path: Path) -> None:
    from agy_opencode_mcp.util.git import create_worktree_sync

    _init_repo(tmp_path)
    svc, backend = _wire(tmp_path)
    wt = create_worktree_sync(tmp_path, "lane-excl")
    registry = FileLeaseRegistry(tmp_path)
    assert registry.acquire(
        owner_id="lease-sibling",
        mcp_pid=os.getpid(),
        paths=["app.py"],
        worktree_path=str(wt.path),
    ).acquired

    result, is_err = await svc.delegate_build(
        objective="Second build on the same lane must fail even for disjoint files.",
        target_files=TargetFiles(modify=["other.py"]),
        verification=VerificationSpec(command='python -c "pass"'),
        directory=str(tmp_path),
        isolation="worktree",
        worktree_id="lane-excl",
    )
    assert is_err
    assert result.status == "lease_conflict"
    assert result.isolation == "worktree"
    assert result.conflicting_files == ["other.py"]
    assert "worktree lane 'lane-excl' is already held by another active build" in result.summary
    assert "different worktree_id" in result.summary
    assert "shared working tree" not in result.summary
    assert backend.create_bodies == []
    assert [entry.owner_id for entry in registry.list_leases()] == ["lease-sibling"]
    registry.release("lease-sibling")
    await svc.client.close()


@pytest.mark.asyncio
async def test_discover_inside_active_worktree_ignores_that_trees_leased_edits(tmp_path: Path) -> None:
    from agy_opencode_mcp.util.git import create_worktree_sync

    _init_repo(tmp_path)
    svc, backend = _wire(tmp_path)
    wt = create_worktree_sync(tmp_path, "lane-disc")
    registry = FileLeaseRegistry(tmp_path)
    assert registry.acquire(
        owner_id="lease-sibling",
        mcp_pid=os.getpid(),
        paths=["app.py"],
        worktree_path=str(wt.path),
    ).acquired

    original = svc._turn_runner.run_streamed

    async def sibling_finishes_mid_turn(**kwargs: Any) -> StreamOutcome:
        (Path(wt.path) / "app.py").write_text("VALUE = 77\n", encoding="utf-8")
        registry.release("lease-sibling")
        return await original(**kwargs)

    svc._turn_runner.run_streamed = sibling_finishes_mid_turn  # type: ignore[method-assign]
    backend.prompt_hook = lambda _sid, _session: None

    result, is_err = await svc.delegate_discover(
        objective="Read-only discovery inside a worktree lane.",
        read_only=["app.py"],
        directory=str(wt.path),
    )
    assert not is_err, result.summary
    assert result.status == "completed"
    assert result.files_changed == []
    assert result.scope_violations == []
    # Archive lands in the canonical main repo root.
    assert result.artifact_path.startswith(".agents/discovery/")
    assert (tmp_path / result.artifact_path).is_file()
    await svc.client.close()


@pytest.mark.asyncio
async def test_abort_on_paused_build_releases_paused_turn_and_file_lease(tmp_path: Path) -> None:
    _init_repo(tmp_path)
    svc, backend = _wire(tmp_path)
    backend.prompt_hook = lambda _sid, _session: None
    registry = FileLeaseRegistry(tmp_path)

    async def pause_once(**kwargs: Any) -> StreamOutcome:
        return StreamOutcome(
            timed_out=False,
            since_ts=1000,
            pending_interaction=PendingInteraction(
                kind="permission",
                request_id="perm_1",
                session_id=kwargs["session_id"],
                title="Allow edit?",
            ),
        )

    svc._turn_runner.run_streamed = pause_once  # type: ignore[method-assign]

    result, is_err = await svc.delegate_build(
        objective="Pause for input then get aborted while holding the lease.",
        target_files=TargetFiles(modify=["other.py"]),
        verification=VerificationSpec(command='python -c "pass"'),
        directory=str(tmp_path),
        isolation="shared",
    )
    assert not is_err and result.status == "needs_input"
    session_id = result.session_id
    paused = svc._paused_turns[session_id]
    assert paused.lease_owner_id is not None
    assert [entry.owner_id for entry in registry.list_leases()] == [paused.lease_owner_id]

    released: list[Any] = []
    original_release_paused = svc.daemon.release_paused

    def spy_release_paused(dm: Any = None) -> None:
        released.append(dm)
        original_release_paused(dm)

    svc.daemon.release_paused = spy_release_paused  # type: ignore[method-assign]

    control = await svc.server_control("abort", session_id=session_id, directory=str(tmp_path))
    assert control.aborted is True
    assert session_id not in svc._paused_turns
    assert registry.list_leases() == ()
    assert released and released[-1] is paused.daemon_handle
    await svc.client.close()


@pytest.mark.asyncio
async def test_release_paused_turns_cleans_up_leases_and_daemon_refs_on_shutdown(tmp_path: Path) -> None:
    _init_repo(tmp_path)
    svc, backend = _wire(tmp_path)
    backend.prompt_hook = lambda _sid, _session: None
    registry = FileLeaseRegistry(tmp_path)

    async def pause_once(**kwargs: Any) -> StreamOutcome:
        return StreamOutcome(
            timed_out=False,
            since_ts=1000,
            pending_interaction=PendingInteraction(
                kind="permission",
                request_id="perm_1",
                session_id=kwargs["session_id"],
                title="Allow edit?",
            ),
        )

    svc._turn_runner.run_streamed = pause_once  # type: ignore[method-assign]

    result, is_err = await svc.delegate_build(
        objective="Pause for input and leave the lease held until shutdown.",
        target_files=TargetFiles(modify=["other.py"]),
        verification=VerificationSpec(command='python -c "pass"'),
        directory=str(tmp_path),
        isolation="shared",
    )
    assert not is_err and result.status == "needs_input"
    paused = svc._paused_turns[result.session_id]
    assert registry.list_leases() != ()

    released: list[Any] = []
    original_release_paused = svc.daemon.release_paused

    def spy_release_paused(dm: Any = None) -> None:
        released.append(dm)
        original_release_paused(dm)

    svc.daemon.release_paused = spy_release_paused  # type: ignore[method-assign]

    count = await svc.release_paused_turns()
    assert count == 1
    assert svc._paused_turns == {}
    assert registry.list_leases() == ()
    assert released and released[-1] is paused.daemon_handle
    await svc.client.close()


@pytest.mark.asyncio
async def test_abort_paused_build_without_directory_routes_to_paused_repo(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    _init_repo(repo)
    svc, backend = _wire(tmp_path)
    backend.prompt_hook = lambda _sid, _session: None
    registry = FileLeaseRegistry(repo)

    async def pause_once(**kwargs: Any) -> StreamOutcome:
        return StreamOutcome(
            timed_out=False,
            since_ts=1000,
            pending_interaction=PendingInteraction(
                kind="permission",
                request_id="perm_1",
                session_id=kwargs["session_id"],
                title="Allow edit?",
            ),
        )

    svc._turn_runner.run_streamed = pause_once  # type: ignore[method-assign]

    result, is_err = await svc.delegate_build(
        objective="Pause in a subdirectory repo then abort without directory.",
        target_files=TargetFiles(modify=["other.py"]),
        verification=VerificationSpec(command='python -c "pass"'),
        directory=str(repo),
        isolation="shared",
    )
    assert not is_err and result.status == "needs_input"
    session_id = result.session_id
    assert registry.list_leases() != ()

    seen_dirs: list[Path | None] = []

    async def fake_abort(sid: str, directory: Path | None = None) -> bool:
        seen_dirs.append(directory)
        return True

    svc.client.abort_session = fake_abort  # type: ignore[method-assign]

    control = await svc.server_control("abort", session_id=f"  {session_id}  ")
    assert control.aborted is True
    assert seen_dirs == [repo.resolve()]
    assert session_id not in svc._paused_turns
    assert registry.list_leases() == ()
    await svc.client.close()


@pytest.mark.asyncio
async def test_abort_paused_build_on_404_or_disconnect_still_releases_lease(tmp_path: Path) -> None:
    from agy_opencode_mcp.daemon.http_client import OpenCodeHTTPError

    _init_repo(tmp_path)
    svc, backend = _wire(tmp_path)
    backend.prompt_hook = lambda _sid, _session: None
    registry = FileLeaseRegistry(tmp_path)

    async def pause_once(**kwargs: Any) -> StreamOutcome:
        return StreamOutcome(
            timed_out=False,
            since_ts=1000,
            pending_interaction=PendingInteraction(
                kind="permission",
                request_id="perm_1",
                session_id=kwargs["session_id"],
                title="Allow edit?",
            ),
        )

    svc._turn_runner.run_streamed = pause_once  # type: ignore[method-assign]

    for status_code, path in ((404, "other.py"), (503, "test_app.py")):
        result, is_err = await svc.delegate_build(
            objective="Pause for input then abort while the daemon is gone.",
            target_files=TargetFiles(modify=[path]),
            verification=VerificationSpec(command='python -c "pass"'),
            directory=str(tmp_path),
            isolation="shared",
        )
        assert not is_err and result.status == "needs_input"
        session_id = result.session_id
        assert registry.list_leases() != ()

        async def failing_abort(sid: str, directory: Path | None = None) -> bool:
            raise OpenCodeHTTPError(status_code, "daemon unavailable")

        svc.client.abort_session = failing_abort  # type: ignore[method-assign]
        control = await svc.server_control("abort", session_id=session_id, directory=str(tmp_path))
        assert control.aborted is False
        assert session_id not in svc._paused_turns
        assert registry.list_leases() == ()
    await svc.client.close()
