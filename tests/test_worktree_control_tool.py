"""Tests for the `opencode_worktree_control` tool and lane lifecycle operations."""

from __future__ import annotations

import json
import os
import subprocess
from pathlib import Path

import httpx
import pytest

from agy_opencode_mcp.config import ServerConfig
from agy_opencode_mcp.contract.models import WorktreeControlResult
from agy_opencode_mcp.contract.validate import ValidationError
from agy_opencode_mcp.daemon.credentials import EphemeralCredentials
from agy_opencode_mcp.daemon.http_client import OpenCodeClient
from agy_opencode_mcp.daemon.manager import DaemonInfo, DaemonManager
from agy_opencode_mcp.server import create_server
from agy_opencode_mcp.tools.delegation import DelegationService
from agy_opencode_mcp.util.git import GitError, create_worktree_sync
from agy_opencode_mcp.util.locks import FileLeaseRegistry


def _git(repo: Path, *args: str) -> str:
    res = subprocess.run(["git", *args], cwd=repo, check=True, capture_output=True, text=True)
    return res.stdout.strip()


def _init_repo(repo: Path) -> None:
    subprocess.run(["git", "init"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.email", "t@e.com"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.name", "T"], cwd=repo, check=True, capture_output=True)
    (repo / "app.py").write_text("VALUE = 1\n", encoding="utf-8")
    (repo / "test_app.py").write_text("from app import VALUE\nassert VALUE == 2\n", encoding="utf-8")
    subprocess.run(["git", "add", "."], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "init"], cwd=repo, check=True, capture_output=True)


def _service(tmp_path: Path) -> DelegationService:
    cfg = ServerConfig.from_env(tmp_path)
    creds = EphemeralCredentials()
    creds.set_password("pw_demo")
    daemon = DaemonManager(cfg, creds)
    daemon._port = 51234

    async def fake_ensure(directory: Path | None = None, *, verify_health: bool = True) -> DaemonInfo:
        return DaemonInfo("ready", 111, 51234, "127.0.0.1", str(tmp_path), 1.0, 0, "2.5.0")

    daemon.ensure_running = fake_ensure  # type: ignore[method-assign]
    client = OpenCodeClient(
        daemon,
        transport=httpx.MockTransport(lambda _req: httpx.Response(404, json={"message": "unused"})),
    )
    return DelegationService(cfg, daemon, client)


@pytest.mark.asyncio
async def test_worktree_control_list_diff_merge_auto_commit_and_cleanup(tmp_path: Path) -> None:
    _init_repo(tmp_path)
    svc = _service(tmp_path)
    wt = create_worktree_sync(tmp_path, "lane-a")
    (Path(wt.path) / "app.py").write_text("VALUE = 2\n", encoding="utf-8")

    listed = await svc.worktree_control("list", directory=str(tmp_path))
    assert isinstance(listed, WorktreeControlResult)
    assert listed.action == "list" and listed.ok
    assert [info.lane_id for info in listed.worktrees] == ["lane-a"]
    assert listed.worktrees[0].dirty is True
    assert listed.worktrees[0].branch_name == "agy-oc/lane-a"

    diff = await svc.worktree_control("diff", lane_id="lane-a", directory=str(tmp_path))
    assert diff.action == "diff" and diff.ok
    assert diff.diff_stat is not None and "app.py" in diff.diff_stat

    merged = await svc.worktree_control(
        "merge", lane_id="lane-a", strategy="merge", directory=str(tmp_path)
    )
    assert merged.action == "merge" and merged.ok
    assert merged.merge_commit == _git(tmp_path, "rev-parse", "HEAD")
    assert (tmp_path / "app.py").read_text(encoding="utf-8") == "VALUE = 2\n"
    log = _git(tmp_path, "log", "--pretty=%s", "-3")
    assert "Worktree lane lane-a snapshot" in log
    assert "Merge worktree lane lane-a" in log

    cleaned = await svc.worktree_control("cleanup", lane_id="lane-a", directory=str(tmp_path))
    assert cleaned.action == "cleanup" and cleaned.ok and cleaned.removed
    assert not Path(wt.path).exists()
    branches = _git(tmp_path, "branch", "--list", "agy-oc/*")
    assert "agy-oc/lane-a" not in branches

    after = await svc.worktree_control("list", directory=str(tmp_path))
    assert after.worktrees == []
    await svc.client.close()


@pytest.mark.asyncio
async def test_worktree_control_squash_and_cherry_pick_report_force_cleanup(tmp_path: Path) -> None:
    _init_repo(tmp_path)
    svc = _service(tmp_path)

    # Squash merge: auto-commits the dirty lane, applies a single squashed commit.
    squash_wt = create_worktree_sync(tmp_path, "lane-sq")
    (Path(squash_wt.path) / "app.py").write_text("VALUE = 2\n", encoding="utf-8")
    squash = await svc.worktree_control(
        "merge", lane_id="lane-sq", strategy="squash", directory=str(tmp_path)
    )
    assert squash.ok and squash.merge_commit
    assert "force=True" in squash.message
    assert (tmp_path / "app.py").read_text(encoding="utf-8") == "VALUE = 2\n"
    assert "Squash worktree lane lane-sq" in _git(tmp_path, "log", "--pretty=%s", "-1")

    # Unmerged branch requires force=True on cleanup.
    with pytest.raises(GitError, match="force=True"):
        await svc.worktree_control("cleanup", lane_id="lane-sq", directory=str(tmp_path))
    forced = await svc.worktree_control(
        "cleanup", lane_id="lane-sq", force=True, directory=str(tmp_path)
    )
    assert forced.removed
    assert not Path(squash_wt.path).exists()

    # Cherry-pick strategy replays the lane commit onto main.
    cp_wt = create_worktree_sync(tmp_path, "lane-cp")
    (Path(cp_wt.path) / "app.py").write_text("VALUE = 3\n", encoding="utf-8")
    cherry = await svc.worktree_control(
        "merge", lane_id="lane-cp", strategy="cherry-pick", directory=str(tmp_path)
    )
    assert cherry.ok and cherry.merge_commit
    assert "force=True" in cherry.message
    assert (tmp_path / "app.py").read_text(encoding="utf-8") == "VALUE = 3\n"
    await svc.client.close()


@pytest.mark.asyncio
async def test_worktree_control_cleanup_blocks_on_active_lease_unless_forced(tmp_path: Path) -> None:
    _init_repo(tmp_path)
    svc = _service(tmp_path)
    wt = create_worktree_sync(tmp_path, "lane-busy")
    registry = FileLeaseRegistry(tmp_path)
    assert registry.acquire(
        owner_id="lease-active",
        mcp_pid=os.getpid(),
        paths=["app.py"],
        worktree_path=str(wt.path),
    ).acquired

    with pytest.raises(ValidationError, match="active build"):
        await svc.worktree_control("cleanup", lane_id="lane-busy", directory=str(tmp_path))
    assert Path(wt.path).is_dir()

    forced = await svc.worktree_control(
        "cleanup", lane_id="lane-busy", force=True, directory=str(tmp_path)
    )
    assert forced.removed
    assert not Path(wt.path).exists()
    assert registry.list_leases() == ()
    await svc.client.close()


@pytest.mark.asyncio
async def test_worktree_control_rejects_unknown_lane_and_missing_lane_id(tmp_path: Path) -> None:
    _init_repo(tmp_path)
    svc = _service(tmp_path)
    with pytest.raises(ValidationError, match="lane_id is required"):
        await svc.worktree_control("diff", directory=str(tmp_path))
    with pytest.raises(ValidationError, match="Unknown worktree lane"):
        await svc.worktree_control("diff", lane_id="lane-missing", directory=str(tmp_path))
    with pytest.raises(GitError):
        await svc.worktree_control("cleanup", lane_id="lane-missing", directory=str(tmp_path))
    with pytest.raises(GitError):
        await svc.worktree_control("merge", lane_id="lane-missing", directory=str(tmp_path))
    await svc.client.close()


@pytest.mark.asyncio
async def test_worktree_control_tool_reports_merge_conflict_as_structured_error(tmp_path: Path) -> None:
    _init_repo(tmp_path)
    wt = create_worktree_sync(tmp_path, "lane-conflict")
    (Path(wt.path) / "app.py").write_text("VALUE = 2\n", encoding="utf-8")
    # Main moves ahead on the same line so the merge conflicts.
    (tmp_path / "app.py").write_text("VALUE = 3\n", encoding="utf-8")
    _git(tmp_path, "add", "app.py")
    _git(tmp_path, "commit", "-m", "main change")

    server = create_server(ServerConfig.from_env(tmp_path))
    conflict_res = await server.call_tool(
        "opencode_worktree_control",
        {"action": "merge", "lane_id": "lane-conflict", "directory": str(tmp_path)},
    )
    assert conflict_res.is_error is True  # type: ignore[union-attr]
    payload = json.loads(conflict_res.content[0].text)  # type: ignore[union-attr]
    assert "error" in payload
    assert "conflicting files" in payload["error"]
    assert "app.py" in payload["error"]
    # Merge was aborted and the main tree is clean.
    assert (tmp_path / "app.py").read_text(encoding="utf-8") == "VALUE = 3\n"
    assert _git(tmp_path, "status", "--porcelain") == ""

    ok_res = await server.call_tool(
        "opencode_worktree_control",
        {"action": "list", "directory": str(tmp_path)},
    )
    assert ok_res.is_error is False  # type: ignore[union-attr]
    listed = json.loads(ok_res.content[0].text)  # type: ignore[union-attr]
    assert listed["action"] == "list"
    assert [item["lane_id"] for item in listed["worktrees"]] == ["lane-conflict"]

    missing = await server.call_tool(
        "opencode_worktree_control",
        {"action": "diff", "directory": str(tmp_path)},
    )
    assert missing.is_error is True  # type: ignore[union-attr]
    assert "lane_id is required" in json.loads(missing.content[0].text)["error"]  # type: ignore[union-attr]


@pytest.mark.asyncio
async def test_merge_rejects_active_leased_lane_unless_forced(tmp_path: Path) -> None:
    _init_repo(tmp_path)
    svc = _service(tmp_path)
    wt = create_worktree_sync(tmp_path, "lane-active")
    (Path(wt.path) / "app.py").write_text("VALUE = 2\n", encoding="utf-8")
    registry = FileLeaseRegistry(tmp_path)
    assert registry.acquire(
        owner_id="lease-active",
        mcp_pid=os.getpid(),
        paths=["app.py"],
        worktree_path=str(wt.path),
    ).acquired
    branch_before = _git(tmp_path, "rev-parse", "agy-oc/lane-active")

    with pytest.raises(ValidationError, match="active build"):
        await svc.worktree_control("merge", lane_id="lane-active", directory=str(tmp_path))
    # Rejected before merge_worktree ran, so the lane was not auto-committed.
    assert _git(tmp_path, "rev-parse", "agy-oc/lane-active") == branch_before
    assert (tmp_path / "app.py").read_text(encoding="utf-8") == "VALUE = 1\n"

    forced = await svc.worktree_control(
        "merge", lane_id="lane-active", force=True, directory=str(tmp_path)
    )
    assert forced.ok and forced.merge_commit
    assert (tmp_path / "app.py").read_text(encoding="utf-8") == "VALUE = 2\n"
    registry.release("lease-active")
    await svc.client.close()


@pytest.mark.asyncio
async def test_merge_does_not_auto_commit_lane_when_main_is_dirty(tmp_path: Path) -> None:
    _init_repo(tmp_path)
    svc = _service(tmp_path)
    wt = create_worktree_sync(tmp_path, "lane-dirty")
    (Path(wt.path) / "app.py").write_text("VALUE = 2\n", encoding="utf-8")
    branch_before = _git(tmp_path, "rev-parse", "agy-oc/lane-dirty")
    (tmp_path / "scratch.txt").write_text("uncommitted main change\n", encoding="utf-8")

    with pytest.raises(GitError, match="Main working tree has uncommitted changes"):
        await svc.worktree_control("merge", lane_id="lane-dirty", directory=str(tmp_path))
    assert _git(tmp_path, "rev-parse", "agy-oc/lane-dirty") == branch_before
    assert _git(tmp_path, "log", "--pretty=%s", "-1", "agy-oc/lane-dirty") == "init"
    assert (tmp_path / "app.py").read_text(encoding="utf-8") == "VALUE = 1\n"

    forced = await svc.worktree_control(
        "merge", lane_id="lane-dirty", force=True, directory=str(tmp_path)
    )
    assert forced.ok and forced.merge_commit
    assert (tmp_path / "app.py").read_text(encoding="utf-8") == "VALUE = 2\n"
    assert "Worktree lane lane-dirty snapshot" in _git(tmp_path, "log", "--pretty=%s", "-2")
    await svc.client.close()
