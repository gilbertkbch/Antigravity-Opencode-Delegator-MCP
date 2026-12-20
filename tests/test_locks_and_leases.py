"""Tests for cross-process OS file locks and the cross-process file lease registry."""

from __future__ import annotations

import asyncio
import json
import os
import subprocess
import time
from pathlib import Path

import pytest

from agy_opencode_mcp.util.locks import (
    CrossProcessFileLock,
    FileLeaseRegistry,
    FileLockTimeoutError,
)


def _init_git_repo(repo: Path) -> None:
    subprocess.run(["git", "init"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.email", "t@e.com"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.name", "T"], cwd=repo, check=True, capture_output=True)
    (repo / "app.py").write_text("VALUE = 1\n", encoding="utf-8")
    subprocess.run(["git", "add", "."], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "init"], cwd=repo, check=True, capture_output=True)


def test_cross_process_file_lock_mutual_exclusion_and_timeout(tmp_path: Path) -> None:
    lock_path = tmp_path / "locks" / "demo.lock"
    holder = CrossProcessFileLock(lock_path, poll_interval_s=0.01, timeout_s=0.5)
    contender = CrossProcessFileLock(lock_path, poll_interval_s=0.01, timeout_s=0.05)

    holder.acquire_sync()
    assert holder.held
    with pytest.raises(FileLockTimeoutError):
        contender.acquire_sync(timeout_s=0.05)

    holder.release_sync()
    assert not holder.held
    contender.acquire_sync(timeout_s=1.0)
    assert contender.held
    contender.release_sync()


@pytest.mark.asyncio
async def test_cross_process_file_lock_async_and_payload_roundtrip(tmp_path: Path) -> None:
    lock_path = tmp_path / "demo-async.lock"
    first = CrossProcessFileLock(lock_path, poll_interval_s=0.01, timeout_s=0.5)
    second = CrossProcessFileLock(lock_path, poll_interval_s=0.01, timeout_s=0.05)

    async with first:
        first.write_all(b'{"hello": "world"}')
        with pytest.raises(FileLockTimeoutError):
            await second.acquire(timeout_s=0.05)
        assert first.read_all() == b'{"hello": "world"}'

    async with second:
        assert second.read_all() == b'{"hello": "world"}'
        second.write_all(b'{"v": 2}')

    with CrossProcessFileLock(lock_path) as third:
        assert third.read_all() == b'{"v": 2}'


def test_file_lease_registry_acquire_conflict_release_and_json_shape(tmp_path: Path) -> None:
    _init_git_repo(tmp_path)
    registry = FileLeaseRegistry(tmp_path)
    pid = os.getpid()

    first = registry.acquire(owner_id="lease-a", mcp_pid=pid, paths=["app.py"], worktree_path=None)
    assert first.acquired
    state_path = tmp_path / ".git" / "agy-opencode-leases.json"
    data = json.loads(state_path.read_text(encoding="utf-8"))
    assert data["version"] == 1
    entry = data["leases"][0]
    assert set(entry) == {
        "owner_id",
        "mcp_pid",
        "paths",
        "worktree_path",
        "acquired_at",
        "heartbeat_at",
    }
    assert entry["paths"] == ["app.py"]
    assert entry["worktree_path"] is None
    assert entry["mcp_pid"] == pid

    conflict = registry.acquire(owner_id="lease-b", mcp_pid=pid, paths=["app.py", "other.py"], worktree_path=None)
    assert not conflict.acquired
    assert conflict.conflicting_paths == ("app.py",)
    assert conflict.conflicting_owners == ("lease-a",)
    assert registry.has_active_builds()

    assert registry.heartbeat("lease-a")
    assert registry.release("lease-a")
    assert not registry.has_active_builds()
    data = json.loads(state_path.read_text(encoding="utf-8"))
    assert data["leases"] == []
    assert len(data["recent_releases"]) == 1
    recent = data["recent_releases"][0]
    assert recent["owner_id"] == "lease-a"
    assert recent["paths"] == ["app.py"]
    assert recent["worktree_path"] is None
    assert recent["released_at"] >= recent["acquired_at"]


def test_file_lease_registry_same_worktree_conflicts_but_other_trees_do_not(tmp_path: Path) -> None:
    _init_git_repo(tmp_path)
    registry = FileLeaseRegistry(tmp_path)
    pid = os.getpid()
    wt1 = str(tmp_path / "wt-one")
    wt2 = str(tmp_path / "wt-two")

    assert registry.acquire(owner_id="lease-1", mcp_pid=pid, paths=["app.py"], worktree_path=wt1).acquired
    same_tree = registry.acquire(owner_id="lease-2", mcp_pid=pid, paths=["app.py"], worktree_path=wt1)
    assert not same_tree.acquired
    assert same_tree.conflicting_paths == ("app.py",)
    assert same_tree.conflicting_owners == ("lease-1",)

    other_tree = registry.acquire(owner_id="lease-3", mcp_pid=pid, paths=["app.py"], worktree_path=wt2)
    assert other_tree.acquired
    shared_tree = registry.acquire(owner_id="lease-4", mcp_pid=pid, paths=["app.py"], worktree_path=None)
    assert shared_tree.acquired

    # Active shared sibling paths never include worktree-bound leases.
    assert registry.active_sibling_paths(exclude_owner_id="lease-4") == set()
    assert registry.active_sibling_paths(exclude_owner_id="lease-1") == {"app.py"}
    assert registry.acquire(owner_id="lease-5", mcp_pid=pid, paths=["extra.py"], worktree_path=None).acquired
    assert registry.active_sibling_paths(exclude_owner_id="lease-4") == {"extra.py"}
    assert registry.active_sibling_paths(exclude_owner_id="lease-5") == {"app.py"}


def test_file_lease_registry_auto_upgrade_signal_and_dead_pid_reaping(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _init_git_repo(tmp_path)
    registry = FileLeaseRegistry(tmp_path)
    pid = os.getpid()

    # No active builds -> auto lease acquires shared.
    ok = registry.acquire(
        owner_id="lease-auto", mcp_pid=pid, paths=["app.py"], worktree_path=None, upgrade_if_active=True
    )
    assert ok.acquired and not ok.auto_upgrade
    registry.release("lease-auto")

    # Active sibling build (even on disjoint paths) -> auto upgrade signal.
    assert registry.acquire(owner_id="lease-sib", mcp_pid=pid, paths=["other.py"], worktree_path=None).acquired
    upgrade = registry.acquire(
        owner_id="lease-auto2", mcp_pid=pid, paths=["app.py"], worktree_path=None, upgrade_if_active=True
    )
    assert not upgrade.acquired
    assert upgrade.auto_upgrade

    # Explicit shared (upgrade_if_active=False) fails fast instead on an overlapping path.
    explicit = registry.acquire(
        owner_id="lease-shared", mcp_pid=pid, paths=["other.py"], worktree_path=None, upgrade_if_active=False
    )
    assert not explicit.acquired and not explicit.auto_upgrade
    assert explicit.conflicting_paths == ("other.py",)
    # Disjoint paths in the same tree are allowed for explicit shared leases.
    disjoint = registry.acquire(
        owner_id="lease-disjoint", mcp_pid=pid, paths=["app.py"], worktree_path=None, upgrade_if_active=False
    )
    assert disjoint.acquired and not disjoint.auto_upgrade
    registry.release("lease-disjoint")

    # Dead-PID reaping removes stale leases.
    monkeypatch.setattr("agy_opencode_mcp.util.locks.is_pid_alive", lambda _pid: False)
    assert not registry.has_active_builds()
    assert registry.list_leases() == ()

    # Fail-safe: a crashing liveness probe must keep leases rather than reap them.
    monkeypatch.setattr("agy_opencode_mcp.util.locks.is_pid_alive", lambda _pid: True)
    assert registry.acquire(owner_id="lease-live", mcp_pid=pid, paths=["app.py"], worktree_path=None).acquired

    def _boom(_pid: int) -> bool:
        raise RuntimeError("probe failed")

    monkeypatch.setattr("agy_opencode_mcp.util.locks.is_pid_alive", _boom)
    assert registry.has_active_builds()
    assert [entry.owner_id for entry in registry.list_leases()] == ["lease-live"]


def test_sibling_paths_overlapping_retains_recently_released_leases(tmp_path: Path) -> None:
    _init_git_repo(tmp_path)
    registry = FileLeaseRegistry(tmp_path)
    pid = os.getpid()

    assert registry.acquire(owner_id="lease-sib", mcp_pid=pid, paths=["app.py"], worktree_path=None).acquired
    since = time.time() - 1.0
    assert registry.release("lease-sib")

    # Released after the turn started -> still attributed to the sibling.
    assert registry.sibling_paths_overlapping(exclude_owner_id="me", since=since, worktree_path=None) == {"app.py"}
    # Released before the turn started -> not attributed.
    assert registry.sibling_paths_overlapping(exclude_owner_id="me", since=time.time() + 60, worktree_path=None) == set()
    # Own lease is never a sibling.
    assert registry.sibling_paths_overlapping(exclude_owner_id="lease-sib", since=since, worktree_path=None) == set()
    # Different tree does not match.
    assert (
        registry.sibling_paths_overlapping(
            exclude_owner_id="me", since=since, worktree_path=str(tmp_path / "wt-x")
        )
        == set()
    )


def test_recent_releases_are_bounded_and_pruned_by_retention(tmp_path: Path) -> None:
    _init_git_repo(tmp_path)
    pid = os.getpid()
    capped = FileLeaseRegistry(tmp_path, retention_s=3600.0, recent_cap=2)
    for index in range(4):
        owner = f"lease-{index}"
        assert capped.acquire(owner_id=owner, mcp_pid=pid, paths=["app.py"], worktree_path=None).acquired
        assert capped.release(owner)
    state = json.loads((tmp_path / ".git" / "agy-opencode-leases.json").read_text(encoding="utf-8"))
    assert len(state["recent_releases"]) == 2
    assert [item["owner_id"] for item in state["recent_releases"]] == ["lease-2", "lease-3"]

    short = FileLeaseRegistry(tmp_path, retention_s=0.05)
    assert short.acquire(owner_id="lease-short", mcp_pid=pid, paths=["app.py"], worktree_path=None).acquired
    assert short.release("lease-short")
    time.sleep(0.12)
    assert short.list_leases() == ()
    state = json.loads((tmp_path / ".git" / "agy-opencode-leases.json").read_text(encoding="utf-8"))
    assert state["recent_releases"] == []


def test_file_lease_registry_recovers_from_corrupt_state_file(tmp_path: Path) -> None:
    _init_git_repo(tmp_path)
    state_path = tmp_path / ".git" / "agy-opencode-leases.json"
    state_path.write_text("{not-json", encoding="utf-8")
    registry = FileLeaseRegistry(tmp_path)
    assert not registry.has_active_builds()
    assert registry.acquire(owner_id="lease-a", mcp_pid=os.getpid(), paths=["app.py"], worktree_path=None).acquired
    data = json.loads(state_path.read_text(encoding="utf-8"))
    assert data["leases"][0]["owner_id"] == "lease-a"


def test_leases_are_scoped_per_working_tree_and_managed_lanes_are_exclusive(tmp_path: Path) -> None:
    _init_git_repo(tmp_path)
    registry = FileLeaseRegistry(tmp_path)
    pid = os.getpid()
    wt_a = str(tmp_path / "wt-a")
    wt_b = str(tmp_path / "wt-b")

    assert registry.acquire(owner_id="lease-a", mcp_pid=pid, paths=["app.py"], worktree_path=wt_a).acquired

    # has_active_builds is scoped to the requested tree.
    assert registry.has_active_builds(worktree_path=wt_a)
    assert not registry.has_active_builds(worktree_path=wt_b)
    assert not registry.has_active_builds()

    # A different external linked worktree acquires without auto-upgrade despite wt-a being busy.
    other = registry.acquire(
        owner_id="lease-b",
        mcp_pid=pid,
        paths=["app.py"],
        worktree_path=wt_b,
        upgrade_if_active=True,
    )
    assert other.acquired and not other.auto_upgrade

    # Same-tree auto lease still signals auto-upgrade.
    same_tree = registry.acquire(
        owner_id="lease-a2",
        mcp_pid=pid,
        paths=["other.py"],
        worktree_path=wt_a,
        upgrade_if_active=True,
    )
    assert not same_tree.acquired and same_tree.auto_upgrade

    # Managed worktree lanes are single-writer exclusive even for disjoint files.
    lane_one = str(tmp_path / ".git" / "agy-opencode-worktrees" / "lane-one")
    lane_two = str(tmp_path / ".git" / "agy-opencode-worktrees" / "lane-two")
    assert registry.acquire(owner_id="lane-a1", mcp_pid=pid, paths=["app.py"], worktree_path=lane_one).acquired
    disjoint = registry.acquire(owner_id="lane-a2", mcp_pid=pid, paths=["other.py"], worktree_path=lane_one)
    assert not disjoint.acquired and not disjoint.auto_upgrade
    assert disjoint.conflicting_paths == ("other.py",)
    assert disjoint.conflicting_owners == ("lane-a1",)
    assert registry.acquire(owner_id="lane-b1", mcp_pid=pid, paths=["app.py"], worktree_path=lane_two).acquired
    assert registry.has_active_builds(worktree_path=lane_one)
    assert not registry.has_active_builds()
