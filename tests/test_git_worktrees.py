"""Tests for content-hashed snapshots and managed Git worktree operations."""

from __future__ import annotations

import subprocess
from pathlib import Path

import pytest

from agy_opencode_mcp.util.git import (
    GitError,
    create_worktree,
    list_worktrees,
    merge_worktree,
    remove_worktree,
    snapshot_working_tree,
    validate_base_ref_sync,
    validate_lane_id,
    worktree_diff_stat,
)


def _git(repo: Path, *args: str) -> str:
    res = subprocess.run(["git", *args], cwd=repo, check=True, capture_output=True, text=True)
    return res.stdout.strip()


def _init_repo(repo: Path) -> None:
    subprocess.run(["git", "init"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.email", "t@e.com"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.name", "T"], cwd=repo, check=True, capture_output=True)
    (repo / ".gitignore").write_text("ignored_dir/\n", encoding="utf-8")
    (repo / "src").mkdir()
    (repo / "src" / "app.py").write_text("VALUE = 1\n", encoding="utf-8")
    (repo / "src" / "other.py").write_text("OTHER = 1\n", encoding="utf-8")
    subprocess.run(["git", "add", "."], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "init"], cwd=repo, check=True, capture_output=True)


@pytest.mark.asyncio
async def test_snapshot_hashes_content_and_catches_pre_dirty_edits(tmp_path: Path) -> None:
    _init_repo(tmp_path)
    dirty = tmp_path / "dirty_before.txt"
    dirty.write_text("user edit\n", encoding="utf-8")

    pre = await snapshot_working_tree(tmp_path)
    assert "dirty_before.txt" in pre
    assert pre["dirty_before.txt"].startswith("sha256:")

    # Re-snapshot with no changes produces identical hashes.
    assert await snapshot_working_tree(tmp_path) == pre

    # Pre-dirty file edited by the worker -> hash changes.
    dirty.write_text("worker edit\n", encoding="utf-8")
    (tmp_path / "new_file.py").write_text("NEW = 1\n", encoding="utf-8")
    post = await snapshot_working_tree(tmp_path)
    assert post["dirty_before.txt"] != pre["dirty_before.txt"]
    assert post["new_file.py"].startswith("sha256:")
    assert "new_file.py" not in pre

    # Deleted tracked file -> <MISSING>; deleted untracked file drops out of the snapshot.
    (tmp_path / "src" / "app.py").unlink()
    dirty.unlink()
    after_delete = await snapshot_working_tree(tmp_path)
    assert after_delete["src/app.py"] == "<MISSING>"
    assert "src/app.py" not in pre
    assert "dirty_before.txt" not in after_delete


def test_lane_and_base_ref_validation(tmp_path: Path) -> None:
    _init_repo(tmp_path)
    assert validate_lane_id("lane-1_ok.py") == "lane-1_ok.py"
    for bad in ("", "../escape", "-leading", "has space", "a" * 65, "bad/slash"):
        with pytest.raises(GitError):
            validate_lane_id(bad)

    assert validate_base_ref_sync(tmp_path, "HEAD") == "HEAD"
    for bad in ("", "--help", "does-not-exist", "HEAD with space"):
        with pytest.raises(GitError):
            validate_base_ref_sync(tmp_path, bad)


@pytest.mark.asyncio
async def test_worktree_create_list_diff_stat_merge_and_remove(tmp_path: Path) -> None:
    _init_repo(tmp_path)
    entry = await create_worktree(tmp_path, "lane-a")
    common = tmp_path / ".git" / "agy-opencode-worktrees"
    assert entry.path == (common / "lane-a").resolve()
    assert entry.branch_name == "agy-oc/lane-a"
    assert entry.path.is_dir()

    # Idempotent reuse.
    again = await create_worktree(tmp_path, "lane-a")
    assert again.path == entry.path

    listed = await list_worktrees(tmp_path)
    assert [item.lane_id for item in listed] == ["lane-a"]
    assert listed[0].branch_name == "agy-oc/lane-a"

    # Worker leaves edits uncommitted in the worktree.
    (entry.path / "src" / "app.py").write_text("VALUE = 2\n", encoding="utf-8")
    (entry.path / "src" / "new.py").write_text("NEW = 1\n", encoding="utf-8")
    stat = await worktree_diff_stat(entry.path, base_ref="HEAD")
    assert "src/app.py" in stat
    assert "Untracked: src/new.py" in stat
    assert (await list_worktrees(tmp_path))[0].dirty is True

    merge_commit = await merge_worktree(tmp_path, "lane-a", strategy="merge")
    assert len(merge_commit) == 40
    # Auto-commit happened on the lane branch before merge; worktree is clean afterwards.
    assert _git(entry.path, "status", "--porcelain") == ""
    assert _git(entry.path, "log", "-1", "--pretty=%s") == "Worktree lane lane-a snapshot"
    # Main repo received the changes via a no-ff merge commit.
    assert (tmp_path / "src" / "app.py").read_text(encoding="utf-8") == "VALUE = 2\n"
    assert (tmp_path / "src" / "new.py").read_text(encoding="utf-8") == "NEW = 1\n"
    assert _git(tmp_path, "log", "-1", "--pretty=%s") == "Merge worktree lane lane-a"
    parents = _git(tmp_path, "rev-list", "--parents", "-n", "1", "HEAD").split()
    assert len(parents) == 3

    await remove_worktree(tmp_path, "lane-a")
    assert not entry.path.exists()
    assert await list_worktrees(tmp_path) == []
    assert _git(tmp_path, "branch", "--list", "agy-oc/lane-a") == ""


@pytest.mark.asyncio
async def test_worktree_squash_and_cherry_pick_strategies(tmp_path: Path) -> None:
    _init_repo(tmp_path)
    await create_worktree(tmp_path, "lane-squash")
    wt = tmp_path / ".git" / "agy-opencode-worktrees" / "lane-squash"
    (wt / "src" / "app.py").write_text("VALUE = 3\n", encoding="utf-8")
    squash_commit = await merge_worktree(tmp_path, "lane-squash", strategy="squash")
    assert len(squash_commit) == 40
    assert (tmp_path / "src" / "app.py").read_text(encoding="utf-8") == "VALUE = 3\n"
    assert _git(tmp_path, "log", "-1", "--pretty=%s") == "Squash worktree lane lane-squash"
    # Unmerged branch requires force=True on cleanup.
    with pytest.raises(GitError, match="force=True"):
        await remove_worktree(tmp_path, "lane-squash")
    await remove_worktree(tmp_path, "lane-squash", force=True)
    assert not wt.exists()

    await create_worktree(tmp_path, "lane-cp")
    wt2 = tmp_path / ".git" / "agy-opencode-worktrees" / "lane-cp"
    (wt2 / "src" / "other.py").write_text("OTHER = 9\n", encoding="utf-8")
    cp_commit = await merge_worktree(tmp_path, "lane-cp", strategy="cherry-pick")
    assert len(cp_commit) == 40
    assert (tmp_path / "src" / "other.py").read_text(encoding="utf-8") == "OTHER = 9\n"
    assert _git(tmp_path, "log", "-1", "--pretty=%s") == "Worktree lane lane-cp snapshot"
    await remove_worktree(tmp_path, "lane-cp", force=True)


@pytest.mark.asyncio
async def test_merge_worktree_rejects_no_changes_dirty_main_and_conflicts(tmp_path: Path) -> None:
    _init_repo(tmp_path)
    await create_worktree(tmp_path, "lane-empty")
    with pytest.raises(GitError, match="no changes to merge"):
        await merge_worktree(tmp_path, "lane-empty")

    # Dirty main working tree blocks merge unless force=True.
    await create_worktree(tmp_path, "lane-dirty")
    wt = tmp_path / ".git" / "agy-opencode-worktrees" / "lane-dirty"
    (wt / "src" / "app.py").write_text("VALUE = 4\n", encoding="utf-8")
    (tmp_path / "untracked_main.txt").write_text("main dirt\n", encoding="utf-8")
    with pytest.raises(GitError, match="uncommitted changes"):
        await merge_worktree(tmp_path, "lane-dirty")
    await merge_worktree(tmp_path, "lane-dirty", force=True)
    assert (tmp_path / "src" / "app.py").read_text(encoding="utf-8") == "VALUE = 4\n"
    (tmp_path / "untracked_main.txt").unlink()

    # Merge conflict aborts cleanly and reports conflicting files.
    await create_worktree(tmp_path, "lane-conflict")
    wt_c = tmp_path / ".git" / "agy-opencode-worktrees" / "lane-conflict"
    (wt_c / "src" / "app.py").write_text("VALUE = 'lane'\n", encoding="utf-8")
    (tmp_path / "src" / "app.py").write_text("VALUE = 'main'\n", encoding="utf-8")
    _git(tmp_path, "add", "src/app.py")
    _git(tmp_path, "commit", "-m", "main edit")
    head_before = _git(tmp_path, "rev-parse", "HEAD")
    with pytest.raises(GitError, match="conflicting files: src/app.py"):
        await merge_worktree(tmp_path, "lane-conflict")
    assert _git(tmp_path, "rev-parse", "HEAD") == head_before
    assert _git(tmp_path, "status", "--porcelain") == ""


@pytest.mark.asyncio
async def test_create_worktree_errors_for_existing_branch_without_worktree(tmp_path: Path) -> None:
    _init_repo(tmp_path)
    _git(tmp_path, "branch", "agy-oc/orphan")
    with pytest.raises(GitError, match="already exists without a registered worktree"):
        await create_worktree(tmp_path, "orphan")
    with pytest.raises(GitError, match="Unknown worktree lane"):
        await remove_worktree(tmp_path, "missing-lane")


def test_verify_lock_path_is_scoped_per_working_tree(tmp_path: Path) -> None:
    from agy_opencode_mcp.util.git import verify_lock_path

    common = tmp_path / ".git"
    wt_a = tmp_path / "wt-a"
    wt_b = tmp_path / "wt-b"

    main_lock = verify_lock_path(common, tmp_path, tmp_path)
    assert main_lock == common / "agy-opencode-verify.lock"
    lock_a = verify_lock_path(common, wt_a, tmp_path)
    lock_b = verify_lock_path(common, wt_b, tmp_path)
    assert lock_a is not None and lock_b is not None
    assert lock_a.name.startswith("agy-opencode-verify-") and lock_a.name.endswith(".lock")
    assert lock_a != main_lock and lock_b != main_lock and lock_a != lock_b
    assert verify_lock_path(None, tmp_path, tmp_path) is None
    import os

    if os.name == "nt":
        # Windows drive-letter casing is normalized before hashing.
        assert verify_lock_path(common, Path(str(wt_a).upper()), tmp_path) == lock_a


@pytest.mark.asyncio
async def test_merge_worktree_skips_planted_git_hooks(tmp_path: Path) -> None:
    _init_repo(tmp_path)
    marker = tmp_path / "hook_ran.txt"
    hooks_dir = tmp_path / ".git" / "hooks"
    hooks_dir.mkdir(parents=True, exist_ok=True)
    for hook_name in ("pre-commit", "post-commit", "pre-merge-commit", "post-merge"):
        hook = hooks_dir / hook_name
        hook.write_text(
            f"#!/bin/sh\necho {hook_name} >> \"{marker.as_posix()}\"\nexit 1\n",
            encoding="utf-8",
        )
        hook.chmod(0o755)

    for lane, strategy in (("lane-hook-merge", "merge"), ("lane-hook-squash", "squash")):
        entry = await create_worktree(tmp_path, lane)
        (entry.path / "src" / "app.py").write_text(f"VALUE = '{lane}'\n", encoding="utf-8")
        commit_sha = await merge_worktree(tmp_path, lane, strategy=strategy)  # type: ignore[arg-type]
        assert len(commit_sha) == 40
        assert not marker.exists()
        await remove_worktree(tmp_path, lane, force=True)


def test_run_git_uses_ephemeral_hooks_dir_for_filter_capable_commands(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import agy_opencode_mcp.util.git as git_mod

    observed: list[tuple[list[str], str, bool]] = []

    def _extract_hooks_path(cmd: list[str]) -> str:
        for idx, token in enumerate(cmd[:-1]):
            if token == "-c" and cmd[idx + 1].startswith("core.hooksPath="):
                return cmd[idx + 1].split("=", 1)[1]
        raise AssertionError(f"Missing core.hooksPath override in {cmd!r}")

    def fake_run(cmd: list[str], **kwargs: object) -> subprocess.CompletedProcess[bytes]:
        del kwargs
        hooks_path = _extract_hooks_path(cmd)
        hp = Path(hooks_path)
        exists_during = hp.is_dir()
        if exists_during:
            assert list(hp.iterdir()) == []
            assert not hp.is_relative_to(tmp_path.resolve())
            assert "\\" not in hooks_path
            # Simulate git-lfs writing its hook stubs into core.hooksPath during filter-process.
            for hook_name in ("post-checkout", "post-commit", "post-merge", "pre-push"):
                (hp / hook_name).write_text("#!/bin/sh\n", encoding="utf-8")
        observed.append((list(cmd), hooks_path, exists_during))
        return subprocess.CompletedProcess(args=cmd, returncode=0, stdout=b"", stderr=b"")

    monkeypatch.setattr(subprocess, "run", fake_run)

    # Filter-capable / checkout / mutating commands get distinct ephemeral empty dirs, deleted after exit.
    filter_cmds = [
        ["worktree", "add", "-b", "agy-oc/lane-lfs", str(tmp_path / "wt"), "HEAD"],
        ["add", "-A"],
        ["commit", "--no-verify", "-m", "snapshot"],
        ["merge", "--no-ff", "--no-verify", "agy-oc/lane-lfs"],
        ["cherry-pick", "abc..def"],
        ["reset", "--merge"],
        ["status", "--porcelain"],
        ["diff", "--name-only", "-z", "HEAD"],
    ]
    for args in filter_cmds:
        git_mod._run_git(tmp_path, args)

    seen_dirs: set[str] = set()
    for cmd, hooks_path, exists_during in observed:
        assert "core.fsmonitor=false" in cmd
        assert exists_during is True
        assert not Path(hooks_path).exists()
        seen_dirs.add(hooks_path)
    assert len(seen_dirs) == len(filter_cmds)
    assert not (tmp_path / "dev" / "null").exists()

    # Pure plumbing commands keep the null-device override without creating a temp dir.
    observed.clear()
    plumbing_cmds = [
        ["rev-parse", "--verify", "HEAD"],
        ["check-ignore", "-q", "--", "src/app.py"],
        ["worktree", "list", "--porcelain"],
        ["worktree", "remove", str(tmp_path / "wt")],
        ["worktree", "prune"],
        ["branch", "-d", "agy-oc/lane-lfs"],
    ]
    for args in plumbing_cmds:
        git_mod._run_git(tmp_path, args)

    for cmd, hooks_path, exists_during in observed:
        assert "core.fsmonitor=false" in cmd
        assert hooks_path == git_mod._DISABLED_HOOKS_PATH
        assert exists_during is False

    # Ephemeral directory is still cleaned up when subprocess.run raises TimeoutExpired.
    timeout_hooks_paths: list[str] = []

    def fake_timeout(cmd: list[str], **kwargs: object) -> subprocess.CompletedProcess[bytes]:
        del kwargs
        hp = _extract_hooks_path(cmd)
        timeout_hooks_paths.append(hp)
        assert Path(hp).is_dir()
        raise subprocess.TimeoutExpired(cmd=cmd, timeout=15)

    monkeypatch.setattr(subprocess, "run", fake_timeout)
    with pytest.raises(subprocess.TimeoutExpired):
        git_mod._run_git(tmp_path, ["worktree", "add", "-b", "b", str(tmp_path / "wt2"), "HEAD"])
    assert len(timeout_hooks_paths) == 1
    assert not Path(timeout_hooks_paths[0]).exists()
