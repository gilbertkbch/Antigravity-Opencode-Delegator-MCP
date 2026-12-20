"""Live Phase 3 check: OpenCode `parentID` location behavior for swarm workers.

Verifies against the installed opencode binary that:
- creating a child session with `parentID` in the parent's own directory keeps the child in
  that directory;
- OpenCode relocates a cross-tree child created WITH `parentID` to the parent's directory,
  which is why `WorkerManager._resolve_parent_link` omits `parentID` for cross-tree workers;
- creating the same cross-tree child WITHOUT `parentID` keeps it in the worker's repository.
"""

from __future__ import annotations

import subprocess
from pathlib import Path

import pytest

from agy_opencode_mcp.config import ServerConfig
from agy_opencode_mcp.daemon.http_client import OpenCodeClient
from agy_opencode_mcp.daemon.manager import (
    DaemonManager,
    DaemonStartupError,
    resolve_opencode_binary,
)


def _make_repo(path: Path, name: str) -> Path:
    path.mkdir(parents=True, exist_ok=True)
    subprocess.run(["git", "init", "-q"], cwd=path, check=True)
    subprocess.run(["git", "config", "user.email", "t@example.com"], cwd=path, check=True)
    subprocess.run(["git", "config", "user.name", "T"], cwd=path, check=True)
    (path / "README.md").write_text(f"# {name}\n", encoding="utf-8")
    subprocess.run(["git", "add", "."], cwd=path, check=True)
    subprocess.run(["git", "commit", "-q", "-m", "init"], cwd=path, check=True)
    return path


@pytest.mark.asyncio
async def test_live_parent_id_same_tree_preserves_location_and_cross_tree_guard(
    tmp_path: Path,
) -> None:
    try:
        resolve_opencode_binary()
    except DaemonStartupError:
        pytest.skip("opencode CLI not installed")

    repo_a = _make_repo(tmp_path / "repo_a", "repo_a")
    repo_b = _make_repo(tmp_path / "repo_b", "repo_b")
    cfg = ServerConfig.from_env(repo_a)
    dm = DaemonManager(cfg)
    client = OpenCodeClient(dm)
    try:
        info = await dm.ensure_running(repo_a)
        assert info.state == "ready"

        parent = await client.create_session(title="swarm-parent", directory=repo_a)
        parent_id = str(parent["id"])
        parent_meta = await client.get_session(parent_id, directory=repo_a)
        assert Path(parent_meta["location"]["directory"]).resolve() == repo_a.resolve()

        child_same = await client.create_session(
            title="swarm-child-same-tree", directory=repo_a, parent_id=parent_id
        )
        assert Path(child_same["location"]["directory"]).resolve() == repo_a.resolve()

        # Raw API probe: OpenCode relocates a cross-tree child that carries `parentID` to the
        # parent's directory. The worker parent-link guard therefore omits `parentID` cross-tree.
        raw_cross = await client.create_session(
            title="swarm-child-cross-raw", directory=repo_b, parent_id=parent_id
        )
        raw_cross_dir = Path(raw_cross["location"]["directory"]).resolve()
        assert raw_cross_dir == repo_a.resolve(), (
            "OpenCode cross-tree parentID behavior changed; child landed in "
            f"{raw_cross_dir} instead of the parent's {repo_a.resolve()}"
        )

        # What the guard does cross-tree: omit parentID so the child stays in repo_b.
        child_guarded = await client.create_session(
            title="swarm-child-cross-guarded", directory=repo_b
        )
        assert Path(child_guarded["location"]["directory"]).resolve() == repo_b.resolve()
    finally:
        await client.close()
        await dm.stop()
