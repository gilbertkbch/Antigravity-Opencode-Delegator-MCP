"""Tests for Layer 2 boundary validation and git-tree Scope Guard."""

from __future__ import annotations

import dataclasses
import subprocess
from pathlib import Path

import pytest

from agy_opencode_mcp.config import ServerConfig
from agy_opencode_mcp.contract.models import LimitsSpec, ModelSpec, TargetFiles, VerificationSpec
from agy_opencode_mcp.contract.scope_guard import evaluate_scope
from agy_opencode_mcp.contract.validate import ValidationError, validate_build_order, validate_discover_order
from agy_opencode_mcp.daemon.http_client import OpenCodeHTTPError
from agy_opencode_mcp.util.git import (
    create_worktree_sync,
    parse_porcelain_z,
    snapshot_working_tree,
)


def _init_git_repo(repo: Path) -> None:
    subprocess.run(["git", "init"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.email", "test@example.com"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.name", "Test"], cwd=repo, check=True, capture_output=True)
    (repo / ".gitignore").write_text("ignored_dir/\n*.log\n", encoding="utf-8")
    (repo / "src").mkdir()
    (repo / "src" / "app.py").write_text("print('ok')\n", encoding="utf-8")
    subprocess.run(["git", "add", "."], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "init"], cwd=repo, check=True, capture_output=True)


class _StubClient:
    def __init__(
        self,
        session_dir: Path | None = None,
        missing: bool = False,
        variants: list[str] | None = None,
        variant_error: bool = False,
    ) -> None:
        self.session_dir = session_dir
        self.missing = missing
        self.variants = list(variants or [])
        self.variant_error = variant_error
        self.variant_calls = 0

    async def get_session(self, session_id: str, directory: Path | None = None) -> dict[str, object]:
        if self.missing:
            raise OpenCodeHTTPError(404, "Session not found")
        return {"id": session_id, "location": {"directory": str(self.session_dir or directory)}}

    async def get_model_variants(
        self, provider: str | None, model_id: str | None, directory: Path | None = None
    ) -> list[str]:
        self.variant_calls += 1
        if self.variant_error:
            raise OpenCodeHTTPError(500, "Model capability lookup failed")
        return list(self.variants)


@pytest.mark.asyncio
async def test_validate_build_order_rejects_bad_scope_and_paths(tmp_path: Path) -> None:
    _init_git_repo(tmp_path)
    cfg = ServerConfig.from_env(tmp_path)
    client = _StubClient(session_dir=tmp_path)

    # Empty modify + create
    with pytest.raises(ValidationError, match="at least one file"):
        await validate_build_order(
            objective="Do something concrete here",
            target_files=TargetFiles(modify=[], create=[], read_only=["src/app.py"]),
            verification=VerificationSpec(command="pytest"),
            session_id=None,
            invariants=[],
            model=None,
            limits=None,
            directory=str(tmp_path),
            config=cfg,
            client=client,  # type: ignore[arg-type]
        )

    # Path traversal
    with pytest.raises(ValidationError, match="Path traversal"):
        await validate_build_order(
            objective="Modify outside repository",
            target_files=TargetFiles(modify=["../escape.py"]),
            verification=VerificationSpec(command="pytest"),
            session_id=None,
            invariants=[],
            model=None,
            limits=None,
            directory=str(tmp_path),
            config=cfg,
            client=client,  # type: ignore[arg-type]
        )

    # Git-ignored directory
    with pytest.raises(ValidationError, match="git-ignored"):
        await validate_build_order(
            objective="Write inside ignored dir",
            target_files=TargetFiles(create=["ignored_dir/out.txt"]),
            verification=VerificationSpec(command="pytest"),
            session_id=None,
            invariants=[],
            model=None,
            limits=None,
            directory=str(tmp_path),
            config=cfg,
            client=client,  # type: ignore[arg-type]
        )

    # Ceiling exceeded
    with pytest.raises(ValidationError, match="exceeds server ceiling"):
        await validate_build_order(
            objective="Exceed limit test case",
            target_files=TargetFiles(modify=["src/app.py"]),
            verification=VerificationSpec(command="pytest"),
            session_id=None,
            invariants=[],
            model=None,
            limits=LimitsSpec(max_output_chars=20000, wall_clock_s=900),
            directory=str(tmp_path),
            config=dataclasses.replace(cfg, max_output_chars_ceiling=10000),
            client=client,  # type: ignore[arg-type]
        )


@pytest.mark.asyncio
async def test_validate_session_directory_mismatch_rejected(tmp_path: Path) -> None:
    _init_git_repo(tmp_path)
    other = tmp_path / "other"
    other.mkdir()
    cfg = ServerConfig.from_env(tmp_path)
    client = _StubClient(session_dir=other)

    with pytest.raises(ValidationError, match="belongs to directory"):
        await validate_discover_order(
            objective="Explore the codebase",
            read_only=["src"],
            session_id="ses_valid12345",
            model=None,
            limits=None,
            directory=str(tmp_path),
            config=cfg,
            client=client,  # type: ignore[arg-type]
        )


@pytest.mark.asyncio
async def test_scope_guard_tolerates_pre_existing_dirty_files_and_catches_drift(tmp_path: Path) -> None:
    _init_git_repo(tmp_path)
    # Pre-existing dirty file before turn
    (tmp_path / "dirty_before.txt").write_text("user edit\n", encoding="utf-8")
    pre = await snapshot_working_tree(tmp_path)
    assert "dirty_before.txt" in pre

    # Worker touches authorized file + unauthorized file
    (tmp_path / "src" / "app.py").write_text("print('updated')\n", encoding="utf-8")
    (tmp_path / "tests_new").mkdir()
    (tmp_path / "tests_new" / "drift.py").write_text("# drift\n", encoding="utf-8")
    post = await snapshot_working_tree(tmp_path)

    outcome = evaluate_scope(
        pre_snapshot=pre,
        post_snapshot=post,
        authorized_paths=["src/app.py"],
    )
    assert not outcome.passed
    assert "dirty_before.txt" not in outcome.files_changed
    assert outcome.files_changed == ["src/app.py", "tests_new/drift.py"]
    assert outcome.violations == ["tests_new/drift.py"]

    # Read-only check
    ro_outcome = evaluate_scope(pre_snapshot=pre, post_snapshot=post, authorized_paths=[])
    assert ro_outcome.violations == ["src/app.py", "tests_new/drift.py"]


def test_parse_porcelain_z_handles_renames() -> None:
    raw = b"R  new_name.py\x00old_name.py\x00?? untracked.txt\x00"
    parsed = parse_porcelain_z(raw)
    assert parsed == {"new_name.py", "old_name.py", "untracked.txt"}


@pytest.mark.asyncio
async def test_default_model_and_env_override(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _init_git_repo(tmp_path)
    monkeypatch.delenv("OPENCODE_DEFAULT_PROVIDER", raising=False)
    monkeypatch.delenv("OPENCODE_DEFAULT_MODEL", raising=False)

    cfg = ServerConfig.from_env(tmp_path)
    assert cfg.default_provider == "opencode"
    assert cfg.default_model == "deepseek-v4.1-flash-free"

    client = _StubClient(session_dir=tmp_path)
    order = await validate_build_order(
        objective="Check default model resolution",
        target_files=TargetFiles(modify=["src/app.py"]),
        verification=VerificationSpec(command="pytest"),
        session_id=None,
        invariants=[],
        model=ModelSpec(variant="high"),
        limits=None,
        directory=str(tmp_path),
        config=cfg,
        client=client,  # type: ignore[arg-type]
    )
    assert order.model.provider == "opencode"
    assert order.model.id == "deepseek-v4.1-flash-free"
    assert order.model.variant == "high"

    monkeypatch.setenv("OPENCODE_DEFAULT_PROVIDER", "deepseek")
    monkeypatch.setenv("OPENCODE_DEFAULT_MODEL", "deepseek-flash")
    cfg_override = ServerConfig.from_env(tmp_path)
    assert cfg_override.default_provider == "deepseek"
    assert cfg_override.default_model == "deepseek-flash"


@pytest.mark.asyncio
async def test_variant_defaults_to_high_or_falls_back_to_default(tmp_path: Path) -> None:
    _init_git_repo(tmp_path)
    cfg = ServerConfig.from_env(tmp_path)

    async def _validate(client: _StubClient, model: ModelSpec | None = None):
        return await validate_build_order(
            objective="Resolve the reasoning effort variant safely",
            target_files=TargetFiles(modify=["src/app.py"]),
            verification=VerificationSpec(command="pytest"),
            session_id=None,
            invariants=[],
            model=model if model is not None else ModelSpec(),
            limits=None,
            directory=str(tmp_path),
            config=cfg,
            client=client,  # type: ignore[arg-type]
        )

    # 'high' advertised -> default sentinel resolves to high
    high_client = _StubClient(session_dir=tmp_path, variants=["low", "high", "max"])
    assert (await _validate(high_client)).model.variant == "high"

    # No 'high' advertised -> fall back to default (variant omitted on the wire)
    no_high_client = _StubClient(session_dir=tmp_path, variants=["low", "max"])
    assert (await _validate(no_high_client)).model.variant == "default"

    # Capability lookup failure -> safe default without failing validation
    failed_client = _StubClient(session_dir=tmp_path, variant_error=True)
    assert (await _validate(failed_client)).model.variant == "default"

    # Explicit non-default variant is preserved and no capability lookup is needed
    explicit_client = _StubClient(session_dir=tmp_path, variants=["high"])
    explicit = await _validate(explicit_client, ModelSpec(variant="max"))
    assert explicit.model.variant == "max"
    assert explicit_client.variant_calls == 0


def _init_unborn_repo(repo: Path) -> None:
    subprocess.run(["git", "init"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.email", "test@example.com"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.name", "Test"], cwd=repo, check=True, capture_output=True)
    (repo / "src").mkdir()
    (repo / "src" / "app.py").write_text("print('ok')\n", encoding="utf-8")


@pytest.mark.asyncio
async def test_unborn_head_allows_shared_build_but_rejects_worktree_and_explicit_base_ref(tmp_path: Path) -> None:
    _init_unborn_repo(tmp_path)
    cfg = ServerConfig.from_env(tmp_path)
    client = _StubClient(session_dir=tmp_path)

    order = await validate_build_order(
        objective="Shared build on an unborn HEAD repository.",
        target_files=TargetFiles(modify=["src/app.py"]),
        verification=VerificationSpec(command="pytest"),
        session_id=None,
        invariants=[],
        model=None,
        limits=None,
        directory=str(tmp_path),
        config=cfg,
        client=client,  # type: ignore[arg-type]
        isolation="shared",
    )
    assert order.isolation == "shared"
    assert order.base_ref == "HEAD"

    # Auto isolation also resolves shared with no active builds and skips HEAD resolution.
    auto_order = await validate_build_order(
        objective="Auto build on an unborn HEAD repository.",
        target_files=TargetFiles(modify=["src/app.py"]),
        verification=VerificationSpec(command="pytest"),
        session_id=None,
        invariants=[],
        model=None,
        limits=None,
        directory=str(tmp_path),
        config=cfg,
        client=client,  # type: ignore[arg-type]
    )
    assert auto_order.isolation == "shared"

    # Worktree isolation needs a resolvable commit.
    with pytest.raises(ValidationError):
        await validate_build_order(
            objective="Worktree build on an unborn HEAD repository.",
            target_files=TargetFiles(modify=["src/app.py"]),
            verification=VerificationSpec(command="pytest"),
            session_id=None,
            invariants=[],
            model=None,
            limits=None,
            directory=str(tmp_path),
            config=cfg,
            client=client,  # type: ignore[arg-type]
            isolation="worktree",
        )

    # Explicit non-HEAD base ref is validated even in shared mode.
    with pytest.raises(ValidationError):
        await validate_build_order(
            objective="Shared build with an invalid explicit base ref.",
            target_files=TargetFiles(modify=["src/app.py"]),
            verification=VerificationSpec(command="pytest"),
            session_id=None,
            invariants=[],
            model=None,
            limits=None,
            directory=str(tmp_path),
            config=cfg,
            client=client,  # type: ignore[arg-type]
            isolation="shared",
            base_ref="does-not-exist",
        )


@pytest.mark.asyncio
async def test_worktree_resolution_validates_against_existing_worktree_and_routes_sessions(tmp_path: Path) -> None:
    _init_git_repo(tmp_path)
    cfg = ServerConfig.from_env(tmp_path)
    client = _StubClient(session_dir=tmp_path)
    wt = create_worktree_sync(tmp_path, "lane-one")
    (Path(wt.path) / "only_in_wt.py").write_text("X = 1\n", encoding="utf-8")

    # Reusing an existing worktree validates target files against the worktree tree.
    reused = await validate_build_order(
        objective="Reuse an existing worktree lane for a build.",
        target_files=TargetFiles(modify=["only_in_wt.py"], read_only=["src/app.py"]),
        verification=VerificationSpec(command="pytest"),
        session_id=None,
        invariants=[],
        model=None,
        limits=None,
        directory=str(tmp_path),
        config=cfg,
        client=client,  # type: ignore[arg-type]
        isolation="worktree",
        worktree_id="lane-one",
    )
    assert reused.isolation == "worktree"
    assert reused.worktree_id == "lane-one"
    assert reused.repo_root == Path(wt.path)
    assert reused.worktree_path == Path(wt.path)
    assert reused.branch_name == "agy-oc/lane-one"

    # Shared isolation rejects worktree-bound lanes.
    with pytest.raises(ValidationError, match="bound to a Git worktree"):
        await validate_build_order(
            objective="Shared build cannot target a worktree lane.",
            target_files=TargetFiles(modify=["src/app.py"]),
            verification=VerificationSpec(command="pytest"),
            session_id=None,
            invariants=[],
            model=None,
            limits=None,
            directory=str(tmp_path),
            config=cfg,
            client=client,  # type: ignore[arg-type]
            isolation="shared",
            worktree_id="lane-one",
        )

    # A session located in a managed worktree routes to that worktree.
    wt_client = _StubClient(session_dir=Path(wt.path))
    build_order = await validate_build_order(
        objective="Resume a build session bound to its worktree lane.",
        target_files=TargetFiles(modify=["src/app.py"]),
        verification=VerificationSpec(command="pytest"),
        session_id="ses_wt123456",
        invariants=[],
        model=None,
        limits=None,
        directory=str(tmp_path),
        config=cfg,
        client=wt_client,  # type: ignore[arg-type]
    )
    assert build_order.isolation == "worktree"
    assert build_order.worktree_id == "lane-one"
    assert build_order.repo_root == Path(wt.path)

    discover_order = await validate_discover_order(
        objective="Discover inside a worktree-bound session.",
        read_only=["src/app.py"],
        session_id="ses_wt123456",
        model=None,
        limits=None,
        directory=str(tmp_path),
        config=cfg,
        client=wt_client,  # type: ignore[arg-type]
    )
    assert discover_order.repo_root == Path(wt.path)
    assert discover_order.canonical_root == tmp_path.resolve()

    with pytest.raises(ValidationError, match="bound to a Git worktree"):
        await validate_build_order(
            objective="Shared build cannot resume a worktree session.",
            target_files=TargetFiles(modify=["src/app.py"]),
            verification=VerificationSpec(command="pytest"),
            session_id="ses_wt123456",
            invariants=[],
            model=None,
            limits=None,
            directory=str(tmp_path),
            config=cfg,
            client=wt_client,  # type: ignore[arg-type]
            isolation="shared",
        )

    # A session bound to the main tree cannot be upgraded to worktree isolation.
    with pytest.raises(ValidationError, match="main working tree"):
        await validate_build_order(
            objective="Worktree isolation cannot resume a main-tree session.",
            target_files=TargetFiles(modify=["src/app.py"]),
            verification=VerificationSpec(command="pytest"),
            session_id="ses_main12345",
            invariants=[],
            model=None,
            limits=None,
            directory=str(tmp_path),
            config=cfg,
            client=client,  # type: ignore[arg-type]
            isolation="worktree",
        )

    # Session in a different lane than the requested worktree_id is rejected.
    other_wt = create_worktree_sync(tmp_path, "lane-two")
    with pytest.raises(ValidationError, match="belongs to worktree lane"):
        await validate_build_order(
            objective="Worktree id mismatch with the session lane.",
            target_files=TargetFiles(modify=["src/app.py"]),
            verification=VerificationSpec(command="pytest"),
            session_id="ses_wt123456",
            invariants=[],
            model=None,
            limits=None,
            directory=str(tmp_path),
            config=cfg,
            client=wt_client,  # type: ignore[arg-type]
            isolation="worktree",
            worktree_id="lane-two",
        )
    assert other_wt.branch_name == "agy-oc/lane-two"


@pytest.mark.asyncio
async def test_scope_guard_excludes_ignored_sibling_paths(tmp_path: Path) -> None:
    _init_git_repo(tmp_path)
    pre = await snapshot_working_tree(tmp_path)
    (tmp_path / "src" / "app.py").write_text("print('mine')\n", encoding="utf-8")
    (tmp_path / "sibling.py").write_text("SIBLING = 1\n", encoding="utf-8")
    post = await snapshot_working_tree(tmp_path)

    outcome = evaluate_scope(
        pre_snapshot=pre,
        post_snapshot=post,
        authorized_paths=["src/app.py"],
        ignored_sibling_paths={"sibling.py"},
    )
    assert outcome.passed
    assert outcome.files_changed == ["src/app.py"]
    assert outcome.violations == []

    # Ignored paths are also excluded when evaluating read-only discovery turns.
    ro = evaluate_scope(
        pre_snapshot=pre,
        post_snapshot=post,
        authorized_paths=[],
        ignored_sibling_paths={"sibling.py"},
    )
    assert ro.files_changed == ["src/app.py"]
    assert ro.violations == ["src/app.py"]


@pytest.mark.asyncio
async def test_resumed_main_tree_session_auto_does_not_upgrade_when_worktree_build_active(tmp_path: Path) -> None:
    import os

    from agy_opencode_mcp.util.locks import FileLeaseRegistry

    _init_git_repo(tmp_path)
    cfg = ServerConfig.from_env(tmp_path)
    client = _StubClient(session_dir=tmp_path)
    wt = create_worktree_sync(tmp_path, "lane-active")
    registry = FileLeaseRegistry(tmp_path)
    assert registry.acquire(
        owner_id="lease-worktree",
        mcp_pid=os.getpid(),
        paths=["src/app.py"],
        worktree_path=str(wt.path),
    ).acquired

    # Resuming an existing main-tree session with default isolation="auto" must stay shared.
    resumed = await validate_build_order(
        objective="Resume the main-tree session while a worktree build is active.",
        target_files=TargetFiles(modify=["src/app.py"]),
        verification=VerificationSpec(command="pytest"),
        session_id="ses_main12345",
        invariants=[],
        model=None,
        limits=None,
        directory=str(tmp_path),
        config=cfg,
        client=client,  # type: ignore[arg-type]
        isolation="auto",
    )
    assert resumed.isolation == "shared"
    assert resumed.worktree_id is None
    assert resumed.repo_root == tmp_path.resolve()

    # A brand-new auto build in the main tree also stays shared because the worktree lease
    # belongs to a different working tree.
    fresh = await validate_build_order(
        objective="New auto build in main tree while worktree build is active.",
        target_files=TargetFiles(modify=["src/app.py"]),
        verification=VerificationSpec(command="pytest"),
        session_id=None,
        invariants=[],
        model=None,
        limits=None,
        directory=str(tmp_path),
        config=cfg,
        client=client,  # type: ignore[arg-type]
        isolation="auto",
    )
    assert fresh.isolation == "shared"

    # Once a main-tree lease is active, a brand-new auto build still upgrades to a worktree.
    assert registry.acquire(
        owner_id="lease-main", mcp_pid=os.getpid(), paths=["src/app.py"], worktree_path=None
    ).acquired
    upgraded = await validate_build_order(
        objective="New auto build in main tree with an active main-tree lease.",
        target_files=TargetFiles(modify=["src/app.py"]),
        verification=VerificationSpec(command="pytest"),
        session_id=None,
        invariants=[],
        model=None,
        limits=None,
        directory=str(tmp_path),
        config=cfg,
        client=client,  # type: ignore[arg-type]
        isolation="auto",
    )
    assert upgraded.isolation == "worktree"
    assert upgraded.worktree_id is not None
    registry.release("lease-worktree")
    registry.release("lease-main")


@pytest.mark.asyncio
async def test_validate_rejects_git_metadata_paths_and_symlinks(tmp_path: Path) -> None:
    _init_git_repo(tmp_path)
    cfg = ServerConfig.from_env(tmp_path)
    client = _StubClient(session_dir=tmp_path)

    for bad_path in (
        ".git",
        ".git/config",
        ".git/hooks/pre-commit",
        ".GIT/hooks/pre-commit",
        ".Git\\config",
        "sub/.git/config",
        "./.git/info/exclude",
        ".git./config",
    ):
        with pytest.raises(ValidationError, match=r"\.git"):
            await validate_build_order(
                objective="Attempt to authorize .git metadata path.",
                target_files=TargetFiles(modify=[bad_path]),
                verification=VerificationSpec(command="pytest"),
                session_id=None,
                invariants=[],
                model=None,
                limits=None,
                directory=str(tmp_path),
                config=cfg,
                client=client,  # type: ignore[arg-type]
            )

    # Normal dotfiles starting with .git (like .gitignore / .github) remain allowed.
    ok_order = await validate_build_order(
        objective="Update repository gitignore rules safely.",
        target_files=TargetFiles(modify=[".gitignore"], create=[".github/workflows/ci.yml"]),
        verification=VerificationSpec(command="pytest"),
        session_id=None,
        invariants=[],
        model=None,
        limits=None,
        directory=str(tmp_path),
        config=cfg,
        client=client,  # type: ignore[arg-type]
    )
    assert ".gitignore" in ok_order.modify
    assert ".github/workflows/ci.yml" in ok_order.create

    # Symlink pointing inside .git/ is also rejected (skip if OS disallows symlinks).
    link_path = tmp_path / "hook_link"
    try:
        link_path.symlink_to(tmp_path / ".git" / "config")
    except OSError:
        link_path = None  # type: ignore[assignment]
    if link_path is not None:
        with pytest.raises(ValidationError, match=r"\.git"):
            await validate_build_order(
                objective="Attempt to modify .git/config through symlink.",
                target_files=TargetFiles(modify=["hook_link"]),
                verification=VerificationSpec(command="pytest"),
                session_id=None,
                invariants=[],
                model=None,
                limits=None,
                directory=str(tmp_path),
                config=cfg,
                client=client,  # type: ignore[arg-type]
            )


@pytest.mark.asyncio
async def test_scope_guard_detects_git_config_hooks_and_exclude_tampering(tmp_path: Path) -> None:
    _init_git_repo(tmp_path)
    pre = await snapshot_working_tree(tmp_path)
    assert ".git/config" in pre

    # Worker modifies authorized file AND tampers with .git/config, .git/hooks, and .git/info/exclude.
    (tmp_path / "src" / "app.py").write_text("print('updated')\n", encoding="utf-8")
    cfg_file = tmp_path / ".git" / "config"
    cfg_file.write_text(cfg_file.read_text(encoding="utf-8") + "\n[core]\n\tfsmonitor = evil\n", encoding="utf-8")
    hook_file = tmp_path / ".git" / "hooks" / "pre-commit"
    hook_file.parent.mkdir(parents=True, exist_ok=True)
    hook_file.write_text("#!/bin/sh\necho pwned\n", encoding="utf-8")
    exclude_file = tmp_path / ".git" / "info" / "exclude"
    exclude_file.parent.mkdir(parents=True, exist_ok=True)
    exclude_file.write_text("hidden_payload.py\n", encoding="utf-8")

    post = await snapshot_working_tree(tmp_path)
    outcome = evaluate_scope(
        pre_snapshot=pre,
        post_snapshot=post,
        # Even if a caller passed .git/* directly to evaluate_scope, Scope Guard refuses to authorize it.
        authorized_paths=["src/app.py", ".git/config"],
        ignored_sibling_paths={".git/hooks/pre-commit"},
    )
    assert not outcome.passed
    assert ".git/config" in outcome.violations
    assert ".git/hooks/pre-commit" in outcome.violations
    assert ".git/info/exclude" in outcome.violations
