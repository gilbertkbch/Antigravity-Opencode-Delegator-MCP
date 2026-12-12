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
from agy_opencode_mcp.util.git import parse_porcelain_z, snapshot_working_tree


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
