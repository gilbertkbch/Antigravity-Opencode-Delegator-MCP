"""Server-side boundary validation for work orders before dispatch."""

from __future__ import annotations

import re
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Any

from ..config import ServerConfig
from ..daemon.http_client import OpenCodeClient, OpenCodeHTTPError
from ..util.git import GitError, is_git_ignored, normalize_rel_path, resolve_git_root
from .models import LimitsSpec, ModelSpec, TargetFiles, VerificationSpec

_SESSION_ID_RE = re.compile(r"^ses_[A-Za-z0-9_-]{6,}$")
_WINDOWS_DRIVE_RE = re.compile(r"^[A-Za-z]:")


class ValidationError(ValueError):
    """Raised when semantic work-order validation fails prior to dispatch."""


@dataclass(frozen=True, slots=True)
class ValidatedBuildOrder:
    """Normalized, boundary-validated `delegate_build` work order."""

    repo_root: Path
    objective: str
    session_id: str | None
    modify: Sequence[str]
    create: Sequence[str]
    read_only: Sequence[str]
    invariants: Sequence[str]
    verification: VerificationSpec
    model: ModelSpec
    limits: LimitsSpec


@dataclass(frozen=True, slots=True)
class ValidatedDiscoverOrder:
    """Normalized, boundary-validated `delegate_discover` work order."""

    repo_root: Path
    objective: str
    session_id: str | None
    read_only: Sequence[str]
    model: ModelSpec
    limits: LimitsSpec


@dataclass(frozen=True, slots=True)
class _OrderSettings:
    """Effective limits, model, and verified session shared by both order types."""

    limits: LimitsSpec
    model: ModelSpec
    session_id: str | None


def _validate_single_path(repo_root: Path, raw_path: str) -> str:
    if not raw_path or not raw_path.strip():
        raise ValidationError("Target file path cannot be empty.")
    if "\x00" in raw_path:
        raise ValidationError(f"Null byte in path is forbidden: {raw_path!r}")

    slash_path = raw_path.strip().replace("\\", "/")
    if slash_path.startswith("/") or _WINDOWS_DRIVE_RE.match(slash_path):
        raise ValidationError(f"Target file path must be relative to the repository root: {raw_path!r}")

    posix = PurePosixPath(slash_path)
    if ".." in posix.parts:
        raise ValidationError(f"Path traversal ('..') is forbidden in target file path: {raw_path!r}")

    normalized = normalize_rel_path(raw_path)
    if not normalized or normalized == ".":
        raise ValidationError(f"Invalid target file path: {raw_path!r}")

    resolved_root = repo_root.resolve()
    candidate = (resolved_root / normalized).resolve()
    if not candidate.is_relative_to(resolved_root):
        raise ValidationError(f"Target file escapes repository root (possible symlink escape): {raw_path!r}")

    return normalized


async def _validate_path_list(repo_root: Path, paths: list[str]) -> list[str]:
    result: list[str] = []
    seen: set[str] = set()
    for raw in paths:
        norm = _validate_single_path(repo_root, raw)
        if await is_git_ignored(repo_root, norm):
            raise ValidationError(f"Target path is inside a git-ignored location: {norm}")
        if norm not in seen:
            seen.add(norm)
            result.append(norm)
    return result


def _default_model_spec(model: ModelSpec | None, config: ServerConfig) -> ModelSpec:
    if model is None or (model.provider is None and model.id is None):
        return ModelSpec(
            provider=config.default_provider,
            id=config.default_model,
            variant=model.variant if model is not None else "default",
        )
    return model


async def _resolve_model(
    model: ModelSpec | None,
    config: ServerConfig,
    client: OpenCodeClient,
    directory: Path,
) -> ModelSpec:
    """Resolve model overrides and choose a reasoning variant from model capabilities.

    An explicit non-default variant is always preserved. When the caller leaves the
    variant at its ``default`` sentinel, prefer ``high`` if the selected model
    advertises it, otherwise omit the variant in the HTTP payload. Capability lookup
    failures intentionally degrade to ``default`` and never fail the delegation.
    """
    resolved = _default_model_spec(model, config)
    if resolved.variant not in (None, "default"):
        return resolved

    provider = resolved.provider or config.default_provider
    model_id = resolved.id or config.default_model
    try:
        variants = await client.get_model_variants(provider, model_id, directory=directory)
    except Exception:
        variants = []

    variant = "high" if "high" in variants else "default"
    return ModelSpec(provider=resolved.provider, id=resolved.id, variant=variant)


def _validate_limits(limits: LimitsSpec, config: ServerConfig) -> LimitsSpec:
    if limits.max_output_chars > config.max_output_chars_ceiling:
        raise ValidationError(
            f"limits.max_output_chars ({limits.max_output_chars}) exceeds server ceiling ({config.max_output_chars_ceiling})."
        )
    if limits.wall_clock_s > config.wall_clock_s_ceiling:
        raise ValidationError(
            f"limits.wall_clock_s ({limits.wall_clock_s}) exceeds server ceiling ({config.wall_clock_s_ceiling})."
        )
    return limits


async def _validate_objective_and_repo(
    objective: str,
    directory: str | None,
    config: ServerConfig,
    *,
    short_objective_message: str,
) -> tuple[str, Path]:
    """Strip and length-check the objective, then resolve the repository root."""
    obj = objective.strip()
    if len(obj) < 10:
        raise ValidationError(short_objective_message)

    raw_dir = Path(directory).expanduser() if directory else config.default_directory
    try:
        repo_root = await resolve_git_root(raw_dir)
    except GitError as exc:
        raise ValidationError(str(exc)) from exc
    return obj, repo_root


def _ensure_session_directory_matches(session: Any, cleaned: str, repo_root: Path) -> None:
    loc = session.get("location") if isinstance(session, dict) else None
    sess_dir = loc.get("directory") if isinstance(loc, dict) else None
    if not sess_dir:
        return
    try:
        resolved_sess = Path(str(sess_dir)).resolve()
        if resolved_sess != repo_root.resolve():
            raise ValidationError(
                f"session_id {cleaned!r} belongs to directory {resolved_sess}, not {repo_root.resolve()}."
            )
    except OSError:
        pass


async def _validate_session_handle(
    session_id: str | None,
    repo_root: Path,
    client: OpenCodeClient,
) -> str | None:
    if session_id is None:
        return None
    cleaned = session_id.strip()
    if not _SESSION_ID_RE.match(cleaned):
        raise ValidationError(f"Invalid session_id format: {session_id!r}. Omit session_id to start a new session.")

    try:
        session = await client.get_session(cleaned, directory=repo_root)
    except OpenCodeHTTPError as exc:
        if exc.status_code == 404:
            raise ValidationError(
                f"Unknown or expired session_id {cleaned!r}. Omit session_id to start a new OpenCode session."
            ) from exc
        raise ValidationError(f"Failed to verify session_id {cleaned!r}: {exc.message}") from exc

    _ensure_session_directory_matches(session, cleaned, repo_root)
    return cleaned


async def _resolve_order_settings(
    *,
    repo_root: Path,
    session_id: str | None,
    model: ModelSpec | None,
    limits: LimitsSpec | None,
    config: ServerConfig,
    client: OpenCodeClient,
) -> _OrderSettings:
    eff_limits = _validate_limits(
        limits or LimitsSpec(max_output_chars=config.max_output_chars, wall_clock_s=config.wall_clock_s),
        config,
    )
    eff_model = await _resolve_model(model, config, client, repo_root)
    verified_session = await _validate_session_handle(session_id, repo_root, client)
    return _OrderSettings(limits=eff_limits, model=eff_model, session_id=verified_session)


async def validate_build_order(
    *,
    objective: str,
    target_files: TargetFiles,
    verification: VerificationSpec,
    session_id: str | None,
    invariants: list[str],
    model: ModelSpec | None,
    limits: LimitsSpec | None,
    directory: str | None,
    config: ServerConfig,
    client: OpenCodeClient,
) -> ValidatedBuildOrder:
    """Validate and normalize a mutating `delegate_build` work order before dispatch."""
    obj, repo_root = await _validate_objective_and_repo(
        objective,
        directory,
        config,
        short_objective_message="objective must be at least 10 characters stating the concrete requirement.",
    )

    cmd = verification.command.strip()
    if not cmd:
        raise ValidationError("verification.command must be non-empty for mutating work orders.")

    modify = await _validate_path_list(repo_root, target_files.modify)
    create = await _validate_path_list(repo_root, target_files.create)
    read_only = await _validate_path_list(repo_root, target_files.read_only)

    if not modify and not create:
        raise ValidationError(
            "Mutating work orders require at least one file in target_files.modify or target_files.create. "
            "Use delegate_discover for read-only exploration."
        )

    settings = await _resolve_order_settings(
        repo_root=repo_root,
        session_id=session_id,
        model=model,
        limits=limits,
        config=config,
        client=client,
    )
    return ValidatedBuildOrder(
        repo_root=repo_root,
        objective=obj,
        session_id=settings.session_id,
        modify=tuple(modify),
        create=tuple(create),
        read_only=tuple(read_only),
        invariants=tuple(inv.strip() for inv in invariants if inv and inv.strip()),
        verification=VerificationSpec(command=cmd, timeout_s=verification.timeout_s),
        model=settings.model,
        limits=settings.limits,
    )


async def validate_discover_order(
    *,
    objective: str,
    read_only: list[str],
    session_id: str | None,
    model: ModelSpec | None,
    limits: LimitsSpec | None,
    directory: str | None,
    config: ServerConfig,
    client: OpenCodeClient,
) -> ValidatedDiscoverOrder:
    """Validate and normalize a read-only `delegate_discover` work order before dispatch."""
    obj, repo_root = await _validate_objective_and_repo(
        objective,
        directory,
        config,
        short_objective_message="objective must be at least 10 characters.",
    )

    norm_read_only = await _validate_path_list(repo_root, read_only)
    settings = await _resolve_order_settings(
        repo_root=repo_root,
        session_id=session_id,
        model=model,
        limits=limits,
        config=config,
        client=client,
    )
    return ValidatedDiscoverOrder(
        repo_root=repo_root,
        objective=obj,
        session_id=settings.session_id,
        read_only=tuple(norm_read_only),
        model=settings.model,
        limits=settings.limits,
    )
