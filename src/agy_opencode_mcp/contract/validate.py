"""Server-side boundary validation for work orders before dispatch."""

from __future__ import annotations

import asyncio
import re
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Any, Literal

from ..config import ServerConfig
from ..daemon.http_client import OpenCodeClient, OpenCodeHTTPError
from ..util.git import (
    LANE_ID_RE,
    WORKTREES_DIR_NAME,
    WORKTREE_BRANCH_PREFIX,
    GitError,
    generate_lane_id,
    has_git_path_segment,
    is_git_ignored,
    normalize_rel_path,
    resolve_canonical_repo_root,
    resolve_canonical_repo_root_sync,
    resolve_git_common_dir,
    resolve_git_root,
    validate_base_ref_sync,
    validate_lane_id,
)
from ..util.locks import FileLeaseRegistry
from ..verify.command import VerificationCommandError, parse_verification_command
from .models import LimitsSpec, ModelSpec, TargetFiles, VerificationSpec

_SESSION_ID_RE = re.compile(r"^ses_[A-Za-z0-9_-]{6,}$")
_WINDOWS_DRIVE_RE = re.compile(r"^[A-Za-z]:")

IsolationMode = Literal["auto", "worktree", "shared"]
ResolvedIsolation = Literal["worktree", "shared"]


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
    canonical_root: Path | None = None
    common_dir: Path | None = None
    isolation: ResolvedIsolation = "shared"
    requested_isolation: IsolationMode = "auto"
    base_ref: str = "HEAD"
    worktree_id: str | None = None
    worktree_path: Path | None = None
    branch_name: str | None = None


@dataclass(frozen=True, slots=True)
class ValidatedDiscoverOrder:
    """Normalized, boundary-validated `delegate_discover` work order."""

    repo_root: Path
    objective: str
    session_id: str | None
    read_only: Sequence[str]
    model: ModelSpec
    limits: LimitsSpec
    canonical_root: Path | None = None
    common_dir: Path | None = None


@dataclass(frozen=True, slots=True)
class _SessionLocation:
    """Parsed OpenCode session `location.directory` relative to the canonical repo."""

    directory: Path | None
    lane_id: str | None
    canonical_root: Path | None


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

    if has_git_path_segment(posix.parts) or has_git_path_segment(PurePosixPath(normalized).parts):
        raise ValidationError(f"Target file path cannot reference '.git' metadata: {raw_path!r}")

    resolved_root = repo_root.resolve()
    candidate = (resolved_root / normalized).resolve()
    if not candidate.is_relative_to(resolved_root):
        raise ValidationError(f"Target file escapes repository root (possible symlink escape): {raw_path!r}")
    if has_git_path_segment(candidate.relative_to(resolved_root).parts):
        raise ValidationError(
            f"Target file resolves inside '.git' metadata (possible symlink into .git): {raw_path!r}"
        )

    return normalized


async def _validate_path_list(
    repo_root: Path,
    paths: list[str],
    *,
    ignore_root: Path | None = None,
) -> list[str]:
    result: list[str] = []
    seen: set[str] = set()
    git_root = ignore_root or repo_root
    for raw in paths:
        norm = _validate_single_path(repo_root, raw)
        if await is_git_ignored(git_root, norm):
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


def _read_session_location(session: Any, worktrees_dir: Path) -> _SessionLocation:
    loc = session.get("location") if isinstance(session, dict) else None
    sess_dir_raw = loc.get("directory") if isinstance(loc, dict) else None
    if not sess_dir_raw:
        return _SessionLocation(None, None, None)
    try:
        resolved = Path(str(sess_dir_raw)).resolve()
    except OSError:
        return _SessionLocation(None, None, None)
    try:
        sess_canonical = resolve_canonical_repo_root_sync(resolved)
    except GitError:
        sess_canonical = resolved
    lane: str | None = None
    try:
        wt_root = worktrees_dir.resolve()
    except OSError:
        wt_root = worktrees_dir
    if resolved.parent == wt_root and resolved.is_dir() and LANE_ID_RE.match(resolved.name):
        lane = resolved.name
    return _SessionLocation(resolved, lane, sess_canonical)


async def _fetch_session(cleaned: str, client: OpenCodeClient, canonical_root: Path) -> Any:
    try:
        return await client.get_session(cleaned, directory=canonical_root)
    except OpenCodeHTTPError as exc:
        if exc.status_code == 404:
            raise ValidationError(
                f"Unknown or expired session_id {cleaned!r}. Omit session_id to start a new OpenCode session."
            ) from exc
        raise ValidationError(f"Failed to verify session_id {cleaned!r}: {exc.message}") from exc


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
    isolation: IsolationMode = "auto",
    base_ref: str = "HEAD",
    worktree_id: str | None = None,
) -> ValidatedBuildOrder:
    """Validate and normalize a mutating `delegate_build` work order before dispatch."""
    obj, requested_root = await _validate_objective_and_repo(
        objective,
        directory,
        config,
        short_objective_message="objective must be at least 10 characters stating the concrete requirement.",
    )

    cmd = verification.command.strip()
    try:
        parse_verification_command(
            verification.command,
            allow_shell=config.verify_allow_shell,
            allowed_commands=config.verify_allowed_commands,
        )
    except VerificationCommandError as exc:
        raise ValidationError(str(exc)) from exc

    try:
        canonical_root = await resolve_canonical_repo_root(requested_root)
        common_dir = await resolve_git_common_dir(requested_root)
    except GitError as exc:
        raise ValidationError(str(exc)) from exc
    worktrees_dir = common_dir / WORKTREES_DIR_NAME

    cleaned_sid: str | None = None
    session_loc: _SessionLocation | None = None
    if session_id is not None:
        cleaned = session_id.strip()
        if not _SESSION_ID_RE.match(cleaned):
            raise ValidationError(f"Invalid session_id format: {session_id!r}. Omit session_id to start a new session.")
        session = await _fetch_session(cleaned, client, canonical_root)
        session_loc = _read_session_location(session, worktrees_dir)
        cleaned_sid = cleaned

    lane: str | None = None
    if worktree_id is not None:
        try:
            lane = validate_lane_id(worktree_id)
        except GitError as exc:
            raise ValidationError(str(exc)) from exc

    session_lane = session_loc.lane_id if session_loc is not None else None
    if session_lane is not None and session_loc is not None and session_loc.canonical_root != canonical_root:
        raise ValidationError(
            f"session_id {cleaned_sid!r} belongs to directory {session_loc.directory}, not {canonical_root}."
        )

    if isolation == "shared":
        if session_lane or lane is not None:
            raise ValidationError(
                "session_id/worktree_id is bound to a Git worktree; pass isolation='worktree' or omit isolation."
            )
        resolved_isolation: ResolvedIsolation = "shared"
    else:
        if lane is None and session_lane is not None:
            lane = session_lane
        elif lane is not None and session_lane is not None and lane != session_lane:
            raise ValidationError(f"session_id belongs to worktree lane {session_lane!r}, not {lane!r}.")
        if lane is None:
            if isolation == "worktree":
                lane = generate_lane_id()
            elif cleaned_sid is None:
                # Auto-upgrade only brand-new sessions (matching service._setup_build_isolation);
                # resuming an existing main-tree session must stay in its own working tree.
                registry = FileLeaseRegistry(
                    canonical_root,
                    common_dir=common_dir,
                    retention_s=float(config.wall_clock_s_ceiling),
                )
                tree_key = (
                    None
                    if requested_root.resolve() == canonical_root.resolve()
                    else str(requested_root.resolve())
                )
                if await asyncio.to_thread(registry.has_active_builds, worktree_path=tree_key):
                    lane = generate_lane_id()
        resolved_isolation = "worktree" if lane is not None else "shared"

    if session_loc is not None and session_loc.directory is not None and session_lane is None:
        if resolved_isolation == "worktree":
            raise ValidationError(
                f"session_id {cleaned_sid!r} is bound to the main working tree at {session_loc.directory}; "
                "start a new session or pass isolation='shared'."
            )
        if session_loc.directory != requested_root:
            raise ValidationError(
                f"session_id {cleaned_sid!r} belongs to directory {session_loc.directory}, not {requested_root}."
            )

    worktree_path: Path | None = None
    branch_name: str | None = None
    effective_root = requested_root
    existing_worktree = False
    if resolved_isolation == "worktree":
        assert lane is not None
        worktree_path = worktrees_dir / lane
        branch_name = f"{WORKTREE_BRANCH_PREFIX}{lane}"
        effective_root = worktree_path
        existing_worktree = worktree_path.is_dir()

    # When reusing an existing worktree, validate target paths against that worktree's tree.
    path_root = worktree_path if (existing_worktree and worktree_path is not None) else requested_root
    ignore_root = worktree_path if (existing_worktree and worktree_path is not None) else requested_root
    modify = await _validate_path_list(path_root, target_files.modify, ignore_root=ignore_root)
    create = await _validate_path_list(path_root, target_files.create, ignore_root=ignore_root)
    read_only = await _validate_path_list(path_root, target_files.read_only, ignore_root=ignore_root)

    if not modify and not create:
        raise ValidationError(
            "Mutating work orders require at least one file in target_files.modify or target_files.create. "
            "Use delegate_discover for read-only exploration."
        )

    # Unborn-HEAD compatibility: only resolve `<base_ref>^{commit}` when a worktree is used
    # or when the caller explicitly overrides the default `HEAD` base ref.
    if resolved_isolation == "worktree" or base_ref != "HEAD":
        try:
            base_ref = await asyncio.to_thread(validate_base_ref_sync, requested_root, base_ref)
        except GitError as exc:
            raise ValidationError(str(exc)) from exc

    eff_limits = _validate_limits(
        limits or LimitsSpec(max_output_chars=config.max_output_chars, wall_clock_s=config.wall_clock_s),
        config,
    )
    eff_model = await _resolve_model(model, config, client, canonical_root)

    return ValidatedBuildOrder(
        repo_root=effective_root,
        objective=obj,
        session_id=cleaned_sid,
        modify=tuple(modify),
        create=tuple(create),
        read_only=tuple(read_only),
        invariants=tuple(inv.strip() for inv in invariants if inv and inv.strip()),
        verification=VerificationSpec(command=cmd, timeout_s=verification.timeout_s),
        model=eff_model,
        limits=eff_limits,
        canonical_root=canonical_root,
        common_dir=common_dir,
        isolation=resolved_isolation,
        requested_isolation=isolation,
        base_ref=base_ref,
        worktree_id=lane if resolved_isolation == "worktree" else None,
        worktree_path=worktree_path,
        branch_name=branch_name,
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
    obj, requested_root = await _validate_objective_and_repo(
        objective,
        directory,
        config,
        short_objective_message="objective must be at least 10 characters.",
    )

    try:
        canonical_root = await resolve_canonical_repo_root(requested_root)
        common_dir = await resolve_git_common_dir(requested_root)
    except GitError as exc:
        raise ValidationError(str(exc)) from exc
    worktrees_dir = common_dir / WORKTREES_DIR_NAME

    effective_root = requested_root
    cleaned_sid: str | None = None
    if session_id is not None:
        cleaned = session_id.strip()
        if not _SESSION_ID_RE.match(cleaned):
            raise ValidationError(f"Invalid session_id format: {session_id!r}. Omit session_id to start a new session.")
        session = await _fetch_session(cleaned, client, canonical_root)
        cleaned_sid = cleaned
        loc = _read_session_location(session, worktrees_dir)
        if loc.directory is not None:
            if loc.lane_id is not None and loc.canonical_root == canonical_root:
                effective_root = loc.directory
            elif loc.canonical_root != canonical_root:
                raise ValidationError(
                    f"session_id {cleaned!r} belongs to directory {loc.directory}, not {canonical_root}."
                )
            elif loc.directory != requested_root:
                raise ValidationError(
                    f"session_id {cleaned!r} belongs to directory {loc.directory}, not {requested_root}."
                )

    norm_read_only = await _validate_path_list(effective_root, read_only)
    eff_limits = _validate_limits(
        limits or LimitsSpec(max_output_chars=config.max_output_chars, wall_clock_s=config.wall_clock_s),
        config,
    )
    eff_model = await _resolve_model(model, config, client, canonical_root)
    return ValidatedDiscoverOrder(
        repo_root=effective_root,
        objective=obj,
        session_id=cleaned_sid,
        read_only=tuple(norm_read_only),
        model=eff_model,
        limits=eff_limits,
        canonical_root=canonical_root,
        common_dir=common_dir,
    )
