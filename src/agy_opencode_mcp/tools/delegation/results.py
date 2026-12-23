"""Verification, archival, summary formatting, and result construction for completed turns."""

from __future__ import annotations

import time
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any, Literal

from ...contract.models import (
    DelegationResult,
    DiscoveryResult,
    ModelSpec,
    PendingInteraction,
    TurnTelemetry,
    VerificationResult,
)
from ...contract.scope_guard import ScopeCheckOutcome
from ...contract.validate import ValidatedBuildOrder, ValidatedDiscoverOrder
from ...session.archiver import archive_discovery_turn, archive_session_turn
from ...stream.sanitize import sanitize_text
from ...stream.token_guard import StreamedTurnCapture, TokenGuard, cap_text
from ...util.git import GitError, verify_lock_path, worktree_diff_stat
from ...verify.runner import run_verification

FRESH_SESSION_CONTEXT_TOKENS = 250_000

_RATE_LIMIT_OR_MODEL_HINTS = (
    "429",
    "rate limit",
    "rate_limit",
    "ratelimit",
    "too many requests",
    "out of tokens",
    "token limit",
    "insufficient",
    "credits",
    "billing",
    "quota",
    "capacity",
    "overloaded",
    "model",
    "provider",
)

BuildStatus = Literal[
    "completed",
    "failed",
    "scope_violation",
    "verification_failed",
    "timeout",
    "aborted",
    "needs_input",
    "partial",
    "lease_conflict",
]
DiscoverStatus = Literal[
    "completed",
    "failed",
    "scope_violation",
    "timeout",
    "aborted",
    "needs_input",
    "partial",
]


@dataclass(frozen=True, slots=True)
class TurnOutcome:
    """Shared state captured while executing one delegated turn."""

    session_id: str
    since_ts: int
    timed_out: bool
    scope: ScopeCheckOutcome
    messages: list[dict[str, Any]]
    session_meta: dict[str, Any]
    guard: TokenGuard
    secrets: list[str]
    pre_snapshot: dict[str, str]
    pending_interaction: PendingInteraction | None = None
    remaining_wall_clock_s: float = 0.0
    worker_elapsed_s: float = 0.0
    wrapped_up: bool = False
    wrapup_at_s: float | None = None
    turn_started_at: float = 0.0


@dataclass(frozen=True, slots=True)
class _TurnReport:
    """Pre-archive summary, telemetry, and status banner shared by finalizers."""

    prelim: StreamedTurnCapture
    telemetry: TurnTelemetry
    prefix: str


def compute_context_telemetry(messages: list[dict[str, Any]], since_ts: int) -> tuple[int, int]:
    """Return `(peak_context_tokens, session_turns)` from post-turn OpenCode messages."""
    peak = 0
    session_turns = 0
    for msg in messages:
        if not isinstance(msg, dict):
            continue
        msg_type = msg.get("type")
        if msg_type == "user":
            session_turns += 1
            continue
        if msg_type != "assistant":
            continue
        time_obj = msg.get("time") if isinstance(msg.get("time"), dict) else {}
        created = time_obj.get("created")
        if since_ts and created is not None and created < since_ts:
            continue
        tokens = msg.get("tokens")
        if not isinstance(tokens, dict):
            continue
        cache = tokens.get("cache") if isinstance(tokens.get("cache"), dict) else {}
        context_tokens = (
            int(tokens.get("input") or 0)
            + int(cache.get("read") or 0)
            + int(cache.get("write") or 0)
        )
        peak = max(peak, context_tokens)
    return peak, session_turns


def should_recommend_fresh_session(status: str, peak: int, wrapped_up: bool) -> bool:
    """Whether post-turn telemetry suggests starting a fresh OpenCode session."""
    return (
        peak >= FRESH_SESSION_CONTEXT_TOKENS
        or status in {"timeout", "aborted", "partial", "failed"}
        or wrapped_up
    )


def format_model_fallback_hint(error_text: str, model: ModelSpec) -> str:
    """Return actionable model-switching guidance when the default or requested model fails."""
    lowered = error_text.lower()
    is_default_free = model.provider == "opencode" and model.id == "deepseek-v4.1-flash-free"
    if not is_default_free and not any(tok in lowered for tok in _RATE_LIMIT_OR_MODEL_HINTS):
        return ""
    model_label = f"{model.provider}/{model.id}" if model.provider and model.id else (model.id or "default")
    return (
        f"\n\n[Model fallback required] `{model_label}` encountered an error (rate limit or model/provider issue). "
        "Call `opencode_list_models` and ask the user whether to switch to the paid DeepSeek v4.1 Flash model "
        "or specify another model available in OpenCode."
    )


def cap_summary_with_prefix(prefix: str, body: str, max_chars: int, *, artifact_path: str = "") -> str:
    """Cap a composed summary to `max_chars` while keeping any status prefix intact."""
    if max_chars <= 0:
        return ""
    if len(prefix) >= max_chars:
        return prefix[:max_chars]
    capped, _ = cap_text(body, max_chars - len(prefix), artifact_path=artifact_path)
    combined = prefix + capped
    return combined if len(combined) <= max_chars else combined[:max_chars]


def _scope_violation_banner(scope_violations: list[str], *, read_only: bool) -> str:
    joined = ", ".join(scope_violations)
    if read_only:
        return f"READ-ONLY VIOLATION: discovery modified files: {joined}."
    return (
        f"SCOPE VIOLATION: unauthorized files changed: {joined}. "
        "Verification skipped; working tree left intact for inspection."
    )


def _wrapup_banner(wrapup_at_s: float | None) -> str:
    if wrapup_at_s is not None:
        return f"Soft deadline reached at {int(wrapup_at_s)}s; worker returned a partial wrap-up report."
    return "Soft deadline reached; worker returned a partial wrap-up report."


def status_prefix(
    status: str,
    *,
    wall_clock_s: int,
    scope_violations: list[str],
    read_only: bool = False,
    wrapped_up: bool = False,
    wrapup_at_s: float | None = None,
) -> str:
    """Return the status banner that must survive summary capping."""
    if status == "scope_violation":
        base = _scope_violation_banner(scope_violations, read_only=read_only)
        if wrapped_up:
            return f"{base}\n{_wrapup_banner(wrapup_at_s)}\n\n"
        return f"{base}\n\n"
    if status == "timeout":
        suffix = " (soft-deadline wrap-up did not finish in time)" if wrapped_up else ""
        return f"Turn timed out after {wall_clock_s}s and was aborted{suffix}.\n\n"
    if status == "aborted":
        return "Turn was interrupted/aborted.\n\n"
    if status == "partial":
        return f"{_wrapup_banner(wrapup_at_s)}\n\n"
    if status == "verification_failed" and wrapped_up:
        return f"{_wrapup_banner(wrapup_at_s)} Verification failed after wrap-up.\n\n"
    return ""


def finalize_summary(
    *,
    capture: StreamedTurnCapture,
    error_message: str | None,
    summary_prefix: str,
    status: str,
    model: ModelSpec,
    secrets: list[str],
    max_output_chars: int,
    artifact_path: str,
) -> str:
    """Build the final capped summary, keeping status prefixes and fallback hints."""
    body = capture.summary
    if status == "failed" and error_message:
        hint = format_model_fallback_hint(error_message, model)
        if hint:
            body = sanitize_text(body + hint, secrets)
    return cap_summary_with_prefix(
        sanitize_text(summary_prefix, secrets),
        body,
        max_output_chars,
        artifact_path=artifact_path,
    )


def _resolve_terminal_status(
    turn: TurnOutcome,
    *,
    fail_only_if_no_changes: bool = False,
) -> Literal["timeout", "scope_violation", "aborted", "failed"] | None:
    """Resolve pre-verification terminal status, or None if the turn ran cleanly."""
    if turn.timed_out:
        return "timeout"
    if not turn.scope.passed:
        return "scope_violation"
    if turn.guard.is_interrupted:
        return "aborted"
    if turn.guard.error_message and (not fail_only_if_no_changes or not turn.scope.files_changed):
        return "failed"
    return None


def _resolve_verification_status(
    ver_result: VerificationResult,
    *,
    wrapped_up: bool,
) -> Literal["completed", "verification_failed", "partial"]:
    if wrapped_up:
        return "verification_failed" if ver_result.exit_code != 0 else "partial"
    return "completed" if ver_result.exit_code == 0 else "verification_failed"


def _prepare_turn_report(
    turn: TurnOutcome,
    *,
    status: str,
    wall_clock_s: int,
    verification_elapsed_s: float | None,
    read_only: bool = False,
) -> _TurnReport:
    prelim = turn.guard.build_summary(
        messages=turn.messages,
        since_ts=turn.since_ts,
        session_meta=turn.session_meta,
    )
    peak_context_tokens, session_turns = compute_context_telemetry(turn.messages, turn.since_ts)
    telemetry = TurnTelemetry(
        peak_context_tokens=peak_context_tokens,
        session_turns=session_turns,
        recommend_fresh_session=should_recommend_fresh_session(
            status, peak_context_tokens, turn.wrapped_up
        ),
        worker_elapsed_s=turn.worker_elapsed_s,
        verification_elapsed_s=verification_elapsed_s,
        wrapup=turn.wrapped_up,
    )
    prefix = status_prefix(
        status,
        wall_clock_s=wall_clock_s,
        scope_violations=turn.scope.violations,
        read_only=read_only,
        wrapped_up=turn.wrapped_up,
        wrapup_at_s=turn.wrapup_at_s,
    )
    return _TurnReport(prelim=prelim, telemetry=telemetry, prefix=prefix)


async def finalize_build_turn(
    order: ValidatedBuildOrder,
    turn: TurnOutcome,
    *,
    archive_dir: str,
    verify_allow_shell: bool = False,
    verify_allowed_commands: Sequence[str] = (),
) -> tuple[DelegationResult, bool]:
    """Run verification, archival, and summary capping for a completed/stopped build turn."""
    terminal = _resolve_terminal_status(turn, fail_only_if_no_changes=True)
    verification_elapsed_s: float | None = None
    if terminal is not None:
        status: BuildStatus = terminal
        ver_result = VerificationResult(command=order.verification.command, skipped=True)
    else:
        verify_started_at = time.monotonic()
        verify_lock = verify_lock_path(order.common_dir, order.repo_root, order.canonical_root)
        ver_result = await run_verification(
            order.repo_root,
            order.verification.command,
            timeout_s=order.verification.timeout_s,
            max_output_chars=order.limits.max_output_chars,
            lock_path=verify_lock,
            allow_shell=verify_allow_shell,
            allowed_commands=verify_allowed_commands,
            extra_secrets=turn.secrets,
        )
        verification_elapsed_s = time.monotonic() - verify_started_at
        status = _resolve_verification_status(ver_result, wrapped_up=turn.wrapped_up)

    diff_stat: str | None = None
    if order.isolation == "worktree":
        try:
            diff_stat = await worktree_diff_stat(order.repo_root, base_ref=order.base_ref)
        except GitError:
            diff_stat = None

    ver_result = ver_result.model_copy(
        update={"output_tail": sanitize_text(ver_result.output_tail, turn.secrets)}
    )
    report = _prepare_turn_report(
        turn,
        status=status,
        wall_clock_s=order.limits.wall_clock_s,
        verification_elapsed_s=verification_elapsed_s,
    )
    artifact_path = await archive_session_turn(
        repo_root=order.repo_root,
        archive_dir=archive_dir,
        session_id=turn.session_id,
        status=status,
        objective=order.objective,
        authorized_files=[*order.modify, *order.create],
        files_changed=turn.scope.files_changed,
        scope_violations=turn.scope.violations,
        verification=ver_result,
        token_usage=report.prelim.token_usage,
        tool_trace=report.prelim.tool_trace,
        summary=report.prefix + report.prelim.summary,
        messages=turn.messages,
        session_meta=turn.session_meta,
        extra_secrets=turn.secrets,
        telemetry=report.telemetry,
    )
    combined_summary = finalize_summary(
        capture=report.prelim,
        error_message=turn.guard.error_message,
        summary_prefix=report.prefix,
        status=status,
        model=order.model,
        secrets=turn.secrets,
        max_output_chars=order.limits.max_output_chars,
        artifact_path=artifact_path,
    )
    result = DelegationResult(
        status=status,
        session_id=turn.session_id,
        files_changed=turn.scope.files_changed,
        scope_violations=turn.scope.violations,
        verification_results=ver_result,
        token_usage=report.prelim.token_usage,
        telemetry=report.telemetry,
        summary=combined_summary,
        artifact_path=artifact_path,
        isolation=order.isolation,
        worktree_path=str(order.worktree_path) if order.worktree_path is not None else None,
        branch_name=order.branch_name,
        base_ref=order.base_ref if order.isolation == "worktree" else None,
        diff_stat=diff_stat,
    )
    return result, (status != "completed")


async def finalize_discover_turn(
    order: ValidatedDiscoverOrder,
    turn: TurnOutcome,
    *,
    archive_dir: str,
) -> tuple[DiscoveryResult, bool]:
    """Run archival and summary capping for a completed/stopped discovery turn."""
    terminal = _resolve_terminal_status(turn)
    status: DiscoverStatus = terminal or ("partial" if turn.wrapped_up else "completed")
    report = _prepare_turn_report(
        turn,
        status=status,
        wall_clock_s=order.limits.wall_clock_s,
        verification_elapsed_s=None,
        read_only=True,
    )
    artifact_path = await archive_discovery_turn(
        repo_root=order.repo_root,
        archive_dir=archive_dir,
        session_id=turn.session_id,
        status=status,
        objective=order.objective,
        read_only_hints=list(order.read_only),
        files_changed=turn.scope.files_changed,
        scope_violations=turn.scope.violations,
        token_usage=report.prelim.token_usage,
        tool_trace=report.prelim.tool_trace,
        summary=report.prefix + report.prelim.summary,
        messages=turn.messages,
        session_meta=turn.session_meta,
        extra_secrets=turn.secrets,
        telemetry=report.telemetry,
    )
    disc_summary = finalize_summary(
        capture=report.prelim,
        error_message=turn.guard.error_message,
        summary_prefix=report.prefix,
        status=status,
        model=order.model,
        secrets=turn.secrets,
        max_output_chars=order.limits.max_output_chars,
        artifact_path=artifact_path,
    )
    result = DiscoveryResult(
        status=status,
        session_id=turn.session_id,
        files_changed=turn.scope.files_changed,
        scope_violations=turn.scope.violations,
        token_usage=report.prelim.token_usage,
        telemetry=report.telemetry,
        summary=disc_summary,
        artifact_path=artifact_path,
    )
    return result, (status != "completed")
