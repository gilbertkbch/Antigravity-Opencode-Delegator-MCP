"""Verification, archival, summary formatting, and result construction for completed turns."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Literal

from ...contract.models import (
    DelegationResult,
    DiscoveryResult,
    ModelSpec,
    PendingInteraction,
    VerificationResult,
)
from ...contract.scope_guard import ScopeCheckOutcome
from ...contract.validate import ValidatedBuildOrder, ValidatedDiscoverOrder
from ...session.archiver import archive_discovery_turn, archive_session_turn
from ...stream.sanitize import sanitize_text
from ...stream.token_guard import StreamedTurnCapture, TokenGuard, cap_text
from ...verify.runner import run_verification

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


@dataclass(slots=True)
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


def status_prefix(
    status: str,
    *,
    wall_clock_s: int,
    scope_violations: list[str],
    read_only: bool = False,
) -> str:
    """Return the status banner that must survive summary capping."""
    if status == "scope_violation":
        if read_only:
            return f"READ-ONLY VIOLATION: discovery modified files: {', '.join(scope_violations)}.\n\n"
        return (
            f"SCOPE VIOLATION: unauthorized files changed: {', '.join(scope_violations)}. "
            "Verification skipped; working tree left intact for inspection.\n\n"
        )
    if status == "timeout":
        return f"Turn timed out after {wall_clock_s}s and was aborted.\n\n"
    if status == "aborted":
        return "Turn was interrupted/aborted.\n\n"
    return ""


def finalize_summary(
    *,
    guard: TokenGuard,
    messages: list[dict[str, Any]],
    since_ts: int,
    session_meta: dict[str, Any],
    summary_prefix: str,
    status: str,
    model: ModelSpec,
    secrets: list[str],
    max_output_chars: int,
    artifact_path: str,
) -> tuple[StreamedTurnCapture, str]:
    """Build the final capped summary, keeping status prefixes and fallback hints."""
    final_capture = guard.build_summary(
        messages=messages,
        since_ts=since_ts,
        session_meta=session_meta,
        artifact_path=artifact_path,
    )
    body = final_capture.summary
    if status == "failed" and guard.error_message:
        hint = format_model_fallback_hint(guard.error_message, model)
        if hint:
            body = sanitize_text(body + hint, secrets)
    summary = cap_summary_with_prefix(
        sanitize_text(summary_prefix, secrets),
        body,
        max_output_chars,
        artifact_path=artifact_path,
    )
    return final_capture, summary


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


async def finalize_build_turn(
    order: ValidatedBuildOrder,
    turn: TurnOutcome,
    *,
    archive_dir: str,
) -> tuple[DelegationResult, bool]:
    """Run verification, archival, and summary capping for a completed/stopped build turn."""
    terminal = _resolve_terminal_status(turn, fail_only_if_no_changes=True)
    if terminal is not None:
        status: Literal[
            "completed",
            "failed",
            "scope_violation",
            "verification_failed",
            "timeout",
            "aborted",
            "needs_input",
        ] = terminal
        ver_result = VerificationResult(command=order.verification.command, skipped=True)
    else:
        ver_result = await run_verification(
            order.repo_root,
            order.verification.command,
            timeout_s=order.verification.timeout_s,
            max_output_chars=order.limits.max_output_chars,
        )
        status = "completed" if ver_result.exit_code == 0 else "verification_failed"

    ver_result = ver_result.model_copy(
        update={"output_tail": sanitize_text(ver_result.output_tail, turn.secrets)}
    )
    prelim = turn.guard.build_summary(
        messages=turn.messages,
        since_ts=turn.since_ts,
        session_meta=turn.session_meta,
    )
    prefix = status_prefix(
        status,
        wall_clock_s=order.limits.wall_clock_s,
        scope_violations=turn.scope.violations,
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
        token_usage=prelim.token_usage,
        tool_trace=prelim.tool_trace,
        summary=prefix + prelim.summary,
        messages=turn.messages,
        session_meta=turn.session_meta,
        extra_secrets=turn.secrets,
    )
    final_capture, combined_summary = finalize_summary(
        guard=turn.guard,
        messages=turn.messages,
        since_ts=turn.since_ts,
        session_meta=turn.session_meta,
        summary_prefix=prefix,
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
        token_usage=final_capture.token_usage,
        summary=combined_summary,
        artifact_path=artifact_path,
    )
    return result, (status != "completed")


async def finalize_discover_turn(
    order: ValidatedDiscoverOrder,
    turn: TurnOutcome,
    *,
    archive_dir: str,
) -> tuple[DiscoveryResult, bool]:
    """Run archival and summary capping for a completed/stopped discovery turn."""
    status: Literal[
        "completed",
        "failed",
        "scope_violation",
        "timeout",
        "aborted",
        "needs_input",
    ] = _resolve_terminal_status(turn) or "completed"

    prelim = turn.guard.build_summary(
        messages=turn.messages,
        since_ts=turn.since_ts,
        session_meta=turn.session_meta,
    )
    prefix = status_prefix(
        status,
        wall_clock_s=order.limits.wall_clock_s,
        scope_violations=turn.scope.violations,
        read_only=True,
    )
    artifact_path = await archive_discovery_turn(
        repo_root=order.repo_root,
        archive_dir=archive_dir,
        session_id=turn.session_id,
        status=status,
        objective=order.objective,
        read_only_hints=order.read_only,
        files_changed=turn.scope.files_changed,
        scope_violations=turn.scope.violations,
        token_usage=prelim.token_usage,
        tool_trace=prelim.tool_trace,
        summary=prefix + prelim.summary,
        messages=turn.messages,
        session_meta=turn.session_meta,
        extra_secrets=turn.secrets,
    )
    final_capture, disc_summary = finalize_summary(
        guard=turn.guard,
        messages=turn.messages,
        since_ts=turn.since_ts,
        session_meta=turn.session_meta,
        summary_prefix=prefix,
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
        token_usage=final_capture.token_usage,
        summary=disc_summary,
        artifact_path=artifact_path,
    )
    return result, (status != "completed")
