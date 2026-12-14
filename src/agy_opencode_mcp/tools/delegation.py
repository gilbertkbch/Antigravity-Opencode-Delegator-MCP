"""Core delegation pipelines for `delegate_build`, `delegate_discover`, models, and control."""

from __future__ import annotations

import asyncio
import contextlib
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

from ..config import ServerConfig
from ..contract.models import (
    DaemonStatus,
    DelegationResult,
    DiscoveryResult,
    LimitsSpec,
    ListModelsResult,
    ModelInfo,
    ModelSpec,
    PendingInteraction,
    ServerControlResult,
    TargetFiles,
    VerificationResult,
    VerificationSpec,
)
from ..contract.scope_guard import ScopeCheckOutcome, evaluate_scope
from ..contract.validate import (
    ValidatedBuildOrder,
    ValidatedDiscoverOrder,
    ValidationError,
    _SESSION_ID_RE,
    validate_build_order,
    validate_discover_order,
)
from ..daemon.http_client import OpenCodeClient, OpenCodeHTTPError
from ..daemon.manager import DaemonManager, DaemonStartupError
from ..session.archiver import archive_discovery_turn, archive_session_turn
from ..stream.interactions import (
    InteractionCallback,
    parse_form_interaction,
    parse_permission_interaction,
)
from ..stream.sanitize import sanitize_text
from ..stream.token_guard import ProgressCallback, StreamedTurnCapture, TokenGuard, cap_text
from ..util.git import snapshot_working_tree
from ..util.locks import SessionLockManager
from ..verify.runner import run_verification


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


def _extract_error_text(payload: dict[str, Any]) -> str | None:
    """Extract an error string from an OpenCode session or message payload, if present."""
    err = payload.get("error")
    if isinstance(err, str) and err.strip():
        return err.strip()
    if isinstance(err, dict):
        data = err.get("data") if isinstance(err.get("data"), dict) else {}
        msg = data.get("message") or err.get("message") or err.get("name")
        if msg:
            return str(msg).strip()
        return str(err)

    status = payload.get("status")
    if status == "error":
        return str(payload.get("message") or "OpenCode session reported error status")
    if isinstance(status, dict) and status.get("type") == "error":
        msg = status.get("message") or status.get("error")
        return str(msg).strip() if msg else "OpenCode session reported error status"

    if payload.get("type") == "error":
        msg = payload.get("message") or payload.get("text")
        return str(msg).strip() if msg else "OpenCode session error"
    return None


def _format_model_fallback_hint(error_text: str, model: ModelSpec) -> str:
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


def _cap_summary_with_prefix(prefix: str, body: str, max_chars: int, *, artifact_path: str = "") -> str:
    """Cap a composed summary to `max_chars` while keeping any status prefix intact."""
    if max_chars <= 0:
        return ""
    if len(prefix) >= max_chars:
        return prefix[:max_chars]
    capped, _ = cap_text(body, max_chars - len(prefix), artifact_path=artifact_path)
    combined = prefix + capped
    return combined if len(combined) <= max_chars else combined[:max_chars]


def build_worker_prompt(order: ValidatedBuildOrder) -> str:
    """Format a validated mutating work order into a strict worker prompt."""
    lines = [
        "Execute this scoped work order strictly inside the authorized files.",
        f"Working directory: {order.repo_root}",
        "",
        "## Objective",
        order.objective,
        "",
        "## Authorized Target Files (STRICT)",
        f"- Modify ONLY: {order.modify or ['(none)']}",
        f"- Create ONLY: {order.create or ['(none)']}",
        f"- Read-only reference: {order.read_only or ['(none)']}",
        "Do NOT create, edit, or delete any file outside Modify and Create.",
    ]
    if order.invariants:
        lines.append("")
        lines.append("## Behavioral Invariants")
        lines.extend(f"- {inv}" for inv in order.invariants)
    lines.extend(
        [
            "",
            "## Verification Command",
            f"Run `{order.verification.command}` to self-check before finishing.",
            "End with a concise executive summary of the exact changes and test results.",
        ]
    )
    return "\n".join(lines)


def build_discover_prompt(order: ValidatedDiscoverOrder) -> str:
    """Format a read-only discovery prompt."""
    lines = [
        "Perform READ-ONLY codebase discovery. Do NOT modify, create, or delete any file.",
        f"Working directory: {order.repo_root}",
        "",
        "## Discovery Objective",
        order.objective,
    ]
    if order.read_only:
        lines.extend(["", "## Suggested Starting Paths", *[f"- {p}" for p in order.read_only]])
    lines.extend(
        [
            "",
            "Return concise, structured findings citing exact file paths and symbol names.",
        ]
    )
    return "\n".join(lines)


@dataclass(slots=True)
class _TurnOutcome:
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


@dataclass(slots=True)
class _PausedTurn:
    """Saved turn context when a turn pauses for user input (`status='needs_input'`)."""

    kind: Literal["build", "discover"]
    build_order: ValidatedBuildOrder | None
    discover_order: ValidatedDiscoverOrder | None
    repo_root: Path
    pre_snapshot: dict[str, str]
    authorized_paths: list[str]
    since_ts: int
    remaining_wall_clock_s: float
    guard: TokenGuard
    secrets: list[str]
    pending_interaction: PendingInteraction


def _format_needs_input_summary(interaction: PendingInteraction) -> str:
    """Render concise instructions telling the host agent how to collect input and resume."""
    lines = [
        f"OpenCode session `{interaction.session_id}` paused waiting for user input ({interaction.kind}).",
        f"- Title: {interaction.title}",
        f"- Request ID: `{interaction.request_id}`",
    ]
    if interaction.kind == "permission":
        if interaction.action:
            lines.append(f"- Action: `{interaction.action}`")
        if interaction.resources:
            lines.append(f"- Resources: {', '.join(interaction.resources)}")
        if interaction.message:
            lines.append(f"- Details: {interaction.message}")
        lines.append(
            "Ask the user whether to allow once (`once`), always allow (`always`), or reject (`reject`), "
            "then call `opencode_reply_interaction` with `session_id`, `interaction_kind='permission'`, "
            "`request_id`, and `decision`."
        )
    else:
        field_keys = [str(f.get("key")) for f in interaction.fields if isinstance(f, dict) and f.get("key")]
        if field_keys:
            lines.append(f"- Fields: {', '.join(field_keys)}")
        lines.append(
            "Ask the user for the requested field values (see `pending_interaction.fields`), then call "
            "`opencode_reply_interaction` with `session_id`, `interaction_kind='form'`, `request_id`, "
            "and `answer` (or `cancel=True`)."
        )
    return "\n".join(lines)


class DelegationService:
    """Coordinates daemon lifecycle, contract validation, streaming guard, verification, and archival."""

    DEFAULT_HEARTBEAT_INTERVAL_S = 30.0
    DEFAULT_FALLBACK_POLL_INTERVAL_S = 30.0
    DEFAULT_BROKEN_SSE_POLL_INTERVAL_S = 1.0

    def __init__(
        self,
        config: ServerConfig,
        daemon: DaemonManager,
        client: OpenCodeClient,
        locks: SessionLockManager | None = None,
    ) -> None:
        self.config = config
        self.daemon = daemon
        self.client = client
        self.locks = locks or SessionLockManager()
        self.heartbeat_interval_s = self.DEFAULT_HEARTBEAT_INTERVAL_S
        self.fallback_poll_interval_s = self.DEFAULT_FALLBACK_POLL_INTERVAL_S
        self.broken_sse_poll_interval_s = self.DEFAULT_BROKEN_SSE_POLL_INTERVAL_S
        self._paused_turns: dict[str, _PausedTurn] = {}

    async def delegate_build(
        self,
        *,
        objective: str,
        target_files: TargetFiles,
        verification: VerificationSpec,
        session_id: str | None = None,
        invariants: list[str] | None = None,
        model: ModelSpec | None = None,
        limits: LimitsSpec | None = None,
        directory: str | None = None,
        on_progress: ProgressCallback | None = None,
        on_interaction: InteractionCallback | None = None,
    ) -> tuple[DelegationResult, bool]:
        """Run the full L1->L2->L3 pipeline for a scoped mutating work order."""
        try:
            order = await validate_build_order(
                objective=objective,
                target_files=target_files,
                verification=verification,
                session_id=session_id,
                invariants=invariants or [],
                model=model,
                limits=limits,
                directory=directory,
                config=self.config,
                client=self.client,
            )
        except (ValidationError, DaemonStartupError, OpenCodeHTTPError) as exc:
            return (
                DelegationResult(
                    status="failed",
                    session_id=session_id or "",
                    verification_results=VerificationResult(command=verification.command, skipped=True),
                    summary=sanitize_text(str(exc), self.daemon.credentials.secret_values()),
                ),
                True,
            )

        lock_key = order.session_id or f"__new__:{order.repo_root}"
        async with self.locks.get(lock_key):
            try:
                turn = await self._execute_turn(
                    session_id=order.session_id,
                    repo_root=order.repo_root,
                    title=order.objective[:80],
                    prompt_text=build_worker_prompt(order),
                    model=order.model,
                    limits=order.limits,
                    authorized_paths=[*order.modify, *order.create],
                    on_progress=on_progress,
                    on_interaction=on_interaction,
                )

                if turn.pending_interaction is not None:
                    self._paused_turns[turn.session_id] = _PausedTurn(
                        kind="build",
                        build_order=order,
                        discover_order=None,
                        repo_root=order.repo_root,
                        pre_snapshot=turn.pre_snapshot,
                        authorized_paths=[*order.modify, *order.create],
                        since_ts=turn.since_ts,
                        remaining_wall_clock_s=turn.remaining_wall_clock_s,
                        guard=turn.guard,
                        secrets=turn.secrets,
                        pending_interaction=turn.pending_interaction,
                    )
                    return (
                        DelegationResult(
                            status="needs_input",
                            session_id=turn.session_id,
                            verification_results=VerificationResult(command=order.verification.command, skipped=True),
                            summary=_format_needs_input_summary(turn.pending_interaction),
                            pending_interaction=turn.pending_interaction,
                        ),
                        False,
                    )

                return await self._finalize_build_turn(order, turn)
            except (DaemonStartupError, OpenCodeHTTPError) as exc:
                err_summary = sanitize_text(str(exc), self.daemon.credentials.secret_values())
                if isinstance(exc, OpenCodeHTTPError):
                    err_summary += _format_model_fallback_hint(err_summary, order.model)
                return (
                    DelegationResult(
                        status="failed",
                        session_id=order.session_id or "",
                        verification_results=VerificationResult(command=order.verification.command, skipped=True),
                        summary=err_summary,
                    ),
                    True,
                )

    async def delegate_discover(
        self,
        *,
        objective: str,
        read_only: list[str] | None = None,
        session_id: str | None = None,
        model: ModelSpec | None = None,
        limits: LimitsSpec | None = None,
        directory: str | None = None,
        on_progress: ProgressCallback | None = None,
        on_interaction: InteractionCallback | None = None,
    ) -> tuple[DiscoveryResult, bool]:
        """Run an isolated read-only discovery session with post-execution tree guard."""
        try:
            order = await validate_discover_order(
                objective=objective,
                read_only=read_only or [],
                session_id=session_id,
                model=model,
                limits=limits,
                directory=directory,
                config=self.config,
                client=self.client,
            )
        except (ValidationError, DaemonStartupError, OpenCodeHTTPError) as exc:
            return (
                DiscoveryResult(
                    status="failed",
                    session_id=session_id or "",
                    summary=sanitize_text(str(exc), self.daemon.credentials.secret_values()),
                ),
                True,
            )

        lock_key = order.session_id or f"__discover__:{order.repo_root}"
        async with self.locks.get(lock_key):
            try:
                turn = await self._execute_turn(
                    session_id=order.session_id,
                    repo_root=order.repo_root,
                    title=f"discover: {order.objective[:70]}",
                    prompt_text=build_discover_prompt(order),
                    model=order.model,
                    limits=order.limits,
                    authorized_paths=[],
                    on_progress=on_progress,
                    on_interaction=on_interaction,
                )

                if turn.pending_interaction is not None:
                    self._paused_turns[turn.session_id] = _PausedTurn(
                        kind="discover",
                        build_order=None,
                        discover_order=order,
                        repo_root=order.repo_root,
                        pre_snapshot=turn.pre_snapshot,
                        authorized_paths=[],
                        since_ts=turn.since_ts,
                        remaining_wall_clock_s=turn.remaining_wall_clock_s,
                        guard=turn.guard,
                        secrets=turn.secrets,
                        pending_interaction=turn.pending_interaction,
                    )
                    return (
                        DiscoveryResult(
                            status="needs_input",
                            session_id=turn.session_id,
                            summary=_format_needs_input_summary(turn.pending_interaction),
                            pending_interaction=turn.pending_interaction,
                        ),
                        False,
                    )

                return await self._finalize_discover_turn(order, turn)
            except (DaemonStartupError, OpenCodeHTTPError) as exc:
                err_summary = sanitize_text(str(exc), self.daemon.credentials.secret_values())
                if isinstance(exc, OpenCodeHTTPError):
                    err_summary += _format_model_fallback_hint(err_summary, order.model)
                return (
                    DiscoveryResult(
                        status="failed",
                        session_id=order.session_id or "",
                        summary=err_summary,
                    ),
                    True,
                )

    async def list_models(self, provider: str | None = None, directory: str | None = None) -> ListModelsResult:
        """Enumerate available OpenCode models."""
        target_dir = Path(directory).expanduser().resolve() if directory else self.config.default_directory
        raw_models = await self.client.list_models(directory=target_dir)
        models: list[ModelInfo] = []
        for entry in raw_models:
            if not isinstance(entry, dict):
                continue
            prov = str(entry.get("providerID") or entry.get("provider") or "")
            if provider and prov != provider:
                continue
            model_id = str(entry.get("modelID") or entry.get("id") or "")
            models.append(
                ModelInfo(
                    id=model_id,
                    name=str(entry.get("name") or model_id),
                    provider=prov,
                    free=bool(entry.get("free", False)),
                    context_window=entry.get("contextWindow") or entry.get("context_window"),
                )
            )
        return ListModelsResult(models=models)

    async def server_control(
        self,
        action: Literal["status", "restart", "abort"],
        *,
        session_id: str | None = None,
        directory: str | None = None,
    ) -> ServerControlResult:
        """Inspect daemon status, force a clean restart, or abort a running turn."""
        target_dir = Path(directory).expanduser().resolve() if directory else None
        aborted: bool | None = None
        msg = ""

        if action == "status":
            if self.config.auto_serve and self.daemon.info().state == "stopped":
                await self.daemon.ensure_running(target_dir)
            msg = f"Daemon is {self.daemon.info().state}."
        elif action == "restart":
            await self.daemon.restart(target_dir)
            msg = "Daemon restarted cleanly."
        elif action == "abort":
            if not session_id:
                raise ValidationError("session_id is required when action='abort'.")
            aborted = await self.client.abort_session(session_id, directory=target_dir)
            msg = f"Aborted session {session_id}."

        info = self.daemon.info()
        return ServerControlResult(
            daemon=DaemonStatus(
                state=info.state,
                pid=info.pid,
                port=info.port,
                hostname=info.hostname,
                cwd=info.cwd,
                uptime_s=info.uptime_s,
                restarts=info.restarts,
                version=info.version,
            ),
            aborted=aborted,
            message=msg,
        )

    async def reply_interaction(
        self,
        *,
        session_id: str,
        interaction_kind: Literal["permission", "form"],
        request_id: str,
        decision: Literal["once", "always", "reject"] | None = None,
        answer: dict[str, Any] | None = None,
        message: str | None = None,
        cancel: bool = False,
        directory: str | None = None,
        on_progress: ProgressCallback | None = None,
        on_interaction: InteractionCallback | None = None,
    ) -> tuple[dict[str, Any], bool]:
        """Submit a reply to a pending OpenCode interaction and resume any paused turn."""
        cleaned_sid = session_id.strip()
        if not _SESSION_ID_RE.match(cleaned_sid):
            return {"status": "failed", "session_id": session_id, "summary": f"Invalid session_id format: {session_id!r}."}, True
        cleaned_req = request_id.strip()
        if not cleaned_req:
            return {"status": "failed", "session_id": cleaned_sid, "summary": "request_id must be non-empty."}, True

        if interaction_kind == "permission":
            eff_decision: Literal["once", "always", "reject"] | None = "reject" if cancel else decision
            if eff_decision not in {"once", "always", "reject"}:
                return {
                    "status": "failed",
                    "session_id": cleaned_sid,
                    "summary": "decision ('once', 'always', or 'reject') is required for permission interactions.",
                }, True
        else:
            if not cancel and not isinstance(answer, dict):
                return {
                    "status": "failed",
                    "session_id": cleaned_sid,
                    "summary": "answer (object) is required for form interactions unless cancel=True.",
                }, True

        async with self.locks.get(cleaned_sid):
            paused = self._paused_turns.pop(cleaned_sid, None)
            target_dir = (
                paused.repo_root
                if paused is not None
                else (Path(directory).expanduser().resolve() if directory else self.config.default_directory)
            )
            try:
                if interaction_kind == "permission":
                    eff_dec: Literal["once", "always", "reject"] = "reject" if cancel else decision  # type: ignore[assignment]
                    await self.client.reply_permission(
                        cleaned_sid,
                        cleaned_req,
                        eff_dec,
                        message=message,
                        directory=target_dir,
                    )
                elif cancel:
                    with contextlib.suppress(OpenCodeHTTPError):
                        await self.client.cancel_form(cleaned_sid, cleaned_req, directory=target_dir)
                else:
                    await self.client.reply_form(
                        cleaned_sid,
                        cleaned_req,
                        answer or {},
                        directory=target_dir,
                    )
            except (DaemonStartupError, OpenCodeHTTPError) as exc:
                if paused is not None:
                    self._paused_turns[cleaned_sid] = paused
                err_text = sanitize_text(str(exc), self.daemon.credentials.secret_values())
                return {"status": "failed", "session_id": cleaned_sid, "summary": err_text}, True

            if paused is None:
                return {
                    "status": "replied",
                    "session_id": cleaned_sid,
                    "interaction_kind": interaction_kind,
                    "request_id": cleaned_req,
                    "message": "Interaction reply submitted to OpenCode.",
                }, False

            paused.guard.mark_interaction_resolved(interaction_kind, cleaned_req)
            try:
                timed_out, since_ts, next_interaction, remaining_s = await self._run_turn_streamed(
                    session_id=cleaned_sid,
                    prompt_text=None,
                    model=(paused.build_order.model if paused.build_order else paused.discover_order.model),  # type: ignore[union-attr]
                    wall_clock_s=paused.remaining_wall_clock_s,
                    repo_root=paused.repo_root,
                    guard=paused.guard,
                    on_progress=on_progress,
                    on_interaction=on_interaction,
                    initial_since_ts=paused.since_ts,
                )

                if next_interaction is not None:
                    paused.pending_interaction = next_interaction
                    paused.remaining_wall_clock_s = remaining_s
                    self._paused_turns[cleaned_sid] = paused
                    if paused.kind == "build" and paused.build_order is not None:
                        res_b = DelegationResult(
                            status="needs_input",
                            session_id=cleaned_sid,
                            verification_results=VerificationResult(command=paused.build_order.verification.command, skipped=True),
                            summary=_format_needs_input_summary(next_interaction),
                            pending_interaction=next_interaction,
                        )
                        return res_b.model_dump(), False
                    res_d = DiscoveryResult(
                        status="needs_input",
                        session_id=cleaned_sid,
                        summary=_format_needs_input_summary(next_interaction),
                        pending_interaction=next_interaction,
                    )
                    return res_d.model_dump(), False

                post_snapshot = await snapshot_working_tree(paused.repo_root)
                scope = evaluate_scope(
                    pre_snapshot=paused.pre_snapshot,
                    post_snapshot=post_snapshot,
                    authorized_paths=paused.authorized_paths,
                )
                messages, session_meta = await self._fetch_session_records(cleaned_sid, paused.repo_root)
                turn = _TurnOutcome(
                    session_id=cleaned_sid,
                    since_ts=since_ts,
                    timed_out=timed_out,
                    scope=scope,
                    messages=messages,
                    session_meta=session_meta,
                    guard=paused.guard,
                    secrets=paused.secrets,
                    pre_snapshot=paused.pre_snapshot,
                    pending_interaction=None,
                    remaining_wall_clock_s=remaining_s,
                )
                if paused.kind == "build" and paused.build_order is not None:
                    final_b, is_err_b = await self._finalize_build_turn(paused.build_order, turn)
                    return final_b.model_dump(), is_err_b
                assert paused.discover_order is not None
                final_d, is_err_d = await self._finalize_discover_turn(paused.discover_order, turn)
                return final_d.model_dump(), is_err_d
            except (DaemonStartupError, OpenCodeHTTPError) as exc:
                err_text = sanitize_text(str(exc), self.daemon.credentials.secret_values())
                return {"status": "failed", "session_id": cleaned_sid, "summary": err_text}, True

    async def _finalize_build_turn(
        self,
        order: ValidatedBuildOrder,
        turn: _TurnOutcome,
    ) -> tuple[DelegationResult, bool]:
        """Run verification, archival, and summary capping for a completed/stopped build turn."""
        if turn.timed_out:
            status: Literal[
                "completed",
                "failed",
                "scope_violation",
                "verification_failed",
                "timeout",
                "aborted",
                "needs_input",
            ] = "timeout"
            ver_result = VerificationResult(command=order.verification.command, skipped=True)
        elif not turn.scope.passed:
            status = "scope_violation"
            ver_result = VerificationResult(command=order.verification.command, skipped=True)
        elif turn.guard.is_interrupted:
            status = "aborted"
            ver_result = VerificationResult(command=order.verification.command, skipped=True)
        elif turn.guard.error_message and not turn.scope.files_changed:
            status = "failed"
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
        summary_prefix = self._status_prefix(
            status,
            wall_clock_s=order.limits.wall_clock_s,
            scope_violations=turn.scope.violations,
        )

        artifact_path = await archive_session_turn(
            repo_root=order.repo_root,
            archive_dir=self.config.archive_dir,
            session_id=turn.session_id,
            status=status,
            objective=order.objective,
            authorized_files=[*order.modify, *order.create],
            files_changed=turn.scope.files_changed,
            scope_violations=turn.scope.violations,
            verification=ver_result,
            token_usage=prelim.token_usage,
            tool_trace=prelim.tool_trace,
            summary=summary_prefix + prelim.summary,
            messages=turn.messages,
            session_meta=turn.session_meta,
            extra_secrets=turn.secrets,
        )

        final_capture, combined_summary = self._finalize_summary(
            guard=turn.guard,
            messages=turn.messages,
            since_ts=turn.since_ts,
            session_meta=turn.session_meta,
            summary_prefix=summary_prefix,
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

    async def _finalize_discover_turn(
        self,
        order: ValidatedDiscoverOrder,
        turn: _TurnOutcome,
    ) -> tuple[DiscoveryResult, bool]:
        """Run archival and summary capping for a completed/stopped discovery turn."""
        if turn.timed_out:
            status: Literal[
                "completed",
                "failed",
                "scope_violation",
                "timeout",
                "aborted",
                "needs_input",
            ] = "timeout"
        elif not turn.scope.passed:
            status = "scope_violation"
        elif turn.guard.is_interrupted:
            status = "aborted"
        elif turn.guard.error_message:
            status = "failed"
        else:
            status = "completed"

        prelim = turn.guard.build_summary(
            messages=turn.messages,
            since_ts=turn.since_ts,
            session_meta=turn.session_meta,
        )
        prefix = self._status_prefix(
            status,
            wall_clock_s=order.limits.wall_clock_s,
            scope_violations=turn.scope.violations,
            read_only=True,
        )

        artifact_path = await archive_discovery_turn(
            repo_root=order.repo_root,
            archive_dir=self.config.archive_dir,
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

        final_capture, disc_summary = self._finalize_summary(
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

    @staticmethod
    def _status_prefix(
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

    def _finalize_summary(
        self,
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
            hint = _format_model_fallback_hint(guard.error_message, model)
            if hint:
                body = sanitize_text(body + hint, secrets)
        summary = _cap_summary_with_prefix(
            sanitize_text(summary_prefix, secrets),
            body,
            max_output_chars,
            artifact_path=artifact_path,
        )
        return final_capture, summary

    async def _execute_turn(
        self,
        *,
        session_id: str | None,
        repo_root: Path,
        title: str,
        prompt_text: str,
        model: ModelSpec,
        limits: LimitsSpec,
        authorized_paths: list[str],
        on_progress: ProgressCallback | None,
        on_interaction: InteractionCallback | None = None,
    ) -> _TurnOutcome:
        """Ensure the daemon, stream one turn, and capture scope/telemetry state."""
        await self.daemon.ensure_running(repo_root)
        pre_snapshot = await snapshot_working_tree(repo_root)

        active_session_id = session_id
        if active_session_id is None:
            created = await self.client.create_session(title=title, directory=repo_root)
            active_session_id = str(created["id"])

        secrets = self.daemon.credentials.secret_values()
        guard = TokenGuard(
            session_id=active_session_id,
            max_output_chars=limits.max_output_chars,
            extra_secrets=secrets,
        )
        raw_stream_res = await self._run_turn_streamed(
            session_id=active_session_id,
            prompt_text=prompt_text,
            model=model,
            wall_clock_s=float(limits.wall_clock_s),
            repo_root=repo_root,
            guard=guard,
            on_progress=on_progress,
            on_interaction=on_interaction,
        )
        if len(raw_stream_res) == 2:
            timed_out, since_ts = raw_stream_res  # type: ignore[misc]
            pending_interaction: PendingInteraction | None = None
            remaining_s = 0.0
        else:
            timed_out, since_ts, pending_interaction, remaining_s = raw_stream_res

        if pending_interaction is not None:
            return _TurnOutcome(
                session_id=active_session_id,
                since_ts=since_ts,
                timed_out=False,
                scope=ScopeCheckOutcome(files_changed=[], violations=[]),
                messages=[],
                session_meta={},
                guard=guard,
                secrets=secrets,
                pre_snapshot=pre_snapshot,
                pending_interaction=pending_interaction,
                remaining_wall_clock_s=remaining_s,
            )

        post_snapshot = await snapshot_working_tree(repo_root)
        scope = evaluate_scope(
            pre_snapshot=pre_snapshot,
            post_snapshot=post_snapshot,
            authorized_paths=authorized_paths,
        )
        messages, session_meta = await self._fetch_session_records(active_session_id, repo_root)
        return _TurnOutcome(
            session_id=active_session_id,
            since_ts=since_ts,
            timed_out=timed_out,
            scope=scope,
            messages=messages,
            session_meta=session_meta,
            guard=guard,
            secrets=secrets,
            pre_snapshot=pre_snapshot,
            pending_interaction=None,
            remaining_wall_clock_s=remaining_s,
        )

    async def _dispatch_interaction_reply(
        self,
        *,
        session_id: str,
        interaction: PendingInteraction,
        on_interaction: InteractionCallback,
        repo_root: Path,
        guard: TokenGuard,
    ) -> tuple[bool, float]:
        """Forward a pending interaction via `on_interaction`, returning `(handled, wait_elapsed_s)`."""
        wait_started_at = time.monotonic()
        resolution = await on_interaction(interaction)
        wait_elapsed = time.monotonic() - wait_started_at
        if not resolution.handled:
            return False, wait_elapsed

        guard.mark_interaction_resolved(interaction.kind, interaction.request_id)
        if interaction.kind == "permission":
            await self.client.reply_permission(
                session_id,
                interaction.request_id,
                resolution.decision or "reject",
                message=resolution.message,
                directory=repo_root,
            )
        elif resolution.action == "accept":
            try:
                await self.client.reply_form(
                    session_id,
                    interaction.request_id,
                    resolution.answer or {},
                    directory=repo_root,
                )
            except OpenCodeHTTPError as exc:
                if exc.status_code not in {404, 409}:
                    raise
        else:
            with contextlib.suppress(OpenCodeHTTPError):
                await self.client.cancel_form(session_id, interaction.request_id, directory=repo_root)
        return True, wait_elapsed

    async def _run_turn_streamed(
        self,
        *,
        session_id: str,
        prompt_text: str | None,
        model: ModelSpec,
        wall_clock_s: float,
        repo_root: Path,
        guard: TokenGuard,
        on_progress: ProgressCallback | None,
        on_interaction: InteractionCallback | None = None,
        initial_since_ts: int | None = None,
    ) -> tuple[bool, int, PendingInteraction | None, float]:
        """Connect SSE, send prompt (when provided), handle interactions, and wait with poll fallback."""
        connected_evt = asyncio.Event()
        stream_done = asyncio.Event()
        sse_ended_evt = asyncio.Event()

        async def _consume_sse() -> None:
            try:
                async for event in self.client.stream_events(directory=repo_root):
                    if event.get("type") == "server.connected":
                        connected_evt.set()
                        continue
                    connected_evt.set()
                    await guard.feed_event(event, on_progress=on_progress)
                    if guard.is_idle:
                        stream_done.set()
                        return
            except asyncio.CancelledError:
                raise
            except Exception:
                # Poll fallback below handles completion if SSE closes or is unsupported.
                connected_evt.set()
            finally:
                sse_ended_evt.set()

        sse_task = asyncio.create_task(_consume_sse())
        prompt_task: asyncio.Task[dict[str, Any]] | None = None
        try:
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(connected_evt.wait(), timeout=1.0)

            turn_started_at = time.monotonic()
            since_ts = initial_since_ts if initial_since_ts is not None else int(time.time() * 1000)

            if prompt_text is not None:
                effective_variant = None if model.variant == "default" else model.variant
                if model.provider and model.id:
                    await self.client.switch_model(
                        session_id,
                        provider=model.provider,
                        model_id=model.id,
                        variant=effective_variant,
                        directory=repo_root,
                    )

                prompt_task = asyncio.create_task(
                    self.client.send_prompt(
                        session_id,
                        prompt_text,
                        provider=model.provider,
                        model_id=model.id,
                        variant=effective_variant,
                        directory=repo_root,
                        timeout=float(wall_clock_s),
                    )
                )
                prompt_checked = False
            else:
                prompt_checked = True

            last_heartbeat_at = turn_started_at
            last_poll_at = turn_started_at
            deadline = turn_started_at + float(wall_clock_s)

            while True:
                if prompt_task is not None and prompt_task.done() and not prompt_checked:
                    prompt_checked = True
                    prompt_resp = prompt_task.result()
                    since_ts = int((prompt_resp.get("time") or {}).get("created") or since_ts)

                while not guard.interaction_queue.empty():
                    interaction = guard.interaction_queue.get_nowait()
                    if guard.is_interaction_resolved(interaction.kind, interaction.request_id):
                        continue
                    if on_interaction is None:
                        return False, since_ts, interaction, max(1.0, deadline - time.monotonic())
                    handled, wait_elapsed = await self._dispatch_interaction_reply(
                        session_id=session_id,
                        interaction=interaction,
                        on_interaction=on_interaction,
                        repo_root=repo_root,
                        guard=guard,
                    )
                    # Pause wall_clock_s while waiting for user input.
                    deadline += wait_elapsed
                    last_heartbeat_at = time.monotonic()
                    if not handled:
                        return False, since_ts, interaction, max(1.0, deadline - time.monotonic())

                if stream_done.is_set() or guard.is_idle:
                    break

                now = time.monotonic()
                remaining = deadline - now
                if remaining <= 0:
                    with contextlib.suppress(Exception):
                        await self.client.abort_session(session_id, directory=repo_root)
                    return True, since_ts, None, 0.0

                if on_progress is not None:
                    last_activity = max(guard.last_event_at, last_heartbeat_at)
                    if (now - last_activity) >= self.heartbeat_interval_s:
                        await guard.emit_heartbeat(int(now - turn_started_at), on_progress)
                        last_heartbeat_at = time.monotonic()

                poll_interval = (
                    self.broken_sse_poll_interval_s
                    if sse_ended_evt.is_set()
                    else self.fallback_poll_interval_s
                )
                if (now - last_poll_at) >= poll_interval:
                    last_poll_at = now
                    if await self._poll_session_state(session_id, since_ts, repo_root, guard):
                        break
                    if not guard.interaction_queue.empty():
                        continue

                next_poll_in = max(0.01, poll_interval - (time.monotonic() - last_poll_at))
                wait_slice = min(remaining, next_poll_in)
                if on_progress is not None:
                    last_activity = max(guard.last_event_at, last_heartbeat_at)
                    next_hb_in = max(0.01, self.heartbeat_interval_s - (time.monotonic() - last_activity))
                    wait_slice = min(wait_slice, next_hb_in)

                interaction_waiter = asyncio.create_task(guard.interaction_queue.get())
                waiters: list[asyncio.Task[Any]] = [
                    asyncio.create_task(stream_done.wait()),
                    interaction_waiter,
                ]
                if prompt_task is not None and not prompt_checked:
                    waiters.append(prompt_task)
                if not sse_ended_evt.is_set():
                    waiters.append(asyncio.create_task(sse_ended_evt.wait()))

                done, pending = await asyncio.wait(
                    waiters,
                    timeout=wait_slice,
                    return_when=asyncio.FIRST_COMPLETED,
                )
                for task in pending:
                    if task is not prompt_task:
                        task.cancel()
                        with contextlib.suppress(asyncio.CancelledError):
                            await task
                dequeued_interaction: PendingInteraction | None = None
                for task in done:
                    if task is interaction_waiter:
                        with contextlib.suppress(asyncio.CancelledError):
                            dequeued_interaction = task.result()
                    elif task is not prompt_task:
                        with contextlib.suppress(asyncio.CancelledError):
                            await task

                if dequeued_interaction is not None:
                    guard.interaction_queue.put_nowait(dequeued_interaction)

            if prompt_task is not None and not prompt_checked:
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(asyncio.shield(prompt_task), timeout=0.1)
                if prompt_task.done():
                    prompt_checked = True
                    prompt_resp = prompt_task.result()
                    since_ts = int((prompt_resp.get("time") or {}).get("created") or since_ts)

            return False, since_ts, None, max(0.0, deadline - time.monotonic())
        except asyncio.CancelledError:
            with contextlib.suppress(Exception):
                await asyncio.shield(self.client.abort_session(session_id, directory=repo_root))
            raise
        finally:
            if prompt_task is not None and not prompt_task.done():
                prompt_task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await prompt_task
            sse_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await sse_task

    async def _poll_session_state(
        self,
        session_id: str,
        since_ts: int,
        repo_root: Path,
        guard: TokenGuard,
    ) -> bool:
        """Check daemon liveness, session error metadata, and turn messages as an SSE fallback."""
        if self.daemon._process is not None and not self.daemon._is_process_alive():
            guard.record_error("OpenCode daemon exited unexpectedly while turn was running.")
            return True

        try:
            session_meta = await self.client.get_session(
                session_id,
                directory=repo_root,
                verify_health=False,
                retry_on_disconnect=False,
            )
        except OpenCodeHTTPError as exc:
            if exc.status_code >= 500:
                guard.record_error(f"OpenCode daemon session check failed ({exc.status_code}): {exc.message}")
                return True
            session_meta = {}

        if session_meta:
            sess_err = _extract_error_text(session_meta)
            if sess_err:
                guard.record_error(sess_err)
                return True

        with contextlib.suppress(OpenCodeHTTPError):
            perms = await self.client.list_permissions(
                session_id,
                directory=repo_root,
                verify_health=False,
                retry_on_disconnect=False,
            )
            for item in perms:
                interaction = parse_permission_interaction(
                    item,
                    fallback_session_id=session_id,
                    extra_secrets=guard.extra_secrets,
                )
                if interaction is not None:
                    guard.enqueue_interaction(interaction)

        with contextlib.suppress(OpenCodeHTTPError):
            forms = await self.client.list_forms(
                session_id,
                directory=repo_root,
                verify_health=False,
                retry_on_disconnect=False,
            )
            for item in forms:
                interaction = parse_form_interaction(
                    item,
                    fallback_session_id=session_id,
                    extra_secrets=guard.extra_secrets,
                )
                if interaction is not None:
                    guard.enqueue_interaction(interaction)

        try:
            messages = await self.client.get_messages(
                session_id,
                directory=repo_root,
                verify_health=False,
                retry_on_disconnect=False,
            )
        except OpenCodeHTTPError as exc:
            if exc.status_code >= 500:
                guard.record_error(f"OpenCode message poll failed ({exc.status_code}): {exc.message}")
                return True
            return False

        for msg in messages:
            if not isinstance(msg, dict):
                continue
            created = (msg.get("time") or {}).get("created", 0) if isinstance(msg.get("time"), dict) else 0
            if since_ts and created and created < since_ts:
                continue
            msg_err = _extract_error_text(msg)
            if msg_err:
                guard.record_error(msg_err)
                return True
            if msg.get("type") == "idle" and created >= since_ts:
                return True
        return False

    async def _fetch_session_records(
        self, session_id: str, repo_root: Path
    ) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        messages: list[dict[str, Any]] = []
        session_meta: dict[str, Any] = {}
        with contextlib.suppress(OpenCodeHTTPError):
            messages = await self.client.get_messages(session_id, directory=repo_root)
        with contextlib.suppress(OpenCodeHTTPError):
            session_meta = await self.client.get_session(session_id, directory=repo_root)
        return messages, session_meta
