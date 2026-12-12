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
    validate_build_order,
    validate_discover_order,
)
from ..daemon.http_client import OpenCodeClient, OpenCodeHTTPError
from ..daemon.manager import DaemonManager, DaemonStartupError
from ..session.archiver import archive_discovery_turn, archive_session_turn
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
    "quota",
    "capacity",
    "overloaded",
    "model",
    "provider",
)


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


class DelegationService:
    """Coordinates daemon lifecycle, contract validation, streaming guard, verification, and archival."""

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
                )

                if turn.timed_out:
                    status: Literal["completed", "failed", "scope_violation", "verification_failed", "timeout", "aborted"] = "timeout"
                    ver_result = VerificationResult(command=order.verification.command, skipped=True)
                elif not turn.scope.passed:
                    status = "scope_violation"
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
                )

                if turn.timed_out:
                    status: Literal["completed", "failed", "scope_violation", "timeout", "aborted"] = "timeout"
                elif not turn.scope.passed:
                    status = "scope_violation"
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
        timed_out, since_ts = await self._run_turn_streamed(
            session_id=active_session_id,
            prompt_text=prompt_text,
            model=model,
            wall_clock_s=limits.wall_clock_s,
            repo_root=repo_root,
            guard=guard,
            on_progress=on_progress,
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
        )

    async def _run_turn_streamed(
        self,
        *,
        session_id: str,
        prompt_text: str,
        model: ModelSpec,
        wall_clock_s: int,
        repo_root: Path,
        guard: TokenGuard,
        on_progress: ProgressCallback | None,
    ) -> tuple[bool, int]:
        """Connect SSE, send prompt, filter stream live, and wait with poll fallback."""
        connected_evt = asyncio.Event()
        stream_done = asyncio.Event()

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

        sse_task = asyncio.create_task(_consume_sse())
        try:
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(connected_evt.wait(), timeout=1.0)

            effective_variant = None if model.variant == "default" else model.variant
            if model.provider and model.id:
                await self.client.switch_model(
                    session_id,
                    provider=model.provider,
                    model_id=model.id,
                    variant=effective_variant,
                    directory=repo_root,
                )
            prompt_resp = await self.client.send_prompt(
                session_id,
                prompt_text,
                provider=model.provider,
                model_id=model.id,
                variant=effective_variant,
                directory=repo_root,
            )
            since_ts = int((prompt_resp.get("time") or {}).get("created") or int(time.time() * 1000))

            deadline = time.monotonic() + wall_clock_s
            while not stream_done.is_set() and not guard.is_idle:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    with contextlib.suppress(Exception):
                        await self.client.abort_session(session_id, directory=repo_root)
                    return True, since_ts

                wait_slice = min(1.0, remaining)
                try:
                    await asyncio.wait_for(stream_done.wait(), timeout=wait_slice)
                    break
                except TimeoutError:
                    if await self._poll_session_idle(session_id, since_ts, repo_root):
                        break

            return False, since_ts
        except asyncio.CancelledError:
            with contextlib.suppress(Exception):
                await asyncio.shield(self.client.abort_session(session_id, directory=repo_root))
            raise
        finally:
            sse_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await sse_task

    async def _poll_session_idle(self, session_id: str, since_ts: int, repo_root: Path) -> bool:
        try:
            messages = await self.client.get_messages(session_id, directory=repo_root)
        except OpenCodeHTTPError:
            return False
        for msg in messages:
            if not isinstance(msg, dict):
                continue
            if msg.get("type") == "idle":
                created = (msg.get("time") or {}).get("created", 0)
                if created >= since_ts:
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
