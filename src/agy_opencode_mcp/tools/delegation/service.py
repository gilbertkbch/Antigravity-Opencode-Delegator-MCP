"""Public orchestration for delegation, model discovery, control, and resume."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any, Literal, TypeVar

from ...config import ServerConfig
from ...contract.models import (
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
    TurnTelemetry,
    VerificationResult,
    VerificationSpec,
)
from ...contract.scope_guard import ScopeCheckOutcome, evaluate_scope
from ...contract.validate import (
    ValidatedBuildOrder,
    ValidatedDiscoverOrder,
    ValidationError,
    _SESSION_ID_RE,
    validate_build_order,
    validate_discover_order,
)
from ...daemon.http_client import OpenCodeClient, OpenCodeHTTPError, extract_model_identity
from ...daemon.manager import DaemonManager, DaemonPool, DaemonStartupError, coerce_daemon_pool
from ...stream.interactions import InteractionCallback
from ...stream.sanitize import sanitize_text
from ...stream.token_guard import ProgressCallback, TokenGuard
from ...state import read_delegator_enabled, write_delegator_enabled
from ...util.git import snapshot_working_tree
from ...util.locks import SessionLockManager
from .prompts import build_discover_prompt, build_worker_prompt
from .results import (
    TurnOutcome,
    finalize_build_turn,
    finalize_discover_turn,
    format_model_fallback_hint,
)
from .turns import (
    DEFAULT_BROKEN_SSE_POLL_INTERVAL_S,
    DEFAULT_FALLBACK_POLL_INTERVAL_S,
    DEFAULT_HEARTBEAT_INTERVAL_S,
    BudgetPolicy,
    StreamOutcome,
    TurnRunner,
    send_interaction_reply,
)

ValidatedOrder = ValidatedBuildOrder | ValidatedDiscoverOrder
_OrderT = TypeVar("_OrderT", ValidatedBuildOrder, ValidatedDiscoverOrder)
_ResultT = TypeVar("_ResultT", DelegationResult, DiscoveryResult)


def format_needs_input_summary(interaction: PendingInteraction) -> str:
    """Render concise instructions telling the host agent how to collect input and resume."""
    lines = [
        f"OpenCode session `{interaction.session_id}` paused waiting for user input ({interaction.kind}).",
        f"- Title: {interaction.title}",
        f"- Request ID: `{interaction.request_id}`",
    ]
    if interaction.kind == "permission":
        lines.extend(_permission_guidance_lines(interaction))
    else:
        lines.extend(_form_guidance_lines(interaction))
    return "\n".join(lines)


def _permission_guidance_lines(interaction: PendingInteraction) -> list[str]:
    lines: list[str] = []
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
    return lines


def _form_guidance_lines(interaction: PendingInteraction) -> list[str]:
    lines: list[str] = []
    field_keys = [str(f.get("key")) for f in interaction.fields if isinstance(f, dict) and f.get("key")]
    if field_keys:
        lines.append(f"- Fields: {', '.join(field_keys)}")
    lines.append(
        "Ask the user for the requested field values (see `pending_interaction.fields`), then call "
        "`opencode_reply_interaction` with `session_id`, `interaction_kind='form'`, `request_id`, "
        "and `answer` (or `cancel=True`)."
    )
    return lines


def _build_failure_result(
    *,
    session_id: str | None,
    verification: VerificationSpec,
    summary: str,
) -> DelegationResult:
    return DelegationResult(
        status="failed",
        session_id=session_id or "",
        verification_results=VerificationResult(command=verification.command, skipped=True),
        telemetry=TurnTelemetry(recommend_fresh_session=True),
        summary=summary,
    )


def _discover_failure_result(*, session_id: str | None, summary: str) -> DiscoveryResult:
    return DiscoveryResult(
        status="failed",
        session_id=session_id or "",
        telemetry=TurnTelemetry(recommend_fresh_session=True),
        summary=summary,
    )


@dataclass(frozen=True, slots=True)
class _PausedTurn:
    """Saved turn context when a turn pauses for user input (`status='needs_input'`)."""

    order: ValidatedOrder
    pre_snapshot: dict[str, str]
    authorized_paths: tuple[str, ...]
    since_ts: int
    remaining_wall_clock_s: float
    guard: TokenGuard
    secrets: list[str]
    pending_interaction: PendingInteraction
    worker_elapsed_s: float = 0.0
    daemon_handle: DaemonManager | None = None


@dataclass(frozen=True, slots=True)
class _ControlOutcome:
    """Normalized result of one `server_control` action handler."""

    delegator_enabled: bool
    message: str
    aborted: bool | None = None


class DelegationService:
    """Coordinate validation, execution, interaction resume, and result finalization."""

    DEFAULT_HEARTBEAT_INTERVAL_S = DEFAULT_HEARTBEAT_INTERVAL_S
    DEFAULT_FALLBACK_POLL_INTERVAL_S = DEFAULT_FALLBACK_POLL_INTERVAL_S
    DEFAULT_BROKEN_SSE_POLL_INTERVAL_S = DEFAULT_BROKEN_SSE_POLL_INTERVAL_S

    def __init__(
        self,
        config: ServerConfig,
        daemon: DaemonPool | DaemonManager,
        client: OpenCodeClient,
        locks: SessionLockManager | None = None,
    ) -> None:
        self.config = config
        self.daemon = coerce_daemon_pool(daemon)
        self.client = client
        self.locks = locks or SessionLockManager()
        self._paused_turns: dict[str, _PausedTurn] = {}
        budget_policy = BudgetPolicy(
            enabled=self.config.governor_enabled,
            soft_deadline_fraction=self.config.soft_deadline_fraction,
            wrapup_reserve_s=float(self.config.wrapup_reserve_s),
        )
        self._turn_runner = TurnRunner(
            daemon,
            client,
            heartbeat_interval_s=self.DEFAULT_HEARTBEAT_INTERVAL_S,
            fallback_poll_interval_s=self.DEFAULT_FALLBACK_POLL_INTERVAL_S,
            broken_sse_poll_interval_s=self.DEFAULT_BROKEN_SSE_POLL_INTERVAL_S,
            budget_policy=budget_policy,
        )

    @property
    def heartbeat_interval_s(self) -> float:
        return self._turn_runner.heartbeat_interval_s

    @heartbeat_interval_s.setter
    def heartbeat_interval_s(self, value: float) -> None:
        self._turn_runner.heartbeat_interval_s = value

    @property
    def fallback_poll_interval_s(self) -> float:
        return self._turn_runner.fallback_poll_interval_s

    @fallback_poll_interval_s.setter
    def fallback_poll_interval_s(self, value: float) -> None:
        self._turn_runner.fallback_poll_interval_s = value

    @property
    def broken_sse_poll_interval_s(self) -> float:
        return self._turn_runner.broken_sse_poll_interval_s

    @broken_sse_poll_interval_s.setter
    def broken_sse_poll_interval_s(self, value: float) -> None:
        self._turn_runner.broken_sse_poll_interval_s = value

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
            summary = sanitize_text(str(exc), self.daemon.all_secret_values())
            return (
                _build_failure_result(session_id=session_id, verification=verification, summary=summary),
                True,
            )

        async def _finalize(
            build_order: ValidatedBuildOrder, turn: TurnOutcome
        ) -> tuple[DelegationResult, bool]:
            return await finalize_build_turn(build_order, turn, archive_dir=self.config.archive_dir)

        def _transport_failure(build_order: ValidatedBuildOrder, summary: str) -> DelegationResult:
            return _build_failure_result(
                session_id=build_order.session_id,
                verification=build_order.verification,
                summary=summary,
            )

        return await self._run_order_pipeline(
            order,
            lock_key=order.session_id or f"__new__:{order.repo_root}",
            title=order.objective[:80],
            prompt_text=build_worker_prompt(order, shell=self.config.worker_shell),
            authorized_paths=(*order.modify, *order.create),
            on_progress=on_progress,
            on_interaction=on_interaction,
            finalize=_finalize,
            needs_input=self._needs_input_result,
            transport_failure=_transport_failure,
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
            summary = sanitize_text(str(exc), self.daemon.all_secret_values())
            return (_discover_failure_result(session_id=session_id, summary=summary), True)

        async def _finalize(
            discover_order: ValidatedDiscoverOrder, turn: TurnOutcome
        ) -> tuple[DiscoveryResult, bool]:
            return await finalize_discover_turn(discover_order, turn, archive_dir=self.config.archive_dir)

        def _transport_failure(discover_order: ValidatedDiscoverOrder, summary: str) -> DiscoveryResult:
            return _discover_failure_result(session_id=discover_order.session_id, summary=summary)

        return await self._run_order_pipeline(
            order,
            lock_key=order.session_id or f"__discover__:{order.repo_root}",
            title=f"discover: {order.objective[:70]}",
            prompt_text=build_discover_prompt(order, shell=self.config.worker_shell),
            authorized_paths=(),
            on_progress=on_progress,
            on_interaction=on_interaction,
            finalize=_finalize,
            needs_input=self._needs_input_result,
            transport_failure=_transport_failure,
        )

    async def _run_order_pipeline(
        self,
        order: _OrderT,
        *,
        lock_key: str,
        title: str,
        prompt_text: str,
        authorized_paths: Sequence[str],
        on_progress: ProgressCallback | None,
        on_interaction: InteractionCallback | None,
        finalize: Callable[[_OrderT, TurnOutcome], Awaitable[tuple[_ResultT, bool]]],
        needs_input: Callable[[_OrderT, str, PendingInteraction], _ResultT],
        transport_failure: Callable[[_OrderT, str], _ResultT],
    ) -> tuple[_ResultT, bool]:
        """Execute a validated order under its session lock and map pause/transport outcomes."""
        async with self.locks.get(lock_key):
            try:
                async with self.daemon.acquire(order.repo_root) as daemon_handle:
                    turn = await self._execute_turn(
                        session_id=order.session_id,
                        repo_root=order.repo_root,
                        title=title,
                        prompt_text=prompt_text,
                        model=order.model,
                        limits=order.limits,
                        authorized_paths=authorized_paths,
                        on_progress=on_progress,
                        on_interaction=on_interaction,
                        daemon_handle=daemon_handle,
                    )
                    if turn.pending_interaction is not None:
                        self._record_paused_turn(order, turn, authorized_paths, daemon_handle)
                        return needs_input(order, turn.session_id, turn.pending_interaction), False
                    return await finalize(order, turn)
            except (DaemonStartupError, OpenCodeHTTPError) as exc:
                return transport_failure(order, self._format_transport_error(exc, order.model)), True

    async def list_models(self, provider: str | None = None, directory: str | None = None) -> ListModelsResult:
        """Enumerate available OpenCode models."""
        target_dir = Path(directory).expanduser().resolve() if directory else self.config.default_directory
        raw_models = await self.client.list_models(directory=target_dir)
        models: list[ModelInfo] = []
        for entry in raw_models:
            if not isinstance(entry, dict):
                continue
            prov, model_id = extract_model_identity(entry)
            if provider and prov != provider:
                continue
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
        action: Literal["status", "restart", "abort", "enable", "disable"],
        *,
        session_id: str | None = None,
        directory: str | None = None,
        scope: Literal["session", "global"] = "session",
        session_disabled: bool = False,
    ) -> ServerControlResult:
        """Inspect daemon status, force a clean restart, abort a turn, or toggle delegation tools.

        `session_disabled` reflects a process-local (session-scoped) disable so `status` does not
        auto-spawn a daemon while the delegator is effectively off for this MCP process.
        """
        target_dir = Path(directory).expanduser().resolve() if directory else None

        if action == "status":
            outcome = await self._control_status(target_dir, session_disabled=session_disabled)
        elif action == "restart":
            outcome = await self._control_restart(target_dir)
        elif action == "abort":
            outcome = await self._control_abort(session_id, target_dir)
        elif action in {"enable", "disable"}:
            outcome = await self._control_set_enabled(action == "enable", scope=scope)
        else:  # pragma: no cover - guarded by Literal validation
            raise ValidationError(f"Unknown server control action: {action!r}.")

        daemon_status, daemon_statuses = self.daemon_statuses(target_dir)
        return ServerControlResult(
            daemon=daemon_status,
            daemons=daemon_statuses,
            aborted=outcome.aborted,
            message=outcome.message,
            delegator_enabled=outcome.delegator_enabled,
        )

    def daemon_statuses(self, target_dir: Path | None = None) -> tuple[DaemonStatus, list[DaemonStatus]]:
        """Return `(target_daemon_status, all_pooled_daemon_statuses)` for the current pool snapshot."""
        info = self._current_info(target_dir)
        return self._daemon_status(info), [self._daemon_status(entry) for entry in self.daemon.info_all()]

    @staticmethod
    def _daemon_status(info: Any) -> DaemonStatus:
        return DaemonStatus(
            state=info.state,
            pid=info.pid,
            port=info.port,
            hostname=info.hostname,
            cwd=info.cwd,
            uptime_s=info.uptime_s,
            restarts=info.restarts,
            version=info.version,
        )

    def _current_info(self, target_dir: Path | None) -> Any:
        return self.daemon.info(target_dir) if target_dir is not None else self.daemon.info()

    async def _control_status(
        self,
        target_dir: Path | None,
        *,
        session_disabled: bool = False,
    ) -> _ControlOutcome:
        enabled = read_delegator_enabled(self.config.state_file)
        effective_enabled = enabled and not session_disabled
        info = self._current_info(target_dir)
        if effective_enabled and self.config.auto_serve and info.state == "stopped":
            await self.daemon.ensure_running(target_dir)
            info = self._current_info(target_dir)
        return _ControlOutcome(
            delegator_enabled=effective_enabled,
            message=f"Daemon is {info.state}.",
        )

    async def _control_restart(self, target_dir: Path | None) -> _ControlOutcome:
        enabled = read_delegator_enabled(self.config.state_file)
        await self.daemon.restart(target_dir)
        return _ControlOutcome(delegator_enabled=enabled, message="Daemon restarted cleanly.")

    async def _control_abort(
        self, session_id: str | None, target_dir: Path | None
    ) -> _ControlOutcome:
        enabled = read_delegator_enabled(self.config.state_file)
        if not session_id:
            raise ValidationError("session_id is required when action='abort'.")
        aborted = await self.client.abort_session(session_id, directory=target_dir)
        return _ControlOutcome(
            delegator_enabled=enabled,
            message=f"Aborted session {session_id}.",
            aborted=aborted,
        )

    async def _control_set_enabled(
        self,
        enabled: bool,
        *,
        scope: Literal["session", "global"] = "session",
    ) -> _ControlOutcome:
        if enabled:
            write_delegator_enabled(self.config.state_file, True)
            return _ControlOutcome(
                delegator_enabled=True,
                message="Opencode delegate has been successfully turned on.",
            )
        # Session-scoped disable affects only this MCP process; global disable persists the state file.
        # Tool hiding, draining, and pool shutdown are coordinated by the server toggle controller.
        if scope == "global":
            write_delegator_enabled(self.config.state_file, False)
        return _ControlOutcome(
            delegator_enabled=False,
            message="Opencode delegate has been successfully turned off.",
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
        cleaned_req = request_id.strip()
        validation_error = self._validate_reply_input(
            session_id=session_id,
            cleaned_sid=cleaned_sid,
            cleaned_req=cleaned_req,
            interaction_kind=interaction_kind,
            decision=decision,
            answer=answer,
            cancel=cancel,
        )
        if validation_error is not None:
            return validation_error, True

        async with self.locks.get(cleaned_sid):
            paused = self._paused_turns.pop(cleaned_sid, None)
            target_dir = (
                paused.order.repo_root
                if paused is not None
                else (Path(directory).expanduser().resolve() if directory else self.config.default_directory)
            )
            try:
                await send_interaction_reply(
                    self.client,
                    session_id=cleaned_sid,
                    interaction_kind=interaction_kind,
                    request_id=cleaned_req,
                    directory=target_dir,
                    decision=decision,
                    answer=answer,
                    message=message,
                    cancel=cancel,
                )
            except (DaemonStartupError, OpenCodeHTTPError) as exc:
                if paused is not None:
                    self._paused_turns[cleaned_sid] = paused
                err_text = sanitize_text(str(exc), self.daemon.all_secret_values())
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
                if paused.daemon_handle is not None:
                    # Hold an active-turn reference for the entire resume stream + post-turn verification
                    # so idle eviction / drain cannot stop the daemon mid-resume.
                    self.daemon.retain(paused.daemon_handle)
                try:
                    return await self._resume_paused_turn(
                        paused,
                        session_id=cleaned_sid,
                        on_progress=on_progress,
                        on_interaction=on_interaction,
                    )
                finally:
                    if paused.daemon_handle is not None:
                        self.daemon.release(paused.daemon_handle)
            finally:
                if paused.daemon_handle is not None:
                    self.daemon.release_paused(paused.daemon_handle)

    @staticmethod
    def _validate_reply_input(
        *,
        session_id: str,
        cleaned_sid: str,
        cleaned_req: str,
        interaction_kind: Literal["permission", "form"],
        decision: Literal["once", "always", "reject"] | None,
        answer: dict[str, Any] | None,
        cancel: bool,
    ) -> dict[str, Any] | None:
        if not _SESSION_ID_RE.match(cleaned_sid):
            return {
                "status": "failed",
                "session_id": session_id,
                "summary": f"Invalid session_id format: {session_id!r}.",
            }
        if not cleaned_req:
            return {"status": "failed", "session_id": cleaned_sid, "summary": "request_id must be non-empty."}
        if interaction_kind == "permission":
            effective_decision = "reject" if cancel else decision
            if effective_decision not in {"once", "always", "reject"}:
                return {
                    "status": "failed",
                    "session_id": cleaned_sid,
                    "summary": "decision ('once', 'always', or 'reject') is required for permission interactions.",
                }
            return None
        if not cancel and not isinstance(answer, dict):
            return {
                "status": "failed",
                "session_id": cleaned_sid,
                "summary": "answer (object) is required for form interactions unless cancel=True.",
            }
        return None

    async def _resume_paused_turn(
        self,
        paused: _PausedTurn,
        *,
        session_id: str,
        on_progress: ProgressCallback | None,
        on_interaction: InteractionCallback | None,
    ) -> tuple[dict[str, Any], bool]:
        try:
            stream = await self._turn_runner.run_streamed(
                session_id=session_id,
                prompt_text=None,
                model=paused.order.model,
                wall_clock_s=paused.remaining_wall_clock_s,
                budget_wall_clock_s=float(paused.order.limits.wall_clock_s),
                repo_root=paused.order.repo_root,
                guard=paused.guard,
                on_progress=on_progress,
                on_interaction=on_interaction,
                initial_since_ts=paused.since_ts,
                daemon_handle=paused.daemon_handle,
            )
            stream.worker_elapsed_s += paused.worker_elapsed_s
            if stream.pending_interaction is not None:
                if paused.daemon_handle is not None:
                    # Transfer the paused reference to the re-recorded paused turn.
                    self.daemon.retain_paused(paused.daemon_handle)
                self._paused_turns[session_id] = replace(
                    paused,
                    pending_interaction=stream.pending_interaction,
                    remaining_wall_clock_s=stream.remaining_wall_clock_s,
                    worker_elapsed_s=stream.worker_elapsed_s,
                )
                result = self._needs_input_result(paused.order, session_id, stream.pending_interaction)
                return result.model_dump(), False

            turn = await self._build_turn_outcome(
                session_id=session_id,
                repo_root=paused.order.repo_root,
                pre_snapshot=paused.pre_snapshot,
                authorized_paths=paused.authorized_paths,
                stream=stream,
                guard=paused.guard,
                secrets=paused.secrets,
            )
            final_res, is_err = await self._finalize_order_turn(paused.order, turn)
            return final_res.model_dump(), is_err
        except (DaemonStartupError, OpenCodeHTTPError) as exc:
            return {
                "status": "failed",
                "session_id": session_id,
                "summary": self._format_transport_error(exc, paused.order.model),
            }, True

    async def _execute_turn(
        self,
        *,
        session_id: str | None,
        repo_root: Path,
        title: str,
        prompt_text: str,
        model: ModelSpec,
        limits: LimitsSpec,
        authorized_paths: Sequence[str],
        on_progress: ProgressCallback | None,
        on_interaction: InteractionCallback | None = None,
        daemon_handle: DaemonManager | None = None,
    ) -> TurnOutcome:
        """Ensure the daemon, stream one turn, and capture scope/telemetry state."""
        dm = daemon_handle or await self.daemon.ensure_running(repo_root)
        pre_snapshot = await snapshot_working_tree(repo_root)

        active_session_id = session_id
        if active_session_id is None:
            created = await self.client.create_session(title=title, directory=repo_root)
            active_session_id = str(created["id"])

        secrets = dm.credentials.secret_values()
        guard = TokenGuard(
            session_id=active_session_id,
            max_output_chars=limits.max_output_chars,
            extra_secrets=secrets,
        )
        stream = await self._turn_runner.run_streamed(
            session_id=active_session_id,
            prompt_text=prompt_text,
            model=model,
            wall_clock_s=float(limits.wall_clock_s),
            budget_wall_clock_s=float(limits.wall_clock_s),
            repo_root=repo_root,
            guard=guard,
            on_progress=on_progress,
            on_interaction=on_interaction,
            daemon_handle=dm,
        )
        if stream.pending_interaction is not None:
            return self._make_turn_outcome(
                session_id=active_session_id,
                stream=stream,
                scope=ScopeCheckOutcome(files_changed=[], violations=[]),
                messages=[],
                session_meta={},
                guard=guard,
                secrets=secrets,
                pre_snapshot=pre_snapshot,
            )

        return await self._build_turn_outcome(
            session_id=active_session_id,
            repo_root=repo_root,
            pre_snapshot=pre_snapshot,
            authorized_paths=authorized_paths,
            stream=stream,
            guard=guard,
            secrets=secrets,
        )

    async def _build_turn_outcome(
        self,
        *,
        session_id: str,
        repo_root: Path,
        pre_snapshot: dict[str, str],
        authorized_paths: Sequence[str],
        stream: StreamOutcome,
        guard: TokenGuard,
        secrets: list[str],
    ) -> TurnOutcome:
        """Capture post-turn scope diff and session records into a `TurnOutcome`."""
        post_snapshot = await snapshot_working_tree(repo_root)
        scope = evaluate_scope(
            pre_snapshot=pre_snapshot,
            post_snapshot=post_snapshot,
            authorized_paths=list(authorized_paths),
        )
        messages, session_meta = await self._turn_runner.fetch_session_records(session_id, repo_root)
        return self._make_turn_outcome(
            session_id=session_id,
            stream=stream,
            scope=scope,
            messages=messages,
            session_meta=session_meta,
            guard=guard,
            secrets=secrets,
            pre_snapshot=pre_snapshot,
        )

    @staticmethod
    def _make_turn_outcome(
        *,
        session_id: str,
        stream: StreamOutcome,
        scope: ScopeCheckOutcome,
        messages: list[dict[str, Any]],
        session_meta: dict[str, Any],
        guard: TokenGuard,
        secrets: list[str],
        pre_snapshot: dict[str, str],
    ) -> TurnOutcome:
        return TurnOutcome(
            session_id=session_id,
            since_ts=stream.since_ts,
            timed_out=stream.timed_out,
            scope=scope,
            messages=messages,
            session_meta=session_meta,
            guard=guard,
            secrets=secrets,
            pre_snapshot=pre_snapshot,
            pending_interaction=stream.pending_interaction,
            remaining_wall_clock_s=stream.remaining_wall_clock_s,
            worker_elapsed_s=stream.worker_elapsed_s,
            wrapped_up=stream.wrapped_up,
            wrapup_at_s=stream.wrapup_at_s,
        )

    def _record_paused_turn(
        self,
        order: ValidatedOrder,
        turn: TurnOutcome,
        authorized_paths: Sequence[str],
        daemon_handle: DaemonManager | None = None,
    ) -> None:
        assert turn.pending_interaction is not None
        if daemon_handle is not None:
            self.daemon.retain_paused(daemon_handle)
        self._paused_turns[turn.session_id] = _PausedTurn(
            order=order,
            pre_snapshot=turn.pre_snapshot,
            authorized_paths=tuple(authorized_paths),
            since_ts=turn.since_ts,
            remaining_wall_clock_s=turn.remaining_wall_clock_s,
            guard=turn.guard,
            secrets=turn.secrets,
            pending_interaction=turn.pending_interaction,
            worker_elapsed_s=turn.worker_elapsed_s,
            daemon_handle=daemon_handle,
        )

    @staticmethod
    def _needs_input_result(
        order: ValidatedOrder,
        session_id: str,
        interaction: PendingInteraction,
    ) -> DelegationResult | DiscoveryResult:
        summary = format_needs_input_summary(interaction)
        if isinstance(order, ValidatedBuildOrder):
            return DelegationResult(
                status="needs_input",
                session_id=session_id,
                verification_results=VerificationResult(command=order.verification.command, skipped=True),
                summary=summary,
                pending_interaction=interaction,
            )
        return DiscoveryResult(
            status="needs_input",
            session_id=session_id,
            summary=summary,
            pending_interaction=interaction,
        )

    async def _finalize_order_turn(
        self,
        order: ValidatedOrder,
        turn: TurnOutcome,
    ) -> tuple[DelegationResult | DiscoveryResult, bool]:
        if isinstance(order, ValidatedBuildOrder):
            return await finalize_build_turn(order, turn, archive_dir=self.config.archive_dir)
        return await finalize_discover_turn(order, turn, archive_dir=self.config.archive_dir)

    def _format_transport_error(
        self,
        exc: DaemonStartupError | OpenCodeHTTPError,
        model: ModelSpec,
    ) -> str:
        err_summary = sanitize_text(str(exc), self.daemon.all_secret_values())
        if isinstance(exc, OpenCodeHTTPError):
            err_summary += format_model_fallback_hint(err_summary, model)
        return err_summary
