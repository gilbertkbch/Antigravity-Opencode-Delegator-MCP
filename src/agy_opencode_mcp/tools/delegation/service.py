"""Public orchestration for delegation, model discovery, control, and resume."""

from __future__ import annotations

import asyncio
import contextlib
import os
import time
import uuid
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
    WorktreeControlResult,
    WorktreeInfo,
)
from ...contract.scope_guard import ScopeCheckOutcome, evaluate_scope
from ...contract.validate import (
    IsolationMode,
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
from ...util.git import (
    WORKTREES_DIR_NAME,
    WORKTREE_BRANCH_PREFIX,
    GitError,
    create_worktree,
    generate_lane_id,
    list_worktrees,
    merge_worktree,
    remove_worktree,
    resolve_canonical_repo_root,
    resolve_git_common_dir,
    resolve_git_root,
    resolve_head_commit_sync,
    snapshot_working_tree,
    validate_lane_id,
    worktree_diff_stat,
    worktree_branch_name,
)
from ...util.locks import FileLeaseRegistry, SessionLockManager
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

# OpenCode v2 read-only permission ruleset for `delegate_discover` (verified against
# opencode v2.5.0 `Permission.Ruleset`: action/resource/effect, `edit` covers edit/write/patch,
# `shell` and `subagent` are the V2 action names; unmatched actions fall through to `ask`).
DISCOVER_PERMISSIONS: list[dict[str, str]] = [
    {"action": "read", "resource": "*", "effect": "allow"},
    {"action": "glob", "resource": "*", "effect": "allow"},
    {"action": "grep", "resource": "*", "effect": "allow"},
    {"action": "skill", "resource": "*", "effect": "allow"},
    {"action": "edit", "resource": "*", "effect": "deny"},
    {"action": "shell", "resource": "*", "effect": "deny"},
    {"action": "subagent", "resource": "*", "effect": "deny"},
    {"action": "webfetch", "resource": "*", "effect": "deny"},
    {"action": "websearch", "resource": "*", "effect": "deny"},
    {"action": "generate_image", "resource": "*", "effect": "deny"},
    {"action": "external_directory", "resource": "*", "effect": "deny"},
]


def _same_path(left: str, right: str) -> bool:
    try:
        return os.path.normcase(str(Path(left).resolve())) == os.path.normcase(str(Path(right).resolve()))
    except OSError:
        return os.path.normcase(left) == os.path.normcase(right)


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
    order: ValidatedBuildOrder | None = None,
) -> DelegationResult:
    isolation_fields: dict[str, Any] = {}
    if order is not None:
        isolation_fields = {
            "isolation": order.isolation,
            "worktree_path": str(order.worktree_path) if order.worktree_path is not None else None,
            "branch_name": order.branch_name,
            "base_ref": order.base_ref if order.isolation == "worktree" else None,
        }
    return DelegationResult(
        status="failed",
        session_id=session_id or "",
        verification_results=VerificationResult(command=verification.command, skipped=True),
        telemetry=TurnTelemetry(recommend_fresh_session=True),
        summary=summary,
        **isolation_fields,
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
    lease_owner_id: str | None = None
    turn_started_at: float = 0.0


@dataclass(frozen=True, slots=True)
class _IsolationSetup:
    """Resolved isolation state for one build turn (order, lease owner, or conflict/error)."""

    order: ValidatedBuildOrder
    owner_id: str | None = None
    conflict_result: DelegationResult | None = None
    error: str | None = None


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
            auto_approve=self.config.auto_approve,
        )
        # Local import avoids a module-level service <-> swarm import cycle.
        from .swarm import WorkerManager

        self.swarm = WorkerManager(self)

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
        isolation: IsolationMode = "auto",
        base_ref: str = "HEAD",
        worktree_id: str | None = None,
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
                isolation=isolation,
                base_ref=base_ref,
                worktree_id=worktree_id,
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
            return await finalize_build_turn(
                build_order,
                turn,
                archive_dir=self.config.archive_dir,
                verify_allow_shell=self.config.verify_allow_shell,
                verify_allowed_commands=self.config.verify_allowed_commands,
            )

        def _transport_failure(build_order: ValidatedBuildOrder, summary: str) -> DelegationResult:
            return _build_failure_result(
                session_id=build_order.session_id,
                verification=build_order.verification,
                summary=summary,
                order=build_order,
            )

        return await self._run_order_pipeline(
            order,
            lock_key=order.session_id,
            title=order.objective[:80],
            prompt_builder=lambda build_order: build_worker_prompt(build_order, shell=self.config.worker_shell),
            authorized_paths=(*order.modify, *order.create),
            on_progress=on_progress,
            on_interaction=on_interaction,
            finalize=_finalize,
            needs_input=self._needs_input_result,
            transport_failure=_transport_failure,
            permissions=None,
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
            lock_key=order.session_id,
            title=f"discover: {order.objective[:70]}",
            prompt_builder=lambda discover_order: build_discover_prompt(
                discover_order, shell=self.config.worker_shell
            ),
            authorized_paths=(),
            on_progress=on_progress,
            on_interaction=on_interaction,
            finalize=_finalize,
            needs_input=self._needs_input_result,
            transport_failure=_transport_failure,
            permissions=DISCOVER_PERMISSIONS,
        )

    async def _run_order_pipeline(
        self,
        order: _OrderT,
        *,
        lock_key: str | None,
        title: str,
        prompt_builder: Callable[[_OrderT], str],
        authorized_paths: Sequence[str],
        on_progress: ProgressCallback | None,
        on_interaction: InteractionCallback | None,
        finalize: Callable[[_OrderT, TurnOutcome], Awaitable[tuple[_ResultT, bool]]],
        needs_input: Callable[[_OrderT, str, PendingInteraction], _ResultT],
        transport_failure: Callable[[_OrderT, str], _ResultT],
        permissions: list[dict[str, str]] | None = None,
    ) -> tuple[_ResultT, bool]:
        """Execute a validated order under its session lock and map pause/transport outcomes.

        Locks only on a real `session_id` (preventing concurrent prompts to the same OpenCode
        session); new sessions and parallel discovery runs no longer serialize on repo-wide
        `__new__:` / `__discover__:` locks. Build turns acquire a cross-process file lease (and
        a per-lane Git worktree when isolated) before touching the working tree.
        """
        lock_cm = self.locks.get(lock_key) if lock_key else contextlib.nullcontext()
        async with lock_cm:
            lease_owner_id: str | None = None
            lease_retained_for_pause = False
            try:
                if isinstance(order, ValidatedBuildOrder):
                    setup = await self._setup_build_isolation(order)
                    if setup.conflict_result is not None:
                        return setup.conflict_result, True  # type: ignore[return-value]
                    if setup.error is not None:
                        return transport_failure(order, setup.error), True
                    order = setup.order  # type: ignore[assignment]
                    lease_owner_id = setup.owner_id
                prompt_text = prompt_builder(order)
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
                            permissions=permissions,
                            lease_owner_id=lease_owner_id,
                            order=order,
                        )
                        if turn.pending_interaction is not None:
                            self._record_paused_turn(
                                order,
                                turn,
                                authorized_paths,
                                daemon_handle,
                                lease_owner_id=lease_owner_id,
                            )
                            lease_retained_for_pause = True
                            return needs_input(order, turn.session_id, turn.pending_interaction), False
                        return await finalize(order, turn)
                except (DaemonStartupError, OpenCodeHTTPError) as exc:
                    return transport_failure(order, self._format_transport_error(exc, order.model)), True
            finally:
                if lease_owner_id is not None and not lease_retained_for_pause:
                    await self._release_lease(order, lease_owner_id)

    def _snapshot_exclude_prefixes(self) -> tuple[str, ...]:
        """Agent-managed archive/lock directories that must never count as worker edits."""
        raw = (self.config.archive_dir or "").replace("\\", "/").strip().strip("/")
        if not raw or Path(raw).is_absolute() or ":" in raw:
            return ()
        return (f"{raw}/opencode", f"{raw}/discovery", f"{raw}/.locks")

    def _registry_for_order(self, order: ValidatedOrder) -> FileLeaseRegistry:
        root = order.canonical_root or order.repo_root
        return FileLeaseRegistry(
            root,
            common_dir=order.common_dir,
            retention_s=float(self.config.wall_clock_s_ceiling),
        )

    async def _common_dir_for(self, order: ValidatedOrder) -> Path:
        if order.common_dir is not None:
            return order.common_dir
        return await resolve_git_common_dir(order.canonical_root or order.repo_root)

    @staticmethod
    def _tree_key(order: ValidatedOrder) -> str | None:
        """Lease/verify key for the effective working tree (`None` = canonical main tree)."""
        try:
            root = order.repo_root.resolve()
            canonical = (order.canonical_root or order.repo_root).resolve()
        except OSError:
            return str(order.repo_root)
        return None if root == canonical else str(root)

    def _lease_conflict_result(
        self, order: ValidatedBuildOrder, conflicts: Sequence[str]
    ) -> DelegationResult:
        files = sorted({str(p) for p in conflicts if p})
        if order.isolation == "worktree":
            lane = order.worktree_id or ""
            detail = f"requested files ({', '.join(files)})" if files else "the requested files"
            summary = (
                f"LEASE CONFLICT: worktree lane {lane!r} is already held by another active build "
                f"({detail}). Wait for the active build on this lane to finish or use a different worktree_id."
            )
        else:
            summary = (
                "LEASE CONFLICT: requested files are leased by another active build in the shared "
                f"working tree: {', '.join(files)}. Retry with isolation='worktree' or wait for the sibling build."
            )
        return DelegationResult(
            status="lease_conflict",
            session_id=order.session_id or "",
            verification_results=VerificationResult(command=order.verification.command, skipped=True),
            telemetry=TurnTelemetry(recommend_fresh_session=False),
            summary=summary,
            isolation=order.isolation,
            worktree_path=str(order.worktree_path) if order.worktree_path is not None else None,
            branch_name=order.branch_name,
            base_ref=order.base_ref if order.isolation == "worktree" else None,
            conflicting_files=files,
        )

    async def _release_lease(self, order: ValidatedOrder, owner_id: str) -> None:
        with contextlib.suppress(Exception):
            await asyncio.to_thread(self._registry_for_order(order).release, owner_id)

    async def _setup_build_isolation(self, order: ValidatedBuildOrder) -> _IsolationSetup:
        """Create/reuse the worktree if needed and acquire the cross-process lease.

        Explicit `isolation="shared"` fails fast with `status="lease_conflict"` on overlap.
        `isolation="auto"` for a brand-new session resolves atomically under the lease lock:
        if any active build or overlapping path exists at acquisition time, it transparently
        upgrades the turn to a fresh per-lane Git worktree instead of returning a conflict.
        """
        registry = self._registry_for_order(order)
        owner_id = f"lease-{uuid.uuid4().hex}"
        paths = [*order.modify, *order.create]
        mcp_pid = os.getpid()
        canonical_root = order.canonical_root or order.repo_root

        if order.isolation == "worktree":
            assert order.worktree_id is not None and order.worktree_path is not None
            try:
                await create_worktree(canonical_root, order.worktree_id, base_ref=order.base_ref)
            except GitError as exc:
                return _IsolationSetup(
                    order=order,
                    error=f"Failed to prepare worktree lane {order.worktree_id!r}: {exc}",
                )
            result = await asyncio.to_thread(
                registry.acquire,
                owner_id=owner_id,
                mcp_pid=mcp_pid,
                paths=paths,
                worktree_path=str(order.worktree_path),
            )
            if not result.acquired:
                return _IsolationSetup(
                    order=order,
                    conflict_result=self._lease_conflict_result(order, result.conflicting_paths),
                )
            return _IsolationSetup(order=order, owner_id=owner_id)

        auto_upgrade = order.requested_isolation == "auto" and order.session_id is None
        tree_key = self._tree_key(order)
        result = await asyncio.to_thread(
            registry.acquire,
            owner_id=owner_id,
            mcp_pid=mcp_pid,
            paths=paths,
            worktree_path=tree_key,
            upgrade_if_active=auto_upgrade,
        )
        if result.acquired:
            return _IsolationSetup(order=order, owner_id=owner_id)
        if not (auto_upgrade and result.auto_upgrade):
            return _IsolationSetup(
                order=order,
                conflict_result=self._lease_conflict_result(order, result.conflicting_paths),
            )

        lane = generate_lane_id()
        common_dir = await self._common_dir_for(order)
        worktree_path = common_dir / WORKTREES_DIR_NAME / lane
        try:
            await create_worktree(canonical_root, lane, base_ref=order.base_ref)
        except GitError as exc:
            return _IsolationSetup(order=order, error=f"Failed to prepare worktree lane {lane!r}: {exc}")
        upgraded = replace(
            order,
            isolation="worktree",
            worktree_id=lane,
            worktree_path=worktree_path,
            branch_name=worktree_branch_name(lane),
            repo_root=worktree_path,
        )
        result2 = await asyncio.to_thread(
            registry.acquire,
            owner_id=owner_id,
            mcp_pid=mcp_pid,
            paths=paths,
            worktree_path=str(worktree_path),
        )
        if not result2.acquired:
            return _IsolationSetup(
                order=upgraded,
                conflict_result=self._lease_conflict_result(upgraded, result2.conflicting_paths),
            )
        return _IsolationSetup(order=upgraded, owner_id=owner_id)

    async def _ignored_sibling_paths(
        self,
        order: ValidatedOrder,
        *,
        owner_id: str | None,
        since: float,
    ) -> set[str]:
        """Paths leased by sibling builds in the same working tree at/after `since`."""
        try:
            registry = self._registry_for_order(order)
            return await asyncio.to_thread(
                registry.sibling_paths_overlapping,
                exclude_owner_id=owner_id or "",
                since=since,
                worktree_path=self._tree_key(order),
            )
        except Exception:
            return set()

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
        action: Literal["status", "restart_daemon", "abort", "enable", "disable"],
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
        elif action == "restart_daemon":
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

    async def worktree_control(
        self,
        action: Literal["list", "diff", "merge", "cleanup"] = "list",
        *,
        lane_id: str | None = None,
        strategy: Literal["merge", "squash", "cherry-pick"] = "merge",
        force: bool = False,
        directory: str | None = None,
    ) -> WorktreeControlResult:
        """List, diff, merge, or clean up managed per-lane Git worktrees."""
        raw_dir = Path(directory).expanduser() if directory else self.config.default_directory
        requested_root = await resolve_git_root(raw_dir)
        canonical_root = await resolve_canonical_repo_root(requested_root)
        common_dir = await resolve_git_common_dir(requested_root)
        worktrees_dir = common_dir / WORKTREES_DIR_NAME

        if action == "list":
            entries = await list_worktrees(canonical_root)
            infos = [
                WorktreeInfo(
                    lane_id=entry.lane_id,
                    worktree_path=str(entry.path),
                    branch_name=entry.branch_name,
                    head=entry.head,
                    dirty=entry.dirty,
                )
                for entry in entries
            ]
            return WorktreeControlResult(
                action="list",
                ok=True,
                worktrees=infos,
                message=f"{len(infos)} managed worktree(s).",
            )

        if not lane_id:
            raise ValidationError(f"lane_id is required when action={action!r}.")
        lane = validate_lane_id(lane_id)
        worktree_path = worktrees_dir / lane
        branch_name = worktree_branch_name(lane)

        if action == "diff":
            if not worktree_path.is_dir():
                raise ValidationError(f"Unknown worktree lane: {lane!r}.")
            try:
                base = await asyncio.to_thread(resolve_head_commit_sync, canonical_root)
            except GitError:
                base = "HEAD"
            diff_stat = await worktree_diff_stat(worktree_path, base_ref=base)
            return WorktreeControlResult(
                action="diff",
                ok=True,
                lane_id=lane,
                worktree_path=str(worktree_path),
                branch_name=branch_name,
                diff_stat=diff_stat,
                message=f"Diff for worktree lane {lane} against main HEAD.",
            )

        if action == "merge":
            if not force:
                leases = await asyncio.to_thread(
                    FileLeaseRegistry(
                        canonical_root,
                        common_dir=common_dir,
                        retention_s=float(self.config.wall_clock_s_ceiling),
                    ).list_leases
                )
                active = [
                    lease
                    for lease in leases
                    if lease.worktree_path and _same_path(lease.worktree_path, str(worktree_path))
                ]
                if active:
                    raise ValidationError(
                        f"Worktree lane {lane!r} is held by an active build; finish or abort it, or pass force=True."
                    )
            merge_commit = await merge_worktree(canonical_root, lane, strategy=strategy, force=force)
            message = f"Merged worktree lane {lane} into the main repository via {strategy}."
            if strategy in {"squash", "cherry-pick"}:
                message += f" Branch {branch_name} was not marked merged; cleanup will require force=True."
            return WorktreeControlResult(
                action="merge",
                ok=True,
                lane_id=lane,
                worktree_path=str(worktree_path),
                branch_name=branch_name,
                merge_commit=merge_commit,
                message=message,
            )

        if action == "cleanup":
            registry = FileLeaseRegistry(
                canonical_root,
                common_dir=common_dir,
                retention_s=float(self.config.wall_clock_s_ceiling),
            )
            if force:
                await asyncio.to_thread(registry.release_worktree, str(worktree_path))
            else:
                leases = await asyncio.to_thread(registry.list_leases)
                active = [
                    lease
                    for lease in leases
                    if lease.worktree_path and _same_path(lease.worktree_path, str(worktree_path))
                ]
                if active:
                    raise ValidationError(
                        f"Worktree lane {lane!r} is held by an active build; finish or abort it, or pass force=True."
                    )
            await remove_worktree(canonical_root, lane, force=force)
            return WorktreeControlResult(
                action="cleanup",
                ok=True,
                lane_id=lane,
                worktree_path=str(worktree_path),
                branch_name=branch_name,
                removed=True,
                message=f"Removed worktree lane {lane} and deleted branch {branch_name}.",
            )

        raise ValidationError(f"Unknown worktree control action: {action!r}.")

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
        cleaned_sid = (session_id or "").strip()
        if not cleaned_sid:
            raise ValidationError("session_id is required when action='abort'.")
        paused = self._paused_turns.get(cleaned_sid)
        effective_dir = target_dir or (paused.order.repo_root if paused is not None else None)
        release_paused = False
        try:
            aborted = await self.client.abort_session(cleaned_sid, directory=effective_dir)
            release_paused = True
        except OpenCodeHTTPError as exc:
            if exc.status_code not in {404, 503}:
                raise
            # Session already gone (404) or daemon unreachable (disconnect/503): still release
            # the paused turn's daemon ref and file lease so leases never stick.
            aborted = False
            release_paused = True
        finally:
            if release_paused and paused is not None:
                self._paused_turns.pop(cleaned_sid, None)
                if paused.daemon_handle is not None:
                    self.daemon.release_paused(paused.daemon_handle)
                if paused.lease_owner_id:
                    await self._release_lease(paused.order, paused.lease_owner_id)
        return _ControlOutcome(
            delegator_enabled=enabled,
            message=f"Aborted session {cleaned_sid}.",
            aborted=aborted,
        )

    async def release_paused_turns(self) -> int:
        """Release daemon paused refs and file leases for all still-paused turns.

        Called on abort and during server shutdown so paused turns never leak cross-process
        file leases or daemon reference counts.
        """
        released = 0
        for paused_session_id in list(self._paused_turns):
            paused = self._paused_turns.pop(paused_session_id, None)
            if paused is None:
                continue
            released += 1
            if paused.daemon_handle is not None:
                self.daemon.release_paused(paused.daemon_handle)
            if paused.lease_owner_id:
                await self._release_lease(paused.order, paused.lease_owner_id)
        return released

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
        wait: bool = False,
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

        worker = self.swarm.worker_for_session(cleaned_sid)
        if worker is not None:
            return await self._reply_worker_interaction(
                worker,
                session_id=cleaned_sid,
                interaction_kind=interaction_kind,
                request_id=cleaned_req,
                decision=decision,
                answer=answer,
                message=message,
                cancel=cancel,
                wait=wait,
                on_progress=on_progress,
                on_interaction=on_interaction,
            )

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
                if paused.lease_owner_id and cleaned_sid not in self._paused_turns:
                    await self._release_lease(paused.order, paused.lease_owner_id)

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

    async def _release_claimed_paused(self, paused: _PausedTurn) -> None:
        """Release daemon paused ref + file lease for a claimed paused turn that will not resume."""
        if paused.daemon_handle is not None:
            self.daemon.release_paused(paused.daemon_handle)
        if paused.lease_owner_id:
            await self._release_lease(paused.order, paused.lease_owner_id)

    async def _reply_worker_interaction(
        self,
        worker: Any,
        *,
        session_id: str,
        interaction_kind: Literal["permission", "form"],
        request_id: str,
        decision: Literal["once", "always", "reject"] | None,
        answer: dict[str, Any] | None,
        message: str | None,
        cancel: bool,
        wait: bool,
        on_progress: ProgressCallback | None,
        on_interaction: InteractionCallback | None,
    ) -> tuple[dict[str, Any], bool]:
        """Answer a paused background worker's interaction and resume it via `WorkerManager`.

        Holds the per-session lock while claiming `worker.paused`, sending the reply, and starting
        the resume task so concurrent replies and `delegate_abort()` cannot double-send a reply or
        race on the paused turn's lease/ref-counts. Background workers never receive MCP
        Elicitation callbacks (`on_interaction=None`) and only forward progress to the RPC caller
        while `wait=True` is actively awaiting.
        """
        del on_interaction  # background workers must always pause to needs_input, never elicit
        progress_active = {"value": bool(wait and on_progress is not None)}

        async def guarded_progress(step: float, message_text: str) -> None:
            if progress_active["value"] and on_progress is not None:
                await on_progress(step, message_text)

        def _failed(summary: str) -> tuple[dict[str, Any], bool]:
            return {
                "status": "failed",
                "session_id": session_id,
                "worker_id": worker.worker_id,
                "summary": summary,
            }, True

        resume_task: asyncio.Task[None] | None = None
        try:
            async with self.locks.get(session_id):
                paused = worker.paused
                if worker.state != "needs_input" or paused is None or worker.cancel_requested:
                    return _failed(
                        f"Worker {worker.worker_id} is not waiting for input (state={worker.state})."
                    )
                # Claim the paused turn so a concurrent reply or abort cannot double-handle it.
                worker.paused = None
                worker.pending_interaction = None
                try:
                    await send_interaction_reply(
                        self.client,
                        session_id=session_id,
                        interaction_kind=interaction_kind,
                        request_id=request_id,
                        directory=paused.order.repo_root,
                        decision=decision,
                        answer=answer,
                        message=message,
                        cancel=cancel,
                    )
                except (DaemonStartupError, OpenCodeHTTPError) as exc:
                    err_text = sanitize_text(str(exc), self.daemon.all_secret_values())
                    if not worker.cancel_requested and worker.state == "needs_input":
                        worker.paused = paused
                        worker.pending_interaction = paused.pending_interaction
                    else:
                        await self._release_claimed_paused(paused)
                    return _failed(err_text)

                paused.guard.mark_interaction_resolved(interaction_kind, request_id)
                if worker.cancel_requested or worker.state != "needs_input":
                    await self._release_claimed_paused(paused)
                    return _failed(
                        f"Worker {worker.worker_id} is no longer waiting for input (state={worker.state})."
                    )
                worker.paused = paused
                worker.pending_interaction = paused.pending_interaction
                try:
                    resume_task = self.swarm.resume_paused_worker(
                        worker,
                        on_progress=guarded_progress if wait else None,
                        on_interaction=None,
                    )
                except ValidationError as exc:
                    if not worker.cancel_requested and worker.state == "needs_input":
                        worker.paused = paused
                        worker.pending_interaction = paused.pending_interaction
                    else:
                        await self._release_claimed_paused(paused)
                    return _failed(sanitize_text(str(exc), self.daemon.all_secret_values()))

            if not wait:
                return {
                    "status": "replied",
                    "session_id": session_id,
                    "interaction_kind": interaction_kind,
                    "request_id": request_id,
                    "message": "Interaction reply submitted to OpenCode.",
                    "worker_id": worker.worker_id,
                    "worker_state": worker.state,
                }, False

            assert resume_task is not None
            try:
                await asyncio.shield(resume_task)
            except asyncio.CancelledError:
                current = asyncio.current_task()
                if current is not None and current.cancelling():
                    raise
                # The resume task was cancelled by a concurrent abort; report its result below.
            if worker.state == "needs_input" and worker.paused is not None:
                result = self._needs_input_result(
                    worker.paused.order, session_id, worker.paused.pending_interaction
                )
                return result.model_dump(), False
            if worker.result is not None:
                return worker.result.model_dump(), worker.result.status != "completed"
            return _failed(f"Worker {worker.worker_id} ended in state {worker.state} without a result.")
        finally:
            progress_active["value"] = False

    async def _run_resumed_turn_core(
        self,
        paused: _PausedTurn,
        *,
        session_id: str,
        on_progress: ProgressCallback | None,
        on_interaction: InteractionCallback | None,
    ) -> tuple[_PausedTurn | None, DelegationResult | DiscoveryResult | None, bool]:
        """Stream one resumed turn without touching `self._paused_turns`.

        Returns `(next_paused, final_result, is_error)`. When the resumed turn pauses again,
        `next_paused` is returned and the daemon paused reference is transferred to it; callers
        decide where to store it (sync `_paused_turns` vs. a background worker record).
        """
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
                auto_approve=False,
            )
            stream.worker_elapsed_s += paused.worker_elapsed_s
            if stream.pending_interaction is not None:
                if paused.daemon_handle is not None:
                    # Transfer the paused reference to the re-recorded paused turn.
                    self.daemon.retain_paused(paused.daemon_handle)
                next_paused = replace(
                    paused,
                    pending_interaction=stream.pending_interaction,
                    remaining_wall_clock_s=stream.remaining_wall_clock_s,
                    worker_elapsed_s=stream.worker_elapsed_s,
                )
                return next_paused, None, False

            turn = await self._build_turn_outcome(
                session_id=session_id,
                repo_root=paused.order.repo_root,
                pre_snapshot=paused.pre_snapshot,
                authorized_paths=paused.authorized_paths,
                stream=stream,
                guard=paused.guard,
                secrets=paused.secrets,
                lease_owner_id=paused.lease_owner_id,
                order=paused.order,
                turn_started_at=paused.turn_started_at,
            )
            final_res, is_err = await self._finalize_order_turn(paused.order, turn)
            return None, final_res, is_err
        except (DaemonStartupError, OpenCodeHTTPError) as exc:
            summary = self._format_transport_error(exc, paused.order.model)
            order = paused.order
            if isinstance(order, ValidatedBuildOrder):
                failure: DelegationResult | DiscoveryResult = _build_failure_result(
                    session_id=session_id,
                    verification=order.verification,
                    summary=summary,
                    order=order,
                )
            else:
                failure = _discover_failure_result(session_id=session_id, summary=summary)
            return None, failure, True

    async def _resume_paused_turn(
        self,
        paused: _PausedTurn,
        *,
        session_id: str,
        on_progress: ProgressCallback | None,
        on_interaction: InteractionCallback | None,
    ) -> tuple[dict[str, Any], bool]:
        next_paused, final_res, is_err = await self._run_resumed_turn_core(
            paused,
            session_id=session_id,
            on_progress=on_progress,
            on_interaction=on_interaction,
        )
        if next_paused is not None:
            self._paused_turns[session_id] = next_paused
            result = self._needs_input_result(
                paused.order, session_id, next_paused.pending_interaction
            )
            return result.model_dump(), False
        assert final_res is not None
        return final_res.model_dump(), is_err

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
        permissions: list[dict[str, str]] | None = None,
        lease_owner_id: str | None = None,
        order: ValidatedOrder | None = None,
        parent_id: str | None = None,
        on_session_created: Callable[[str], None] | None = None,
    ) -> TurnOutcome:
        """Ensure the daemon, stream one turn, and capture scope/telemetry state."""
        dm = daemon_handle or await self.daemon.ensure_running(repo_root)
        exclude_prefixes = self._snapshot_exclude_prefixes()
        pre_snapshot = await snapshot_working_tree(repo_root, exclude_prefixes=exclude_prefixes)
        turn_started_at = time.time()

        active_session_id = session_id
        if active_session_id is None:
            created = await self.client.create_session(
                title=title, directory=repo_root, permissions=permissions, parent_id=parent_id
            )
            active_session_id = str(created["id"])
            if on_session_created is not None:
                on_session_created(active_session_id)

        secrets = dm.credentials.secret_values()
        guard = TokenGuard(
            session_id=active_session_id,
            max_output_chars=limits.max_output_chars,
            extra_secrets=secrets,
        )
        is_read_only = isinstance(order, ValidatedDiscoverOrder) or permissions == DISCOVER_PERMISSIONS
        effective_auto_approve = (
            bool(self.config.auto_approve) and not is_read_only and on_interaction is None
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
            auto_approve=effective_auto_approve,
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
                turn_started_at=turn_started_at,
            )

        return await self._build_turn_outcome(
            session_id=active_session_id,
            repo_root=repo_root,
            pre_snapshot=pre_snapshot,
            authorized_paths=authorized_paths,
            stream=stream,
            guard=guard,
            secrets=secrets,
            lease_owner_id=lease_owner_id,
            order=order,
            turn_started_at=turn_started_at,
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
        lease_owner_id: str | None = None,
        order: ValidatedOrder | None = None,
        turn_started_at: float = 0.0,
    ) -> TurnOutcome:
        """Capture post-turn scope diff and session records into a `TurnOutcome`."""
        post_snapshot = await snapshot_working_tree(
            repo_root, exclude_prefixes=self._snapshot_exclude_prefixes()
        )
        ignored_sibling_paths: set[str] = set()
        if order is not None:
            ignored_sibling_paths = await self._ignored_sibling_paths(
                order,
                owner_id=lease_owner_id,
                since=turn_started_at,
            )
        scope = evaluate_scope(
            pre_snapshot=pre_snapshot,
            post_snapshot=post_snapshot,
            authorized_paths=list(authorized_paths),
            ignored_sibling_paths=ignored_sibling_paths,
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
            turn_started_at=turn_started_at,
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
        turn_started_at: float = 0.0,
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
            turn_started_at=turn_started_at,
        )

    def _record_paused_turn(
        self,
        order: ValidatedOrder,
        turn: TurnOutcome,
        authorized_paths: Sequence[str],
        daemon_handle: DaemonManager | None = None,
        *,
        lease_owner_id: str | None = None,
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
            lease_owner_id=lease_owner_id,
            turn_started_at=turn.turn_started_at or time.time(),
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
                isolation=order.isolation,
                worktree_path=str(order.worktree_path) if order.worktree_path is not None else None,
                branch_name=order.branch_name,
                base_ref=order.base_ref if order.isolation == "worktree" else None,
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
            return await finalize_build_turn(
                order,
                turn,
                archive_dir=self.config.archive_dir,
                verify_allow_shell=self.config.verify_allow_shell,
                verify_allowed_commands=self.config.verify_allowed_commands,
            )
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
