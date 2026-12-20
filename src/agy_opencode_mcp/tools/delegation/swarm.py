"""In-session background swarm workers (`delegate_spawn` / `status` / `await` / `abort`)."""

from __future__ import annotations

import asyncio
import contextlib
import time
import uuid
from collections.abc import Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal

from ...contract.models import (
    DelegationResult,
    DiscoveryResult,
    LimitsSpec,
    ModelSpec,
    PendingInteraction,
    TargetFiles,
    TurnTelemetry,
    VerificationResult,
    VerificationSpec,
    WorkerAbortResult,
    WorkerAwaitResult,
    WorkerInfo,
    WorkerStatusResult,
)
from ...contract.validate import (
    IsolationMode,
    ValidatedBuildOrder,
    ValidatedDiscoverOrder,
    ValidationError,
    validate_build_order,
    validate_discover_order,
)
from ...daemon.http_client import OpenCodeHTTPError
from ...daemon.manager import DaemonStartupError
from ...stream.sanitize import sanitize_text
from ...stream.token_guard import ProgressCallback
from .prompts import build_discover_prompt, build_worker_prompt
from .service import (
    DISCOVER_PERMISSIONS,
    ValidatedOrder,
    _build_failure_result,
    _discover_failure_result,
    _PausedTurn,
    _same_path,
)

WORKER_RECORD_CAP = 100
AWAIT_HEARTBEAT_S = 30.0
DEFAULT_AWAIT_TIMEOUT_S = 600.0

ACTIVE_STATES = frozenset({"queued", "running", "needs_input"})
TERMINAL_STATES = frozenset(
    {
        "completed",
        "failed",
        "aborted",
        "timeout",
        "scope_violation",
        "verification_failed",
        "partial",
        "lease_conflict",
    }
)
_ALL_STATES = ACTIVE_STATES | TERMINAL_STATES


@dataclass(slots=True)
class WorkerRecord:
    """Mutable runtime state for one background worker."""

    worker_id: str
    mode: Literal["build", "discover"]
    state: str
    objective: str
    directory: str
    order: ValidatedOrder | None = None
    canonical_root: str = ""
    session_id: str | None = None
    parent_session_id: str | None = None
    parent_linked: bool = False
    parent_link_note: str | None = None
    name: str | None = None
    isolation: Literal["worktree", "shared"] | None = None
    worktree_id: str | None = None
    worktree_path: str | None = None
    branch_name: str | None = None
    latest_breadcrumb: str = ""
    created_at: float = field(default_factory=time.time)
    started_at: float | None = None
    finished_at: float | None = None
    pending_interaction: PendingInteraction | None = None
    result: DelegationResult | DiscoveryResult | None = None
    paused: _PausedTurn | None = None
    cancel_requested: bool = False
    task: asyncio.Task[None] | None = None
    resume_task: asyncio.Task[None] | None = None


class WorkerManager:
    """Own background OpenCode workers, their concurrency cap, and await/abort bookkeeping."""

    def __init__(self, service: Any) -> None:
        self.service = service
        self.config = service.config
        self.max_concurrent_workers = max(
            1, int(getattr(service.config, "max_concurrent_workers", 8))
        )
        self._semaphore = asyncio.Semaphore(self.max_concurrent_workers)
        self._workers: dict[str, WorkerRecord] = {}
        self._shutting_down = False
        self._change_generation = 0
        self._change_event: asyncio.Event = asyncio.Event()

    # -- change broadcast ---------------------------------------------------

    def _notify(self) -> None:
        """Broadcast a state change to all awaiters without sticky per-worker events."""
        self._change_generation += 1
        event = self._change_event
        self._change_event = asyncio.Event()
        event.set()

    @property
    def shutting_down(self) -> bool:
        return self._shutting_down

    def active_count(self) -> int:
        return sum(1 for record in self._workers.values() if record.state in ACTIVE_STATES)

    def records(self) -> list[WorkerRecord]:
        return list(self._workers.values())

    def _get(self, worker_id: str) -> WorkerRecord:
        record = self._workers.get(worker_id)
        if record is None:
            raise ValidationError(f"Unknown worker_id: {worker_id!r}.")
        return record

    # -- spawn --------------------------------------------------------------

    async def spawn(
        self,
        *,
        objective: str,
        mode: Literal["build", "discover"] = "build",
        target_files: TargetFiles | None = None,
        verification: VerificationSpec | None = None,
        invariants: list[str] | None = None,
        read_only: list[str] | None = None,
        session_id: str | None = None,
        parent_session_id: str | None = None,
        name: str | None = None,
        model: ModelSpec | None = None,
        limits: LimitsSpec | None = None,
        directory: str | None = None,
        isolation: IsolationMode | None = None,
        base_ref: str | None = None,
        worktree_id: str | None = None,
    ) -> WorkerRecord:
        """Validate an order and launch it in the background, returning immediately."""
        if self._shutting_down:
            raise ValidationError("Worker manager is shutting down; cannot spawn new workers.")
        if mode not in {"build", "discover"}:
            raise ValidationError(f"Unknown worker mode: {mode!r}. Use 'build' or 'discover'.")

        order: ValidatedOrder
        if mode == "discover":
            if isolation is not None or base_ref is not None or worktree_id is not None:
                raise ValidationError(
                    "isolation, base_ref, and worktree_id are only supported for mode='build'."
                )
            if target_files is not None or verification is not None or invariants:
                raise ValidationError(
                    "target_files, verification, and invariants are only supported for mode='build'."
                )
            order = await validate_discover_order(
                objective=objective,
                read_only=read_only or [],
                session_id=session_id,
                model=model,
                limits=limits,
                directory=directory,
                config=self.config,
                client=self.service.client,
            )
        else:
            if read_only is not None:
                raise ValidationError(
                    "read_only is only supported for mode='discover'; pass read-only paths via "
                    "target_files.read_only for mode='build'."
                )
            if target_files is None:
                raise ValidationError("target_files is required when mode='build'.")
            if verification is None:
                raise ValidationError("verification is required when mode='build'.")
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
                client=self.service.client,
                isolation=isolation or "worktree",
                base_ref=base_ref or "HEAD",
                worktree_id=worktree_id,
            )

        self._reject_duplicate_session(order.session_id)
        self._prune_terminal(WORKER_RECORD_CAP - 1)

        worker_id = f"worker-{uuid.uuid4().hex[:12]}"
        cleaned_parent = (parent_session_id or "").strip() or None
        cleaned_name = (name or "").strip() or None
        record = WorkerRecord(
            worker_id=worker_id,
            mode=mode,
            state="queued",
            objective=order.objective,
            directory=str(order.repo_root),
            order=order,
            canonical_root=str(order.canonical_root or order.repo_root),
            session_id=order.session_id,
            parent_session_id=cleaned_parent,
            name=cleaned_name,
            created_at=time.time(),
        )
        self._apply_order_to_record(record, order)
        self._workers[worker_id] = record
        record.task = asyncio.create_task(self._run_worker(record, order))
        self._notify()
        return record

    def _reject_duplicate_session(self, session_id: str | None) -> None:
        if not session_id:
            return
        for worker in self._workers.values():
            if worker.state in TERMINAL_STATES:
                continue
            active_sid = worker.session_id or (
                worker.order.session_id if worker.order is not None else None
            )
            if active_sid == session_id:
                raise ValidationError(
                    f"session_id {session_id!r} is already active in worker {worker.worker_id} "
                    f"({worker.state})."
                )
        if session_id in self.service._paused_turns:
            raise ValidationError(
                f"session_id {session_id!r} already has a paused synchronous turn."
            )

    def _prune_terminal(self, limit: int) -> None:
        if len(self._workers) <= limit:
            return
        terminal = [
            record
            for record in self._workers.values()
            if record.state in TERMINAL_STATES
            and (record.task is None or record.task.done())
            and (record.resume_task is None or record.resume_task.done())
        ]
        terminal.sort(key=lambda record: (record.finished_at or record.created_at, record.created_at))
        for record in terminal:
            if len(self._workers) <= limit:
                break
            self._workers.pop(record.worker_id, None)

    # -- snapshots ----------------------------------------------------------

    @staticmethod
    def _apply_order_to_record(record: WorkerRecord, order: ValidatedOrder) -> None:
        record.directory = str(order.repo_root)
        record.canonical_root = str(order.canonical_root or order.repo_root)
        if isinstance(order, ValidatedBuildOrder):
            record.isolation = order.isolation
            record.worktree_id = order.worktree_id
            record.worktree_path = (
                str(order.worktree_path) if order.worktree_path is not None else None
            )
            record.branch_name = order.branch_name
        else:
            record.isolation = None
            record.worktree_id = None
            record.worktree_path = None
            record.branch_name = None

    def info(self, record: WorkerRecord) -> WorkerInfo:
        now = time.time()
        if record.started_at is None:
            elapsed = 0.0
        elif record.finished_at is not None:
            elapsed = max(0.0, record.finished_at - record.started_at)
        else:
            elapsed = max(0.0, now - record.started_at)
        return WorkerInfo(
            worker_id=record.worker_id,
            mode=record.mode,
            state=record.state,  # type: ignore[arg-type]
            objective=record.objective,
            directory=record.directory,
            session_id=record.session_id,
            parent_session_id=record.parent_session_id,
            parent_linked=record.parent_linked,
            parent_link_note=record.parent_link_note,
            name=record.name,
            isolation=record.isolation,
            worktree_id=record.worktree_id,
            worktree_path=record.worktree_path,
            branch_name=record.branch_name,
            latest_breadcrumb=record.latest_breadcrumb,
            elapsed_s=round(elapsed, 3),
            created_at=record.created_at,
            started_at=record.started_at,
            finished_at=record.finished_at,
            pending_interaction=record.pending_interaction,
            result=record.result,
        )

    def status(
        self,
        *,
        worker_ids: Sequence[str] | None = None,
        mode: Literal["build", "discover"] | None = None,
        directory: str | None = None,
    ) -> WorkerStatusResult:
        """Return a non-blocking snapshot of matching workers."""
        if mode is not None and mode not in {"build", "discover"}:
            raise ValidationError(f"Unknown worker mode: {mode!r}. Use 'build' or 'discover'.")
        records = list(self._workers.values())
        if worker_ids:
            wanted = [str(worker_id).strip() for worker_id in worker_ids if str(worker_id).strip()]
            by_id = {record.worker_id: record for record in records}
            records = [by_id[worker_id] for worker_id in wanted if worker_id in by_id]
        if mode is not None:
            records = [record for record in records if record.mode == mode]
        if directory:
            target = Path(directory).expanduser().resolve()
            filtered: list[WorkerRecord] = []
            for record in records:
                try:
                    if Path(record.directory).resolve() == target:
                        filtered.append(record)
                        continue
                except OSError:
                    pass
                if record.canonical_root and _same_path(record.canonical_root, str(target)):
                    filtered.append(record)
            records = filtered
        active = sum(1 for record in records if record.state in ACTIVE_STATES)
        return WorkerStatusResult(
            workers=[self.info(record) for record in records],
            active_count=active,
            max_concurrent_workers=self.max_concurrent_workers,
        )

    # -- await --------------------------------------------------------------

    @staticmethod
    def _await_satisfied(records: Sequence[WorkerRecord], mode: str) -> bool:
        if mode == "any":
            return any(
                record.state == "needs_input" or record.state in TERMINAL_STATES
                for record in records
            )
        # `mode="all"`: a `needs_input` worker satisfies the wait immediately so the host can
        # answer the interaction without blocking on sibling workers.
        if any(record.state == "needs_input" for record in records):
            return True
        return all(record.state in TERMINAL_STATES for record in records)

    async def await_workers(
        self,
        worker_ids: Sequence[str],
        *,
        mode: Literal["any", "all"] = "all",
        timeout_s: float = DEFAULT_AWAIT_TIMEOUT_S,
        on_progress: ProgressCallback | None = None,
        heartbeat_interval_s: float = AWAIT_HEARTBEAT_S,
    ) -> WorkerAwaitResult:
        """Wait until listed workers satisfy `mode`, a worker pauses, or `timeout_s` elapses."""
        if mode not in {"any", "all"}:
            raise ValidationError(f"Unknown await mode: {mode!r}. Use 'any' or 'all'.")
        ids = [str(worker_id).strip() for worker_id in worker_ids if str(worker_id).strip()]
        if not ids:
            raise ValidationError("worker_ids must contain at least one worker_id.")
        # Validate ids up front so unknown workers fail fast instead of timing out.
        for worker_id in ids:
            self._get(worker_id)

        timeout = max(0.0, float(timeout_s))
        deadline = time.monotonic() + timeout
        step = 0.0
        last_progress_at = time.monotonic()
        while True:
            generation = self._change_generation
            event = self._change_event
            records = [self._get(worker_id) for worker_id in ids]
            if self._await_satisfied(records, mode):
                return WorkerAwaitResult(
                    mode=mode,
                    satisfied=True,
                    timed_out=False,
                    workers=[self.info(record) for record in records],
                )
            now = time.monotonic()
            remaining = deadline - now
            if remaining <= 0:
                return WorkerAwaitResult(
                    mode=mode,
                    satisfied=False,
                    timed_out=True,
                    workers=[self.info(record) for record in records],
                )
            wait_slice = remaining
            if on_progress is not None:
                next_heartbeat = heartbeat_interval_s - (now - last_progress_at)
                wait_slice = min(wait_slice, max(0.01, next_heartbeat))
            if self._change_generation == generation:
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(event.wait(), timeout=wait_slice)
            now_after = time.monotonic()
            if on_progress is not None and (now_after - last_progress_at) >= heartbeat_interval_s:
                last_progress_at = now_after
                step += 1.0
                snapshot = ", ".join(f"{record.worker_id}={record.state}" for record in records)
                await on_progress(step, f"-> [await] waiting for workers: {snapshot}")

    # -- abort / shutdown ---------------------------------------------------

    async def abort(
        self,
        worker_id: str,
        *,
        directory: str | None = None,
        reason: str = "",
    ) -> WorkerAbortResult:
        """Cancel one worker, abort its OpenCode session, and release leases/ref-counts."""
        record = self._get(worker_id)
        if record.state in TERMINAL_STATES:
            return WorkerAbortResult(
                worker_id=worker_id,
                aborted=False,
                state=record.state,
                message=f"Worker {worker_id} is already {record.state}.",
            )

        record.cancel_requested = True
        paused = record.paused
        record.paused = None
        record.pending_interaction = None
        task = record.task
        resume_task = record.resume_task
        record.state = "aborted"

        session_dir: Path | None = None
        if paused is not None:
            session_dir = paused.order.repo_root
        elif record.directory:
            session_dir = Path(record.directory)
        elif directory:
            session_dir = Path(directory).expanduser().resolve()
        if record.session_id:
            with contextlib.suppress(Exception):
                await self.service.client.abort_session(record.session_id, directory=session_dir)

        if resume_task is not None and not resume_task.done():
            resume_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await resume_task
        if task is not None and not task.done():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await task

        if paused is not None:
            if paused.daemon_handle is not None:
                self.service.daemon.release_paused(paused.daemon_handle)
            if paused.lease_owner_id:
                await self.service._release_lease(paused.order, paused.lease_owner_id)

        order = paused.order if paused is not None else record.order
        if record.result is None and order is not None:
            record.result = self._aborted_result(
                order, record.session_id, f"Worker {worker_id} aborted by host."
            )
        record.pending_interaction = None
        record.finished_at = time.time()
        self._notify()
        suffix = f" ({reason})" if reason else ""
        return WorkerAbortResult(
            worker_id=worker_id,
            aborted=True,
            state="aborted",
            message=f"Aborted worker {worker_id}{suffix}.",
        )

    async def abort_all(self, *, reason: str = "delegator disabled") -> int:
        """Abort every active/paused worker without permanently shutting the manager down."""
        active = [
            record for record in list(self._workers.values()) if record.state not in TERMINAL_STATES
        ]
        if not active:
            return 0
        results = await asyncio.gather(
            *(self.abort(record.worker_id, reason=reason) for record in active),
            return_exceptions=True,
        )
        return sum(
            1
            for result in results
            if isinstance(result, WorkerAbortResult) and result.aborted
        )

    async def shutdown(self, *, reason: str = "server shutdown") -> int:
        """Permanently stop the manager for MCP lifespan teardown."""
        self._shutting_down = True
        return await self.abort_all(reason=reason)

    # -- interaction resume -------------------------------------------------

    def worker_for_session(self, session_id: str) -> WorkerRecord | None:
        """Return the active worker bound to `session_id`, if any."""
        for record in self._workers.values():
            if record.state in TERMINAL_STATES:
                continue
            if record.session_id == session_id:
                return record
        return None

    def resume_paused_worker(
        self,
        worker: WorkerRecord,
        *,
        on_progress: ProgressCallback | None = None,
        on_interaction: Any | None = None,
    ) -> asyncio.Task[None]:
        """Start a background resume task for a paused worker (never touches `service._paused_turns`).

        Background workers never use MCP Elicitation callbacks (`on_interaction` is always
        ignored/`None`) so follow-up prompts always transition back to `needs_input` instead of
        invoking a finished `opencode_reply_interaction` request's context.
        """
        del on_interaction
        paused = worker.paused
        if worker.state != "needs_input" or paused is None:
            raise ValidationError(
                f"Worker {worker.worker_id} is not waiting for input (state={worker.state})."
            )
        worker.paused = None
        worker.pending_interaction = None
        worker.state = "running"
        self._notify()
        task = asyncio.create_task(
            self._resume_worker(
                worker, paused, on_progress=on_progress, on_interaction=None
            )
        )
        worker.resume_task = task
        return task

    # -- worker execution ---------------------------------------------------

    def _session_lock(self, session_id: str | None) -> Any:
        if session_id:
            return self.service.locks.get(session_id)
        return contextlib.nullcontext()

    def _prompt_for(self, order: ValidatedOrder) -> str:
        shell = self.config.worker_shell
        if isinstance(order, ValidatedBuildOrder):
            return build_worker_prompt(order, shell=shell)
        return build_discover_prompt(order, shell=shell)

    @staticmethod
    def _title_for(order: ValidatedOrder) -> str:
        if isinstance(order, ValidatedBuildOrder):
            return order.objective[:80]
        return f"discover: {order.objective[:70]}"

    @staticmethod
    def _authorized_paths_for(order: ValidatedOrder) -> tuple[str, ...]:
        if isinstance(order, ValidatedBuildOrder):
            return (*order.modify, *order.create)
        return ()

    @staticmethod
    def _map_state(status: str) -> str:
        return status if status in _ALL_STATES else "failed"

    @staticmethod
    def _aborted_result(
        order: ValidatedOrder, session_id: str | None, summary: str
    ) -> DelegationResult | DiscoveryResult:
        if isinstance(order, ValidatedBuildOrder):
            return DelegationResult(
                status="aborted",
                session_id=session_id or "",
                verification_results=VerificationResult(command=order.verification.command, skipped=True),
                telemetry=TurnTelemetry(recommend_fresh_session=True),
                summary=summary,
                isolation=order.isolation,
                worktree_path=(
                    str(order.worktree_path) if order.worktree_path is not None else None
                ),
                branch_name=order.branch_name,
                base_ref=order.base_ref if order.isolation == "worktree" else None,
            )
        return DiscoveryResult(
            status="aborted",
            session_id=session_id or "",
            telemetry=TurnTelemetry(recommend_fresh_session=True),
            summary=summary,
        )

    @staticmethod
    def _failure_result(
        order: ValidatedOrder, session_id: str | None, summary: str
    ) -> DelegationResult | DiscoveryResult:
        if isinstance(order, ValidatedBuildOrder):
            return _build_failure_result(
                session_id=session_id,
                verification=order.verification,
                summary=summary,
                order=order,
            )
        return _discover_failure_result(session_id=session_id, summary=summary)

    async def _resolve_parent_link(
        self, record: WorkerRecord, order: ValidatedOrder
    ) -> tuple[str | None, bool, str | None]:
        """Return `(parent_id_to_send, parent_linked, note)` for OpenCode `parentID` linking.

        Live probing of opencode v2.5.0 showed `POST /api/session` with `parentID` relocates the
        child session to the parent's `location.directory`. We therefore only send `parentID` when
        the parent runs in the exact same working tree as this worker.
        """
        parent_sid = record.parent_session_id
        if not parent_sid:
            return None, False, None
        if order.session_id is not None:
            return (
                None,
                False,
                "parentID is only applied when creating a new session; resumed an existing session.",
            )
        try:
            parent_meta = await self.service.client.get_session(
                parent_sid, directory=order.canonical_root or order.repo_root
            )
        except OpenCodeHTTPError as exc:
            if exc.status_code == 404:
                return (
                    None,
                    False,
                    f"Parent session {parent_sid} was not found; spawned without parentID.",
                )
            return (
                None,
                False,
                f"Could not verify parent session {parent_sid} (HTTP {exc.status_code}); spawned without parentID.",
            )
        except DaemonStartupError:
            return (
                None,
                False,
                f"Could not verify parent session {parent_sid}; spawned without parentID.",
            )
        location = parent_meta.get("location") if isinstance(parent_meta, dict) else None
        parent_dir_raw = location.get("directory") if isinstance(location, dict) else None
        if not parent_dir_raw:
            return (
                None,
                False,
                f"Parent session {parent_sid} has no recorded directory; omitted parentID to preserve isolation.",
            )
        if _same_path(str(parent_dir_raw), str(order.repo_root)):
            return parent_sid, True, None
        return (
            None,
            False,
            (
                f"Parent session {parent_sid} runs in {parent_dir_raw} while this worker runs in "
                f"{order.repo_root}; omitted parentID so OpenCode does not relocate the worker's "
                "session (cross-tree)."
            ),
        )

    async def _run_worker(self, record: WorkerRecord, order: ValidatedOrder) -> None:
        service = self.service
        lease_owner_id: str | None = None
        lease_retained = False
        sem_acquired = False
        try:
            await self._semaphore.acquire()
            sem_acquired = True
            if record.cancel_requested:
                record.result = self._aborted_result(
                    order, record.session_id, f"Worker {record.worker_id} aborted before starting."
                )
                record.state = "aborted"
                return
            record.state = "running"
            record.started_at = time.time()
            self._notify()

            if isinstance(order, ValidatedBuildOrder):
                setup = await service._setup_build_isolation(order)
                if setup.conflict_result is not None:
                    record.result = setup.conflict_result
                    record.state = "lease_conflict"
                    return
                if setup.error is not None:
                    record.result = _build_failure_result(
                        session_id=order.session_id,
                        verification=order.verification,
                        summary=setup.error,
                        order=order,
                    )
                    record.state = "failed"
                    return
                order = setup.order
                lease_owner_id = setup.owner_id
                # Auto-upgrade may have moved the order into a fresh worktree lane.
                record.order = order
                self._apply_order_to_record(record, order)

            parent_id, parent_linked, parent_note = await self._resolve_parent_link(record, order)
            record.parent_linked = parent_linked
            record.parent_link_note = parent_note
            self._notify()

            prompt_text = self._prompt_for(order)
            authorized_paths = self._authorized_paths_for(order)

            async def worker_progress(_step: float, message: str) -> None:
                record.latest_breadcrumb = message

            def worker_session_created(sid: str) -> None:
                record.session_id = sid
                self._notify()

            async with self._session_lock(order.session_id):
                async with service.daemon.acquire(order.repo_root) as dm:
                    if record.cancel_requested:
                        record.result = self._aborted_result(
                            order, record.session_id, f"Worker {record.worker_id} aborted."
                        )
                        record.state = "aborted"
                        return
                    turn = await service._execute_turn(
                        session_id=order.session_id,
                        repo_root=order.repo_root,
                        title=self._title_for(order),
                        prompt_text=prompt_text,
                        model=order.model,
                        limits=order.limits,
                        authorized_paths=authorized_paths,
                        on_progress=worker_progress,
                        on_interaction=None,
                        daemon_handle=dm,
                        permissions=(
                            DISCOVER_PERMISSIONS if isinstance(order, ValidatedDiscoverOrder) else None
                        ),
                        lease_owner_id=lease_owner_id,
                        order=order,
                        parent_id=parent_id,
                        on_session_created=worker_session_created,
                    )
                    record.session_id = turn.session_id
                    self._notify()
                    if turn.pending_interaction is not None:
                        if dm is not None:
                            service.daemon.retain_paused(dm)
                        record.paused = _PausedTurn(
                            order=order,
                            pre_snapshot=turn.pre_snapshot,
                            authorized_paths=tuple(authorized_paths),
                            since_ts=turn.since_ts,
                            remaining_wall_clock_s=turn.remaining_wall_clock_s,
                            guard=turn.guard,
                            secrets=turn.secrets,
                            pending_interaction=turn.pending_interaction,
                            worker_elapsed_s=turn.worker_elapsed_s,
                            daemon_handle=dm,
                            lease_owner_id=lease_owner_id,
                            turn_started_at=turn.turn_started_at or time.time(),
                        )
                        lease_retained = True
                        record.pending_interaction = turn.pending_interaction
                        record.state = "needs_input"
                        self._notify()
                        return
                    final_res, _is_err = await service._finalize_order_turn(order, turn)
                    record.result = final_res
                    record.state = self._map_state(final_res.status)
                    return
        except asyncio.CancelledError:
            if record.result is None:
                record.result = self._aborted_result(
                    order, record.session_id, f"Worker {record.worker_id} aborted."
                )
            record.state = "aborted"
            if record.session_id:
                abort_dir = record.paused.order.repo_root if record.paused is not None else order.repo_root
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await asyncio.shield(
                        service.client.abort_session(record.session_id, directory=abort_dir)
                    )
            record.paused = None
            record.pending_interaction = None
        except (DaemonStartupError, OpenCodeHTTPError) as exc:
            summary = service._format_transport_error(exc, order.model)
            record.result = self._failure_result(order, record.session_id or order.session_id, summary)
            record.state = "failed"
        except Exception as exc:
            summary = sanitize_text(f"Worker failed: {exc}", service.daemon.all_secret_values())
            record.result = self._failure_result(order, record.session_id or order.session_id, summary)
            record.state = "failed"
        finally:
            if sem_acquired:
                self._semaphore.release()
            if lease_owner_id is not None and not lease_retained:
                await service._release_lease(order, lease_owner_id)
            if record.state in TERMINAL_STATES:
                record.finished_at = time.time()
                record.pending_interaction = None
                if record.paused is not None:
                    stale = record.paused
                    record.paused = None
                    if stale.daemon_handle is not None:
                        service.daemon.release_paused(stale.daemon_handle)
                    if stale.lease_owner_id:
                        await service._release_lease(stale.order, stale.lease_owner_id)
            self._notify()

    async def _resume_worker(
        self,
        worker: WorkerRecord,
        paused: _PausedTurn,
        *,
        on_progress: ProgressCallback | None,
        on_interaction: Any | None,
    ) -> None:
        del on_interaction  # background workers always pause to needs_input, never elicit
        service = self.service
        order = paused.order
        old_ref_released = False
        lease_released = False
        sem_acquired = False

        async def resume_progress(_step: float, message: str) -> None:
            # Always record the breadcrumb locally; only forward to the RPC caller's progress
            # callback while it is actively awaiting (wait=True).
            worker.latest_breadcrumb = message
            if on_progress is not None:
                await on_progress(_step, message)

        try:
            await self._semaphore.acquire()
            sem_acquired = True
            if worker.cancel_requested:
                if paused.daemon_handle is not None:
                    service.daemon.release_paused(paused.daemon_handle)
                if paused.lease_owner_id:
                    await service._release_lease(order, paused.lease_owner_id)
                old_ref_released = True
                lease_released = True
                if worker.result is None:
                    worker.result = self._aborted_result(
                        order, worker.session_id, f"Worker {worker.worker_id} aborted."
                    )
                worker.paused = None
                worker.pending_interaction = None
                worker.state = "aborted"
                worker.finished_at = time.time()
                return

            async with self._session_lock(worker.session_id or order.session_id):
                if paused.daemon_handle is not None:
                    service.daemon.retain(paused.daemon_handle)
                try:
                    next_paused, final_res, _is_err = await service._run_resumed_turn_core(
                        paused,
                        session_id=worker.session_id or order.session_id or "",
                        on_progress=resume_progress,
                        on_interaction=None,
                    )
                finally:
                    if paused.daemon_handle is not None:
                        service.daemon.release(paused.daemon_handle)

                if next_paused is not None:
                    # `_run_resumed_turn_core` retained a fresh paused ref for `next_paused`;
                    # release the previous paused ref (lease stays with the worker).
                    if paused.daemon_handle is not None:
                        service.daemon.release_paused(paused.daemon_handle)
                    old_ref_released = True
                    worker.paused = next_paused
                    worker.pending_interaction = next_paused.pending_interaction
                    worker.state = "needs_input"
                    return

                if paused.daemon_handle is not None:
                    service.daemon.release_paused(paused.daemon_handle)
                old_ref_released = True
                if paused.lease_owner_id:
                    await service._release_lease(order, paused.lease_owner_id)
                lease_released = True
                worker.paused = None
                worker.pending_interaction = None
                assert final_res is not None
                worker.result = final_res
                worker.state = self._map_state(final_res.status)
                worker.finished_at = time.time()
                return
        except asyncio.CancelledError:
            if not old_ref_released and paused.daemon_handle is not None:
                service.daemon.release_paused(paused.daemon_handle)
            if not lease_released and paused.lease_owner_id:
                await service._release_lease(order, paused.lease_owner_id)
            worker.paused = None
            worker.pending_interaction = None
            if worker.result is None:
                worker.result = self._aborted_result(
                    order, worker.session_id, f"Worker {worker.worker_id} aborted."
                )
            worker.state = "aborted"
            worker.finished_at = time.time()
        except Exception as exc:
            if not old_ref_released and paused.daemon_handle is not None:
                service.daemon.release_paused(paused.daemon_handle)
            if not lease_released and paused.lease_owner_id:
                await service._release_lease(order, paused.lease_owner_id)
            worker.paused = None
            worker.pending_interaction = None
            summary = sanitize_text(
                f"Worker resume failed: {exc}", service.daemon.all_secret_values()
            )
            worker.result = self._failure_result(order, worker.session_id, summary)
            worker.state = "failed"
            worker.finished_at = time.time()
        finally:
            if sem_acquired:
                self._semaphore.release()
            worker.resume_task = None
            self._notify()
