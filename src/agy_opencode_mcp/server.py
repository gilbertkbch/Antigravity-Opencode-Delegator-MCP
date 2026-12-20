"""MCP server definition, tool registration, lifespan, and stdio entrypoint."""

from __future__ import annotations

import asyncio
import json
import logging
import sys
from collections.abc import AsyncIterator, Callable, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

import mcp.server.stdio as _mcp_stdio
from mcp.server.lowlevel.server import NotificationOptions
from mcp.server.mcpserver import Context, MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from mcp.server.stdio import stdio_server
from mcp.types import CallToolResult, TextContent, ToolAnnotations

from .config import ServerConfig
from .contract.models import (
    LimitsSpec,
    ListModelsResult,
    ModelSpec,
    ServerControlResult,
    TargetFiles,
    VerificationSpec,
    WorkerAbortResult,
    WorkerAwaitResult,
    WorkerStatusResult,
    WorktreeControlResult,
)
from .contract.validate import IsolationMode, ValidationError
from .daemon.http_client import OpenCodeClient, OpenCodeHTTPError
from .daemon.manager import DaemonPool, DaemonStartupError
from .state import (
    cleanup_dead_owner_daemons,
    read_delegator_enabled,
    state_file_signature,
)
from .stream.interactions import make_mcp_interaction_handler
from .stream.sanitize import sanitize_text
from .tools.delegation import DelegationService, ProgressCallback
from .tools.delegation.swarm import WorkerManager
from .util.git import GitError

logger = logging.getLogger(__name__)

DELEGATION_TOOL_NAMES: tuple[str, ...] = (
    "delegate_build",
    "delegate_discover",
    "opencode_list_models",
    "opencode_reply_interaction",
    "opencode_worktree_control",
    "delegate_spawn",
    "delegate_status",
    "delegate_await",
    "delegate_abort",
)
STATE_WATCH_INTERVAL_S = 0.1
DRAIN_TIMEOUT_S = 30.0
IDLE_EVICT_MAX_INTERVAL_S = 30.0
_ORIGINAL_STDIO_SERVER = stdio_server

ToolSpec = tuple[Callable[..., Any], dict[str, Any]]

SERVER_INSTRUCTIONS = (
    "Delegate multi-line implementation, tests, refactors, and codebase exploration to a persistent "
    "OpenCode worker via `delegate_build` or `delegate_discover` rather than doing bulk work in the main context. "
    "Always specify a tight objective, the SMALLEST authorized `target_files` set (`modify`/`create`/`read_only`), "
    "behavioral `invariants`, and a real `verification.command`. Reuse `session_id` to continue hot sessions "
    "for related follow-ups (scope is re-authorized per turn and never sticky), but start a fresh session with a "
    "compact handoff digest when `telemetry.recommend_fresh_session` is true, when switching to an unrelated task "
    "or the next split slice, or when dispatching in parallel; the server never rotates `session_id` itself. "
    "Use `delegate_discover` for read-only exploration. "
    "By default, omit `model` so the server uses `opencode/deepseek-v4.1-flash-free`; when `variant` is omitted "
    "or `default`, the server automatically prefers the model's `high` reasoning variant when it is advertised. "
    "If that model hits a "
    "rate limit or fails, STOP automatic retries, call `opencode_list_models`, and ask the user whether to "
    "switch to the paid DeepSeek v4.1 Flash model or specify another available OpenCode model. "
    "If a tool returns `status: \"needs_input\"` with a `pending_interaction`, ask the user via `ask_question` "
    "(or chat) and call `opencode_reply_interaction` to submit the reply and resume the paused turn. "
    "On `scope_violation`, `verification_failed`, `failed`, or `lease_conflict`, STOP automated retries and surface "
    "the JSON result and `artifact_path` to the user. On `partial` (soft-deadline wrap-up), continue the report's "
    "unchecked items in a fresh session instead of resending the same order. "
    "Use `isolation='auto'` (default) so parallel builds automatically run in isolated per-lane Git worktrees; "
    "manage lanes with `opencode_worktree_control` (`list`, `diff`, `merge`, `cleanup`). "
    "For parallel in-session swarm work, call `delegate_spawn` (build workers default to `isolation='worktree'`), "
    "track them with `delegate_status`, wait with `delegate_await` (default `mode='all'`; any worker entering "
    "`needs_input` satisfies the wait immediately), answer paused workers with `opencode_reply_interaction` "
    "(`wait=False` returns immediately, `wait=True` blocks until the resumed worker finishes or pauses again), "
    "and cancel with `delegate_abort`."
)


class _SessionRegistry:
    """Track the latest `ServerSession` seen per active client connection."""

    def __init__(self) -> None:
        self._sessions: dict[int, Any] = {}

    @staticmethod
    def _key(session: Any) -> int:
        connection = getattr(session, "_connection", None)
        outbound = getattr(connection, "outbound", None)
        if outbound is not None:
            return id(outbound)
        return id(session)

    def remember(self, session: Any | None) -> None:
        if session is None:
            return
        self._sessions[self._key(session)] = session

    async def notify_tools_changed(self, extra_session: Any | None = None) -> None:
        if extra_session is not None:
            self.remember(extra_session)
        for key, session in list(self._sessions.items()):
            sender = getattr(session, "send_tool_list_changed", None)
            if not callable(sender):
                continue
            try:
                await sender()
            except asyncio.CancelledError:
                raise
            except Exception:
                self._sessions.pop(key, None)


class DelegationMCPServer(MCPServer):
    """MCPServer variant with dynamic delegation tool toggling and stdio listChanged capability."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.delegator_enabled: bool = True
        self.state_file: Path | None = None
        self._active_sessions = _SessionRegistry()
        self._state_watcher_task: asyncio.Task[None] | None = None
        self._idle_evict_task: asyncio.Task[None] | None = None

    def set_lifespan(self, lifespan: Callable[[MCPServer], Any]) -> None:
        """Install the lifespan after construction so wiring avoids forward references."""

        @asynccontextmanager
        async def wrapped(_server: Any) -> AsyncIterator[Any]:
            async with lifespan(self) as context:
                yield context

        self.settings.lifespan = lifespan
        self._lowlevel_server.lifespan = wrapped

    async def run_stdio_async(self) -> None:
        """Run the server over stdio advertising the tools list-changed capability."""
        stdio_cm = stdio_server
        if stdio_cm is _ORIGINAL_STDIO_SERVER:
            stdio_cm = getattr(_mcp_stdio, "stdio_server", stdio_cm)
        async with stdio_cm() as (read_stream, write_stream):
            await self._lowlevel_server.run(
                read_stream,
                write_stream,
                self._lowlevel_server.create_initialization_options(
                    notification_options=NotificationOptions(tools_changed=True)
                ),
            )


def _session_from_ctx(ctx: Any | None) -> Any | None:
    if ctx is None:
        return None
    try:
        return ctx.session
    except (AttributeError, ValueError):
        return None


def _progress_callback(ctx: Context | None) -> ProgressCallback | None:
    """Adapt an MCP `Context` to the delegation progress callback contract."""
    if ctx is None:
        return None

    async def report(step: float, msg: str) -> None:
        await ctx.report_progress(step, message=msg)

    return report


def _tool_result(payload: dict[str, Any], *, is_error: bool) -> CallToolResult:
    """Render a structured payload as a standard MCP tool result."""
    return CallToolResult(
        content=[TextContent(type="text", text=json.dumps(payload))],
        structuredContent=payload,
        isError=is_error,
    )


@dataclass(slots=True)
class AppState:
    """Lifespan-managed server state."""

    config: ServerConfig
    daemon: DaemonPool
    client: OpenCodeClient
    service: DelegationService
    workers: WorkerManager


class _ToolToggleController:
    """Owns dynamic registration, state-file watching, and change notifications for delegation tools."""

    def __init__(
        self,
        mcp: DelegationMCPServer,
        daemon: DaemonPool,
        specs: dict[str, ToolSpec],
        control_spec: ToolSpec,
        sessions: _SessionRegistry,
        state_file: Path,
        service: DelegationService | None = None,
    ) -> None:
        self._mcp = mcp
        self._daemon = daemon
        self._specs = specs
        self._control_spec = control_spec
        self._sessions = sessions
        self._state_file = state_file
        self._service = service
        self._toggle_lock = asyncio.Lock()
        self._session_disabled = False
        self._toggle_generation = 0

    def register_initial_tools(self, *, enabled: bool) -> None:
        # Register in the historical order so existing tool listings stay stable.
        if enabled:
            for name in ("delegate_build", "delegate_discover", "opencode_list_models"):
                fn, kwargs = self._specs[name]
                self._mcp.add_tool(fn, **kwargs)
        control_fn, control_kwargs = self._control_spec
        self._mcp.add_tool(control_fn, **control_kwargs)
        if enabled:
            fn, kwargs = self._specs["opencode_reply_interaction"]
            self._mcp.add_tool(fn, **kwargs)
            fn, kwargs = self._specs["opencode_worktree_control"]
            self._mcp.add_tool(fn, **kwargs)
            for name in ("delegate_spawn", "delegate_status", "delegate_await", "delegate_abort"):
                fn, kwargs = self._specs[name]
                self._mcp.add_tool(fn, **kwargs)

    async def sync_tools(self, enabled: bool) -> None:
        current = {tool.name for tool in await self._mcp.list_tools()}
        if enabled:
            for name in DELEGATION_TOOL_NAMES:
                if name not in current:
                    fn, kwargs = self._specs[name]
                    self._mcp.add_tool(fn, **kwargs)
        else:
            for name in DELEGATION_TOOL_NAMES:
                if name in current:
                    try:
                        self._mcp.remove_tool(name)
                    except ToolError:
                        pass
        self._mcp.delegator_enabled = enabled

    async def _apply_enabled_locked(
        self,
        enabled: bool,
        *,
        session: Any | None = None,
        force_notify: bool = False,
    ) -> int:
        """Sync tool visibility + notify and bump the toggle generation. Caller holds `_toggle_lock`."""
        changed = self._mcp.delegator_enabled != enabled
        await self.sync_tools(enabled)
        if force_notify or changed:
            await self._sessions.notify_tools_changed(session)
        self._toggle_generation += 1
        return self._toggle_generation

    async def _drain_and_stop(self, generation: int) -> bool:
        """Abort swarm workers, wait for in-flight turns, then stop the pool if still current.

        Everything runs outside `_toggle_lock` (with generation re-checks before and after) so
        `abort` and `status` requests stay responsive during the up-to-30s drain. Aborting workers
        is reversible: `abort_all()` does not set the manager's `_shutting_down` flag, so a later
        `enable` can spawn new workers again. If a newer enable/disable superseded this one,
        freshly used daemons are left alone.
        """
        async with self._toggle_lock:
            if generation != self._toggle_generation:
                return False
        workers = getattr(self._service, "swarm", None) if self._service is not None else None
        if workers is not None:
            try:
                await workers.abort_all(reason="delegator disabled")
            except Exception:
                logger.debug("Aborting swarm workers failed", exc_info=True)
        async with self._toggle_lock:
            if generation != self._toggle_generation:
                return False
        try:
            idle = await self._daemon.wait_until_idle(timeout_s=DRAIN_TIMEOUT_S)
            if not idle:
                logger.debug("Draining timed out after %.1fs; stopping pooled daemons.", DRAIN_TIMEOUT_S)
        except Exception:
            logger.debug("Draining active turns failed", exc_info=True)
        async with self._toggle_lock:
            if generation != self._toggle_generation:
                return False
            await self._daemon.stop_all()
        return True

    async def apply_enabled(
        self,
        enabled: bool,
        *,
        session: Any | None = None,
        force_notify: bool = False,
        stop_daemon: bool = False,
    ) -> None:
        async with self._toggle_lock:
            generation = await self._apply_enabled_locked(
                enabled,
                session=session,
                force_notify=force_notify,
            )
        if stop_daemon and not enabled:
            await self._drain_and_stop(generation)

    async def handle_control(
        self,
        service: DelegationService,
        action: Literal["status", "restart_daemon", "abort", "enable", "disable"],
        *,
        session_id: str | None = None,
        directory: str | None = None,
        scope: Literal["session", "global"] = "session",
        session: Any | None = None,
    ) -> ServerControlResult:
        if action in {"enable", "disable"}:
            enabled = action == "enable"
            async with self._toggle_lock:
                result = await service.server_control(
                    action,
                    session_id=session_id,
                    directory=directory,
                    scope=scope,
                )
                self._session_disabled = (not enabled) and scope == "session"
                generation = await self._apply_enabled_locked(
                    enabled,
                    session=session,
                    force_notify=True,
                )
            if action == "disable":
                await self._drain_and_stop(generation)
                # Rebuild status *after* the drain/stop so disable never reports a stale "ready" daemon.
                target_dir = Path(directory).expanduser().resolve() if directory else None
                daemon_status, daemon_statuses = service.daemon_statuses(target_dir)
                result = result.model_copy(
                    update={"daemon": daemon_status, "daemons": daemon_statuses}
                )
            return result

        if action == "status":
            session_disabled = self._session_disabled
            result = await service.server_control(
                action,
                session_id=session_id,
                directory=directory,
                scope=scope,
                session_disabled=session_disabled,
            )
            if session_disabled:
                if result.delegator_enabled != self._mcp.delegator_enabled:
                    result = result.model_copy(
                        update={"delegator_enabled": self._mcp.delegator_enabled}
                    )
            elif result.delegator_enabled != self._mcp.delegator_enabled:
                async with self._toggle_lock:
                    if (
                        not self._session_disabled
                        and result.delegator_enabled != self._mcp.delegator_enabled
                    ):
                        await self._apply_enabled_locked(result.delegator_enabled, session=session)
            return result

        return await service.server_control(
            action,
            session_id=session_id,
            directory=directory,
            scope=scope,
        )

    async def watch_state_file(self, last_signature: tuple[int, int, int] | None) -> None:
        while True:
            await asyncio.sleep(STATE_WATCH_INTERVAL_S)
            signature = state_file_signature(self._state_file)
            if signature == last_signature:
                continue
            last_signature = signature
            enabled = read_delegator_enabled(self._state_file)
            generation: int | None = None
            async with self._toggle_lock:
                if enabled == self._mcp.delegator_enabled:
                    continue
                self._session_disabled = False
                generation = await self._apply_enabled_locked(enabled, force_notify=True)
            if not enabled and generation is not None:
                await self._drain_and_stop(generation)


def _server_control_spec(fn: Callable[..., Any]) -> ToolSpec:
    return (
        fn,
        {
            "name": "opencode_server_control",
            "title": "Control OpenCode Daemon",
            "description": (
                "Inspect daemon health/status ('status'), force a restart of the OpenCode daemon ('restart_daemon'), "
                "abort a turn ('abort'), or turn delegation tools on/off ('enable'/'disable'). For disable, `scope='session'` "
                "(default) affects only this MCP process, while `scope='global'` persists the toggle for all "
                "sibling MCP processes."
            ),
            "annotations": ToolAnnotations(
                read_only_hint=False,
                destructive_hint=False,
                idempotent_hint=True,
                open_world_hint=False,
            ),
        },
    )


async def _periodic_idle_eviction(pool: DaemonPool, interval_s: float) -> None:
    """Evict idle pooled daemons once per interval while the lifespan is active."""
    while True:
        await asyncio.sleep(interval_s)
        try:
            await pool.evict_idle()
        except Exception:
            logger.debug("Periodic idle daemon eviction failed", exc_info=True)


def create_server(config: ServerConfig | None = None) -> MCPServer:
    """Create and configure the `agy-opencode-delegation-mcp` MCP server."""
    cfg = config or ServerConfig.from_env()
    daemon = DaemonPool(cfg)
    client = OpenCodeClient(daemon)
    service = DelegationService(cfg, daemon, client)
    workers = service.swarm
    state_file = cfg.state_file
    initial_enabled = read_delegator_enabled(state_file)
    initial_state_signature = state_file_signature(state_file)
    app_state = AppState(
        config=cfg, daemon=daemon, client=client, service=service, workers=workers
    )

    sessions = _SessionRegistry()

    mcp = DelegationMCPServer(
        name="agy-opencode-delegation-mcp",
        title="AGY OpenCode Delegation",
        instructions=SERVER_INSTRUCTIONS,
    )
    mcp.delegator_enabled = initial_enabled
    mcp.state_file = state_file
    mcp._active_sessions = sessions

    def capture_session(ctx: Any | None) -> Any | None:
        session = _session_from_ctx(ctx)
        if session is not None:
            sessions.remember(session)
        return session

    async def _remember_session_middleware(ctx: Any, call_next: Any) -> Any:
        capture_session(getattr(ctx, "session", None))
        return await call_next(ctx)

    mcp._lowlevel_server.middleware.append(_remember_session_middleware)

    async def delegate_build(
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
        ctx: Context | None = None,
    ) -> CallToolResult:
        capture_session(ctx)
        result, is_err = await service.delegate_build(
            objective=objective,
            target_files=target_files,
            verification=verification,
            session_id=session_id,
            invariants=invariants,
            model=model,
            limits=limits,
            directory=directory,
            isolation=isolation,
            base_ref=base_ref,
            worktree_id=worktree_id,
            on_progress=_progress_callback(ctx),
            on_interaction=make_mcp_interaction_handler(ctx),
        )
        return _tool_result(result.model_dump(), is_error=is_err)

    async def delegate_discover(
        objective: str,
        read_only: list[str] | None = None,
        session_id: str | None = None,
        model: ModelSpec | None = None,
        limits: LimitsSpec | None = None,
        directory: str | None = None,
        ctx: Context | None = None,
    ) -> CallToolResult:
        capture_session(ctx)
        result, is_err = await service.delegate_discover(
            objective=objective,
            read_only=read_only,
            session_id=session_id,
            model=model,
            limits=limits,
            directory=directory,
            on_progress=_progress_callback(ctx),
            on_interaction=make_mcp_interaction_handler(ctx),
        )
        return _tool_result(result.model_dump(), is_error=is_err)

    async def delegate_spawn(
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
        ctx: Context | None = None,
    ) -> CallToolResult:
        capture_session(ctx)
        try:
            record = await workers.spawn(
                objective=objective,
                mode=mode,
                target_files=target_files,
                verification=verification,
                invariants=invariants,
                read_only=read_only,
                session_id=session_id,
                parent_session_id=parent_session_id,
                name=name,
                model=model,
                limits=limits,
                directory=directory,
                isolation=isolation,
                base_ref=base_ref,
                worktree_id=worktree_id,
            )
            return _tool_result(workers.info(record).model_dump(), is_error=False)
        except (ValidationError, DaemonStartupError, OpenCodeHTTPError, GitError) as exc:
            return _tool_result(
                {"error": sanitize_text(str(exc), daemon.all_secret_values())}, is_error=True
            )

    async def delegate_status(
        worker_ids: list[str] | None = None,
        mode: Literal["build", "discover"] | None = None,
        directory: str | None = None,
        ctx: Context | None = None,
    ) -> CallToolResult:
        capture_session(ctx)
        try:
            res: WorkerStatusResult = workers.status(
                worker_ids=worker_ids, mode=mode, directory=directory
            )
            return _tool_result(res.model_dump(), is_error=False)
        except (ValidationError, DaemonStartupError, OpenCodeHTTPError, GitError) as exc:
            return _tool_result(
                {"error": sanitize_text(str(exc), daemon.all_secret_values())}, is_error=True
            )

    async def delegate_await(
        worker_ids: list[str],
        mode: Literal["any", "all"] = "all",
        timeout_s: float = 600.0,
        ctx: Context | None = None,
    ) -> CallToolResult:
        capture_session(ctx)
        try:
            res: WorkerAwaitResult = await workers.await_workers(
                worker_ids,
                mode=mode,
                timeout_s=timeout_s,
                on_progress=_progress_callback(ctx),
            )
            return _tool_result(res.model_dump(), is_error=False)
        except (ValidationError, DaemonStartupError, OpenCodeHTTPError, GitError) as exc:
            return _tool_result(
                {"error": sanitize_text(str(exc), daemon.all_secret_values())}, is_error=True
            )

    async def delegate_abort(
        worker_id: str,
        directory: str | None = None,
        ctx: Context | None = None,
    ) -> CallToolResult:
        capture_session(ctx)
        try:
            res: WorkerAbortResult = await workers.abort(worker_id, directory=directory)
            return _tool_result(res.model_dump(), is_error=False)
        except (ValidationError, DaemonStartupError, OpenCodeHTTPError, GitError) as exc:
            return _tool_result(
                {"error": sanitize_text(str(exc), daemon.all_secret_values())}, is_error=True
            )

    async def opencode_list_models(
        provider: str | None = None,
        directory: str | None = None,
        ctx: Context | None = None,
    ) -> CallToolResult:
        capture_session(ctx)
        try:
            res: ListModelsResult = await service.list_models(provider=provider, directory=directory)
            return _tool_result(res.model_dump(), is_error=False)
        except (DaemonStartupError, OpenCodeHTTPError) as exc:
            return _tool_result({"error": str(exc)}, is_error=True)

    async def opencode_server_control(
        action: Literal["status", "restart_daemon", "abort", "enable", "disable"] = "status",
        session_id: str | None = None,
        directory: str | None = None,
        scope: Literal["session", "global"] = "session",
        ctx: Context | None = None,
    ) -> CallToolResult:
        try:
            session = capture_session(ctx)
            res: ServerControlResult = await controller.handle_control(
                service,
                action,
                session_id=session_id,
                directory=directory,
                scope=scope,
                session=session,
            )
            return _tool_result(res.model_dump(), is_error=False)
        except (ValidationError, DaemonStartupError, OpenCodeHTTPError) as exc:
            return _tool_result({"error": str(exc)}, is_error=True)

    async def opencode_reply_interaction(
        session_id: str,
        interaction_kind: Literal["permission", "form"],
        request_id: str,
        decision: Literal["once", "always", "reject"] | None = None,
        answer: dict[str, Any] | None = None,
        message: str | None = None,
        cancel: bool = False,
        directory: str | None = None,
        wait: bool = False,
        ctx: Context | None = None,
    ) -> CallToolResult:
        capture_session(ctx)
        payload, is_err = await service.reply_interaction(
            session_id=session_id,
            interaction_kind=interaction_kind,
            request_id=request_id,
            decision=decision,
            answer=answer,
            message=message,
            cancel=cancel,
            directory=directory,
            wait=wait,
            on_progress=_progress_callback(ctx),
            on_interaction=make_mcp_interaction_handler(ctx),
        )
        return _tool_result(payload, is_error=is_err)

    async def opencode_worktree_control(
        action: Literal["list", "diff", "merge", "cleanup"] = "list",
        lane_id: str | None = None,
        strategy: Literal["merge", "squash", "cherry-pick"] = "merge",
        force: bool = False,
        directory: str | None = None,
        ctx: Context | None = None,
    ) -> CallToolResult:
        capture_session(ctx)
        try:
            res: WorktreeControlResult = await service.worktree_control(
                action,
                lane_id=lane_id,
                strategy=strategy,
                force=force,
                directory=directory,
            )
            return _tool_result(res.model_dump(), is_error=False)
        except (ValidationError, GitError, DaemonStartupError, OpenCodeHTTPError) as exc:
            return _tool_result({"error": str(exc)}, is_error=True)

    specs = _delegation_tool_specs_from_callables(
        delegate_build=delegate_build,
        delegate_discover=delegate_discover,
        opencode_list_models=opencode_list_models,
        opencode_reply_interaction=opencode_reply_interaction,
        opencode_worktree_control=opencode_worktree_control,
        delegate_spawn=delegate_spawn,
        delegate_status=delegate_status,
        delegate_await=delegate_await,
        delegate_abort=delegate_abort,
    )
    controller = _ToolToggleController(
        mcp,
        daemon,
        specs,
        _server_control_spec(opencode_server_control),
        sessions,
        state_file,
        service=service,
    )
    controller.register_initial_tools(enabled=initial_enabled)

    @asynccontextmanager
    async def lifespan(_server: MCPServer) -> AsyncIterator[AppState]:
        try:
            await asyncio.to_thread(cleanup_dead_owner_daemons, cfg.runtime_dir)
        except Exception:
            logger.debug("Owner manifest sweep failed", exc_info=True)
        watcher_task = asyncio.create_task(controller.watch_state_file(initial_state_signature))
        mcp._state_watcher_task = watcher_task
        evict_task: asyncio.Task[None] | None = None
        if cfg.daemon_idle_ttl_s > 0:
            evict_interval = min(
                IDLE_EVICT_MAX_INTERVAL_S, max(0.05, cfg.daemon_idle_ttl_s / 2)
            )
            evict_task = asyncio.create_task(_periodic_idle_eviction(daemon, evict_interval))
        mcp._idle_evict_task = evict_task
        try:
            yield app_state
        finally:
            background_tasks = [task for task in (watcher_task, evict_task) if task is not None]
            for task in background_tasks:
                task.cancel()
            for task in background_tasks:
                try:
                    await task
                except asyncio.CancelledError:
                    pass
                except Exception:
                    logger.debug("background task stopped with error", exc_info=True)
            if mcp._state_watcher_task is watcher_task:
                mcp._state_watcher_task = None
            if mcp._idle_evict_task is evict_task:
                mcp._idle_evict_task = None
            try:
                await workers.shutdown(reason="server shutdown")
            except Exception:
                logger.debug("Swarm worker shutdown failed", exc_info=True)
            try:
                await service.release_paused_turns()
            except Exception:
                logger.debug("Paused-turn lease cleanup failed", exc_info=True)
            await client.close()
            await daemon.stop_all()
            await daemon.remove_manifest()

    mcp.set_lifespan(lifespan)
    return mcp


def _delegation_tool_specs_from_callables(
    *,
    delegate_build: Callable[..., Any],
    delegate_discover: Callable[..., Any],
    opencode_list_models: Callable[..., Any],
    opencode_reply_interaction: Callable[..., Any],
    opencode_worktree_control: Callable[..., Any] | None = None,
    delegate_spawn: Callable[..., Any] | None = None,
    delegate_status: Callable[..., Any] | None = None,
    delegate_await: Callable[..., Any] | None = None,
    delegate_abort: Callable[..., Any] | None = None,
) -> dict[str, ToolSpec]:
    """Build the exact metadata for the toggleable delegation tools."""
    specs: dict[str, ToolSpec] = {
        "delegate_build": (
            delegate_build,
            {
                "name": "delegate_build",
                "title": "Delegate Scoped Build/Fix/Refactor Work Order",
                "description": (
                    "Execute a scoped work order in a persistent OpenCode session with pre/post git Scope Guard, "
                    "live streaming Token Guard, independent verification, and automatic markdown archival. "
                    "Pass `session_id` to continue an existing OpenCode session (scope is re-authorized every turn). "
                    "`isolation='auto'` (default) uses the shared tree for a lone build and transparently upgrades "
                    "to an isolated per-lane Git worktree when another build is active; `isolation='shared'` fails "
                    "fast with `status='lease_conflict'` on overlapping file leases."
                ),
                "annotations": ToolAnnotations(
                    read_only_hint=False,
                    destructive_hint=True,
                    idempotent_hint=False,
                    open_world_hint=True,
                ),
            },
        ),
        "delegate_discover": (
            delegate_discover,
            {
                "name": "delegate_discover",
                "title": "Delegate Read-Only Codebase Discovery",
                "description": (
                    "Offload read-only codebase exploration into an isolated OpenCode session without polluting "
                    "the main context. Post-execution Scope Guard asserts zero working-tree changes."
                ),
                "annotations": ToolAnnotations(
                    read_only_hint=True,
                    destructive_hint=False,
                    idempotent_hint=False,
                    open_world_hint=True,
                ),
            },
        ),
        "opencode_list_models": (
            opencode_list_models,
            {
                "name": "opencode_list_models",
                "title": "List OpenCode Models",
                "description": "Enumerate available OpenCode models and providers from the running daemon.",
                "annotations": ToolAnnotations(
                    read_only_hint=True,
                    destructive_hint=False,
                    idempotent_hint=True,
                    open_world_hint=False,
                ),
            },
        ),
        "opencode_reply_interaction": (
            opencode_reply_interaction,
            {
                "name": "opencode_reply_interaction",
                "title": "Reply to OpenCode Interaction and Resume Turn",
                "description": (
                    "Submit a user's reply (or cancellation) to a pending OpenCode permission or form interaction "
                    "surfaced via `status: 'needs_input'`, then resume streaming, Scope Guard, verification, and archival. "
                    "Works for both synchronous turns and background swarm workers; set `wait=True` to block until "
                    "the resumed worker finishes or pauses again."
                ),
                "annotations": ToolAnnotations(
                    read_only_hint=False,
                    destructive_hint=True,
                    idempotent_hint=False,
                    open_world_hint=True,
                ),
            },
        ),
    }
    if opencode_worktree_control is not None:
        specs["opencode_worktree_control"] = (
            opencode_worktree_control,
            {
                "name": "opencode_worktree_control",
                "title": "Manage OpenCode Worktree Lanes",
                "description": (
                    "Inspect and integrate per-lane Git worktrees created for isolated parallel builds: "
                    "'list' managed lanes, 'diff' a lane against the main HEAD, 'merge' a lane "
                    "(`strategy='merge'|'squash'|'cherry-pick'`; dirty lane edits are auto-committed first), "
                    "or 'cleanup' a lane and its `agy-oc/<lane_id>` branch (`force=True` for dirty or unmerged lanes)."
                ),
                "annotations": ToolAnnotations(
                    read_only_hint=False,
                    destructive_hint=True,
                    idempotent_hint=False,
                    open_world_hint=False,
                ),
            },
        )
    if delegate_spawn is not None:
        specs["delegate_spawn"] = (
            delegate_spawn,
            {
                "name": "delegate_spawn",
                "title": "Spawn Background OpenCode Worker",
                "description": (
                    "Launch a non-blocking background OpenCode worker (`mode='build'` or `'discover'`) and return "
                    "its `worker_id` immediately. Build workers default to `isolation='worktree'` (pass "
                    "`isolation='auto'` or `'shared'` to opt out); `isolation`, `base_ref`, and `worktree_id` are "
                    "rejected for discover. Optional `parent_session_id` links the new session via OpenCode "
                    "`parentID` only when the parent shares the worker's working tree; `name` labels the worker. "
                    "Track it with `delegate_status`, wait with `delegate_await`, and stop it with `delegate_abort`."
                ),
                "annotations": ToolAnnotations(
                    read_only_hint=False,
                    destructive_hint=True,
                    idempotent_hint=False,
                    open_world_hint=True,
                ),
            },
        )
    if delegate_status is not None:
        specs["delegate_status"] = (
            delegate_status,
            {
                "name": "delegate_status",
                "title": "Inspect Swarm Worker Status",
                "description": (
                    "Return a non-blocking snapshot of background workers (`state`, `session_id`, `directory`, "
                    "`isolation`, `latest_breadcrumb`, `elapsed_s`, `pending_interaction`, `result`), optionally "
                    "filtered by `worker_ids`, `mode`, or `directory`."
                ),
                "annotations": ToolAnnotations(
                    read_only_hint=True,
                    destructive_hint=False,
                    idempotent_hint=True,
                    open_world_hint=False,
                ),
            },
        )
    if delegate_await is not None:
        specs["delegate_await"] = (
            delegate_await,
            {
                "name": "delegate_await",
                "title": "Await Swarm Workers",
                "description": (
                    "Block until the listed background workers satisfy `mode='any'` or `mode='all'` (default), or "
                    "`timeout_s` (default 600s) elapses, emitting ~30s progress heartbeats. Any worker entering "
                    "`needs_input` satisfies the wait immediately in both modes so you can answer via "
                    "`opencode_reply_interaction`."
                ),
                "annotations": ToolAnnotations(
                    read_only_hint=True,
                    destructive_hint=False,
                    idempotent_hint=True,
                    open_world_hint=False,
                ),
            },
        )
    if delegate_abort is not None:
        specs["delegate_abort"] = (
            delegate_abort,
            {
                "name": "delegate_abort",
                "title": "Abort Background OpenCode Worker",
                "description": (
                    "Cancel a background worker by `worker_id`, abort its OpenCode session, and release its file "
                    "lease and daemon references. Safe to call on an already-finished worker (`aborted=false`)."
                ),
                "annotations": ToolAnnotations(
                    read_only_hint=False,
                    destructive_hint=True,
                    idempotent_hint=True,
                    open_world_hint=True,
                ),
            },
        )
    return specs


def main(argv: Sequence[str] | None = None) -> None:
    """Run the MCP server over stdio, or dispatch CLI control subcommands."""
    args = list(sys.argv[1:] if argv is None else argv)
    if args and args[0] in {"status", "enable", "disable"}:
        from . import cli

        rc = cli.main(args)
        if rc:
            raise SystemExit(rc)
        return
    if args and args[0] == "serve":
        args = args[1:]
    if args:
        print(
            "[agy-opencode-mcp] usage: agy-opencode-mcp [serve|status|enable|disable]",
            file=sys.stderr,
        )
        raise SystemExit(2)
    try:
        server = create_server()
        server.run("stdio")
    except KeyboardInterrupt:
        pass
    except Exception as exc:
        print(f"[agy-opencode-mcp] fatal error: {exc}", file=sys.stderr)
        raise SystemExit(1) from exc


if __name__ == "__main__":
    main()
