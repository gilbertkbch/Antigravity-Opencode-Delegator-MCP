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
)
from .contract.validate import ValidationError
from .daemon.http_client import OpenCodeClient, OpenCodeHTTPError
from .daemon.manager import DaemonManager, DaemonStartupError
from .state import read_delegator_enabled, state_file_signature
from .stream.interactions import make_mcp_interaction_handler
from .tools.delegation import DelegationService, ProgressCallback

logger = logging.getLogger(__name__)

DELEGATION_TOOL_NAMES: tuple[str, ...] = (
    "delegate_build",
    "delegate_discover",
    "opencode_list_models",
    "opencode_reply_interaction",
)
STATE_WATCH_INTERVAL_S = 0.1
_ORIGINAL_STDIO_SERVER = stdio_server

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
    "On `scope_violation`, `verification_failed`, or `failed`, STOP automated retries and surface the JSON result "
    "and `artifact_path` to the user. On `partial` (soft-deadline wrap-up), continue the report's unchecked items "
    "in a fresh session instead of resending the same order."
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
        try:
            self._sessions[self._key(session)] = session
        except Exception:
            return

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
        self._toggle_lock = asyncio.Lock()
        self._state_watcher_task: asyncio.Task[None] | None = None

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
    daemon: DaemonManager
    client: OpenCodeClient
    service: DelegationService


def create_server(config: ServerConfig | None = None) -> MCPServer:
    """Create and configure the `agy-opencode-delegation-mcp` MCP server."""
    cfg = config or ServerConfig.from_env()
    daemon = DaemonManager(cfg)
    client = OpenCodeClient(daemon)
    service = DelegationService(cfg, daemon, client)
    state_file = cfg.state_file
    initial_enabled = read_delegator_enabled(state_file)
    initial_state_signature = state_file_signature(state_file)

    sessions = _SessionRegistry()

    def capture_session(ctx: Any | None) -> Any | None:
        session = _session_from_ctx(ctx)
        if session is not None:
            sessions.remember(session)
        return session

    @asynccontextmanager
    async def lifespan(_server: MCPServer) -> AsyncIterator[AppState]:
        watcher_task = asyncio.create_task(_watch_state_file(initial_state_signature))
        mcp._state_watcher_task = watcher_task
        try:
            yield AppState(config=cfg, daemon=daemon, client=client, service=service)
        finally:
            watcher_task.cancel()
            try:
                await watcher_task
            except asyncio.CancelledError:
                pass
            except Exception:
                logger.debug("delegator state watcher stopped with error", exc_info=True)
            finally:
                if mcp._state_watcher_task is watcher_task:
                    mcp._state_watcher_task = None
                await client.close()
                await daemon.stop()

    mcp = DelegationMCPServer(
        name="agy-opencode-delegation-mcp",
        title="AGY OpenCode Delegation",
        instructions=SERVER_INSTRUCTIONS,
        lifespan=lifespan,
    )
    mcp.delegator_enabled = initial_enabled
    mcp.state_file = state_file
    mcp._active_sessions = sessions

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
        action: Literal["status", "restart", "abort", "enable", "disable"] = "status",
        session_id: str | None = None,
        directory: str | None = None,
        ctx: Context | None = None,
    ) -> CallToolResult:
        try:
            session = capture_session(ctx)
            async with mcp._toggle_lock:
                res: ServerControlResult = await service.server_control(
                    action,
                    session_id=session_id,
                    directory=directory,
                )
                if action in {"enable", "disable"}:
                    await _apply_enabled_locked(
                        action == "enable",
                        session=session,
                        force_notify=True,
                    )
                elif action == "status" and res.delegator_enabled != mcp.delegator_enabled:
                    await _apply_enabled_locked(res.delegator_enabled, session=session)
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
            on_progress=_progress_callback(ctx),
            on_interaction=make_mcp_interaction_handler(ctx),
        )
        return _tool_result(payload, is_error=is_err)

    specs = _delegation_tool_specs_from_callables(
        delegate_build=delegate_build,
        delegate_discover=delegate_discover,
        opencode_list_models=opencode_list_models,
        opencode_reply_interaction=opencode_reply_interaction,
    )
    control_spec = (
        opencode_server_control,
        {
            "name": "opencode_server_control",
            "title": "Control OpenCode Daemon",
            "description": (
                "Inspect daemon health/status ('status'), force a restart ('restart'), abort a turn ('abort'), "
                "or turn delegation tools on/off ('enable'/'disable')."
            ),
            "annotations": ToolAnnotations(
                read_only_hint=False,
                destructive_hint=False,
                idempotent_hint=True,
                open_world_hint=False,
            ),
        },
    )

    async def _sync_tools(enabled: bool) -> None:
        current = {tool.name for tool in await mcp.list_tools()}
        if enabled:
            for name in DELEGATION_TOOL_NAMES:
                if name not in current:
                    fn, kwargs = specs[name]
                    mcp.add_tool(fn, **kwargs)
        else:
            for name in DELEGATION_TOOL_NAMES:
                if name in current:
                    try:
                        mcp.remove_tool(name)
                    except ToolError:
                        pass
        mcp.delegator_enabled = enabled

    async def _apply_enabled_locked(
        enabled: bool,
        *,
        session: Any | None = None,
        force_notify: bool = False,
        stop_daemon: bool = False,
    ) -> None:
        changed = mcp.delegator_enabled != enabled
        if stop_daemon and not enabled:
            await daemon.stop()
        await _sync_tools(enabled)
        if force_notify or changed:
            await sessions.notify_tools_changed(session)

    async def _watch_state_file(last_signature: tuple[int, int, int] | None) -> None:
        while True:
            await asyncio.sleep(STATE_WATCH_INTERVAL_S)
            signature = state_file_signature(state_file)
            if signature == last_signature:
                continue
            last_signature = signature
            enabled = read_delegator_enabled(state_file)
            async with mcp._toggle_lock:
                if enabled == mcp.delegator_enabled:
                    continue
                await _apply_enabled_locked(
                    enabled,
                    force_notify=True,
                    stop_daemon=not enabled,
                )

    # Register in the historical order so existing tool listings stay stable.
    if initial_enabled:
        for name in ("delegate_build", "delegate_discover", "opencode_list_models"):
            fn, kwargs = specs[name]
            mcp.add_tool(fn, **kwargs)
    control_fn, control_kwargs = control_spec
    mcp.add_tool(control_fn, **control_kwargs)
    if initial_enabled:
        fn, kwargs = specs["opencode_reply_interaction"]
        mcp.add_tool(fn, **kwargs)

    return mcp


def _delegation_tool_specs_from_callables(
    *,
    delegate_build: Callable[..., Any],
    delegate_discover: Callable[..., Any],
    opencode_list_models: Callable[..., Any],
    opencode_reply_interaction: Callable[..., Any],
) -> dict[str, tuple[Callable[..., Any], dict[str, Any]]]:
    """Build the exact metadata for the four toggleable delegation tools."""
    return {
        "delegate_build": (
            delegate_build,
            {
                "name": "delegate_build",
                "title": "Delegate Scoped Build/Fix/Refactor Work Order",
                "description": (
                    "Execute a scoped work order in a persistent OpenCode session with pre/post git Scope Guard, "
                    "live streaming Token Guard, independent verification, and automatic markdown archival. "
                    "Pass `session_id` to continue an existing OpenCode session (scope is re-authorized every turn)."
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
                    "surfaced via `status: 'needs_input'`, then resume streaming, Scope Guard, verification, and archival."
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
