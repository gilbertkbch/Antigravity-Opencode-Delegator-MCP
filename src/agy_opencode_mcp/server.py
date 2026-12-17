"""MCP server definition, tool registration, lifespan, and stdio entrypoint."""

from __future__ import annotations

import json
import sys
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Any, Literal

from mcp.server.mcpserver import Context, MCPServer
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
from .stream.interactions import make_mcp_interaction_handler
from .tools.delegation import DelegationService, ProgressCallback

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

    @asynccontextmanager
    async def lifespan(_server: MCPServer) -> AsyncIterator[AppState]:
        try:
            yield AppState(config=cfg, daemon=daemon, client=client, service=service)
        finally:
            await client.close()
            await daemon.stop()

    mcp = MCPServer(
        name="agy-opencode-delegation-mcp",
        title="AGY OpenCode Delegation",
        instructions=SERVER_INSTRUCTIONS,
        lifespan=lifespan,
    )

    @mcp.tool(
        name="delegate_build",
        title="Delegate Scoped Build/Fix/Refactor Work Order",
        description=(
            "Execute a scoped work order in a persistent OpenCode session with pre/post git Scope Guard, "
            "live streaming Token Guard, independent verification, and automatic markdown archival. "
            "Pass `session_id` to continue an existing OpenCode session (scope is re-authorized every turn)."
        ),
        annotations=ToolAnnotations(
            read_only_hint=False,
            destructive_hint=True,
            idempotent_hint=False,
            open_world_hint=True,
        ),
    )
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

    @mcp.tool(
        name="delegate_discover",
        title="Delegate Read-Only Codebase Discovery",
        description=(
            "Offload read-only codebase exploration into an isolated OpenCode session without polluting "
            "the main context. Post-execution Scope Guard asserts zero working-tree changes."
        ),
        annotations=ToolAnnotations(
            read_only_hint=True,
            destructive_hint=False,
            idempotent_hint=False,
            open_world_hint=True,
        ),
    )
    async def delegate_discover(
        objective: str,
        read_only: list[str] | None = None,
        session_id: str | None = None,
        model: ModelSpec | None = None,
        limits: LimitsSpec | None = None,
        directory: str | None = None,
        ctx: Context | None = None,
    ) -> CallToolResult:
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

    @mcp.tool(
        name="opencode_list_models",
        title="List OpenCode Models",
        description="Enumerate available OpenCode models and providers from the running daemon.",
        annotations=ToolAnnotations(
            read_only_hint=True,
            destructive_hint=False,
            idempotent_hint=True,
            open_world_hint=False,
        ),
    )
    async def opencode_list_models(
        provider: str | None = None,
        directory: str | None = None,
    ) -> CallToolResult:
        try:
            res: ListModelsResult = await service.list_models(provider=provider, directory=directory)
            return _tool_result(res.model_dump(), is_error=False)
        except (DaemonStartupError, OpenCodeHTTPError) as exc:
            return _tool_result({"error": str(exc)}, is_error=True)

    @mcp.tool(
        name="opencode_server_control",
        title="Control OpenCode Daemon",
        description="Inspect daemon health/status ('status'), force a restart ('restart'), or abort a turn ('abort').",
        annotations=ToolAnnotations(
            read_only_hint=False,
            destructive_hint=False,
            idempotent_hint=True,
            open_world_hint=False,
        ),
    )
    async def opencode_server_control(
        action: Literal["status", "restart", "abort"] = "status",
        session_id: str | None = None,
        directory: str | None = None,
    ) -> CallToolResult:
        try:
            res: ServerControlResult = await service.server_control(
                action,
                session_id=session_id,
                directory=directory,
            )
            return _tool_result(res.model_dump(), is_error=False)
        except (ValidationError, DaemonStartupError, OpenCodeHTTPError) as exc:
            return _tool_result({"error": str(exc)}, is_error=True)

    @mcp.tool(
        name="opencode_reply_interaction",
        title="Reply to OpenCode Interaction and Resume Turn",
        description=(
            "Submit a user's reply (or cancellation) to a pending OpenCode permission or form interaction "
            "surfaced via `status: 'needs_input'`, then resume streaming, Scope Guard, verification, and archival."
        ),
        annotations=ToolAnnotations(
            read_only_hint=False,
            destructive_hint=True,
            idempotent_hint=False,
            open_world_hint=True,
        ),
    )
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

    return mcp


def main() -> None:
    """Run the MCP server over stdio."""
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
