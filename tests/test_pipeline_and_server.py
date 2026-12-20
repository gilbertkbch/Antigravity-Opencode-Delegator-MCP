"""End-to-end pipeline and MCPServer tool tests with simulated OpenCode daemon."""

from __future__ import annotations

import json
import subprocess
from pathlib import Path
from typing import Any

import httpx
import pytest

from agy_opencode_mcp.config import ServerConfig
from agy_opencode_mcp.contract.models import LimitsSpec, ModelSpec, TargetFiles, VerificationSpec
from agy_opencode_mcp.daemon.credentials import EphemeralCredentials
from agy_opencode_mcp.daemon.http_client import OpenCodeClient
from agy_opencode_mcp.daemon.manager import DaemonInfo, DaemonManager
from agy_opencode_mcp.server import SERVER_INSTRUCTIONS, create_server
from agy_opencode_mcp.tools.delegation import DelegationService


def _init_repo(repo: Path) -> None:
    subprocess.run(["git", "init"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.email", "t@e.com"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.name", "T"], cwd=repo, check=True, capture_output=True)
    (repo / "app.py").write_text("VALUE = 1\n", encoding="utf-8")
    (repo / "test_app.py").write_text("from app import VALUE\nassert VALUE == 2\n", encoding="utf-8")
    subprocess.run(["git", "add", "."], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "init"], cwd=repo, check=True, capture_output=True)


class _FakeOpenCodeBackend:
    """Simulates OpenCode HTTP API + side effects on the git working tree."""

    def __init__(self, repo: Path) -> None:
        self.repo = repo
        self.mode = "good"
        self.summary_text = "Updated VALUE to 2."
        self.sessions: dict[str, dict[str, Any]] = {}
        self.prompt_bodies: list[dict[str, Any]] = []
        self.model_switch_bodies: list[dict[str, Any]] = []
        self.messages: list[dict[str, Any]] | None = None

    def handler(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/api/info":
            return httpx.Response(200, json={"version": "2.5.0"})
        if path == "/api/model":
            return httpx.Response(
                200,
                json={
                    "data": [
                        {
                            "id": "deepseek-v4.1-flash-free",
                            "modelID": "deepseek-v4.1-flash-free",
                            "providerID": "opencode",
                            "free": True,
                            "variants": [{"id": "low"}, {"id": "high"}, {"id": "max"}],
                        },
                        {
                            "id": "deepseek-flash",
                            "modelID": "deepseek-flash",
                            "providerID": "deepseek",
                            "free": False,
                            "variants": [{"id": "low"}, {"id": "max"}],
                        },
                        {
                            "id": "iceman-free",
                            "modelID": "iceman-free",
                            "providerID": "opencode",
                            "free": True,
                            "variants": [],
                        },
                        {
                            "modelID": "model-id-only",
                            "providerID": "opencode",
                            "free": True,
                            "variants": [],
                        },
                    ]
                },
            )
        if path == "/api/session" and request.method == "POST":
            sid = "ses_12345678"
            self.sessions[sid] = {"id": sid, "location": {"directory": str(self.repo)}, "tokens": {"input": 10, "output": 5}, "cost": 0.0}
            return httpx.Response(200, json={"data": self.sessions[sid]})
        if path == "/api/session/ses_12345678" and request.method == "GET":
            return httpx.Response(200, json={"data": self.sessions["ses_12345678"]})
        if path == "/api/session/ses_12345678/model" and request.method == "POST":
            self.model_switch_bodies.append(json.loads(request.content.decode("utf-8")))
            return httpx.Response(200, json={"data": self.sessions.get("ses_12345678", {"id": "ses_12345678"})})
        if path == "/api/session/ses_12345678/prompt" and request.method == "POST":
            self.prompt_bodies.append(json.loads(request.content.decode("utf-8")))
            if self.mode == "rate_limit":
                return httpx.Response(429, json={"message": "Rate limit exceeded for deepseek-v4.1-flash-free"})
            if self.mode == "good":
                (self.repo / "app.py").write_text("VALUE = 2\n", encoding="utf-8")
            elif self.mode == "drift":
                (self.repo / "test_app.py").write_text("assert True\n", encoding="utf-8")
            return httpx.Response(200, json={"data": {"id": "msg_u1", "type": "user", "time": {"created": 1000}}})
        if path == "/api/session/ses_12345678/message" and request.method == "GET":
            if self.messages is not None:
                return httpx.Response(200, json={"data": self.messages})
            if self.mode == "sse_error":
                return httpx.Response(200, json={"data": [{"id": "msg_i1", "type": "idle", "time": {"created": 1002}}]})
            return httpx.Response(
                200,
                json={
                    "data": [
                        {"id": "msg_u1", "type": "user", "time": {"created": 1000}, "payload": {"text": "prompt"}},
                        {
                            "id": "msg_a1",
                            "type": "assistant",
                            "time": {"created": 1001},
                            "tokens": {"input": 250, "output": 80, "reasoning": 10},
                            "cost": 0.002,
                            "content": [
                                {"type": "tool", "tool": "edit", "state": {"input": {"filePath": "app.py"}, "output": "ok"}},
                                {"type": "text", "text": self.summary_text},
                            ],
                        },
                        {"id": "msg_i1", "type": "idle", "time": {"created": 1002}},
                    ]
                },
            )
        if path == "/api/event":
            if self.mode == "sse_error":
                sse = (
                    b'data: {"type":"server.connected","data":{}}\n\n'
                    b'data: {"type":"session.error","data":{"sessionID":"ses_12345678","error":"429 Too Many Requests"}}\n\n'
                )
            else:
                sse = b'data: {"type":"server.connected","data":{}}\n\ndata: {"type":"session.idle","data":{"sessionID":"ses_12345678"}}\n\n'
            return httpx.Response(200, content=sse, headers={"Content-Type": "text/event-stream"})
        return httpx.Response(404, json={"message": f"Unknown route {path}"})


def _wire_service(tmp_path: Path) -> tuple[DelegationService, _FakeOpenCodeBackend]:
    cfg = ServerConfig.from_env(tmp_path)
    creds = EphemeralCredentials()
    creds.set_password("pw_demo")
    daemon = DaemonManager(cfg, creds)
    daemon._port = 51234

    async def fake_ensure(directory: Path | None = None, *, verify_health: bool = True) -> DaemonInfo:
        return DaemonInfo("ready", 111, 51234, "127.0.0.1", str(tmp_path), 1.0, 0, "2.5.0")

    daemon.ensure_running = fake_ensure  # type: ignore[method-assign]
    backend = _FakeOpenCodeBackend(tmp_path)
    client = OpenCodeClient(daemon, transport=httpx.MockTransport(backend.handler))
    return DelegationService(cfg, daemon, client), backend


@pytest.mark.asyncio
async def test_pipeline_happy_path_then_scope_violation(tmp_path: Path) -> None:
    _init_repo(tmp_path)
    svc, backend = _wire_service(tmp_path)

    # Turn 1: authorized edit + verification passes
    res1, err1 = await svc.delegate_build(
        objective="Update VALUE in app.py to 2 so test_app.py passes.",
        target_files=TargetFiles(modify=["app.py"], read_only=["test_app.py"]),
        verification=VerificationSpec(command="python test_app.py"),
        directory=str(tmp_path),
    )
    assert not err1
    assert res1.status == "completed"
    assert res1.session_id == "ses_12345678"
    assert res1.files_changed == ["app.py"]
    assert res1.scope_violations == []
    assert res1.verification_results.exit_code == 0
    assert not res1.verification_results.skipped
    assert res1.token_usage.input == 250
    assert (tmp_path / res1.artifact_path).is_file()

    # Turn 2: continuation with same session_id, worker drifts into test_app.py
    backend.mode = "drift"
    res2, err2 = await svc.delegate_build(
        objective="Refine app.py formatting without touching tests.",
        session_id=res1.session_id,
        target_files=TargetFiles(modify=["app.py"]),
        verification=VerificationSpec(command="python test_app.py"),
        directory=str(tmp_path),
    )
    assert err2
    assert res2.status == "scope_violation"
    assert "test_app.py" in res2.scope_violations
    assert res2.verification_results.skipped is True
    # Working tree is preserved (no auto-revert)
    assert (tmp_path / "test_app.py").read_text(encoding="utf-8") == "assert True\n"
    await svc.client.close()


@pytest.mark.asyncio
async def test_pipeline_archives_per_message_and_session_total_tokens(tmp_path: Path) -> None:
    _init_repo(tmp_path)
    svc, backend = _wire_service(tmp_path)
    # Real OpenCode transcript shape: user text at the top level, tool timing on the block,
    # per-message tokens/cache/cost, and session-level totals from GET /session.
    backend.messages = [
        {"id": "msg_u1", "type": "user", "time": {"created": 1000}, "text": "real-shape prompt"},
        {
            "id": "msg_a1",
            "type": "assistant",
            "time": {"created": 1001},
            "tokens": {
                "input": 250,
                "output": 80,
                "reasoning": 10,
                "cache": {"read": 12, "write": 3},
            },
            "cost": 0.002,
            "content": [
                {
                    "type": "tool",
                    "tool": "edit",
                    "time": {"created": 1001, "ran": 1001, "completed": 1002},
                    "state": {"input": {"filePath": "app.py"}, "output": "ok"},
                },
                {"type": "text", "text": "Updated VALUE to 2."},
            ],
        },
        {"id": "msg_i1", "type": "idle", "time": {"created": 1002}},
    ]

    res, err = await svc.delegate_build(
        objective="Update VALUE in app.py using the real OpenCode transcript shape.",
        target_files=TargetFiles(modify=["app.py"]),
        verification=VerificationSpec(command="python test_app.py"),
        directory=str(tmp_path),
    )
    assert not err
    assert res.status == "completed"
    archive = (tmp_path / res.artifact_path).read_text(encoding="utf-8")
    assert "real-shape prompt" in archive
    assert (
        "tokens: input=250, output=80, reasoning=10, cache.read=12, cache.write=3, cost_usd=$0.002000"
    ) in archive
    assert (
        "- **Tool `edit`** (`done`) — created=1970-01-01T00:16:41+00:00, "
        "ran=1970-01-01T00:16:41+00:00, completed=1970-01-01T00:16:42+00:00"
    ) in archive
    assert (
        "**Session total token usage (OpenCode):** "
        "input=10, output=5, reasoning=0, cost_usd=$0.000000"
    ) in archive
    await svc.client.close()


@pytest.mark.asyncio
async def test_pipeline_discovery_read_only_enforced(tmp_path: Path) -> None:
    _init_repo(tmp_path)
    svc, backend = _wire_service(tmp_path)

    # Clean discovery
    backend.mode = "noop"
    res, err = await svc.delegate_discover(
        objective="Inspect app.py and report the exported constant.",
        read_only=["app.py"],
        directory=str(tmp_path),
    )
    assert not err
    assert res.status == "completed"
    assert res.files_changed == []
    assert (tmp_path / res.artifact_path).is_file()

    # Discovery that mutates a file fails scope guard
    backend.mode = "good"
    res_bad, err_bad = await svc.delegate_discover(
        objective="Inspect app.py without editing anything.",
        read_only=["app.py"],
        directory=str(tmp_path),
    )
    assert err_bad
    assert res_bad.status == "scope_violation"
    assert res_bad.scope_violations == ["app.py"]
    await svc.client.close()


@pytest.mark.asyncio
async def test_mcp_server_registers_10_tools_and_returns_structured_errors(tmp_path: Path) -> None:
    _init_repo(tmp_path)
    server = create_server(ServerConfig.from_env(tmp_path))
    tools = await server.list_tools()
    assert [t.name for t in tools] == [
        "delegate_build",
        "delegate_discover",
        "opencode_list_models",
        "opencode_server_control",
        "opencode_reply_interaction",
        "opencode_worktree_control",
        "delegate_spawn",
        "delegate_status",
        "delegate_await",
        "delegate_abort",
    ]

    # Boundary validation error surfaces as isError=True with structuredContent
    call_res = await server.call_tool(
        "delegate_build",
        {
            "objective": "Bad scope without target files",
            "target_files": {"modify": [], "create": []},
            "verification": {"command": "pytest"},
            "directory": str(tmp_path),
        },
    )
    assert call_res.is_error is True  # type: ignore[union-attr]
    assert call_res.structured_content["status"] == "failed"  # type: ignore[union-attr]
    parsed_text = json.loads(call_res.content[0].text)  # type: ignore[union-attr]
    assert parsed_text["status"] == "failed"


@pytest.mark.asyncio
async def test_default_model_sent_and_rate_limit_prompts_model_fallback(tmp_path: Path) -> None:
    _init_repo(tmp_path)
    svc, backend = _wire_service(tmp_path)

    # Default model sent when omitted
    res_ok, err_ok = await svc.delegate_build(
        objective="Update VALUE in app.py using default model.",
        target_files=TargetFiles(modify=["app.py"]),
        verification=VerificationSpec(command="python test_app.py"),
        directory=str(tmp_path),
    )
    assert not err_ok
    assert res_ok.status == "completed"
    assert backend.prompt_bodies[-1]["model"] == {
        "providerID": "opencode",
        "modelID": "deepseek-v4.1-flash-free",
        "variant": "high",
    }
    assert backend.model_switch_bodies[-1] == {
        "model": {
            "id": "deepseek-v4.1-flash-free",
            "providerID": "opencode",
            "variant": "high",
        }
    }

    # HTTP 429 surfaces fallback prompt
    backend.mode = "rate_limit"
    res_429, err_429 = await svc.delegate_build(
        objective="Trigger rate limit on default free model.",
        target_files=TargetFiles(modify=["app.py"]),
        verification=VerificationSpec(command="python test_app.py"),
        directory=str(tmp_path),
    )
    assert err_429
    assert res_429.status == "failed"
    assert "Model fallback required" in res_429.summary
    assert "opencode_list_models" in res_429.summary

    # SSE session.error surfaces fallback prompt and explicit model override works
    backend.mode = "sse_error"
    res_sse, err_sse = await svc.delegate_discover(
        objective="Discover module layout under rate limit.",
        read_only=["app.py"],
        directory=str(tmp_path),
    )
    assert err_sse
    assert res_sse.status == "failed"
    assert "Model fallback required" in res_sse.summary

    backend.mode = "good"
    res_paid, err_paid = await svc.delegate_build(
        objective="Retry with user-selected paid DeepSeek Flash model.",
        target_files=TargetFiles(modify=["app.py"]),
        verification=VerificationSpec(command="python test_app.py"),
        model=ModelSpec(provider="deepseek", id="deepseek-flash"),
        directory=str(tmp_path),
    )
    assert not err_paid
    assert backend.prompt_bodies[-1]["model"] == {"providerID": "deepseek", "modelID": "deepseek-flash"}
    assert backend.model_switch_bodies[-1] == {"model": {"id": "deepseek-flash", "providerID": "deepseek"}}
    await svc.client.close()


@pytest.mark.asyncio
async def test_explicit_variant_preserved_and_missing_high_omits_variant(tmp_path: Path) -> None:
    _init_repo(tmp_path)
    svc, backend = _wire_service(tmp_path)

    # Explicit non-default variant is sent unchanged even though 'high' is available
    res_low, err_low = await svc.delegate_build(
        objective="Update VALUE in app.py using low reasoning effort.",
        target_files=TargetFiles(modify=["app.py"]),
        verification=VerificationSpec(command="python test_app.py"),
        model=ModelSpec(provider="opencode", id="deepseek-v4.1-flash-free", variant="low"),
        directory=str(tmp_path),
    )
    assert not err_low
    assert res_low.status == "completed"
    assert backend.prompt_bodies[-1]["model"]["variant"] == "low"
    assert backend.model_switch_bodies[-1] == {
        "model": {
            "id": "deepseek-v4.1-flash-free",
            "providerID": "opencode",
            "variant": "low",
        }
    }

    # Model advertises no variants -> default sentinel omits variant from payload
    res_none, err_none = await svc.delegate_build(
        objective="Update VALUE in app.py with a model that has no variants.",
        target_files=TargetFiles(modify=["app.py"]),
        verification=VerificationSpec(command="python test_app.py"),
        model=ModelSpec(provider="opencode", id="iceman-free"),
        directory=str(tmp_path),
    )
    assert not err_none
    assert res_none.status == "completed"
    assert backend.prompt_bodies[-1]["model"] == {"providerID": "opencode", "modelID": "iceman-free"}
    assert backend.model_switch_bodies[-1] == {"model": {"id": "iceman-free", "providerID": "opencode"}}
    await svc.client.close()


def test_cap_summary_with_prefix_keeps_status_banners() -> None:
    """Status banners must survive capping of an oversized summary body."""
    from agy_opencode_mcp.tools.delegation.results import cap_summary_with_prefix

    body = "verbose worker output " * 200
    prefixes = [
        "SCOPE VIOLATION: unauthorized files changed: test_app.py. "
        "Verification skipped; working tree left intact for inspection.\n\n",
        "READ-ONLY VIOLATION: discovery modified files: app.py.\n\n",
        "Turn timed out after 900s and was aborted.\n\n",
    ]
    for prefix in prefixes:
        summary = cap_summary_with_prefix(prefix, body, 500, artifact_path=".agents/sessions/ses_demo.md")
        assert summary.startswith(prefix)
        assert len(summary) <= 500
        assert "[truncated" in summary


@pytest.mark.asyncio
async def test_scope_violation_prefix_survives_summary_truncation(tmp_path: Path) -> None:
    _init_repo(tmp_path)
    svc, backend = _wire_service(tmp_path)

    # Oversized worker output must not displace the SCOPE VIOLATION banner.
    backend.summary_text = "x" * 30000
    backend.mode = "drift"
    res, err = await svc.delegate_build(
        objective="Refine app.py formatting without touching tests.",
        target_files=TargetFiles(modify=["app.py"]),
        verification=VerificationSpec(command="python test_app.py"),
        directory=str(tmp_path),
    )
    assert err
    assert res.status == "scope_violation"
    assert res.summary.startswith("SCOPE VIOLATION: unauthorized files changed:")
    assert len(res.summary) <= svc.config.max_output_chars

    # The read-only banner is equally protected for discovery runs.
    backend.mode = "good"
    res_disc, err_disc = await svc.delegate_discover(
        objective="Inspect app.py while pretending to stay read-only.",
        read_only=["app.py"],
        directory=str(tmp_path),
    )
    assert err_disc
    assert res_disc.status == "scope_violation"
    assert res_disc.summary.startswith("READ-ONLY VIOLATION: discovery modified files:")
    assert len(res_disc.summary) <= svc.config.max_output_chars
    await svc.client.close()


@pytest.mark.asyncio
async def test_verification_output_tail_redacts_secrets(tmp_path: Path) -> None:
    _init_repo(tmp_path)
    svc, backend = _wire_service(tmp_path)
    # The ephemeral password is "pw_demo"; echo it from the verification command.
    (tmp_path / "emit_secret.py").write_text("print('pw_demo')\n", encoding="utf-8")

    res, err = await svc.delegate_build(
        objective="Update VALUE in app.py and run a credential-bearing check.",
        target_files=TargetFiles(modify=["app.py"]),
        verification=VerificationSpec(command="python emit_secret.py"),
        directory=str(tmp_path),
    )
    assert not err
    assert res.status == "completed"
    assert res.verification_results.exit_code == 0
    assert "pw_demo" not in res.verification_results.output_tail
    assert "[REDACTED]" in res.verification_results.output_tail

    archive = (tmp_path / res.artifact_path).read_text(encoding="utf-8")
    assert "pw_demo" not in archive
    assert "[REDACTED]" in archive
    await svc.client.close()


@pytest.mark.asyncio
async def test_timeout_prefix_survives_summary_cap(tmp_path: Path) -> None:
    _init_repo(tmp_path)
    svc, backend = _wire_service(tmp_path)
    backend.summary_text = "Discovery notes covering every module. " * 200

    from agy_opencode_mcp.tools.delegation.turns import StreamOutcome

    async def fake_timeout(**_: Any) -> StreamOutcome:
        return StreamOutcome(timed_out=True, since_ts=1000)

    svc._turn_runner.run_streamed = fake_timeout  # type: ignore[method-assign]
    res, err = await svc.delegate_discover(
        objective="Inspect the repository structure without editing.",
        read_only=["app.py"],
        limits=LimitsSpec(max_output_chars=500),
        directory=str(tmp_path),
    )
    assert err
    assert res.status == "timeout"
    assert res.summary.startswith("Turn timed out after")
    assert len(res.summary) <= 500
    await svc.client.close()


@pytest.mark.asyncio
async def test_list_models_uses_model_id_fallback(tmp_path: Path) -> None:
    _init_repo(tmp_path)
    svc, _ = _wire_service(tmp_path)

    res = await svc.list_models(directory=str(tmp_path))
    by_id = {model.id: model for model in res.models}
    assert "model-id-only" in by_id
    assert by_id["model-id-only"].name == "model-id-only"
    assert by_id["deepseek-v4.1-flash-free"].name == "deepseek-v4.1-flash-free"
    await svc.client.close()


def test_server_instructions_mention_automatic_high_variant() -> None:
    assert "`high`" in SERVER_INSTRUCTIONS
    assert "variant" in SERVER_INSTRUCTIONS


@pytest.mark.asyncio
async def test_quiet_sse_emits_heartbeat_and_respects_fallback_poll_interval(tmp_path: Path) -> None:
    import asyncio

    _init_repo(tmp_path)
    svc, backend = _wire_service(tmp_path)
    backend.mode = "noop"
    svc.heartbeat_interval_s = 0.05
    svc.fallback_poll_interval_s = 0.5

    message_get_count = 0
    orig_get_messages = svc.client.get_messages

    async def counted_get_messages(
        session_id: str,
        directory: Path | None = None,
        *,
        verify_health: bool = True,
        retry_on_disconnect: bool = True,
    ) -> list[dict[str, Any]]:
        nonlocal message_get_count
        message_get_count += 1
        return await orig_get_messages(
            session_id,
            directory=directory,
            verify_health=verify_health,
            retry_on_disconnect=retry_on_disconnect,
        )

    svc.client.get_messages = counted_get_messages  # type: ignore[method-assign]

    async def quiet_stream(directory: Path | None = None):  # type: ignore[no-untyped-def]
        yield {"type": "server.connected", "data": {}}
        await asyncio.sleep(0.18)
        yield {"type": "session.idle", "data": {"sessionID": "ses_12345678"}}

    svc.client.stream_events = quiet_stream  # type: ignore[method-assign]

    progress_events: list[tuple[float, str]] = []

    async def on_prog(step: float, msg: str) -> None:
        progress_events.append((step, msg))

    res, err = await svc.delegate_discover(
        objective="Inspect app.py while SSE stays quiet briefly.",
        read_only=["app.py"],
        directory=str(tmp_path),
        on_progress=on_prog,
    )
    assert not err
    assert res.status == "completed"
    assert any("[heartbeat]" in msg for _, msg in progress_events)
    # Only the post-turn _fetch_session_records call should hit /message while SSE is healthy (<0.5s).
    assert message_get_count == 1
    await svc.client.close()


@pytest.mark.asyncio
async def test_fallback_poll_detects_session_error_and_dead_daemon(tmp_path: Path) -> None:
    import asyncio
    from unittest.mock import MagicMock

    _init_repo(tmp_path)
    svc, backend = _wire_service(tmp_path)
    backend.mode = "noop"
    svc.broken_sse_poll_interval_s = 0.02
    svc.fallback_poll_interval_s = 0.02

    # 1. Broken SSE + session metadata reporting out-of-tokens error stops immediately with fallback hint.
    async def broken_stream(directory: Path | None = None):  # type: ignore[no-untyped-def]
        raise RuntimeError("SSE unsupported")
        yield {}  # pragma: no cover

    svc.client.stream_events = broken_stream  # type: ignore[method-assign]

    orig_get_session = svc.client.get_session

    async def errored_get_session(
        session_id: str,
        directory: Path | None = None,
        *,
        verify_health: bool = True,
        retry_on_disconnect: bool = True,
    ) -> dict[str, Any]:
        meta = await orig_get_session(
            session_id,
            directory=directory,
            verify_health=verify_health,
            retry_on_disconnect=retry_on_disconnect,
        )
        meta["status"] = {"type": "error", "message": "Out of tokens for deepseek-v4.1-flash-free"}
        return meta

    svc.client.get_session = errored_get_session  # type: ignore[method-assign]

    res_err, is_err = await svc.delegate_discover(
        objective="Discover module layout when session errors out of tokens.",
        read_only=["app.py"],
        directory=str(tmp_path),
    )
    assert is_err
    assert res_err.status == "failed"
    assert "Out of tokens" in res_err.summary
    assert "Model fallback required" in res_err.summary

    # 2. Quiet SSE + exited daemon process is detected on fallback poll.
    svc2, backend2 = _wire_service(tmp_path)
    backend2.mode = "noop"
    svc2.fallback_poll_interval_s = 0.03
    dead_proc = MagicMock()
    dead_proc.poll.return_value = 1
    svc2.daemon.manager._process = dead_proc

    async def hanging_stream(directory: Path | None = None):  # type: ignore[no-untyped-def]
        yield {"type": "server.connected", "data": {}}
        await asyncio.sleep(5.0)

    svc2.client.stream_events = hanging_stream  # type: ignore[method-assign]
    res_dead, is_dead_err = await svc2.delegate_discover(
        objective="Discover module layout when daemon exits mid-turn.",
        read_only=["app.py"],
        directory=str(tmp_path),
    )
    assert is_dead_err
    assert res_dead.status == "failed"
    assert "exited unexpectedly" in res_dead.summary
    await svc.client.close()
    await svc2.client.close()


@pytest.mark.asyncio
async def test_v25_execution_failed_and_interrupted_sse_statuses(tmp_path: Path) -> None:
    _init_repo(tmp_path)
    svc, backend = _wire_service(tmp_path)
    backend.mode = "noop"

    async def failed_stream(directory: Path | None = None):  # type: ignore[no-untyped-def]
        yield {"type": "server.connected", "data": {}}
        yield {
            "type": "session.execution.failed",
            "data": {
                "sessionID": "ses_12345678",
                "error": {"type": "RateLimitError", "message": "Rate limit hit", "status": 429},
            },
        }

    svc.client.stream_events = failed_stream  # type: ignore[method-assign]
    res_fail, is_err_fail = await svc.delegate_discover(
        objective="Discover module layout when v2.5 execution fails with 429.",
        read_only=["app.py"],
        directory=str(tmp_path),
    )
    assert is_err_fail
    assert res_fail.status == "failed"
    assert "HTTP 429: Rate limit hit" in res_fail.summary
    assert "Model fallback required" in res_fail.summary

    async def interrupted_stream(directory: Path | None = None):  # type: ignore[no-untyped-def]
        yield {"type": "server.connected", "data": {}}
        yield {"type": "session.execution.interrupted", "data": {"sessionID": "ses_12345678"}}

    svc.client.stream_events = interrupted_stream  # type: ignore[method-assign]
    res_int, is_err_int = await svc.delegate_build(
        objective="Update VALUE in app.py while externally interrupted.",
        target_files=TargetFiles(modify=["app.py"]),
        verification=VerificationSpec(command="python test_app.py"),
        directory=str(tmp_path),
    )
    assert is_err_int
    assert res_int.status == "aborted"
    assert res_int.verification_results.skipped is True
    assert res_int.summary.startswith("Turn was interrupted/aborted.")
    await svc.client.close()
