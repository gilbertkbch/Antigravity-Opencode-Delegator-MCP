"""Tests for OpenCode interaction parsing, MCP Elicitation, wall-clock pausing, and needs_input resume."""

from __future__ import annotations

import asyncio
import json
import subprocess
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import httpx
import pytest
from mcp.server.elicitation import _validate_rendered_properties
from mcp.types import ClientCapabilities, ElicitationCapability, FormElicitationCapability, UrlElicitationCapability

from agy_opencode_mcp.config import ServerConfig
from agy_opencode_mcp.contract.models import LimitsSpec, TargetFiles, VerificationSpec
from agy_opencode_mcp.daemon.credentials import EphemeralCredentials
from agy_opencode_mcp.daemon.http_client import OpenCodeClient
from agy_opencode_mcp.daemon.manager import DaemonInfo, DaemonManager
from agy_opencode_mcp.stream.interactions import (
    InteractionResolution,
    build_form_elicitation,
    build_permission_elicitation,
    make_mcp_interaction_handler,
    parse_form_interaction,
    parse_permission_interaction,
)
from agy_opencode_mcp.tools.delegation import DelegationService


def _init_repo(repo: Path) -> None:
    subprocess.run(["git", "init"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.email", "t@e.com"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.name", "T"], cwd=repo, check=True, capture_output=True)
    (repo / "app.py").write_text("VALUE = 1\n", encoding="utf-8")
    (repo / "test_app.py").write_text("from app import VALUE\nassert VALUE == 2\n", encoding="utf-8")
    subprocess.run(["git", "add", "."], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "init"], cwd=repo, check=True, capture_output=True)


def test_parse_and_sanitize_permission_and_form() -> None:
    perm = parse_permission_interaction(
        {
            "id": "perm_1",
            "sessionID": "ses_12345678",
            "action": "shell",
            "resources": ["curl -H secret_tok"],
            "message": "Run command with secret_tok",
        },
        extra_secrets=["secret_tok"],
    )
    assert perm is not None
    assert perm.kind == "permission"
    assert "secret_tok" not in perm.title
    assert perm.message is not None and "secret_tok" not in perm.message

    form = parse_form_interaction(
        {
            "form": {
                "id": "frm_1",
                "sessionID": "ses_12345678",
                "title": "Configure secret_tok",
                "fields": [{"key": "env", "type": "string", "title": "Target secret_tok"}],
            }
        },
        extra_secrets=["secret_tok"],
    )
    assert form is not None
    assert form.kind == "form"
    assert form.request_id == "frm_1"
    assert "secret_tok" not in form.title
    assert "secret_tok" not in form.fields[0]["title"]


def test_elicitation_schema_builders_pass_mcp_primitive_validation() -> None:
    perm = parse_permission_interaction(
        {"id": "perm_1", "sessionID": "ses_1", "action": "shell", "resources": ["pytest -q"]}
    )
    assert perm is not None
    msg, perm_schema = build_permission_elicitation(perm)
    assert "shell" in msg
    _validate_rendered_properties(perm_schema)

    form = parse_form_interaction(
        {
            "id": "frm_all",
            "sessionID": "ses_1",
            "title": "Deploy settings",
            "fields": [
                {"key": "hidden_f", "type": "string", "hidden": True},
                {"key": "name", "type": "string", "title": "Name", "required": True, "minLength": 1, "pattern": "^[a-z]+$", "placeholder": "app"},
                {"key": "email", "type": "string", "format": "email"},
                {"key": "env", "type": "string", "options": [{"value": "dev", "label": "Dev"}, {"value": "prod", "label": "Prod"}], "default": "dev"},
                {"key": "retries", "type": "integer", "minimum": 0, "maximum": 5, "default": 2},
                {"key": "ratio", "type": "number", "minimum": "Infinity", "maximum": 1.0, "default": 0.5},
                {"key": "dry_run", "type": "boolean", "default": True},
                {"key": "targets", "type": "multiselect", "options": [{"value": "us", "label": "US"}, {"value": "eu", "label": "EU"}], "minItems": 1},
            ],
        }
    )
    assert form is not None
    mode, title, schema = build_form_elicitation(form)
    assert mode == "form"
    assert title == "Deploy settings"
    assert isinstance(schema, dict)
    assert "hidden_f" not in schema["properties"]
    assert "pattern" not in schema["properties"]["name"]
    assert "placeholder" not in schema["properties"]["name"]
    assert "minimum" not in schema["properties"]["ratio"]
    assert schema["required"] == ["name"]
    _validate_rendered_properties(schema)

    # External URL field -> url mode
    ext_form = parse_form_interaction(
        {
            "id": "frm_ext",
            "sessionID": "ses_1",
            "title": "Sign in",
            "fields": [{"key": "auth", "type": "external", "url": "https://example.com/auth"}],
        }
    )
    assert ext_form is not None
    ext_mode, _, ext_url = build_form_elicitation(ext_form)
    assert ext_mode == "url"
    assert ext_url == "https://example.com/auth"

    # Conditional `when` field downgrades cleanly to unsupported (-> needs_input fallback)
    cond_form = parse_form_interaction(
        {
            "id": "frm_cond",
            "sessionID": "ses_1",
            "title": "Conditional",
            "fields": [{"key": "x", "type": "string", "when": [{"key": "a", "op": "eq", "value": "1"}]}],
        }
    )
    assert cond_form is not None
    assert build_form_elicitation(cond_form)[0] == "unsupported"


@pytest.mark.asyncio
async def test_make_mcp_interaction_handler_form_url_and_fallback() -> None:
    # No capabilities -> None (triggers needs_input)
    ctx_none = SimpleNamespace(client_capabilities=None)
    assert make_mcp_interaction_handler(ctx_none) is None  # type: ignore[arg-type]

    # Form + URL capabilities
    elicit_calls: list[tuple[str, dict[str, Any]]] = []

    class FakeSession:
        async def elicit_form(self, *, message: str, requested_schema: dict[str, Any], related_request_id: Any = None) -> Any:
            elicit_calls.append(("form", {"message": message, "schema": requested_schema}))
            return SimpleNamespace(action="accept", content={"decision": "always", "message": "trusted"})

        async def elicit_url(self, *, message: str, url: str, elicitation_id: str, related_request_id: Any = None) -> Any:
            elicit_calls.append(("url", {"message": message, "url": url, "id": elicitation_id}))
            return SimpleNamespace(action="accept")

    caps = ClientCapabilities(
        elicitation=ElicitationCapability(
            form=FormElicitationCapability(),
            url=UrlElicitationCapability(),
        )
    )
    ctx = SimpleNamespace(
        client_capabilities=caps,
        request_context=SimpleNamespace(session=FakeSession()),
        request_id="req-1",
    )
    handler = make_mcp_interaction_handler(ctx)  # type: ignore[arg-type]
    assert handler is not None

    perm = parse_permission_interaction({"id": "p1", "sessionID": "ses_1", "action": "shell", "resources": ["ls"]})
    assert perm is not None
    res_p = await handler(perm)
    assert res_p.handled and res_p.action == "accept" and res_p.decision == "always" and res_p.message == "trusted"

    ext = parse_form_interaction(
        {"id": "f1", "sessionID": "ses_1", "title": "OAuth", "fields": [{"key": "oauth", "type": "external", "url": "https://example.com"}]}
    )
    assert ext is not None
    res_u = await handler(ext)
    assert res_u.handled and res_u.action == "accept" and res_u.answer == {"oauth": "completed"}
    assert [c[0] for c in elicit_calls] == ["form", "url"]


def _make_interactive_service(tmp_path: Path) -> tuple[DelegationService, dict[str, Any]]:
    cfg = ServerConfig.from_env(tmp_path)
    creds = EphemeralCredentials()
    creds.set_password("pw_demo")
    daemon = DaemonManager(cfg, creds)
    daemon._port = 51234

    async def fake_ensure(directory: Path | None = None, *, verify_health: bool = True) -> DaemonInfo:
        return DaemonInfo("ready", 111, 51234, "127.0.0.1", str(tmp_path), 1.0, 0, "2.5.0")

    daemon.ensure_running = fake_ensure  # type: ignore[method-assign]

    state: dict[str, Any] = {
        "replies": [],
        "pending_perms": [],
        "pending_forms": [],
        "mutate_on_reply": "good",
    }

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        body = json.loads(request.content.decode("utf-8")) if request.content else None
        if path == "/api/info":
            return httpx.Response(200, json={"version": "2.5.0"})
        if path == "/api/model":
            return httpx.Response(200, json={"data": []})
        if path == "/api/session" and request.method == "POST":
            return httpx.Response(200, json={"data": {"id": "ses_12345678", "location": {"directory": str(tmp_path)}}})
        if path == "/api/session/ses_12345678" and request.method == "GET":
            return httpx.Response(200, json={"data": {"id": "ses_12345678", "location": {"directory": str(tmp_path)}}})
        if path == "/api/session/ses_12345678/model" and request.method == "POST":
            return httpx.Response(200, json={"data": {"id": "ses_12345678"}})
        if path == "/api/session/ses_12345678/prompt" and request.method == "POST":
            return httpx.Response(200, json={"data": {"id": "msg_u1", "type": "user", "time": {"created": 1000}}})
        if path == "/api/session/ses_12345678/permission" and request.method == "GET":
            return httpx.Response(200, json={"data": list(state["pending_perms"])})
        if path == "/api/session/ses_12345678/form" and request.method == "GET":
            return httpx.Response(200, json={"data": list(state["pending_forms"])})
        if path.startswith("/api/session/ses_12345678/permission/") and path.endswith("/reply"):
            state["replies"].append(("permission", path, body))
            state["pending_perms"].clear()
            if state["mutate_on_reply"] == "good":
                (tmp_path / "app.py").write_text("VALUE = 2\n", encoding="utf-8")
            elif state["mutate_on_reply"] == "drift":
                (tmp_path / "test_app.py").write_text("assert True\n", encoding="utf-8")
            return httpx.Response(200, json={"ok": True})
        if path.startswith("/api/session/ses_12345678/form/") and path.endswith("/reply"):
            state["replies"].append(("form", path, body))
            state["pending_forms"].clear()
            if state["mutate_on_reply"] == "good":
                (tmp_path / "app.py").write_text("VALUE = 2\n", encoding="utf-8")
            return httpx.Response(200, json={"ok": True})
        if path.startswith("/api/session/ses_12345678/form/") and request.method == "DELETE":
            state["replies"].append(("form_cancel", path, None))
            state["pending_forms"].clear()
            return httpx.Response(204)
        if path == "/api/session/ses_12345678/message" and request.method == "GET":
            return httpx.Response(
                200,
                json={
                    "data": [
                        {"id": "msg_u1", "type": "user", "time": {"created": 1000}, "text": "prompt"},
                        {"id": "msg_a1", "type": "assistant", "time": {"created": 1001}, "content": [{"type": "text", "text": "Done."}]},
                    ]
                },
            )
        return httpx.Response(404, json={"message": f"Unknown {path}"})

    client = OpenCodeClient(daemon, transport=httpx.MockTransport(handler))
    return DelegationService(cfg, daemon, client), state


@pytest.mark.asyncio
async def test_elicitation_pauses_wall_clock_indefinitely_and_completes(tmp_path: Path) -> None:
    _init_repo(tmp_path)
    svc, state = _make_interactive_service(tmp_path)
    reply_seen = asyncio.Event()

    orig_reply_perm = svc.client.reply_permission

    async def tracked_reply_perm(*args: Any, **kwargs: Any) -> Any:
        res = await orig_reply_perm(*args, **kwargs)
        reply_seen.set()
        return res

    svc.client.reply_permission = tracked_reply_perm  # type: ignore[method-assign]

    async def sse_stream(directory: Path | None = None):  # type: ignore[no-untyped-def]
        yield {"type": "server.connected", "data": {}}
        yield {
            "type": "permission.asked",
            "data": {"id": "perm_slow", "sessionID": "ses_12345678", "action": "shell", "resources": ["python test_app.py"]},
        }
        await reply_seen.wait()
        await asyncio.sleep(0.03)
        yield {"type": "session.idle", "data": {"sessionID": "ses_12345678"}}

    svc.client.stream_events = sse_stream  # type: ignore[method-assign]

    async def slow_user_elicit(interaction: Any) -> InteractionResolution:
        # Sleep longer than wall_clock_s (0.15s) to prove wall_clock_s is paused while waiting.
        await asyncio.sleep(0.30)
        return InteractionResolution(handled=True, action="accept", decision="once")

    # Use a tiny wall_clock_s via direct _execute_turn/limits override (bypassing pydantic ge=30 bound).
    limits = LimitsSpec.model_construct(max_output_chars=5000, wall_clock_s=0.15)  # type: ignore[arg-type]
    res, is_err = await svc.delegate_build(
        objective="Update VALUE in app.py after slow permission approval.",
        target_files=TargetFiles(modify=["app.py"]),
        verification=VerificationSpec(command="python test_app.py"),
        limits=limits,
        directory=str(tmp_path),
        on_interaction=slow_user_elicit,
    )
    assert not is_err
    assert res.status == "completed"
    assert state["replies"] == [
        ("permission", "/api/session/ses_12345678/permission/perm_slow/reply", {"decision": "once"})
    ]
    await svc.client.close()


@pytest.mark.asyncio
async def test_needs_input_fallback_and_reply_interaction_preserves_scope_guard(tmp_path: Path) -> None:
    _init_repo(tmp_path)
    svc, state = _make_interactive_service(tmp_path)

    # Turn 1: form.created with no elicitation handler -> pauses with needs_input
    async def sse_turn1(directory: Path | None = None):  # type: ignore[no-untyped-def]
        yield {"type": "server.connected", "data": {}}
        yield {
            "type": "form.created",
            "data": {
                "form": {
                    "id": "frm_confirm",
                    "sessionID": "ses_12345678",
                    "title": "Confirm value",
                    "fields": [{"key": "val", "type": "string", "required": True}],
                }
            },
        }
        await asyncio.sleep(5.0)

    svc.client.stream_events = sse_turn1  # type: ignore[method-assign]
    res_pause, is_err_pause = await svc.delegate_build(
        objective="Update VALUE in app.py after form confirmation.",
        target_files=TargetFiles(modify=["app.py"]),
        verification=VerificationSpec(command="python test_app.py"),
        directory=str(tmp_path),
        on_interaction=None,
    )
    assert not is_err_pause
    assert res_pause.status == "needs_input"
    assert res_pause.pending_interaction is not None
    assert res_pause.pending_interaction.kind == "form"
    assert res_pause.pending_interaction.request_id == "frm_confirm"
    # Paused turns hold a daemon reference so idle eviction cannot kill the daemon.
    assert svc.daemon.manager.paused_turns == 1
    assert svc.daemon.manager.active_turns == 0

    # Resume via reply_interaction -> completes and passes Scope Guard + verification
    async def sse_resume(directory: Path | None = None):  # type: ignore[no-untyped-def]
        yield {"type": "server.connected", "data": {}}
        yield {"type": "session.idle", "data": {"sessionID": "ses_12345678"}}

    svc.client.stream_events = sse_resume  # type: ignore[method-assign]
    res_done, is_err_done = await svc.reply_interaction(
        session_id="ses_12345678",
        interaction_kind="form",
        request_id="frm_confirm",
        answer={"val": "2"},
        directory=str(tmp_path),
    )
    assert not is_err_done
    assert res_done["status"] == "completed"
    assert res_done["files_changed"] == ["app.py"]
    assert res_done["verification_results"]["exit_code"] == 0
    assert svc.daemon.manager.paused_turns == 0
    assert svc.daemon.manager.active_turns == 0
    assert state["replies"][-1] == (
        "form",
        "/api/session/ses_12345678/form/frm_confirm/reply",
        {"answer": {"val": "2"}},
    )

    # Also verify scope violation across pause/resume is caught using preserved pre_snapshot
    state["mutate_on_reply"] = "drift"
    svc.client.stream_events = sse_turn1  # type: ignore[method-assign]
    # Emit a permission via poll fallback when SSE is broken
    async def broken_sse(directory: Path | None = None):  # type: ignore[no-untyped-def]
        raise RuntimeError("SSE down")
        yield {}  # pragma: no cover

    svc.broken_sse_poll_interval_s = 0.02
    state["pending_perms"].append(
        {"id": "perm_poll", "sessionID": "ses_12345678", "action": "edit", "resources": ["test_app.py"]}
    )
    svc.client.stream_events = broken_sse  # type: ignore[method-assign]
    res_pause2, is_err_pause2 = await svc.delegate_build(
        objective="Update VALUE in app.py without touching test_app.py.",
        session_id="ses_12345678",
        target_files=TargetFiles(modify=["app.py"]),
        verification=VerificationSpec(command="python test_app.py"),
        directory=str(tmp_path),
        on_interaction=None,
    )
    assert not is_err_pause2
    assert res_pause2.status == "needs_input"
    assert res_pause2.pending_interaction is not None
    assert res_pause2.pending_interaction.request_id == "perm_poll"

    svc.client.stream_events = sse_resume  # type: ignore[method-assign]
    res_drift, is_err_drift = await svc.reply_interaction(
        session_id="ses_12345678",
        interaction_kind="permission",
        request_id="perm_poll",
        decision="once",
        directory=str(tmp_path),
    )
    assert is_err_drift
    assert res_drift["status"] == "scope_violation"
    assert "test_app.py" in res_drift["scope_violations"]
    assert res_drift["verification_results"]["skipped"] is True
    assert svc.daemon.manager.paused_turns == 0
    assert svc.daemon.manager.active_turns == 0
    await svc.client.close()


@pytest.mark.asyncio
async def test_repause_keeps_single_paused_ref_count(tmp_path: Path) -> None:
    _init_repo(tmp_path)
    svc, state = _make_interactive_service(tmp_path)

    async def sse_first(directory: Path | None = None):  # type: ignore[no-untyped-def]
        yield {"type": "server.connected", "data": {}}
        yield {
            "type": "form.created",
            "data": {"form": {"id": "frm_1", "sessionID": "ses_12345678", "title": "One", "fields": []}},
        }
        await asyncio.sleep(5.0)

    svc.client.stream_events = sse_first  # type: ignore[method-assign]
    res1, err1 = await svc.delegate_build(
        objective="Pause once, then pause again on resume.",
        target_files=TargetFiles(modify=["app.py"]),
        verification=VerificationSpec(command="python test_app.py"),
        directory=str(tmp_path),
        on_interaction=None,
    )
    assert not err1
    assert res1.status == "needs_input"
    assert svc.daemon.manager.paused_turns == 1

    async def sse_second(directory: Path | None = None):  # type: ignore[no-untyped-def]
        yield {"type": "server.connected", "data": {}}
        yield {
            "type": "form.created",
            "data": {"form": {"id": "frm_2", "sessionID": "ses_12345678", "title": "Two", "fields": []}},
        }
        await asyncio.sleep(5.0)

    svc.client.stream_events = sse_second  # type: ignore[method-assign]
    res2, err2 = await svc.reply_interaction(
        session_id="ses_12345678",
        interaction_kind="form",
        request_id="frm_1",
        answer={},
        directory=str(tmp_path),
    )
    assert not err2
    assert res2["status"] == "needs_input"
    assert res2["pending_interaction"]["request_id"] == "frm_2"
    assert svc.daemon.manager.paused_turns == 1
    assert svc.daemon.manager.active_turns == 0

    async def sse_done(directory: Path | None = None):  # type: ignore[no-untyped-def]
        yield {"type": "server.connected", "data": {}}
        yield {"type": "session.idle", "data": {"sessionID": "ses_12345678"}}

    svc.client.stream_events = sse_done  # type: ignore[method-assign]
    state["mutate_on_reply"] = "good"
    res3, err3 = await svc.reply_interaction(
        session_id="ses_12345678",
        interaction_kind="form",
        request_id="frm_2",
        answer={},
        directory=str(tmp_path),
    )
    assert not err3
    assert res3["status"] == "completed"
    assert svc.daemon.manager.paused_turns == 0
    assert svc.daemon.manager.active_turns == 0
    await svc.client.close()


@pytest.mark.asyncio
async def test_resume_paused_turn_holds_active_ref_through_stream_and_finalize(tmp_path: Path) -> None:
    _init_repo(tmp_path)
    svc, state = _make_interactive_service(tmp_path)

    async def sse_pause(directory: Path | None = None):  # type: ignore[no-untyped-def]
        yield {"type": "server.connected", "data": {}}
        yield {
            "type": "form.created",
            "data": {"form": {"id": "frm_ref", "sessionID": "ses_12345678", "title": "Ref", "fields": []}},
        }
        await asyncio.sleep(5.0)

    svc.client.stream_events = sse_pause  # type: ignore[method-assign]
    res_pause, err_pause = await svc.delegate_build(
        objective="Pause then resume while holding an active daemon reference.",
        target_files=TargetFiles(modify=["app.py"]),
        verification=VerificationSpec(command="python test_app.py"),
        directory=str(tmp_path),
        on_interaction=None,
    )
    assert not err_pause
    assert res_pause.status == "needs_input"
    manager = svc.daemon.manager
    assert manager.paused_turns == 1
    assert manager.active_turns == 0

    observed: list[tuple[str, int, int]] = []
    orig_stream = svc._turn_runner.run_streamed

    async def tracked_stream(*args: Any, **kwargs: Any) -> Any:
        observed.append(("stream", manager.active_turns, manager.paused_turns))
        return await orig_stream(*args, **kwargs)

    svc._turn_runner.run_streamed = tracked_stream  # type: ignore[method-assign]
    orig_finalize = svc._finalize_order_turn

    async def tracked_finalize(order: Any, turn: Any) -> Any:
        observed.append(("finalize", manager.active_turns, manager.paused_turns))
        return await orig_finalize(order, turn)

    svc._finalize_order_turn = tracked_finalize  # type: ignore[method-assign]

    async def sse_resume(directory: Path | None = None):  # type: ignore[no-untyped-def]
        yield {"type": "server.connected", "data": {}}
        yield {"type": "session.idle", "data": {"sessionID": "ses_12345678"}}

    svc.client.stream_events = sse_resume  # type: ignore[method-assign]
    state["mutate_on_reply"] = "good"
    res_done, err_done = await svc.reply_interaction(
        session_id="ses_12345678",
        interaction_kind="form",
        request_id="frm_ref",
        answer={},
        directory=str(tmp_path),
    )
    assert not err_done
    assert res_done["status"] == "completed"
    # Active ref is held across streaming and post-turn verification while the paused ref remains.
    assert observed == [("stream", 1, 1), ("finalize", 1, 1)]
    assert manager.active_turns == 0
    assert manager.paused_turns == 0
    await svc.client.close()


@pytest.mark.asyncio
async def test_auto_approve_is_opt_in_and_disabled_for_elicitation_and_discover(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _init_repo(tmp_path)
    prompt_bodies: list[dict[str, Any]] = []

    def _wire_with_env(auto_approve_env: str | None) -> DelegationService:
        if auto_approve_env is None:
            monkeypatch.delenv("DELEGATION_AUTO_APPROVE", raising=False)
        else:
            monkeypatch.setenv("DELEGATION_AUTO_APPROVE", auto_approve_env)
        cfg = ServerConfig.from_env(tmp_path)
        mgr = DaemonManager(cfg)
        mgr._port = 55555
        mgr.credentials.set_password("pw")

        async def fake_ensure(directory: Path | None = None, *, verify_health: bool = True) -> DaemonInfo:
            return DaemonInfo("ready", 123, 55555, "127.0.0.1", str(tmp_path), 1.0, 0, "2.5.0")

        mgr.ensure_running = fake_ensure  # type: ignore[method-assign]

        def handler(request: httpx.Request) -> httpx.Response:
            path = request.url.path
            if path == "/api/model":
                return httpx.Response(200, json={"data": []})
            if path == "/api/session" and request.method == "POST":
                return httpx.Response(200, json={"data": {"id": "ses_12345678", "location": {"directory": str(tmp_path)}}})
            if path == "/api/session/ses_12345678" and request.method == "GET":
                return httpx.Response(200, json={"data": {"id": "ses_12345678", "location": {"directory": str(tmp_path)}}})
            if path == "/api/session/ses_12345678/model":
                return httpx.Response(200, json={"data": {"id": "ses_12345678"}})
            if path == "/api/session/ses_12345678/prompt":
                prompt_bodies.append(json.loads(request.content.decode("utf-8")))
                return httpx.Response(200, json={"data": {"id": "msg_u1", "type": "user", "time": {"created": 1000}}})
            if path == "/api/session/ses_12345678/message":
                return httpx.Response(200, json={"data": [{"id": "msg_a1", "type": "assistant", "time": {"created": 1001}, "content": [{"type": "text", "text": "done"}]}]})
            return httpx.Response(200, json={"data": []})

        client = OpenCodeClient(mgr, transport=httpx.MockTransport(handler))

        async def sse_idle(directory: Path | None = None):  # type: ignore[no-untyped-def]
            yield {"type": "server.connected", "data": {}}
            yield {"type": "session.idle", "data": {"sessionID": "ses_12345678"}}

        client.stream_events = sse_idle  # type: ignore[method-assign]
        return DelegationService(cfg, mgr, client)

    async def fake_elicit(_interaction: Any) -> InteractionResolution:
        return InteractionResolution(handled=True, action="accept", decision="once")

    # 1. Default config: autoApprove is False even without elicitation.
    svc_default = _wire_with_env(None)
    await svc_default.delegate_build(
        objective="Check default autoApprove behavior on build.",
        target_files=TargetFiles(modify=["app.py"]),
        verification=VerificationSpec(command="python test_app.py"),
        directory=str(tmp_path),
        on_interaction=None,
    )
    assert prompt_bodies[-1]["autoApprove"] is False
    await svc_default.client.close()

    # 2. Opt-in DELEGATION_AUTO_APPROVE=true with elicitation active: still False.
    svc_opt_in = _wire_with_env("true")
    await svc_opt_in.delegate_build(
        objective="Check elicitation overrides opt-in autoApprove.",
        target_files=TargetFiles(modify=["app.py"]),
        verification=VerificationSpec(command="python test_app.py"),
        directory=str(tmp_path),
        on_interaction=fake_elicit,
    )
    assert prompt_bodies[-1]["autoApprove"] is False

    # 3. Opt-in DELEGATION_AUTO_APPROVE=true without elicitation on delegate_build: True.
    await svc_opt_in.delegate_build(
        objective="Check opt-in autoApprove without elicitation.",
        target_files=TargetFiles(modify=["app.py"]),
        verification=VerificationSpec(command="python test_app.py"),
        directory=str(tmp_path),
        on_interaction=None,
    )
    assert prompt_bodies[-1]["autoApprove"] is True

    # 4. Opt-in DELEGATION_AUTO_APPROVE=true without elicitation on delegate_discover: still False.
    await svc_opt_in.delegate_discover(
        objective="Check read-only discovery never enables autoApprove.",
        read_only=["app.py"],
        directory=str(tmp_path),
        on_interaction=None,
    )
    assert prompt_bodies[-1]["autoApprove"] is False
    await svc_opt_in.client.close()
