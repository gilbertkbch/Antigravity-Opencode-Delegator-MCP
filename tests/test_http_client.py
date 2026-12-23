"""Tests for Layer 1 OpenCodeClient HTTP pooling, Basic auth, retry, and SSE parsing."""

from __future__ import annotations

import json
from pathlib import Path

import httpx
import pytest

from agy_opencode_mcp.config import ServerConfig
from agy_opencode_mcp.daemon.credentials import EphemeralCredentials
from agy_opencode_mcp.daemon.http_client import (
    MODEL_WARMUP_RETRIES,
    OpenCodeClient,
    OpenCodeHTTPError,
)
from agy_opencode_mcp.daemon.manager import DaemonInfo, DaemonManager


def _make_ready_daemon(tmp_path: Path) -> DaemonManager:
    cfg = ServerConfig.from_env(tmp_path)
    creds = EphemeralCredentials()
    creds.set_password("pw_test")
    mgr = DaemonManager(cfg, creds)
    mgr._port = 55555

    async def noop_ensure(directory: Path | None = None, *, verify_health: bool = True) -> DaemonInfo:
        return DaemonInfo("ready", 123, 55555, "127.0.0.1", str(tmp_path), 1.0, 0, "2.5.0")

    async def noop_restart(directory: Path | None = None) -> DaemonInfo:
        return DaemonInfo("ready", 124, 55555, "127.0.0.1", str(tmp_path), 0.1, 1, "2.5.0")

    mgr.ensure_running = noop_ensure  # type: ignore[method-assign]
    mgr.restart = noop_restart  # type: ignore[method-assign]
    return mgr


@pytest.mark.asyncio
async def test_http_client_injects_auth_and_retries_on_connect_error(tmp_path: Path) -> None:
    mgr = _make_ready_daemon(tmp_path)
    calls = 0
    auth_headers: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        auth_headers.append(request.headers.get("Authorization", ""))
        if calls == 1:
            raise httpx.ConnectError("daemon died", request=request)
        if request.url.path == "/api/session" and request.method == "POST":
            return httpx.Response(200, json={"data": {"id": "ses_abc12345"}})
        return httpx.Response(404, json={"message": "not found"})

    client = OpenCodeClient(mgr, transport=httpx.MockTransport(handler))
    sess = await client.create_session(title="demo", directory=tmp_path)
    assert sess["id"] == "ses_abc12345"
    assert calls == 2
    assert all(h == mgr.credentials.auth_header() for h in auth_headers)
    await client.close()


@pytest.mark.asyncio
async def test_http_client_raises_typed_error_on_404(tmp_path: Path) -> None:
    mgr = _make_ready_daemon(tmp_path)

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(404, json={"message": "Session not found"})

    client = OpenCodeClient(mgr, transport=httpx.MockTransport(handler))
    with pytest.raises(OpenCodeHTTPError) as exc_info:
        await client.get_session("ses_missing", directory=tmp_path)
    assert exc_info.value.status_code == 404
    assert "Session not found" in exc_info.value.message
    await client.close()


@pytest.mark.asyncio
async def test_http_client_extracts_model_variants(tmp_path: Path) -> None:
    mgr = _make_ready_daemon(tmp_path)

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "data": [
                    {
                        "id": "deepseek-v4.1-flash-free",
                        "modelID": "deepseek-v4.1-flash-free",
                        "providerID": "opencode",
                        "variants": [{"id": "low"}, {"id": "high"}, {"id": "max"}],
                    },
                    {
                        "id": "iceman-free",
                        "modelID": "iceman-free",
                        "providerID": "opencode",
                        "variants": [],
                    },
                ]
            },
        )

    client = OpenCodeClient(mgr, transport=httpx.MockTransport(handler))
    variants = await client.get_model_variants("opencode", "deepseek-v4.1-flash-free", directory=tmp_path)
    assert variants == ["low", "high", "max"]
    assert await client.get_model_variants("opencode", "iceman-free", directory=tmp_path) == []
    assert await client.get_model_variants("opencode", "unknown-model", directory=tmp_path) == []
    await client.close()


@pytest.mark.asyncio
async def test_list_models_retries_while_cold_location_warms_up(tmp_path: Path) -> None:
    mgr = _make_ready_daemon(tmp_path)
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls < 3:
            return httpx.Response(200, json={"data": []})
        return httpx.Response(
            200,
            json={
                "data": [
                    {
                        "id": "deepseek-v4.1-flash-free",
                        "modelID": "deepseek-v4.1-flash-free",
                        "providerID": "opencode",
                        "variants": [{"id": "high"}],
                    }
                ]
            },
        )

    client = OpenCodeClient(mgr, transport=httpx.MockTransport(handler))
    models = await client.list_models(directory=tmp_path, retries=4, retry_delay_s=0.01)
    assert [entry["id"] for entry in models] == ["deepseek-v4.1-flash-free"]
    assert calls == 3
    await client.close()


@pytest.mark.asyncio
async def test_list_models_bounded_default_retries_when_always_empty(tmp_path: Path) -> None:
    mgr = _make_ready_daemon(tmp_path)
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(200, json={"data": []})

    client = OpenCodeClient(mgr, transport=httpx.MockTransport(handler))
    models = await client.list_models(directory=tmp_path, retry_delay_s=0)
    assert models == []
    assert calls == MODEL_WARMUP_RETRIES
    await client.close()


@pytest.mark.asyncio
async def test_http_client_switch_model_payload(tmp_path: Path) -> None:
    mgr = _make_ready_daemon(tmp_path)
    seen: list[tuple[str, str, dict[str, object]]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append((request.method, request.url.path, json.loads(request.content.decode("utf-8"))))
        return httpx.Response(200, json={"data": {"id": "ses_1", "model": {"id": "m"}}})

    client = OpenCodeClient(mgr, transport=httpx.MockTransport(handler))
    await client.switch_model(
        "ses_abc12345",
        provider="opencode",
        model_id="deepseek-v4.1-flash-free",
        variant="high",
        directory=tmp_path,
    )
    await client.switch_model(
        "ses_abc12345",
        provider="opencode",
        model_id="deepseek-v4.1-flash-free",
        variant="default",
        directory=tmp_path,
    )
    await client.switch_model(
        "ses_abc12345",
        provider="opencode",
        model_id="iceman-free",
        directory=tmp_path,
    )

    assert seen[0] == (
        "POST",
        "/api/session/ses_abc12345/model",
        {
            "model": {
                "id": "deepseek-v4.1-flash-free",
                "providerID": "opencode",
                "variant": "high",
            }
        },
    )
    assert seen[1][2] == {
        "model": {"id": "deepseek-v4.1-flash-free", "providerID": "opencode"}
    }
    assert seen[2][2] == {"model": {"id": "iceman-free", "providerID": "opencode"}}
    await client.close()


@pytest.mark.asyncio
async def test_http_client_parses_sse_events(tmp_path: Path) -> None:
    mgr = _make_ready_daemon(tmp_path)
    sse_body = (
        ": heartbeat\n\n"
        'data: {"type":"server.connected","data":{}}\n\n'
        'data: {"type":"session.idle","data":{"sessionID":"ses_1"}}\n\n'
    ).encode("utf-8")

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=sse_body, headers={"Content-Type": "text/event-stream"})

    client = OpenCodeClient(mgr, transport=httpx.MockTransport(handler))
    events = [evt async for evt in client.stream_events(directory=tmp_path)]
    assert [e["type"] for e in events] == ["server.connected", "session.idle"]
    await client.close()


@pytest.mark.asyncio
async def test_http_client_send_prompt_not_capped_at_60s(tmp_path: Path) -> None:
    mgr = _make_ready_daemon(tmp_path)
    recorded_timeouts: list[dict[str, float | None]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        recorded_timeouts.append(dict(request.extensions.get("timeout", {})))
        return httpx.Response(200, json={"data": {"id": "msg_u1", "type": "user", "time": {"created": 1000}}})

    client = OpenCodeClient(mgr, transport=httpx.MockTransport(handler))
    await client.send_prompt("ses_1", "hello", directory=tmp_path)
    await client.send_prompt("ses_1", "hello", directory=tmp_path, timeout=900.0)

    assert recorded_timeouts[0]["connect"] == 5.0
    assert recorded_timeouts[0]["read"] is None
    assert recorded_timeouts[1]["connect"] == 5.0
    assert recorded_timeouts[1]["read"] == 900.0
    await client.close()


@pytest.mark.asyncio
async def test_http_client_abort_session_uses_interrupt_then_falls_back_to_abort(tmp_path: Path) -> None:
    mgr = _make_ready_daemon(tmp_path)
    ensure_flags: list[bool] = []

    async def tracked_ensure(directory: Path | None = None, *, verify_health: bool = True) -> DaemonInfo:
        ensure_flags.append(verify_health)
        return DaemonInfo("ready", 123, 55555, "127.0.0.1", str(tmp_path), 1.0, 0, "2.5.0")

    mgr.ensure_running = tracked_ensure  # type: ignore[method-assign]
    paths: list[str] = []

    def handler_v25(request: httpx.Request) -> httpx.Response:
        paths.append(request.url.path)
        if request.url.path == "/api/session/ses_1/interrupt":
            return httpx.Response(200, json={"interrupted": True})
        return httpx.Response(404)

    client = OpenCodeClient(mgr, transport=httpx.MockTransport(handler_v25))
    assert await client.abort_session("ses_1", directory=tmp_path) is True
    assert paths == ["/api/session/ses_1/interrupt"]
    assert ensure_flags == [False]
    await client.close()

    # Older OpenCode server returning 404 on /interrupt falls back to /abort.
    paths_legacy: list[str] = []

    def handler_legacy(request: httpx.Request) -> httpx.Response:
        paths_legacy.append(request.url.path)
        if request.url.path == "/api/session/ses_2/interrupt":
            return httpx.Response(404, json={"message": "Not found"})
        if request.url.path == "/api/session/ses_2/abort":
            return httpx.Response(204)
        return httpx.Response(404)

    client_legacy = OpenCodeClient(mgr, transport=httpx.MockTransport(handler_legacy))
    assert await client_legacy.abort_session("ses_2", directory=tmp_path) is True
    assert paths_legacy == ["/api/session/ses_2/interrupt", "/api/session/ses_2/abort"]
    await client_legacy.close()


@pytest.mark.asyncio
async def test_http_client_get_session_no_verify_health_and_no_restart_on_disconnect(tmp_path: Path) -> None:
    mgr = _make_ready_daemon(tmp_path)
    ensure_flags: list[bool] = []
    restarts = 0

    async def tracked_ensure(directory: Path | None = None, *, verify_health: bool = True) -> DaemonInfo:
        ensure_flags.append(verify_health)
        return DaemonInfo("ready", 123, 55555, "127.0.0.1", str(tmp_path), 1.0, 0, "2.5.0")

    async def tracked_restart(directory: Path | None = None) -> DaemonInfo:
        nonlocal restarts
        restarts += 1
        return DaemonInfo("ready", 124, 55555, "127.0.0.1", str(tmp_path), 0.1, restarts, "2.5.0")

    mgr.ensure_running = tracked_ensure  # type: ignore[method-assign]
    mgr.restart = tracked_restart  # type: ignore[method-assign]

    def failing_handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("busy", request=request)

    client = OpenCodeClient(mgr, transport=httpx.MockTransport(failing_handler))
    with pytest.raises(OpenCodeHTTPError) as exc_info:
        await client.get_session("ses_1", directory=tmp_path, verify_health=False, retry_on_disconnect=False)
    assert exc_info.value.status_code == 503
    assert ensure_flags == [False]
    assert restarts == 0
    await client.close()


@pytest.mark.asyncio
async def test_http_client_permission_form_and_session_permissions(tmp_path: Path) -> None:
    mgr = _make_ready_daemon(tmp_path)
    seen: list[tuple[str, str, dict[str, object] | None]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8")) if request.content else None
        seen.append((request.method, request.url.path, body))
        if request.url.path == "/api/session" and request.method == "POST":
            return httpx.Response(200, json={"data": {"id": "ses_perm1"}})
        if request.url.path == "/api/session/ses_perm1/permission" and request.method == "GET":
            return httpx.Response(200, json={"data": [{"id": "perm_1", "sessionID": "ses_perm1", "action": "shell", "resources": ["pytest"]}]})
        if request.url.path == "/api/session/ses_perm1/form" and request.method == "GET":
            return httpx.Response(200, json={"data": [{"id": "frm_1", "sessionID": "ses_perm1", "title": "Confirm", "fields": []}]})
        return httpx.Response(200, json={"ok": True})

    client = OpenCodeClient(mgr, transport=httpx.MockTransport(handler))
    await client.create_session(
        title="t",
        directory=tmp_path,
        permissions=[{"action": "read", "resource": "*", "effect": "allow"}],
    )
    perms = await client.list_permissions("ses_perm1", directory=tmp_path)
    assert len(perms) == 1 and perms[0]["id"] == "perm_1"
    await client.reply_permission("ses_perm1", "perm_1", "once", message="ok", directory=tmp_path)
    forms = await client.list_forms("ses_perm1", directory=tmp_path)
    assert len(forms) == 1 and forms[0]["id"] == "frm_1"
    await client.reply_form("ses_perm1", "frm_1", {"confirm": True}, directory=tmp_path)
    await client.cancel_form("ses_perm1", "frm_1", directory=tmp_path)

    assert seen[0] == (
        "POST",
        "/api/session",
        {
            "location": {"directory": str(tmp_path.resolve())},
            "title": "t",
            "permissions": [{"action": "read", "resource": "*", "effect": "allow"}],
        },
    )
    assert seen[2] == ("POST", "/api/session/ses_perm1/permission/perm_1/reply", {"decision": "once", "message": "ok"})
    assert seen[4] == ("POST", "/api/session/ses_perm1/form/frm_1/reply", {"answer": {"confirm": True}})
    assert seen[5] == ("DELETE", "/api/session/ses_perm1/form/frm_1", None)
    await client.close()


@pytest.mark.asyncio
async def test_http_client_create_session_includes_parent_id_only_when_supplied(tmp_path: Path) -> None:
    mgr = _make_ready_daemon(tmp_path)
    bodies: list[dict[str, object]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/session" and request.method == "POST":
            bodies.append(json.loads(request.content.decode("utf-8")))
            return httpx.Response(200, json={"data": {"id": "ses_child"}})
        return httpx.Response(404, json={"message": "not found"})

    client = OpenCodeClient(mgr, transport=httpx.MockTransport(handler))
    await client.create_session(title="no-parent", directory=tmp_path)
    await client.create_session(title="with-parent", directory=tmp_path, parent_id="ses_parent")

    assert "parentID" not in bodies[0]
    assert bodies[1]["parentID"] == "ses_parent"
    assert bodies[1]["location"] == {"directory": str(tmp_path.resolve())}
    await client.close()


@pytest.mark.asyncio
async def test_http_client_stream_events_for_handle_does_not_acquire_pool(tmp_path: Path) -> None:
    mgr = _make_ready_daemon(tmp_path)
    ensure_calls: list[Path | None] = []

    async def tracked_ensure(directory: Path | None = None, *, verify_health: bool = True) -> DaemonInfo:
        ensure_calls.append(directory)
        return DaemonInfo("ready", 123, 55555, "127.0.0.1", str(tmp_path), 1.0, 0, "2.5.0")

    mgr.ensure_running = tracked_ensure  # type: ignore[method-assign]
    sse_body = (
        'data: {"type":"server.connected","data":{}}\n\n'
        'data: {"type":"session.idle","data":{"sessionID":"ses_1"}}\n\n'
    ).encode("utf-8")
    seen_paths: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen_paths.append(request.url.path)
        return httpx.Response(200, content=sse_body, headers={"Content-Type": "text/event-stream"})

    client = OpenCodeClient(mgr, transport=httpx.MockTransport(handler))
    events = [evt async for evt in client.stream_events_for_handle(mgr, directory=tmp_path)]
    assert [evt["type"] for evt in events] == ["server.connected", "session.idle"]
    assert seen_paths == ["/api/event"]
    assert ensure_calls == []
    assert mgr.active_turns == 0
    await client.close()


@pytest.mark.asyncio
async def test_http_client_stream_events_for_handle_raises_typed_error_on_http_error(tmp_path: Path) -> None:
    mgr = _make_ready_daemon(tmp_path)

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(503, json={"message": "daemon busy"})

    client = OpenCodeClient(mgr, transport=httpx.MockTransport(handler))
    with pytest.raises(OpenCodeHTTPError) as exc_info:
        async for _event in client.stream_events_for_handle(mgr, directory=tmp_path):
            pass
    assert exc_info.value.status_code == 503
    await client.close()


@pytest.mark.asyncio
async def test_http_client_send_prompt_auto_approve_defaults_false_and_is_opt_in(tmp_path: Path) -> None:
    mgr = _make_ready_daemon(tmp_path)
    recorded_bodies: list[dict[str, object]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        recorded_bodies.append(json.loads(request.content.decode("utf-8")))
        return httpx.Response(200, json={"data": {"id": "msg_u1", "type": "user", "time": {"created": 1000}}})

    client = OpenCodeClient(mgr, transport=httpx.MockTransport(handler))
    await client.send_prompt("ses_1", "default prompt", directory=tmp_path)
    await client.send_prompt("ses_1", "explicit opt-in", auto_approve=True, directory=tmp_path)

    assert recorded_bodies[0]["autoApprove"] is False
    assert recorded_bodies[1]["autoApprove"] is True
    await client.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("exc_cls", [httpx.RemoteProtocolError, httpx.ConnectError])
async def test_http_client_send_prompt_does_not_restart_or_retry_on_disconnect(
    tmp_path: Path,
    exc_cls: type[httpx.HTTPError],
) -> None:
    mgr = _make_ready_daemon(tmp_path)
    calls = 0
    restarts = 0

    async def tracked_restart(directory: Path | None = None) -> DaemonInfo:
        nonlocal restarts
        restarts += 1
        return DaemonInfo("ready", 124, 55555, "127.0.0.1", str(tmp_path), 0.1, restarts, "2.5.0")

    mgr.restart = tracked_restart  # type: ignore[method-assign]

    def failing_handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        raise exc_cls("socket dropped mid-turn", request=request)

    client = OpenCodeClient(mgr, transport=httpx.MockTransport(failing_handler))
    with pytest.raises(OpenCodeHTTPError) as exc_info:
        await client.send_prompt("ses_1", "apply mutating edit", directory=tmp_path)
    assert exc_info.value.status_code == 503
    assert calls == 1
    assert restarts == 0
    assert mgr.active_turns == 0
    await client.close()


@pytest.mark.asyncio
async def test_http_client_retry_releases_original_handle_and_acquires_replacement(
    tmp_path: Path,
) -> None:
    from contextlib import asynccontextmanager

    cfg = ServerConfig.from_env(tmp_path)
    creds_old = EphemeralCredentials()
    creds_old.set_password("pw_old")
    dm_old = DaemonManager(cfg, creds_old)
    dm_old._port = 55551

    creds_new = EphemeralCredentials()
    creds_new.set_password("pw_new")
    dm_new = DaemonManager(cfg, creds_new)
    dm_new._port = 55552

    events: list[tuple[str, str, int, int]] = []

    class _ReplacingPool:
        def __init__(self) -> None:
            self.config = cfg
            self.current = dm_old
            self.verify_flags: list[bool] = []

        @asynccontextmanager
        async def acquire(self, directory: Path | None = None, *, verify_health: bool = True):
            del directory
            self.verify_flags.append(verify_health)
            dm = self.current
            dm.retain()
            events.append(("acquire", f"port:{dm._port}", dm_old.active_turns, dm_new.active_turns))
            try:
                yield dm
            finally:
                dm.release()
                events.append(("release", f"port:{dm._port}", dm_old.active_turns, dm_new.active_turns))

        async def restart(self, directory: Path | None = None) -> DaemonManager:
            del directory
            events.append(("restart", f"port:{self.current._port}", dm_old.active_turns, dm_new.active_turns))
            self.current = dm_new
            return dm_new

    pool = _ReplacingPool()
    seen_ports: list[int | None] = []
    seen_auth: list[str] = []
    seen_active_during_send: list[tuple[int, int]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen_ports.append(request.url.port)
        seen_auth.append(request.headers.get("Authorization", ""))
        seen_active_during_send.append((dm_old.active_turns, dm_new.active_turns))
        if len(seen_ports) == 1:
            raise httpx.ConnectError("old daemon died", request=request)
        return httpx.Response(200, json={"data": {"id": "ses_reconnected"}})

    client = OpenCodeClient(pool, transport=httpx.MockTransport(handler))  # type: ignore[arg-type]
    sess = await client.create_session(title="retry", directory=tmp_path)

    assert sess["id"] == "ses_reconnected"
    assert seen_ports == [55551, 55552]
    assert seen_auth == [creds_old.auth_header(), creds_new.auth_header()]
    # Attempt 0 holds dm_old; attempt 1 holds dm_new while dm_old is already released.
    assert seen_active_during_send == [(1, 0), (0, 1)]
    assert pool.verify_flags == [True, False]
    # dm_old must be released before restart() runs, and both handles must settle at 0.
    assert events == [
        ("acquire", "port:55551", 1, 0),
        ("release", "port:55551", 0, 0),
        ("restart", "port:55551", 0, 0),
        ("acquire", "port:55552", 0, 1),
        ("release", "port:55552", 0, 0),
    ]
    assert dm_old.active_turns == 0
    assert dm_new.active_turns == 0
    await client.close()
