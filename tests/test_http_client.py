"""Tests for Layer 1 OpenCodeClient HTTP pooling, Basic auth, retry, and SSE parsing."""

from __future__ import annotations

import json
from pathlib import Path

import httpx
import pytest

from agy_opencode_mcp.config import ServerConfig
from agy_opencode_mcp.daemon.credentials import EphemeralCredentials
from agy_opencode_mcp.daemon.http_client import OpenCodeClient, OpenCodeHTTPError
from agy_opencode_mcp.daemon.manager import DaemonInfo, DaemonManager


def _make_ready_daemon(tmp_path: Path) -> DaemonManager:
    cfg = ServerConfig.from_env(tmp_path)
    creds = EphemeralCredentials()
    creds.set_password("pw_test")
    mgr = DaemonManager(cfg, creds)
    mgr._port = 55555

    async def noop_ensure(directory: Path | None = None) -> DaemonInfo:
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
