"""Pooled async HTTP client for the OpenCode v2 HTTP API."""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any, Literal
from urllib.parse import quote

import httpx

from .manager import DaemonManager, DaemonPool, SingleDaemonPool, coerce_daemon_pool

# A cold location can briefly answer `GET /api/model` with an empty list while the daemon
# warms its project/model registry; retry briefly before reporting "no models".
MODEL_WARMUP_RETRIES = 5
MODEL_WARMUP_DELAY_S = 0.2


def extract_model_identity(entry: dict[str, Any]) -> tuple[str, str]:
    """Return `(provider, model_id)` from a model entry using known field aliases."""
    provider = str(entry.get("providerID") or entry.get("provider") or "")
    model_id = str(entry.get("modelID") or entry.get("id") or "")
    return provider, model_id


class OpenCodeHTTPError(RuntimeError):
    """Raised when the OpenCode HTTP API returns an error status."""

    def __init__(self, status_code: int, message: str, body: str = "") -> None:
        super().__init__(f"OpenCode HTTP {status_code}: {message}")
        self.status_code = status_code
        self.message = message
        self.body = body


class OpenCodeClient:
    """Connection-pooled HTTP client with Basic auth injection and crash retry."""

    def __init__(
        self,
        daemon: DaemonPool | SingleDaemonPool | DaemonManager,
        *,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self.daemon = daemon
        self._pool = coerce_daemon_pool(daemon)
        self._transport = transport
        self._client: httpx.AsyncClient | None = None

    def _target_dir(self, directory: Path | None) -> Path:
        target = directory or self._pool.config.default_directory
        return Path(target).expanduser().resolve()

    @staticmethod
    def _location_headers(dm: DaemonManager, target_dir: Path) -> dict[str, str]:
        return {
            "Authorization": dm.credentials.auth_header(),
            "x-opencode-directory": quote(str(target_dir.resolve()), safe=""),
        }

    def _get_client(self) -> httpx.AsyncClient:
        if self._client is None or self._client.is_closed:
            kwargs: dict[str, Any] = {
                "limits": httpx.Limits(max_keepalive_connections=40, max_connections=100),
                "timeout": httpx.Timeout(30.0, connect=5.0, read=120.0),
            }
            if self._transport is not None:
                kwargs["transport"] = self._transport
            self._client = httpx.AsyncClient(**kwargs)
        return self._client

    async def close(self) -> None:
        """Close the underlying connection pool."""
        if self._client is not None and not self._client.is_closed:
            await self._client.aclose()
            self._client = None

    async def _send(
        self,
        dm: DaemonManager,
        method: str,
        path: str,
        *,
        target_dir: Path,
        json_body: dict[str, Any] | None,
        timeout: float | httpx.Timeout | None,
    ) -> httpx.Response:
        return await self._get_client().request(
            method,
            f"{dm.base_url}{path}",
            headers=self._location_headers(dm, target_dir),
            json=json_body,
            timeout=timeout,
        )

    @staticmethod
    def _decode_response(resp: httpx.Response) -> Any:
        if resp.status_code >= 400:
            msg = resp.text[:400]
            try:
                parsed = resp.json()
                if isinstance(parsed, dict) and parsed.get("message"):
                    msg = str(parsed["message"])
            except ValueError:
                pass
            raise OpenCodeHTTPError(resp.status_code, msg, resp.text)
        if resp.status_code == 204 or not resp.content:
            return None
        return resp.json()

    async def _request(
        self,
        method: str,
        path: str,
        *,
        directory: Path | None = None,
        json_body: dict[str, Any] | None = None,
        timeout: float | httpx.Timeout | None = None,
        retry_on_disconnect: bool = True,
        verify_health: bool = True,
    ) -> Any:
        target_dir = self._target_dir(directory)
        attempts = 2 if retry_on_disconnect else 1

        for attempt in range(attempts):
            attempt_verify = verify_health if attempt == 0 else False
            async with self._pool.acquire(target_dir, verify_health=attempt_verify) as dm:
                try:
                    resp = await self._send(
                        dm,
                        method,
                        path,
                        target_dir=target_dir,
                        json_body=json_body,
                        timeout=timeout,
                    )
                except (httpx.ConnectError, httpx.RemoteProtocolError) as exc:
                    if attempt == 0 and retry_on_disconnect:
                        # Exit `acquire` so the failed daemon reference is released cleanly
                        # before restarting and acquiring the fresh handle on the retry attempt.
                        pass
                    else:
                        raise OpenCodeHTTPError(503, f"Connection to OpenCode daemon failed: {exc}") from exc
                else:
                    return self._decode_response(resp)
            await self._pool.restart(target_dir)

        raise OpenCodeHTTPError(503, "Failed to reach OpenCode daemon")

    @staticmethod
    def _unwrap_data(payload: Any) -> Any:
        if isinstance(payload, dict) and "data" in payload:
            return payload["data"]
        return payload

    @classmethod
    def _unwrap_dict(cls, payload: Any) -> dict[str, Any]:
        data = cls._unwrap_data(payload)
        return data if isinstance(data, dict) else {}

    @classmethod
    def _unwrap_list(cls, payload: Any) -> list[dict[str, Any]]:
        data = cls._unwrap_data(payload)
        return data if isinstance(data, list) else []

    async def get_info(self, directory: Path | None = None) -> dict[str, Any]:
        payload = await self._request("GET", "/api/info", directory=directory)
        return self._unwrap_dict(payload)

    async def list_models(
        self,
        directory: Path | None = None,
        *,
        retries: int | None = None,
        retry_delay_s: float | None = None,
    ) -> list[dict[str, Any]]:
        """Enumerate models, retrying briefly while a cold location's model list warms up."""
        attempts = MODEL_WARMUP_RETRIES if retries is None else max(1, int(retries))
        delay = MODEL_WARMUP_DELAY_S if retry_delay_s is None else max(0.0, float(retry_delay_s))
        models: list[dict[str, Any]] = []
        for attempt in range(attempts):
            payload = await self._request("GET", "/api/model", directory=directory)
            models = self._unwrap_list(payload)
            if models:
                return models
            if attempt < attempts - 1 and delay > 0:
                await asyncio.sleep(delay)
        return models

    @staticmethod
    def _extract_variants(entry: dict[str, Any]) -> list[str]:
        raw_variants: Any = entry.get("variants")
        if raw_variants is None:
            capabilities = entry.get("capabilities")
            if isinstance(capabilities, dict):
                raw_variants = capabilities.get("variants")
        if not isinstance(raw_variants, list):
            return []
        variants: list[str] = []
        for variant in raw_variants:
            if isinstance(variant, str):
                variants.append(variant)
            elif isinstance(variant, dict) and variant.get("id"):
                variants.append(str(variant["id"]))
        return variants

    async def get_model_variants(
        self,
        provider: str | None,
        model_id: str | None,
        directory: Path | None = None,
    ) -> list[str]:
        """Return the reasoning/effort variant IDs advertised for a model."""
        if not provider or not model_id:
            return []
        for entry in await self.list_models(directory=directory):
            if not isinstance(entry, dict):
                continue
            if extract_model_identity(entry) != (provider, model_id):
                continue
            return self._extract_variants(entry)
        return []

    async def create_session(
        self,
        title: str | None = None,
        directory: Path | None = None,
        *,
        permissions: list[dict[str, str]] | None = None,
        parent_id: str | None = None,
    ) -> dict[str, Any]:
        target_dir = self._target_dir(directory)
        body: dict[str, Any] = {"location": {"directory": str(target_dir)}}
        if title:
            body["title"] = title
        if permissions is not None:
            body["permissions"] = permissions
        if parent_id:
            body["parentID"] = parent_id
        payload = await self._request("POST", "/api/session", directory=target_dir, json_body=body)
        data = self._unwrap_data(payload)
        if not isinstance(data, dict) or "id" not in data:
            raise OpenCodeHTTPError(502, f"Unexpected /api/session response: {payload!r}")
        return data

    async def get_session(
        self,
        session_id: str,
        directory: Path | None = None,
        *,
        verify_health: bool = True,
        retry_on_disconnect: bool = True,
    ) -> dict[str, Any]:
        payload = await self._request(
            "GET",
            f"/api/session/{session_id}",
            directory=directory,
            verify_health=verify_health,
            retry_on_disconnect=retry_on_disconnect,
        )
        return self._unwrap_dict(payload)

    async def get_messages(
        self,
        session_id: str,
        directory: Path | None = None,
        *,
        verify_health: bool = True,
        retry_on_disconnect: bool = True,
    ) -> list[dict[str, Any]]:
        payload = await self._request(
            "GET",
            f"/api/session/{session_id}/message",
            directory=directory,
            verify_health=verify_health,
            retry_on_disconnect=retry_on_disconnect,
        )
        return self._unwrap_list(payload)

    @staticmethod
    def _normalized_variant(variant: str | None) -> str | None:
        """Return a variant safe to send, mapping missing/'default' to None."""
        if not variant or variant == "default":
            return None
        return variant

    async def switch_model(
        self,
        session_id: str,
        provider: str,
        model_id: str,
        *,
        variant: str | None = None,
        directory: Path | None = None,
    ) -> dict[str, Any]:
        """Select the model (and optional reasoning variant) for an existing session."""
        model_obj: dict[str, str] = {"id": model_id, "providerID": provider}
        normalized_variant = self._normalized_variant(variant)
        if normalized_variant is not None:
            model_obj["variant"] = normalized_variant
        payload = await self._request(
            "POST",
            f"/api/session/{session_id}/model",
            directory=directory,
            json_body={"model": model_obj},
        )
        return self._unwrap_dict(payload)

    async def send_prompt(
        self,
        session_id: str,
        text: str,
        *,
        provider: str | None = None,
        model_id: str | None = None,
        variant: str | None = None,
        auto_approve: bool = False,
        directory: Path | None = None,
        timeout: float | None = None,
        retry_on_disconnect: bool = False,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {"text": text, "autoApprove": bool(auto_approve)}
        if provider and model_id:
            model_obj: dict[str, str] = {"providerID": provider, "modelID": model_id}
            normalized_variant = self._normalized_variant(variant)
            if normalized_variant is not None:
                model_obj["variant"] = normalized_variant
            body["model"] = model_obj
        # Override the shared client's 120s read timeout so synchronous /prompt turns
        # can run up to the caller's wall_clock_s (or unbounded when timeout is None).
        req_timeout = (
            httpx.Timeout(timeout, connect=5.0)
            if timeout is not None
            else httpx.Timeout(None, connect=5.0)
        )
        # Prompts initiate non-idempotent mutating turns; never restart/replay on disconnect
        # unless a caller explicitly opts in.
        payload = await self._request(
            "POST",
            f"/api/session/{session_id}/prompt",
            directory=directory,
            json_body=body,
            timeout=req_timeout,
            retry_on_disconnect=retry_on_disconnect,
        )
        return self._unwrap_dict(payload)

    async def abort_session(self, session_id: str, directory: Path | None = None) -> bool:
        try:
            payload = await self._request(
                "POST",
                f"/api/session/{session_id}/interrupt",
                directory=directory,
                json_body=None,
                retry_on_disconnect=False,
                verify_health=False,
            )
            data = self._unwrap_data(payload)
            if isinstance(data, dict) and isinstance(data.get("interrupted"), bool):
                return data["interrupted"]
            return True
        except OpenCodeHTTPError as exc:
            if exc.status_code != 404:
                raise
        await self._request(
            "POST",
            f"/api/session/{session_id}/abort",
            directory=directory,
            json_body={},
            retry_on_disconnect=False,
            verify_health=False,
        )
        return True

    async def list_permissions(
        self,
        session_id: str,
        directory: Path | None = None,
        *,
        verify_health: bool = False,
        retry_on_disconnect: bool = False,
    ) -> list[dict[str, Any]]:
        payload = await self._request(
            "GET",
            f"/api/session/{session_id}/permission",
            directory=directory,
            verify_health=verify_health,
            retry_on_disconnect=retry_on_disconnect,
        )
        return self._unwrap_list(payload)

    async def reply_permission(
        self,
        session_id: str,
        request_id: str,
        decision: Literal["once", "always", "reject"],
        *,
        message: str | None = None,
        directory: Path | None = None,
    ) -> Any:
        body: dict[str, Any] = {"decision": decision}
        if message is not None:
            body["message"] = message
        return await self._request(
            "POST",
            f"/api/session/{session_id}/permission/{request_id}/reply",
            directory=directory,
            json_body=body,
            retry_on_disconnect=False,
            verify_health=False,
        )

    async def list_forms(
        self,
        session_id: str,
        directory: Path | None = None,
        *,
        verify_health: bool = False,
        retry_on_disconnect: bool = False,
    ) -> list[dict[str, Any]]:
        payload = await self._request(
            "GET",
            f"/api/session/{session_id}/form",
            directory=directory,
            verify_health=verify_health,
            retry_on_disconnect=retry_on_disconnect,
        )
        return self._unwrap_list(payload)

    async def reply_form(
        self,
        session_id: str,
        form_id: str,
        answer: dict[str, Any],
        directory: Path | None = None,
    ) -> Any:
        return await self._request(
            "POST",
            f"/api/session/{session_id}/form/{form_id}/reply",
            directory=directory,
            json_body={"answer": answer},
            retry_on_disconnect=False,
            verify_health=False,
        )

    async def cancel_form(
        self,
        session_id: str,
        form_id: str,
        directory: Path | None = None,
    ) -> Any:
        return await self._request(
            "DELETE",
            f"/api/session/{session_id}/form/{form_id}",
            directory=directory,
            retry_on_disconnect=False,
            verify_health=False,
        )

    async def stream_events_for_handle(
        self, dm: DaemonManager, directory: Path | None = None
    ) -> AsyncIterator[dict[str, Any]]:
        """Yield parsed SSE events from `dm`'s `/api/event` stream without acquiring the pool.

        Used by `SSEHub` subscribers, which already hold their own `acquire()`/`retain()` reference.
        """
        target_dir = self._target_dir(directory)
        client = self._get_client()
        url = f"{dm.base_url}/api/event"
        headers = {
            **self._location_headers(dm, target_dir),
            "Accept": "text/event-stream",
        }
        async with client.stream(
            "GET",
            url,
            headers=headers,
            timeout=httpx.Timeout(None, connect=5.0),
        ) as resp:
            if resp.status_code >= 400:
                body = (await resp.aread()).decode("utf-8", errors="replace")
                raise OpenCodeHTTPError(resp.status_code, "Failed to open event stream", body)
            data_lines: list[str] = []
            async for line in resp.aiter_lines():
                if line == "":
                    if data_lines:
                        raw = "\n".join(data_lines)
                        data_lines.clear()
                        try:
                            parsed = json.loads(raw)
                            if isinstance(parsed, dict):
                                yield parsed
                        except json.JSONDecodeError:
                            continue
                elif line.startswith(":"):
                    continue
                elif line.startswith("data:"):
                    data_lines.append(line[5:].lstrip())

    async def stream_events(self, directory: Path | None = None) -> AsyncIterator[dict[str, Any]]:
        """Yield parsed JSON event objects from OpenCode's SSE `/api/event` endpoint."""
        target_dir = self._target_dir(directory)
        async with self._pool.acquire(target_dir) as dm:
            async for event in self.stream_events_for_handle(dm, directory=target_dir):
                yield event
