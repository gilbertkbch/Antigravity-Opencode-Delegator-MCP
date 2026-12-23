"""OpenCode turn streaming, interaction dispatch, and polling fallback."""

from __future__ import annotations

import asyncio
import contextlib
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

from ...contract.models import ModelSpec, PendingInteraction
from ...daemon.http_client import OpenCodeClient, OpenCodeHTTPError
from ...daemon.manager import DaemonManager
from ...stream.hub import HUB_DISCONNECTED_EVENT
from ...stream.interactions import (
    InteractionCallback,
    parse_form_interaction,
    parse_permission_interaction,
)
from ...stream.token_guard import ProgressCallback, TokenGuard
from .prompts import build_wrapup_prompt

DEFAULT_HEARTBEAT_INTERVAL_S = 30.0
DEFAULT_FALLBACK_POLL_INTERVAL_S = 30.0
DEFAULT_BROKEN_SSE_POLL_INTERVAL_S = 1.0


@dataclass(frozen=True, slots=True)
class BudgetPolicy:
    """Time-gated soft-deadline policy for wrapping up a turn before the hard limit."""

    enabled: bool = True
    soft_deadline_fraction: float = 0.8
    wrapup_reserve_s: float = 90.0
    min_wall_clock_s: float = 60.0
    interrupt_settle_s: float = 10.0

    def reserve_window_s(self, wall_clock_s: float) -> float:
        """Seconds reserved before the hard deadline for the wrap-up synthesis."""
        if not self.enabled or wall_clock_s < self.min_wall_clock_s:
            return 0.0
        fraction = min(1.0, max(0.05, self.soft_deadline_fraction))
        trigger_at = min(fraction * wall_clock_s, wall_clock_s - self.wrapup_reserve_s)
        reserve = wall_clock_s - trigger_at
        return max(0.0, min(reserve, 0.25 * wall_clock_s))


@dataclass(slots=True)
class StreamOutcome:
    """Result of one streamed OpenCode turn (completed, timed out, or paused)."""

    timed_out: bool
    since_ts: int
    pending_interaction: PendingInteraction | None = None
    remaining_wall_clock_s: float = 0.0
    worker_elapsed_s: float = 0.0
    wrapped_up: bool = False
    wrapup_at_s: float | None = None


def _now_ms() -> int:
    return int(time.time() * 1000)


def _first_text(payload: dict[str, Any], keys: tuple[str, ...], fallback: str) -> str:
    for key in keys:
        value = payload.get(key)
        if value:
            return str(value).strip()
    return fallback


def extract_error_text(payload: dict[str, Any]) -> str | None:
    """Extract an error string from an OpenCode session or message payload, if present."""
    err = payload.get("error")
    if isinstance(err, str) and err.strip():
        return err.strip()
    if isinstance(err, dict):
        data = err.get("data") if isinstance(err.get("data"), dict) else {}
        msg = data.get("message") or err.get("message") or err.get("name")
        return str(msg).strip() if msg else str(err)

    status = payload.get("status")
    if status == "error":
        return str(payload.get("message") or "OpenCode session reported error status")
    if isinstance(status, dict) and status.get("type") == "error":
        return _first_text(status, ("message", "error"), "OpenCode session reported error status")
    if payload.get("type") == "error":
        return _first_text(payload, ("message", "text"), "OpenCode session error")
    return None


async def send_interaction_reply(
    client: OpenCodeClient,
    *,
    session_id: str,
    interaction_kind: Literal["permission", "form"],
    request_id: str,
    directory: Path,
    decision: Literal["once", "always", "reject"] | None = None,
    answer: dict[str, Any] | None = None,
    message: str | None = None,
    cancel: bool = False,
    ignore_stale_form: bool = False,
) -> None:
    """Send a permission or form reply/cancellation to OpenCode."""
    if interaction_kind == "permission":
        eff_decision: Literal["once", "always", "reject"] = "reject" if cancel else (decision or "reject")
        await client.reply_permission(
            session_id,
            request_id,
            eff_decision,
            message=message,
            directory=directory,
        )
        return
    if cancel:
        with contextlib.suppress(OpenCodeHTTPError):
            await client.cancel_form(session_id, request_id, directory=directory)
        return
    try:
        await client.reply_form(session_id, request_id, answer or {}, directory=directory)
    except OpenCodeHTTPError as exc:
        if not (ignore_stale_form and exc.status_code in {404, 409}):
            raise


@dataclass(slots=True)
class _TurnClock:
    """Wall-clock, prompt timestamp, and interaction-pause bookkeeping for one turn."""

    started_at: float
    deadline: float
    since_ts: int
    poll_since_ts: int
    last_heartbeat_at: float
    last_poll_at: float
    interaction_wait_s: float = 0.0

    def remaining(self, now: float) -> float:
        return self.deadline - now

    def worker_elapsed(self, now: float) -> float:
        return max(0.0, now - self.started_at - self.interaction_wait_s)

    def record_interaction_wait(self, wait_s: float, now: float) -> None:
        self.interaction_wait_s += wait_s
        if wait_s > 0:
            self.deadline += wait_s
            self.last_heartbeat_at = now

    def apply_prompt_response(self, prompt_resp: dict[str, Any], *, wrapup: bool) -> None:
        time_obj = prompt_resp.get("time")
        created_ts = int(time_obj.get("created") or 0) if isinstance(time_obj, dict) else 0
        if not created_ts:
            return
        if wrapup:
            self.poll_since_ts = created_ts
        else:
            self.since_ts = created_ts
            self.poll_since_ts = created_ts


class _TurnStream:
    """Async lifecycle of one streamed turn: SSE, prompt task, wrap-up, and deadlines."""

    def __init__(
        self,
        runner: "TurnRunner",
        *,
        session_id: str,
        prompt_text: str | None,
        model: ModelSpec,
        wall_clock_s: float,
        budget_wall_clock_s: float,
        repo_root: Path,
        guard: TokenGuard,
        on_progress: ProgressCallback | None,
        on_interaction: InteractionCallback | None,
        initial_since_ts: int | None,
        daemon_handle: DaemonManager | None = None,
        auto_approve: bool = False,
    ) -> None:
        self._runner = runner
        self._client = runner.client
        self._daemon = daemon_handle if daemon_handle is not None else runner.daemon
        self._session_id = session_id
        self._prompt_text = prompt_text
        self._model = model
        self._wall_clock_s = float(wall_clock_s)
        self._budget_wall_clock_s = float(budget_wall_clock_s)
        self._repo_root = repo_root
        self._guard = guard
        self._on_progress = on_progress
        self._on_interaction = on_interaction
        # Never auto-approve when an interactive elicitation handler is active.
        self._auto_approve = bool(auto_approve) and on_interaction is None
        self._initial_since_ts = initial_since_ts

        policy = runner.budget_policy
        self._policy = policy
        self._reserve_s = policy.reserve_window_s(self._budget_wall_clock_s) if policy is not None else 0.0

        self._connected = asyncio.Event()
        self._stream_done = asyncio.Event()
        self._sse_ended = asyncio.Event()
        self._sse_task: asyncio.Task[None] | None = None
        self._prompt_task: asyncio.Task[dict[str, Any]] | None = None
        self._prompt_checked = True
        self._wrapup_prompt = False
        self._clock: _TurnClock | None = None
        self._hub = self._resolve_hub()
        self._use_hub = self._hub is not None

    def _resolve_hub(self) -> Any | None:
        """Return the shared `SSEHub` when the real handle-based client can use it.

        Tests and transports that inject `httpx` transports or override/instance-patch
        `client.stream_events` keep the legacy per-turn SSE path verbatim.
        """
        hub = getattr(self._daemon, "sse_hub", None)
        if hub is None:
            return None
        if not callable(getattr(hub, "subscribe", None)):
            return None
        if not callable(getattr(hub, "subscription", None)):
            return None
        client = self._client
        if not isinstance(client, OpenCodeClient):
            return None
        if client._transport is not None:
            return None
        if "stream_events" in vars(client):
            return None
        if type(client).stream_events is not OpenCodeClient.stream_events:
            return None
        return hub

    async def run(self) -> StreamOutcome:
        self._sse_task = self._start_sse()
        try:
            await self._await_sse_connected()
            self._clock = self._create_clock()
            if self._prompt_text is not None:
                await self._start_initial_prompt(self._prompt_text)

            early = await self._drive_loop()
            if early is not None:
                return early

            await self._await_final_prompt_result()
            now = time.monotonic()
            return self._outcome(now=now, remaining_wall_clock_s=max(0.0, self._clock.remaining(now)))
        except asyncio.CancelledError:
            with contextlib.suppress(Exception):
                await asyncio.shield(self._client.abort_session(self._session_id, directory=self._repo_root))
            raise
        finally:
            await self._cleanup()

    def _create_clock(self) -> _TurnClock:
        started = time.monotonic()
        since_ts = self._initial_since_ts if self._initial_since_ts is not None else _now_ms()
        guard = self._guard
        poll_since_ts = (
            guard.wrapup_since_ts
            if guard.wrapped_up and guard.wrapup_since_ts is not None
            else since_ts
        )
        return _TurnClock(
            started_at=started,
            deadline=started + self._wall_clock_s,
            since_ts=since_ts,
            poll_since_ts=poll_since_ts,
            last_heartbeat_at=started,
            last_poll_at=started,
        )

    async def _drive_loop(self) -> StreamOutcome | None:
        """Run until the turn completes, pauses, or times out. Returns an early outcome if any."""
        assert self._clock is not None
        while True:
            self._sync_prompt_timestamp()
            unhandled, wait_s = await self._drain_interactions()
            now = time.monotonic()
            self._clock.record_interaction_wait(wait_s, now)
            if unhandled is not None:
                return self._outcome(
                    now=now,
                    pending_interaction=unhandled,
                    remaining_wall_clock_s=max(1.0, self._clock.remaining(now)),
                )

            if self._stream_done.is_set() or self._guard.is_idle:
                return None

            if self._clock.remaining(now) <= 0:
                await self._abort()
                return self._outcome(timed_out=True, now=now)

            if self._reserve_s > 0 and not self._guard.wrapped_up and self._clock.remaining(now) <= self._reserve_s:
                await self._enter_wrapup(now)
                continue

            await self._heartbeat_if_due(now)

            poll_interval = self._poll_interval()
            if (now - self._clock.last_poll_at) >= poll_interval:
                self._clock.last_poll_at = now
                if await self._poll_session_state():
                    return None
                if not self._guard.interaction_queue.empty():
                    continue

            wait_slice = self._compute_wait_slice(time.monotonic(), poll_interval)
            await self._wait_for_next_signal(wait_slice=wait_slice)

    def _poll_interval(self) -> float:
        if self._sse_ended.is_set():
            return self._runner.broken_sse_poll_interval_s
        return self._runner.fallback_poll_interval_s

    def _last_activity_at(self) -> float:
        assert self._clock is not None
        return max(self._guard.last_event_at, self._clock.last_heartbeat_at)

    def _compute_wait_slice(self, now: float, poll_interval: float) -> float:
        assert self._clock is not None
        remaining = self._clock.remaining(now)
        next_poll_in = max(0.01, poll_interval - (now - self._clock.last_poll_at))
        wait_slice = min(remaining, next_poll_in)
        if self._on_progress is not None:
            next_hb_in = max(0.01, self._runner.heartbeat_interval_s - (now - self._last_activity_at()))
            wait_slice = min(wait_slice, next_hb_in)
        if self._reserve_s > 0 and not self._guard.wrapped_up:
            wait_slice = min(wait_slice, max(0.01, remaining - self._reserve_s))
        return wait_slice

    async def _heartbeat_if_due(self, now: float) -> None:
        if self._on_progress is None:
            return
        assert self._clock is not None
        if (now - self._last_activity_at()) >= self._runner.heartbeat_interval_s:
            await self._guard.emit_heartbeat(int(now - self._clock.started_at), self._on_progress)
            self._clock.last_heartbeat_at = time.monotonic()

    def _sync_prompt_timestamp(self) -> None:
        task = self._prompt_task
        if task is None or self._prompt_checked or not task.done():
            return
        self._record_prompt_result()

    async def _await_final_prompt_result(self) -> None:
        task = self._prompt_task
        if task is None or self._prompt_checked:
            return
        assert self._clock is not None
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(asyncio.shield(task), timeout=0.1)
        if task.done():
            self._record_prompt_result()

    def _record_prompt_result(self) -> None:
        assert self._clock is not None
        assert self._prompt_task is not None
        self._prompt_checked = True
        self._clock.apply_prompt_response(self._prompt_task.result(), wrapup=self._wrapup_prompt)

    @property
    def _effective_variant(self) -> str | None:
        return None if self._model.variant == "default" else self._model.variant

    async def _start_initial_prompt(self, prompt_text: str) -> None:
        if self._model.provider and self._model.id:
            await self._client.switch_model(
                self._session_id,
                provider=self._model.provider,
                model_id=self._model.id,
                variant=self._effective_variant,
                directory=self._repo_root,
            )
        self._prompt_task = self._create_prompt_task(prompt_text, timeout_s=self._wall_clock_s)
        self._prompt_checked = False

    def _create_prompt_task(
        self,
        text: str,
        *,
        timeout_s: float,
        auto_approve: bool | None = None,
    ) -> asyncio.Task[dict[str, Any]]:
        effective_auto_approve = self._auto_approve if auto_approve is None else bool(auto_approve)
        return asyncio.create_task(
            self._client.send_prompt(
                self._session_id,
                text,
                provider=self._model.provider,
                model_id=self._model.id,
                variant=self._effective_variant,
                auto_approve=effective_auto_approve,
                directory=self._repo_root,
                timeout=float(timeout_s),
            )
        )

    async def _drain_interactions(self) -> tuple[PendingInteraction | None, float]:
        """Drain queued interactions, returning `(unhandled_interaction, total_wait_elapsed_s)`."""
        total_wait = 0.0
        guard = self._guard
        while not guard.interaction_queue.empty():
            interaction = guard.interaction_queue.get_nowait()
            if guard.is_interaction_resolved(interaction.kind, interaction.request_id):
                continue
            if self._on_interaction is None:
                return interaction, total_wait
            handled, wait_elapsed = await self._dispatch_interaction_reply(interaction)
            total_wait += wait_elapsed
            if not handled:
                return interaction, total_wait
        return None, total_wait

    async def _dispatch_interaction_reply(
        self, interaction: PendingInteraction
    ) -> tuple[bool, float]:
        """Forward a pending interaction via `on_interaction`, returning `(handled, wait_elapsed_s)`."""
        assert self._on_interaction is not None
        wait_started_at = time.monotonic()
        resolution = await self._on_interaction(interaction)
        wait_elapsed = time.monotonic() - wait_started_at
        if not resolution.handled:
            return False, wait_elapsed

        self._guard.mark_interaction_resolved(interaction.kind, interaction.request_id)
        await send_interaction_reply(
            self._client,
            session_id=self._session_id,
            interaction_kind=interaction.kind,
            request_id=interaction.request_id,
            directory=self._repo_root,
            decision=resolution.decision,
            answer=resolution.answer,
            message=resolution.message,
            cancel=(interaction.kind == "form" and resolution.action != "accept"),
            ignore_stale_form=True,
        )
        return True, wait_elapsed

    async def _wait_for_next_signal(self, *, wait_slice: float) -> None:
        """Sleep until the next SSE completion, interaction, prompt completion, or timeout slice."""
        guard = self._guard
        prompt_task = self._prompt_task
        interaction_waiter = asyncio.create_task(guard.interaction_queue.get())
        waiters: list[asyncio.Task[Any]] = [
            asyncio.create_task(self._stream_done.wait()),
            interaction_waiter,
        ]
        if prompt_task is not None and not self._prompt_checked:
            waiters.append(prompt_task)
        if not self._sse_ended.is_set():
            waiters.append(asyncio.create_task(self._sse_ended.wait()))

        done, pending = await asyncio.wait(
            waiters,
            timeout=wait_slice,
            return_when=asyncio.FIRST_COMPLETED,
        )
        for task in pending:
            if task is not prompt_task:
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task

        dequeued_interaction: PendingInteraction | None = None
        for task in done:
            if task is interaction_waiter:
                with contextlib.suppress(asyncio.CancelledError):
                    dequeued_interaction = task.result()
            elif task is not prompt_task:
                with contextlib.suppress(asyncio.CancelledError):
                    await task

        if dequeued_interaction is not None:
            guard.interaction_queue.put_nowait(dequeued_interaction)

    async def _poll_session_state(self) -> bool:
        """Check daemon liveness, session error metadata, and turn messages as an SSE fallback."""
        assert self._clock is not None
        has_exited = getattr(self._daemon, "has_exited", None)
        if callable(has_exited) and has_exited():
            self._guard.record_error("OpenCode daemon exited unexpectedly while turn was running.")
            return True
        if await self._session_reports_terminal_error():
            return True
        await self._enqueue_pending_interactions()
        return await self._messages_report_terminal(self._clock.poll_since_ts)

    async def _session_reports_terminal_error(self) -> bool:
        try:
            session_meta = await self._client.get_session(
                self._session_id,
                directory=self._repo_root,
                verify_health=False,
                retry_on_disconnect=False,
            )
        except OpenCodeHTTPError as exc:
            if exc.status_code >= 500:
                self._guard.record_error(
                    f"OpenCode daemon session check failed ({exc.status_code}): {exc.message}"
                )
                return True
            return False
        sess_err = extract_error_text(session_meta) if session_meta else None
        if sess_err:
            self._guard.record_error(sess_err)
            return True
        return False

    async def _enqueue_pending_interactions(self) -> None:
        sources = (
            (self._client.list_permissions, parse_permission_interaction),
            (self._client.list_forms, parse_form_interaction),
        )
        for fetch, parse in sources:
            with contextlib.suppress(OpenCodeHTTPError):
                items = await fetch(
                    self._session_id,
                    directory=self._repo_root,
                    verify_health=False,
                    retry_on_disconnect=False,
                )
                for item in items:
                    interaction = parse(
                        item,
                        fallback_session_id=self._session_id,
                        extra_secrets=self._guard.extra_secrets,
                    )
                    if interaction is not None:
                        self._guard.enqueue_interaction(interaction)

    async def _messages_report_terminal(self, since_ts: int) -> bool:
        try:
            messages = await self._client.get_messages(
                self._session_id,
                directory=self._repo_root,
                verify_health=False,
                retry_on_disconnect=False,
            )
        except OpenCodeHTTPError as exc:
            if exc.status_code >= 500:
                self._guard.record_error(
                    f"OpenCode message poll failed ({exc.status_code}): {exc.message}"
                )
                return True
            return False

        for msg in messages:
            if not isinstance(msg, dict):
                continue
            created = (msg.get("time") or {}).get("created", 0) if isinstance(msg.get("time"), dict) else 0
            if since_ts and created and created < since_ts:
                continue
            msg_err = extract_error_text(msg)
            if msg_err:
                self._guard.record_error(msg_err)
                return True
            if msg.get("type") == "idle" and created >= since_ts:
                return True
        return False

    async def _enter_wrapup(self, now: float) -> None:
        """Abort the worker, reconnect SSE, and send the text-only wrap-up prompt."""
        assert self._clock is not None
        wrapup_at_s = self._budget_wall_clock_s - self._clock.remaining(now)
        await self._abort()

        settle_s = max(0.0, self._policy.interrupt_settle_s) if self._policy is not None else 0.0
        settle_deadline = time.monotonic() + settle_s
        while (
            not self._guard.is_idle
            and not self._sse_ended.is_set()
            and time.monotonic() < settle_deadline
        ):
            await asyncio.sleep(min(0.02, max(0.0, settle_deadline - time.monotonic())))

        await self._cancel_prompt_task()
        self._prompt_task = None
        await self._cancel_sse_task()

        wrapup_since_ts_ms = _now_ms()
        self._guard.begin_wrapup(wrapup_at_s=wrapup_at_s, since_ts_ms=wrapup_since_ts_ms)
        self._clock.poll_since_ts = wrapup_since_ts_ms
        await self._guard.emit_notice(
            f"-> [wrap-up] soft deadline reached at {int(wrapup_at_s)}s",
            self._on_progress,
        )

        self._reset_sse_events()
        self._sse_task = self._start_sse()
        await self._await_sse_connected()
        remaining_for_prompt = max(0.0, self._clock.remaining(time.monotonic()))
        self._prompt_task = self._create_prompt_task(
            build_wrapup_prompt(
                elapsed_s=int(wrapup_at_s),
                wall_clock_s=int(self._budget_wall_clock_s),
            ),
            timeout_s=remaining_for_prompt,
            auto_approve=False,
        )
        self._prompt_checked = False
        self._wrapup_prompt = True

    def _start_sse(self) -> asyncio.Task[None]:
        if self._use_hub:
            return asyncio.create_task(self._consume_hub_events())
        return asyncio.create_task(self._consume_sse())

    async def _consume_hub_events(self) -> None:
        hub = self._hub
        assert hub is not None
        daemon = self._daemon
        directory = getattr(daemon, "canonical_root", None) or self._repo_root
        stream_factory = lambda: self._client.stream_events_for_handle(daemon, directory=directory)
        try:
            async with hub.subscription(self._session_id, stream_factory=stream_factory) as events:
                async for event in events:
                    evt_type = event.get("type")
                    if evt_type == HUB_DISCONNECTED_EVENT:
                        # Enter the fast poll fallback while the hub reconnects; keep the
                        # subscription alive so events resume automatically after reconnect.
                        self._connected.set()
                        self._sse_ended.set()
                        continue
                    if evt_type == "server.connected":
                        self._sse_ended.clear()
                        self._connected.set()
                        continue
                    self._sse_ended.clear()
                    self._connected.set()
                    await self._guard.feed_event(event, on_progress=self._on_progress)
                    if self._guard.is_idle:
                        self._stream_done.set()
                        return
        except asyncio.CancelledError:
            raise
        except Exception:
            # Poll fallback below handles completion if the hub is unavailable.
            self._connected.set()
        finally:
            self._sse_ended.set()

    async def _consume_sse(self) -> None:
        try:
            async for event in self._client.stream_events(directory=self._repo_root):
                if event.get("type") == "server.connected":
                    self._connected.set()
                    continue
                self._connected.set()
                await self._guard.feed_event(event, on_progress=self._on_progress)
                if self._guard.is_idle:
                    self._stream_done.set()
                    return
        except asyncio.CancelledError:
            raise
        except Exception:
            # Poll fallback below handles completion if SSE closes or is unsupported.
            self._connected.set()
        finally:
            self._sse_ended.set()

    async def _await_sse_connected(self) -> None:
        hub = self._hub
        if hub is not None:
            connected_event = getattr(hub, "connected_event", None)
            if connected_event is not None:
                # Hub already connected: 2nd+ subscribers return immediately instead of stalling 1s.
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(connected_event.wait(), timeout=1.0)
                return
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(self._connected.wait(), timeout=1.0)

    def _reset_sse_events(self) -> None:
        self._connected = asyncio.Event()
        self._stream_done = asyncio.Event()
        self._sse_ended = asyncio.Event()

    async def _abort(self) -> None:
        with contextlib.suppress(Exception):
            await self._client.abort_session(self._session_id, directory=self._repo_root)

    async def _cancel_prompt_task(self) -> None:
        task = self._prompt_task
        if task is None or task.done():
            return
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError, Exception):
            await task

    async def _cancel_sse_task(self) -> None:
        task = self._sse_task
        if task is None:
            return
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task

    async def _cleanup(self) -> None:
        await self._cancel_prompt_task()
        await self._cancel_sse_task()

    def _outcome(
        self,
        *,
        now: float,
        timed_out: bool = False,
        pending_interaction: PendingInteraction | None = None,
        remaining_wall_clock_s: float = 0.0,
    ) -> StreamOutcome:
        assert self._clock is not None
        return StreamOutcome(
            timed_out=timed_out,
            since_ts=self._clock.since_ts,
            pending_interaction=pending_interaction,
            remaining_wall_clock_s=remaining_wall_clock_s,
            worker_elapsed_s=self._clock.worker_elapsed(now),
            wrapped_up=self._guard.wrapped_up,
            wrapup_at_s=self._guard.wrapup_at_s,
        )


class TurnRunner:
    """Own the transport-level lifecycle of one streamed OpenCode turn."""

    def __init__(
        self,
        daemon: Any,
        client: OpenCodeClient,
        *,
        heartbeat_interval_s: float = DEFAULT_HEARTBEAT_INTERVAL_S,
        fallback_poll_interval_s: float = DEFAULT_FALLBACK_POLL_INTERVAL_S,
        broken_sse_poll_interval_s: float = DEFAULT_BROKEN_SSE_POLL_INTERVAL_S,
        budget_policy: BudgetPolicy | None = None,
        auto_approve: bool = False,
    ) -> None:
        self.daemon = daemon
        self.client = client
        self.heartbeat_interval_s = heartbeat_interval_s
        self.fallback_poll_interval_s = fallback_poll_interval_s
        self.broken_sse_poll_interval_s = broken_sse_poll_interval_s
        self.budget_policy = budget_policy
        self.auto_approve = bool(auto_approve)

    async def run_streamed(
        self,
        *,
        session_id: str,
        prompt_text: str | None,
        model: ModelSpec,
        wall_clock_s: float,
        repo_root: Path,
        guard: TokenGuard,
        on_progress: ProgressCallback | None,
        on_interaction: InteractionCallback | None = None,
        initial_since_ts: int | None = None,
        budget_wall_clock_s: float | None = None,
        daemon_handle: DaemonManager | None = None,
        auto_approve: bool | None = None,
    ) -> StreamOutcome:
        """Connect SSE, send a prompt when provided, handle interactions, and wait with poll fallback."""
        budget_s = float(wall_clock_s if budget_wall_clock_s is None else budget_wall_clock_s)
        effective_auto_approve = self.auto_approve if auto_approve is None else bool(auto_approve)
        return await _TurnStream(
            self,
            session_id=session_id,
            prompt_text=prompt_text,
            model=model,
            wall_clock_s=wall_clock_s,
            budget_wall_clock_s=budget_s,
            repo_root=repo_root,
            guard=guard,
            on_progress=on_progress,
            on_interaction=on_interaction,
            initial_since_ts=initial_since_ts,
            daemon_handle=daemon_handle,
            auto_approve=effective_auto_approve,
        ).run()

    async def fetch_session_records(
        self, session_id: str, repo_root: Path
    ) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        """Fetch best-effort transcript and session metadata for finalization."""
        messages: list[dict[str, Any]] = []
        session_meta: dict[str, Any] = {}
        with contextlib.suppress(OpenCodeHTTPError):
            messages = await self.client.get_messages(session_id, directory=repo_root)
        with contextlib.suppress(OpenCodeHTTPError):
            session_meta = await self.client.get_session(session_id, directory=repo_root)
        return messages, session_meta
