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
        msg = status.get("message") or status.get("error")
        return str(msg).strip() if msg else "OpenCode session reported error status"

    if payload.get("type") == "error":
        msg = payload.get("message") or payload.get("text")
        return str(msg).strip() if msg else "OpenCode session error"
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


class TurnRunner:
    """Own the transport-level lifecycle of one streamed OpenCode turn."""

    def __init__(
        self,
        daemon: DaemonManager,
        client: OpenCodeClient,
        *,
        heartbeat_interval_s: float = DEFAULT_HEARTBEAT_INTERVAL_S,
        fallback_poll_interval_s: float = DEFAULT_FALLBACK_POLL_INTERVAL_S,
        broken_sse_poll_interval_s: float = DEFAULT_BROKEN_SSE_POLL_INTERVAL_S,
        budget_policy: BudgetPolicy | None = None,
    ) -> None:
        self.daemon = daemon
        self.client = client
        self.heartbeat_interval_s = heartbeat_interval_s
        self.fallback_poll_interval_s = fallback_poll_interval_s
        self.broken_sse_poll_interval_s = broken_sse_poll_interval_s
        self.budget_policy = budget_policy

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
    ) -> StreamOutcome:
        """Connect SSE, send a prompt when provided, handle interactions, and wait with poll fallback."""
        if budget_wall_clock_s is None:
            budget_wall_clock_s = float(wall_clock_s)
        budget_wall_clock_s = float(budget_wall_clock_s)
        policy = self.budget_policy
        reserve = policy.reserve_window_s(budget_wall_clock_s) if policy is not None else 0.0

        connected_evt = asyncio.Event()
        stream_done = asyncio.Event()
        sse_ended_evt = asyncio.Event()

        async def _consume_sse(
            connected: asyncio.Event,
            done: asyncio.Event,
            ended: asyncio.Event,
        ) -> None:
            try:
                async for event in self.client.stream_events(directory=repo_root):
                    if event.get("type") == "server.connected":
                        connected.set()
                        continue
                    connected.set()
                    await guard.feed_event(event, on_progress=on_progress)
                    if guard.is_idle:
                        done.set()
                        return
            except asyncio.CancelledError:
                raise
            except Exception:
                # Poll fallback below handles completion if SSE closes or is unsupported.
                connected.set()
            finally:
                ended.set()

        sse_task = asyncio.create_task(_consume_sse(connected_evt, stream_done, sse_ended_evt))
        prompt_task: asyncio.Task[dict[str, Any]] | None = None
        wrapup_prompt = False
        try:
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(connected_evt.wait(), timeout=1.0)

            turn_started_at = time.monotonic()
            since_ts = initial_since_ts if initial_since_ts is not None else int(time.time() * 1000)
            poll_since_ts = (
                guard.wrapup_since_ts
                if guard.wrapped_up and guard.wrapup_since_ts is not None
                else since_ts
            )

            if prompt_text is not None:
                effective_variant = None if model.variant == "default" else model.variant
                if model.provider and model.id:
                    await self.client.switch_model(
                        session_id,
                        provider=model.provider,
                        model_id=model.id,
                        variant=effective_variant,
                        directory=repo_root,
                    )
                prompt_task = asyncio.create_task(
                    self.client.send_prompt(
                        session_id,
                        prompt_text,
                        provider=model.provider,
                        model_id=model.id,
                        variant=effective_variant,
                        directory=repo_root,
                        timeout=float(wall_clock_s),
                    )
                )
                prompt_checked = False
            else:
                prompt_checked = True

            last_heartbeat_at = turn_started_at
            last_poll_at = turn_started_at
            deadline = turn_started_at + float(wall_clock_s)
            total_interaction_wait = 0.0

            while True:
                if prompt_task is not None and prompt_task.done() and not prompt_checked:
                    prompt_checked = True
                    prompt_resp = prompt_task.result()
                    created_ts = int((prompt_resp.get("time") or {}).get("created") or 0)
                    if created_ts:
                        if wrapup_prompt:
                            poll_since_ts = created_ts
                        else:
                            since_ts = created_ts
                            poll_since_ts = created_ts

                unhandled, wait_elapsed = await self._drain_interactions(
                    session_id=session_id,
                    repo_root=repo_root,
                    guard=guard,
                    on_interaction=on_interaction,
                )
                total_interaction_wait += wait_elapsed
                if wait_elapsed > 0:
                    deadline += wait_elapsed
                    last_heartbeat_at = time.monotonic()
                if unhandled is not None:
                    return StreamOutcome(
                        timed_out=False,
                        since_ts=since_ts,
                        pending_interaction=unhandled,
                        remaining_wall_clock_s=max(1.0, deadline - time.monotonic()),
                        worker_elapsed_s=max(
                            0.0, time.monotonic() - turn_started_at - total_interaction_wait
                        ),
                        wrapped_up=guard.wrapped_up,
                        wrapup_at_s=guard.wrapup_at_s,
                    )

                if stream_done.is_set() or guard.is_idle:
                    break

                now = time.monotonic()
                remaining = deadline - now
                if remaining <= 0:
                    with contextlib.suppress(Exception):
                        await self.client.abort_session(session_id, directory=repo_root)
                    return StreamOutcome(
                        timed_out=True,
                        since_ts=since_ts,
                        worker_elapsed_s=max(
                            0.0, time.monotonic() - turn_started_at - total_interaction_wait
                        ),
                        wrapped_up=guard.wrapped_up,
                        wrapup_at_s=guard.wrapup_at_s,
                    )

                if reserve > 0 and not guard.wrapped_up and remaining <= reserve:
                    wrapup_at_s = budget_wall_clock_s - remaining
                    with contextlib.suppress(Exception):
                        await self.client.abort_session(session_id, directory=repo_root)

                    settle_s = max(0.0, policy.interrupt_settle_s) if policy is not None else 0.0
                    settle_deadline = time.monotonic() + settle_s
                    while (
                        not guard.is_idle
                        and not sse_ended_evt.is_set()
                        and time.monotonic() < settle_deadline
                    ):
                        await asyncio.sleep(min(0.02, max(0.0, settle_deadline - time.monotonic())))

                    if prompt_task is not None and not prompt_task.done():
                        prompt_task.cancel()
                        with contextlib.suppress(asyncio.CancelledError, Exception):
                            await prompt_task
                    prompt_task = None

                    sse_task.cancel()
                    with contextlib.suppress(asyncio.CancelledError):
                        await sse_task

                    wrapup_since_ts_ms = int(time.time() * 1000)
                    guard.begin_wrapup(wrapup_at_s=wrapup_at_s, since_ts_ms=wrapup_since_ts_ms)
                    poll_since_ts = wrapup_since_ts_ms

                    await guard.emit_notice(
                        f"-> [wrap-up] soft deadline reached at {int(wrapup_at_s)}s",
                        on_progress,
                    )

                    connected_evt = asyncio.Event()
                    stream_done = asyncio.Event()
                    sse_ended_evt = asyncio.Event()
                    sse_task = asyncio.create_task(
                        _consume_sse(connected_evt, stream_done, sse_ended_evt)
                    )
                    with contextlib.suppress(TimeoutError):
                        await asyncio.wait_for(connected_evt.wait(), timeout=1.0)

                    effective_variant = None if model.variant == "default" else model.variant
                    remaining_for_prompt = max(0.0, deadline - time.monotonic())
                    prompt_task = asyncio.create_task(
                        self.client.send_prompt(
                            session_id,
                            build_wrapup_prompt(
                                elapsed_s=int(wrapup_at_s),
                                wall_clock_s=int(budget_wall_clock_s),
                            ),
                            provider=model.provider,
                            model_id=model.id,
                            variant=effective_variant,
                            directory=repo_root,
                            timeout=remaining_for_prompt,
                        )
                    )
                    prompt_checked = False
                    wrapup_prompt = True
                    continue

                if on_progress is not None:
                    last_activity = max(guard.last_event_at, last_heartbeat_at)
                    if (now - last_activity) >= self.heartbeat_interval_s:
                        await guard.emit_heartbeat(int(now - turn_started_at), on_progress)
                        last_heartbeat_at = time.monotonic()

                poll_interval = (
                    self.broken_sse_poll_interval_s
                    if sse_ended_evt.is_set()
                    else self.fallback_poll_interval_s
                )
                if (now - last_poll_at) >= poll_interval:
                    last_poll_at = now
                    if await self._poll_session_state(session_id, poll_since_ts, repo_root, guard):
                        break
                    if not guard.interaction_queue.empty():
                        continue

                next_poll_in = max(0.01, poll_interval - (time.monotonic() - last_poll_at))
                wait_slice = min(remaining, next_poll_in)
                if on_progress is not None:
                    last_activity = max(guard.last_event_at, last_heartbeat_at)
                    next_hb_in = max(0.01, self.heartbeat_interval_s - (time.monotonic() - last_activity))
                    wait_slice = min(wait_slice, next_hb_in)
                if reserve > 0 and not guard.wrapped_up:
                    wait_slice = min(wait_slice, max(0.01, remaining - reserve))

                await self._wait_for_next_signal(
                    stream_done=stream_done,
                    sse_ended_evt=sse_ended_evt,
                    guard=guard,
                    prompt_task=prompt_task,
                    prompt_checked=prompt_checked,
                    wait_slice=wait_slice,
                )

            if prompt_task is not None and not prompt_checked:
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(asyncio.shield(prompt_task), timeout=0.1)
                if prompt_task.done():
                    prompt_resp = prompt_task.result()
                    created_ts = int((prompt_resp.get("time") or {}).get("created") or 0)
                    if created_ts:
                        if wrapup_prompt:
                            poll_since_ts = created_ts
                        else:
                            since_ts = created_ts
                            poll_since_ts = created_ts

            return StreamOutcome(
                timed_out=False,
                since_ts=since_ts,
                remaining_wall_clock_s=max(0.0, deadline - time.monotonic()),
                worker_elapsed_s=max(
                    0.0, time.monotonic() - turn_started_at - total_interaction_wait
                ),
                wrapped_up=guard.wrapped_up,
                wrapup_at_s=guard.wrapup_at_s,
            )
        except asyncio.CancelledError:
            with contextlib.suppress(Exception):
                await asyncio.shield(self.client.abort_session(session_id, directory=repo_root))
            raise
        finally:
            if prompt_task is not None and not prompt_task.done():
                prompt_task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await prompt_task
            sse_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await sse_task

    async def _drain_interactions(
        self,
        *,
        session_id: str,
        repo_root: Path,
        guard: TokenGuard,
        on_interaction: InteractionCallback | None,
    ) -> tuple[PendingInteraction | None, float]:
        """Drain queued interactions, returning `(unhandled_interaction, total_wait_elapsed_s)`."""
        total_wait = 0.0
        while not guard.interaction_queue.empty():
            interaction = guard.interaction_queue.get_nowait()
            if guard.is_interaction_resolved(interaction.kind, interaction.request_id):
                continue
            if on_interaction is None:
                return interaction, total_wait
            handled, wait_elapsed = await self._dispatch_interaction_reply(
                session_id=session_id,
                interaction=interaction,
                on_interaction=on_interaction,
                repo_root=repo_root,
                guard=guard,
            )
            total_wait += wait_elapsed
            if not handled:
                return interaction, total_wait
        return None, total_wait

    async def _wait_for_next_signal(
        self,
        *,
        stream_done: asyncio.Event,
        sse_ended_evt: asyncio.Event,
        guard: TokenGuard,
        prompt_task: asyncio.Task[dict[str, Any]] | None,
        prompt_checked: bool,
        wait_slice: float,
    ) -> None:
        """Sleep until the next SSE completion, interaction, prompt completion, or timeout slice."""
        interaction_waiter = asyncio.create_task(guard.interaction_queue.get())
        waiters: list[asyncio.Task[Any]] = [
            asyncio.create_task(stream_done.wait()),
            interaction_waiter,
        ]
        if prompt_task is not None and not prompt_checked:
            waiters.append(prompt_task)
        if not sse_ended_evt.is_set():
            waiters.append(asyncio.create_task(sse_ended_evt.wait()))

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

    async def _dispatch_interaction_reply(
        self,
        *,
        session_id: str,
        interaction: PendingInteraction,
        on_interaction: InteractionCallback,
        repo_root: Path,
        guard: TokenGuard,
    ) -> tuple[bool, float]:
        """Forward a pending interaction via `on_interaction`, returning `(handled, wait_elapsed_s)`."""
        wait_started_at = time.monotonic()
        resolution = await on_interaction(interaction)
        wait_elapsed = time.monotonic() - wait_started_at
        if not resolution.handled:
            return False, wait_elapsed

        guard.mark_interaction_resolved(interaction.kind, interaction.request_id)
        await send_interaction_reply(
            self.client,
            session_id=session_id,
            interaction_kind=interaction.kind,
            request_id=interaction.request_id,
            directory=repo_root,
            decision=resolution.decision,
            answer=resolution.answer,
            message=resolution.message,
            cancel=(interaction.kind == "form" and resolution.action != "accept"),
            ignore_stale_form=True,
        )
        return True, wait_elapsed

    async def _poll_session_state(
        self,
        session_id: str,
        since_ts: int,
        repo_root: Path,
        guard: TokenGuard,
    ) -> bool:
        """Check daemon liveness, session error metadata, and turn messages as an SSE fallback."""
        if self.daemon.has_exited():
            guard.record_error("OpenCode daemon exited unexpectedly while turn was running.")
            return True

        try:
            session_meta = await self.client.get_session(
                session_id,
                directory=repo_root,
                verify_health=False,
                retry_on_disconnect=False,
            )
        except OpenCodeHTTPError as exc:
            if exc.status_code >= 500:
                guard.record_error(f"OpenCode daemon session check failed ({exc.status_code}): {exc.message}")
                return True
            session_meta = {}

        if session_meta:
            sess_err = extract_error_text(session_meta)
            if sess_err:
                guard.record_error(sess_err)
                return True

        with contextlib.suppress(OpenCodeHTTPError):
            perms = await self.client.list_permissions(
                session_id,
                directory=repo_root,
                verify_health=False,
                retry_on_disconnect=False,
            )
            for item in perms:
                interaction = parse_permission_interaction(
                    item,
                    fallback_session_id=session_id,
                    extra_secrets=guard.extra_secrets,
                )
                if interaction is not None:
                    guard.enqueue_interaction(interaction)

        with contextlib.suppress(OpenCodeHTTPError):
            forms = await self.client.list_forms(
                session_id,
                directory=repo_root,
                verify_health=False,
                retry_on_disconnect=False,
            )
            for item in forms:
                interaction = parse_form_interaction(
                    item,
                    fallback_session_id=session_id,
                    extra_secrets=guard.extra_secrets,
                )
                if interaction is not None:
                    guard.enqueue_interaction(interaction)

        try:
            messages = await self.client.get_messages(
                session_id,
                directory=repo_root,
                verify_health=False,
                retry_on_disconnect=False,
            )
        except OpenCodeHTTPError as exc:
            if exc.status_code >= 500:
                guard.record_error(f"OpenCode message poll failed ({exc.status_code}): {exc.message}")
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
                guard.record_error(msg_err)
                return True
            if msg.get("type") == "idle" and created >= since_ts:
                return True
        return False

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
