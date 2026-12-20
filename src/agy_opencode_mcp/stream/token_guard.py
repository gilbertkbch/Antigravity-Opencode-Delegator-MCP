"""Real-time streaming Token Guard: suppresses verbose tool dumps and caps output."""

from __future__ import annotations

import asyncio
import time
from collections.abc import Awaitable, Callable, Iterable, Iterator
from dataclasses import dataclass, field
from typing import Any

from ..contract.models import PendingInteraction, TokenUsage
from .interactions import parse_form_interaction, parse_permission_interaction
from .sanitize import sanitize_text

ProgressCallback = Callable[[float, str], Awaitable[None]]


@dataclass(slots=True)
class StreamedTurnCapture:
    """Aggregated turn output captured mid-stream and reconciled after completion."""

    summary: str
    breadcrumbs: list[str]
    tool_trace: list[str]
    token_usage: TokenUsage
    truncated: bool


def _extract_usage_fields(container: dict[str, Any]) -> tuple[tuple[int, int, int] | None, float]:
    """Return `((input, output, reasoning), cost)` from a message or session metadata dict."""
    tokens = container.get("tokens")
    counts: tuple[int, int, int] | None = None
    if isinstance(tokens, dict):
        counts = (
            int(tokens.get("input") or 0),
            int(tokens.get("output") or 0),
            int(tokens.get("reasoning") or 0),
        )
    return counts, float(container.get("cost") or 0.0)


@dataclass(slots=True)
class _UsageAccumulator:
    input: int = 0
    output: int = 0
    reasoning: int = 0
    cost: float = 0.0

    def add_message(self, msg: dict[str, Any]) -> None:
        counts, cost = _extract_usage_fields(msg)
        if counts is not None:
            self.input += counts[0]
            self.output += counts[1]
            self.reasoning += counts[2]
        if msg.get("cost") is not None:
            self.cost += cost

    def build(self) -> TokenUsage:
        return TokenUsage(
            input=self.input,
            output=self.output,
            reasoning=self.reasoning,
            cost_usd=round(self.cost, 6),
        )


def _extract_session_id(event: dict[str, Any]) -> str | None:
    if isinstance(event.get("sessionID"), str):
        return event["sessionID"]
    for key in ("data", "properties"):
        sub = event.get(key)
        if not isinstance(sub, dict):
            continue
        for candidate in (sub, sub.get("part"), sub.get("info"), sub.get("form")):
            if isinstance(candidate, dict) and isinstance(candidate.get("sessionID"), str):
                return candidate["sessionID"]
    return None


# Public alias used by `SSEHub` for strict per-session routing.
extract_event_session_id = _extract_session_id


def _format_tool_breadcrumb(tool_name: str, args: dict[str, Any] | None) -> str:
    target = ""
    if isinstance(args, dict):
        for key in ("filePath", "path", "file", "pattern", "command", "cmd"):
            val = args.get(key)
            if isinstance(val, str) and val.strip():
                target = val.strip().splitlines()[0][:80]
                break
    return f"-> [{tool_name}] {target}".strip()


def _extract_sse_error(data: dict[str, Any]) -> str:
    """Extract a readable error message from `session.error` or `session.execution.failed`."""
    err = data.get("error")
    if isinstance(err, dict):
        nested = err.get("data") if isinstance(err.get("data"), dict) else {}
        msg = nested.get("message") or err.get("message") or err.get("type") or err.get("name") or str(err)
        msg_str = str(msg).strip() or "OpenCode session error"
        status = err.get("status")
        if isinstance(status, int) and str(status) not in msg_str:
            return f"HTTP {status}: {msg_str}"
        return msg_str
    if isinstance(err, str) and err.strip():
        return err.strip()
    msg = data.get("message")
    if isinstance(msg, str) and msg.strip():
        return msg.strip()
    return "OpenCode session error"


def _is_within_turn(msg: dict[str, Any], since_ts: int | float) -> bool:
    time_obj = msg.get("time")
    created = time_obj.get("created", 0) if isinstance(time_obj, dict) else 0
    return not (since_ts and created and created < since_ts)


def _message_created_ts(msg: dict[str, Any]) -> float | None:
    """Return the message's numeric `time.created` timestamp, if present."""
    time_obj = msg.get("time")
    if not isinstance(time_obj, dict):
        return None
    created = time_obj.get("created")
    if isinstance(created, (int, float)) and not isinstance(created, bool):
        return float(created)
    return None


def _extract_assistant_blocks(
    msg: dict[str, Any], extra_secrets: Iterable[str]
) -> tuple[list[str], list[str]]:
    """Return `(text_blocks, tool_breadcrumbs)` from one assistant message."""
    texts: list[str] = []
    crumbs: list[str] = []
    content = msg.get("content")
    if not isinstance(content, list):
        return texts, crumbs
    for block in content:
        if not isinstance(block, dict):
            continue
        btype = block.get("type")
        if btype == "text" and isinstance(block.get("text"), str) and block["text"].strip():
            texts.append(block["text"].strip())
        elif btype == "tool":
            tool_name = str(block.get("tool") or block.get("name") or "tool")
            state = block.get("state") if isinstance(block.get("state"), dict) else {}
            args = state.get("input") if isinstance(state.get("input"), dict) else block.get("input")
            crumb = sanitize_text(
                _format_tool_breadcrumb(tool_name, args if isinstance(args, dict) else None),
                extra_secrets,
            )
            crumbs.append(crumb)
    return texts, crumbs


def _iter_assistant_turns(
    messages: list[dict[str, Any]],
    since_ts: int | float,
    extra_secrets: Iterable[str],
) -> Iterator[tuple[dict[str, Any], list[str], list[str]]]:
    """Yield `(message, text_blocks, tool_breadcrumbs)` for assistant messages within the turn."""
    for msg in messages:
        if not isinstance(msg, dict) or msg.get("type") != "assistant":
            continue
        if not _is_within_turn(msg, since_ts):
            continue
        texts, crumbs = _extract_assistant_blocks(msg, extra_secrets)
        yield msg, texts, crumbs


@dataclass(slots=True)
class TokenGuard:
    """Processes OpenCode SSE events live, suppresses tool noise, and caps final summaries."""

    session_id: str
    max_output_chars: int = 5000
    extra_secrets: Iterable[str] = field(default_factory=tuple)
    min_progress_interval_s: float = 0.5

    _assistant_chunks: list[str] = field(default_factory=list)
    _assistant_joined: str | None = None
    _assistant_joined_count: int = 0
    _breadcrumbs: list[str] = field(default_factory=list)
    _tool_trace: list[str] = field(default_factory=list)
    _seen_tool_calls: set[str] = field(default_factory=set)
    _last_breadcrumb: str = ""
    _last_progress_at: float = 0.0
    _last_event_at: float = field(default_factory=time.monotonic)
    _progress_counter: float = 0.0
    _is_idle: bool = False
    _interrupted: bool = False
    _error_message: str | None = None
    _wrapup_at_s: float | None = None
    _wrapup_since_ts: int | None = None
    _wrapup_chunk_index: int = 0
    _interaction_queue: asyncio.Queue[PendingInteraction] = field(default_factory=asyncio.Queue)
    _seen_interactions: set[tuple[str, str]] = field(default_factory=set)
    _resolved_interactions: set[tuple[str, str]] = field(default_factory=set)

    @property
    def interaction_queue(self) -> asyncio.Queue[PendingInteraction]:
        """Queue of pending OpenCode permission/form interactions for this session."""
        return self._interaction_queue

    def enqueue_interaction(self, interaction: PendingInteraction) -> bool:
        """Enqueue a pending interaction once per `(kind, request_id)`."""
        key = (interaction.kind, interaction.request_id)
        if key in self._seen_interactions or key in self._resolved_interactions:
            return False
        self._seen_interactions.add(key)
        self._interaction_queue.put_nowait(interaction)
        return True

    def mark_interaction_resolved(self, kind: str, request_id: str) -> None:
        """Record that an interaction was answered or cancelled."""
        if request_id:
            self._resolved_interactions.add((kind, request_id))

    def is_interaction_resolved(self, kind: str, request_id: str) -> bool:
        """Whether `(kind, request_id)` has already been answered or cancelled."""
        return (kind, request_id) in self._resolved_interactions

    @property
    def is_idle(self) -> bool:
        """Whether the stream observed turn completion/idle for `session_id`."""
        return self._is_idle

    @property
    def is_interrupted(self) -> bool:
        """Whether the stream observed an explicit execution interruption."""
        return self._interrupted

    @property
    def error_message(self) -> str | None:
        return self._error_message

    @property
    def wrapped_up(self) -> bool:
        """Whether a soft-deadline wrap-up has begun for this logical turn."""
        return self._wrapup_since_ts is not None

    @property
    def wrapup_at_s(self) -> float | None:
        """Elapsed seconds at which the soft-deadline wrap-up fired, if any."""
        return self._wrapup_at_s

    @property
    def wrapup_since_ts(self) -> int | None:
        """Millisecond timestamp when the wrap-up prompt was initiated, if any."""
        return self._wrapup_since_ts

    def begin_wrapup(self, *, wrapup_at_s: float, since_ts_ms: int) -> None:
        """Record soft-deadline wrap-up state and clear governor-caused abort/error flags."""
        self._wrapup_at_s = wrapup_at_s
        self._wrapup_since_ts = since_ts_ms
        self._wrapup_chunk_index = len(self._assistant_chunks)
        self._is_idle = False
        self._interrupted = False
        self._error_message = None

    @property
    def last_event_at(self) -> float:
        """Monotonic timestamp of the most recent SSE event processed for this session."""
        return self._last_event_at

    def record_error(self, message: str) -> None:
        """Record a sanitized error detected outside SSE and mark the turn idle."""
        self._error_message = sanitize_text(message, self.extra_secrets)
        self._is_idle = True

    async def emit_heartbeat(self, elapsed_s: int, on_progress: ProgressCallback | None) -> None:
        """Emit a periodic progress heartbeat when SSE has been quiet."""
        if on_progress is None:
            return
        self._last_progress_at = time.monotonic()
        self._progress_counter += 1.0
        await on_progress(
            self._progress_counter,
            f"-> [heartbeat] OpenCode session {self.session_id} working ({elapsed_s}s elapsed)",
        )

    async def emit_notice(self, message: str, on_progress: ProgressCallback | None) -> None:
        """Emit an unthrottled progress notice with a monotonically increasing progress value."""
        if on_progress is None:
            return
        self._last_progress_at = time.monotonic()
        self._last_breadcrumb = message
        self._progress_counter += 1.0
        await on_progress(self._progress_counter, sanitize_text(message, self.extra_secrets))

    @staticmethod
    def _event_data(event: dict[str, Any]) -> dict[str, Any]:
        data = event.get("data") if isinstance(event.get("data"), dict) else event.get("properties")
        return data if isinstance(data, dict) else {}

    async def feed_event(
        self,
        event: dict[str, Any],
        on_progress: ProgressCallback | None = None,
    ) -> None:
        """Inspect one parsed SSE event in real time, suppressing bulk tool dumps."""
        evt_session = extract_event_session_id(event)
        # Strict session routing (v0.4.0): session-less events are handled centrally by SSEHub
        # and must never mutate a turn's guard.
        if evt_session != self.session_id:
            return

        self._last_event_at = time.monotonic()
        evt_type = str(event.get("type", ""))
        data = self._event_data(event)

        if self._apply_lifecycle_event(evt_type, data):
            return
        if await self._handle_interaction_event(evt_type, data, on_progress):
            return
        await self._handle_part_event(evt_type, data, on_progress)

    def _apply_lifecycle_event(self, evt_type: str, data: dict[str, Any]) -> bool:
        """Update idle/error/interrupted state for turn lifecycle events."""
        if evt_type in {"session.idle", "message.idle"}:
            self._is_idle = True
            return True
        if evt_type == "session.status":
            status = data.get("status")
            if status == "idle" or (isinstance(status, dict) and status.get("type") == "idle"):
                self._is_idle = True
                return True
            return False
        if evt_type in {"session.error", "session.execution.failed"}:
            self._error_message = sanitize_text(_extract_sse_error(data), self.extra_secrets)
            self._is_idle = True
            return True
        if evt_type == "session.execution.interrupted":
            self._interrupted = True
            self._is_idle = True
            return True
        return False

    async def _handle_interaction_event(
        self,
        evt_type: str,
        data: dict[str, Any],
        on_progress: ProgressCallback | None,
    ) -> bool:
        if evt_type == "permission.asked":
            await self._enqueue_parsed_interaction(
                parse_permission_interaction, data, "permission", on_progress
            )
            return True
        if evt_type == "permission.replied":
            req_id = str(data.get("requestID") or data.get("id") or "").strip()
            self.mark_interaction_resolved("permission", req_id)
            return True
        if evt_type == "form.created":
            await self._enqueue_parsed_interaction(parse_form_interaction, data, "form", on_progress)
            return True
        if evt_type in {"form.replied", "form.cancelled"}:
            form_id = str(data.get("id") or "").strip()
            self.mark_interaction_resolved("form", form_id)
            return True
        return False

    async def _enqueue_parsed_interaction(
        self,
        parser: Callable[..., PendingInteraction | None],
        data: dict[str, Any],
        label: str,
        on_progress: ProgressCallback | None,
    ) -> None:
        interaction = parser(
            data,
            fallback_session_id=self.session_id,
            extra_secrets=self.extra_secrets,
        )
        if interaction is not None and self.enqueue_interaction(interaction):
            await self._maybe_emit_progress(f"-> [{label}] {interaction.title}", on_progress)

    async def _handle_part_event(
        self,
        evt_type: str,
        data: dict[str, Any],
        on_progress: ProgressCallback | None,
    ) -> None:
        """Process live message-part updates without buffering large tool outputs."""
        part = data.get("part") if isinstance(data.get("part"), dict) else data
        part_type = str(part.get("type", ""))

        if part_type == "tool" or evt_type.startswith("tool."):
            await self._record_tool_part(part, on_progress)
            return
        if part_type == "text":
            self._record_text_part(data, part)

    async def _record_tool_part(
        self,
        part: dict[str, Any],
        on_progress: ProgressCallback | None,
    ) -> None:
        tool_name = str(part.get("tool") or part.get("name") or "tool")
        call_id = str(part.get("callID") or part.get("id") or "")
        state = part.get("state") if isinstance(part.get("state"), dict) else {}
        args = state.get("input") if isinstance(state.get("input"), dict) else part.get("input")
        if not isinstance(args, dict):
            args = None

        breadcrumb = sanitize_text(_format_tool_breadcrumb(tool_name, args), self.extra_secrets)
        trace_key = call_id or breadcrumb
        if trace_key in self._seen_tool_calls:
            return
        self._seen_tool_calls.add(trace_key)
        self._breadcrumbs.append(breadcrumb)
        self._tool_trace.append(breadcrumb)
        await self._maybe_emit_progress(breadcrumb, on_progress)
        # Tool output (raw file dumps, command stdout) is intentionally NOT added to _assistant_chunks.

    def _assistant_text(self) -> str:
        """Return the joined streamed text, re-joining only when chunks changed since the last call."""
        count = len(self._assistant_chunks)
        if self._assistant_joined is None or self._assistant_joined_count != count:
            self._assistant_joined = "".join(self._assistant_chunks)
            self._assistant_joined_count = count
        return self._assistant_joined

    def _replace_assistant_text(self, text: str) -> None:
        """Normalize the buffer to a single chunk and refresh the joined-text cache."""
        self._assistant_chunks = [text]
        self._assistant_joined = text
        self._assistant_joined_count = 1

    def _record_text_part(self, data: dict[str, Any], part: dict[str, Any]) -> None:
        delta = data.get("delta")
        if isinstance(delta, str) and delta:
            self._assistant_chunks.append(delta)
            self._assistant_joined = None
            return
        text_val = part.get("text")
        if not isinstance(text_val, str) or not text_val:
            return
        # Snapshot update: replace if it supersedes prior streamed text, else append.
        if not self._assistant_chunks:
            self._replace_assistant_text(text_val)
            return
        if text_val.startswith(self._assistant_text()):
            self._replace_assistant_text(text_val)

    async def _maybe_emit_progress(self, message: str, on_progress: ProgressCallback | None) -> None:
        if on_progress is None or message == self._last_breadcrumb:
            return
        now = time.monotonic()
        if (now - self._last_progress_at) < self.min_progress_interval_s:
            return
        self._last_progress_at = now
        self._last_breadcrumb = message
        self._progress_counter += 1.0
        await on_progress(self._progress_counter, message)

    def _resolve_message_parts(
        self,
        messages: list[dict[str, Any]],
        since_ts: int | float,
    ) -> tuple[list[str], list[str], TokenUsage]:
        wrapup_since = self._wrapup_since_ts
        if wrapup_since is None:
            return extract_turn_from_messages(
                messages,
                since_ts=since_ts,
                extra_secrets=self.extra_secrets,
            )
        usage = _UsageAccumulator()
        trace: list[str] = []
        post_texts: list[str] = []
        earlier_texts: list[str] = []
        for msg, texts, crumbs in _iter_assistant_turns(messages, since_ts, self.extra_secrets):
            usage.add_message(msg)
            trace.extend(crumbs)
            created = _message_created_ts(msg)
            if created and created < wrapup_since:
                earlier_texts.extend(texts)
            else:
                post_texts.extend(texts)
        return [*post_texts, *earlier_texts], trace, usage.build()

    def _chunk_text_parts(self) -> list[str]:
        if not self._assistant_chunks:
            return []
        if not self.wrapped_up:
            return ["".join(self._assistant_chunks)]
        post_chunks = self._assistant_chunks[self._wrapup_chunk_index :]
        pre_chunks = self._assistant_chunks[: self._wrapup_chunk_index]
        parts: list[str] = []
        if post_chunks:
            parts.append("".join(post_chunks))
        if pre_chunks:
            parts.append("".join(pre_chunks))
        return parts

    @staticmethod
    def _usage_from_session_meta(session_meta: dict[str, Any] | None) -> TokenUsage | None:
        if not isinstance(session_meta, dict):
            return None
        counts, cost = _extract_usage_fields(session_meta)
        if counts is None:
            return None
        return TokenUsage(
            input=counts[0],
            output=counts[1],
            reasoning=counts[2],
            cost_usd=cost,
        )

    def _with_error_banner(self, raw_summary: str) -> str:
        if not self._error_message:
            return raw_summary
        if not raw_summary:
            return self._error_message
        if self._error_message in raw_summary:
            return raw_summary
        return f"Session error: {self._error_message}\n\n{raw_summary}"

    def build_summary(
        self,
        *,
        messages: list[dict[str, Any]] | None = None,
        since_ts: int | float = 0,
        session_meta: dict[str, Any] | None = None,
        artifact_path: str = "",
    ) -> StreamedTurnCapture:
        """Produce the sanitized, capped executive summary and token telemetry."""
        text_parts: list[str] = []
        trace = list(self._tool_trace)
        turn_usage = TokenUsage()

        if messages:
            text_parts, extracted_trace, turn_usage = self._resolve_message_parts(messages, since_ts)
            if extracted_trace:
                trace = extracted_trace

        if not text_parts:
            text_parts = self._chunk_text_parts()

        if turn_usage.input == 0 and turn_usage.output == 0:
            meta_usage = self._usage_from_session_meta(session_meta)
            if meta_usage is not None:
                turn_usage = meta_usage

        raw_summary = "\n\n".join(p.strip() for p in text_parts if p and p.strip()).strip()
        raw_summary = self._with_error_banner(raw_summary)
        if not raw_summary:
            raw_summary = "Worker completed without a textual summary."

        clean = sanitize_text(raw_summary, self.extra_secrets)
        capped, truncated = cap_text(clean, self.max_output_chars, artifact_path=artifact_path)
        return StreamedTurnCapture(
            summary=capped,
            breadcrumbs=list(self._breadcrumbs),
            tool_trace=trace,
            token_usage=turn_usage,
            truncated=truncated,
        )


def cap_text(text: str, max_chars: int, *, artifact_path: str = "") -> tuple[str, bool]:
    """Enforce a hard `max_chars` limit with an explicit truncation pointer."""
    if len(text) <= max_chars:
        return text, False
    pointer = f"\n\n[truncated — full transcript at {artifact_path}]" if artifact_path else "\n\n[truncated]"
    keep = max(0, max_chars - len(pointer))
    return text[:keep].rstrip() + pointer, True


def extract_turn_from_messages(
    messages: list[dict[str, Any]],
    *,
    since_ts: int | float = 0,
    extra_secrets: Iterable[str] = (),
) -> tuple[list[str], list[str], TokenUsage]:
    """Extract assistant text (suppressing tool dumps), tool trace, and token usage for the turn."""
    assistant_texts: list[str] = []
    tool_trace: list[str] = []
    usage = _UsageAccumulator()

    for msg, texts, crumbs in _iter_assistant_turns(messages, since_ts, extra_secrets):
        usage.add_message(msg)
        assistant_texts.extend(texts)
        tool_trace.extend(crumbs)

    return assistant_texts, tool_trace, usage.build()
