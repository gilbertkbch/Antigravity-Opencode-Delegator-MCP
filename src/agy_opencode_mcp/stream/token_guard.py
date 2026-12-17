"""Real-time streaming Token Guard: suppresses verbose tool dumps and caps output."""

from __future__ import annotations

import asyncio
import time
from collections.abc import Awaitable, Callable, Iterable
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


def _extract_session_id(event: dict[str, Any]) -> str | None:
    if isinstance(event.get("sessionID"), str):
        return event["sessionID"]
    for key in ("data", "properties"):
        sub = event.get(key)
        if isinstance(sub, dict):
            if isinstance(sub.get("sessionID"), str):
                return sub["sessionID"]
            part = sub.get("part")
            if isinstance(part, dict) and isinstance(part.get("sessionID"), str):
                return part["sessionID"]
            info = sub.get("info")
            if isinstance(info, dict) and isinstance(info.get("sessionID"), str):
                return info["sessionID"]
            form = sub.get("form")
            if isinstance(form, dict) and isinstance(form.get("sessionID"), str):
                return form["sessionID"]
    return None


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


@dataclass(slots=True)
class TokenGuard:
    """Processes OpenCode SSE events live, suppresses tool noise, and caps final summaries."""

    session_id: str
    max_output_chars: int = 5000
    extra_secrets: Iterable[str] = field(default_factory=tuple)
    min_progress_interval_s: float = 0.5

    _assistant_chunks: list[str] = field(default_factory=list)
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

    async def feed_event(
        self,
        event: dict[str, Any],
        on_progress: ProgressCallback | None = None,
    ) -> None:
        """Inspect one parsed SSE event in real time, suppressing bulk tool dumps."""
        evt_session = _extract_session_id(event)
        if evt_session is not None and evt_session != self.session_id:
            return

        self._last_event_at = time.monotonic()

        evt_type = str(event.get("type", ""))
        data = event.get("data") if isinstance(event.get("data"), dict) else event.get("properties")
        if not isinstance(data, dict):
            data = {}

        if evt_type in {"session.idle", "message.idle"}:
            self._is_idle = True
            return

        if evt_type == "session.status":
            status = data.get("status")
            if status == "idle" or (isinstance(status, dict) and status.get("type") == "idle"):
                self._is_idle = True
                return

        if evt_type in {"session.error", "session.execution.failed"}:
            self._error_message = sanitize_text(_extract_sse_error(data), self.extra_secrets)
            self._is_idle = True
            return

        if evt_type == "session.execution.interrupted":
            self._interrupted = True
            self._is_idle = True
            return

        if evt_type == "permission.asked":
            interaction = parse_permission_interaction(
                data,
                fallback_session_id=self.session_id,
                extra_secrets=self.extra_secrets,
            )
            if interaction is not None and self.enqueue_interaction(interaction):
                await self._maybe_emit_progress(f"-> [permission] {interaction.title}", on_progress)
            return

        if evt_type == "permission.replied":
            req_id = str(data.get("requestID") or data.get("id") or "").strip()
            self.mark_interaction_resolved("permission", req_id)
            return

        if evt_type == "form.created":
            interaction = parse_form_interaction(
                data,
                fallback_session_id=self.session_id,
                extra_secrets=self.extra_secrets,
            )
            if interaction is not None and self.enqueue_interaction(interaction):
                await self._maybe_emit_progress(f"-> [form] {interaction.title}", on_progress)
            return

        if evt_type in {"form.replied", "form.cancelled"}:
            form_id = str(data.get("id") or "").strip()
            self.mark_interaction_resolved("form", form_id)
            return

        # Handle live part updates without buffering large tool outputs into summary.
        part = data.get("part") if isinstance(data.get("part"), dict) else data
        part_type = str(part.get("type", ""))

        if part_type == "tool" or evt_type.startswith("tool."):
            tool_name = str(part.get("tool") or part.get("name") or "tool")
            call_id = str(part.get("callID") or part.get("id") or "")
            state = part.get("state") if isinstance(part.get("state"), dict) else {}
            args = state.get("input") if isinstance(state.get("input"), dict) else part.get("input")
            if not isinstance(args, dict):
                args = None

            breadcrumb = sanitize_text(_format_tool_breadcrumb(tool_name, args), self.extra_secrets)
            trace_key = call_id or breadcrumb
            if trace_key not in self._seen_tool_calls:
                self._seen_tool_calls.add(trace_key)
                self._breadcrumbs.append(breadcrumb)
                self._tool_trace.append(breadcrumb)
                await self._maybe_emit_progress(breadcrumb, on_progress)
            # Tool output (raw file dumps, command stdout) is intentionally NOT added to _assistant_chunks.
            return

        if part_type == "text":
            delta = data.get("delta")
            if isinstance(delta, str) and delta:
                self._assistant_chunks.append(delta)
            elif isinstance(part.get("text"), str) and part["text"]:
                # Snapshot update: replace if it supersedes prior streamed text, else append.
                text_val = part["text"]
                if not self._assistant_chunks:
                    self._assistant_chunks.append(text_val)
                else:
                    joined = "".join(self._assistant_chunks)
                    if text_val.startswith(joined):
                        self._assistant_chunks = [text_val]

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
            extracted_texts, extracted_trace, extracted_usage = extract_turn_from_messages(
                messages,
                since_ts=since_ts,
                extra_secrets=self.extra_secrets,
            )
            if self.wrapped_up and self._wrapup_since_ts is not None:
                post_texts, _post_trace, _post_usage = extract_turn_from_messages(
                    messages,
                    since_ts=self._wrapup_since_ts,
                    extra_secrets=self.extra_secrets,
                )
                seen = set(post_texts)
                earlier_texts = [t for t in extracted_texts if t not in seen]
                ordered_texts = [*post_texts, *earlier_texts]
            else:
                ordered_texts = extracted_texts
            if ordered_texts:
                text_parts = ordered_texts
            if extracted_trace:
                trace = extracted_trace
            turn_usage = extracted_usage

        if not text_parts and self._assistant_chunks:
            if self.wrapped_up:
                post_chunks = self._assistant_chunks[self._wrapup_chunk_index :]
                pre_chunks = self._assistant_chunks[: self._wrapup_chunk_index]
                chunk_parts: list[str] = []
                if post_chunks:
                    chunk_parts.append("".join(post_chunks))
                if pre_chunks:
                    chunk_parts.append("".join(pre_chunks))
                text_parts = chunk_parts
            else:
                text_parts = ["".join(self._assistant_chunks)]

        if isinstance(session_meta, dict) and turn_usage.input == 0 and turn_usage.output == 0:
            tokens = session_meta.get("tokens")
            if isinstance(tokens, dict):
                turn_usage = TokenUsage(
                    input=int(tokens.get("input") or 0),
                    output=int(tokens.get("output") or 0),
                    reasoning=int(tokens.get("reasoning") or 0),
                    cost_usd=float(session_meta.get("cost") or 0.0),
                )

        raw_summary = "\n\n".join(p.strip() for p in text_parts if p and p.strip()).strip()
        if self._error_message:
            if not raw_summary:
                raw_summary = self._error_message
            elif self._error_message not in raw_summary:
                raw_summary = f"Session error: {self._error_message}\n\n{raw_summary}"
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
    in_tok = 0
    out_tok = 0
    reason_tok = 0
    cost = 0.0

    for msg in messages:
        if not isinstance(msg, dict) or msg.get("type") != "assistant":
            continue
        created = (msg.get("time") or {}).get("created", 0) if isinstance(msg.get("time"), dict) else 0
        if since_ts and created and created < since_ts:
            continue

        tokens = msg.get("tokens")
        if isinstance(tokens, dict):
            in_tok += int(tokens.get("input") or 0)
            out_tok += int(tokens.get("output") or 0)
            reason_tok += int(tokens.get("reasoning") or 0)
        if msg.get("cost") is not None:
            cost += float(msg.get("cost") or 0.0)

        content = msg.get("content")
        if not isinstance(content, list):
            continue
        for block in content:
            if not isinstance(block, dict):
                continue
            btype = block.get("type")
            if btype == "text" and isinstance(block.get("text"), str) and block["text"].strip():
                assistant_texts.append(block["text"].strip())
            elif btype == "tool":
                tool_name = str(block.get("tool") or block.get("name") or "tool")
                state = block.get("state") if isinstance(block.get("state"), dict) else {}
                args = state.get("input") if isinstance(state.get("input"), dict) else block.get("input")
                crumb = sanitize_text(
                    _format_tool_breadcrumb(tool_name, args if isinstance(args, dict) else None),
                    extra_secrets,
                )
                tool_trace.append(crumb)

    return (
        assistant_texts,
        tool_trace,
        TokenUsage(input=in_tok, output=out_tok, reasoning=reason_tok, cost_usd=round(cost, 6)),
    )
