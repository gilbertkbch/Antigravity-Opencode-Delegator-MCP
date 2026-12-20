"""Shared per-daemon SSE event multiplexer (v0.4.0 Scope 3).

One `SSEHub` is attached 1:1 to each `DaemonManager`. It keeps a single
`GET /api/event` connection per `opencode serve` process and routes events strictly by
their embedded session id to per-session subscriber queues. Session-less daemon events
(`server.connected`, `location.shutdown`, transport drops) are handled centrally: a
disconnect sentinel (`HUB_DISCONNECTED_EVENT`) is broadcast to every subscriber so
active turns enter their fast poll fallback while the hub reconnects with exponential
backoff.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from typing import Any

from .token_guard import extract_event_session_id

logger = logging.getLogger(__name__)

HUB_DISCONNECTED_EVENT = "__hub.disconnected__"
HUB_DISCONNECTED_SENTINEL: dict[str, Any] = {"type": HUB_DISCONNECTED_EVENT}
HUB_QUEUE_MAXSIZE = 1000
HUB_RECONNECT_INITIAL_S = 0.25
HUB_RECONNECT_MAX_S = 5.0

StreamFactory = Callable[[], AsyncIterator[dict[str, Any]]]


class SSEHub:
    """Multiplex one OpenCode `/api/event` SSE stream across many session subscribers."""

    def __init__(
        self,
        *,
        stream_factory: StreamFactory | None = None,
        queue_maxsize: int = HUB_QUEUE_MAXSIZE,
        reconnect_initial_s: float = HUB_RECONNECT_INITIAL_S,
        reconnect_max_s: float = HUB_RECONNECT_MAX_S,
    ) -> None:
        self._stream_factory = stream_factory
        self._queue_maxsize = max(1, int(queue_maxsize))
        self._reconnect_initial_s = max(0.0, float(reconnect_initial_s))
        self._reconnect_max_s = max(self._reconnect_initial_s, float(reconnect_max_s))
        self._subscribers: dict[str, set[asyncio.Queue[dict[str, Any]]]] = {}
        self._task: asyncio.Task[None] | None = None
        self._closed = False
        self.connected_event: asyncio.Event = asyncio.Event()
        self.dropped_events: int = 0

    # -- introspection ------------------------------------------------------

    @property
    def running(self) -> bool:
        """Whether the hub's background SSE consumer task is currently alive."""
        return self._task is not None and not self._task.done()

    @property
    def closed(self) -> bool:
        return self._closed

    @property
    def subscriber_count(self) -> int:
        return sum(len(queues) for queues in self._subscribers.values())

    @property
    def stream_factory(self) -> StreamFactory | None:
        return self._stream_factory

    @stream_factory.setter
    def stream_factory(self, factory: StreamFactory | None) -> None:
        self._stream_factory = factory

    def subscribed_sessions(self) -> list[str]:
        return list(self._subscribers)

    # -- subscription API ---------------------------------------------------

    def _register(
        self,
        session_id: str,
        *,
        stream_factory: StreamFactory | None = None,
    ) -> asyncio.Queue[dict[str, Any]]:
        if stream_factory is not None and self._stream_factory is None:
            self._stream_factory = stream_factory
        if self._closed:
            # A daemon restart/stop closed the hub; the next subscribe restarts lazily.
            self._closed = False
            self.connected_event.clear()
        if self._stream_factory is None:
            raise RuntimeError("SSEHub requires a stream_factory before subscribing")
        queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=self._queue_maxsize)
        self._subscribers.setdefault(session_id, set()).add(queue)
        if self._task is None or self._task.done():
            self._task = asyncio.create_task(self._run())
        return queue

    def _unregister(self, session_id: str, queue: asyncio.Queue[dict[str, Any]]) -> None:
        queues = self._subscribers.get(session_id)
        if queues is not None:
            queues.discard(queue)
            if not queues:
                self._subscribers.pop(session_id, None)

    async def _stop_if_idle(self) -> None:
        if self._subscribers:
            return
        await self._stop_task()

    async def subscribe(
        self,
        session_id: str,
        *,
        stream_factory: StreamFactory | None = None,
    ) -> AsyncIterator[dict[str, Any]]:
        """Yield events routed to `session_id` until the subscriber cancels or hub closes."""
        queue = self._register(session_id, stream_factory=stream_factory)
        try:
            while True:
                event = await queue.get()
                yield event
        finally:
            self._unregister(session_id, queue)
            with contextlib.suppress(asyncio.CancelledError):
                await self._stop_if_idle()

    @asynccontextmanager
    async def subscription(
        self,
        session_id: str,
        *,
        stream_factory: StreamFactory | None = None,
    ) -> AsyncIterator[AsyncIterator[dict[str, Any]]]:
        """Async context manager wrapping `subscribe()` with guaranteed cleanup."""
        stream = self.subscribe(session_id, stream_factory=stream_factory)
        try:
            yield stream
        finally:
            with contextlib.suppress(Exception):
                await stream.aclose()

    async def unsubscribe(self, session_id: str) -> None:
        """Drop every subscriber queue for `session_id` (stopping the hub if idle)."""
        queues = self._subscribers.pop(session_id, None)
        if not queues:
            return
        for queue in queues:
            self._put(queue, HUB_DISCONNECTED_SENTINEL)
        await self._stop_if_idle()

    # -- lifecycle ----------------------------------------------------------

    async def close(self) -> None:
        """Broadcast a disconnect sentinel, drop subscribers, and cancel the SSE task."""
        self._closed = True
        self._broadcast(HUB_DISCONNECTED_SENTINEL)
        self._subscribers.clear()
        self.connected_event.clear()
        await self._stop_task()

    async def _stop_task(self) -> None:
        task = self._task
        if task is None:
            self.connected_event.clear()
            return
        self._task = None
        self.connected_event.clear()
        if not task.done():
            task.cancel()
        with contextlib.suppress(asyncio.CancelledError, Exception):
            await task

    # -- routing ------------------------------------------------------------

    def _put(self, queue: asyncio.Queue[dict[str, Any]], event: dict[str, Any]) -> None:
        if queue.full():
            with contextlib.suppress(asyncio.QueueEmpty):
                queue.get_nowait()
            self.dropped_events += 1
        with contextlib.suppress(asyncio.QueueFull):
            queue.put_nowait(event)

    def _dispatch(self, session_id: str, event: dict[str, Any]) -> None:
        queues = self._subscribers.get(session_id)
        if not queues:
            return
        for queue in list(queues):
            self._put(queue, event)

    def _broadcast(self, event: dict[str, Any]) -> None:
        for queues in list(self._subscribers.values()):
            for queue in list(queues):
                self._put(queue, event)

    def _make_stream(self) -> AsyncIterator[dict[str, Any]]:
        factory = self._stream_factory
        if factory is None:
            raise RuntimeError("SSEHub has no stream factory configured")
        return factory()

    async def _run(self) -> None:
        backoff = self._reconnect_initial_s
        try:
            while not self._closed and self._subscribers:
                connected_this_round = False
                try:
                    async for event in self._make_stream():
                        if self._closed:
                            break
                        if not isinstance(event, dict):
                            continue
                        evt_type = event.get("type")
                        if evt_type == "server.connected":
                            self.connected_event.set()
                            backoff = self._reconnect_initial_s
                            connected_this_round = True
                            continue
                        self.connected_event.set()
                        connected_this_round = True
                        if evt_type == "location.shutdown":
                            break
                        session_id = extract_event_session_id(event)
                        if session_id is None:
                            # Session-less daemon events are handled centrally by the hub.
                            continue
                        self._dispatch(session_id, event)
                except asyncio.CancelledError:
                    raise
                except Exception:
                    logger.debug("SSE hub stream error", exc_info=True)

                if self._closed or not self._subscribers:
                    break
                if connected_this_round:
                    backoff = self._reconnect_initial_s
                self._broadcast(HUB_DISCONNECTED_SENTINEL)
                self.connected_event.clear()
                if backoff > 0:
                    await asyncio.sleep(backoff)
                backoff = min(backoff * 2 if backoff > 0 else self._reconnect_initial_s, self._reconnect_max_s)
        finally:
            self.connected_event.clear()
            if self._task is asyncio.current_task():
                self._task = None
