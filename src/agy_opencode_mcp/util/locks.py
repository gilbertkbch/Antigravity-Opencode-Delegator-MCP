"""Per-session_id asyncio lock registry to serialize overlapping turns."""

from __future__ import annotations

import asyncio


class SessionLockManager:
    """Provides a dedicated `asyncio.Lock` per `session_id` (and for new sessions)."""

    def __init__(self) -> None:
        self._locks: dict[str, asyncio.Lock] = {}

    def get(self, key: str) -> asyncio.Lock:
        """Return or create the lock for `key`."""
        lock = self._locks.get(key)
        if lock is None:
            lock = asyncio.Lock()
            self._locks[key] = lock
        return lock
