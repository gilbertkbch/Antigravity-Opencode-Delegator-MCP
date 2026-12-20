"""Per-session asyncio locks, cross-process OS file locks, and cross-process file leases."""

from __future__ import annotations

import asyncio
import json
import os
import time
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from ..state import _atomic_write_text, is_pid_alive
from .git import (
    LEASES_FILENAME,
    LEASES_LOCK_FILENAME,
    WORKTREES_DIR_NAME,
    normalize_rel_path,
    resolve_git_common_dir_sync,
)

if os.name == "nt":  # pragma: no cover - platform specific import
    import msvcrt
else:  # pragma: no cover - platform specific import
    import fcntl

RECENT_RELEASE_CAP = 200


class FileLockTimeoutError(TimeoutError):
    """Raised when a cross-process OS file lock cannot be acquired before its deadline."""

    def __init__(self, path: Path, timeout_s: float | None) -> None:
        super().__init__(f"Timed out after {timeout_s}s waiting for file lock {path}")
        self.path = path
        self.timeout_s = timeout_s


class CrossProcessFileLock:
    """Advisory cross-process lock backed by `msvcrt.locking` (Windows) or `fcntl.flock` (POSIX).

    Locks a single byte at offset 0 of `path`. Each acquisition opens a fresh file descriptor
    atomically (`O_RDWR | O_CREAT`, never truncating) and releases it on exit, so separate
    processes — and separate handles within one process — exclude each other.
    """

    def __init__(self, path: Path, *, poll_interval_s: float = 0.02, timeout_s: float = 30.0) -> None:
        self.path = Path(path)
        self.poll_interval_s = poll_interval_s
        self.timeout_s = timeout_s
        self._fd: int | None = None

    @property
    def held(self) -> bool:
        return self._fd is not None

    def _try_open_locked(self) -> int | None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        flags = os.O_RDWR | os.O_CREAT | getattr(os, "O_BINARY", 0)
        fd = os.open(str(self.path), flags, 0o600)
        try:
            os.lseek(fd, 0, os.SEEK_SET)
            if os.name == "nt":
                msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
            else:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            try:
                os.close(fd)
            except OSError:
                pass
            return None
        return fd

    def _deadline(self, timeout_s: float | None) -> float | None:
        effective = self.timeout_s if timeout_s is None else timeout_s
        if effective is None or effective < 0:
            return None
        return time.monotonic() + effective

    def acquire_sync(self, *, timeout_s: float | None = None) -> None:
        """Block the calling thread until the lock is acquired or `timeout_s` elapses."""
        if self._fd is not None:
            raise RuntimeError(f"File lock already held: {self.path}")
        deadline = self._deadline(timeout_s)
        while True:
            fd = self._try_open_locked()
            if fd is not None:
                self._fd = fd
                return
            if deadline is not None and time.monotonic() >= deadline:
                effective = self.timeout_s if timeout_s is None else timeout_s
                raise FileLockTimeoutError(self.path, effective)
            time.sleep(self.poll_interval_s)

    async def acquire(self, *, timeout_s: float | None = None) -> None:
        """Await until the lock is acquired or `timeout_s` elapses."""
        if self._fd is not None:
            raise RuntimeError(f"File lock already held: {self.path}")
        deadline = self._deadline(timeout_s)
        while True:
            fd = self._try_open_locked()
            if fd is not None:
                self._fd = fd
                return
            if deadline is not None and time.monotonic() >= deadline:
                effective = self.timeout_s if timeout_s is None else timeout_s
                raise FileLockTimeoutError(self.path, effective)
            await asyncio.sleep(self.poll_interval_s)

    def release_sync(self) -> None:
        """Release the lock and close its file descriptor (idempotent)."""
        fd = self._fd
        if fd is None:
            return
        self._fd = None
        try:
            os.lseek(fd, 0, os.SEEK_SET)
            if os.name == "nt":
                msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
            else:
                fcntl.flock(fd, fcntl.LOCK_UN)
        except OSError:
            pass
        finally:
            try:
                os.close(fd)
            except OSError:
                pass

    async def release(self) -> None:
        """Release the lock (idempotent)."""
        self.release_sync()

    def _require_fd(self) -> int:
        if self._fd is None:
            raise RuntimeError(f"File lock is not held: {self.path}")
        return self._fd

    def read_all(self) -> bytes:
        """Read the full lock-file payload while the lock is held."""
        fd = self._require_fd()
        os.lseek(fd, 0, os.SEEK_SET)
        chunks: list[bytes] = []
        while True:
            try:
                chunk = os.read(fd, 65536)
            except InterruptedError:
                continue
            if not chunk:
                break
            chunks.append(chunk)
        return b"".join(chunks)

    def write_all(self, data: bytes) -> None:
        """Replace the full lock-file payload while the lock is held (fsync'd)."""
        fd = self._require_fd()
        os.lseek(fd, 0, os.SEEK_SET)
        view = memoryview(data)
        while view:
            try:
                written = os.write(fd, view)
            except InterruptedError:
                continue
            if written <= 0:
                raise OSError(f"Short write while updating {self.path}")
            view = view[written:]
        os.ftruncate(fd, len(data))
        os.fsync(fd)

    def __enter__(self) -> "CrossProcessFileLock":
        self.acquire_sync()
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.release_sync()

    async def __aenter__(self) -> "CrossProcessFileLock":
        await self.acquire()
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        await self.release()


# ---------------------------------------------------------------------------
# Cross-process file lease registry (Scope 2, Tier B)
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class LeaseEntry:
    """One active file lease registered in `<git-common-dir>/agy-opencode-leases.json`."""

    owner_id: str
    mcp_pid: int
    paths: tuple[str, ...]
    worktree_path: str | None
    acquired_at: float
    heartbeat_at: float


@dataclass(frozen=True, slots=True)
class LeaseAcquireResult:
    """Outcome of one lease acquisition attempt."""

    acquired: bool
    owner_id: str
    conflicting_paths: tuple[str, ...] = ()
    conflicting_owners: tuple[str, ...] = ()
    auto_upgrade: bool = False


def _norm_worktree_path(value: str | None) -> str | None:
    if not value:
        return None
    try:
        return os.path.normcase(str(Path(str(value)).resolve()))
    except OSError:
        return os.path.normcase(str(value))


def _display_worktree_path(value: str | None) -> str | None:
    if not value:
        return None
    try:
        return str(Path(str(value)).resolve())
    except OSError:
        return str(value)


def _is_managed_lane_path(worktree_path: str | None, common_dir: Path) -> bool:
    """Return True when `worktree_path` is a managed lane under `<common>/agy-opencode-worktrees/`."""
    if not worktree_path:
        return False
    try:
        resolved = Path(str(worktree_path)).resolve()
        managed_root = (Path(common_dir) / WORKTREES_DIR_NAME).resolve()
    except OSError:
        return False
    return os.path.normcase(str(resolved.parent)) == os.path.normcase(str(managed_root))


def _pid_alive_safe(pid: Any) -> bool:
    if not isinstance(pid, int) or isinstance(pid, bool) or pid <= 0:
        return False
    try:
        return bool(is_pid_alive(pid))
    except Exception:
        # Fail safe: never reap a lease when liveness probing itself fails.
        return True


class FileLeaseRegistry:
    """Cross-process lease registry guarded by `<git-common-dir>/agy-opencode-leases.lock`.

    Live leases record `{owner_id, mcp_pid, paths, worktree_path, acquired_at, heartbeat_at}`.
    Recently released leases are retained under `recent_releases` (with `released_at`) so a
    finishing sibling build's changes can still be attributed during a concurrent turn's
    post-turn Scope Guard evaluation. Entries owned by dead MCP PIDs are reaped automatically.
    """

    def __init__(
        self,
        repo_root: Path,
        *,
        common_dir: Path | None = None,
        lock_timeout_s: float = 30.0,
        retention_s: float = 7200.0,
        recent_cap: int = RECENT_RELEASE_CAP,
    ) -> None:
        resolved_common = Path(common_dir).resolve() if common_dir is not None else resolve_git_common_dir_sync(repo_root)
        self.common_dir = resolved_common
        self.state_path = resolved_common / LEASES_FILENAME
        self.lock_path = resolved_common / LEASES_LOCK_FILENAME
        self._lock_timeout_s = lock_timeout_s
        self._retention_s = float(retention_s)
        self._recent_cap = max(1, int(recent_cap))

    def _new_lock(self) -> CrossProcessFileLock:
        return CrossProcessFileLock(self.lock_path, timeout_s=self._lock_timeout_s)

    @staticmethod
    def _empty_state() -> dict[str, Any]:
        return {"version": 1, "leases": [], "recent_releases": []}

    def _load(self, lock: CrossProcessFileLock) -> dict[str, Any]:
        del lock  # caller holds the lock; state lives in the sibling JSON file
        try:
            raw = self.state_path.read_bytes()
        except FileNotFoundError:
            return self._empty_state()
        except OSError:
            return self._empty_state()
        if not raw.strip():
            return self._empty_state()
        try:
            data = json.loads(raw.decode("utf-8"))
        except (ValueError, UnicodeDecodeError):
            return self._empty_state()
        if not isinstance(data, dict):
            return self._empty_state()
        leases = data.get("leases")
        recents = data.get("recent_releases")
        return {
            "version": 1,
            "leases": leases if isinstance(leases, list) else [],
            "recent_releases": recents if isinstance(recents, list) else [],
        }

    def _save(self, lock: CrossProcessFileLock, state: dict[str, Any]) -> None:
        del lock  # caller holds the lock; replace the JSON file atomically (Windows retry-safe)
        payload = json.dumps(state, indent=2, sort_keys=True) + "\n"
        _atomic_write_text(self.state_path, payload)

    def _prune_locked(self, state: dict[str, Any], *, now: float | None = None) -> bool:
        now = time.time() if now is None else now
        changed = False
        live: list[dict[str, Any]] = []
        for entry in state.get("leases", []):
            if not isinstance(entry, dict):
                changed = True
                continue
            if not _pid_alive_safe(entry.get("mcp_pid")):
                changed = True
                continue
            live.append(entry)
        state["leases"] = live

        cutoff = now - self._retention_s
        recents: list[dict[str, Any]] = []
        for rel in state.get("recent_releases", []):
            if not isinstance(rel, dict):
                changed = True
                continue
            released_at = rel.get("released_at")
            if not isinstance(released_at, (int, float)) or isinstance(released_at, bool):
                changed = True
                continue
            if float(released_at) < cutoff:
                changed = True
                continue
            recents.append(rel)
        if len(recents) > self._recent_cap:
            recents.sort(key=lambda item: float(item.get("released_at", 0.0)))
            recents = recents[-self._recent_cap:]
            changed = True
        state["recent_releases"] = recents
        return changed

    def has_active_builds(self, *, worktree_path: str | None = None) -> bool:
        """Return True if any live lease is registered for the requested working tree.

        `worktree_path=None` means the canonical main tree; linked/managed worktrees are keyed
        by their resolved path so separate worktrees never see each other's leases.
        """
        req_wt = _norm_worktree_path(worktree_path)
        with self._new_lock() as lock:
            state = self._load(lock)
            if self._prune_locked(state):
                self._save(lock, state)
            return any(
                isinstance(entry, dict) and _norm_worktree_path(entry.get("worktree_path")) == req_wt
                for entry in state["leases"]
            )

    def acquire(
        self,
        *,
        owner_id: str,
        mcp_pid: int,
        paths: Sequence[str],
        worktree_path: str | None = None,
        upgrade_if_active: bool = False,
    ) -> LeaseAcquireResult:
        """Claim a lease on `paths` in the working tree keyed by `worktree_path`.

        Leases are scoped to the same working tree (`worktree_path=None` is the canonical main
        tree; linked/managed worktrees use their resolved path). Managed worktree lanes are
        single-writer exclusive: any other live lease on the same lane rejects the request even
        for disjoint files. `upgrade_if_active=True` (auto isolation) returns
        `auto_upgrade=True` instead of a plain conflict when another live build exists in the
        same working tree or a path overlaps, so the caller can move the turn to a fresh lane.
        """
        norm_paths = sorted({normalize_rel_path(p) for p in paths if p and p.strip()})
        req_wt = _norm_worktree_path(worktree_path)
        display_wt = _display_worktree_path(worktree_path)
        managed_lane = _is_managed_lane_path(worktree_path, self.common_dir)
        with self._new_lock() as lock:
            state = self._load(lock)
            changed = self._prune_locked(state)
            now = time.time()
            active_other = [
                entry
                for entry in state["leases"]
                if isinstance(entry, dict) and entry.get("owner_id") != owner_id
            ]
            same_tree_other = [
                entry for entry in active_other if _norm_worktree_path(entry.get("worktree_path")) == req_wt
            ]
            conflicts: set[str] = set()
            owners: set[str] = set()
            requested_set = set(norm_paths)
            for entry in same_tree_other:
                entry_paths = {normalize_rel_path(p) for p in (entry.get("paths") or []) if isinstance(p, str)}
                overlap = requested_set & entry_paths
                if overlap:
                    conflicts |= overlap
                    owners.add(str(entry.get("owner_id")))
                elif managed_lane:
                    # Single-writer exclusive lane: even disjoint files conflict.
                    conflicts |= requested_set
                    owners.add(str(entry.get("owner_id")))

            if upgrade_if_active and (same_tree_other or conflicts):
                if changed:
                    self._save(lock, state)
                return LeaseAcquireResult(
                    acquired=False,
                    owner_id=owner_id,
                    conflicting_paths=tuple(sorted(conflicts)),
                    conflicting_owners=tuple(sorted(owners)),
                    auto_upgrade=True,
                )
            if conflicts:
                if changed:
                    self._save(lock, state)
                return LeaseAcquireResult(
                    acquired=False,
                    owner_id=owner_id,
                    conflicting_paths=tuple(sorted(conflicts)),
                    conflicting_owners=tuple(sorted(owners)),
                )

            state["leases"] = [
                *active_other,
                {
                    "owner_id": owner_id,
                    "mcp_pid": int(mcp_pid),
                    "paths": norm_paths,
                    "worktree_path": display_wt,
                    "acquired_at": now,
                    "heartbeat_at": now,
                },
            ]
            self._save(lock, state)
            return LeaseAcquireResult(acquired=True, owner_id=owner_id)

    def release(self, owner_id: str) -> bool:
        """Release `owner_id`'s lease and retain it under `recent_releases`."""
        with self._new_lock() as lock:
            state = self._load(lock)
            changed = self._prune_locked(state)
            now = time.time()
            remaining: list[dict[str, Any]] = []
            released: list[dict[str, Any]] = []
            for entry in state["leases"]:
                if isinstance(entry, dict) and entry.get("owner_id") == owner_id:
                    released.append(entry)
                else:
                    remaining.append(entry)
            state["leases"] = remaining
            for entry in released:
                state["recent_releases"].append(
                    {
                        "owner_id": entry.get("owner_id"),
                        "paths": list(entry.get("paths") or []),
                        "worktree_path": entry.get("worktree_path"),
                        "acquired_at": entry.get("acquired_at", now),
                        "released_at": now,
                    }
                )
            if changed or released:
                self._prune_locked(state, now=now)
                self._save(lock, state)
            return bool(released)

    def heartbeat(self, owner_id: str) -> bool:
        """Refresh `heartbeat_at` for a live lease."""
        with self._new_lock() as lock:
            state = self._load(lock)
            changed = self._prune_locked(state)
            now = time.time()
            found = False
            for entry in state["leases"]:
                if isinstance(entry, dict) and entry.get("owner_id") == owner_id:
                    entry["heartbeat_at"] = now
                    found = True
            if found or changed:
                self._save(lock, state)
            return found

    def list_leases(self) -> tuple[LeaseEntry, ...]:
        """Return all live leases after dead-PID reaping."""
        with self._new_lock() as lock:
            state = self._load(lock)
            if self._prune_locked(state):
                self._save(lock, state)
            entries: list[LeaseEntry] = []
            for entry in state["leases"]:
                if not isinstance(entry, dict):
                    continue
                entries.append(
                    LeaseEntry(
                        owner_id=str(entry.get("owner_id", "")),
                        mcp_pid=int(entry.get("mcp_pid") or 0),
                        paths=tuple(str(p) for p in (entry.get("paths") or [])),
                        worktree_path=entry.get("worktree_path"),
                        acquired_at=float(entry.get("acquired_at") or 0.0),
                        heartbeat_at=float(entry.get("heartbeat_at") or 0.0),
                    )
                )
            return tuple(entries)

    def active_sibling_paths(self, *, exclude_owner_id: str) -> set[str]:
        """Return paths currently leased in the shared tree by other owners."""
        paths: set[str] = set()
        with self._new_lock() as lock:
            state = self._load(lock)
            changed = self._prune_locked(state)
            for entry in state["leases"]:
                if not isinstance(entry, dict):
                    continue
                if entry.get("owner_id") == exclude_owner_id:
                    continue
                if _norm_worktree_path(entry.get("worktree_path")) is not None:
                    continue
                paths.update(normalize_rel_path(p) for p in (entry.get("paths") or []) if isinstance(p, str))
            if changed:
                self._save(lock, state)
        return paths

    def sibling_paths_overlapping(
        self,
        *,
        exclude_owner_id: str,
        since: float,
        worktree_path: str | None = None,
    ) -> set[str]:
        """Return sibling-leased paths in the same tree that were active at/after `since`.

        Includes both live sibling leases and leases released at or after `since` (from
        `recent_releases`), closing the race where a sibling build finishes between a turn's
        pre-snapshot and its post-snapshot.
        """
        req_wt = _norm_worktree_path(worktree_path)
        paths: set[str] = set()
        with self._new_lock() as lock:
            state = self._load(lock)
            changed = self._prune_locked(state)
            for entry in state["leases"]:
                if not isinstance(entry, dict):
                    continue
                if entry.get("owner_id") == exclude_owner_id:
                    continue
                if _norm_worktree_path(entry.get("worktree_path")) != req_wt:
                    continue
                paths.update(normalize_rel_path(p) for p in (entry.get("paths") or []) if isinstance(p, str))
            for rel in state["recent_releases"]:
                if not isinstance(rel, dict):
                    continue
                if rel.get("owner_id") == exclude_owner_id:
                    continue
                if _norm_worktree_path(rel.get("worktree_path")) != req_wt:
                    continue
                released_at = rel.get("released_at")
                if not isinstance(released_at, (int, float)) or float(released_at) < since:
                    continue
                paths.update(normalize_rel_path(p) for p in (rel.get("paths") or []) if isinstance(p, str))
            if changed:
                self._save(lock, state)
        return paths

    def release_worktree(self, worktree_path: str) -> int:
        """Drop all live leases bound to `worktree_path` (used by forced lane cleanup)."""
        req_wt = _norm_worktree_path(worktree_path)
        removed = 0
        with self._new_lock() as lock:
            state = self._load(lock)
            changed = self._prune_locked(state)
            kept: list[dict[str, Any]] = []
            for entry in state["leases"]:
                if isinstance(entry, dict) and _norm_worktree_path(entry.get("worktree_path")) == req_wt:
                    removed += 1
                    continue
                kept.append(entry)
            state["leases"] = kept
            if changed or removed:
                self._save(lock, state)
        return removed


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
