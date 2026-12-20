"""Layer 1: Persistent OpenCode daemon lifecycle manager and multi-repo pool."""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import os
import re
import shutil
import subprocess
import sys
import time
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from enum import Enum
from pathlib import Path
from typing import Any

import httpx

from ..config import ServerConfig
from ..state import (
    OwnerDaemonEntry,
    OwnerManifest,
    remove_owner_manifest,
    remove_pid_file,
    write_owner_manifest,
    write_pid_file,
)
from ..util.git import (
    GitError,
    resolve_canonical_repo_root,
    resolve_canonical_repo_root_sync,
)
from .credentials import EphemeralCredentials

_PORT_RE = re.compile(r"https?://[^:\s]+:(\d+)")
_PASSWORD_RE = re.compile(r"server\s+password\s+(\S+)")


class DaemonState(str, Enum):
    """Lifecycle states for the managed `opencode serve` process."""

    STOPPED = "stopped"
    SPAWNING = "spawning"
    PROBING = "probing"
    READY = "ready"
    RESTARTING = "restarting"
    FAILED = "failed"


class DaemonStartupError(RuntimeError):
    """Raised when `opencode serve` cannot be started or recovered."""


@dataclass(frozen=True, slots=True)
class DaemonInfo:
    """Snapshot of daemon runtime metadata (never includes credentials)."""

    state: str
    pid: int | None
    port: int | None
    hostname: str
    cwd: str | None
    uptime_s: float
    restarts: int
    version: str | None = None


def resolve_opencode_binary(configured: str | None = None) -> str:
    """Resolve the `opencode` executable, preferring native binaries on Windows."""
    if configured:
        return configured

    if os.name == "nt":
        for candidate in ("opencode.exe", "opencode.cmd"):
            found = shutil.which(candidate)
            if not found:
                continue
            if candidate == "opencode.cmd":
                native = Path(found).parent / "node_modules" / "@opencode" / "cli" / "bin" / "opencode.exe"
                if native.is_file():
                    return str(native)
            return found

    found = shutil.which("opencode")
    if found and not (os.name == "nt" and found.lower().endswith(".ps1")):
        return found

    raise DaemonStartupError(
        "Could not locate `opencode` CLI binary. Install `@opencode/cli` or set OPENCODE_BIN."
    )


class DaemonManager:
    """Owns one `opencode serve` process pinned to an immutable canonical repository root."""

    MAX_RESTARTS = 3
    HEALTH_PROBE_TIMEOUT_S = 5.0
    READY_CUTOFF_S = 15.0

    def __init__(
        self,
        config: ServerConfig,
        credentials: EphemeralCredentials | None = None,
        *,
        canonical_root: Path | None = None,
        spawn_fn: Callable[..., subprocess.Popen[str]] | None = None,
        on_state_change: Callable[["DaemonManager"], Any] | None = None,
        sse_hub: Any | None = None,
    ) -> None:
        self.config = config
        self.credentials = credentials or EphemeralCredentials()
        self._spawn_fn = spawn_fn or subprocess.Popen
        self._canonical_root = Path(canonical_root or config.default_directory).expanduser().resolve()
        self._on_state_change = on_state_change
        if sse_hub is None:
            # Local import avoids a module-level daemon <-> stream import cycle.
            from ..stream.hub import SSEHub

            sse_hub = SSEHub()
        self.sse_hub = sse_hub

        self._lock = asyncio.Lock()
        self._state = DaemonState.STOPPED
        self._process: subprocess.Popen[str] | None = None
        self._port: int | None = None
        self._started_at: float | None = None
        self._restarts: int = 0
        self._version: str | None = None
        self._stderr_task: asyncio.Task[None] | None = None
        self._stdout_task: asyncio.Task[None] | None = None

        # v0.4.0 pool bookkeeping
        self._active_turns: int = 0
        self._paused_turns: int = 0
        self._last_used_monotonic: float = time.monotonic()

    @property
    def canonical_root(self) -> Path:
        """Immutable canonical repository root this manager is pinned to."""
        return self._canonical_root

    @property
    def active_turns(self) -> int:
        """Number of in-flight turns/requests currently holding this daemon."""
        return self._active_turns

    @property
    def paused_turns(self) -> int:
        """Number of paused (`needs_input`) turns keeping this daemon alive."""
        return self._paused_turns

    @property
    def state(self) -> DaemonState:
        return self._state

    @property
    def base_url(self) -> str:
        """Return the localhost base URL for the running daemon."""
        if self._port is None:
            raise DaemonStartupError("OpenCode daemon is not running")
        return f"http://{self.config.opencode_hostname}:{self._port}"

    def info(self) -> DaemonInfo:
        """Return safe runtime diagnostics (no passwords)."""
        alive = self._is_process_alive()
        uptime = (time.monotonic() - self._started_at) if (self._started_at and alive) else 0.0
        return DaemonInfo(
            state=self._state.value,
            pid=self._process.pid if (self._process and alive) else None,
            port=self._port if alive else None,
            hostname=self.config.opencode_hostname,
            cwd=str(self._canonical_root),
            uptime_s=round(uptime, 2),
            restarts=self._restarts,
            version=self._version,
        )

    def retain(self) -> None:
        """Increment the in-flight turn reference count."""
        self._active_turns += 1
        self._last_used_monotonic = time.monotonic()

    def release(self) -> None:
        """Decrement the in-flight turn reference count."""
        self._active_turns = max(0, self._active_turns - 1)
        self._last_used_monotonic = time.monotonic()

    def retain_paused(self) -> None:
        """Increment the paused-turn reference count (blocks idle eviction)."""
        self._paused_turns += 1
        self._last_used_monotonic = time.monotonic()

    def release_paused(self) -> None:
        """Decrement the paused-turn reference count."""
        self._paused_turns = max(0, self._paused_turns - 1)
        self._last_used_monotonic = time.monotonic()

    def touch(self) -> None:
        """Record recent use for idle/LRU eviction ordering."""
        self._last_used_monotonic = time.monotonic()

    def _is_process_alive(self) -> bool:
        return self._process is not None and self._process.poll() is None

    def _can_reuse_process(self) -> bool:
        return self._is_process_alive() and self._port is not None and self.credentials.is_set

    def has_exited(self) -> bool:
        """Return True when a managed daemon process was started and has already terminated."""
        return self._process is not None and not self._is_process_alive()

    def _notify_state_change(self) -> None:
        callback = self._on_state_change
        if callback is None:
            return
        try:
            result = callback(self)
        except Exception:
            return
        if inspect.isawaitable(result):
            with contextlib.suppress(RuntimeError):
                asyncio.get_running_loop().create_task(result)

    async def _confirm_reusable_ready_locked(self, verify_health: bool) -> bool:
        """Probe a reusable process when requested and mark it READY on success."""
        if verify_health and not await self._probe_health():
            return False
        self._state = DaemonState.READY
        return True

    async def ensure_running(
        self,
        directory: Path | None = None,
        *,
        verify_health: bool = True,
    ) -> DaemonInfo:
        """Ensure the pinned daemon is healthy, spawning or restarting it if needed.

        `directory` is accepted for backward compatibility; the process is always spawned in
        `canonical_root` and routes per-request locations via the HTTP layer.
        """
        del directory
        async with self._lock:
            if not self.config.auto_serve:
                return await self._reuse_or_fail_locked(verify_health)
            if self._can_reuse_process():
                if await self._confirm_reusable_ready_locked(verify_health):
                    self._last_used_monotonic = time.monotonic()
                    self._notify_state_change()
                    return self.info()
                await self._stop_locked()
            info = await self._start_with_retries_locked()
            self._last_used_monotonic = time.monotonic()
            return info

    async def _reuse_or_fail_locked(self, verify_health: bool) -> DaemonInfo:
        """Reuse an already-running daemon when auto-serve is disabled, else fail clearly."""
        if self._can_reuse_process():
            if await self._confirm_reusable_ready_locked(verify_health):
                self._last_used_monotonic = time.monotonic()
                self._notify_state_change()
                return self.info()
        raise DaemonStartupError(
            "OPENCODE_AUTO_SERVE is disabled; the OpenCode daemon is not running. "
            "Start it explicitly with restart()."
        )

    async def restart(self, directory: Path | None = None) -> DaemonInfo:
        """Force a clean restart of the pinned daemon."""
        del directory
        async with self._lock:
            self._state = DaemonState.RESTARTING
            await self._stop_locked()
            self._restarts += 1
            info = await self._start_with_retries_locked()
            self._last_used_monotonic = time.monotonic()
            return info

    async def stop(self) -> None:
        """Gracefully terminate the managed daemon."""
        async with self._lock:
            await self._stop_locked()
            self._notify_state_change()

    async def _start_with_retries_locked(self) -> DaemonInfo:
        last_error: Exception | None = None
        for attempt in range(self.MAX_RESTARTS):
            if attempt > 0:
                self._state = DaemonState.RESTARTING
                self._restarts += 1
                await asyncio.sleep(min(0.2 * (2 ** (attempt - 1)), 1.6))
            try:
                await self._spawn_and_probe_locked()
                self._state = DaemonState.READY
                self._notify_state_change()
                return self.info()
            except Exception as exc:
                last_error = exc
                await self._stop_locked()
        self._state = DaemonState.FAILED
        self._notify_state_change()
        raise DaemonStartupError(f"Failed to start OpenCode daemon after {self.MAX_RESTARTS} attempts: {last_error}")

    def _serve_command(self, binary: str) -> list[str]:
        return [
            binary,
            "serve",
            "--port",
            str(self.config.opencode_port),
            "--hostname",
            self.config.opencode_hostname,
        ]

    @staticmethod
    def _popen_kwargs(target_cwd: Path) -> dict[str, object]:
        kwargs: dict[str, object] = {
            "cwd": str(target_cwd),
            "stdin": subprocess.DEVNULL,
            "stdout": subprocess.PIPE,
            "stderr": subprocess.PIPE,
            "text": True,
            "encoding": "utf-8",
            "errors": "replace",
            "bufsize": 1,
        }
        if os.name == "nt":
            kwargs["creationflags"] = getattr(subprocess, "CREATE_NO_WINDOW", 0)
        else:
            kwargs["start_new_session"] = True
        return kwargs

    async def _spawn_and_probe_locked(self) -> None:
        self._state = DaemonState.SPAWNING
        binary = resolve_opencode_binary(self.config.opencode_bin)
        proc = self._spawn_fn(self._serve_command(binary), **self._popen_kwargs(self._canonical_root))
        self._process = proc
        # Record the spawned PID immediately so a crash during stdout/health probing stays observable
        # in this owner's manifest and can be reaped by sibling/CLI sweeps.
        self._notify_state_change()

        if proc.stderr is not None:
            self._stderr_task = asyncio.create_task(self._drain_stream(proc.stderr, echo=True))

        port, password = await self._intercept_stdout(proc)
        self._port = port
        self.credentials.set_password(password)
        self._started_at = time.monotonic()

        self._state = DaemonState.PROBING
        await self._wait_until_ready()

    @staticmethod
    def _parse_startup_line(
        line: str, port: int | None, password: str | None
    ) -> tuple[int | None, str | None]:
        if port is None:
            match_port = _PORT_RE.search(line)
            if match_port:
                port = int(match_port.group(1))
        if password is None:
            match_pw = _PASSWORD_RE.search(line)
            if match_pw:
                password = match_pw.group(1)
        return port, password

    async def _intercept_stdout(self, proc: subprocess.Popen[str]) -> tuple[int, str]:
        """Read stdout lines until both ephemeral port and password are captured."""
        if proc.stdout is None:
            raise DaemonStartupError("OpenCode stdout pipe is unavailable")

        port: int | None = None
        password: str | None = None
        deadline = time.monotonic() + self.READY_CUTOFF_S

        while time.monotonic() < deadline:
            if proc.poll() is not None:
                raise DaemonStartupError(f"opencode serve exited prematurely with code {proc.returncode}")

            remaining = max(0.1, deadline - time.monotonic())
            try:
                line = await asyncio.wait_for(asyncio.to_thread(proc.stdout.readline), timeout=remaining)
            except TimeoutError as exc:
                raise DaemonStartupError("Timed out waiting for opencode serve port/password") from exc

            if not line:
                await asyncio.sleep(0.05)
                continue

            port, password = self._parse_startup_line(line, port, password)
            if port is not None and password is not None:
                # Keep draining stdout in background so the child never blocks on pipe writes.
                self._stdout_task = asyncio.create_task(self._drain_stream(proc.stdout))
                return port, password

        raise DaemonStartupError("Did not capture both port and ephemeral password from opencode serve")

    async def _wait_until_ready(self) -> None:
        """Poll `GET /api/info` with exponential backoff until ready or cutoff exceeded."""
        backoffs = [0.1, 0.2, 0.4, 0.8]
        deadline = time.monotonic() + self.READY_CUTOFF_S
        idx = 0
        while time.monotonic() < deadline:
            if await self._probe_health():
                return
            delay = backoffs[min(idx, len(backoffs) - 1)]
            idx += 1
            await asyncio.sleep(min(delay, max(0.05, deadline - time.monotonic())))
        raise DaemonStartupError("opencode serve failed health check before 15s cutoff")

    async def _probe_health(self) -> bool:
        if not self._is_process_alive() or self._port is None or not self.credentials.is_set:
            return False
        try:
            async with httpx.AsyncClient(timeout=self.HEALTH_PROBE_TIMEOUT_S) as client:
                resp = await client.get(
                    f"{self.base_url}/api/info",
                    headers={"Authorization": self.credentials.auth_header()},
                )
            if resp.status_code == 200:
                data = resp.json()
                if isinstance(data, dict) and data.get("version"):
                    self._version = str(data["version"])
                return True
            return False
        except (httpx.HTTPError, ValueError):
            return False

    async def _stop_locked(self) -> None:
        # Close the shared SSE hub before clearing credentials/terminating so subscribers get a
        # disconnect sentinel and the event socket never outlives the daemon.
        hub = self.sse_hub
        if hub is not None and callable(getattr(hub, "close", None)):
            with contextlib.suppress(Exception):
                await hub.close()
        stderr_task, self._stderr_task = self._stderr_task, None
        stdout_task, self._stdout_task = self._stdout_task, None
        for task in (stderr_task, stdout_task):
            if task is not None:
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task

        proc = self._process
        self._process = None
        self._port = None
        self._started_at = None
        self.credentials.clear()

        if proc is not None and proc.poll() is None:
            try:
                proc.terminate()
                await asyncio.to_thread(proc.wait, 3)
            except (subprocess.TimeoutExpired, OSError):
                with contextlib.suppress(OSError):
                    proc.kill()
                    await asyncio.to_thread(proc.wait, 2)

        self._state = DaemonState.STOPPED

    # Legacy PID-file helpers kept for compatibility; lifecycle no longer writes `.opencode-serve.pid`.
    def _write_pid_file(self, pid: int) -> None:
        write_pid_file(self.config.pid_file, pid)

    def _remove_pid_file(self) -> None:
        remove_pid_file(self.config.pid_file)

    @staticmethod
    async def _drain_stream(stream: object, *, echo: bool = False) -> None:
        """Consume a subprocess pipe in a background thread, optionally echoing lines to stderr."""

        def _read_all() -> None:
            readline = getattr(stream, "readline", None)
            if not callable(readline):
                return
            while True:
                line = readline()
                if not line:
                    break
                if echo:
                    print(f"[opencode] {line}", end="", file=sys.stderr)

        with contextlib.suppress(Exception):
            await asyncio.to_thread(_read_all)


class DaemonPool:
    """Coordinate one `DaemonManager` per canonical repository root (v0.4.0 Option A)."""

    def __init__(
        self,
        config: ServerConfig,
        *,
        spawn_fn: Callable[..., subprocess.Popen[str]] | None = None,
    ) -> None:
        self.config = config
        self._spawn_fn = spawn_fn
        self._daemons: dict[Path, DaemonManager] = {}
        self._key_cache: dict[Path, Path] = {}
        self._registry_lock = asyncio.Lock()
        self._manifest_lock = asyncio.Lock()
        self._manifest_tasks: set[asyncio.Task[None]] = set()
        self._started_at = datetime.now(timezone.utc).isoformat()

    # -- key resolution -----------------------------------------------------

    @staticmethod
    def _normalize_target(directory: Path | str | None, default: Path) -> Path:
        target = default if directory is None else directory
        return Path(target).expanduser().resolve()

    async def _resolve_key(self, directory: Path | None = None) -> Path:
        target = self._normalize_target(directory, self.config.default_directory)
        cached = self._key_cache.get(target)
        if cached is not None:
            return cached
        try:
            key = await resolve_canonical_repo_root(target)
        except GitError:
            key = target
        self._key_cache[target] = key
        return key

    def _resolve_key_sync(self, directory: Path | str | None = None) -> Path:
        target = self._normalize_target(directory, self.config.default_directory)
        cached = self._key_cache.get(target)
        if cached is not None:
            return cached
        try:
            key = resolve_canonical_repo_root_sync(target)
        except GitError:
            key = target
        self._key_cache[target] = key
        return key

    # -- lifecycle ----------------------------------------------------------

    def _make_manager(self, key: Path) -> DaemonManager:
        return DaemonManager(
            self.config,
            canonical_root=key,
            spawn_fn=self._spawn_fn,
            on_state_change=self._schedule_manifest_write,
        )

    async def _ensure_manager(self, key: Path, *, retain: bool = False) -> DaemonManager:
        """Atomically reuse/create a pooled manager for `key` while enforcing `max_daemons`.

        Capacity check, registry insertion, and the optional `retain()` happen under one
        `_registry_lock` critical section. When the pool is full, idle daemons are evicted
        outside the lock and the check retries; if nothing can be evicted, capacity is raised.
        """
        while True:
            async with self._registry_lock:
                existing = self._daemons.get(key)
                if existing is not None:
                    if retain:
                        existing.retain()
                    return existing
                if len(self._daemons) < self.config.max_daemons:
                    manager = self._make_manager(key)
                    self._daemons[key] = manager
                    if retain:
                        manager.retain()
                    return manager
            evicted = await self.evict_idle(force=True, max_evictions=1)
            if evicted == 0:
                raise DaemonStartupError(
                    f"Daemon pool is at capacity ({self.config.max_daemons} daemons) and no idle daemons can be evicted."
                )

    async def ensure_running(
        self,
        directory: Path | None = None,
        *,
        verify_health: bool = True,
        retain: bool = False,
    ) -> DaemonManager:
        """Ensure the daemon for `directory`'s canonical repo is running and return its handle.

        With `retain=True` the active-turn reference is acquired atomically with registration so
        a concurrent `evict_idle()` can never stop the returned daemon before the caller retains it.
        """
        key = await self._resolve_key(directory)
        dm = await self._ensure_manager(key, retain=retain)
        try:
            await dm.ensure_running(key, verify_health=verify_health)
        except Exception:
            # A failed initial spawn must not permanently occupy a pool slot or leak a reference.
            if retain:
                dm.release()
            await self._drop_failed_manager(key, dm)
            raise
        dm.touch()
        self._schedule_manifest_write()
        return dm

    async def _drop_failed_manager(self, key: Path, dm: DaemonManager) -> None:
        async with self._registry_lock:
            if (
                self._daemons.get(key) is dm
                and dm.active_turns == 0
                and dm.paused_turns == 0
                and dm.state in {DaemonState.STOPPED, DaemonState.FAILED}
            ):
                self._daemons.pop(key, None)
        self._schedule_manifest_write()

    @asynccontextmanager
    async def acquire(
        self,
        directory: Path | None = None,
        *,
        verify_health: bool = True,
    ) -> AsyncIterator[DaemonManager]:
        """Acquire the daemon handle for `directory` while holding an active-turn reference."""
        dm = await self.ensure_running(directory, verify_health=verify_health, retain=True)
        try:
            yield dm
        finally:
            dm.release()

    async def restart(self, directory: Path | None = None) -> DaemonManager:
        """Restart only the daemon serving `directory`'s canonical repo."""
        key = await self._resolve_key(directory)
        # Retain atomically so a concurrent `evict_idle(force=True)` cannot evict a freshly
        # created manager before `restart()` transitions it into `RESTARTING`.
        dm = await self._ensure_manager(key, retain=True)
        failed = False
        try:
            await dm.restart(key)
        except BaseException:
            failed = True
            raise
        finally:
            dm.release()
            if failed:
                await self._drop_failed_manager(key, dm)
        dm.touch()
        self._schedule_manifest_write()
        return dm

    async def stop(self, directory: Path | None = None) -> None:
        """Stop and unregister the daemon serving `directory`'s canonical repo."""
        key = await self._resolve_key(directory)
        async with self._registry_lock:
            dm = self._daemons.pop(key, None)
        if dm is not None:
            await dm.stop()
        self._schedule_manifest_write()

    async def stop_all(self) -> None:
        """Stop every pooled daemon concurrently."""
        async with self._registry_lock:
            items = list(self._daemons.items())
            self._daemons.clear()
        if items:
            await asyncio.gather(*(dm.stop() for _, dm in items), return_exceptions=True)
        self._schedule_manifest_write()

    async def evict_idle(self, *, force: bool = False, max_evictions: int | None = None) -> int:
        """Stop and unregister idle daemons; returns the number evicted.

        With `force=True` idle daemons are evicted in LRU order regardless of TTL (used for
        capacity pressure). `daemon_idle_ttl_s <= 0` disables TTL-based eviction.
        """
        now = time.monotonic()
        ttl = self.config.daemon_idle_ttl_s
        to_stop: list[DaemonManager] = []
        async with self._registry_lock:
            snapshot = list(self._daemons.items())

            candidates: list[tuple[Path, DaemonManager]] = []
            for key, dm in snapshot:
                if dm.active_turns > 0 or dm.paused_turns > 0:
                    continue
                if dm.state in {DaemonState.SPAWNING, DaemonState.PROBING, DaemonState.RESTARTING}:
                    continue
                if dm.state in {DaemonState.STOPPED, DaemonState.FAILED}:
                    candidates.append((key, dm))
                    continue
                if force or (ttl > 0 and (now - dm._last_used_monotonic) >= ttl):
                    candidates.append((key, dm))

            candidates.sort(key=lambda item: item[1]._last_used_monotonic)
            for key, dm in candidates:
                if max_evictions is not None and len(to_stop) >= max_evictions:
                    break
                # Re-verify under the lock and unregister *before* stopping so a concurrent
                # `acquire()`/`ensure_running()` can never receive a handle that is being stopped.
                if self._daemons.get(key) is not dm:
                    continue
                if dm.active_turns > 0 or dm.paused_turns > 0:
                    continue
                if dm.state in {
                    DaemonState.SPAWNING,
                    DaemonState.PROBING,
                    DaemonState.RESTARTING,
                }:
                    continue
                self._daemons.pop(key, None)
                to_stop.append(dm)

        if not to_stop:
            return 0
        await asyncio.gather(*(dm.stop() for dm in to_stop), return_exceptions=True)
        self._schedule_manifest_write()
        return len(to_stop)

    async def wait_until_idle(
        self,
        timeout_s: float | None = None,
        *,
        poll_interval_s: float = 0.05,
    ) -> bool:
        """Wait until no in-flight turns are active; returns False on timeout."""
        deadline = None if timeout_s is None else time.monotonic() + timeout_s
        while True:
            if self.active_turns_total() == 0:
                return True
            if deadline is not None and time.monotonic() >= deadline:
                return False
            await asyncio.sleep(poll_interval_s)

    # -- reference counting -------------------------------------------------

    def retain(self, dm: DaemonManager) -> None:
        dm.retain()

    def release(self, dm: DaemonManager) -> None:
        dm.release()

    def retain_paused(self, dm: DaemonManager) -> None:
        dm.retain_paused()

    def release_paused(self, dm: DaemonManager) -> None:
        dm.release_paused()

    def active_turns_total(self) -> int:
        return sum(dm.active_turns for dm in list(self._daemons.values()))

    # -- introspection ------------------------------------------------------

    def _stopped_info(self, key: Path) -> DaemonInfo:
        return DaemonInfo(
            state=DaemonState.STOPPED.value,
            pid=None,
            port=None,
            hostname=self.config.opencode_hostname,
            cwd=str(key),
            uptime_s=0.0,
            restarts=0,
            version=None,
        )

    def info(self, directory: Path | str | None = None) -> DaemonInfo:
        """Return safe diagnostics for the daemon serving `directory` (default repo when omitted)."""
        key = self._resolve_key_sync(directory)
        dm = self._daemons.get(key)
        if dm is None:
            return self._stopped_info(key)
        return dm.info()

    def info_all(self) -> list[DaemonInfo]:
        """Return safe diagnostics for every registered pooled daemon."""
        return [dm.info() for dm in list(self._daemons.values())]

    def all_secret_values(self) -> list[str]:
        """Collect every pooled daemon's ephemeral secret values for sanitization."""
        secrets: list[str] = []
        for dm in list(self._daemons.values()):
            secrets.extend(dm.credentials.secret_values())
        return secrets

    # -- owner-scoped manifest ---------------------------------------------

    def _schedule_manifest_write(self, _dm: DaemonManager | None = None) -> None:
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            self._write_manifest_now()
            return
        task = loop.create_task(self._write_manifest_async())
        self._manifest_tasks.add(task)
        task.add_done_callback(self._manifest_tasks.discard)

    async def _write_manifest_async(self) -> None:
        async with self._manifest_lock:
            self._write_manifest_now()

    def _write_manifest_now(self) -> None:
        entries: list[OwnerDaemonEntry] = []
        for key, dm in list(self._daemons.items()):
            info = dm.info()
            if info.pid is None:
                continue
            entries.append(
                OwnerDaemonEntry(
                    canonical_root=str(key),
                    opencode_pid=info.pid,
                    port=info.port,
                )
            )
        try:
            if not entries:
                remove_owner_manifest(self.config.runtime_dir)
                return
            manifest = OwnerManifest(
                mcp_pid=os.getpid(),
                started_at=self._started_at,
                daemons=tuple(entries),
            )
            write_owner_manifest(self.config.runtime_dir, manifest)
        except OSError:
            # Manifest persistence is best-effort and must never break daemon lifecycle.
            return

    async def flush_manifest(self) -> None:
        """Wait for pending manifest writes to settle."""
        tasks = list(self._manifest_tasks)
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

    async def remove_manifest(self) -> None:
        """Cancel pending manifest writes and delete this process's owner manifest."""
        tasks = list(self._manifest_tasks)
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        self._manifest_tasks.clear()
        remove_owner_manifest(self.config.runtime_dir)


class SingleDaemonPool:
    """Adapter exposing a legacy single `DaemonManager` through the `DaemonPool` surface."""

    def __init__(self, manager: DaemonManager) -> None:
        self._manager = manager
        self.config = manager.config

    @property
    def manager(self) -> DaemonManager:
        return self._manager

    async def ensure_running(
        self,
        directory: Path | None = None,
        *,
        verify_health: bool = True,
    ) -> DaemonManager:
        await self._manager.ensure_running(directory, verify_health=verify_health)
        return self._manager

    @asynccontextmanager
    async def acquire(
        self,
        directory: Path | None = None,
        *,
        verify_health: bool = True,
    ) -> AsyncIterator[DaemonManager]:
        dm = await self.ensure_running(directory, verify_health=verify_health)
        dm.retain()
        try:
            yield dm
        finally:
            dm.release()

    async def restart(self, directory: Path | None = None) -> DaemonManager:
        await self._manager.restart(directory)
        return self._manager

    async def stop(self, directory: Path | None = None) -> None:
        del directory
        await self._manager.stop()

    async def stop_all(self) -> None:
        await self._manager.stop()

    async def evict_idle(self, *, force: bool = False, max_evictions: int | None = None) -> int:
        del force, max_evictions
        return 0

    async def wait_until_idle(
        self,
        timeout_s: float | None = None,
        *,
        poll_interval_s: float = 0.05,
    ) -> bool:
        del timeout_s, poll_interval_s
        return self._manager.active_turns == 0

    def retain(self, dm: DaemonManager | None = None) -> None:
        (dm or self._manager).retain()

    def release(self, dm: DaemonManager | None = None) -> None:
        (dm or self._manager).release()

    def retain_paused(self, dm: DaemonManager | None = None) -> None:
        (dm or self._manager).retain_paused()

    def release_paused(self, dm: DaemonManager | None = None) -> None:
        (dm or self._manager).release_paused()

    def active_turns_total(self) -> int:
        return self._manager.active_turns

    def info(self, directory: Path | str | None = None) -> DaemonInfo:
        del directory
        return self._manager.info()

    def info_all(self) -> list[DaemonInfo]:
        return [self._manager.info()]

    def all_secret_values(self) -> list[str]:
        return self._manager.credentials.secret_values()

    async def flush_manifest(self) -> None:
        return None

    async def remove_manifest(self) -> None:
        return None


def coerce_daemon_pool(daemon: DaemonPool | SingleDaemonPool | DaemonManager | Any) -> Any:
    """Return a pool-like coordinator for either a `DaemonPool` or a legacy `DaemonManager`."""
    if isinstance(daemon, (DaemonPool, SingleDaemonPool)):
        return daemon
    if isinstance(daemon, DaemonManager):
        return SingleDaemonPool(daemon)
    return daemon
