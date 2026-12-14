"""Layer 1: Persistent OpenCode daemon lifecycle manager."""

from __future__ import annotations

import asyncio
import contextlib
import os
import re
import shutil
import signal
import subprocess
import sys
import time
from dataclasses import dataclass
from enum import Enum
from pathlib import Path
from typing import Callable

import httpx

from ..config import ServerConfig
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


def _is_opencode_pid_alive(pid: int) -> bool:
    """Check whether `pid` is an active `opencode` process before terminating it."""
    if pid <= 0:
        return False
    try:
        if os.name == "nt":
            res = subprocess.run(
                ["tasklist", "/FI", f"PID eq {pid}", "/FO", "CSV", "/NH"],
                capture_output=True,
                text=True,
                timeout=3,
                creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
            )
            return res.returncode == 0 and "opencode" in res.stdout.lower()
        res = subprocess.run(
            ["ps", "-p", str(pid), "-o", "comm="],
            capture_output=True,
            text=True,
            timeout=3,
        )
        return res.returncode == 0 and "opencode" in res.stdout.lower()
    except (OSError, subprocess.SubprocessError):
        return False


def _terminate_pid(pid: int) -> None:
    """Best-effort termination of an orphaned `opencode` process."""
    if not _is_opencode_pid_alive(pid):
        return
    try:
        if os.name == "nt":
            subprocess.run(
                ["taskkill", "/PID", str(pid), "/T", "/F"],
                capture_output=True,
                timeout=5,
                creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
            )
        else:
            os.kill(pid, signal.SIGTERM)
    except (OSError, subprocess.SubprocessError):
        pass


class DaemonManager:
    """Owns the `opencode serve` process, port-0 discovery, password capture, and health checks."""

    MAX_RESTARTS = 3
    HEALTH_PROBE_TIMEOUT_S = 5.0
    READY_CUTOFF_S = 15.0

    def __init__(
        self,
        config: ServerConfig,
        credentials: EphemeralCredentials | None = None,
        *,
        spawn_fn: Callable[..., subprocess.Popen[str]] | None = None,
    ) -> None:
        self.config = config
        self.credentials = credentials or EphemeralCredentials()
        self._spawn_fn = spawn_fn or subprocess.Popen

        self._lock = asyncio.Lock()
        self._state = DaemonState.STOPPED
        self._process: subprocess.Popen[str] | None = None
        self._port: int | None = None
        self._cwd: Path | None = None
        self._started_at: float | None = None
        self._restarts: int = 0
        self._version: str | None = None
        self._stderr_task: asyncio.Task[None] | None = None
        self._stdout_task: asyncio.Task[None] | None = None

    @property
    def base_url(self) -> str:
        """Return the localhost base URL for the running daemon."""
        if self._port is None:
            raise DaemonStartupError("OpenCode daemon is not running")
        return f"http://{self.config.opencode_hostname}:{self._port}"

    def info(self) -> DaemonInfo:
        """Return safe runtime diagnostics (no passwords)."""
        uptime = (time.monotonic() - self._started_at) if (self._started_at and self._is_process_alive()) else 0.0
        return DaemonInfo(
            state=self._state.value,
            pid=self._process.pid if (self._process and self._is_process_alive()) else None,
            port=self._port if self._is_process_alive() else None,
            hostname=self.config.opencode_hostname,
            cwd=str(self._cwd) if self._cwd else None,
            uptime_s=round(uptime, 2),
            restarts=self._restarts,
            version=self._version,
        )

    def _is_process_alive(self) -> bool:
        return self._process is not None and self._process.poll() is None

    def has_exited(self) -> bool:
        """Return True when a managed daemon process was started and has already terminated."""
        return self._process is not None and not self._is_process_alive()

    async def ensure_running(
        self,
        directory: Path | None = None,
        *,
        verify_health: bool = True,
    ) -> DaemonInfo:
        """Ensure a healthy daemon is running for `directory`, spawning or restarting if needed."""
        target_cwd = (directory or self.config.default_directory).resolve()

        async with self._lock:
            if not self.config.auto_serve:
                # Automatic spawning is disabled: only reuse an already-running daemon.
                if self._is_process_alive() and self._port is not None and self.credentials.is_set:
                    if self._cwd is not None and self._cwd != target_cwd:
                        raise DaemonStartupError(
                            "OPENCODE_AUTO_SERVE is disabled and the running daemon serves a different "
                            "directory; use restart() to start it explicitly."
                        )
                    if not verify_health or await self._probe_health():
                        self._state = DaemonState.READY
                        return self.info()
                raise DaemonStartupError(
                    "OPENCODE_AUTO_SERVE is disabled; the OpenCode daemon is not running. "
                    "Start it explicitly with restart()."
                )

            if self._is_process_alive() and self._port is not None and self.credentials.is_set:
                if self._cwd is not None and self._cwd != target_cwd:
                    await self._stop_locked()
                elif not verify_health or await self._probe_health():
                    self._state = DaemonState.READY
                    return self.info()
                else:
                    await self._stop_locked()

            return await self._start_with_retries_locked(target_cwd)

    async def restart(self, directory: Path | None = None) -> DaemonInfo:
        """Force a clean restart of the daemon."""
        target_cwd = (directory or self._cwd or self.config.default_directory).resolve()
        async with self._lock:
            self._state = DaemonState.RESTARTING
            await self._stop_locked()
            self._restarts += 1
            return await self._start_with_retries_locked(target_cwd)

    async def stop(self) -> None:
        """Gracefully terminate the managed daemon and remove the PID lockfile."""
        async with self._lock:
            await self._stop_locked()

    async def _start_with_retries_locked(self, target_cwd: Path) -> DaemonInfo:
        last_error: Exception | None = None
        for attempt in range(self.MAX_RESTARTS):
            if attempt > 0:
                self._state = DaemonState.RESTARTING
                self._restarts += 1
                await asyncio.sleep(min(0.2 * (2 ** (attempt - 1)), 1.6))
            try:
                await self._spawn_and_probe_locked(target_cwd)
                self._state = DaemonState.READY
                return self.info()
            except Exception as exc:
                last_error = exc
                await self._stop_locked()
        self._state = DaemonState.FAILED
        raise DaemonStartupError(f"Failed to start OpenCode daemon after {self.MAX_RESTARTS} attempts: {last_error}")

    async def _spawn_and_probe_locked(self, target_cwd: Path) -> None:
        self._cleanup_orphan_pid()
        self._state = DaemonState.SPAWNING
        binary = resolve_opencode_binary(self.config.opencode_bin)
        cmd = [
            binary,
            "serve",
            "--port",
            str(self.config.opencode_port),
            "--hostname",
            self.config.opencode_hostname,
        ]
        popen_kwargs: dict[str, object] = {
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
            popen_kwargs["creationflags"] = getattr(subprocess, "CREATE_NO_WINDOW", 0)
        else:
            popen_kwargs["start_new_session"] = True

        proc = self._spawn_fn(cmd, **popen_kwargs)
        self._process = proc
        self._cwd = target_cwd
        self._write_pid_file(proc.pid)

        if proc.stderr is not None:
            self._stderr_task = asyncio.create_task(self._drain_stream(proc.stderr, echo=True))

        port, password = await self._intercept_stdout(proc)
        self._port = port
        self.credentials.set_password(password)
        self._started_at = time.monotonic()

        self._state = DaemonState.PROBING
        await self._wait_until_ready()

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

            if port is None:
                match_port = _PORT_RE.search(line)
                if match_port:
                    port = int(match_port.group(1))
            if password is None:
                match_pw = _PASSWORD_RE.search(line)
                if match_pw:
                    password = match_pw.group(1)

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

        self._remove_pid_file()
        self._state = DaemonState.STOPPED

    def _cleanup_orphan_pid(self) -> None:
        pid_path = self.config.pid_file
        if not pid_path.is_file():
            return
        try:
            raw = pid_path.read_text(encoding="utf-8").strip()
            pid = int(raw)
        except (OSError, ValueError):
            self._remove_pid_file()
            return
        _terminate_pid(pid)
        self._remove_pid_file()

    def _write_pid_file(self, pid: int) -> None:
        try:
            self.config.pid_file.parent.mkdir(parents=True, exist_ok=True)
            self.config.pid_file.write_text(str(pid), encoding="utf-8")
        except OSError:
            pass

    def _remove_pid_file(self) -> None:
        with contextlib.suppress(OSError):
            if self.config.pid_file.is_file():
                self.config.pid_file.unlink()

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
