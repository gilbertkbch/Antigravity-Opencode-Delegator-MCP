"""Persistent delegator toggle state and shared daemon PID helpers."""

from __future__ import annotations

import contextlib
import json
import os
import signal
import subprocess
import tempfile
import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

DEFAULT_PID_FILENAME = ".opencode-serve.pid"
DEFAULT_STATE_FILENAME = ".opencode-delegator-state.json"


def default_state_file() -> Path:
    """Return the default global delegator state file path."""
    return Path.home() / ".gemini" / "config" / "agy-opencode-state.json"


def _coerce_bool(value: Any) -> bool | None:
    if isinstance(value, bool):
        return value
    if isinstance(value, int | float):
        if value == 0:
            return False
        if value == 1:
            return True
        return None
    if isinstance(value, str):
        normalized = value.strip().lower()
        if normalized in {"1", "true", "yes", "on", "enabled"}:
            return True
        if normalized in {"0", "false", "no", "off", "disabled"}:
            return False
    return None


@dataclass(frozen=True, slots=True)
class DelegatorState:
    """Persistent on/off state for the delegation tools."""

    enabled: bool = True

    @classmethod
    def from_file(cls, state_file: Path) -> "DelegatorState":
        return cls(enabled=read_delegator_enabled(state_file))

    def to_dict(self) -> dict[str, bool]:
        return {"enabled": self.enabled}


def _read_text_with_retry(path: Path, *, attempts: int = 3) -> str | None:
    """Read UTF-8 text, retrying transient PermissionError locks on Windows."""
    for attempt in range(attempts):
        try:
            return path.read_text(encoding="utf-8")
        except FileNotFoundError:
            return None
        except PermissionError:
            if attempt < attempts - 1:
                time.sleep(0.01)
                continue
            return None
        except OSError:
            return None
    return None


def read_delegator_enabled(state_file: Path) -> bool:
    """Return the persisted enabled flag, defaulting to True when absent or invalid."""
    raw = _read_text_with_retry(Path(state_file))
    if raw is None or not raw.strip():
        return True
    try:
        payload = json.loads(raw)
    except (TypeError, ValueError):
        return True

    if isinstance(payload, dict):
        if "enabled" not in payload:
            return True
        parsed = _coerce_bool(payload.get("enabled"))
    else:
        parsed = _coerce_bool(payload)
    return True if parsed is None else parsed


def read_delegator_state(state_file: Path) -> DelegatorState:
    """Load the full delegator state snapshot from disk."""
    return DelegatorState.from_file(state_file)


def write_delegator_enabled(state_file: Path, enabled: bool) -> None:
    """Atomically persist the enabled flag to disk."""
    path = Path(state_file)
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = json.dumps({"enabled": bool(enabled)}, indent=2) + "\n"

    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=str(path.parent))
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as handle:
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
        for attempt in range(5):
            try:
                os.replace(tmp_path, path)
                break
            except PermissionError:
                if attempt == 4:
                    raise
                time.sleep(0.01)
    except BaseException:
        with contextlib.suppress(OSError):
            tmp_path.unlink()
        raise


def write_delegator_state(state_file: Path, state: DelegatorState | bool) -> None:
    """Persist a `DelegatorState` snapshot or boolean flag atomically."""
    enabled = state.enabled if isinstance(state, DelegatorState) else bool(state)
    write_delegator_enabled(state_file, enabled)


def state_file_signature(state_file: Path) -> tuple[int, int, int] | None:
    """Return an mtime/size signature for change detection, or None when absent."""
    try:
        stat = Path(state_file).stat()
    except OSError:
        return None
    return (stat.st_mtime_ns, stat.st_size, stat.st_ctime_ns)


# Backwards-friendly aliases kept for existing callers.
def load_delegator_state(state_file: Path) -> DelegatorState:
    return read_delegator_state(state_file)


def save_delegator_state(state_file: Path, state: DelegatorState | bool) -> None:
    write_delegator_state(state_file, state)


def load_state(state_file: Path) -> bool:
    return read_delegator_enabled(state_file)


def save_state(state_file: Path, enabled: bool) -> None:
    write_delegator_enabled(state_file, enabled)


def is_opencode_pid_alive(pid: int) -> bool:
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


def terminate_pid(pid: int) -> None:
    """Best-effort termination of an orphaned `opencode` process."""
    if not is_opencode_pid_alive(pid):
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


def read_pid_file(pid_file: Path) -> int | None:
    """Read an integer PID from a lockfile, returning None when absent or malformed."""
    try:
        raw = Path(pid_file).read_text(encoding="utf-8").strip()
    except OSError:
        return None
    try:
        return int(raw)
    except ValueError:
        return None


def write_pid_file(pid_file: Path, pid: int) -> None:
    """Write the daemon PID to a lockfile, ignoring filesystem errors."""
    try:
        path = Path(pid_file)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(str(pid), encoding="utf-8")
    except OSError:
        pass


def remove_pid_file(pid_file: Path) -> None:
    """Remove a daemon PID lockfile if it exists."""
    with contextlib.suppress(OSError):
        path = Path(pid_file)
        if path.is_file():
            path.unlink()


def cleanup_orphan_pid(
    pid_file: Path,
    *,
    terminate_fn: Callable[[int], None] | None = None,
) -> None:
    """Terminate an orphaned daemon recorded in `pid_file` and remove the lockfile."""
    path = Path(pid_file)
    if not path.is_file():
        return
    try:
        raw = path.read_text(encoding="utf-8").strip()
        pid = int(raw)
    except (OSError, ValueError):
        remove_pid_file(path)
        return
    (terminate_fn or terminate_pid)(pid)
    remove_pid_file(path)


# Private aliases kept for code that imported the historical manager helpers.
_is_opencode_pid_alive = is_opencode_pid_alive
_terminate_pid = terminate_pid
