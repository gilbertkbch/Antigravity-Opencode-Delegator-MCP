"""Persistent delegator toggle state and shared daemon PID helpers."""

from __future__ import annotations

import contextlib
import csv
import io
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
DEFAULT_RUNTIME_DIRNAME = "agy-opencode"


def default_state_file() -> Path:
    """Return the default global delegator state file path."""
    return Path.home() / ".gemini" / "config" / "agy-opencode-state.json"


def default_runtime_dir() -> Path:
    """Return the default owner-scoped runtime registry directory."""
    return Path.home() / ".gemini" / "run" / DEFAULT_RUNTIME_DIRNAME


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


def _atomic_write_text(path: Path, payload: str) -> None:
    """Atomically write UTF-8 text to `path`, retrying transient Windows replace locks."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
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


def write_delegator_enabled(state_file: Path, enabled: bool) -> None:
    """Atomically persist the enabled flag to disk."""
    payload = json.dumps({"enabled": bool(enabled)}, indent=2) + "\n"
    _atomic_write_text(Path(state_file), payload)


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


def _query_tasklist_image_name(pid: int) -> str | None:
    """Return the Windows image name for `pid`, or None when absent.

    Raises `OSError`/`subprocess.SubprocessError` when the `tasklist` query itself fails
    (including timeouts) so callers can fail safe instead of assuming the process is dead.
    """
    res = subprocess.run(
        ["tasklist", "/FI", f"PID eq {pid}", "/FO", "CSV", "/NH"],
        capture_output=True,
        text=True,
        timeout=3,
        creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
    )
    if res.returncode != 0:
        raise OSError(f"tasklist exited with status {res.returncode}")
    output = res.stdout or ""
    if not output.strip():
        return None
    try:
        rows = list(csv.reader(io.StringIO(output)))
    except csv.Error as exc:
        raise OSError(f"tasklist CSV parse failed: {exc}") from exc
    for row in rows:
        if len(row) < 2:
            continue
        try:
            row_pid = int(row[1].strip())
        except ValueError:
            continue
        if row_pid == pid:
            return (row[0] or "").strip()
    return None


def is_opencode_pid_alive(pid: int) -> bool:
    """Check whether `pid` is an active `opencode` process before terminating it."""
    if pid <= 0:
        return False
    try:
        if os.name == "nt":
            name = _query_tasklist_image_name(pid)
            return name is not None and "opencode" in name.lower()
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


# ---------------------------------------------------------------------------
# Owner-scoped daemon PID registry (v0.4.0)
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class OwnerDaemonEntry:
    """One pooled `opencode serve` child owned by an MCP process."""

    canonical_root: str
    opencode_pid: int
    port: int | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "canonical_root": self.canonical_root,
            "opencode_pid": self.opencode_pid,
            "port": self.port,
        }

    @classmethod
    def from_dict(cls, payload: Any) -> "OwnerDaemonEntry | None":
        if not isinstance(payload, dict):
            return None
        root = payload.get("canonical_root")
        pid = payload.get("opencode_pid")
        if not isinstance(root, str) or not root.strip():
            return None
        if not isinstance(pid, int) or isinstance(pid, bool):
            return None
        port = payload.get("port")
        if not isinstance(port, int) or isinstance(port, bool):
            port = None
        return cls(canonical_root=root, opencode_pid=pid, port=port)


@dataclass(frozen=True, slots=True)
class OwnerManifest:
    """Per-MCP-process manifest listing its pooled daemons."""

    mcp_pid: int
    started_at: str
    daemons: tuple[OwnerDaemonEntry, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "mcp_pid": self.mcp_pid,
            "started_at": self.started_at,
            "daemons": [entry.to_dict() for entry in self.daemons],
        }

    @classmethod
    def from_dict(cls, payload: Any) -> "OwnerManifest | None":
        if not isinstance(payload, dict):
            return None
        mcp_pid = payload.get("mcp_pid")
        if not isinstance(mcp_pid, int) or isinstance(mcp_pid, bool):
            return None
        started_at = payload.get("started_at")
        if not isinstance(started_at, str):
            started_at = ""
        raw_daemons = payload.get("daemons")
        daemons: list[OwnerDaemonEntry] = []
        if isinstance(raw_daemons, list):
            for item in raw_daemons:
                entry = OwnerDaemonEntry.from_dict(item)
                if entry is not None:
                    daemons.append(entry)
        return cls(mcp_pid=mcp_pid, started_at=started_at, daemons=tuple(daemons))


def owner_manifest_path(runtime_dir: Path, mcp_pid: int | None = None) -> Path:
    """Return `mcp-<mcp_pid>.json` inside `runtime_dir` (defaults to this process)."""
    pid = os.getpid() if mcp_pid is None else int(mcp_pid)
    return Path(runtime_dir) / f"mcp-{pid}.json"


def write_owner_manifest(runtime_dir: Path, manifest: OwnerManifest) -> Path:
    """Atomically persist an owner manifest, returning its path."""
    path = owner_manifest_path(runtime_dir, manifest.mcp_pid)
    _atomic_write_text(path, json.dumps(manifest.to_dict(), indent=2) + "\n")
    return path


def read_owner_manifest(path: Path) -> OwnerManifest | None:
    """Load an owner manifest, returning None when missing or malformed."""
    raw = _read_text_with_retry(Path(path))
    if raw is None or not raw.strip():
        return None
    try:
        payload = json.loads(raw)
    except (TypeError, ValueError):
        return None
    return OwnerManifest.from_dict(payload)


def list_owner_manifests(runtime_dir: Path) -> list[tuple[Path, OwnerManifest]]:
    """Return `(path, manifest)` pairs for all readable manifests in `runtime_dir`."""
    root = Path(runtime_dir)
    if not root.is_dir():
        return []
    manifests: list[tuple[Path, OwnerManifest]] = []
    for path in sorted(root.glob("mcp-*.json")):
        manifest = read_owner_manifest(path)
        if manifest is not None:
            manifests.append((path, manifest))
    return manifests


def remove_owner_manifest(runtime_dir: Path, mcp_pid: int | None = None) -> None:
    """Remove the owner manifest for `mcp_pid` (defaults to this process), ignoring errors."""
    with contextlib.suppress(OSError):
        path = owner_manifest_path(runtime_dir, mcp_pid)
        if path.is_file():
            path.unlink()


def is_pid_alive(pid: int) -> bool:
    """Return True when `pid` refers to a live OS process (name-agnostic liveness check).

    Fails safe: if liveness cannot be determined (e.g. `tasklist` times out or raises `OSError`),
    return True so owner-manifest sweeps skip reaping instead of treating a possibly-live owner as dead.
    """
    if not isinstance(pid, int) or isinstance(pid, bool) or pid <= 0:
        return False
    if pid == os.getpid():
        return True
    if os.name == "nt":
        try:
            return _query_tasklist_image_name(pid) is not None
        except (OSError, subprocess.SubprocessError):
            return True
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        # Fail safe: an inconclusive probe must never trigger reaping of a live owner.
        return True


def _owner_pid_alive_safe(alive_check: Callable[[int], bool], pid: int) -> bool:
    """Return owner liveness, failing safe (True/skip reaping) if the probe raises."""
    try:
        return bool(alive_check(pid))
    except Exception:
        return True


def _manifest_pid_from_name(path: Path) -> int | None:
    stem = path.stem
    if not stem.startswith("mcp-"):
        return None
    try:
        return int(stem[4:])
    except ValueError:
        return None


def cleanup_dead_owner_daemons(
    runtime_dir: Path,
    *,
    is_pid_alive_fn: Callable[[int], bool] | None = None,
    is_opencode_pid_alive_fn: Callable[[int], bool] | None = None,
    terminate_fn: Callable[[int], None] | None = None,
) -> list[int]:
    """Reap daemons owned by dead MCP processes; never touch live sibling MCP processes."""
    root = Path(runtime_dir)
    if not root.is_dir():
        return []
    alive_check = is_pid_alive_fn or is_pid_alive
    opencode_check = is_opencode_pid_alive_fn or is_opencode_pid_alive
    terminate = terminate_fn or terminate_pid
    current_pid = os.getpid()
    terminated: list[int] = []

    for path in sorted(root.glob("mcp-*.json")):
        manifest = read_owner_manifest(path)
        file_pid = _manifest_pid_from_name(path)
        candidate_pids = {
            pid
            for pid in (manifest.mcp_pid if manifest is not None else None, file_pid)
            if pid is not None
        }
        if not candidate_pids:
            continue
        if any(pid == current_pid or _owner_pid_alive_safe(alive_check, pid) for pid in candidate_pids):
            continue
        if manifest is not None:
            for daemon in manifest.daemons:
                pid = daemon.opencode_pid
                if pid <= 0 or pid == current_pid:
                    continue
                if opencode_check(pid):
                    terminate(pid)
                    terminated.append(pid)
        with contextlib.suppress(OSError):
            path.unlink()
    return terminated
