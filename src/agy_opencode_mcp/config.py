"""Environment-backed runtime configuration for the delegation MCP server."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from .state import default_state_file


DEFAULT_PROVIDER = "opencode"
DEFAULT_MODEL = "deepseek-v4.1-flash-free"


def _env_int(name: str, default: int) -> int:
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return default
    try:
        return int(raw.strip())
    except ValueError:
        return default


def _env_float(name: str, default: float) -> float:
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return default
    try:
        return float(raw.strip())
    except ValueError:
        return default


def _env_bool(name: str, default: bool) -> bool:
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


@dataclass(frozen=True, slots=True)
class ServerConfig:
    """Immutable configuration resolved from environment variables."""

    opencode_bin: str | None
    opencode_port: int
    opencode_hostname: str
    auto_serve: bool
    default_provider: str
    default_model: str
    max_output_chars: int
    max_output_chars_ceiling: int
    wall_clock_s: int
    wall_clock_s_ceiling: int
    archive_dir: str
    default_directory: Path
    pid_file: Path
    state_file: Path
    worker_shell: str = "auto"
    governor_enabled: bool = True
    soft_deadline_fraction: float = 0.8
    wrapup_reserve_s: int = 90

    @classmethod
    def from_env(cls, default_directory: Path | None = None) -> "ServerConfig":
        """Build configuration from process environment variables."""
        root = (default_directory or Path.cwd()).resolve()
        pid_dir = Path(os.environ.get("DELEGATION_PID_DIR", str(root)))
        state_raw = (
            os.environ.get("DELEGATION_STATE_FILE")
            or os.environ.get("DELEGATION_DELEGATOR_STATE_FILE")
            or os.environ.get("OPENCODE_DELEGATOR_STATE_FILE")
        )
        state_file = (
            Path(state_raw).expanduser()
            if state_raw
            else default_state_file()
        )
        return cls(
            opencode_bin=os.environ.get("OPENCODE_BIN") or None,
            opencode_port=_env_int("OPENCODE_PORT", 0),
            opencode_hostname=os.environ.get("OPENCODE_HOSTNAME", "127.0.0.1"),
            auto_serve=_env_bool("OPENCODE_AUTO_SERVE", True),
            default_provider=os.environ.get("OPENCODE_DEFAULT_PROVIDER") or DEFAULT_PROVIDER,
            default_model=os.environ.get("OPENCODE_DEFAULT_MODEL") or DEFAULT_MODEL,
            max_output_chars=_env_int("DELEGATION_MAX_OUTPUT_CHARS", 10000),
            max_output_chars_ceiling=_env_int("DELEGATION_MAX_OUTPUT_CHARS_CEILING", 20000),
            wall_clock_s=_env_int("DELEGATION_WALL_CLOCK_S", 1200),
            wall_clock_s_ceiling=_env_int("DELEGATION_WALL_CLOCK_S_CEILING", 7200),
            archive_dir=os.environ.get("DELEGATION_ARCHIVE_DIR", ".agents"),
            default_directory=root,
            pid_file=pid_dir / ".opencode-serve.pid",
            state_file=state_file,
            worker_shell=(os.environ.get("DELEGATION_WORKER_SHELL", "auto") or "auto").strip().lower(),
            governor_enabled=_env_bool("DELEGATION_GOVERNOR_ENABLED", True),
            soft_deadline_fraction=_env_float("DELEGATION_SOFT_DEADLINE_FRACTION", 0.8),
            wrapup_reserve_s=_env_int("DELEGATION_WRAPUP_RESERVE_S", 90),
        )

    @property
    def delegator_state_file(self) -> Path:
        """Alias for the persisted delegator toggle state file."""
        return self.state_file
