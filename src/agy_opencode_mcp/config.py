"""Environment-backed runtime configuration for the delegation MCP server."""

from __future__ import annotations

import os
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import TypeVar

from .state import default_runtime_dir, default_state_file


DEFAULT_PROVIDER = "opencode"
DEFAULT_MODEL = "deepseek-v4.1-flash-free"
_TRUTHY_VALUES = frozenset({"1", "true", "yes", "on"})

_NumberT = TypeVar("_NumberT", int, float)


def _env_value(name: str) -> str | None:
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return None
    return raw.strip()


def _env_number(name: str, default: _NumberT, cast: Callable[[str], _NumberT]) -> _NumberT:
    raw = _env_value(name)
    if raw is None:
        return default
    try:
        return cast(raw)
    except ValueError:
        return default


def _env_bool(name: str, default: bool) -> bool:
    raw = _env_value(name)
    if raw is None:
        return default
    return raw.lower() in _TRUTHY_VALUES


def _env_csv_tuple(name: str) -> tuple[str, ...]:
    raw = _env_value(name)
    if raw is None:
        return ()
    return tuple(item.strip() for item in raw.split(",") if item.strip())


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
    runtime_dir: Path = field(default_factory=default_runtime_dir)
    max_daemons: int = 8
    daemon_idle_ttl_s: int = 1800
    max_concurrent_workers: int = 8
    verify_allow_shell: bool = False
    verify_allowed_commands: tuple[str, ...] = ()
    auto_approve: bool = False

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
        runtime_raw = _env_value("DELEGATION_RUNTIME_DIR")
        runtime_dir = Path(runtime_raw).expanduser() if runtime_raw else default_runtime_dir()
        max_daemons = max(1, _env_number("DELEGATION_MAX_DAEMONS", 8, int))
        daemon_idle_ttl_s = _env_number("DELEGATION_DAEMON_IDLE_TTL_S", 1800, int)
        max_concurrent_workers = max(1, _env_number("DELEGATION_MAX_CONCURRENT_WORKERS", 8, int))
        return cls(
            opencode_bin=_env_value("OPENCODE_BIN"),
            opencode_port=_env_number("OPENCODE_PORT", 0, int),
            opencode_hostname=_env_value("OPENCODE_HOSTNAME") or "127.0.0.1",
            auto_serve=_env_bool("OPENCODE_AUTO_SERVE", True),
            default_provider=_env_value("OPENCODE_DEFAULT_PROVIDER") or DEFAULT_PROVIDER,
            default_model=_env_value("OPENCODE_DEFAULT_MODEL") or DEFAULT_MODEL,
            max_output_chars=_env_number("DELEGATION_MAX_OUTPUT_CHARS", 10000, int),
            max_output_chars_ceiling=_env_number("DELEGATION_MAX_OUTPUT_CHARS_CEILING", 20000, int),
            wall_clock_s=_env_number("DELEGATION_WALL_CLOCK_S", 1200, int),
            wall_clock_s_ceiling=_env_number("DELEGATION_WALL_CLOCK_S_CEILING", 7200, int),
            archive_dir=_env_value("DELEGATION_ARCHIVE_DIR") or ".agents",
            default_directory=root,
            pid_file=pid_dir / ".opencode-serve.pid",
            state_file=state_file,
            worker_shell=(_env_value("DELEGATION_WORKER_SHELL") or "auto").lower(),
            governor_enabled=_env_bool("DELEGATION_GOVERNOR_ENABLED", True),
            soft_deadline_fraction=_env_number("DELEGATION_SOFT_DEADLINE_FRACTION", 0.8, float),
            wrapup_reserve_s=_env_number("DELEGATION_WRAPUP_RESERVE_S", 90, int),
            runtime_dir=runtime_dir,
            max_daemons=max_daemons,
            daemon_idle_ttl_s=daemon_idle_ttl_s,
            max_concurrent_workers=max_concurrent_workers,
            verify_allow_shell=_env_bool("DELEGATION_VERIFY_ALLOW_SHELL", False),
            verify_allowed_commands=_env_csv_tuple("DELEGATION_VERIFY_ALLOWED_COMMANDS"),
            auto_approve=_env_bool("DELEGATION_AUTO_APPROVE", False),
        )

    @property
    def delegator_state_file(self) -> Path:
        """Alias for the persisted delegator toggle state file."""
        return self.state_file
