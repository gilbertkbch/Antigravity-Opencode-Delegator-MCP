"""Layer 1: Runtime substrate (OpenCode daemon lifecycle, credentials, HTTP client)."""

from .credentials import EphemeralCredentials
from .http_client import OpenCodeClient, OpenCodeHTTPError
from .manager import (
    DaemonInfo,
    DaemonManager,
    DaemonPool,
    DaemonStartupError,
    DaemonState,
    SingleDaemonPool,
    coerce_daemon_pool,
)

__all__ = [
    "DaemonInfo",
    "DaemonManager",
    "DaemonPool",
    "DaemonStartupError",
    "DaemonState",
    "EphemeralCredentials",
    "OpenCodeClient",
    "OpenCodeHTTPError",
    "SingleDaemonPool",
    "coerce_daemon_pool",
]
