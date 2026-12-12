"""Layer 1: Runtime substrate (OpenCode daemon lifecycle, credentials, HTTP client)."""

from .credentials import EphemeralCredentials
from .http_client import OpenCodeClient, OpenCodeHTTPError
from .manager import DaemonInfo, DaemonManager, DaemonStartupError

__all__ = [
    "DaemonInfo",
    "DaemonManager",
    "DaemonStartupError",
    "EphemeralCredentials",
    "OpenCodeClient",
    "OpenCodeHTTPError",
]
