"""In-memory ephemeral credential management for the OpenCode daemon."""

from __future__ import annotations

import base64
from dataclasses import dataclass, field


@dataclass(slots=True)
class EphemeralCredentials:
    """Holds OpenCode's runtime password in memory only, never on disk or in logs."""

    username: str = "opencode"
    _password: str | None = field(default=None, repr=False)

    def set_password(self, password: str) -> None:
        """Store a newly intercepted ephemeral password in memory."""
        if not password:
            raise ValueError("Ephemeral password cannot be empty")
        self._password = password

    def clear(self) -> None:
        """Clear the in-memory password on daemon teardown."""
        self._password = None

    @property
    def is_set(self) -> bool:
        """Whether an ephemeral password is currently captured."""
        return bool(self._password)

    def auth_header(self) -> str:
        """Return the HTTP Basic Authorization header value."""
        if not self._password:
            raise RuntimeError("OpenCode ephemeral password has not been captured")
        token = base64.b64encode(f"{self.username}:{self._password}".encode("utf-8")).decode("ascii")
        return f"Basic {token}"

    def secret_values(self) -> list[str]:
        """Return active secret strings for output sanitization."""
        if not self._password:
            return []
        return [self._password, self.auth_header()]
