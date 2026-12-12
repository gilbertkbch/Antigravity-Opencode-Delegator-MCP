"""Credential and secret redaction before output leaves the server."""

from __future__ import annotations

import re
from collections.abc import Iterable

_SECRET_PATTERNS: tuple[tuple[re.Pattern[str], str], ...] = (
    (re.compile(r"Basic\s+[A-Za-z0-9+/=]{12,}", re.IGNORECASE), "Basic [REDACTED]"),
    (re.compile(r"Bearer\s+[A-Za-z0-9._\-]{12,}", re.IGNORECASE), "Bearer [REDACTED]"),
    (re.compile(r"\bsk-[A-Za-z0-9_\-]{16,}\b"), "[REDACTED_KEY]"),
    (re.compile(r"\bgh[pousr]_[A-Za-z0-9_]{16,}\b"), "[REDACTED_TOKEN]"),
    (re.compile(r"\bAIza[0-9A-Za-z\-_]{20,}\b"), "[REDACTED_KEY]"),
    (re.compile(r"(?i)(server\s+password\s+)\S+"), r"\1[REDACTED]"),
)


def sanitize_text(text: str, extra_secrets: Iterable[str] = ()) -> str:
    """Redact known secret patterns and explicit runtime credentials from `text`."""
    if not text:
        return ""
    cleaned = text
    for secret in extra_secrets:
        if secret and len(secret) >= 4:
            cleaned = cleaned.replace(secret, "[REDACTED]")
    for pattern, replacement in _SECRET_PATTERNS:
        cleaned = pattern.sub(replacement, cleaned)
    return cleaned
