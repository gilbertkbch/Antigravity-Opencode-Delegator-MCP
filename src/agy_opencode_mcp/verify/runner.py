"""Independent server-side verification command execution."""

from __future__ import annotations

import asyncio
import os
import subprocess
from pathlib import Path

from ..contract.models import VerificationResult
from ..util.locks import CrossProcessFileLock, FileLockTimeoutError


def _run_verification_sync(repo_root: Path, command: str, timeout_s: int, max_output_chars: int) -> VerificationResult:
    kwargs: dict[str, object] = {
        "cwd": str(repo_root),
        "shell": True,
        "stdin": subprocess.DEVNULL,
        "stdout": subprocess.PIPE,
        "stderr": subprocess.STDOUT,
        "text": True,
        "encoding": "utf-8",
        "errors": "replace",
    }
    if os.name == "nt":
        kwargs["creationflags"] = getattr(subprocess, "CREATE_NO_WINDOW", 0)

    try:
        proc = subprocess.run(command, timeout=timeout_s, **kwargs)
        output = proc.stdout or ""
        tail = output[-max_output_chars:] if len(output) > max_output_chars else output
        return VerificationResult(
            command=command,
            exit_code=proc.returncode,
            output_tail=tail.strip(),
            skipped=False,
        )
    except subprocess.TimeoutExpired as exc:
        raw = exc.stdout or ""
        if isinstance(raw, bytes):
            raw = raw.decode("utf-8", errors="replace")
        tail = raw[-max_output_chars:] if len(raw) > max_output_chars else raw
        suffix = f"\n[verification timed out after {timeout_s}s]"
        return VerificationResult(
            command=command,
            exit_code=124,
            output_tail=(tail.strip() + suffix).strip(),
            skipped=False,
        )


async def run_verification(
    repo_root: Path,
    command: str,
    *,
    timeout_s: int = 300,
    max_output_chars: int = 5000,
    lock_path: Path | None = None,
) -> VerificationResult:
    """Execute `command` non-interactively in `repo_root` and tail-truncate output.

    When `lock_path` is supplied (shared-tree mode), a cross-process verification mutex is
    acquired first so concurrent sibling builds do not run verification commands simultaneously
    against the same working tree.
    """
    if lock_path is None:
        return await asyncio.to_thread(_run_verification_sync, repo_root, command, timeout_s, max_output_chars)

    lock = CrossProcessFileLock(lock_path)
    try:
        await lock.acquire(timeout_s=float(timeout_s))
    except FileLockTimeoutError:
        return VerificationResult(
            command=command,
            exit_code=124,
            output_tail=f"[verification lock timed out after {timeout_s}s]",
            skipped=False,
        )
    try:
        return await asyncio.to_thread(_run_verification_sync, repo_root, command, timeout_s, max_output_chars)
    finally:
        await lock.release()
