"""Independent server-side verification command execution."""

from __future__ import annotations

import asyncio
import contextlib
import os
import shutil
import signal
import subprocess
from collections.abc import Iterable, Sequence
from pathlib import Path

from ..contract.models import VerificationResult
from ..util.locks import CrossProcessFileLock, FileLockTimeoutError
from .command import VerificationCommandError, parse_verification_command, validate_windows_batch_args

_STRIPPED_ENV_PREFIXES = ("OPENCODE_", "DELEGATION_")


def _build_verification_env(extra_secrets: Iterable[str] = ()) -> dict[str, str]:
    secret_values = {s for s in extra_secrets if s and len(s) >= 4}
    sanitized: dict[str, str] = {}
    for key, value in os.environ.items():
        if key.upper().startswith(_STRIPPED_ENV_PREFIXES):
            continue
        if secret_values and value in secret_values:
            continue
        sanitized[key] = value
    return sanitized


def _resolve_executable(repo_root: Path, exe: str, env: dict[str, str]) -> str:
    if "/" in exe or "\\" in exe:
        candidate = Path(exe)
        if not candidate.is_absolute():
            candidate = (repo_root / candidate).resolve()
        if candidate.is_file():
            return str(candidate)
        found = shutil.which(str(candidate), path=env.get("PATH"))
        return found or str(candidate)
    found = shutil.which(exe, path=env.get("PATH"))
    return found or exe


def _terminate_process_tree(proc: subprocess.Popen[str]) -> None:
    if proc.poll() is not None:
        return
    if os.name == "nt":
        with contextlib.suppress(OSError, subprocess.SubprocessError):
            subprocess.run(
                ["taskkill", "/PID", str(proc.pid), "/T", "/F"],
                capture_output=True,
                timeout=5,
                creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
            )
        if proc.poll() is None:
            with contextlib.suppress(OSError):
                proc.kill()
        return
    with contextlib.suppress(ProcessLookupError, PermissionError, OSError):
        os.killpg(proc.pid, signal.SIGTERM)
    with contextlib.suppress(subprocess.TimeoutExpired):
        proc.wait(timeout=0.5)
    if proc.poll() is None:
        with contextlib.suppress(ProcessLookupError, PermissionError, OSError):
            os.killpg(proc.pid, signal.SIGKILL)
        with contextlib.suppress(OSError):
            proc.kill()


def _truncate_tail(output: str, max_output_chars: int) -> str:
    return output[-max_output_chars:] if len(output) > max_output_chars else output


def _coerce_text(raw: str | bytes | None) -> str:
    if raw is None:
        return ""
    if isinstance(raw, bytes):
        return raw.decode("utf-8", errors="replace")
    return raw


def _run_verification_sync(
    repo_root: Path,
    command: str,
    timeout_s: int,
    max_output_chars: int,
    *,
    allow_shell: bool = False,
    allowed_commands: Sequence[str] = (),
    extra_secrets: Iterable[str] = (),
) -> VerificationResult:
    try:
        parsed = parse_verification_command(
            command,
            allow_shell=allow_shell,
            allowed_commands=allowed_commands,
        )
    except VerificationCommandError as exc:
        return VerificationResult(
            command=command,
            exit_code=126,
            output_tail=_truncate_tail(f"[verification command rejected: {exc}]", max_output_chars).strip(),
            skipped=False,
        )

    env = _build_verification_env(extra_secrets)
    if allow_shell:
        popen_args: str | list[str] = parsed[0]
    else:
        resolved_exe = _resolve_executable(repo_root, parsed[0], env)
        try:
            validate_windows_batch_args(resolved_exe, parsed[1:])
        except VerificationCommandError as exc:
            return VerificationResult(
                command=command,
                exit_code=126,
                output_tail=_truncate_tail(f"[verification command rejected: {exc}]", max_output_chars).strip(),
                skipped=False,
            )
        popen_args = [resolved_exe, *parsed[1:]]

    kwargs: dict[str, object] = {
        "cwd": str(repo_root),
        "shell": allow_shell,
        "env": env,
        "stdin": subprocess.DEVNULL,
        "stdout": subprocess.PIPE,
        "stderr": subprocess.STDOUT,
        "text": True,
        "encoding": "utf-8",
        "errors": "replace",
    }
    if os.name == "nt":
        kwargs["creationflags"] = getattr(subprocess, "CREATE_NO_WINDOW", 0) | getattr(
            subprocess, "CREATE_NEW_PROCESS_GROUP", 0
        )
    else:
        kwargs["start_new_session"] = True

    try:
        proc: subprocess.Popen[str] = subprocess.Popen(popen_args, **kwargs)  # type: ignore[call-overload]
    except OSError as exc:
        return VerificationResult(
            command=command,
            exit_code=127,
            output_tail=_truncate_tail(f"[verification command failed to start: {exc}]", max_output_chars).strip(),
            skipped=False,
        )

    try:
        stdout, _ = proc.communicate(timeout=timeout_s)
        tail = _truncate_tail(_coerce_text(stdout), max_output_chars)
        return VerificationResult(
            command=command,
            exit_code=proc.returncode,
            output_tail=tail.strip(),
            skipped=False,
        )
    except subprocess.TimeoutExpired as exc:
        _terminate_process_tree(proc)
        partial = _coerce_text(exc.output or exc.stdout)
        try:
            rem_out, _ = proc.communicate(timeout=2)
            if rem_out:
                partial = partial + _coerce_text(rem_out)
        except (subprocess.TimeoutExpired, OSError):
            with contextlib.suppress(OSError):
                proc.kill()
            with contextlib.suppress(subprocess.TimeoutExpired, OSError):
                proc.wait(timeout=1)
        finally:
            if proc.stdout is not None:
                with contextlib.suppress(OSError):
                    proc.stdout.close()
        tail = _truncate_tail(partial, max_output_chars)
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
    allow_shell: bool = False,
    allowed_commands: Sequence[str] = (),
    extra_secrets: Iterable[str] = (),
) -> VerificationResult:
    """Execute `command` non-interactively in `repo_root` and tail-truncate output."""
    if lock_path is None:
        return await asyncio.to_thread(
            _run_verification_sync,
            repo_root,
            command,
            timeout_s,
            max_output_chars,
            allow_shell=allow_shell,
            allowed_commands=allowed_commands,
            extra_secrets=extra_secrets,
        )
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
        return await asyncio.to_thread(
            _run_verification_sync,
            repo_root,
            command,
            timeout_s,
            max_output_chars,
            allow_shell=allow_shell,
            allowed_commands=allowed_commands,
            extra_secrets=extra_secrets,
        )
    finally:
        await lock.release()
