"""Safe tokenization and policy validation for server-side verification commands."""

from __future__ import annotations

import os
from collections.abc import Sequence
from pathlib import Path

_DISALLOWED_UNQUOTED_CHARS = frozenset({";", "|", "&", "<", ">", "`", "(", ")"})
_WINDOWS_BATCH_SUFFIXES = frozenset({".cmd", ".bat"})
_WINDOWS_BATCH_UNSAFE_CHARS = frozenset({"&", "|", "<", ">", "^", "%", "!", "\r", "\n", '"'})
_STRIPPABLE_EXE_SUFFIXES = (".exe", ".cmd", ".bat", ".com", ".ps1")
_BLOCKED_SHELL_EXECUTABLES = frozenset(
    {
        "sh",
        "bash",
        "zsh",
        "dash",
        "ash",
        "ksh",
        "csh",
        "tcsh",
        "fish",
        "cmd",
        "powershell",
        "pwsh",
        "wsl",
    }
)
_ENV_VALUE_FLAGS = frozenset({"-u", "--unset", "-C", "--chdir"})
_ENV_SPLIT_FLAGS = frozenset({"-S", "--split-string"})


class VerificationCommandError(ValueError):
    """Raised when a verification command violates execution or shell-safety policy."""


def normalize_executable_name(raw_exe: str) -> str:
    """Extract a case-normalized executable stem across POSIX and Windows path formats."""
    base = raw_exe.strip().replace("\\", "/").rsplit("/", 1)[-1].lower()
    for suffix in _STRIPPABLE_EXE_SUFFIXES:
        if base.endswith(suffix) and len(base) > len(suffix):
            return base[: -len(suffix)]
    return base


def _tokenize_command(command: str, *, posix: bool) -> list[str]:
    """Tokenize a single command line into argv while rejecting unquoted shell operators."""
    tokens: list[str] = []
    buf: list[str] = []
    quote: str | None = None
    in_token = False
    i = 0
    n = len(command)

    while i < n:
        ch = command[i]
        if ch in {"\x00", "\r", "\n"}:
            raise VerificationCommandError(
                "Control characters (NUL/CR/LF) are forbidden in verification.command."
            )

        if quote is None:
            if ch.isspace():
                if in_token:
                    tokens.append("".join(buf))
                    buf.clear()
                    in_token = False
                i += 1
                continue
            if ch in _DISALLOWED_UNQUOTED_CHARS:
                raise VerificationCommandError(
                    f"Shell metacharacter {ch!r} is forbidden in verification.command "
                    "(shell execution is disabled by default; set DELEGATION_VERIFY_ALLOW_SHELL=true "
                    "only if shell pipelines/chaining are intentionally required)."
                )
            if ch == "$" and i + 1 < n and command[i + 1] in {"(", "{"}:
                raise VerificationCommandError(
                    "Shell substitution syntax ('$('/'${') is forbidden in verification.command "
                    "when shell execution is disabled."
                )
            if ch in {"'", '"'}:
                quote = ch
                in_token = True
                i += 1
                continue
            if ch == "\\":
                if posix:
                    if i + 1 >= n:
                        raise VerificationCommandError("Trailing backslash escape in verification.command.")
                    buf.append(command[i + 1])
                    in_token = True
                    i += 2
                    continue
                j = i
                while j < n and command[j] == "\\":
                    j += 1
                bs_count = j - i
                if j < n and command[j] == '"':
                    buf.append("\\" * (bs_count // 2))
                    in_token = True
                    if bs_count % 2 == 1:
                        buf.append('"')
                    else:
                        quote = '"'
                    i = j + 1
                else:
                    buf.append("\\" * bs_count)
                    in_token = True
                    i = j
                continue
            buf.append(ch)
            in_token = True
            i += 1
            continue

        if quote == "'":
            if ch == "'":
                quote = None
            else:
                buf.append(ch)
            i += 1
            continue

        if ch == '"':
            quote = None
            i += 1
            continue
        if ch == "\\":
            if posix:
                if i + 1 < n and command[i + 1] in {'"', "\\", "$", "`"}:
                    buf.append(command[i + 1])
                    i += 2
                else:
                    buf.append(ch)
                    i += 1
                continue
            j = i
            while j < n and command[j] == "\\":
                j += 1
            bs_count = j - i
            if j < n and command[j] == '"':
                buf.append("\\" * (bs_count // 2))
                if bs_count % 2 == 1:
                    buf.append('"')
                else:
                    quote = None
                i = j + 1
            else:
                buf.append("\\" * bs_count)
                i = j
            continue
        buf.append(ch)
        i += 1

    if quote is not None:
        raise VerificationCommandError("Unterminated quote in verification.command.")
    if in_token:
        tokens.append("".join(buf))
    return tokens


def _unwrap_env_target(argv: Sequence[str]) -> str | None:
    """Return the wrapped executable for an `env ... <cmd>` invocation."""
    idx = 1
    while idx < len(argv):
        arg = argv[idx]
        if arg == "--":
            return argv[idx + 1] if idx + 1 < len(argv) else None
        if arg in _ENV_SPLIT_FLAGS or arg.startswith("-S") or arg.startswith("--split-string="):
            raise VerificationCommandError(
                "Using `env -S/--split-string` in verification.command is forbidden when shell execution is disabled."
            )
        if arg in _ENV_VALUE_FLAGS:
            idx += 2
            continue
        if arg.startswith("-"):
            idx += 1
            continue
        if "=" in arg and not arg.startswith("="):
            idx += 1
            continue
        return arg
    return None


def validate_windows_batch_args(executable: str, args: Sequence[str]) -> None:
    """Block cmd.exe metacharacters when invoking `.cmd`/`.bat` files (CVE-2024-24576)."""
    if Path(executable).suffix.lower() not in _WINDOWS_BATCH_SUFFIXES:
        return
    for arg in args:
        for ch in arg:
            if ch in _WINDOWS_BATCH_UNSAFE_CHARS:
                raise VerificationCommandError(
                    f"Argument {arg!r} contains unsafe cmd.exe metacharacter {ch!r} "
                    f"for Windows batch executable {executable!r}."
                )


def parse_verification_command(
    command: str,
    *,
    allow_shell: bool = False,
    allowed_commands: Sequence[str] = (),
    posix: bool | None = None,
) -> list[str]:
    """Validate and parse `verification.command` into argv (or `[cmd]` in shell mode)."""
    if "\x00" in command or "\r" in command or "\n" in command:
        raise VerificationCommandError(
            "Control characters (NUL/CR/LF) are forbidden in verification.command."
        )
    cmd = command.strip()
    if not cmd:
        raise VerificationCommandError("verification.command must be non-empty for mutating work orders.")

    allowed_set = {normalize_executable_name(entry) for entry in allowed_commands if entry and entry.strip()}
    if allow_shell:
        if allowed_set:
            raise VerificationCommandError(
                "DELEGATION_VERIFY_ALLOW_SHELL cannot be enabled together with "
                "DELEGATION_VERIFY_ALLOWED_COMMANDS because shell mode cannot enforce an allowlist."
            )
        return [cmd]

    use_posix = (os.name != "nt") if posix is None else posix
    argv = _tokenize_command(cmd, posix=use_posix)
    if not argv or not argv[0].strip():
        raise VerificationCommandError("verification.command must contain an executable.")

    exe_name = normalize_executable_name(argv[0])
    if exe_name in _BLOCKED_SHELL_EXECUTABLES:
        raise VerificationCommandError(
            f"Direct shell interpreter {argv[0]!r} is forbidden in verification.command "
            "when DELEGATION_VERIFY_ALLOW_SHELL is disabled."
        )

    wrapped_exe: str | None = None
    if exe_name == "env":
        wrapped_exe = _unwrap_env_target(argv)
        if wrapped_exe is None:
            raise VerificationCommandError("`env` in verification.command must specify a target executable.")
        if normalize_executable_name(wrapped_exe) in _BLOCKED_SHELL_EXECUTABLES:
            raise VerificationCommandError(
                f"Wrapping shell interpreter {wrapped_exe!r} via `env` is forbidden in verification.command "
                "when DELEGATION_VERIFY_ALLOW_SHELL is disabled."
            )

    if allowed_set:
        if exe_name not in allowed_set:
            allowed_display = ", ".join(sorted(allowed_set))
            raise VerificationCommandError(
                f"Verification executable {argv[0]!r} is not in DELEGATION_VERIFY_ALLOWED_COMMANDS "
                f"({allowed_display})."
            )
        if wrapped_exe is not None and normalize_executable_name(wrapped_exe) not in allowed_set:
            allowed_display = ", ".join(sorted(allowed_set))
            raise VerificationCommandError(
                f"Wrapped verification executable {wrapped_exe!r} is not in "
                f"DELEGATION_VERIFY_ALLOWED_COMMANDS ({allowed_display})."
            )

    return argv
