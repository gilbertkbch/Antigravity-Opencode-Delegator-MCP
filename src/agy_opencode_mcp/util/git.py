"""Git working-tree helpers for boundary validation and pre/post scope checks."""

from __future__ import annotations

import asyncio
import os
import subprocess
from pathlib import Path, PurePosixPath


class GitError(RuntimeError):
    """Raised when git inspection fails or directory is not a git repository."""


def normalize_rel_path(raw: str) -> str:
    """Normalize a relative repository path to POSIX forward-slash form."""
    cleaned = raw.strip().replace("\\", "/")
    if cleaned.startswith("./"):
        cleaned = cleaned[2:]
    return str(PurePosixPath(cleaned))


def _run_git(repo_root: Path, args: list[str], *, check: bool = True) -> subprocess.CompletedProcess[bytes]:
    kwargs: dict[str, object] = {
        "cwd": str(repo_root),
        "stdin": subprocess.DEVNULL,
        "capture_output": True,
        "timeout": 15,
    }
    if os.name == "nt":
        kwargs["creationflags"] = getattr(subprocess, "CREATE_NO_WINDOW", 0)
    res = subprocess.run(["git", *args], **kwargs)
    if check and res.returncode != 0:
        err = res.stderr.decode("utf-8", errors="replace").strip()
        raise GitError(f"git {' '.join(args)} failed: {err}")
    return res


def resolve_git_root_sync(directory: Path) -> Path:
    """Resolve the git top-level root for `directory`."""
    target = directory.resolve()
    if not target.is_dir():
        raise GitError(f"Directory does not exist: {target}")
    res = _run_git(target, ["rev-parse", "--show-toplevel"])
    top = res.stdout.decode("utf-8", errors="replace").strip()
    if not top:
        raise GitError(f"Not inside a git repository: {target}")
    return Path(top).resolve()


async def resolve_git_root(directory: Path) -> Path:
    """Async wrapper for `resolve_git_root_sync`."""
    return await asyncio.to_thread(resolve_git_root_sync, directory)


def is_git_ignored_sync(repo_root: Path, rel_path: str) -> bool:
    """Return True if `rel_path` matches `.gitignore` rules."""
    res = _run_git(repo_root, ["check-ignore", "-q", "--", rel_path], check=False)
    return res.returncode == 0


async def is_git_ignored(repo_root: Path, rel_path: str) -> bool:
    """Async wrapper for `is_git_ignored_sync`."""
    return await asyncio.to_thread(is_git_ignored_sync, repo_root, rel_path)


def parse_porcelain_z(raw: bytes) -> set[str]:
    """Parse `git status --porcelain=v1 -z -uall` output into normalized relative paths."""
    paths: set[str] = set()
    tokens = raw.split(b"\x00")
    i = 0
    while i < len(tokens):
        entry = tokens[i]
        i += 1
        if not entry:
            continue
        decoded = entry.decode("utf-8", errors="replace")
        if len(decoded) < 4:
            continue
        status = decoded[:2]
        path = normalize_rel_path(decoded[3:])
        if path:
            paths.add(path)
        if ("R" in status or "C" in status) and i < len(tokens):
            orig = tokens[i].decode("utf-8", errors="replace")
            i += 1
            norm_orig = normalize_rel_path(orig)
            if norm_orig:
                paths.add(norm_orig)
    return paths


def snapshot_working_tree_sync(repo_root: Path) -> set[str]:
    """Capture the set of modified/untracked/staged paths relative to `repo_root`."""
    status_res = _run_git(repo_root, ["status", "--porcelain=v1", "-z", "-uall"])
    changed = parse_porcelain_z(status_res.stdout)

    head_check = _run_git(repo_root, ["rev-parse", "--verify", "HEAD"], check=False)
    if head_check.returncode == 0:
        diff_res = _run_git(repo_root, ["diff", "--name-only", "-z", "HEAD"])
        for chunk in diff_res.stdout.split(b"\x00"):
            if chunk:
                changed.add(normalize_rel_path(chunk.decode("utf-8", errors="replace")))
    return changed


async def snapshot_working_tree(repo_root: Path) -> set[str]:
    """Async wrapper for `snapshot_working_tree_sync`."""
    return await asyncio.to_thread(snapshot_working_tree_sync, repo_root)
