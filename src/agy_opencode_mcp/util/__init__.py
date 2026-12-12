"""Utility helpers for git repository resolution, snapshots, and per-session locks."""

from .git import GitError, is_git_ignored, normalize_rel_path, resolve_git_root, snapshot_working_tree
from .locks import SessionLockManager

__all__ = [
    "GitError",
    "SessionLockManager",
    "is_git_ignored",
    "normalize_rel_path",
    "resolve_git_root",
    "snapshot_working_tree",
]
