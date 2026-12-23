"""Git working-tree helpers for boundary validation, worktrees, and pre/post scope checks."""

from __future__ import annotations

import asyncio
import contextlib
import functools
import hashlib
import os
import re
import secrets
import subprocess
import tempfile
import time
from collections.abc import Iterable, Iterator, Sequence
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Literal

WORKTREES_DIR_NAME = "agy-opencode-worktrees"
WORKTREE_BRANCH_PREFIX = "agy-oc/"
LEASES_FILENAME = "agy-opencode-leases.json"
LEASES_LOCK_FILENAME = "agy-opencode-leases.lock"
VERIFY_LOCK_FILENAME = "agy-opencode-verify.lock"
VERIFY_LOCK_PREFIX = "agy-opencode-verify-"
MISSING_HASH = "<MISSING>"


def verify_lock_path(
    common_dir: Path | None, repo_root: Path, canonical_root: Path | None
) -> Path | None:
    """Return the verification lock path scoped to the effective working tree.

    The canonical main tree keeps `agy-opencode-verify.lock`; linked/managed worktrees get
    `agy-opencode-verify-<sha256[:12]>.lock` so separate worktrees verify concurrently.
    """
    if common_dir is None:
        return None
    try:
        root = Path(repo_root).resolve()
        canonical = Path(canonical_root or repo_root).resolve()
    except OSError:
        return common_dir / VERIFY_LOCK_FILENAME
    if root == canonical:
        return common_dir / VERIFY_LOCK_FILENAME
    digest = hashlib.sha256(os.path.normcase(str(root)).encode("utf-8")).hexdigest()[:12]
    return common_dir / f"{VERIFY_LOCK_PREFIX}{digest}.lock"

LANE_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
_GIT_VERSION_RE = re.compile(r"\b(\d+)\.(\d+)(?:\.(\d+))?")
_PATH_FORMAT_MIN_VERSION = (2, 31)
_HASH_CHUNK_BYTES = 1024 * 1024
_DISABLED_HOOKS_PATH = r"\\.\NUL" if os.name == "nt" else "/dev/null"
_FILTER_CAPABLE_GIT_SUBCOMMANDS = frozenset(
    {"add", "checkout", "cherry-pick", "commit", "diff", "merge", "reset", "status"}
)


def _needs_ephemeral_hooks_dir(args: Sequence[str]) -> bool:
    """Return True when a Git command can invoke clean/smudge filters (e.g. git-lfs)."""
    if not args:
        return False
    cmd = args[0]
    if cmd in _FILTER_CAPABLE_GIT_SUBCOMMANDS:
        return True
    return cmd == "worktree" and len(args) > 1 and args[1] == "add"


def _safe_git_config_args(hooks_path: str) -> tuple[str, ...]:
    return (
        "-c",
        f"core.hooksPath={hooks_path}",
        "-c",
        "core.fsmonitor=false",
    )


@contextlib.contextmanager
def _hooks_path_for_git(args: Sequence[str]) -> Iterator[str]:
    """Yield a fresh empty hooks directory for filter-capable Git commands, else the null device."""
    if not _needs_ephemeral_hooks_dir(args):
        yield _DISABLED_HOOKS_PATH
        return
    with tempfile.TemporaryDirectory(
        prefix="agy-opencode-hooks-",
        ignore_cleanup_errors=True,
    ) as hooks_dir:
        yield Path(hooks_dir).resolve().as_posix()


class GitError(RuntimeError):
    """Raised when git inspection fails or directory is not a git repository."""


def normalize_rel_path(raw: str) -> str:
    """Normalize a relative repository path to POSIX forward-slash form."""
    cleaned = raw.strip().replace("\\", "/")
    if cleaned.startswith("./"):
        cleaned = cleaned[2:]
    return str(PurePosixPath(cleaned))


def has_git_path_segment(parts: Iterable[str]) -> bool:
    """Return True if any path segment names `.git` (case-insensitive, including NTFS dot/space aliases)."""
    return any(part.rstrip(". ").lower() == ".git" for part in parts)


def _run_git(repo_root: Path, args: list[str], *, check: bool = True) -> subprocess.CompletedProcess[bytes]:
    kwargs: dict[str, object] = {
        "cwd": str(repo_root),
        "stdin": subprocess.DEVNULL,
        "capture_output": True,
        "timeout": 15,
    }
    if os.name == "nt":
        kwargs["creationflags"] = getattr(subprocess, "CREATE_NO_WINDOW", 0)
    with _hooks_path_for_git(args) as hooks_path:
        config_args = _safe_git_config_args(hooks_path)
        res = subprocess.run(["git", *config_args, *args], **kwargs)
    if check and res.returncode != 0:
        err = res.stderr.decode("utf-8", errors="replace").strip()
        raise GitError(f"git {' '.join(args)} failed: {err}")
    return res


def _stderr_text(res: subprocess.CompletedProcess[bytes]) -> str:
    return res.stderr.decode("utf-8", errors="replace").strip()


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


def _parse_git_version(raw: str) -> tuple[int, int] | None:
    """Parse `(major, minor)` from `git --version` output, or None if unrecognized."""
    match = _GIT_VERSION_RE.search(raw)
    if match is None:
        return None
    return int(match.group(1)), int(match.group(2))


@functools.lru_cache(maxsize=1)
def _git_supports_path_format_absolute() -> bool:
    """Return True when the installed `git` supports `rev-parse --path-format=absolute` (>= 2.31)."""
    kwargs: dict[str, object] = {
        "stdin": subprocess.DEVNULL,
        "capture_output": True,
        "timeout": 5,
    }
    if os.name == "nt":
        kwargs["creationflags"] = getattr(subprocess, "CREATE_NO_WINDOW", 0)
    try:
        res = subprocess.run(["git", "--version"], **kwargs)
    except (OSError, subprocess.SubprocessError):
        return False
    if res.returncode != 0:
        return False
    version = _parse_git_version(res.stdout.decode("utf-8", errors="replace"))
    return version is not None and version >= _PATH_FORMAT_MIN_VERSION


def _resolve_git_common_dir_post_231(target: Path) -> Path | None:
    """Resolve `git-common-dir` using `--path-format=absolute` (introduced in Git 2.31)."""
    res = _run_git(target, ["rev-parse", "--path-format=absolute", "--git-common-dir"], check=False)
    if res.returncode != 0:
        return None
    raw = res.stdout.decode("utf-8", errors="replace").strip()
    if not raw or "\n" in raw or raw.startswith("--path-format="):
        return None
    return Path(raw).resolve()


def _resolve_git_common_dir_pre_231(target: Path) -> Path:
    """Resolve `git-common-dir` for Git < 2.31 without `--path-format=absolute`."""
    res = _run_git(target, ["rev-parse", "--git-common-dir"], check=False)
    if res.returncode != 0:
        err = res.stderr.decode("utf-8", errors="replace").strip()
        raise GitError(f"Not inside a git repository: {target} ({err})")
    raw = res.stdout.decode("utf-8", errors="replace").strip()
    if not raw:
        raise GitError(f"Not inside a git repository: {target}")
    common = Path(raw)
    if not common.is_absolute():
        common = target / common
    return common.resolve()


def resolve_git_common_dir_sync(directory: Path) -> Path:
    """Resolve the absolute shared `git-common-dir` for `directory` (main repo and worktrees)."""
    target = directory.resolve()
    if not target.is_dir():
        raise GitError(f"Directory does not exist: {target}")
    if _git_supports_path_format_absolute():
        resolved = _resolve_git_common_dir_post_231(target)
        if resolved is not None:
            return resolved
    return _resolve_git_common_dir_pre_231(target)


async def resolve_git_common_dir(directory: Path) -> Path:
    """Async wrapper for `resolve_git_common_dir_sync`."""
    return await asyncio.to_thread(resolve_git_common_dir_sync, directory)


def resolve_canonical_repo_root_sync(directory: Path) -> Path:
    """Return the canonical main repository root for a repo, linked worktree, or plain directory.

    Linked worktrees share the main repository's `git-common-dir`, so they map to the
    same canonical root (and therefore the same pooled `opencode serve` process).
    Non-git directories fall back to their own resolved path.
    """
    target = directory.resolve()
    if not target.is_dir():
        raise GitError(f"Directory does not exist: {target}")
    try:
        common = resolve_git_common_dir_sync(target)
    except GitError:
        return target
    if common.name == ".git":
        return common.parent.resolve()
    # Bare repositories or unusual layouts: prefer the checked-out top-level when available.
    try:
        return resolve_git_root_sync(target)
    except GitError:
        return common


async def resolve_canonical_repo_root(directory: Path) -> Path:
    """Async wrapper for `resolve_canonical_repo_root_sync`."""
    return await asyncio.to_thread(resolve_canonical_repo_root_sync, directory)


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


def _hash_file_path(path: Path) -> str:
    """Hash a regular file's bytes or a symlink's target as `sha256:...` or `<MISSING>`."""
    try:
        if path.is_symlink():
            target = os.readlink(path)
            return "sha256:symlink:" + hashlib.sha256(
                target.encode("utf-8", errors="surrogatepass")
            ).hexdigest()
        if not path.is_file():
            return MISSING_HASH
        digest = hashlib.sha256()
        with path.open("rb") as handle:
            while True:
                chunk = handle.read(_HASH_CHUNK_BYTES)
                if not chunk:
                    break
                digest.update(chunk)
        return "sha256:" + digest.hexdigest()
    except OSError:
        return MISSING_HASH


def _hash_working_tree_file(repo_root: Path, rel_path: str) -> str:
    """Hash one working-tree path as `sha256:<hex>` or `<MISSING>` when absent/unreadable."""
    candidate = repo_root / rel_path
    try:
        resolved = candidate.resolve()
        if not resolved.is_relative_to(repo_root):
            return MISSING_HASH
        if candidate.is_symlink():
            target = os.readlink(candidate)
            return "sha256:" + hashlib.sha256(target.encode("utf-8", errors="surrogatepass")).hexdigest()
        return _hash_file_path(resolved)
    except OSError:
        return MISSING_HASH


def _resolve_git_dirs_for_snapshot(root: Path) -> tuple[Path | None, Path | None]:
    """Return `(git_dir, common_dir)` for `root`, falling back to `<root>/.git` if needed."""
    res = _run_git(root, ["rev-parse", "--git-dir", "--git-common-dir"], check=False)
    if res.returncode != 0:
        dot_git = root / ".git"
        if dot_git.is_dir():
            resolved = dot_git.resolve()
            return resolved, resolved
        return None, None
    lines = [
        line.strip()
        for line in res.stdout.decode("utf-8", errors="replace").splitlines()
        if line.strip()
    ]
    if len(lines) < 2:
        return None, None

    def _abs(raw: str) -> Path:
        candidate = Path(raw)
        return (candidate if candidate.is_absolute() else (root / candidate)).resolve()

    return _abs(lines[0]), _abs(lines[1])


def _collect_hooks_snapshot(hooks_dir: Path, key_prefix: str, out: dict[str, str]) -> None:
    """Hash every file and symlink under `hooks_dir` without traversing symlinked directories."""
    if hooks_dir.is_symlink():
        out[key_prefix] = _hash_file_path(hooks_dir)
        return
    if not hooks_dir.is_dir():
        return
    for dirpath, dirnames, filenames in os.walk(hooks_dir, followlinks=False):
        dirnames.sort()
        filenames.sort()
        cur = Path(dirpath)
        kept_dirs: list[str] = []
        for dname in dirnames:
            dpath = cur / dname
            if dpath.is_symlink():
                rel = dpath.relative_to(hooks_dir).as_posix()
                out[f"{key_prefix}/{rel}"] = _hash_file_path(dpath)
            else:
                kept_dirs.append(dname)
        dirnames[:] = kept_dirs
        for fname in filenames:
            fpath = cur / fname
            rel = fpath.relative_to(hooks_dir).as_posix()
            out[f"{key_prefix}/{rel}"] = _hash_file_path(fpath)


def _snapshot_git_metadata(root: Path) -> dict[str, str]:
    """Hash security-sensitive `.git` metadata (config, hooks, info/exclude) to detect tampering."""
    out: dict[str, str] = {}
    dot_git = root / ".git"
    if dot_git.is_symlink() or dot_git.is_file():
        out[".git"] = _hash_file_path(dot_git)

    git_dir, common_dir = _resolve_git_dirs_for_snapshot(root)
    if common_dir is not None:
        for rel_parts, key in (
            (("config",), ".git/config"),
            (("config.worktree",), ".git/config.worktree"),
            (("info", "exclude"), ".git/info/exclude"),
        ):
            candidate = common_dir.joinpath(*rel_parts)
            if candidate.is_symlink() or candidate.is_file():
                out[key] = _hash_file_path(candidate)
        _collect_hooks_snapshot(common_dir / "hooks", ".git/hooks", out)

    if git_dir is not None and git_dir != common_dir:
        wt_cfg = git_dir / "config.worktree"
        if wt_cfg.is_symlink() or wt_cfg.is_file():
            out[".git/worktree/config.worktree"] = _hash_file_path(wt_cfg)
        _collect_hooks_snapshot(git_dir / "hooks", ".git/worktree/hooks", out)

    return out


def _normalize_exclude_prefixes(exclude_prefixes: Sequence[str] | None) -> tuple[str, ...]:
    prefixes: list[str] = []
    for raw in exclude_prefixes or ():
        text = str(raw).replace("\\", "/").strip("/")
        if not text:
            continue
        try:
            prefixes.append(normalize_rel_path(text).rstrip("/"))
        except GitError:
            continue
    return tuple(prefixes)


def _is_excluded_path(rel_path: str, prefixes: Sequence[str]) -> bool:
    return any(rel_path == prefix or rel_path.startswith(prefix + "/") for prefix in prefixes)


def snapshot_working_tree_sync(
    repo_root: Path, *, exclude_prefixes: Sequence[str] = ()
) -> dict[str, str]:
    """Capture modified/untracked/staged paths and their content hashes relative to `repo_root`.

    Returns a mapping `rel_path -> "sha256:<hex>" | "<MISSING>"`. Content hashing fixes
    pre-dirty file blindness: files that were already dirty before a turn but whose bytes did
    not change are not reported as changed, while edits to pre-dirty files are detected.
    Paths under `exclude_prefixes` (agent-managed archive/lock directories) are omitted.
    """
    root = repo_root.resolve()
    status_res = _run_git(root, ["status", "--porcelain=v1", "-z", "-uall"])
    changed = parse_porcelain_z(status_res.stdout)

    head_check = _run_git(root, ["rev-parse", "--verify", "HEAD"], check=False)
    if head_check.returncode == 0:
        diff_res = _run_git(root, ["diff", "--name-only", "-z", "HEAD"])
        for chunk in diff_res.stdout.split(b"\x00"):
            if chunk:
                changed.add(normalize_rel_path(chunk.decode("utf-8", errors="replace")))

    prefixes = _normalize_exclude_prefixes(exclude_prefixes)
    snapshot = {
        path: _hash_working_tree_file(root, path)
        for path in sorted(changed)
        if not _is_excluded_path(path, prefixes)
    }
    snapshot.update(_snapshot_git_metadata(root))
    return snapshot


async def snapshot_working_tree(
    repo_root: Path, *, exclude_prefixes: Sequence[str] = ()
) -> dict[str, str]:
    """Async wrapper for `snapshot_working_tree_sync`."""
    return await asyncio.to_thread(
        snapshot_working_tree_sync, repo_root, exclude_prefixes=exclude_prefixes
    )


# ---------------------------------------------------------------------------
# Managed Git worktrees (Scope 2, Tier A)
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class WorktreeEntry:
    """Metadata for one managed per-lane Git worktree."""

    lane_id: str
    path: Path
    branch_name: str
    head: str = ""
    dirty: bool = False


def validate_lane_id(lane_id: str) -> str:
    """Validate and return a worktree lane id (`[A-Za-z0-9][A-Za-z0-9._-]{0,63}`)."""
    cleaned = (lane_id or "").strip()
    if not LANE_ID_RE.match(cleaned):
        raise GitError(
            f"Invalid worktree_id {lane_id!r}: use 1-64 characters from [A-Za-z0-9._-] starting with a letter or digit."
        )
    return cleaned


def generate_lane_id() -> str:
    """Generate a fresh, unique managed worktree lane id."""
    return f"lane-{int(time.time())}-{secrets.token_hex(3)}"


def validate_base_ref_sync(repo_root: Path, base_ref: str) -> str:
    """Validate that `base_ref` names a commit-ish in `repo_root`."""
    ref = (base_ref or "").strip()
    if not ref:
        raise GitError("base_ref must be non-empty.")
    if ref.startswith("-") or any(ch.isspace() for ch in ref):
        raise GitError(f"Invalid base_ref: {base_ref!r}")
    res = _run_git(repo_root, ["rev-parse", "--verify", "--quiet", f"{ref}^{{commit}}"], check=False)
    if res.returncode != 0:
        raise GitError(f"base_ref {base_ref!r} does not resolve to a commit in {repo_root}.")
    return ref


async def validate_base_ref(repo_root: Path, base_ref: str) -> str:
    """Async wrapper for `validate_base_ref_sync`."""
    return await asyncio.to_thread(validate_base_ref_sync, repo_root, base_ref)


def worktree_branch_name(lane_id: str) -> str:
    """Return the managed branch name for a lane id."""
    return f"{WORKTREE_BRANCH_PREFIX}{lane_id}"


def worktrees_dir_sync(repo_root: Path) -> Path:
    """Return `<git-common-dir>/agy-opencode-worktrees` for `repo_root`."""
    return resolve_git_common_dir_sync(repo_root) / WORKTREES_DIR_NAME


def _worktree_lock_path(repo_root: Path) -> Path:
    return resolve_git_common_dir_sync(repo_root) / LEASES_LOCK_FILENAME


def _parse_worktree_porcelain(raw: str) -> list[dict[str, str]]:
    entries: list[dict[str, str]] = []
    current: dict[str, str] = {}
    for line in raw.splitlines():
        if not line.strip():
            if current:
                entries.append(current)
                current = {}
            continue
        key, _, value = line.partition(" ")
        current[key.strip()] = value.strip()
    if current:
        entries.append(current)
    return entries


def _find_registered_worktree(repo_root: Path, path: Path) -> WorktreeEntry | None:
    target = path.resolve()
    res = _run_git(repo_root, ["worktree", "list", "--porcelain"], check=False)
    if res.returncode != 0:
        return None
    for item in _parse_worktree_porcelain(res.stdout.decode("utf-8", errors="replace")):
        raw_path = item.get("worktree")
        if not raw_path:
            continue
        try:
            candidate = Path(raw_path).resolve()
        except OSError:
            continue
        if candidate != target:
            continue
        branch_ref = item.get("branch", "")
        branch = branch_ref[len("refs/heads/"):] if branch_ref.startswith("refs/heads/") else branch_ref
        return WorktreeEntry(
            lane_id=target.name,
            path=candidate,
            branch_name=branch,
            head=item.get("HEAD", ""),
            dirty=_worktree_dirty(candidate),
        )
    return None


def _worktree_dirty(path: Path) -> bool:
    if not path.is_dir():
        return False
    res = _run_git(path, ["status", "--porcelain"], check=False)
    return res.returncode == 0 and bool(res.stdout.strip())


def _rev_parse(repo_root: Path, ref: str) -> str:
    res = _run_git(repo_root, ["rev-parse", "--verify", ref], check=False)
    if res.returncode != 0:
        raise GitError(f"git rev-parse {ref} failed: {_stderr_text(res)}")
    return res.stdout.decode("utf-8", errors="replace").strip()


def resolve_head_commit_sync(repo_root: Path) -> str:
    """Return the commit SHA for `HEAD` in `repo_root`."""
    return _rev_parse(repo_root, "HEAD")


def create_worktree_sync(repo_root: Path, lane_id: str, *, base_ref: str = "HEAD") -> WorktreeEntry:
    """Create (or reuse) the managed worktree `<common-dir>/agy-opencode-worktrees/<lane>`.

    Creates branch `agy-oc/<lane>` from `base_ref`. Idempotent when the worktree is already
    registered for that lane/branch.
    """
    from .locks import CrossProcessFileLock

    lane = validate_lane_id(lane_id)
    ref = validate_base_ref_sync(repo_root, base_ref)
    common = resolve_git_common_dir_sync(repo_root)
    wt_root = common / WORKTREES_DIR_NAME
    path = wt_root / lane
    branch = worktree_branch_name(lane)

    with CrossProcessFileLock(common / LEASES_LOCK_FILENAME):
        registered = _find_registered_worktree(repo_root, path)
        if registered is not None:
            if registered.branch_name != branch:
                raise GitError(
                    f"Worktree path {path} is registered for branch {registered.branch_name!r}, not {branch!r}."
                )
            return WorktreeEntry(
                lane_id=lane,
                path=registered.path,
                branch_name=branch,
                head=registered.head,
                dirty=registered.dirty,
            )
        if path.exists():
            raise GitError(f"Worktree path already exists but is not a registered worktree: {path}")
        branch_check = _run_git(repo_root, ["rev-parse", "--verify", "--quiet", f"refs/heads/{branch}"], check=False)
        if branch_check.returncode == 0:
            raise GitError(f"Branch {branch} already exists without a registered worktree at {path}; clean it up first.")
        wt_root.mkdir(parents=True, exist_ok=True)
        res = _run_git(repo_root, ["worktree", "add", "-b", branch, str(path), ref], check=False)
        if res.returncode != 0:
            raise GitError(f"git worktree add failed for lane {lane!r}: {_stderr_text(res)}")
        head = _rev_parse(path, "HEAD")
        return WorktreeEntry(lane_id=lane, path=path.resolve(), branch_name=branch, head=head, dirty=False)


async def create_worktree(repo_root: Path, lane_id: str, *, base_ref: str = "HEAD") -> WorktreeEntry:
    """Async wrapper for `create_worktree_sync`."""
    return await asyncio.to_thread(create_worktree_sync, repo_root, lane_id, base_ref=base_ref)


def list_worktrees_sync(repo_root: Path) -> list[WorktreeEntry]:
    """List managed worktrees under `<git-common-dir>/agy-opencode-worktrees`."""
    common = resolve_git_common_dir_sync(repo_root)
    wt_root = (common / WORKTREES_DIR_NAME).resolve()
    res = _run_git(repo_root, ["worktree", "list", "--porcelain"], check=False)
    if res.returncode != 0:
        raise GitError(f"git worktree list failed: {_stderr_text(res)}")
    entries: list[WorktreeEntry] = []
    for item in _parse_worktree_porcelain(res.stdout.decode("utf-8", errors="replace")):
        raw_path = item.get("worktree")
        if not raw_path:
            continue
        try:
            path = Path(raw_path).resolve()
        except OSError:
            continue
        if path.parent != wt_root:
            continue
        branch_ref = item.get("branch", "")
        if not branch_ref.startswith("refs/heads/"):
            continue
        branch = branch_ref[len("refs/heads/"):]
        if not branch.startswith(WORKTREE_BRANCH_PREFIX):
            continue
        entries.append(
            WorktreeEntry(
                lane_id=path.name,
                path=path,
                branch_name=branch,
                head=item.get("HEAD", ""),
                dirty=_worktree_dirty(path),
            )
        )
    return sorted(entries, key=lambda entry: entry.lane_id)


async def list_worktrees(repo_root: Path) -> list[WorktreeEntry]:
    """Async wrapper for `list_worktrees_sync`."""
    return await asyncio.to_thread(list_worktrees_sync, repo_root)


def worktree_diff_stat_sync(worktree_path: Path, *, base_ref: str = "HEAD") -> str:
    """Return `git diff --stat <base_ref>` for a worktree plus an untracked-files summary."""
    root = worktree_path.resolve()
    res = _run_git(root, ["diff", "--stat", base_ref], check=False)
    if res.returncode != 0:
        raise GitError(f"git diff --stat {base_ref} failed in {root}: {_stderr_text(res)}")
    stat = res.stdout.decode("utf-8", errors="replace").strip()
    untracked_res = _run_git(root, ["ls-files", "--others", "--exclude-standard", "-z"], check=False)
    if untracked_res.returncode == 0:
        untracked = sorted(
            normalize_rel_path(chunk.decode("utf-8", errors="replace"))
            for chunk in untracked_res.stdout.split(b"\x00")
            if chunk
        )
        if untracked:
            line = "Untracked: " + ", ".join(untracked)
            stat = f"{stat}\n{line}" if stat else line
    return stat


async def worktree_diff_stat(worktree_path: Path, *, base_ref: str = "HEAD") -> str:
    """Async wrapper for `worktree_diff_stat_sync`."""
    return await asyncio.to_thread(worktree_diff_stat_sync, worktree_path, base_ref=base_ref)


def _conflicted_files(repo_root: Path) -> list[str]:
    res = _run_git(repo_root, ["diff", "--name-only", "--diff-filter=U", "-z"], check=False)
    if res.returncode != 0:
        return []
    return sorted(
        normalize_rel_path(chunk.decode("utf-8", errors="replace"))
        for chunk in res.stdout.split(b"\x00")
        if chunk
    )


def _auto_commit_worktree(worktree_path: Path, lane: str) -> None:
    """Stage and commit any uncommitted/untracked worktree edits onto the lane branch."""
    if not _worktree_dirty(worktree_path):
        return
    add_res = _run_git(worktree_path, ["add", "-A"], check=False)
    if add_res.returncode != 0:
        raise GitError(f"git add -A failed in worktree lane {lane!r}: {_stderr_text(add_res)}")
    commit_res = _run_git(
        worktree_path,
        ["commit", "--no-verify", "-m", f"Worktree lane {lane} snapshot"],
        check=False,
    )
    if commit_res.returncode != 0:
        raise GitError(f"git commit failed in worktree lane {lane!r}: {_stderr_text(commit_res)}")


def merge_worktree_sync(
    repo_root: Path,
    lane_id: str,
    *,
    strategy: Literal["merge", "squash", "cherry-pick"] = "merge",
    force: bool = False,
) -> str:
    """Merge a managed worktree lane into the canonical main working tree.

    Uncommitted/untracked worktree edits are auto-committed onto `agy-oc/<lane>` first so
    verified edits are never silently dropped. Returns the resulting main HEAD commit SHA.
    """
    from .locks import CrossProcessFileLock

    lane = validate_lane_id(lane_id)
    if strategy not in {"merge", "squash", "cherry-pick"}:
        raise GitError(f"Unknown merge strategy: {strategy!r}")
    common = resolve_git_common_dir_sync(repo_root)
    canonical = resolve_canonical_repo_root_sync(repo_root)
    wt_path = common / WORKTREES_DIR_NAME / lane
    branch = worktree_branch_name(lane)

    with CrossProcessFileLock(common / LEASES_LOCK_FILENAME):
        registered = _find_registered_worktree(canonical, wt_path)
        if registered is None or not wt_path.is_dir():
            raise GitError(f"Unknown worktree lane: {lane!r}")
        branch_check = _run_git(canonical, ["rev-parse", "--verify", "--quiet", f"refs/heads/{branch}"], check=False)
        if branch_check.returncode != 0:
            raise GitError(f"Branch {branch} does not exist for worktree lane {lane!r}.")
        head_check = _run_git(canonical, ["rev-parse", "--verify", "--quiet", "HEAD"], check=False)
        if head_check.returncode != 0:
            raise GitError("Main repository has no commits (unborn HEAD); cannot merge a worktree lane.")

        # Reject a dirty main tree before auto-committing the lane so a rejected merge never
        # leaves an unexpected snapshot commit on the worktree branch.
        if not force:
            dirty_main = _run_git(canonical, ["status", "--porcelain"], check=False)
            if dirty_main.returncode == 0 and dirty_main.stdout.strip():
                raise GitError(
                    "Main working tree has uncommitted changes; commit or stash them, or pass force=True."
                )

        _auto_commit_worktree(wt_path, lane)

        ahead = _run_git(canonical, ["rev-list", "--count", f"HEAD..{branch}"], check=False)
        if ahead.returncode != 0 or (ahead.stdout.decode("utf-8", errors="replace").strip() or "0") == "0":
            raise GitError(f"Worktree lane {lane!r} has no changes to merge.")

        if strategy == "merge":
            res = _run_git(
                canonical,
                ["merge", "--no-ff", "--no-verify", "-m", f"Merge worktree lane {lane}", branch],
                check=False,
            )
            if res.returncode != 0:
                conflicts = _conflicted_files(canonical)
                _run_git(canonical, ["merge", "--abort"], check=False)
                suffix = f"; conflicting files: {', '.join(conflicts)}" if conflicts else f": {_stderr_text(res)}"
                raise GitError(f"git merge failed for lane {lane!r}{suffix}")
        elif strategy == "squash":
            res = _run_git(canonical, ["merge", "--squash", branch], check=False)
            if res.returncode != 0:
                conflicts = _conflicted_files(canonical)
                _run_git(canonical, ["reset", "--merge"], check=False)
                suffix = f"; conflicting files: {', '.join(conflicts)}" if conflicts else f": {_stderr_text(res)}"
                raise GitError(f"git merge --squash failed for lane {lane!r}{suffix}")
            staged = _run_git(canonical, ["diff", "--cached", "--quiet"], check=False)
            if staged.returncode == 0:
                raise GitError(f"Worktree lane {lane!r} has no changes to merge.")
            commit_res = _run_git(
                canonical,
                ["commit", "--no-verify", "-m", f"Squash worktree lane {lane}"],
                check=False,
            )
            if commit_res.returncode != 0:
                _run_git(canonical, ["reset", "--merge"], check=False)
                raise GitError(f"git commit failed after squash of lane {lane!r}: {_stderr_text(commit_res)}")
        else:  # cherry-pick
            mb = _run_git(canonical, ["merge-base", "HEAD", branch], check=False)
            merge_base = mb.stdout.decode("utf-8", errors="replace").strip()
            if mb.returncode != 0 or not merge_base:
                raise GitError(f"Could not compute merge-base between HEAD and {branch}: {_stderr_text(mb)}")
            res = _run_git(canonical, ["cherry-pick", f"{merge_base}..{branch}"], check=False)
            if res.returncode != 0:
                conflicts = _conflicted_files(canonical)
                _run_git(canonical, ["cherry-pick", "--abort"], check=False)
                suffix = f"; conflicting files: {', '.join(conflicts)}" if conflicts else f": {_stderr_text(res)}"
                raise GitError(f"git cherry-pick failed for lane {lane!r}{suffix}")

        return _rev_parse(canonical, "HEAD")


async def merge_worktree(
    repo_root: Path,
    lane_id: str,
    *,
    strategy: Literal["merge", "squash", "cherry-pick"] = "merge",
    force: bool = False,
) -> str:
    """Async wrapper for `merge_worktree_sync`."""
    return await asyncio.to_thread(merge_worktree_sync, repo_root, lane_id, strategy=strategy, force=force)


def remove_worktree_sync(repo_root: Path, lane_id: str, *, force: bool = False) -> None:
    """Remove a managed worktree and delete its `agy-oc/<lane>` branch."""
    from .locks import CrossProcessFileLock

    lane = validate_lane_id(lane_id)
    common = resolve_git_common_dir_sync(repo_root)
    canonical = resolve_canonical_repo_root_sync(repo_root)
    wt_path = common / WORKTREES_DIR_NAME / lane
    branch = worktree_branch_name(lane)

    with CrossProcessFileLock(common / LEASES_LOCK_FILENAME):
        registered = _find_registered_worktree(canonical, wt_path)
        branch_exists = (
            _run_git(canonical, ["rev-parse", "--verify", "--quiet", f"refs/heads/{branch}"], check=False).returncode
            == 0
        )
        if registered is None and not wt_path.exists() and not branch_exists:
            raise GitError(f"Unknown worktree lane: {lane!r}")
        if registered is not None or wt_path.exists():
            args = ["worktree", "remove"]
            if force:
                args.append("--force")
            args.append(str(wt_path))
            res = _run_git(canonical, args, check=False)
            if res.returncode != 0:
                hint = "" if force else " (pass force=True to remove dirty worktrees)"
                raise GitError(f"git worktree remove failed for lane {lane!r}: {_stderr_text(res)}{hint}")
        _run_git(canonical, ["worktree", "prune"], check=False)
        if branch_exists:
            flag = "-D" if force else "-d"
            res = _run_git(canonical, ["branch", flag, branch], check=False)
            if res.returncode != 0:
                raise GitError(
                    f"Worktree removed but branch {branch} could not be deleted "
                    f"(unmerged branch? pass force=True): {_stderr_text(res)}"
                )


async def remove_worktree(repo_root: Path, lane_id: str, *, force: bool = False) -> None:
    """Async wrapper for `remove_worktree_sync`."""
    await asyncio.to_thread(remove_worktree_sync, repo_root, lane_id, force=force)
