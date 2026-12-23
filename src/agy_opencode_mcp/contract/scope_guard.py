"""Post-execution git-tree Scope Guard."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import PurePosixPath

from ..util.git import has_git_path_segment, normalize_rel_path


@dataclass(frozen=True, slots=True)
class ScopeCheckOutcome:
    """Diff evaluation comparing working-tree mutations against authorized paths."""

    files_changed: list[str]
    violations: list[str]

    @property
    def passed(self) -> bool:
        return not self.violations


def evaluate_scope(
    *,
    pre_snapshot: dict[str, str],
    post_snapshot: dict[str, str],
    authorized_paths: set[str] | list[str],
    ignored_sibling_paths: set[str] | list[str] = (),
) -> ScopeCheckOutcome:
    """Diff content-hash snapshots and flag any changed path outside `authorized_paths`.

    A path counts as changed only when its content hash differs between the pre- and
    post-turn snapshots (pre-dirty files whose bytes did not change are ignored, edits to
    pre-dirty files are caught). Paths in `ignored_sibling_paths` (files leased by concurrent
    sibling builds in the shared tree) are excluded from both `files_changed` and `violations`.
    """
    auth = {
        norm
        for p in authorized_paths
        if p and p.strip()
        and (norm := normalize_rel_path(p))
        and not has_git_path_segment(PurePosixPath(norm).parts)
    }
    ignored = {
        norm
        for p in ignored_sibling_paths
        if p and p.strip()
        and (norm := normalize_rel_path(p))
        and not has_git_path_segment(PurePosixPath(norm).parts)
    }
    keys = set(pre_snapshot) | set(post_snapshot)
    changed_all = sorted(path for path in keys if pre_snapshot.get(path) != post_snapshot.get(path))
    changed = [path for path in changed_all if path not in ignored]
    violations = sorted(path for path in changed if path not in auth)
    return ScopeCheckOutcome(files_changed=changed, violations=violations)
