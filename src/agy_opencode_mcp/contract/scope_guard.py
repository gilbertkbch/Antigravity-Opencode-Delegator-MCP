"""Post-execution git-tree Scope Guard."""

from __future__ import annotations

from dataclasses import dataclass

from ..util.git import normalize_rel_path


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
    pre_snapshot: set[str],
    post_snapshot: set[str],
    authorized_paths: set[str] | list[str],
) -> ScopeCheckOutcome:
    """Compute newly changed files (`post - pre`) and flag any outside `authorized_paths`."""
    auth = {normalize_rel_path(p) for p in authorized_paths}
    changed = sorted(post_snapshot - pre_snapshot)
    violations = sorted(p for p in changed if p not in auth)
    return ScopeCheckOutcome(files_changed=changed, violations=violations)
