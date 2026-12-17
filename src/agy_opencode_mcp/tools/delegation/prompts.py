"""Prompt builders for delegation workers, discovery, and budget wrap-up."""

from __future__ import annotations

import os
from typing import Literal

from ...contract.validate import ValidatedBuildOrder, ValidatedDiscoverOrder

_REPORT_HEADERS = (
    "## Done & verified",
    "## Partially done",
    "## Not checked",
    "## Suggested next turn",
)

_SHELL_GUIDANCE: dict[str, str] = {
    "powershell": (
        "Shell is Windows PowerShell 5.1: chain commands with ';' and check $LASTEXITCODE; "
        "never use '&&', '||', or POSIX utilities (head, tail, grep, rm -rf, touch); "
        "write files as UTF-8 (e.g. -Encoding utf8) or prefer the edit/write tools over shell redirection."
    ),
    "posix": "Shell is POSIX sh/bash; standard POSIX utilities are available.",
}


def resolve_shell_dialect(shell: str) -> Literal["powershell", "posix"]:
    """Resolve an explicit shell dialect, falling back to the host OS default."""
    cleaned = (shell or "").strip().lower()
    if cleaned == "powershell":
        return "powershell"
    if cleaned == "posix":
        return "posix"
    return "powershell" if os.name == "nt" else "posix"


def _efficiency_and_shell_lines(shell: str) -> list[str]:
    dialect = resolve_shell_dialect(shell)
    return [
        "",
        "## Working Efficiently",
        "- Batch independent reads/greps/globs in parallel in one step.",
        "- Put all edits to one file in a single edit/write call instead of one edit per turn.",
        "- Do not re-read a file you just wrote.",
        "",
        "## Shell",
        _SHELL_GUIDANCE[dialect],
    ]


def build_worker_prompt(order: ValidatedBuildOrder, *, shell: str = "auto") -> str:
    """Format a validated mutating work order into a strict worker prompt."""
    lines = [
        "Execute this scoped work order strictly inside the authorized files.",
        f"Working directory: {order.repo_root}",
        "",
        "## Objective",
        order.objective,
        "",
        "## Authorized Target Files (STRICT)",
        f"- Modify ONLY: {order.modify or ['(none)']}",
        f"- Create ONLY: {order.create or ['(none)']}",
        f"- Read-only reference: {order.read_only or ['(none)']}",
        "Do NOT create, edit, or delete any file outside Modify and Create.",
    ]
    if order.invariants:
        lines.append("")
        lines.append("## Behavioral Invariants")
        lines.extend(f"- {inv}" for inv in order.invariants)
    lines.extend(
        [
            "",
            "## Verification (harness-owned)",
            f"The harness runs `{order.verification.command}` independently after the worker finishes "
            "and treats it as the source of truth.",
            "Do NOT run the full test suite or a pre-edit baseline run. While editing, run only fast targeted "
            "checks on touched code (a single test file/selector, an import or syntax check), at most once near the end.",
            "End with a concise executive summary using exactly these four sections:",
            *_REPORT_HEADERS,
        ]
    )
    lines.extend(_efficiency_and_shell_lines(shell))
    return "\n".join(lines)


def build_discover_prompt(order: ValidatedDiscoverOrder, *, shell: str = "auto") -> str:
    """Format a read-only discovery prompt."""
    lines = [
        "Perform READ-ONLY codebase discovery. Do NOT modify, create, or delete any file.",
        f"Working directory: {order.repo_root}",
        "",
        "## Discovery Objective",
        order.objective,
    ]
    if order.read_only:
        lines.extend(["", "## Suggested Starting Paths", *[f"- {p}" for p in order.read_only]])
    lines.extend(
        [
            "",
            "Prefer reading code over running full test suites or builds.",
            "",
            "Return concise, structured findings citing exact file paths and symbol names.",
            "",
            "End your reply with exactly these four sections:",
            *_REPORT_HEADERS,
        ]
    )
    lines.extend(_efficiency_and_shell_lines(shell))
    return "\n".join(lines)


def build_wrapup_prompt(*, elapsed_s: int, wall_clock_s: int) -> str:
    """Build the text-only wrap-up prompt sent when the soft deadline is reached."""
    lines = [
        "BUDGET REACHED",
        f"The soft deadline was reached after {elapsed_s}s of a {wall_clock_s}s budget.",
        "Do not call any tools; reply in text only.",
        "Synthesize verified findings and list unchecked items using exactly these four sections:",
        *_REPORT_HEADERS,
    ]
    return "\n".join(lines)
