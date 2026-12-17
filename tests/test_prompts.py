"""Tests for worker, discovery, and wrap-up prompt builders."""

from __future__ import annotations

from pathlib import Path

import pytest

from agy_opencode_mcp.config import ServerConfig
from agy_opencode_mcp.contract.models import LimitsSpec, ModelSpec, VerificationSpec
from agy_opencode_mcp.contract.validate import ValidatedBuildOrder, ValidatedDiscoverOrder
from agy_opencode_mcp.tools.delegation import prompts
from agy_opencode_mcp.tools.delegation.prompts import (
    build_discover_prompt,
    build_wrapup_prompt,
    build_worker_prompt,
    resolve_shell_dialect,
)

FOUR_HEADERS = (
    "## Done & verified",
    "## Partially done",
    "## Not checked",
    "## Suggested next turn",
)

POWERSHELL_SHELL_TEXT = (
    "Shell is Windows PowerShell 5.1: chain commands with ';' and check $LASTEXITCODE; "
    "never use '&&', '||', or POSIX utilities (head, tail, grep, rm -rf, touch); "
    "write files as UTF-8 (e.g. -Encoding utf8) or prefer the edit/write tools over shell redirection."
)
POSIX_SHELL_TEXT = "Shell is POSIX sh/bash; standard POSIX utilities are available."


def _build_order() -> ValidatedBuildOrder:
    return ValidatedBuildOrder(
        repo_root=Path("/repo"),
        objective="Update VALUE in app.py to 2 so tests pass.",
        session_id=None,
        modify=["app.py"],
        create=["new_module.py"],
        read_only=["tests/test_app.py"],
        invariants=["Do not touch tests."],
        verification=VerificationSpec(command="python -m pytest -q tests/test_app.py"),
        model=ModelSpec(provider="opencode", id="deepseek-v4.1-flash-free"),
        limits=LimitsSpec(max_output_chars=10000, wall_clock_s=1200),
    )


def _discover_order() -> ValidatedDiscoverOrder:
    return ValidatedDiscoverOrder(
        repo_root=Path("/repo"),
        objective="Inspect app.py and report the exported constant.",
        session_id=None,
        read_only=["src/app.py", "tests/test_app.py"],
        model=ModelSpec(provider="opencode", id="deepseek-v4.1-flash-free"),
        limits=LimitsSpec(max_output_chars=10000, wall_clock_s=1200),
    )


def test_resolve_shell_dialect_auto_follows_os_name(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(prompts.os, "name", "nt")
    assert resolve_shell_dialect("auto") == "powershell"

    monkeypatch.setattr(prompts.os, "name", "posix")
    assert resolve_shell_dialect("auto") == "posix"


def test_resolve_shell_dialect_explicit_overrides_and_garbage(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(prompts.os, "name", "posix")
    assert resolve_shell_dialect("PowerShell") == "powershell"
    assert resolve_shell_dialect("  powershell ") == "powershell"
    assert resolve_shell_dialect("garbage") == "posix"

    monkeypatch.setattr(prompts.os, "name", "nt")
    assert resolve_shell_dialect("POSIX") == "posix"
    assert resolve_shell_dialect("  posix  ") == "posix"
    assert resolve_shell_dialect("garbage") == "powershell"


@pytest.mark.parametrize("shell", ["powershell", "posix"])
def test_build_worker_prompt_sections_and_shell_guidance(shell: str) -> None:
    order = _build_order()
    command = order.verification.command
    prompt = build_worker_prompt(order, shell=shell)

    assert "## Verification (harness-owned)" in prompt
    assert "## Verification Command" not in prompt
    assert command in prompt
    assert "independently after the worker finishes" in prompt
    assert "source of truth" in prompt
    assert "self-check" not in prompt
    assert f"Run `{command}` to" not in prompt

    for header in FOUR_HEADERS:
        assert header in prompt

    assert "## Working Efficiently" in prompt
    assert "## Shell" in prompt
    if shell == "powershell":
        assert POWERSHELL_SHELL_TEXT in prompt
        assert "never use '&&'" in prompt
    else:
        assert POSIX_SHELL_TEXT in prompt
        assert "&&" not in prompt


def test_build_worker_prompt_preserves_existing_sections() -> None:
    order = _build_order()
    prompt = build_worker_prompt(order, shell="posix")
    assert "## Objective" in prompt
    assert order.objective in prompt
    assert "## Authorized Target Files (STRICT)" in prompt
    assert "Do NOT create, edit, or delete any file outside Modify and Create." in prompt
    assert "## Behavioral Invariants" in prompt
    assert "Do not touch tests." in prompt


def test_normal_prompts_forbid_budget_and_tool_restriction_wording() -> None:
    build_prompt = build_worker_prompt(_build_order(), shell="powershell")
    discover_prompt = build_discover_prompt(_discover_order(), shell="powershell")
    for prompt in (build_prompt, discover_prompt):
        lowered = prompt.lower()
        assert "budget reached" not in lowered
        assert "do not call any tools" not in lowered
        assert "no tools" not in lowered


def test_build_discover_prompt_preserves_existing_content_and_adds_report_shape() -> None:
    order = _discover_order()
    prompt = build_discover_prompt(order, shell="posix")

    assert "Perform READ-ONLY codebase discovery. Do NOT modify, create, or delete any file." in prompt
    assert "## Discovery Objective" in prompt
    assert order.objective in prompt
    assert "## Suggested Starting Paths" in prompt
    for path in order.read_only:
        assert f"- {path}" in prompt
    assert "Return concise, structured findings citing exact file paths and symbol names." in prompt
    assert "Prefer reading code over running full test suites or builds." in prompt
    for header in FOUR_HEADERS:
        assert header in prompt
    assert "## Working Efficiently" in prompt
    assert "## Shell" in prompt
    assert POSIX_SHELL_TEXT in prompt


def test_build_wrapup_prompt() -> None:
    prompt = build_wrapup_prompt(elapsed_s=900, wall_clock_s=1200)
    assert prompt.startswith("BUDGET REACHED")
    assert "Do not call any tools" in prompt
    assert "reply in text only" in prompt
    assert "900" in prompt
    assert "1200" in prompt
    for header in FOUR_HEADERS:
        assert header in prompt


def test_server_config_from_env_worker_shell(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.delenv("DELEGATION_WORKER_SHELL", raising=False)
    assert ServerConfig.from_env(tmp_path).worker_shell == "auto"

    monkeypatch.setenv("DELEGATION_WORKER_SHELL", "  POSIX ")
    assert ServerConfig.from_env(tmp_path).worker_shell == "posix"
