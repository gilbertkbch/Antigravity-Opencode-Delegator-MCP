"""Tests for post-turn telemetry, wrap-up statuses, and wrap-up banners."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from agy_opencode_mcp.contract import TurnTelemetry
from agy_opencode_mcp.contract.models import LimitsSpec, ModelSpec, TargetFiles, VerificationSpec
from agy_opencode_mcp.contract.scope_guard import ScopeCheckOutcome
from agy_opencode_mcp.contract.validate import ValidatedBuildOrder, ValidatedDiscoverOrder
from agy_opencode_mcp.stream.token_guard import TokenGuard
from agy_opencode_mcp.tools.delegation.results import (
    FRESH_SESSION_CONTEXT_TOKENS,
    TurnOutcome,
    compute_context_telemetry,
    finalize_build_turn,
    finalize_discover_turn,
    should_recommend_fresh_session,
    status_prefix,
)
from test_pipeline_and_server import _init_repo, _wire_service


def test_compute_context_telemetry_counts_cache_fields_and_tolerates_missing() -> None:
    messages: list[dict[str, Any]] = [
        {"id": "u1", "type": "user", "time": {"created": 900}},
        {
            "id": "a_old",
            "type": "assistant",
            "time": {"created": 950},
            "tokens": {"input": 999, "cache": {"read": 999, "write": 999}},
        },
        {
            "id": "a1",
            "type": "assistant",
            "time": {"created": 1000},
            "tokens": {"input": 100, "cache": {"read": 50, "write": 25}},
        },
        {
            "id": "a2",
            "type": "assistant",
            "time": {"created": 1001},
            "tokens": {"input": 200},
        },
        {
            "id": "a3",
            "type": "assistant",
            "time": {"created": 1002},
            "tokens": "not-a-dict",
        },
        {
            "id": "a_no_created",
            "type": "assistant",
            "tokens": {"input": 10},
        },
        {
            "id": "a_no_cache_dict",
            "type": "assistant",
            "time": {"created": 1003},
            "tokens": {"input": 30, "cache": None},
        },
        {"id": "u2", "type": "user", "time": {"created": 1004}},
        {"id": "u3", "type": "user", "time": {"created": 1005}},
    ]
    peak, turns = compute_context_telemetry(messages, 1000)
    assert peak == 200
    assert turns == 3

    # Falsy since_ts includes assistant messages from before the timestamp.
    peak_all, _ = compute_context_telemetry(messages, 0)
    assert peak_all == 2997

    # Missing created timestamp is included even when since_ts is set.
    peak_missing, turns_missing = compute_context_telemetry(
        [{"type": "assistant", "tokens": {"input": 12, "cache": {"read": 3, "write": 5}}}],
        5000,
    )
    assert peak_missing == 20
    assert turns_missing == 0


def test_should_recommend_fresh_session_all_branches() -> None:
    assert should_recommend_fresh_session("completed", 0, False) is False
    assert should_recommend_fresh_session("verification_failed", 0, False) is False
    assert should_recommend_fresh_session("completed", FRESH_SESSION_CONTEXT_TOKENS - 1, False) is False
    assert should_recommend_fresh_session("completed", FRESH_SESSION_CONTEXT_TOKENS, False) is True
    assert should_recommend_fresh_session("completed", 0, True) is True
    for status in ("timeout", "aborted", "partial", "failed"):
        assert should_recommend_fresh_session(status, 0, False) is True


def test_status_prefix_wrapup_and_non_wrapup_banners() -> None:
    wrapup = "Soft deadline reached at 600s; worker returned a partial wrap-up report."
    wrapup_no_ts = "Soft deadline reached; worker returned a partial wrap-up report."

    assert (
        status_prefix("partial", wall_clock_s=900, scope_violations=[], wrapped_up=True, wrapup_at_s=600.9)
        == f"{wrapup}\n\n"
    )
    assert (
        status_prefix("partial", wall_clock_s=900, scope_violations=[], wrapped_up=True, wrapup_at_s=None)
        == f"{wrapup_no_ts}\n\n"
    )
    assert (
        status_prefix(
            "verification_failed", wall_clock_s=900, scope_violations=[], wrapped_up=True, wrapup_at_s=600
        )
        == f"{wrapup} Verification failed after wrap-up.\n\n"
    )
    assert status_prefix("verification_failed", wall_clock_s=900, scope_violations=[]) == ""

    scope_base = (
        "SCOPE VIOLATION: unauthorized files changed: app.py. "
        "Verification skipped; working tree left intact for inspection."
    )
    assert (
        status_prefix("scope_violation", wall_clock_s=900, scope_violations=["app.py"])
        == f"{scope_base}\n\n"
    )
    assert (
        status_prefix(
            "scope_violation",
            wall_clock_s=900,
            scope_violations=["app.py"],
            wrapped_up=True,
            wrapup_at_s=600,
        )
        == f"{scope_base}\n{wrapup}\n\n"
    )

    read_only_base = "READ-ONLY VIOLATION: discovery modified files: app.py."
    assert (
        status_prefix("scope_violation", wall_clock_s=900, scope_violations=["app.py"], read_only=True)
        == f"{read_only_base}\n\n"
    )
    assert (
        status_prefix(
            "scope_violation",
            wall_clock_s=900,
            scope_violations=["app.py"],
            read_only=True,
            wrapped_up=True,
            wrapup_at_s=600,
        )
        == f"{read_only_base}\n{wrapup}\n\n"
    )

    assert (
        status_prefix("timeout", wall_clock_s=900, scope_violations=[])
        == "Turn timed out after 900s and was aborted.\n\n"
    )
    assert (
        status_prefix("timeout", wall_clock_s=900, scope_violations=[], wrapped_up=True, wrapup_at_s=600)
        == "Turn timed out after 900s and was aborted (soft-deadline wrap-up did not finish in time).\n\n"
    )
    assert (
        status_prefix("aborted", wall_clock_s=900, scope_violations=[])
        == "Turn was interrupted/aborted.\n\n"
    )
    assert status_prefix("completed", wall_clock_s=900, scope_violations=[]) == ""


def _build_order(repo: Path, command: str) -> ValidatedBuildOrder:
    return ValidatedBuildOrder(
        repo_root=repo,
        objective="Synthetic wrap-up telemetry check.",
        session_id="ses_12345678",
        modify=["app.py"],
        create=[],
        read_only=[],
        invariants=[],
        verification=VerificationSpec(command=command),
        model=ModelSpec(provider="opencode", id="deepseek-v4.1-flash-free"),
        limits=LimitsSpec(),
    )


def _discover_order(repo: Path) -> ValidatedDiscoverOrder:
    return ValidatedDiscoverOrder(
        repo_root=repo,
        objective="Synthetic discovery wrap-up telemetry check.",
        session_id="ses_12345678",
        read_only=["app.py"],
        model=ModelSpec(provider="opencode", id="deepseek-v4.1-flash-free"),
        limits=LimitsSpec(),
    )


def _telemetry_messages() -> list[dict[str, Any]]:
    return [
        {"id": "u1", "type": "user", "time": {"created": 1000}, "text": "wrap up"},
        {
            "id": "a1",
            "type": "assistant",
            "time": {"created": 1001},
            "tokens": {
                "input": 100,
                "output": 20,
                "reasoning": 0,
                "cache": {"read": 10, "write": 5},
            },
            "content": [{"type": "text", "text": "Partial wrap-up report."}],
        },
        {"id": "i1", "type": "idle", "time": {"created": 1002}},
    ]


def _wrapped_turn(
    *,
    files_changed: list[str] | None = None,
    wrapped_up: bool = True,
    wrapup_at_s: float | None = 600.0,
    worker_elapsed_s: float = 42.5,
) -> TurnOutcome:
    return TurnOutcome(
        session_id="ses_12345678",
        since_ts=1000,
        timed_out=False,
        scope=ScopeCheckOutcome(files_changed=files_changed or ["app.py"], violations=[]),
        messages=_telemetry_messages(),
        session_meta={},
        guard=TokenGuard(session_id="ses_12345678"),
        secrets=[],
        pre_snapshot={},
        worker_elapsed_s=worker_elapsed_s,
        wrapped_up=wrapped_up,
        wrapup_at_s=wrapup_at_s,
    )


@pytest.mark.asyncio
async def test_finalize_build_turn_wrapped_up_passes_and_fails_verification(tmp_path: Path) -> None:
    _init_repo(tmp_path)
    pass_order = _build_order(tmp_path, 'python -c "pass"')
    res, err = await finalize_build_turn(pass_order, _wrapped_turn(), archive_dir=".agents")

    assert err is True
    assert res.status == "partial"
    assert res.telemetry.wrapup is True
    assert res.telemetry.recommend_fresh_session is True
    assert res.telemetry.peak_context_tokens == 115
    assert res.telemetry.session_turns == 1
    assert res.telemetry.worker_elapsed_s == pytest.approx(42.5)
    assert res.telemetry.verification_elapsed_s is not None
    assert res.telemetry.verification_elapsed_s >= 0.0
    assert res.summary.startswith(
        "Soft deadline reached at 600s; worker returned a partial wrap-up report.\n\n"
    )
    archive = (tmp_path / res.artifact_path).read_text(encoding="utf-8")
    assert (
        "**Token usage:** input=100, output=20, reasoning=0, cost_usd=$0.000000\n"
        "**Telemetry:** peak_context_tokens=115, session_turns=1, recommend_fresh_session=true, "
        "worker_elapsed_s=42.5, verification_elapsed_s="
    ) in archive
    assert "wrapup=true" in archive

    fail_order = _build_order(tmp_path, 'python -c "import sys; sys.exit(1)"')
    fail_res, fail_err = await finalize_build_turn(fail_order, _wrapped_turn(), archive_dir=".agents")

    assert fail_err is True
    assert fail_res.status == "verification_failed"
    assert fail_res.telemetry.wrapup is True
    assert fail_res.telemetry.recommend_fresh_session is True
    assert fail_res.telemetry.verification_elapsed_s is not None
    assert fail_res.telemetry.verification_elapsed_s >= 0.0
    assert "Soft deadline reached at 600s; worker returned a partial wrap-up report." in fail_res.summary
    assert "Verification failed after wrap-up." in fail_res.summary


@pytest.mark.asyncio
async def test_finalize_discover_turn_wrapped_up_is_partial(tmp_path: Path) -> None:
    _init_repo(tmp_path)
    order = _discover_order(tmp_path)
    res, err = await finalize_discover_turn(
        order, _wrapped_turn(files_changed=[]), archive_dir=".agents"
    )

    assert err is True
    assert res.status == "partial"
    assert res.telemetry.wrapup is True
    assert res.telemetry.recommend_fresh_session is True
    assert res.telemetry.peak_context_tokens == 115
    assert res.telemetry.session_turns == 1
    assert res.telemetry.worker_elapsed_s == pytest.approx(42.5)
    assert res.telemetry.verification_elapsed_s is None
    assert res.summary.startswith(
        "Soft deadline reached at 600s; worker returned a partial wrap-up report.\n\n"
    )
    archive = (tmp_path / res.artifact_path).read_text(encoding="utf-8")
    assert (
        "**Telemetry:** peak_context_tokens=115, session_turns=1, recommend_fresh_session=true, "
        "worker_elapsed_s=42.5, verification_elapsed_s=n/a, wrapup=true"
    ) in archive


@pytest.mark.asyncio
async def test_pipeline_happy_path_populates_telemetry(tmp_path: Path) -> None:
    _init_repo(tmp_path)
    svc, _backend = _wire_service(tmp_path)
    res, err = await svc.delegate_build(
        objective="Update VALUE in app.py to 2 so test_app.py passes.",
        target_files=TargetFiles(modify=["app.py"], read_only=["test_app.py"]),
        verification=VerificationSpec(command="python test_app.py"),
        directory=str(tmp_path),
    )
    assert not err
    assert res.status == "completed"
    assert res.telemetry.peak_context_tokens == 250
    assert res.telemetry.session_turns == 1
    assert res.telemetry.recommend_fresh_session is False
    assert res.telemetry.worker_elapsed_s >= 0.0
    assert res.telemetry.verification_elapsed_s is not None
    assert res.telemetry.verification_elapsed_s >= 0.0
    assert res.telemetry.wrapup is False
    archive = (tmp_path / res.artifact_path).read_text(encoding="utf-8")
    assert (
        "**Telemetry:** peak_context_tokens=250, session_turns=1, recommend_fresh_session=false"
    ) in archive
    await svc.client.close()


@pytest.mark.asyncio
async def test_early_validation_failure_recommends_fresh_session(tmp_path: Path) -> None:
    _init_repo(tmp_path)
    svc, _backend = _wire_service(tmp_path)
    res, err = await svc.delegate_build(
        objective="Bad scope without target files",
        target_files=TargetFiles(modify=[], create=[]),
        verification=VerificationSpec(command="pytest"),
        directory=str(tmp_path),
    )
    assert err is True
    assert res.status == "failed"
    assert res.telemetry.recommend_fresh_session is True
    assert isinstance(res.telemetry, TurnTelemetry)

    disc_res, disc_err = await svc.delegate_discover(
        objective="short",
        read_only=[],
        directory=str(tmp_path),
    )
    assert disc_err is True
    assert disc_res.status == "failed"
    assert disc_res.telemetry.recommend_fresh_session is True
    await svc.client.close()
