"""Tests for Layer 3 Token Guard, sanitization, verification runner, and archiver."""

from __future__ import annotations

from pathlib import Path

import pytest

from agy_opencode_mcp.contract.models import TokenUsage, VerificationResult
from agy_opencode_mcp.session.archiver import (
    _render_messages_markdown,
    archive_discovery_turn,
    archive_session_turn,
)
from agy_opencode_mcp.stream.sanitize import sanitize_text
from agy_opencode_mcp.stream.token_guard import TokenGuard
from agy_opencode_mcp.verify.runner import run_verification
from agy_opencode_mcp.verify.command import (
    VerificationCommandError,
    parse_verification_command,
    validate_windows_batch_args,
)


def test_sanitize_text_redacts_ephemeral_secrets_and_tokens() -> None:
    raw = "auth Basic c2VjcmV0OnBhc3M= and my_ephem_pw and sk-1234567890abcdef1234"
    cleaned = sanitize_text(raw, extra_secrets=["my_ephem_pw"])
    assert "c2VjcmV0OnBhc3M=" not in cleaned
    assert "my_ephem_pw" not in cleaned
    assert "sk-1234567890abcdef1234" not in cleaned


@pytest.mark.asyncio
async def test_token_guard_suppresses_tool_dumps_caps_and_throttles_progress() -> None:
    guard = TokenGuard(
        session_id="ses_1",
        max_output_chars=120,
        extra_secrets=["secret_pw"],
        min_progress_interval_s=0.0,
    )
    progress_calls: list[tuple[float, str]] = []

    async def on_prog(step: float, msg: str) -> None:
        progress_calls.append((step, msg))

    # Verbose tool event should emit breadcrumb ONLY, never pollute summary text
    await guard.feed_event(
        {
            "type": "message.part.updated",
            "data": {
                "part": {
                    "sessionID": "ses_1",
                    "type": "tool",
                    "callID": "call_1",
                    "tool": "read",
                    "state": {"input": {"filePath": "src/big.py"}, "output": "GIANT FILE DUMP " * 200},
                }
            },
        },
        on_progress=on_prog,
    )
    # Duplicate breadcrumb should be deduplicated
    await guard.feed_event(
        {
            "type": "message.part.updated",
            "data": {
                "part": {
                    "sessionID": "ses_1",
                    "type": "tool",
                    "callID": "call_1",
                    "tool": "read",
                    "state": {"input": {"filePath": "src/big.py"}},
                }
            },
        },
        on_progress=on_prog,
    )
    # Other session event ignored
    await guard.feed_event(
        {
            "type": "message.part.updated",
            "data": {"part": {"sessionID": "ses_other", "type": "text", "text": "IGNORE ME"}},
        },
        on_progress=on_prog,
    )
    # Assistant executive summary (exceeds cap and contains a secret)
    await guard.feed_event(
        {
            "type": "message.part.updated",
            "data": {
                "part": {"sessionID": "ses_1", "type": "text"},
                "delta": "Completed refactor using secret_pw. " + ("Details here. " * 20),
            },
        },
        on_progress=on_prog,
    )
    await guard.feed_event({"type": "session.idle", "data": {"sessionID": "ses_1"}}, on_progress=on_prog)

    assert guard.is_idle
    assert progress_calls == [(1.0, "-> [read] src/big.py")]

    capture = guard.build_summary(artifact_path=".agents/opencode/sessions/ses_1.md")
    assert "GIANT FILE DUMP" not in capture.summary
    assert "IGNORE ME" not in capture.summary
    assert "secret_pw" not in capture.summary
    assert capture.truncated
    assert len(capture.summary) <= 120
    assert ".agents/opencode/sessions/ses_1.md" in capture.summary


@pytest.mark.asyncio
async def test_token_guard_handles_v25_execution_failed_and_interrupted() -> None:
    guard_fail = TokenGuard(session_id="ses_v25")
    await guard_fail.feed_event(
        {
            "type": "session.execution.failed",
            "data": {
                "sessionID": "ses_v25",
                "error": {"type": "RateLimitError", "message": "Too many requests", "status": 429},
            },
        }
    )
    assert guard_fail.is_idle
    assert guard_fail.error_message == "HTTP 429: Too many requests"

    guard_int = TokenGuard(session_id="ses_v25")
    await guard_int.feed_event(
        {
            "type": "session.execution.interrupted",
            "data": {"sessionID": "ses_v25"},
        }
    )
    assert guard_int.is_idle
    assert guard_int.is_interrupted


@pytest.mark.asyncio
async def test_verification_runner_executes_and_handles_timeout(tmp_path: Path) -> None:
    ok = await run_verification(tmp_path, "python -c \"print('3 passed')\"", timeout_s=10)
    assert ok.exit_code == 0
    assert "3 passed" in ok.output_tail
    assert not ok.skipped

    fail = await run_verification(tmp_path, "python -c \"import sys; print('boom'); sys.exit(2)\"", timeout_s=10)
    assert fail.exit_code == 2
    assert "boom" in fail.output_tail

    timed_out = await run_verification(tmp_path, "python -c \"import time; time.sleep(5)\"", timeout_s=1)
    assert timed_out.exit_code == 124
    assert "timed out" in timed_out.output_tail


@pytest.mark.asyncio
async def test_verification_runner_blocks_shell_injection_sanitizes_env_and_kills_tree(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    for bad_cmd in (
        "pytest && echo pwned",
        "pytest; echo pwned",
        "pytest | cat",
        "pytest > out.txt",
        "pytest $(whoami)",
        'sh -c "echo pwned"',
        "cmd /c echo pwned",
        "powershell -Command Get-Process",
        'env sh -c "echo pwned"',
    ):
        res = await run_verification(tmp_path, bad_cmd, timeout_s=5)
        assert res.exit_code == 126
        assert "rejected" in res.output_tail

    assert parse_verification_command(
        r'.\.venv\Scripts\python.exe -m pytest -k "a or b"',
        posix=False,
    ) == [r".\.venv\Scripts\python.exe", "-m", "pytest", "-k", "a or b"]

    with pytest.raises(VerificationCommandError, match="metacharacter"):
        validate_windows_batch_args(r"C:\npm.cmd", ["test", "&whoami"])

    monkeypatch.setenv("OPENCODE_SECRET_TEST", "leaked_opencode")
    monkeypatch.setenv("DELEGATION_SECRET_TEST", "leaked_delegation")
    monkeypatch.setenv("CUSTOM_EPHEMERAL", "ephem_pw_12345")
    env_check = await run_verification(
        tmp_path,
        "python -c \"import os; print(os.environ.get('OPENCODE_SECRET_TEST'), os.environ.get('DELEGATION_SECRET_TEST'), os.environ.get('CUSTOM_EPHEMERAL'))\"",
        timeout_s=10,
        extra_secrets=["ephem_pw_12345"],
    )
    assert env_check.exit_code == 0
    assert env_check.output_tail == "None None None"

    denied = await run_verification(tmp_path, "python -c \"print(1)\"", allowed_commands=("pytest",))
    assert denied.exit_code == 126
    allowed = await run_verification(tmp_path, "python -c \"print(1)\"", allowed_commands=("python",))
    assert allowed.exit_code == 0
    with pytest.raises(VerificationCommandError, match="cannot be enabled together"):
        parse_verification_command("pytest", allow_shell=True, allowed_commands=("pytest",))


@pytest.mark.asyncio
async def test_archiver_writes_multi_turn_session_and_discovery_markdown(tmp_path: Path) -> None:
    msgs = [
        {"id": "m1", "type": "user", "payload": {"text": "Fix router"}},
        {
            "id": "m2",
            "type": "assistant",
            "content": [
                {"type": "tool", "tool": "edit", "state": {"status": "completed", "output": "patched with secret_tok"}},
                {"type": "text", "text": "Fixed router"},
            ],
        },
    ]
    rel1 = await archive_session_turn(
        repo_root=tmp_path,
        archive_dir=".agents",
        session_id="ses_abc123",
        status="verification_failed",
        objective="Fix router",
        authorized_files=["src/router.py"],
        files_changed=["src/router.py"],
        scope_violations=[],
        verification=VerificationResult(command="pytest", exit_code=1, output_tail="1 failed", skipped=False),
        token_usage=TokenUsage(input=100, output=50, cost_usd=0.001),
        tool_trace=["-> [edit] src/router.py"],
        summary="Failed test",
        messages=msgs,
        extra_secrets=["secret_tok"],
    )
    rel2 = await archive_session_turn(
        repo_root=tmp_path,
        archive_dir=".agents",
        session_id="ses_abc123",
        status="completed",
        objective="Fix edge case",
        authorized_files=["src/router.py"],
        files_changed=["src/router.py"],
        scope_violations=[],
        verification=VerificationResult(command="pytest", exit_code=0, output_tail="1 passed", skipped=False),
        token_usage=TokenUsage(input=120, output=40, cost_usd=0.001),
        tool_trace=["-> [edit] src/router.py"],
        summary="Passed",
        messages=msgs,
        extra_secrets=["secret_tok"],
    )
    assert rel1 == ".agents/opencode/sessions/ses_abc123.md"
    assert rel2 == rel1
    content = (tmp_path / rel1).read_text(encoding="utf-8")
    assert "secret_tok" not in content
    assert content.count("## Turn @") == 2

    disc_rel = await archive_discovery_turn(
        repo_root=tmp_path,
        archive_dir=".agents",
        session_id="ses_disc1",
        status="completed",
        objective="Audit auth",
        read_only_hints=["src/"],
        files_changed=[],
        scope_violations=[],
        token_usage=TokenUsage(input=50, output=20, cost_usd=0.0),
        tool_trace=[],
        summary="Found 2 modules",
        messages=msgs,
    )
    assert disc_rel.startswith(".agents/discovery/")
    assert (tmp_path / disc_rel).is_file()
    disc_content = (tmp_path / disc_rel).read_text(encoding="utf-8")
    assert disc_content.count("## Turn @") == 1
    assert "— Status: `completed`" in disc_content


def test_render_messages_adds_sequence_numbers_and_iso_utc_timestamps() -> None:
    msgs = [
        {
            "id": "m2",
            "type": "assistant",
            "time": {"created": 1_700_000_002_000},
            "content": [
                {
                    "type": "tool",
                    "tool": "edit",
                    "state": {
                        "status": "completed",
                        "time": {"start": 1_700_000_002_000, "end": 1_700_000_003_000},
                        "output": "patched",
                    },
                },
                {"type": "text", "text": "second"},
            ],
        },
        {
            "id": "m1",
            "type": "user",
            "time": {"created": 1_700_000_001_000},
            "payload": {"text": "first"},
        },
        {"id": "idle1", "type": "idle", "time": {"created": 1_700_000_004_000}},
    ]

    rendered = _render_messages_markdown(msgs, extra_secrets=())

    # Sorted chronologically, idle messages dropped, rendered execution order numbered.
    assert "#### Message #1 `m1` (user) — 2023-11-14T22:13:21+00:00" in rendered
    assert "#### Message #2 `m2` (assistant) — 2023-11-14T22:13:22+00:00" in rendered
    assert rendered.index("`m1`") < rendered.index("`m2`")
    assert "idle1" not in rendered

    # Optional tool-call state timestamps are rendered from millisecond epochs.
    assert "- **Tool `edit`** (`completed`) — start=2023-11-14T22:13:22+00:00, end=2023-11-14T22:13:23+00:00" in rendered


def test_render_messages_preserves_order_without_numeric_timestamps() -> None:
    msgs = [
        {"id": "b", "type": "user", "payload": {"text": "B"}},
        {"id": "idle1", "type": "idle"},
        {"id": "a", "type": "assistant", "time": {"created": "not-a-number"}, "content": [{"type": "text", "text": "A"}]},
        {"id": "c", "type": "user", "time": "malformed", "payload": {"text": "C"}},
    ]

    rendered = _render_messages_markdown(msgs, extra_secrets=())

    assert "#### Message #1 `b` (user)" in rendered
    assert "#### Message #2 `a` (assistant)" in rendered
    assert "#### Message #3 `c` (user)" in rendered
    assert rendered.index("`b`") < rendered.index("`a`") < rendered.index("`c`")
    assert "idle1" not in rendered


def test_render_messages_sanitizes_timestamps_with_extra_secrets() -> None:
    msgs = [
        {"id": "m1", "type": "user", "time": {"created": 1_700_000_001_000}, "payload": {"text": "hello"}},
    ]

    rendered = _render_messages_markdown(msgs, extra_secrets=["22:13"])

    assert "22:13" not in rendered
    assert "[REDACTED]" in rendered


def test_render_messages_includes_per_message_tokens_and_real_opencode_shapes() -> None:
    msgs = [
        {
            "id": "u1",
            "type": "user",
            "time": {"created": 1_700_000_001_000},
            # Real OpenCode user messages store the prompt at the top level, not under payload.
            "text": "top-level prompt with secret_tok",
        },
        {
            "id": "a1",
            "type": "assistant",
            "time": {"created": 1_700_000_002_000},
            "tokens": {
                "input": 250,
                "output": 80,
                "reasoning": 10,
                "cache": {"read": 40, "write": 5},
            },
            "cost": 0.002,
            "content": [
                {
                    "type": "tool",
                    "tool": "edit",
                    # Real OpenCode tool blocks carry timing on the block itself.
                    "time": {
                        "created": 1_700_000_002_000,
                        "ran": 1_700_000_003_000,
                        "completed": 1_700_000_004_000,
                    },
                    "state": {"status": "completed", "output": "ok"},
                },
                {"type": "text", "text": "done"},
            ],
        },
    ]

    rendered = _render_messages_markdown(msgs, extra_secrets=["secret_tok"])

    assert "#### Message #1 `u1` (user) — 2023-11-14T22:13:21+00:00" in rendered
    assert "top-level prompt with [REDACTED]" in rendered
    assert (
        "#### Message #2 `a1` (assistant) — 2023-11-14T22:13:22+00:00 — "
        "tokens: input=250, output=80, reasoning=10, cache.read=40, cache.write=5, cost_usd=$0.002000"
    ) in rendered
    assert (
        "- **Tool `edit`** (`completed`) — created=2023-11-14T22:13:22+00:00, "
        "ran=2023-11-14T22:13:23+00:00, completed=2023-11-14T22:13:24+00:00"
    ) in rendered


@pytest.mark.asyncio
async def test_archiver_renders_optional_session_total_token_usage(tmp_path: Path) -> None:
    session_meta = {
        "tokens": {
            "input": 1000,
            "output": 200,
            "reasoning": 50,
            "cache": {"read": 25, "write": 10},
        },
        "cost": 0.123,
    }
    messages = [{"id": "u1", "type": "user", "text": "hello"}]
    expected = (
        "**Session total token usage (OpenCode):** "
        "input=1000, output=200, reasoning=50, cache.read=25, cache.write=10, cost_usd=$0.123000"
    )

    session_rel = await archive_session_turn(
        repo_root=tmp_path,
        archive_dir=".agents",
        session_id="ses_total",
        status="completed",
        objective="Report totals",
        authorized_files=[],
        files_changed=[],
        scope_violations=[],
        verification=VerificationResult(command="pytest", exit_code=0, skipped=False),
        token_usage=TokenUsage(input=10, output=5, cost_usd=0.001),
        tool_trace=[],
        summary="Done",
        messages=messages,
        session_meta=session_meta,
    )
    assert expected in (tmp_path / session_rel).read_text(encoding="utf-8")

    disc_rel = await archive_discovery_turn(
        repo_root=tmp_path,
        archive_dir=".agents",
        session_id="ses_total_disc",
        status="completed",
        objective="Report discovery totals",
        read_only_hints=[],
        files_changed=[],
        scope_violations=[],
        token_usage=TokenUsage(input=10, output=5, cost_usd=0.001),
        tool_trace=[],
        summary="Done",
        messages=messages,
        session_meta=session_meta,
    )
    assert expected in (tmp_path / disc_rel).read_text(encoding="utf-8")

    # session_meta remains optional and omits the total line when not supplied.
    plain_rel = await archive_session_turn(
        repo_root=tmp_path,
        archive_dir=".agents",
        session_id="ses_no_totals",
        status="completed",
        objective="No totals",
        authorized_files=[],
        files_changed=[],
        scope_violations=[],
        verification=VerificationResult(command="pytest", exit_code=0, skipped=False),
        token_usage=TokenUsage(input=10, output=5, cost_usd=0.001),
        tool_trace=[],
        summary="Done",
        messages=messages,
    )
    assert "Session total token usage" not in (tmp_path / plain_rel).read_text(encoding="utf-8")


@pytest.mark.asyncio
async def test_token_guard_strictly_rejects_sessionless_and_foreign_events() -> None:
    from agy_opencode_mcp.stream.token_guard import extract_event_session_id

    assert extract_event_session_id({"type": "server.connected", "data": {}}) is None
    assert extract_event_session_id({"type": "session.idle", "data": {"sessionID": "ses_1"}}) == "ses_1"
    assert (
        extract_event_session_id(
            {"type": "message.part.updated", "data": {"part": {"sessionID": "ses_2"}}}
        )
        == "ses_2"
    )

    guard = TokenGuard(session_id="ses_1", max_output_chars=200)
    await guard.feed_event({"type": "session.idle", "data": {}})
    await guard.feed_event(
        {"type": "message.part.updated", "data": {"part": {"type": "text"}, "delta": "SESSIONLESS"}}
    )
    await guard.feed_event({"type": "session.idle", "data": {"sessionID": "ses_other"}})
    assert not guard.is_idle
    assert "SESSIONLESS" not in guard.build_summary(artifact_path="x").summary

    await guard.feed_event({"type": "session.idle", "data": {"sessionID": "ses_1"}})
    assert guard.is_idle
