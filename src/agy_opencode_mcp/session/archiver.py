"""Automatic markdown archival of transcripts, tool calls, cost, and findings."""

from __future__ import annotations

import asyncio
import datetime as dt
import json
from collections.abc import Iterable, Sequence
from pathlib import Path
from typing import Any

from ..contract.models import TokenUsage, TurnTelemetry, VerificationResult
from ..stream.sanitize import sanitize_text
from ..util.git import (
    GitError,
    resolve_canonical_repo_root_sync,
    resolve_git_common_dir_sync,
)
from ..util.locks import CrossProcessFileLock


def _coerce_float(value: Any) -> float | None:
    """Return `value` as a float when it is a real numeric value."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return float(value)


def _coerce_int(value: Any) -> int | None:
    """Return `value` as an int when it is a real numeric value."""
    numeric = _coerce_float(value)
    return int(numeric) if numeric is not None else None


def _format_iso_utc(value: Any) -> str | None:
    """Render an epoch timestamp (seconds or milliseconds) as an ISO-8601 UTC string."""
    epoch = _coerce_float(value)
    if epoch is None:
        return None
    seconds = epoch / 1000.0 if epoch > 1e11 else epoch
    try:
        return dt.datetime.fromtimestamp(seconds, tz=dt.timezone.utc).isoformat()
    except (OverflowError, OSError, ValueError):
        return None


def _format_token_usage(tokens: Any, cost: Any = None) -> str:
    """Render OpenCode token counters and optional cache/cost as a compact summary."""
    if not isinstance(tokens, dict):
        return ""
    parts: list[str] = []
    for key in ("input", "output", "reasoning"):
        value = _coerce_int(tokens.get(key))
        parts.append(f"{key}={value if value is not None else 0}")
    cache = tokens.get("cache")
    if isinstance(cache, dict):
        for key in ("read", "write"):
            value = _coerce_int(cache.get(key))
            if value is not None:
                parts.append(f"cache.{key}={value}")
    cost_value = _coerce_float(cost)
    if cost_value is not None:
        parts.append(f"cost_usd=${cost_value:.6f}")
    return ", ".join(parts)


def _format_turn_telemetry(telemetry: TurnTelemetry | None) -> str:
    """Render one-line post-turn telemetry for the audit archive."""
    if telemetry is None:
        return ""
    verification_elapsed = (
        f"{telemetry.verification_elapsed_s:.1f}"
        if telemetry.verification_elapsed_s is not None
        else "n/a"
    )
    return (
        f"**Telemetry:** peak_context_tokens={telemetry.peak_context_tokens}, "
        f"session_turns={telemetry.session_turns}, "
        f"recommend_fresh_session={'true' if telemetry.recommend_fresh_session else 'false'}, "
        f"worker_elapsed_s={telemetry.worker_elapsed_s:.1f}, "
        f"verification_elapsed_s={verification_elapsed}, "
        f"wrapup={str(bool(telemetry.wrapup)).lower()}"
    )


def _format_session_total_tokens(
    session_meta: dict[str, Any] | None,
    extra_secrets: Iterable[str],
) -> str:
    """Render the OpenCode-reported lifetime token/cost totals for the session."""
    if not isinstance(session_meta, dict):
        return ""
    summary = _format_token_usage(session_meta.get("tokens"), session_meta.get("cost"))
    if not summary:
        return ""
    return "**Session total token usage (OpenCode):** " + sanitize_text(summary, extra_secrets) + "\n"


def _iso_stamps(
    container: Any,
    keys: Iterable[str],
    extra_secrets: Iterable[str],
) -> list[str]:
    """Render `key=ISO` pairs for every numeric timestamp field present in `container`."""
    if not isinstance(container, dict):
        return []
    stamps: list[str] = []
    for key in keys:
        iso = _format_iso_utc(container.get(key))
        if iso:
            stamps.append(f"{key}=" + sanitize_text(iso, extra_secrets))
    return stamps


def _message_created(msg: dict[str, Any]) -> float | None:
    time_obj = msg.get("time")
    if not isinstance(time_obj, dict):
        return None
    return _coerce_float(time_obj.get("created"))


def _message_created_iso(msg: dict[str, Any]) -> str | None:
    return _format_iso_utc(_message_created(msg))


def _order_messages(messages: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Filter non-idle messages and sort chronologically when every one has a numeric `time.created`."""
    filtered = [m for m in messages if isinstance(m, dict) and m.get("type") != "idle"]
    stamped: list[tuple[float, dict[str, Any]]] = []
    for msg in filtered:
        created = _message_created(msg)
        if created is None:
            return filtered
        stamped.append((created, msg))
    stamped.sort(key=lambda pair: pair[0])
    return [msg for _, msg in stamped]


def _message_header(seq: int, msg: dict[str, Any], raw_type: str, extra_secrets: Iterable[str]) -> str:
    mtype = sanitize_text(raw_type, extra_secrets)
    msg_id = sanitize_text(str(msg.get("id", "?")), extra_secrets)
    header = f"#### Message #{seq} `{msg_id}` ({mtype})"
    created_iso = _message_created_iso(msg)
    if created_iso:
        header += f" — {sanitize_text(created_iso, extra_secrets)}"
    tokens_text = _format_token_usage(msg.get("tokens"), msg.get("cost"))
    if tokens_text:
        header += f" — tokens: {sanitize_text(tokens_text, extra_secrets)}"
    return header


def _render_user_message(msg: dict[str, Any], extra_secrets: Iterable[str]) -> list[str]:
    payload = msg.get("payload") if isinstance(msg.get("payload"), dict) else {}
    # Real OpenCode user messages expose the prompt at the top level as `text`.
    text = payload.get("text") or msg.get("text") or ""
    if not text:
        return []
    return ["```text\n" + sanitize_text(str(text), extra_secrets) + "\n```"]


def _render_tool_block(block: dict[str, Any], extra_secrets: Iterable[str]) -> list[str]:
    tool_name = sanitize_text(str(block.get("tool") or block.get("name") or "tool"), extra_secrets)
    state = block.get("state") if isinstance(block.get("state"), dict) else {}
    status = sanitize_text(str(state.get("status", "done")), extra_secrets)
    tool_line = f"- **Tool `{tool_name}`** (`{status}`)"
    stamps = _iso_stamps(state.get("time"), ("start", "end"), extra_secrets)
    stamps += _iso_stamps(block.get("time"), ("created", "ran", "completed"), extra_secrets)
    if stamps:
        tool_line += " — " + ", ".join(stamps)
    lines = [tool_line]
    if state.get("output"):
        raw_out = sanitize_text(str(state["output"]), extra_secrets)
        lines.append(f"  <details><summary>output</summary>\n\n```text\n{raw_out}\n```\n\n</details>")
    return lines


def _render_assistant_message(msg: dict[str, Any], extra_secrets: Iterable[str]) -> list[str]:
    content = msg.get("content") if isinstance(msg.get("content"), list) else []
    lines: list[str] = []
    for block in content:
        if not isinstance(block, dict):
            continue
        btype = block.get("type")
        if btype == "text" and block.get("text"):
            lines.append(sanitize_text(str(block["text"]), extra_secrets))
        elif btype == "tool":
            lines.extend(_render_tool_block(block, extra_secrets))
        elif btype == "reasoning" and block.get("text"):
            lines.append(f"- _Reasoning:_ {sanitize_text(str(block['text'])[:500], extra_secrets)}")
    return lines


def _render_messages_markdown(messages: list[dict[str, Any]], extra_secrets: Iterable[str]) -> str:
    if not messages:
        return "_No messages retrieved from OpenCode._\n"
    lines: list[str] = []
    for seq, msg in enumerate(_order_messages(messages), start=1):
        raw_type = str(msg.get("type", "unknown"))
        lines.append(_message_header(seq, msg, raw_type, extra_secrets))
        if raw_type == "user":
            lines.extend(_render_user_message(msg, extra_secrets))
        elif raw_type == "assistant":
            lines.extend(_render_assistant_message(msg, extra_secrets))
        else:
            lines.append("```json\n" + sanitize_text(json.dumps(msg, indent=2), extra_secrets) + "\n```")
        lines.append("")
    return "\n".join(lines)


_TURN_SEPARATOR = "\n---\n\n"


def _write_archive_sync(path: Path, header: str, content: str, *, append: bool) -> None:
    """Write `header + content`, or append a `---`-separated turn when the archive already exists."""
    path.parent.mkdir(parents=True, exist_ok=True)
    if append and path.is_file():
        with path.open("a", encoding="utf-8") as handle:
            handle.write(_TURN_SEPARATOR + content)
        return
    path.write_text(header + content, encoding="utf-8")


def _canonical_target_root(repo_root: Path) -> Path:
    """Resolve the canonical main repository root, falling back to `repo_root` for non-git dirs."""
    try:
        return resolve_canonical_repo_root_sync(repo_root)
    except GitError:
        return repo_root.resolve()


def _archive_lock_path(repo_root: Path, lock_key: str) -> Path:
    """Return the per-session OS lock file path shared by all worktrees of a repo."""
    try:
        common = resolve_git_common_dir_sync(repo_root)
    except GitError:
        common = repo_root.resolve() / ".agents" / ".locks"
    return common / f"agy-opencode-archive-{lock_key}.lock"


def _write_archive_canonical(
    *,
    repo_root: Path,
    archive_dir: str,
    rel_parts: tuple[str, ...],
    header: str,
    content: str,
    append: bool,
    lock_key: str,
) -> str:
    """Write an archive record into the canonical main repo root under a per-session OS lock."""
    target_root = _canonical_target_root(repo_root)
    target = target_root.joinpath(archive_dir, *rel_parts)
    lock_path = _archive_lock_path(repo_root, lock_key)
    with CrossProcessFileLock(lock_path):
        _write_archive_sync(target, header, content, append=append)
    return _rel_or_abs(target_root, target)


def _rel_or_abs(repo_root: Path, path: Path) -> str:
    try:
        return path.resolve().relative_to(repo_root.resolve()).as_posix()
    except ValueError:
        return str(path)


def _token_usage_block(token_usage: TokenUsage, telemetry: TurnTelemetry | None) -> str:
    telemetry_line = _format_turn_telemetry(telemetry)
    return (
        f"**Token usage:** input={token_usage.input}, output={token_usage.output}, "
        f"reasoning={token_usage.reasoning}, cost_usd=${token_usage.cost_usd:.6f}\n"
        + (f"{telemetry_line}\n" if telemetry_line else "")
    )


def _audit_tail_sections(
    *,
    token_usage: TokenUsage,
    telemetry: TurnTelemetry | None,
    session_meta: dict[str, Any] | None,
    extra_secrets: Iterable[str],
    tool_trace: list[str],
    summary: str,
    messages: list[dict[str, Any]],
    summary_heading: str,
    pre_tool_sections: Sequence[str] = (),
) -> list[str]:
    """Compose the sections shared by session and discovery audit records."""
    parts = [_token_usage_block(token_usage, telemetry)]
    session_total = _format_session_total_tokens(session_meta, extra_secrets)
    if session_total:
        parts.append(session_total)
    parts.extend(pre_tool_sections)
    if tool_trace:
        parts.append("### Tool Call Trace\n" + "\n".join(f"- `{t}`" for t in tool_trace) + "\n")
    parts.append(f"### {summary_heading}\n" + sanitize_text(summary, extra_secrets) + "\n")
    parts.append("### Full Session Transcript\n" + _render_messages_markdown(messages, extra_secrets))
    return parts


async def archive_session_turn(
    *,
    repo_root: Path,
    archive_dir: str,
    session_id: str,
    status: str,
    objective: str,
    authorized_files: list[str],
    files_changed: list[str],
    scope_violations: list[str],
    verification: VerificationResult,
    token_usage: TokenUsage,
    tool_trace: list[str],
    summary: str,
    messages: list[dict[str, Any]],
    session_meta: dict[str, Any] | None = None,
    extra_secrets: Iterable[str] = (),
    telemetry: TurnTelemetry | None = None,
) -> str:
    """Append a turn audit record to `.agents/opencode/sessions/<session_id>.md`."""
    now = dt.datetime.now(dt.timezone.utc).isoformat()
    header = f"# OpenCode Session Audit: `{sanitize_text(session_id, extra_secrets)}`\n\n"

    parts: list[str] = []
    parts.append(f"## Turn @ {sanitize_text(now, extra_secrets)} — Status: `{sanitize_text(status, extra_secrets)}`\n")
    parts.append(f"**Objective:** {sanitize_text(objective, extra_secrets)}\n")
    parts.append(f"**Authorized files:** `{authorized_files}`")
    parts.append(f"**Files changed:** `{files_changed}`")
    parts.append(f"**Scope violations:** `{scope_violations}`")
    parts.append(
        f"**Verification:** `{verification.command}` | skipped=`{verification.skipped}` | exit=`{verification.exit_code}`"
    )
    verification_sections = (
        [
            "### Verification Output Tail\n```text\n"
            + sanitize_text(verification.output_tail, extra_secrets)
            + "\n```\n"
        ]
        if verification.output_tail
        else []
    )
    parts.extend(
        _audit_tail_sections(
            token_usage=token_usage,
            telemetry=telemetry,
            session_meta=session_meta,
            extra_secrets=extra_secrets,
            tool_trace=tool_trace,
            summary=summary,
            messages=messages,
            summary_heading="Executive Summary",
            pre_tool_sections=verification_sections,
        )
    )

    return await asyncio.to_thread(
        _write_archive_canonical,
        repo_root=repo_root,
        archive_dir=archive_dir,
        rel_parts=("opencode", "sessions", f"{session_id}.md"),
        header=header,
        content="\n".join(parts),
        append=True,
        lock_key=session_id,
    )


async def archive_discovery_turn(
    *,
    repo_root: Path,
    archive_dir: str,
    session_id: str,
    status: str,
    objective: str,
    read_only_hints: list[str],
    files_changed: list[str],
    scope_violations: list[str],
    token_usage: TokenUsage,
    tool_trace: list[str],
    summary: str,
    messages: list[dict[str, Any]],
    session_meta: dict[str, Any] | None = None,
    extra_secrets: Iterable[str] = (),
    telemetry: TurnTelemetry | None = None,
) -> str:
    """Write discovery findings and transcript to `.agents/discovery/<timestamp>_<session_id>.md`."""
    now = dt.datetime.now(dt.timezone.utc)
    stamp = now.strftime("%Y%m%dT%H%M%SZ")

    parts = [
        f"# Discovery Audit: `{sanitize_text(session_id, extra_secrets)}`\n",
        f"## Turn @ {sanitize_text(now.isoformat(), extra_secrets)} — Status: `{sanitize_text(status, extra_secrets)}`\n",
        f"**Objective:** {sanitize_text(objective, extra_secrets)}\n",
        f"**Read-only hints:** `{read_only_hints}`",
        f"**Files changed:** `{files_changed}` | **Scope violations:** `{scope_violations}`",
    ]
    parts.extend(
        _audit_tail_sections(
            token_usage=token_usage,
            telemetry=telemetry,
            session_meta=session_meta,
            extra_secrets=extra_secrets,
            tool_trace=tool_trace,
            summary=summary,
            messages=messages,
            summary_heading="Findings Summary",
        )
    )

    return await asyncio.to_thread(
        _write_archive_canonical,
        repo_root=repo_root,
        archive_dir=archive_dir,
        rel_parts=("discovery", f"{stamp}_{session_id}.md"),
        header="",
        content="\n".join(parts),
        append=False,
        lock_key=session_id,
    )
