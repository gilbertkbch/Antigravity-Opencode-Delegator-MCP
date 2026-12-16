---
name: opencode-delegation
description: Use for multi-line code changes, feature implementation, refactors, adding or fixing tests, test-fix loops, creating script(s) or documentation(s), and multi-file codebase discovery via agy-opencode-delegation-mcp (default model opencode/deepseek-v4.1-flash-free with rate-limit fallback).
---

# OpenCode Delegation Discipline

Use the `agy-opencode-delegation-mcp` tools (`delegate_build` and `delegate_discover`) for multi-line implementation, tests, mechanical refactors, and isolated codebase discovery instead of filling the main context window with exploratory reads and verbose build logs.

## When to Delegate vs. Edit Directly

- **Delegate (`delegate_build`)**: multi-line edits, test-fix loops, mechanical refactors across files, creating script(s) or documentation(s) or tasks requiring iterative test runs.
- **Delegate (`delegate_discover`)**: read-only architectural exploration, tracing call sites across modules, or auditing code before writing a build work order.
- **Edit directly**: single-file surgical fixes or explicit user requests to edit inline.

## Writing Effective Work Orders

1. **Precise `objective`**: state the exact functional requirement in 1–2 sentences. Never send loose conversational prompts.
2. **Smallest `target_files` set**: list only the exact files in `modify` and `create`, placing reference files in `read_only`. The server's git Scope Guard rejects out-of-scope edits and skips verification.
3. **Explicit `invariants`**: name edge cases, error codes, security rules, or backward-compatibility constraints the worker must preserve.
4. **Real `verification.command`**: provide a deterministic command (`pytest -q`, `npm test`, etc.). The server runs it independently after the Scope Guard passes, truncates the output tail, and redacts runtime secrets before returning or archiving it.
5. **Explicit `directory` when the server working directory differs**: if the target repository is not the MCP server's working directory, pass `directory` (absolute git repo root) so validation, the Scope Guard, verification, and the worker session all run in the right workspace.

## Model Selection & Rate-Limit Fallback

- **Default model**: Omit `model` by default so the MCP server uses `opencode/deepseek-v4.1-flash-free` (`OPENCODE_DEFAULT_PROVIDER=opencode`, `OPENCODE_DEFAULT_MODEL=deepseek-v4.1-flash-free`).
- **Automatic reasoning variant**: omit `variant` (or leave it at `default`) and the server selects the model's `high` reasoning variant when it is advertised, otherwise the model default. Set `variant` explicitly (`low`/`high`/`max`/`thinking`) only to override.
- **On out-of-tokens, rate-limit, or model/provider error** (for example, session reports out of tokens, HTTP 429, quota/capacity error, or `session.error` while using `opencode/deepseek-v4.1-flash-free`):
  1. **STOP** automatic retries on the failing model.
  2. Call `opencode_list_models` to inspect the models and providers currently available in OpenCode.
  3. **Trigger the native `ask_question` tool** (never silently switch to a paid model without approval) to ask the user whether they want to switch to another model, offering these options in order (the `ask_question` UI automatically adds an "Other" option for a user-designated model):
     - `deepseek-flash` (paid)
     - `subq-savant-1.4`
     - `muse-ember-1.1-free`
     - User-designated model (if the user selects "Other" or specifies another model ID/provider)
  4. Retry with the user's chosen `model={"provider": "<provider>", "id": "<model_id>"}` (resolving the exact provider and model ID from `opencode_list_models`, and reusing `session_id` if a session already exists).

## Session Continuity (`session_id`)

- Omit `session_id` on the first turn to start a fresh OpenCode SQLite session.
- Pass the returned `session_id` back to `delegate_build` (or `delegate_discover`) on subsequent turns so the worker retains prior reasoning without cold-start overhead.
- Scope is **never sticky**: re-authorize only the files needed for the current turn (for example, omit test files when fixing implementation code in iteration 2 of a test-fix loop).

## Server Lifecycle, Timeouts & Heartbeats

- The server auto-spawns `opencode serve` for the target `directory` with **up to 3 startup attempts** (exponential backoff) and returns `status: "failed"` if all attempts fail.
- With `OPENCODE_AUTO_SERVE=false`, it never spawns implicitly: it reuses an already-running daemon for the same directory or **fails fast** with an actionable error. Start it explicitly with `opencode_server_control` `action="restart"`, or leave auto-serve enabled.
- **Long-running turns & keep-alive**: `setup.py` registers `"timeoutSeconds"` in `mcp_config.json` (default `3600`s; configurable via `--timeout-seconds`, including `-1` for no timeout) so Antigravity's default 3-minute MCP tool-call limit does not cut off long turns; `limits.wall_clock_s` defaults to `1200`s (20 min; ceiling `7200`s), `limits.max_output_chars` defaults to `10000` (ceiling `20000`), and `verification.timeout_s` defaults to `300`s (5 min). `wall_clock_s` pauses indefinitely while waiting on interactive user prompts, and `_run_turn_streamed` emits periodic `notifications/progress` heartbeats (~every 30s) when SSE is quiet.

## OpenCode Interactive Prompts (`permission.asked` & `form.created`)

- When the connected Antigravity client advertises MCP Elicitation, OpenCode permission requests and forms are forwarded mid-call via MCP Elicitation (`elicit_form` / `elicit_url`) without interrupting the turn.
- If elicitation is unavailable (or a form uses unsupported conditional fields), `delegate_build` / `delegate_discover` returns `status: "needs_input"` (`isError: false`) with a `pending_interaction` object:
  1. Present the prompt or form fields to the user using `ask_question` (or plain chat).
  2. Call `opencode_reply_interaction` with `session_id`, `interaction_kind` (`"permission"` or `"form"`), `request_id`, and `decision` (`"once"`/`"always"`/`"reject"`) or `answer` (or `cancel=True`).
  3. The server submits the reply, resumes streaming the paused turn, and finishes the original Scope Guard, verification, and archival pipeline.

## Escalation & Cost Discipline

- **On `scope_violation`, `verification_failed`, `timeout`, or `failed`**: **STOP** automated retries. Present the structured JSON result and `artifact_path` (`.agents/opencode/sessions/<session_id>.md` or `.agents/discovery/...`) to the user so they can inspect the working tree and decide next steps. Never silently revert or rewrite worker edits.
- **Check `token_usage`** in each response to decide whether to continue the hot session or pause.
