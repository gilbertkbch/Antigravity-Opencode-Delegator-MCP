---
name: opencode-delegation
description: Use for multi-line code changes, feature implementation, refactors, adding or fixing tests, test-fix loops, creating script(s) or documentation(s), and multi-file codebase discovery via agy-opencode-delegation-mcp (default model opencode/deepseek-v4.1-flash-free with rate-limit fallback).
---

# OpenCode Delegation Discipline

Use the `agy-opencode-delegation-mcp` tools (`delegate_build` and `delegate_discover`) for multi-line implementation, tests, mechanical refactors, and isolated codebase discovery instead of filling the main context window with exploratory reads and verbose build logs.

## Step 0: Conditional Auto-Enable

Only when the `delegate_build` / `delegate_discover` tools are missing or disabled, or when the user explicitly asks to turn delegation on:

1. Call `opencode_server_control` with `action="enable"` to turn the delegation tools on (and persist the enabled state). If the companion plugin is disabled, also run `agy plugin enable opencode-delegation` (or `agy-opencode enable`) if needed.
2. Confirm to the user with the exact wording: "Opencode delegate has been successfully turned on."

Do not call `opencode_server_control` with `action="enable"` when the delegation tools are already enabled and available, unless the user explicitly asked to turn them on.

## When to Delegate vs. Edit Directly

- **Delegate (`delegate_build`)**: multi-line edits, test-fix loops, mechanical refactors across files, creating script(s) or documentation(s) or tasks requiring iterative test runs.
- **Delegate (`delegate_discover`)**: read-only architectural exploration, tracing call sites across modules, or auditing code before writing a build work order.
- **Background swarm (`delegate_spawn`)**: parallel independent slices (separate files/lanes) that should run without blocking the main context. Spawn workers, track with `delegate_status`, wait with `delegate_await`, cancel with `delegate_abort`.
- **Edit directly**: single-file surgical fixes or explicit user requests to edit inline.
- To turn delegation back off, use the `opencode-delegator-off` skill (`/opencode-delegator-off`).

## Writing Effective Work Orders

1. **Precise `objective`**: state the exact functional requirement in 1–2 sentences. Never send loose conversational prompts.
2. **Smallest `target_files` set**: list only the exact files in `modify` and `create`, placing reference files in `read_only`. The server's git Scope Guard rejects out-of-scope edits and skips verification.
3. **Explicit `invariants`**: name edge cases, error codes, security rules, or backward-compatibility constraints the worker must preserve.
4. **Real `verification.command`**: provide a deterministic command (`pytest -q`, `npm test`, etc.). The server (harness) owns verification: it runs the command independently after the Scope Guard passes, truncates the output tail, and redacts runtime secrets before returning or archiving it. The worker is told not to run the full suite itself, so keep the command as targeted as the change allows.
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
- **Default:** pass the returned `session_id` back to `delegate_build` (or `delegate_discover`) for related follow-ups so the worker retains prior reasoning without cold-start overhead. This includes a clean `verification_failed` turn (`telemetry.wrapup: false`) in a test-fix loop.
- **Start a fresh session** (omit `session_id`) with a compact handoff digest (≤ 3 KB: goal, decisions, files touched, and the prior report's `## Not checked` / `## Suggested next turn` items) whenever ANY of these hold:
  - `telemetry.recommend_fresh_session` is `true` (`peak_context_tokens >= 250000`, or the prior exit was `timeout`, `aborted`, `partial`, or `failed`, or the turn wrapped up);
  - you are switching to an unrelated task, or moving to the next split slice of a large audit/build;
  - you are dispatching tasks in parallel (never share one `session_id` across concurrent calls).
- **Split wide scopes** by contract domain or dependency stage when the expected output approaches `limits.max_output_chars` or the work touches many specs/files.
- The server never rotates a caller-supplied `session_id`; choosing a fresh session is always your decision.
- Scope is **never sticky**: re-authorize only the files needed for the current turn (for example, omit test files when fixing implementation code in iteration 2 of a test-fix loop).

## Server Lifecycle, Timeouts & Heartbeats

- The server auto-spawns `opencode serve` for the target `directory` with **up to 3 startup attempts** (exponential backoff) and returns `status: "failed"` if all attempts fail.
- With `OPENCODE_AUTO_SERVE=false`, it never spawns implicitly: it reuses an already-running daemon for the same directory or **fails fast** with an actionable error. Start it explicitly with `opencode_server_control` `action="restart_daemon"`, or leave auto-serve enabled.
- **Long-running turns & keep-alive**: `setup.py` registers `"timeoutSeconds"` in `mcp_config.json` (default `3600`s; configurable via `--timeout-seconds`, including `-1` for no timeout) so Antigravity's default 3-minute MCP tool-call limit does not cut off long turns; `limits.wall_clock_s` defaults to `1200`s (20 min; ceiling `7200`s), `limits.max_output_chars` defaults to `10000` (ceiling `20000`), and `verification.timeout_s` defaults to `300`s (5 min). `wall_clock_s` pauses indefinitely while waiting on interactive user prompts, and the turn runner emits periodic `notifications/progress` heartbeats (~every 30s) when SSE is quiet.
- **Soft-deadline wrap-up**: near the end of `wall_clock_s` (at `min(80%, wall_clock_s - 90s)`, reserve capped at 25%; inactive below 60s) the server interrupts the worker and asks the same session for a text-only synthesis, so an over-scoped turn returns a partial report instead of nothing. The hard deadline still applies.

## OpenCode Interactive Prompts (`permission.asked` & `form.created`)

- When the connected Antigravity client advertises MCP Elicitation, OpenCode permission requests and forms are forwarded mid-call via MCP Elicitation (`elicit_form` / `elicit_url`) without interrupting the turn.
- If elicitation is unavailable (or a form uses unsupported conditional fields), `delegate_build` / `delegate_discover` returns `status: "needs_input"` (`isError: false`) with a `pending_interaction` object:
  1. Present the prompt or form fields to the user using `ask_question` (or plain chat).
  2. Call `opencode_reply_interaction` with `session_id`, `interaction_kind` (`"permission"` or `"form"`), `request_id`, and `decision` (`"once"`/`"always"`/`"reject"`) or `answer` (or `cancel=True`).
  3. The server submits the reply, resumes streaming the paused turn, and finishes the original Scope Guard, verification, and archival pipeline.

## Worktree Isolation (`isolation`)

- `delegate_build` supports `isolation="auto"` (default: shared tree for a lone build, transparently upgrades to a per-lane Git worktree when another build is active), `isolation="worktree"` (always isolated lane, optional `base_ref`/`worktree_id`), and `isolation="shared"` (fails fast with `status: "lease_conflict"` on overlapping file leases).
- Manage lanes with `opencode_worktree_control` (`list`, `diff`, `merge`, `cleanup`; merge strategies `merge`/`squash`/`cherry-pick`).

## Background Swarm (`delegate_spawn` / `delegate_status` / `delegate_await` / `delegate_abort`)

1. **`delegate_spawn`**: launches a background worker (`mode="build"` or `"discover"`, optional `name`, `parent_session_id`) and returns its `WorkerInfo` (`worker_id`, `state="queued"|"running"`, `isolation`, `worktree_id`, ...). Build workers default to `isolation="worktree"`; pass `isolation="auto"` or `"shared"` to opt out. Discover workers reject `isolation`, `base_ref`, and `worktree_id`. Excess spawns beyond `DELEGATION_MAX_CONCURRENT_WORKERS` (default `8`) queue in `state="queued"`.
2. **`parent_session_id`**: when the parent session runs in the same working tree as the new worker, the server links it via OpenCode `parentID` (`parent_linked=true`); for cross-tree parents `parentID` is omitted (`parent_linked=false` with `parent_link_note`) because OpenCode relocates children to the parent's directory.
3. **`delegate_status`**: non-blocking snapshot of all/filtered workers (`state`, `session_id`, `directory`, `latest_breadcrumb`, `elapsed_s`, `pending_interaction`, `result`).
4. **`delegate_await`**: blocks until `mode="any"` or `mode="all"` (default) is satisfied, or `timeout_s` (default `600`) elapses, with ~30s progress heartbeats. Any worker entering `needs_input` satisfies the wait immediately in both modes.
5. **`needs_input` for workers**: call `opencode_reply_interaction` with the worker session's `session_id`; `wait=false` (default) returns immediately after submitting the reply (`worker_state="running"`) and `wait=true` blocks until the worker finishes or pauses again. Paused workers keep their lease and daemon paused ref without blocking sibling workers.
6. **`delegate_abort`**: cancels a worker, aborts its OpenCode session, and releases its lease/daemon references (`aborted=false` if already finished). Disabling the delegator (`opencode_server_control(action="disable")`) aborts all active/paused workers reversibly; re-enabling allows spawning again.

## Escalation & Cost Discipline

- **On `scope_violation`, `verification_failed`, `timeout`, or `failed`**: **STOP** automated retries. Present the structured JSON result and `artifact_path` (`.agents/opencode/sessions/<session_id>.md` or `.agents/discovery/...`) to the user so they can inspect the working tree and decide next steps. Never silently revert or rewrite worker edits. (`verification_failed` with `telemetry.wrapup: true` means verification failed after a soft-deadline wrap-up; the same STOP rule applies.)
- **On `partial`** (soft-deadline wrap-up; verification passed for builds): do not resend the same order. Continue the remaining `## Not checked` / `## Suggested next turn` items in a **fresh** session with a handoff digest, splitting further if needed.
- **Check `telemetry`** in each response: `recommend_fresh_session` drives session reuse (see above); a high `verification_elapsed_s` means you should pick a narrower `verification.command`; `worker_elapsed_s` near `wall_clock_s` means the next order should be smaller.
