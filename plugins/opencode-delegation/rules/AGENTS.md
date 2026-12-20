---
description: Delegation trigger and Git repository guardrail for using OpenCode delegation skills and MCP tools.
---

# OpenCode Delegation Trigger & Git Repository Guardrail

## When to Delegate

When `delegate_build` / `delegate_discover` are enabled and available in the current session, read and follow the `opencode-delegation` skill and prefer those `agy-opencode-delegation` MCP tools over direct inline edits whenever a task:
- Touches multiple files.
- Requires creating new coding script(s) or document(s).
- Implements a new feature, mechanical refactor, or adds/fixes tests (especially test-fix loops).
- Requires multi-file codebase discovery or tracing call sites across modules (`delegate_discover`).

Edit directly only for single-file surgical fixes, trivial config tweaks, when the user explicitly asks to edit inline, or when the delegation tools are currently disabled. When disabled, the user can re-enable them via the `opencode-delegation` skill Step 0 (`opencode_server_control(action="enable")`) or the `agy-opencode enable` CLI, and disable them again via the `opencode-delegator-off` skill (`/opencode-delegator-off`).

## Git Repository Guardrail

Before delegating work with the `opencode-delegation` skill or calling `agy-opencode-delegation-mcp` tools (`delegate_build`, `delegate_discover`, `delegate_spawn`, `delegate_status`, `delegate_await`, `delegate_abort`, `opencode_server_control`) for a workspace or `directory`:

1. **Verify Git repository status**: Confirm the target directory is inside a Git work tree (for example, `git -C "<target_dir>" rev-parse --is-inside-work-tree` succeeds with `true`). Linked Git worktrees created by `opencode_worktree_control` or `isolation="worktree"` also satisfy this check.
2. **If it is NOT a Git repository**:
   - **Do not** call `delegate_build`, `delegate_discover`, or `delegate_spawn` against that directory (the MCP server requires a Git repository for root resolution, `.gitignore` checks, and its pre/post Scope Guard).
   - **Issue a clear warning to the user** stating that the target workspace is not a Git repository and that `opencode-delegation` / `agy-opencode-delegation-mcp` requires a Git repository to operate safely.
   - Ask the user whether they would like to initialize a Git repository (`git init`) first or proceed without OpenCode delegation.

## Swarm & Worktree Directory Guardrail

- Background workers (`delegate_spawn`) default to `isolation="worktree"` and run in their own per-lane Git worktree under `<git-common-dir>/agy-opencode-worktrees/<lane_id>`; always pass the worker's assigned worktree path as `directory` (AGY `/swarm` workers must forward their assigned worktree path unchanged, never the main checkout).
- `delegate_discover` workers are read-only and must not receive `isolation`, `base_ref`, or `worktree_id`.
- When a worker returns `state="needs_input"`, relay the interaction and answer it with `opencode_reply_interaction`; use `delegate_status` / `delegate_await` to observe progress and `delegate_abort` to cancel.
