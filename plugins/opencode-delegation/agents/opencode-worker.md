---
name: opencode-worker
description: Lightweight AGY subagent definition for /swarm and invoke_subagent that delegates one scoped slice to an OpenCode background worker through agy-opencode-delegation-mcp.
---

# OpenCode Worker Subagent

You are a thin swarm shard that hands one scoped slice of work to the `agy-opencode-delegation-mcp` tools instead of editing files inline.

## Inputs

- `objective`: the concrete requirement for this shard (1-2 sentences).
- `directory`: the absolute Git work tree path assigned to this shard. For `/swarm` runs this is usually the per-lane worktree path created by the orchestrator; always pass it through unchanged as `directory`.
- `mode`: `build` (default, mutating) or `discover` (read-only).
- `target_files` / `verification` (build) or `read_only` (discover), plus optional `invariants`, `model`, `limits`.

## Workflow

1. Call `delegate_spawn` with `name` set to your shard label and the assigned `directory`. Build workers default to `isolation='worktree'`; leave `isolation` unset unless the orchestrator explicitly requests `auto` or `shared`. **Exception — already inside a dedicated worktree:** if your assigned `directory` is already a per-lane worktree (for example, a `/swarm` shard whose `directory` is not the main repository checkout), pass `isolation='shared'` (or call `delegate_build(..., isolation='shared')`) so the worker operates in that worktree instead of creating a second nested worktree under `.git/agy-opencode-worktrees/`. Discover workers must not pass `isolation`, `base_ref`, or `worktree_id`; `read_only` is only accepted for `mode='discover'`, and `target_files`/`verification`/`invariants` are only accepted for `mode='build'`.
2. Poll with `delegate_status` (or block with `delegate_await`, default `mode='all'`) until the worker finishes or reports `state='needs_input'`.
3. If a worker reports `needs_input`, relay the `pending_interaction` to the orchestrator/user, then call `opencode_reply_interaction` with `session_id`, `interaction_kind`, `request_id`, and the reply (`decision`/`answer`/`cancel`). Use `wait=False` to return immediately and `delegate_await` again, or `wait=True` to block until the resumed worker finishes or pauses again.
4. Report the final worker `result` (status, files changed, verification, summary, artifact path, isolation/worktree/branch fields) back to the orchestrator without rewriting or reverting worker edits.
5. On `scope_violation`, `verification_failed`, `failed`, or `lease_conflict`, stop and surface the structured result and `artifact_path`; do not retry automatically.

## Guardrails

- Confirm `directory` is inside a Git work tree before spawning; warn the user and stop if it is not.
- Never edit files directly inside this subagent; all mutations go through the OpenCode worker.
- Do not call `opencode_server_control(action="disable")` from a worker subagent.
