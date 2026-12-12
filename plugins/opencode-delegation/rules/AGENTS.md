---
description: Guardrail requiring target workspaces to be Git repositories before using OpenCode delegation skills or tools.
---

# OpenCode Delegation Git Repository Guardrail

Before delegating work with the `opencode-delegation` skill or calling `agy-opencode-delegation-mcp` tools (`delegate_build`, `delegate_discover`, `opencode_server_control`) for a workspace or `directory`:

1. **Verify Git repository status**: Confirm the target directory is inside a Git work tree (for example, `git -C "<target_dir>" rev-parse --is-inside-work-tree` succeeds with `true`).
2. **If it is NOT a Git repository**:
   - **Do not** call `delegate_build` or `delegate_discover` against that directory (the MCP server requires a Git repository for root resolution, `.gitignore` checks, and its pre/post Scope Guard).
   - **Issue a clear warning to the user** stating that the target workspace is not a Git repository and that `opencode-delegation` / `agy-opencode-delegation-mcp` requires a Git repository to operate safely.
   - Ask the user whether they would like to initialize a Git repository (`git init`) first or proceed without OpenCode delegation.
