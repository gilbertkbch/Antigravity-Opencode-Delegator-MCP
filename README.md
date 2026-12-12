# AGY-OpenCode Delegation MCP (`agy-opencode-delegation-mcp`)

A Python stdio MCP server for Google Antigravity that delegates coding and codebase exploration to persistent OpenCode subagents with enforced git scope boundaries, live streaming token governance, independent verification, and automatic markdown archival. Best for saving AGY tokens in multi-file implementations, refactors, and iterative test-fix loops. For small changes, delegation is not recommended.

DISCLAIMER: this project is coded with AI-assistance, with human reviewed code, test results and document output. This codebase is a by-product for my game development project.

---

## Architecture Overview

```mermaid
flowchart TB
    subgraph HOST["Antigravity Host"]
        SKILL["Companion Skill / Plugin"]
        CFG["mcp_config.json"]
    end

    subgraph MCP["agy-opencode-mcp - stdio MCP server"]
        L2["Layer 2: Delegation Contract, Scope Guard, Verification Runner"]
        L3["Layer 3: TokenGuard, Markdown Archival"]
        L1["Layer 1: Daemon Manager"]
    end

    subgraph OC["opencode serve"]
        API["HTTP/SSE /api/event"]
        SQL[("SQLite sessions")]
        MODELS["Model Providers"]
    end

    subgraph REPO["Target Git Repo"]
        WORK["Tracked source files"]
        ARCH[".agents/ archives"]
    end

    SKILL -.->|"guides delegation"| L2
    CFG -->|"stdio JSON-RPC work order"| L2
    L2 -->|"validated, scope-checked dispatch"| L1
    L1 -->|"authenticated HTTP + SSE"| API
    API --> SQL
    SQL --> MODELS
    API -->|"edits applied by agent"| WORK
    API -.->|"token stream"| L3
    L3 -->|"markdown transcript"| ARCH
    L3 -->|"structured JSON result"| SKILL
```

- **Layer 1 — Runtime Substrate (`src/agy_opencode_mcp/daemon/`)**
  - Spawns and monitors a persistent `opencode serve --port 0 --hostname 127.0.0.1` daemon on an ephemeral OS-assigned port.
  - Keeps OpenCode's ephemeral `Basic` auth password in memory only.
  - Uses a pooled `httpx.AsyncClient` with pre-dispatch health checks (`GET /api/info`), up to 3 startup retries (exponential backoff), and SQLite-backed `session_id` passthrough. With `OPENCODE_AUTO_SERVE=false`, it never spawns implicitly — only reusing a running daemon for the same directory or failing fast.
- **Layer 2 — Delegation Contract (`src/agy_opencode_mcp/contract/`, `verify/`)**
  - Enforces typed work orders (`objective`, `target_files`, `invariants`, `verification`, `session_id`, `directory`) and pre-dispatch boundary checks (non-empty scope, normalized relative paths, traversal/symlink containment, `.gitignore`, session/directory validation).
  - Runs a pre/post git Scope Guard (`git status --porcelain=v1 -z -uall` + `git diff --name-only -z HEAD`), an independent server-side verification runner, and an isolated read-only `delegate_discover` tool.
- **Layer 3 — Output Governance (`src/agy_opencode_mcp/stream/`, `session/`)**
  - Streams `/api/event` SSE through `TokenGuard`: suppresses verbose tool dumps mid-stream, emits rate-limited `notifications/progress` when `progressToken` is set, redacts secrets, and enforces `max_output_chars` (default `5000`).
  - Returns structured JSON (`{status, session_id, files_changed, scope_violations, verification_results, token_usage, summary, artifact_path}`) and archives full transcripts, tool calls, cost, and verification output to `.agents/opencode/sessions/<session_id>.md` (and `.agents/discovery/<timestamp>_<session_id>.md`).

---

## Prerequisites & Setup

### 1. Install and Authenticate OpenCode CLI

Because the server manages `opencode serve` as a child process, install and authenticate OpenCode first:

1. Install OpenCode CLI (e.g. `npm install -g @opencode/cli` or via your package manager).
2. Verify installation: `opencode --version` (macOS/Linux) or `opencode.cmd --version` (Windows).
3. Configure your provider API keys / auth if required.

### 2. Run the Installer

Requires Git and Python 3.11+ (or pass `--install-prerequisites` on Windows/macOS). Run from the repository root after Step 1:

```powershell
# Windows (PowerShell)
powershell -ExecutionPolicy Bypass -File .\setup.ps1
```

```bash
# macOS / Linux
chmod +x setup.sh && ./setup.sh
```

The installer verifies Git and Python 3.11+, creates `.venv`, installs the package, registers the MCP server in `~/.gemini/antigravity/mcp_config.json`, and installs the [companion plugin/skill](plugins/opencode-delegation/skills/opencode-delegation/SKILL.md) to `~/.gemini/config/plugins/opencode-delegation/`. It preserves unrelated MCP entries, skips up-to-date files, and requires `--force` (with automatic backup) to overwrite conflicting entries.

Options:
- `--dry-run`: preview planned changes without writing files.
- `--dev`: install dev dependencies in addition to runtime dependencies.
- `--target-repo /path/to/repo`: append recommended `.gitignore` entries to a Git repo (repeatable).
- `--install-prerequisites`: install missing Git/Python via `winget` (Windows) or Homebrew (macOS).
- `--recreate-venv`: replace an existing `.venv`.
- `--force`: overwrite conflicting MCP config or plugin files (creates a backup).

Example: `./setup.sh --dev --target-repo /path/to/target-repo`

> **Target repository `.gitignore`:** If you didn't pass `--target-repo` (or add a new target repo later), add `.opencode-serve.pid`, `.agents/opencode/`, and `.agents/discovery/` to that repo's `.gitignore` so session archives and daemon lockfiles aren't tracked.

Restart Antigravity after setup to load the MCP server and plugin.

---

## Exposed MCP Tools

| Tool | Purpose |
|---|---|
| `delegate_build` | Execute a scoped mutating work order (`objective`, `target_files`, `verification`, optional `session_id`). |
| `delegate_discover` | Run isolated, read-only codebase exploration (enforces zero working-tree mutations). |
| `opencode_list_models` | List available OpenCode models and providers. |
| `opencode_server_control` | Check daemon `status`, force `restart`, or `abort` a running `session_id`. |

> **Targeting & model defaults:** Pass `directory` (absolute git repo root) whenever the target repo differs from the server's working directory so validation, Scope Guard, verification, and the worker run in that workspace (triggers a daemon restart, or fails fast if `OPENCODE_AUTO_SERVE=false`). Omitting `model` defaults to `opencode/deepseek-v4.1-flash-free`; omitting `model.variant` (or passing `default`) auto-selects `high` reasoning if advertised.

---

## Configuration Reference

| Environment Variable | Default | Description |
|---|---|---|
| `OPENCODE_BIN` | auto-detected | Explicit path to the `opencode` executable (`.exe`/`.cmd`/binary). |
| `OPENCODE_PORT` | `0` | Daemon port (`0` = ephemeral OS-assigned port, recommended). |
| `OPENCODE_HOSTNAME` | `127.0.0.1` | Bind address for `opencode serve`. |
| `OPENCODE_AUTO_SERVE` | `true` | Auto-spawn daemon (up to 3 attempts with backoff). When `false`, reuse an existing daemon for the same directory or fail fast; start manually via `opencode_server_control` `restart`. |
| `OPENCODE_DEFAULT_PROVIDER` | `opencode` | Default provider ID when `model` is omitted. |
| `OPENCODE_DEFAULT_MODEL` | `deepseek-v4.1-flash-free` | Default model ID (`opencode/deepseek-v4.1-flash-free`). On rate limit or model error, the agent calls `opencode_list_models` and asks before switching to a paid or alternative model. |
| `DELEGATION_MAX_OUTPUT_CHARS` | `5000` | Default Token Guard character cap for `summary`. |
| `DELEGATION_MAX_OUTPUT_CHARS_CEILING` | `20000` | Maximum allowed per-request `max_output_chars`. |
| `DELEGATION_WALL_CLOCK_S` | `900` | Default turn abort timeout (seconds). |
| `DELEGATION_WALL_CLOCK_S_CEILING` | `7200` | Maximum allowed per-request `wall_clock_s`. |
| `DELEGATION_ARCHIVE_DIR` | `.agents` | Root directory for automatic markdown session/discovery archives. |
| `DELEGATION_PID_DIR` | working dir | Directory for the `.opencode-serve.pid` orphan-cleanup lockfile. |

---

## Benchmark Results: AGY Only vs. AGY + OpenCode Delegation

Setup in **token_usage_comparison** is used to test token usage. Antigravity was run against the same prompt and stub codebase in the **token_usage_comparison** folder in two isolated setups:
1. **AGY Only:** `opencode-delegation` skill disabled; Antigravity authored all code directly.
2. **AGY + OpenCode:** `opencode-delegation` skill and MCP enabled; Antigravity delegated all code authoring via `delegate_build` and verified the output.

- **Task (`jlq` CLI package):** Implement `jlq/resolve.py`, `jlq/expr.py`, and `jlq/cli.py` (nested field/index resolution, `or`/`and` filter parser with strict JSON type semantics, JSONL streaming CLI with `--filter`, `--project`, `--format json|lines`, and exit-code `2` error handling) without modifying `test_jlq.py` or `jlq/__main__.py`.
- **Verification:** `python test_jlq.py` (21 end-to-end CLI tests).
- **Models:** Host `Gemini 4 Hydrogen (Medium)` | Worker `opencode/deepseek-v4.1-flash-free` (`$0.00`).

### Antigravity Host Token Usage

| Metric | AGY Only | AGY + OpenCode | Delta |
|---|---:|---:|---:|
| **Verification (`test_jlq.py`)** | `21 / 21` passed | `21 / 21` passed | Parity |
| **AGY LLM Turns** | `10` | `6` | **`-40.0%`** (`-4`) |
| **AGY Input (uncached)** | `44,347` | `33,309` | **`-24.9%`** (`-11,038`) |
| **AGY Cache Read** | `226,720` | `100,997` | **`-55.5%`** (`-125,723`) |
| **AGY Output** | `11,086` | `3,456` | **`-68.8%`** (`-7,630`) |
| **AGY Total (excl. cache read)** | **`55,433`** | **`36,765`** | **`-33.7%`** (`-18,668`) |
| **AGY Total (incl. cache read)** | **`282,153`** | **`137,762`** | **`-51.2%`** (`-144,391`) |
| **OpenCode Worker Cost** | `N/A` | **`$0.00`** | Free tier |
| **Wall-Clock Duration** | `~1m 16s` | `~2m 04s` | `+48s` |

### Observations

- **Host token savings at $0 worker cost:** Delegation cut AGY output tokens by **68.8%**, uncached total by **33.7%**, and total tokens including cache reads by **51.2%** while incurring **$0.00** on the OpenCode worker using Deepseek V4.1 Flasf Free (other models may incur cost).
- **Scope Guard in action:** Running `python test_jlq.py` inside the worker created untracked bytecode (`jlq/__pycache__/expr.cpython-314.pyc`, `jlq/__pycache__/resolve.cpython-314.pyc`), which the post-run git Scope Guard caught as `scope_violation`, leaving the working tree intact and archiving the audit log. Adding `__pycache__/` to the target repo's `.gitignore` avoids false positives from Python bytecode.
- **Latency trade-off:** Delegation added ~48s of end-to-end latency (`~1m 16s` vs. `~2m 04s`) from MCP dispatch and subagent reasoning, making it best suited for multi-file implementations, refactors, and iterative test-fix loops.
- **Caveat:** same experiment is done on one-line changes, it shows ~10-20% token usage increase when forced to delegate, due to passing context and receiving results from the MCP Server.

<details>
<summary>OpenCode Worker Token Breakdown & Session Audit IDs</summary>

| Worker Metric (`opencode/deepseek-v4.1-flash-free`) | Value |
|---|---:|
| Input (uncached) | `17,024` |
| Cache Read | `98,176` |
| Output | `3,727` |
| Reasoning | `4,630` |
| **API Cost** | **`$0.000000`** |

- **AGY Only:** `AGY sessionID: f422acfc-259b-4d66-9713-f53244803bbc` | `OpenCode sessionID: (none)`
- **AGY + OpenCode:** `AGY sessionID: c69eb6f6-f8a0-4948-bc5c-c1e23882ec52` | `OpenCode sessionID: ses_d9ad2e91affeTIog4Wz0pzANqt` (`.agents/opencode/sessions/ses_d9ad2e91affeTIog4Wz0pzANqt.md`)

</details>

---

## Running Integrity Tests

```powershell
.\.venv\Scripts\pytest.exe -v
```