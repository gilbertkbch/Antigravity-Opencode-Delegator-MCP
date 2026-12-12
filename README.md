# AGY-OpenCode Delegation MCP (`agy-opencode-delegation-mcp`)

A Python stdio MCP server for Google Antigravity that delegates coding and codebase exploration to persistent OpenCode subagents with enforced git scope boundaries, live streaming token governance, independent verification, and automatic markdown archival.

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
  - Spawns and monitors a persistent `opencode serve --port 0 --hostname 127.0.0.1` daemon with ephemeral OS-assigned port.
  - Captures OpenCode's ephemeral local password in memory only (`Basic` auth) — never logged, persisted to disk, or mixed with Antigravity/Google OAuth credentials.
  - Pooled `httpx.AsyncClient` with pre-dispatch health checks (`GET /api/info`), automatic startup with up to 3 attempts (exponential backoff), and native `session_id` passthrough backed by OpenCode's SQLite session store. With `OPENCODE_AUTO_SERVE=false`, the server never spawns implicitly: it reuses an already-running daemon for the same directory or fails fast with an actionable error.
- **Layer 2 — Delegation Contract (`src/agy_opencode_mcp/contract/`, `verify/`)**
  - Typed work-order parameters (`objective`, `target_files`, `invariants`, `verification`, `session_id`, `directory`).
  - Pre-dispatch boundary validation (non-empty scope, relative normalized paths, traversal/symlink containment, `.gitignore` checks, session/directory validation).
  - Pre/post git-tree Scope Guard (`git status --porcelain=v1 -z -uall` + `git diff --name-only -z HEAD`).
  - Independent server-side verification runner and isolated read-only `delegate_discover` tool.
- **Layer 3 — Output Governance (`src/agy_opencode_mcp/stream/`, `session/`)**
  - Real-time streaming `TokenGuard` over OpenCode's `/api/event` SSE stream: suppresses verbose tool dumps mid-stream, emits rate-limited `notifications/progress` when `progressToken` is provided, redacts secrets, and enforces a hard `max_output_chars` cap (default `5000`).
  - Returns structured JSON: `{status, session_id, files_changed, scope_violations, verification_results, token_usage, summary, artifact_path}`.
  - Automatically archives full transcripts, tool calls, cost, and verification output to `.agents/opencode/sessions/<session_id>.md` (and `.agents/discovery/<timestamp>_<session_id>.md`).

---

## Prerequisites & Required Setup

Complete the following steps before registering and using the server in Antigravity:

### 1. Install and Authenticate OpenCode CLI

The MCP server manages `opencode serve` as a child process, so `opencode` must be installed and configured with at least one model provider:

1. Install OpenCode CLI (e.g. `npm install -g @opencode/cli` or via your package manager).
2. Verify it runs:
   - **macOS / Linux:** `opencode --version`
   - **Windows:** `opencode.cmd --version`
3. Configure your OpenCode provider API keys / auth if necessary.

### Quick Setup (Automates Steps 2–6)

Run the installer from the repository root after completing the OpenCode setup above.

**Windows (PowerShell):**
```powershell
powershell -ExecutionPolicy Bypass -File .\setup.ps1
```

**macOS:**
```bash
chmod +x setup.sh
./setup.sh
```

The installer checks Git and Python 3.11+, creates `.venv`, installs the package, registers the MCP server, and installs the companion plugin. It preserves other MCP server entries and skips configuration or plugin writes when they are already current. Existing conflicting entries require `--force`, which creates a backup before replacement.

Useful options:

- `--dry-run`: print the planned operations without changing setup files.
- `--dev`: install development dependencies instead of only runtime dependencies.
- `--target-repo /path/to/repo`: add the step 6 `.gitignore` entries to an explicitly selected Git repository; repeat the option for multiple repositories.
- `--install-prerequisites`: allow missing Git/Python to be installed with `winget` on Windows or Homebrew on macOS.
- `--recreate-venv`: explicitly replace an incompatible or unwanted repository `.venv`.

For example:
```bash
./setup.sh --dev --target-repo /path/to/target-repo
```

The installer does not authenticate OpenCode or restart Antigravity. Restart Antigravity after setup so it loads the new MCP registration and plugin. To perform the operations yourself, follow the manual steps below.

### 2. Install Git and Python >= 3.11

- **`git`** must be installed and available on `PATH`. Target workspaces passed to `delegate_build` / `delegate_discover` must be git repositories.
- **Python 3.11+** is required.

### 3. Install the Python Package

```powershell
# From the repository root
python -m venv .venv

# Windows
.\.venv\Scripts\pip.exe install -e ".[dev]"

# macOS / Linux
.venv/bin/pip install -e ".[dev]"
```

This installs the `agy-opencode-mcp` console entrypoint inside `.venv`.

### 4. Register the MCP Server in Antigravity

#### Install as a global MCP connection (Recommended)
Add an entry to your Antigravity MCP configuration file (`~/.gemini/antigravity/mcp_config.json`, or on Windows `%USERPROFILE%\.gemini\antigravity\mcp_config.json`):

**Windows example:**
```json
{
  "mcpServers": {
    "agy-opencode-delegation": {
      "command": "\\path\\to\\AGY-Opencode-Delegator-MCP\\.venv\\Scripts\\agy-opencode-mcp.exe",
      "args": [],
      "env": {
        "OPENCODE_PORT": "0",
        "OPENCODE_AUTO_SERVE": "true",
        "DELEGATION_MAX_OUTPUT_CHARS": "5000",
        "DELEGATION_WALL_CLOCK_S": "900"
      }
    }
  }
}
```

**macOS / Linux example:**
```json
{
  "mcpServers": {
    "agy-opencode-delegation": {
      "command": "/path/to/AGY-Opencode-TokenSaver-MCP/.venv/bin/agy-opencode-mcp",
      "args": [],
      "env": {
        "OPENCODE_PORT": "0",
        "OPENCODE_AUTO_SERVE": "true"
      }
    }
  }
}
```

### 5. Install the Companion Plugin or Skill

The server enforces scope and token caps mechanically, while the companion skill ([plugins/opencode-delegation/skills/opencode-delegation/SKILL.md](plugins/opencode-delegation/skills/opencode-delegation/SKILL.md)) teaches the host agent *when* to delegate, *how* to write minimal `target_files`, *how* to ask before falling back from the free default model, and *when* to halt on errors.

#### Install as an Antigravity Plugin

Copy [plugins/opencode-delegation/](plugins/opencode-delegation/) (`plugin.json` + bundled skill) into the locations below:

- **Global:** To `~/.gemini/config/plugins/opencode-delegation/` (Windows: `%USERPROFILE%\.gemini\config\plugins\opencode-delegation\`)

### 6. Recommended `.gitignore` Entries in Target Repositories

If you do not want session audit logs or daemon PID lockfiles committed to target repositories, add these lines to the target project's `.gitignore`:

```gitignore
.opencode-serve.pid
.agents/opencode/
.agents/discovery/
```

---

## Exposed MCP Tools

| Tool | Purpose |
|---|---|
| `delegate_build` | Execute a scoped mutating work order (`objective`, `target_files`, `verification`, optional `session_id` to continue). |
| `delegate_discover` | Run isolated, read-only codebase exploration (enforces zero working-tree mutations). |
| `opencode_list_models` | List available OpenCode models and providers. |
| `opencode_server_control` | Check daemon `status`, force `restart`, or `abort` a running `session_id`. |

> **Targeting and model selection:** Pass `directory` (absolute git repo root) whenever the target repository differs from the MCP server's working directory so validation, the Scope Guard, verification, and the worker session all run in that workspace (the daemon restarts on a directory change, or fails fast when `OPENCODE_AUTO_SERVE=false`). Omit `model` to use the default `opencode/deepseek-v4.1-flash-free`; when `model.variant` is omitted or `default`, the server automatically selects the model's `high` reasoning variant if advertised, otherwise the model default.

---

## Configuration Reference

| Environment Variable | Default | Description |
|---|---|---|
| `OPENCODE_BIN` | auto-detected | Explicit path to the `opencode` executable (`.exe`/`.cmd`/binary). |
| `OPENCODE_PORT` | `0` | Daemon port (`0` = OS-assigned ephemeral port, recommended). |
| `OPENCODE_HOSTNAME` | `127.0.0.1` | Bind address for `opencode serve`. |
| `OPENCODE_AUTO_SERVE` | `true` | Auto-spawn the daemon (up to 3 startup attempts with backoff). When `false`, never spawn implicitly: reuse only an already-running daemon for the same directory or fail fast; start explicitly via `opencode_server_control` `restart`. |
| `OPENCODE_DEFAULT_PROVIDER` | `opencode` | Default provider ID when `model` is omitted. |
| `OPENCODE_DEFAULT_MODEL` | `deepseek-v4.1-flash-free` | Default model ID when `model` is omitted (`opencode/deepseek-v4.1-flash-free`). On rate limit or model error, the agent calls `opencode_list_models` and asks whether to switch to the paid DeepSeek Flash or another OpenCode model. |
| `DELEGATION_MAX_OUTPUT_CHARS` | `5000` | Default Token Guard character cap for `summary`. |
| `DELEGATION_MAX_OUTPUT_CHARS_CEILING` | `20000` | Maximum allowed per-request `max_output_chars`. |
| `DELEGATION_WALL_CLOCK_S` | `900` | Default turn abort timeout in seconds. |
| `DELEGATION_WALL_CLOCK_S_CEILING` | `7200` | Maximum allowed per-request `wall_clock_s`. |
| `DELEGATION_ARCHIVE_DIR` | `.agents` | Root directory for automatic markdown session/discovery archives. |
| `DELEGATION_PID_DIR` | working dir | Directory for `.opencode-serve.pid` orphan-cleanup lockfile. |

---

## Running Tests

```powershell
.\.venv\Scripts\pytest.exe -v
```
