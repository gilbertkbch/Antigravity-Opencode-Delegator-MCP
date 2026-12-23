<div align="center">

<h1>AGY-OpenCode Delegation MCP</h1>
<h2>AGY commands: /opencode-delegate &bull; /opencode-delegator-off</h2>

<h3><em>Cut Antigravity Tokens Usage by Delegating to Opencode Executor</em></h3>
<h3><em>Added Executor Scope &amp; Token Governance</em></h3>

<p>
  <img src="https://img.shields.io/badge/HOST-GOOGLE%20ANTIGRAVITY-8E24AA?style=for-the-badge" alt="Host: Google Antigravity" />
  <img src="https://img.shields.io/badge/EXECUTOR-DEEPSEEK%20V4.1%20FLASH%20FREE-4E6EF2?style=for-the-badge" alt="Executor: Opencode" />
  <img src="https://img.shields.io/badge/GOVERNANCE-GIT%20SCOPE%20GUARD%20%E2%80%A2%20TOKEN%20GUARD-00C853?style=for-the-badge" alt="Governance: Git Scope Guard and Token Guard" />
  <br />
  <img src="https://img.shields.io/badge/PROTOCOL-MCP%20STDIO-0066CC?style=for-the-badge" alt="Protocol: https://py.sdk.modelcontextprotocol.io/" />
  <img src="https://img.shields.io/badge/PYTHON-3.11%2B-FFC107?style=for-the-badge" alt="Python 3.11+" />
</p>

</div>

<br />

| Built-in Scope Guard & Verification | Opencode Free Executor Tier | Autonomous Daemon & Archival |
| :---: | :---: | :---: |
| Enforces strict git `target_files` boundaries, read-only discovery, and automated test verification before returning | Defaults to `opencode/deepseek-v4.1-flash-free` [`$0.00` cost], cutting total AGY tokens usage | `opencode serve` on an ephemeral port with in-memory auth, streams via `TokenGuard`, and archives to `.agents/opencode` |

> **Note:** Not yet extensively tested on macOS/Linux, help in testing is appreciated.

---

## Benchmark Results: AGY Only vs. AGY + OpenCode Delegation

Setup in **token_usage_comparison** is used to test token usage. Antigravity was run against the same prompt and stub codebase in the **token_usage_comparison** folder in two isolated setups:
1. **AGY Only:** `opencode-delegation` skill disabled; Antigravity authored all code directly.
2. **AGY + OpenCode:** `opencode-delegation` skill and MCP enabled; Antigravity delegated all code authoring via `delegate_build` and verified the output.

- **Task (`jlq` CLI package):** Implement `jlq/resolve.py`, `jlq/expr.py`, and `jlq/cli.py` (nested field/index resolution, `or`/`and` filter parser with strict JSON type semantics, JSONL streaming CLI with `--filter`, `--project`, `--format json|lines`, and exit-code `2` error handling) without modifying `test_jlq.py` or `jlq/__main__.py`.
- **Verification:** `python test_jlq.py` (21 end-to-end CLI tests).
- **Models:** Host `Gemini 4 Hydrogen (Medium)` | Executor `opencode/deepseek-v4.1-flash-free`.

### Antigravity Host Token Usage

| Metric | AGY Only | AGY + OpenCode | Savings |
|---|---:|---:|---:|
| **Verification (`test_jlq.py`)** | `21 / 21` passed | `21 / 21` passed | - |
| **AGY LLM Turns** | `10` | `6` | **`-40.0%`** (`-4`) |
| **AGY Input (uncached)** | `44,347` | `33,309` | **`-24.9%`** (`-11,038`) |
| **AGY Cache Read** | `226,720` | `100,997` | **`-55.5%`** (`-125,723`) |
| **AGY Output** | `11,086` | `3,456` | **`-68.8%`** (`-7,630`) |
| **AGY Total (excl. cache read)** | `55,433` | `36,765` | **`-33.7%`** (`-18,668`) |
| **AGY Total (incl. cache read)** | `282,153` | `137,762` | **`-51.2%`** (`-144,391`) |
| **OpenCode Worker Cost** | `N/A` | **`$0.00`** | **Free** |
| **Wall-Clock Duration** | `~1m 16s` | `~2m 04s` | `+48s` |

- **Host token savings at $0 worker cost:** Delegation cut AGY output tokens by 68.8%, uncached total by 33.7%, and total tokens including cache reads by 51.2% while incurring $0.00 on the OpenCode worker using Deepseek V4.1 Flash Free (other models may incur cost).
- **Latency trade-off:** Delegation added ~48s of end-to-end latency (`~1m 16s` vs. `~2m 04s`) from MCP dispatch and subagent reasoning, making it best suited for multi-file implementations, refactors, and iterative test-fix loops.
- **Caveat:** same experiment is done on one-line changes, it shows ~10-20% token usage increase when forced to delegate, due to passing context and receiving results from the MCP Server.

<details>
<summary>OpenCode Worker Token Breakdown</summary>

| Worker Metric (`opencode/deepseek-v4.1-flash-free`) | Value |
|---|---:|
| Input (uncached) | `17,024` |
| Cache Read | `98,176` |
| Output | `3,727` |
| Reasoning | `4,630` |
| **API Cost** | **`$0.000000`** |

</details>

## Architecture Overview

<details>
<summary>Architectural Diagram and Breakdown Details</summary>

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
        ARCH[".agents/opencode"]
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

- **Runtime Substrate (`src/agy_opencode_mcp/daemon/`)**
  - Spawns and monitors a persistent `opencode serve --port 0 --hostname 127.0.0.1` daemon on an ephemeral OS-assigned port.
  - Keeps OpenCode's ephemeral `Basic` auth password in memory only.
- **Output Governance (`src/agy_opencode_mcp/stream/`, `session/`)**
  - Streams `/api/event` SSE through `TokenGuard`: suppresses verbose tool dumps mid-stream, emits rate-limited `notifications/progress` when `progressToken` is set, forwards OpenCode `permission.asked` / `form.created` interactions to Antigravity (via MCP Elicitation or `needs_input` + `opencode_reply_interaction` pause/resume while pausing `wall_clock_s`), redacts secrets, and enforces `max_output_chars` (default `10000`).
  - Returns structured JSON (`{status, session_id, files_changed, scope_violations, verification_results, token_usage, telemetry, summary, artifact_path}`) and archives full transcripts, tool calls, cost, telemetry, and verification output to `.agents/opencode/sessions/<session_id>.md` (and `.agents/discovery/<timestamp>_<session_id>.md`).
  - Wraps worker prompts with static hygiene rules (harness-owned verification, read/edit batching, OS-aware shell syntax) and applies a time-gated soft-deadline wrap-up governor (`BudgetPolicy`) before `wall_clock_s` expires, returning `status: "partial"` (or `verification_failed` with `telemetry.wrapup: true`) instead of losing work to a hard timeout. `telemetry` reports `peak_context_tokens`, `session_turns`, `recommend_fresh_session`, `worker_elapsed_s`, `verification_elapsed_s`, and `wrapup`.

</details>

---

## Delegation Toggle & Slash Commands

- **`/opencode-delegation`** — the standalone skill at [`skills/opencode-delegation/SKILL.md`](skills/opencode-delegation/SKILL.md). Its Step 0 auto-enable is conditional: it only calls `opencode_server_control(action="enable")` (plus `agy plugin enable opencode-delegation` if the companion plugin is disabled) when the `delegate_build` / `delegate_discover` tools are missing/disabled or when the user explicitly asks to turn delegation on. When toggled on, it replies with the exact wording: `Opencode delegate has been successfully turned on.` It does not re-enable when the delegation tools are already enabled and available.
- **`/opencode-delegator-off`** — the companion plugin skill at [`plugins/opencode-delegation/skills/opencode-delegator-off/SKILL.md`](plugins/opencode-delegation/skills/opencode-delegator-off/SKILL.md). It calls `opencode_server_control(action="disable")`, disables the plugin with `agy plugin disable opencode-delegation` (or `agy-opencode disable`), and replies with `Opencode delegate has been successfully turned off.`

Equivalent CLI controls are available through both `agy-opencode` and `agy-opencode-mcp`:

```powershell
agy-opencode status [--json]    # show enabled state, state file, PID file, and PID liveness
agy-opencode enable             # persist enabled=true and run `agy plugin enable opencode-delegation`
agy-opencode disable            # persist enabled=false, clean up daemon PID, disable the plugin
agy-opencode-mcp status|enable|disable
```

The toggle is persisted in `~/.gemini/config/agy-opencode-state.json` (override with `DELEGATION_STATE_FILE`).

---

## Prerequisites & Setup

### 1. Install and Authenticate OpenCode CLI

Because the server manages `opencode serve` as a child process, install and authenticate OpenCode first:

1. Install OpenCode CLI (e.g. `npm install -g @opencode/cli` or via your package manager).
2. Verify installation: `opencode --version` (macOS/Linux) or `opencode.cmd --version` (Windows).
3. Configure your provider API keys / auth if required.

### 2. Initiate Git Repo in Your Working Directory

The MCP expects the working directory to be a git repo to be working correctly. If it is not git repo, unexpected behavior may occur and skills may be rendered unusable.

### 3. Run the Installer

Requires Git and Python 3.11+ (or pass `--install-prerequisites` on Windows/macOS). Run from the repository root after Step 1:

```powershell
# Windows (PowerShell)
powershell -ExecutionPolicy Bypass -File .\setup.ps1
```

```bash
# macOS / Linux
chmod +x setup.sh && ./setup.sh
```

The installer verifies Git and Python 3.11+, creates `.venv`, installs the package, registers the MCP server in `~/.gemini/config/mcp_config.json`, installs the companion plugin to `~/.gemini/config/plugins/opencode-delegation/` (`plugin.json`, `rules/AGENTS.md`, the `opencode-delegator-off` skill, and the `agents/opencode-worker.md` subagent definition), and installs the standalone [`opencode-delegation` skill](skills/opencode-delegation/SKILL.md) to `~/.gemini/config/skills/opencode-delegation/`. Requires `--force` (with automatic backup) to overwrite conflicting entries, and `--dry-run` reports planned changes without writing files. Hidden path overrides (`--config-path`, `--plugin-dir`, `--skill-dir`) are available for isolated installs and tests.

Options:
- `--dry-run`: preview planned changes without writing files.
- `--target-repo /path/to/repo`: append recommended `.gitignore` entries to a Git repo (repeatable).
- `--install-prerequisites`: install missing Git/Python via `winget` (Windows) or Homebrew (macOS).
- `--recreate-venv`: replace an existing `.venv`.
- `--timeout-seconds <seconds|-1>`: set Antigravity's MCP tool-call `timeoutSeconds` in `mcp_config.json` (default: `3600`; pass `-1` for no timeout).
- `--force`: overwrite conflicting MCP config, companion plugin, or standalone skill files (creates a backup).

Example: `./setup.sh --dev --target-repo /path/to/target-repo`

> **Target repository `.gitignore`:** If you didn't pass `--target-repo` (or add a new target repo later), add `.agents/opencode/` and `.agents/discovery/` to that repo's `.gitignore` so session archives aren't tracked. (`v0.4.0` no longer writes `.opencode-serve.pid`; managed worktrees, file leases, and archive locks live under the repository's `.git` directory and are never tracked. Legacy `.opencode-serve.pid` entries are still cleaned by `uninstall.py`.)

**Restart Antigravity after setup to load the MCP server, companion plugin, and standalone skill.**

> **Upgrading from `v0.3.0`:** `git pull` alone updates the Python package (editable install picks up the new modules), but the installed companion plugin (`~/.gemini/config/plugins/opencode-delegation/`, now including `agents/opencode-worker.md`) and standalone skill live outside the repo and must be refreshed by rerunning the installer with `--force` (for example `./setup.sh --force`; repeat any previous `--timeout-seconds` / `--target-repo` flags). `--force` backs up the replaced plugin/skill directories automatically. Restart Antigravity afterwards.

---

## Uninstalling

Reverse the installation from the repository root. Requires Git only when using `--target-repo`, and Python 3.11+.

```powershell
# Windows (PowerShell)
powershell -ExecutionPolicy Bypass -File .\uninstall.ps1
```

```bash
# macOS / Linux
chmod +x uninstall.sh && ./uninstall.sh
```

By default the uninstaller removes the MCP server registration from `~/.gemini/config/mcp_config.json` (reverting its `timeoutSeconds` setting as well), deletes the companion plugin at `~/.gemini/config/plugins/opencode-delegation/`, deletes the standalone skill at `~/.gemini/config/skills/opencode-delegation/`, deletes the persisted delegator state file at `~/.gemini/config/agy-opencode-state.json`, and deletes Antigravity's cached MCP schema directory at `~/.gemini/antigravity/mcp/agy-opencode-delegation/`. An existing MCP configuration is backed up before it is modified, and all other top-level keys and `mcpServers` entries are preserved. Owner manifests under `~/.gemini/run/agy-opencode/` are removed by the MCP server on clean shutdown; if the server exited uncleanly, run `agy-opencode disable` before uninstalling to reap stale manifests and their orphaned `opencode serve` daemons. Hidden overrides (`--config-path`, `--plugin-dir`, `--skill-dir`, `--state-file`, `--mcp-cache-dir`) are available for isolated uninstalls and tests.

Options:
- `--dry-run`: preview removals without writing files (no backups, deletions, or directory creation).
- `--target-repo /path/to/repo`: remove the recommended `.gitignore` entries added by setup (repeatable); unrelated entries and the file's existing CRLF/LF line endings are preserved.
- `--remove-venv`: also delete the repository `.venv` and `src/agy_opencode_delegation_mcp.egg-info` (only when explicitly passed).
- `--install-prerequisites`: allow the launcher to install a missing Python 3.11+ via `winget` (Windows) or Homebrew (macOS).

Example: `./uninstall.sh --target-repo /path/to/target-repo --remove-venv`

**Restart Antigravity after uninstalling to apply removal of the MCP server, companion plugin, and standalone skill.**

---

## Exposed MCP Tools

| Tool | Purpose |
|---|---|
| `delegate_build` | Execute a scoped mutating work order (`objective`, `target_files`, `verification`, optional `session_id`, `isolation` = `auto`/`worktree`/`shared`, `base_ref`, `worktree_id`). |
| `delegate_discover` | Run isolated, read-only codebase exploration (permission-enforced, asserts zero working-tree mutations). |
| `opencode_list_models` | List available OpenCode models and providers. |
| `opencode_server_control` | Check daemon `status` (targeted `daemon` + all pooled `daemons`), force `restart_daemon` (restarts the `opencode.exe` daemon, not the MCP server), `abort` a running `session_id`, or toggle delegation tools with `enable` / `disable` (`scope="session"` default or `"global"`). |
| `opencode_reply_interaction` | Submit a user's reply (or cancellation) to a pending OpenCode `permission` or `form` interaction surfaced via `status: "needs_input"` and resume the paused turn (synchronous turns or background workers; `wait=False` default, `wait=True` blocks until the worker finishes or pauses again). |
| `opencode_worktree_control` | `list`, `diff`, `merge` (`strategy="merge"\|"squash"\|"cherry-pick"`), or `cleanup` managed per-lane Git worktrees under `<git-common-dir>/agy-opencode-worktrees/`. |
| `delegate_spawn` | Launch a non-blocking background worker (`mode="build"\|"discover"`, build defaults to `isolation="worktree"`, optional `name`/`parent_session_id`) and return its `worker_id` immediately. |
| `delegate_status` | Non-blocking snapshot of swarm workers (`state`, `session_id`, `directory`, `isolation`, `latest_breadcrumb`, `elapsed_s`, `pending_interaction`, `result`). |
| `delegate_await` | Block until `mode="any"` or `mode="all"` (default) workers finish or any worker hits `needs_input` (~30s progress heartbeats, `timeout_s=600` default). |
| `delegate_abort` | Cancel a background worker by `worker_id`, abort its OpenCode session, and release its lease/daemon references. |

> **Targeting & model defaults:** Pass `directory` (absolute git repo root) whenever the target repo differs from the server's working directory. Omitting `model` defaults to `opencode/deepseek-v4.1-flash-free`; omitting `model.variant` (or passing `default`) defaults to `high` reasoning if advertised.

### Background Swarm & Shared SSE Hub (`v0.4.0`)

- Each `DaemonManager` owns one `SSEHub` that multiplexes a single `GET /api/event` stream across all sessions/turns for that repo, routing events strictly by `sessionID` (session-less events are handled centrally and never cross-contaminate guards). Hub subscribers do not open extra SSE sockets or increment `active_turns`. `SSEHub.connected_event` lets 2nd+ subscribers connect immediately, and turn streams consume the hub through `hub.subscription(...)` so unsubscribing (and idle hub shutdown) runs deterministically when a turn finishes.
- `delegate_spawn` runs workers concurrently up to `DELEGATION_MAX_CONCURRENT_WORKERS` (default `8`); extra workers queue in `state="queued"`. Paused (`needs_input`) workers keep their file lease and daemon paused reference without blocking sibling workers.
- `parent_session_id` maps to OpenCode `parentID` only when the parent shares the worker's working tree; cross-tree parents are omitted with a `parent_link_note` because OpenCode relocates children to the parent's directory.
- Disabling delegation aborts all active/paused workers (`abort_all`) before draining and stopping daemons; re-enabling allows spawning again. Full shutdown (`shutdown`) runs only on MCP lifespan teardown.

---

## Configuration Reference


| Environment Variable | Default | Description |
|---|---|---|
| `OPENCODE_BIN` | auto-detected | Explicit path to the `opencode` executable (`.exe`/`.cmd`/binary). |
| `OPENCODE_PORT` | `0` | Daemon port (`0` = ephemeral OS-assigned port, recommended). |
| `OPENCODE_HOSTNAME` | `127.0.0.1` | Bind address for `opencode serve`. |
| `OPENCODE_AUTO_SERVE` | `true` | Auto-spawn daemon (up to 3 attempts with backoff). When `false`, reuse an existing daemon for the same directory or fail fast; start manually via `opencode_server_control` `restart_daemon`. |
| `OPENCODE_DEFAULT_PROVIDER` | `opencode` | Default provider ID when `model` is omitted. |
| `OPENCODE_DEFAULT_MODEL` | `deepseek-v4.1-flash-free` | Default model ID (`opencode/deepseek-v4.1-flash-free`). On rate limit or model error, the agent calls `opencode_list_models` and asks before switching to a paid or alternative model. |
| `DELEGATION_STATE_FILE` | `~/.gemini/config/agy-opencode-state.json` | Path to the persisted delegator toggle state file (`{"enabled": true\|false}`). Aliases `DELEGATION_DELEGATOR_STATE_FILE` and `OPENCODE_DELEGATOR_STATE_FILE` are also accepted; `DELEGATION_STATE_FILE` takes precedence. |
| `DELEGATION_MAX_OUTPUT_CHARS` | `10000` | Default Token Guard character cap for `summary`. |
| `DELEGATION_MAX_OUTPUT_CHARS_CEILING` | `20000` | Maximum allowed per-request `max_output_chars`. |
| `DELEGATION_WALL_CLOCK_S` | `1200` | Default turn abort timeout (seconds). |
| `DELEGATION_WALL_CLOCK_S_CEILING` | `7200` | Maximum allowed per-request `wall_clock_s`. |
| `DELEGATION_GOVERNOR_ENABLED` | `true` | Enable the time-gated soft-deadline wrap-up governor. |
| `DELEGATION_SOFT_DEADLINE_FRACTION` | `0.8` | Fraction of `wall_clock_s` at which soft-deadline wrap-up triggers. |
| `DELEGATION_WRAPUP_RESERVE_S` | `90` | Minimum seconds reserved before the hard deadline when earlier than `fraction * wall_clock_s` (reserve capped at 25%). |
| `DELEGATION_WORKER_SHELL` | `auto` | Shell dialect guidance in worker prompts (`auto` detects PowerShell 5.1 on Windows vs POSIX, or force `powershell`/`posix`). |
| `DELEGATION_ARCHIVE_DIR` | `.agents` | Root directory for automatic markdown session/discovery archives. |
| `DELEGATION_PID_DIR` | working dir | Legacy `.opencode-serve.pid` path retained for CLI `status`/`disable` and uninstall compatibility (`v0.4.0` no longer writes this file). |
| `DELEGATION_RUNTIME_DIR` | `~/.gemini/run/agy-opencode` | Directory for owner-scoped `mcp-<pid>.json` daemon manifests shared by pooled daemons and CLI cleanup. |
| `DELEGATION_MAX_DAEMONS` | `8` | Maximum pooled `opencode serve` processes (one per canonical repo root); idle daemons are evicted when capacity is reached. |
| `DELEGATION_DAEMON_IDLE_TTL_S` | `1800` | Idle seconds before an unreferenced pooled daemon is evicted (`0` disables TTL eviction). |
| `DELEGATION_MAX_CONCURRENT_WORKERS` | `8` | Maximum background swarm workers running at once; excess `delegate_spawn` calls queue in `state="queued"`. |
| `DELEGATION_AUTO_APPROVE` | `false` | Opt-in flag to send `autoApprove: true` on non-interactive `delegate_build` prompts when MCP Elicitation is unavailable. Disabled by default; always `false` when MCP Elicitation is active, during read-only `delegate_discover`, and on budget wrap-up prompts. |

---

## Running Integrity Tests


```powershell
.\.venv\Scripts\pytest.exe -v
```
