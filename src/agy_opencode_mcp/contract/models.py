"""Pydantic models for Layer 2 typed work orders and Layer 3 structured outputs."""

from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field


class TargetFiles(BaseModel):
    """Authorized file set for a single mutating turn."""

    model_config = ConfigDict(extra="forbid")

    modify: list[str] = Field(default_factory=list, description="Existing files the worker may modify.")
    create: list[str] = Field(default_factory=list, description="New files the worker may create.")
    read_only: list[str] = Field(default_factory=list, description="Files the worker may read but must not modify.")


class VerificationSpec(BaseModel):
    """Independent server-side verification command configuration."""

    model_config = ConfigDict(extra="forbid")

    command: str = Field(
        ...,
        min_length=1,
        description=(
            "Exact shell command the server (harness) runs independently after scope passes; "
            "the worker does not run the full suite itself, so keep it targeted."
        ),
    )
    timeout_s: int = Field(default=300, ge=10, le=1800, description="Timeout in seconds for verification execution.")


class ModelSpec(BaseModel):
    """Optional worker model selection."""

    model_config = ConfigDict(extra="forbid")

    provider: str | None = Field(default=None, description="OpenCode provider ID.")
    id: str | None = Field(default=None, description="Model ID within the provider.")
    variant: Literal["default", "low", "high", "max", "thinking"] = Field(
        default="default",
        description="Optional reasoning/effort variant.",
    )


class LimitsSpec(BaseModel):
    """Execution and output guard bounds."""

    model_config = ConfigDict(extra="forbid")

    max_output_chars: int = Field(default=10000, ge=500, le=20000, description="Hard character cap for summary.")
    wall_clock_s: int = Field(default=1200, ge=30, le=7200, description="Hard wall-clock abort timeout in seconds.")


class VerificationResult(BaseModel):
    """Outcome of the server's independent verification run."""

    model_config = ConfigDict(extra="forbid")

    command: str
    exit_code: int | None = None
    output_tail: str = ""
    skipped: bool = False


class TokenUsage(BaseModel):
    """Token and cost telemetry reported by OpenCode for the session/turn."""

    model_config = ConfigDict(extra="forbid")

    input: int = Field(default=0, ge=0)
    output: int = Field(default=0, ge=0)
    reasoning: int = Field(default=0, ge=0)
    cost_usd: float = Field(default=0.0, ge=0.0)


class TurnTelemetry(BaseModel):
    """Post-turn context, timing, and wrap-up telemetry."""

    model_config = ConfigDict(extra="forbid")

    peak_context_tokens: int = Field(default=0, ge=0)
    session_turns: int = Field(default=0, ge=0)
    recommend_fresh_session: bool = False
    worker_elapsed_s: float = Field(default=0.0, ge=0.0)
    verification_elapsed_s: float | None = None
    wrapup: bool = False


class PendingInteraction(BaseModel):
    """Normalized OpenCode permission or form interaction awaiting user input."""

    model_config = ConfigDict(extra="forbid")

    kind: Literal["permission", "form"]
    request_id: str
    session_id: str
    title: str
    action: str | None = None
    resources: list[str] = Field(default_factory=list)
    message: str | None = None
    fields: list[dict[str, Any]] = Field(default_factory=list)


class DelegationResult(BaseModel):
    """Structured JSON output for `delegate_build`."""

    model_config = ConfigDict(extra="forbid")

    status: Literal[
        "completed",
        "failed",
        "scope_violation",
        "verification_failed",
        "timeout",
        "aborted",
        "needs_input",
        "partial",
        "lease_conflict",
    ]
    session_id: str
    files_changed: list[str] = Field(default_factory=list)
    scope_violations: list[str] = Field(default_factory=list)
    verification_results: VerificationResult
    token_usage: TokenUsage = Field(default_factory=TokenUsage)
    telemetry: TurnTelemetry = Field(default_factory=TurnTelemetry)
    summary: str
    artifact_path: str = ""
    pending_interaction: PendingInteraction | None = None
    isolation: Literal["worktree", "shared"] | None = None
    worktree_path: str | None = None
    branch_name: str | None = None
    base_ref: str | None = None
    diff_stat: str | None = None
    conflicting_files: list[str] = Field(default_factory=list)


class DiscoveryResult(BaseModel):
    """Structured JSON output for `delegate_discover`."""

    model_config = ConfigDict(extra="forbid")

    status: Literal[
        "completed",
        "failed",
        "scope_violation",
        "timeout",
        "aborted",
        "needs_input",
        "partial",
    ]
    session_id: str
    files_changed: list[str] = Field(default_factory=list)
    scope_violations: list[str] = Field(default_factory=list)
    token_usage: TokenUsage = Field(default_factory=TokenUsage)
    telemetry: TurnTelemetry = Field(default_factory=TurnTelemetry)
    summary: str
    artifact_path: str = ""
    pending_interaction: PendingInteraction | None = None


class ModelInfo(BaseModel):
    """Model metadata entry returned by `opencode_list_models`."""

    model_config = ConfigDict(extra="allow")

    id: str
    name: str = ""
    provider: str = ""
    free: bool = False
    context_window: int | None = None


class ListModelsResult(BaseModel):
    """Structured output for `opencode_list_models`."""

    model_config = ConfigDict(extra="forbid")

    models: list[ModelInfo] = Field(default_factory=list)


class DaemonStatus(BaseModel):
    """Sanitized runtime status of the managed OpenCode daemon."""

    model_config = ConfigDict(extra="forbid")

    state: str
    pid: int | None = None
    port: int | None = None
    hostname: str = "127.0.0.1"
    cwd: str | None = None
    uptime_s: float = 0.0
    restarts: int = 0
    version: str | None = None


class WorktreeInfo(BaseModel):
    """Metadata for one managed per-lane Git worktree."""

    model_config = ConfigDict(extra="forbid")

    lane_id: str
    worktree_path: str
    branch_name: str
    head: str = ""
    dirty: bool = False


class WorktreeControlResult(BaseModel):
    """Structured output for `opencode_worktree_control`."""

    model_config = ConfigDict(extra="forbid")

    action: Literal["list", "diff", "merge", "cleanup"]
    ok: bool = True
    message: str = ""
    lane_id: str | None = None
    worktree_path: str | None = None
    branch_name: str | None = None
    worktrees: list[WorktreeInfo] = Field(default_factory=list)
    diff_stat: str | None = None
    merge_commit: str | None = None
    removed: bool = False


class ServerControlResult(BaseModel):
    """Structured output for `opencode_server_control`."""

    model_config = ConfigDict(extra="forbid")

    daemon: DaemonStatus
    daemons: list[DaemonStatus] = Field(default_factory=list)
    aborted: bool | None = None
    message: str = ""
    delegator_enabled: bool = True


WorkerState = Literal[
    "queued",
    "running",
    "needs_input",
    "completed",
    "failed",
    "aborted",
    "timeout",
    "scope_violation",
    "verification_failed",
    "partial",
    "lease_conflict",
]


class WorkerInfo(BaseModel):
    """Snapshot of one background swarm worker."""

    model_config = ConfigDict(extra="forbid")

    worker_id: str
    mode: Literal["build", "discover"]
    state: WorkerState
    objective: str
    directory: str
    session_id: str | None = None
    parent_session_id: str | None = None
    parent_linked: bool = False
    parent_link_note: str | None = None
    name: str | None = None
    isolation: Literal["worktree", "shared"] | None = None
    worktree_id: str | None = None
    worktree_path: str | None = None
    branch_name: str | None = None
    latest_breadcrumb: str = ""
    elapsed_s: float = Field(default=0.0, ge=0.0)
    created_at: float = 0.0
    started_at: float | None = None
    finished_at: float | None = None
    pending_interaction: PendingInteraction | None = None
    result: DelegationResult | DiscoveryResult | None = None


class WorkerStatusResult(BaseModel):
    """Structured output for `delegate_status`."""

    model_config = ConfigDict(extra="forbid")

    workers: list[WorkerInfo] = Field(default_factory=list)
    active_count: int = Field(default=0, ge=0)
    max_concurrent_workers: int = Field(default=1, ge=1)


class WorkerAwaitResult(BaseModel):
    """Structured output for `delegate_await`."""

    model_config = ConfigDict(extra="forbid")

    mode: Literal["any", "all"]
    satisfied: bool
    timed_out: bool
    workers: list[WorkerInfo] = Field(default_factory=list)


class WorkerAbortResult(BaseModel):
    """Structured output for `delegate_abort`."""

    model_config = ConfigDict(extra="forbid")

    worker_id: str
    aborted: bool
    state: str
    message: str = ""
