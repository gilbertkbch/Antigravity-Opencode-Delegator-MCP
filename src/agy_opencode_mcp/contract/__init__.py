"""Layer 2: Typed work-order schemas, boundary validation, and git-tree scope guard."""

from .models import (
    DaemonStatus,
    DelegationResult,
    DiscoveryResult,
    LimitsSpec,
    ListModelsResult,
    ModelInfo,
    ModelSpec,
    ServerControlResult,
    TargetFiles,
    TokenUsage,
    TurnTelemetry,
    VerificationResult,
    VerificationSpec,
    WorktreeControlResult,
    WorktreeInfo,
)
from .scope_guard import ScopeCheckOutcome, evaluate_scope
from .validate import ValidatedBuildOrder, ValidatedDiscoverOrder, ValidationError, validate_build_order, validate_discover_order

__all__ = [
    "DaemonStatus",
    "DelegationResult",
    "DiscoveryResult",
    "LimitsSpec",
    "ListModelsResult",
    "ModelInfo",
    "ModelSpec",
    "ScopeCheckOutcome",
    "ServerControlResult",
    "TargetFiles",
    "TokenUsage",
    "TurnTelemetry",
    "ValidatedBuildOrder",
    "ValidatedDiscoverOrder",
    "ValidationError",
    "VerificationResult",
    "VerificationSpec",
    "WorktreeControlResult",
    "WorktreeInfo",
    "evaluate_scope",
    "validate_build_order",
    "validate_discover_order",
]
