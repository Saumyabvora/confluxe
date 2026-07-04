from datetime import datetime
from decimal import Decimal
from enum import Enum
from typing import Any, Literal, Optional
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field

from src.domain.enums import (
    ActionType,
    EventSource,
    EventType,
    ExceptionType,
    OrderStatus,
    Severity,
    SourceChannel,
)


# Suggested actions mapping
SUGGESTED_ACTIONS: dict[ExceptionType, ActionType] = {
    ExceptionType.RATE_LIMIT_HIT: ActionType.RETRY_WITH_BACKOFF,
    ExceptionType.VALIDATION_ERROR: ActionType.FLAG_FOR_MANUAL_REVIEW,
    ExceptionType.TRANSFORMATION_ERROR: ActionType.FLAG_FOR_MANUAL_REVIEW,
    ExceptionType.DATA_DISCREPANCY: ActionType.COMPARE_SOURCE_AND_UNIFIED_DATA,
    ExceptionType.FULFILLMENT_FAILURE: ActionType.RETRY_FULFILLMENT_SYNC,
    ExceptionType.HANDOFF_FAILURE: ActionType.RETRY_HANDOFF,
    ExceptionType.SOURCE_UNREACHABLE: ActionType.RETRY_WITH_BACKOFF,
}


NEXT_STEP_HINTS: dict[ExceptionType, list[str]] = {
    ExceptionType.RATE_LIMIT_HIT: [
        "Check retry history before scheduling another attempt.",
        "Schedule the next retry with backoff after the rate limit window.",
        "Escalate if retries are exhausted or throttling persists.",
    ],
    ExceptionType.VALIDATION_ERROR: [
        "Inspect validation errors against the original raw payload.",
        "Confirm whether the source payload is malformed or the adapter schema is stale.",
        "Send the order to manual review if required source data is missing.",
    ],
    ExceptionType.TRANSFORMATION_ERROR: [
        "Inspect transformation metadata and the original raw payload.",
        "Check adapter mapping for missing or incompatible source fields.",
        "Replay the raw ingest after correcting the mapping or payload.",
    ],
    ExceptionType.DATA_DISCREPANCY: [
        "Compare source totals, line items, and the unified order values.",
        "Decide which source of truth should update the order record.",
        "Record the chosen correction before resolving the discrepancy.",
    ],
    ExceptionType.FULFILLMENT_FAILURE: [
        "Check fulfillment status for each line item.",
        "Retry fulfillment sync after confirming the downstream service is available.",
        "Escalate to operations if fulfillment state cannot be reconciled.",
    ],
    ExceptionType.HANDOFF_FAILURE: [
        "Confirm the downstream handoff target and credentials are healthy.",
        "Retry the handoff with the current unified order payload.",
        "Escalate if the downstream system continues rejecting the order.",
    ],
    ExceptionType.SOURCE_UNREACHABLE: [
        "Verify the source system status and adapter connectivity.",
        "Retry ingestion after connectivity recovers.",
        "Escalate if the source remains unreachable past the retry window.",
    ],
}


class SuggestedActionType(str, Enum):
    """Executable action classes exposed to agents."""

    RETRY_INGEST = "retry_ingest"
    ESCALATE = "escalate"
    MARK_REVIEW = "mark_review"


class ActionRisk(str, Enum):
    """Risk level for agent-executable actions."""

    LOW = "low"
    MEDIUM = "medium"
    HIGH = "high"


class ContextSection(str, Enum):
    """Named sections supported by the versioned order context endpoint."""

    SUMMARY = "summary"
    TIMELINE = "timeline"
    EXCEPTIONS = "exceptions"
    RAW = "raw"
    DIFF = "diff"


class SuggestedAction(BaseModel):
    """Executable action recommendation for an open exception."""

    id: str
    label: str
    action_type: SuggestedActionType
    taxonomy_action: ActionType
    endpoint: str
    method: str = "POST"
    payload_schema: dict = Field(default_factory=dict)
    idempotency_key: str
    risk: ActionRisk
    expected_result: str


class AgentActionRequest(BaseModel):
    """Request body accepted by executable agent action endpoints."""

    exception_id: UUID
    idempotency_key: str = Field(min_length=1)
    requested_by: str = "agent"
    notes: str = ""


class AgentActionResult(BaseModel):
    """Deterministic result returned by idempotent agent action endpoints."""

    action_type: SuggestedActionType
    idempotency_key: str
    status: str
    event_id: UUID
    exception_id: UUID
    order_id: Optional[UUID] = None
    expected_result: str


class OrderSummary(BaseModel):
    """Lightweight order reference for exception views."""
    order_id: UUID
    external_order_id: str
    source_channel: SourceChannel
    status: OrderStatus
    placed_at: datetime
    total_amount: Decimal
    customer_email: Optional[str] = None


class EventTimelineEntry(BaseModel):
    """Single event in a chronological timeline."""
    model_config = ConfigDict(from_attributes=True)
    id: UUID
    event_type: EventType
    source: EventSource
    severity: Severity
    title: str
    detail: Optional[str] = None
    exception_type: Optional[ExceptionType] = None
    resolved: bool = False
    created_at: datetime
    metadata: Optional[dict] = None


class TraceContext(BaseModel):
    """Stable trace fields agents can use to correlate payloads and events."""

    correlation_id: Optional[str] = None
    event_id: Optional[UUID] = None
    order_id: Optional[UUID] = None
    raw_ingest_id: Optional[UUID] = None
    source_channel: Optional[SourceChannel] = None
    adapter_name: Optional[str] = None
    external_order_id: Optional[str] = None
    checksum: Optional[str] = None


class EnrichedExceptionView(BaseModel):
    """Full context for an exception -- everything an agent needs to act."""
    id: UUID
    event_type: EventType
    severity: Severity
    title: str
    detail: Optional[str] = None
    exception_type: ExceptionType
    created_at: datetime
    metadata: Optional[dict] = None
    raw_data: Optional[dict] = None

    # Enrichments
    order_summary: Optional[OrderSummary] = None
    raw_payload: Optional[str] = None
    event_timeline: list[EventTimelineEntry] = []
    suggested_action: SuggestedAction
    trace_context: TraceContext
    next_step_hints: list[str] = Field(default_factory=list)
    computed_metadata: dict = {}


class AgentWorkItem(BaseModel):
    """Compact exception card for triage-first agent reads."""

    id: UUID
    exception_type: ExceptionType
    severity: Severity
    order_id: Optional[UUID] = None
    order_external_id: Optional[str] = None
    suggested_action: str
    action: SuggestedAction
    age: float


class AgentStandardWorkItem(AgentWorkItem):
    """Work item card with lightweight order context."""

    order_summary: Optional[OrderSummary]


class AgentFullWorkItem(AgentStandardWorkItem):
    """Work item card with full order context needed for deeper reasoning."""

    raw_payload: Optional[str]
    event_timeline: list[EventTimelineEntry]


class AgentWorkItemsPage(BaseModel):
    """Cursor-paged work item list."""

    items: list[AgentWorkItem] = Field(default_factory=list)
    next_cursor: Optional[str] = None


class AgentStandardWorkItemsPage(BaseModel):
    """Cursor-paged standard work item list."""

    items: list[AgentStandardWorkItem] = Field(default_factory=list)
    next_cursor: Optional[str] = None


class AgentFullWorkItemsPage(BaseModel):
    """Cursor-paged full work item list."""

    items: list[AgentFullWorkItem] = Field(default_factory=list)
    next_cursor: Optional[str] = None


class OrderContextView(BaseModel):
    """Complete order context for agent reasoning."""
    order_id: UUID
    external_order_id: str
    source_channel: SourceChannel
    status: OrderStatus
    customer_email: Optional[str] = None
    customer_name: Optional[str] = None
    currency: str
    total_amount: Decimal
    placed_at: datetime
    metadata: Optional[dict] = None

    line_items: list[dict] = []
    event_timeline: list[EventTimelineEntry] = []
    raw_ingests: list[dict] = []
    open_exceptions: list[EnrichedExceptionView] = []
    trace_context: TraceContext
    next_step_hints: list[str] = Field(default_factory=list)
    computed_metadata: dict = {}


class RedactionSummary(BaseModel):
    """PII handling metadata for context-v2 responses."""

    enabled: bool = True
    fields: list[str] = Field(default_factory=list)


class OrderContextV2Summary(BaseModel):
    """Redacted order summary for context-v2."""

    order_id: UUID
    external_order_id: str
    source_channel: SourceChannel
    status: OrderStatus
    customer_email: Optional[str] = None
    customer_name: Optional[str] = None
    currency: str
    total_amount: Decimal
    placed_at: datetime
    metadata: Optional[dict] = None


class RawIngestDigest(BaseModel):
    """Raw ingest metadata without exposing the full payload."""

    id: UUID
    source_channel: SourceChannel
    content_type: str
    processing_status: str
    received_at: Optional[datetime] = None
    checksum: str
    payload_sha256: str
    payload_bytes: int
    redacted_preview: Optional[str] = None
    preview_truncated: bool = False


class OrderContextDiffEntry(BaseModel):
    """Comparison between source payload values and normalized order fields."""

    field: str
    source_path: Optional[str] = None
    source_value: Any = None
    normalized_value: Any = None
    status: Literal[
        "matched",
        "different",
        "missing_source",
        "missing_normalized",
        "unavailable",
    ]
    detail: Optional[str] = None


class OrderContextV2View(BaseModel):
    """Sectioned, redacted order context for agent reasoning."""

    order_id: UUID
    sections: list[ContextSection]
    redaction: RedactionSummary
    summary: Optional[OrderContextV2Summary] = None
    timeline: Optional[list[EventTimelineEntry]] = None
    exceptions: Optional[list[EnrichedExceptionView]] = None
    raw: Optional[list[RawIngestDigest]] = None
    diff: Optional[list[OrderContextDiffEntry]] = None
    trace_context: TraceContext
    next_step_hints: list[str] = Field(default_factory=list)
    computed_metadata: dict = {}


class ExceptionSummary(BaseModel):
    """Dashboard summary of open exceptions."""
    total_open: int = 0
    by_severity: dict[str, int] = {}
    by_exception_type: dict[str, int] = {}
    by_channel: dict[str, int] = {}
    oldest_unresolved_at: Optional[datetime] = None


class ResolveExceptionRequest(BaseModel):
    resolved_by: str
    resolution_notes: str = ""


class ResolveExceptionResult(BaseModel):
    """Result returned when an exception is resolved or already resolved."""

    status: Literal["resolved"] = "resolved"
    event_id: UUID
    exception_id: UUID
    resolution_event_id: Optional[UUID] = None
    already_resolved: bool = False
