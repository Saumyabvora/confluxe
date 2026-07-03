from datetime import datetime
from decimal import Decimal
from typing import Optional
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field

from src.domain.enums import (
    EventSource,
    EventType,
    ExceptionType,
    OrderStatus,
    Severity,
    SourceChannel,
)


# Suggested actions mapping
SUGGESTED_ACTIONS: dict[ExceptionType, str] = {
    ExceptionType.RATE_LIMIT_HIT: "retry_with_backoff",
    ExceptionType.VALIDATION_ERROR: "flag_for_manual_review",
    ExceptionType.TRANSFORMATION_ERROR: "flag_for_manual_review",
    ExceptionType.DATA_DISCREPANCY: "compare_source_and_unified_data",
    ExceptionType.FULFILLMENT_FAILURE: "retry_fulfillment_sync",
    ExceptionType.HANDOFF_FAILURE: "retry_handoff",
    ExceptionType.SOURCE_UNREACHABLE: "retry_with_backoff",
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
    suggested_action: str = ""
    next_step_hints: list[str] = Field(default_factory=list)
    computed_metadata: dict = {}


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
