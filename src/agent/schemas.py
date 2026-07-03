from datetime import datetime
from decimal import Decimal
from typing import Optional
from uuid import UUID

from pydantic import BaseModel, ConfigDict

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
    suggested_action: ActionType = ActionType.INVESTIGATE_MANUALLY
    trace_context: TraceContext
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
    trace_context: TraceContext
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
