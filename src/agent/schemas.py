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
    computed_metadata: dict = {}


class AgentWorkItem(BaseModel):
    """Compact exception card for triage-first agent reads."""

    id: UUID
    exception_type: ExceptionType
    severity: Severity
    order_external_id: Optional[str] = None
    suggested_action: str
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
