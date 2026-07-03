from datetime import datetime
from decimal import Decimal
from enum import Enum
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


class SuggestedAction(BaseModel):
    """Executable action recommendation for an open exception."""

    id: str
    label: str
    action_type: SuggestedActionType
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
