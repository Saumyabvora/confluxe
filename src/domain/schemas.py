from datetime import datetime
from decimal import Decimal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field

from src.domain.enums import (
    EventSource,
    EventType,
    ExceptionType,
    FulfillmentStatus,
    OrderStatus,
    ProcessingStatus,
    Severity,
    SourceChannel,
)


# ---------------------------------------------------------------------------
# Order Line Items
# ---------------------------------------------------------------------------


class OrderLineItemCreate(BaseModel):
    """Input schema for creating a line item."""

    external_line_item_id: str
    sku: str
    product_name: str
    quantity: int
    unit_price: Decimal
    total_price: Decimal
    variant_info: dict = Field(default_factory=dict)
    fulfillment_status: FulfillmentStatus = FulfillmentStatus.PENDING
    metadata: dict = Field(default_factory=dict)


class OrderLineItemRead(BaseModel):
    """Output schema for a persisted line item."""

    model_config = ConfigDict(from_attributes=True, populate_by_name=True)

    id: UUID
    external_line_item_id: str
    sku: str
    product_name: str
    quantity: int
    unit_price: Decimal
    total_price: Decimal
    variant_info: dict | None = None
    fulfillment_status: FulfillmentStatus
    metadata: dict | None = Field(None, validation_alias="metadata_")


# ---------------------------------------------------------------------------
# Unified Orders
# ---------------------------------------------------------------------------


class UnifiedOrderCreate(BaseModel):
    """Input schema for creating a unified order with line items."""

    external_order_id: str
    source_channel: SourceChannel
    customer_email: str | None = None
    customer_name: str | None = None
    shipping_address: dict | None = None
    billing_address: dict | None = None
    currency: str
    total_amount: Decimal
    subtotal_amount: Decimal
    tax_amount: Decimal
    shipping_amount: Decimal
    discount_amount: Decimal = Decimal("0")
    placed_at: datetime
    metadata: dict = Field(default_factory=dict)
    line_items: list[OrderLineItemCreate]


class UnifiedOrderRead(BaseModel):
    """Output schema for a persisted order with relationships."""

    model_config = ConfigDict(from_attributes=True, populate_by_name=True)

    id: UUID
    external_order_id: str
    source_channel: SourceChannel
    status: OrderStatus
    customer_email: str | None = None
    customer_name: str | None = None
    shipping_address: dict | None = None
    billing_address: dict | None = None
    currency: str
    total_amount: Decimal
    subtotal_amount: Decimal
    tax_amount: Decimal
    shipping_amount: Decimal
    discount_amount: Decimal
    placed_at: datetime
    ingested_at: datetime
    last_updated_at: datetime
    metadata: dict | None = Field(None, validation_alias="metadata_")
    line_items: list[OrderLineItemRead]


# ---------------------------------------------------------------------------
# Order Events
# ---------------------------------------------------------------------------


class OrderEventCreate(BaseModel):
    """Input schema for logging an order event."""

    order_id: UUID | None = None
    event_type: EventType
    source: EventSource
    severity: Severity = Severity.INFO
    title: str
    detail: str = ""
    exception_type: ExceptionType | None = None
    raw_data: dict | None = None
    metadata: dict = Field(default_factory=dict)


class OrderEventRead(BaseModel):
    """Output schema for a persisted order event."""

    model_config = ConfigDict(from_attributes=True, populate_by_name=True)

    id: UUID
    order_id: UUID | None = None
    event_type: EventType
    source: EventSource
    severity: Severity
    title: str
    detail: str | None = None
    exception_type: ExceptionType | None = None
    raw_data: dict | None = None
    resolved: bool
    resolved_at: datetime | None = None
    resolved_by: str | None = None
    created_at: datetime
    metadata: dict | None = Field(None, validation_alias="metadata_")


# ---------------------------------------------------------------------------
# Raw Ingests
# ---------------------------------------------------------------------------


class RawIngestCreate(BaseModel):
    """Input schema for persisting a raw payload."""

    source_channel: SourceChannel
    raw_payload: str
    content_type: str
    checksum: str
    order_id: UUID | None = None


class RawIngestRead(BaseModel):
    """Output schema for a raw ingest record."""

    model_config = ConfigDict(from_attributes=True, populate_by_name=True)

    id: UUID
    source_channel: SourceChannel
    raw_payload: str
    content_type: str
    checksum: str
    order_id: UUID | None = None
    received_at: datetime
    processing_status: ProcessingStatus
    error_message: str | None = None


# ---------------------------------------------------------------------------
# Exception Resolution
# ---------------------------------------------------------------------------


class ResolveExceptionRequest(BaseModel):
    """Request body for resolving an exception."""

    resolved_by: str
    resolution_notes: str = ""
