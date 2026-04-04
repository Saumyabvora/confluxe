import uuid
from datetime import datetime

from sqlalchemy import DateTime, ForeignKey, Index, Numeric, String, Text, func
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import Mapped, mapped_column, relationship

from src.database import Base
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


class UnifiedOrder(Base):
    """Source-agnostic order record — the core domain entity."""

    __tablename__ = "unified_orders"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    external_order_id: Mapped[str] = mapped_column(String(255), nullable=False)
    source_channel: Mapped[SourceChannel] = mapped_column(nullable=False)
    status: Mapped[OrderStatus] = mapped_column(nullable=False, default=OrderStatus.RECEIVED)

    customer_email: Mapped[str | None] = mapped_column(String(255), nullable=True)
    customer_name: Mapped[str | None] = mapped_column(String(255), nullable=True)
    shipping_address: Mapped[dict | None] = mapped_column(JSONB, nullable=True)
    billing_address: Mapped[dict | None] = mapped_column(JSONB, nullable=True)

    currency: Mapped[str] = mapped_column(String(3), nullable=False)
    total_amount: Mapped[float] = mapped_column(Numeric(12, 2), nullable=False)
    subtotal_amount: Mapped[float] = mapped_column(Numeric(12, 2), nullable=False)
    tax_amount: Mapped[float] = mapped_column(Numeric(12, 2), nullable=False)
    shipping_amount: Mapped[float] = mapped_column(Numeric(12, 2), nullable=False)
    discount_amount: Mapped[float] = mapped_column(Numeric(12, 2), nullable=False, default=0)

    placed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    ingested_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    last_updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )

    metadata_: Mapped[dict | None] = mapped_column("metadata", JSONB, nullable=True, default=dict)

    # Relationships
    line_items: Mapped[list["OrderLineItem"]] = relationship(
        back_populates="order", cascade="all, delete-orphan", lazy="selectin"
    )
    events: Mapped[list["OrderEvent"]] = relationship(
        back_populates="order", cascade="all, delete-orphan", lazy="selectin"
    )
    raw_ingests: Mapped[list["RawIngest"]] = relationship(
        back_populates="order", cascade="all, delete-orphan", lazy="selectin"
    )

    __table_args__ = (
        Index("ix_orders_source_external", "source_channel", "external_order_id"),
        Index("ix_orders_status", "status"),
    )


class OrderLineItem(Base):
    """Individual product line within an order."""

    __tablename__ = "order_line_items"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    order_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("unified_orders.id", ondelete="CASCADE"), nullable=False
    )
    external_line_item_id: Mapped[str] = mapped_column(String(255), nullable=False)
    sku: Mapped[str] = mapped_column(String(255), nullable=False)
    product_name: Mapped[str] = mapped_column(String(500), nullable=False)
    quantity: Mapped[int] = mapped_column(nullable=False)
    unit_price: Mapped[float] = mapped_column(Numeric(12, 2), nullable=False)
    total_price: Mapped[float] = mapped_column(Numeric(12, 2), nullable=False)
    variant_info: Mapped[dict | None] = mapped_column(JSONB, nullable=True, default=dict)
    fulfillment_status: Mapped[FulfillmentStatus] = mapped_column(
        nullable=False, default=FulfillmentStatus.PENDING
    )
    metadata_: Mapped[dict | None] = mapped_column("metadata", JSONB, nullable=True, default=dict)

    order: Mapped["UnifiedOrder"] = relationship(back_populates="line_items")


class OrderEvent(Base):
    """Lifecycle event for audit trail and agent-ready exception tracking."""

    __tablename__ = "order_events"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    order_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("unified_orders.id", ondelete="CASCADE"), nullable=True
    )
    event_type: Mapped[EventType] = mapped_column(nullable=False)
    source: Mapped[EventSource] = mapped_column(nullable=False)
    severity: Mapped[Severity] = mapped_column(nullable=False, default=Severity.INFO)
    title: Mapped[str] = mapped_column(String(500), nullable=False)
    detail: Mapped[str] = mapped_column(Text, nullable=True, default="")

    exception_type: Mapped[ExceptionType | None] = mapped_column(nullable=True)
    raw_data: Mapped[dict | None] = mapped_column(JSONB, nullable=True)

    resolved: Mapped[bool] = mapped_column(nullable=False, default=False)
    resolved_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    resolved_by: Mapped[str | None] = mapped_column(String(255), nullable=True)

    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    metadata_: Mapped[dict | None] = mapped_column("metadata", JSONB, nullable=True, default=dict)

    order: Mapped["UnifiedOrder | None"] = relationship(back_populates="events")

    __table_args__ = (
        Index("ix_events_exception_resolved", "exception_type", "resolved"),
        Index("ix_events_created_at", "created_at"),
    )


class RawIngest(Base):
    """Immutable record of the exact payload received from a source system."""

    __tablename__ = "raw_ingests"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    order_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("unified_orders.id", ondelete="CASCADE"), nullable=True
    )
    source_channel: Mapped[SourceChannel] = mapped_column(nullable=False)
    raw_payload: Mapped[str] = mapped_column(Text, nullable=False)
    content_type: Mapped[str] = mapped_column(String(100), nullable=False)
    received_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    checksum: Mapped[str] = mapped_column(String(64), nullable=False, unique=True)
    processing_status: Mapped[ProcessingStatus] = mapped_column(
        nullable=False, default=ProcessingStatus.PENDING
    )
    error_message: Mapped[str | None] = mapped_column(Text, nullable=True)

    order: Mapped["UnifiedOrder | None"] = relationship(back_populates="raw_ingests")
