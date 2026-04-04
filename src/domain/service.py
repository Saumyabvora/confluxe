from datetime import datetime, timezone
from uuid import UUID

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from src.domain import enums, models, schemas


class OrderService:
    """Domain service for order operations.

    All methods accept an ``AsyncSession`` but never call ``commit()`` --
    the caller owns transaction boundaries.
    """

    # ------------------------------------------------------------------
    # Create helpers
    # ------------------------------------------------------------------

    async def create_order(
        self,
        session: AsyncSession,
        data: schemas.UnifiedOrderCreate,
    ) -> models.UnifiedOrder:
        """Persist a new order with line items, returning the flushed ORM instance."""
        order = models.UnifiedOrder(
            external_order_id=data.external_order_id,
            source_channel=data.source_channel,
            status=enums.OrderStatus.RECEIVED,
            customer_email=data.customer_email,
            customer_name=data.customer_name,
            shipping_address=data.shipping_address,
            billing_address=data.billing_address,
            currency=data.currency,
            total_amount=data.total_amount,
            subtotal_amount=data.subtotal_amount,
            tax_amount=data.tax_amount,
            shipping_amount=data.shipping_amount,
            discount_amount=data.discount_amount,
            placed_at=data.placed_at,
            metadata_=data.metadata,
        )

        for item_data in data.line_items:
            line_item = models.OrderLineItem(
                external_line_item_id=item_data.external_line_item_id,
                sku=item_data.sku,
                product_name=item_data.product_name,
                quantity=item_data.quantity,
                unit_price=item_data.unit_price,
                total_price=item_data.total_price,
                variant_info=item_data.variant_info,
                fulfillment_status=item_data.fulfillment_status,
                metadata_=item_data.metadata,
            )
            order.line_items.append(line_item)

        session.add(order)
        await session.flush()
        return order

    async def create_event(
        self,
        session: AsyncSession,
        data: schemas.OrderEventCreate,
    ) -> models.OrderEvent:
        """Persist an order lifecycle event."""
        event = models.OrderEvent(
            order_id=data.order_id,
            event_type=data.event_type,
            source=data.source,
            severity=data.severity,
            title=data.title,
            detail=data.detail,
            exception_type=data.exception_type,
            raw_data=data.raw_data,
            metadata_=data.metadata,
        )
        session.add(event)
        await session.flush()
        return event

    async def create_raw_ingest(
        self,
        session: AsyncSession,
        data: schemas.RawIngestCreate,
    ) -> models.RawIngest:
        """Persist a raw payload record for auditability."""
        raw_ingest = models.RawIngest(
            source_channel=data.source_channel,
            raw_payload=data.raw_payload,
            content_type=data.content_type,
            checksum=data.checksum,
            order_id=data.order_id,
        )
        session.add(raw_ingest)
        await session.flush()
        return raw_ingest

    # ------------------------------------------------------------------
    # Queries
    # ------------------------------------------------------------------

    async def check_duplicate(
        self,
        session: AsyncSession,
        checksum: str,
        exclude_id: UUID | None = None,
    ) -> bool:
        """Return True if a payload with this checksum already exists."""
        stmt = select(models.RawIngest.id).where(
            models.RawIngest.checksum == checksum,
        )
        if exclude_id is not None:
            stmt = stmt.where(models.RawIngest.id != exclude_id)
        result = await session.execute(stmt.limit(1))
        return result.scalar_one_or_none() is not None

    async def get_order(
        self,
        session: AsyncSession,
        order_id: UUID,
    ) -> models.UnifiedOrder | None:
        """Fetch a single order with all relationships eager-loaded."""
        stmt = (
            select(models.UnifiedOrder)
            .where(models.UnifiedOrder.id == order_id)
            .options(
                selectinload(models.UnifiedOrder.line_items),
                selectinload(models.UnifiedOrder.events),
                selectinload(models.UnifiedOrder.raw_ingests),
            )
        )
        result = await session.execute(stmt)
        return result.scalar_one_or_none()

    async def list_orders(
        self,
        session: AsyncSession,
        source_channel: enums.SourceChannel | None = None,
        status: enums.OrderStatus | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[models.UnifiedOrder]:
        """Query orders with optional filters and pagination."""
        stmt = select(models.UnifiedOrder).options(
            selectinload(models.UnifiedOrder.line_items),
            selectinload(models.UnifiedOrder.events),
            selectinload(models.UnifiedOrder.raw_ingests),
        )
        if source_channel is not None:
            stmt = stmt.where(models.UnifiedOrder.source_channel == source_channel)
        if status is not None:
            stmt = stmt.where(models.UnifiedOrder.status == status)
        stmt = stmt.offset(offset).limit(limit)
        result = await session.execute(stmt)
        return list(result.scalars().all())

    # ------------------------------------------------------------------
    # Mutations
    # ------------------------------------------------------------------

    async def link_raw_ingest_to_order(
        self,
        session: AsyncSession,
        raw_ingest_id: UUID,
        order_id: UUID,
    ) -> None:
        """Associate a raw ingest record with its processed order."""
        stmt = select(models.RawIngest).where(models.RawIngest.id == raw_ingest_id)
        result = await session.execute(stmt)
        raw_ingest = result.scalar_one()
        raw_ingest.order_id = order_id
        await session.flush()

    async def update_order_status(
        self,
        session: AsyncSession,
        order_id: UUID,
        new_status: enums.OrderStatus,
        metadata_updates: dict | None = None,
    ) -> models.UnifiedOrder:
        """Update order status, merge metadata, and log a STATUS_CHANGED event."""
        stmt = select(models.UnifiedOrder).where(models.UnifiedOrder.id == order_id)
        result = await session.execute(stmt)
        order = result.scalar_one()

        order.status = new_status
        order.last_updated_at = datetime.now(timezone.utc)

        if metadata_updates:
            existing = order.metadata_ or {}
            order.metadata_ = {**existing, **metadata_updates}

        # Record a STATUS_CHANGED event
        event = models.OrderEvent(
            order_id=order.id,
            event_type=enums.EventType.STATUS_CHANGED,
            source=enums.EventSource.SYSTEM,
            severity=enums.Severity.INFO,
            title=f"Order status changed to {new_status.value}",
            detail=f"Status updated to {new_status.value}",
        )
        session.add(event)
        await session.flush()
        return order
