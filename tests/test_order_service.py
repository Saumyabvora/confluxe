import uuid
from datetime import datetime, timezone
from decimal import Decimal

import pytest
import pytest_asyncio
from sqlalchemy import select

from src.domain.enums import (
    EventSource,
    EventType,
    FulfillmentStatus,
    OrderStatus,
    ProcessingStatus,
    Severity,
    SourceChannel,
)
from src.domain.models import OrderEvent, OrderLineItem, RawIngest, UnifiedOrder
from src.domain.schemas import (
    OrderEventCreate,
    OrderLineItemCreate,
    RawIngestCreate,
    UnifiedOrderCreate,
)
from src.domain.service import OrderService


@pytest.fixture
def service():
    return OrderService()


@pytest.fixture
def sample_order_data():
    return UnifiedOrderCreate(
        external_order_id="TEST-001",
        source_channel=SourceChannel.SHOPIFY,
        customer_email="test@example.com",
        customer_name="Test User",
        currency="INR",
        total_amount=Decimal("5000.00"),
        subtotal_amount=Decimal("4500.00"),
        tax_amount=Decimal("337.50"),
        shipping_amount=Decimal("162.50"),
        discount_amount=Decimal("0"),
        placed_at=datetime.now(timezone.utc),
        metadata={"agent_flags": {"requires_review": False}},
        line_items=[
            OrderLineItemCreate(
                external_line_item_id="LI-1",
                sku="SKU-001",
                product_name="Test Product",
                quantity=2,
                unit_price=Decimal("2250.00"),
                total_price=Decimal("4500.00"),
                fulfillment_status=FulfillmentStatus.PENDING,
            )
        ],
    )


class TestCreateOrder:
    @pytest.mark.asyncio
    async def test_create_order(self, async_session, service, sample_order_data):
        order = await service.create_order(async_session, sample_order_data)
        await async_session.commit()

        assert order.id is not None
        assert order.external_order_id == "TEST-001"
        assert order.source_channel == SourceChannel.SHOPIFY
        assert order.status == OrderStatus.RECEIVED
        assert order.customer_email == "test@example.com"
        assert order.currency == "INR"
        assert order.total_amount == Decimal("5000.00")

    @pytest.mark.asyncio
    async def test_create_order_with_line_items(self, async_session, service, sample_order_data):
        order = await service.create_order(async_session, sample_order_data)
        await async_session.commit()

        assert len(order.line_items) == 1
        li = order.line_items[0]
        assert li.sku == "SKU-001"
        assert li.quantity == 2
        assert li.unit_price == Decimal("2250.00")

    @pytest.mark.asyncio
    async def test_create_order_multiple_line_items(self, async_session, service):
        data = UnifiedOrderCreate(
            external_order_id="TEST-002",
            source_channel=SourceChannel.AMAZON,
            currency="INR",
            total_amount=Decimal("3000.00"),
            subtotal_amount=Decimal("2800.00"),
            tax_amount=Decimal("200.00"),
            shipping_amount=Decimal("0"),
            placed_at=datetime.now(timezone.utc),
            line_items=[
                OrderLineItemCreate(
                    external_line_item_id="LI-A",
                    sku="SKU-A",
                    product_name="Product A",
                    quantity=1,
                    unit_price=Decimal("1500.00"),
                    total_price=Decimal("1500.00"),
                ),
                OrderLineItemCreate(
                    external_line_item_id="LI-B",
                    sku="SKU-B",
                    product_name="Product B",
                    quantity=1,
                    unit_price=Decimal("1300.00"),
                    total_price=Decimal("1300.00"),
                ),
            ],
        )
        order = await service.create_order(async_session, data)
        await async_session.commit()

        assert len(order.line_items) == 2


class TestCreateEvent:
    @pytest.mark.asyncio
    async def test_create_event(self, async_session, service):
        event_data = OrderEventCreate(
            event_type=EventType.INGESTION_STARTED,
            source=EventSource.SYSTEM,
            severity=Severity.INFO,
            title="Ingestion started",
        )
        event = await service.create_event(async_session, event_data)
        await async_session.commit()

        assert event.id is not None
        assert event.event_type == EventType.INGESTION_STARTED
        assert event.severity == Severity.INFO
        assert event.order_id is None


class TestCreateRawIngest:
    @pytest.mark.asyncio
    async def test_create_raw_ingest(self, async_session, service):
        data = RawIngestCreate(
            source_channel=SourceChannel.SHOPIFY,
            raw_payload='{"test": true}',
            content_type="application/json",
            checksum="abc123",
        )
        raw = await service.create_raw_ingest(async_session, data)
        await async_session.commit()

        assert raw.id is not None
        assert raw.checksum == "abc123"
        assert raw.processing_status == ProcessingStatus.PENDING


class TestCheckDuplicate:
    @pytest.mark.asyncio
    async def test_returns_true_for_existing(self, async_session, service):
        data = RawIngestCreate(
            source_channel=SourceChannel.SHOPIFY,
            raw_payload="payload",
            content_type="application/json",
            checksum="dup-check-123",
        )
        await service.create_raw_ingest(async_session, data)
        await async_session.commit()

        result = await service.check_duplicate(async_session, "dup-check-123")
        assert result is True

    @pytest.mark.asyncio
    async def test_returns_false_for_missing(self, async_session, service):
        result = await service.check_duplicate(async_session, "nonexistent")
        assert result is False

    @pytest.mark.asyncio
    async def test_exclude_id(self, async_session, service):
        data = RawIngestCreate(
            source_channel=SourceChannel.SHOPIFY,
            raw_payload="payload",
            content_type="application/json",
            checksum="exclude-test",
        )
        raw = await service.create_raw_ingest(async_session, data)
        await async_session.commit()

        # Excluding own ID should return False
        result = await service.check_duplicate(async_session, "exclude-test", exclude_id=raw.id)
        assert result is False


class TestGetOrder:
    @pytest.mark.asyncio
    async def test_get_existing(self, async_session, service, sample_order_data):
        created = await service.create_order(async_session, sample_order_data)
        await async_session.commit()

        order = await service.get_order(async_session, created.id)
        assert order is not None
        assert order.id == created.id
        assert len(order.line_items) == 1

    @pytest.mark.asyncio
    async def test_get_not_found(self, async_session, service):
        result = await service.get_order(async_session, uuid.uuid4())
        assert result is None


class TestListOrders:
    @pytest_asyncio.fixture
    async def seeded_orders(self, async_session, service):
        for i, channel in enumerate([SourceChannel.SHOPIFY, SourceChannel.AMAZON, SourceChannel.SHOPIFY]):
            data = UnifiedOrderCreate(
                external_order_id=f"LIST-{i}",
                source_channel=channel,
                currency="INR",
                total_amount=Decimal("1000"),
                subtotal_amount=Decimal("900"),
                tax_amount=Decimal("100"),
                shipping_amount=Decimal("0"),
                placed_at=datetime.now(timezone.utc),
                line_items=[
                    OrderLineItemCreate(
                        external_line_item_id=f"LI-{i}",
                        sku=f"SKU-{i}",
                        product_name=f"Product {i}",
                        quantity=1,
                        unit_price=Decimal("900"),
                        total_price=Decimal("900"),
                    )
                ],
            )
            await service.create_order(async_session, data)
        await async_session.commit()

    @pytest.mark.asyncio
    async def test_list_all(self, async_session, service, seeded_orders):
        orders = await service.list_orders(async_session)
        assert len(orders) == 3

    @pytest.mark.asyncio
    async def test_filter_by_channel(self, async_session, service, seeded_orders):
        orders = await service.list_orders(async_session, source_channel=SourceChannel.SHOPIFY)
        assert len(orders) == 2

    @pytest.mark.asyncio
    async def test_pagination(self, async_session, service, seeded_orders):
        orders = await service.list_orders(async_session, limit=2, offset=0)
        assert len(orders) == 2

        orders = await service.list_orders(async_session, limit=2, offset=2)
        assert len(orders) == 1


class TestLinkRawIngest:
    @pytest.mark.asyncio
    async def test_link_raw_ingest_to_order(self, async_session, service, sample_order_data):
        order = await service.create_order(async_session, sample_order_data)
        raw = await service.create_raw_ingest(
            async_session,
            RawIngestCreate(
                source_channel=SourceChannel.SHOPIFY,
                raw_payload="test",
                content_type="application/json",
                checksum="link-test",
            ),
        )
        await async_session.flush()

        await service.link_raw_ingest_to_order(async_session, raw.id, order.id)
        await async_session.commit()

        result = await async_session.execute(select(RawIngest).where(RawIngest.id == raw.id))
        updated = result.scalar_one()
        assert updated.order_id == order.id


class TestUpdateOrderStatus:
    @pytest.mark.asyncio
    async def test_update_status(self, async_session, service, sample_order_data):
        order = await service.create_order(async_session, sample_order_data)
        await async_session.commit()

        updated = await service.update_order_status(
            async_session,
            order.id,
            OrderStatus.PROCESSING,
            metadata_updates={"priority": "high"},
        )
        await async_session.commit()

        assert updated.status == OrderStatus.PROCESSING
        assert updated.metadata_["priority"] == "high"

        # Verify STATUS_CHANGED event was created
        result = await async_session.execute(
            select(OrderEvent).where(
                OrderEvent.order_id == order.id,
                OrderEvent.event_type == EventType.STATUS_CHANGED,
            )
        )
        event = result.scalar_one()
        assert "processing" in event.title.lower()
