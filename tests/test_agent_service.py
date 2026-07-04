import uuid
from datetime import datetime, timezone

import pytest
import pytest_asyncio

from src.agent.service import AgentService
from src.domain.enums import (
    EventSource,
    EventType,
    ExceptionType,
    FulfillmentStatus,
    OrderStatus,
    Severity,
    SourceChannel,
)
from src.domain.models import OrderEvent, OrderLineItem, RawIngest, UnifiedOrder
from src.domain.service import OrderService


class TestAgentService:
    @pytest_asyncio.fixture
    async def seeded_order(self, async_session):
        """Create an order with events including exceptions."""
        order = UnifiedOrder(
            id=uuid.uuid4(),
            external_order_id="TEST-001",
            source_channel=SourceChannel.SHOPIFY,
            status=OrderStatus.REQUIRES_REVIEW,
            customer_email="test@example.com",
            customer_name="Test User",
            currency="INR",
            total_amount=5000.00,
            subtotal_amount=4500.00,
            tax_amount=337.50,
            shipping_amount=162.50,
            discount_amount=0,
            placed_at=datetime.now(timezone.utc),
            metadata_={"agent_flags": {"requires_review": True}},
        )
        async_session.add(order)
        await async_session.flush()

        # Add line item
        li = OrderLineItem(
            order_id=order.id,
            external_line_item_id="LI-1",
            sku="TEST-SKU",
            product_name="Test Product",
            quantity=1,
            unit_price=4500.00,
            total_price=4500.00,
            fulfillment_status=FulfillmentStatus.PENDING,
        )
        async_session.add(li)

        raw_ingest = RawIngest(
            order_id=order.id,
            source_channel=SourceChannel.SHOPIFY,
            raw_payload='{"source":"shopify","order":"TEST-001"}',
            content_type="application/json",
            checksum="test-agent-service-raw",
        )
        async_session.add(raw_ingest)

        # Add events: 1 resolved exception, 2 unresolved exceptions
        events = [
            OrderEvent(
                order_id=order.id,
                event_type=EventType.RATE_LIMIT_HIT,
                source=EventSource.SYSTEM,
                severity=Severity.WARNING,
                title="Rate limit exceeded",
                exception_type=ExceptionType.RATE_LIMIT_HIT,
                resolved=True,
                resolved_at=datetime.now(timezone.utc),
                resolved_by="agent",
                metadata_={"adapter_name": "shopify", "retry_count": 1},
            ),
            OrderEvent(
                order_id=order.id,
                event_type=EventType.DATA_DISCREPANCY_DETECTED,
                source=EventSource.SYSTEM,
                severity=Severity.ERROR,
                title="Line item total mismatch",
                exception_type=ExceptionType.DATA_DISCREPANCY,
                resolved=False,
                metadata_={"adapter_name": "shopify"},
            ),
            OrderEvent(
                order_id=order.id,
                event_type=EventType.TRANSFORMATION_FAILED,
                source=EventSource.SYSTEM,
                severity=Severity.ERROR,
                title="Transformation failed",
                exception_type=ExceptionType.TRANSFORMATION_ERROR,
                resolved=False,
                metadata_={"adapter_name": "shopify"},
            ),
        ]
        for e in events:
            async_session.add(e)

        await async_session.commit()
        return order

    @pytest.mark.asyncio
    async def test_get_open_exceptions(self, async_session, seeded_order):
        service = AgentService(OrderService())
        exceptions = await service.get_open_exceptions(async_session)

        # Should return only 2 unresolved exceptions
        assert len(exceptions) == 2
        for exc in exceptions:
            assert exc.suggested_action != ""

    @pytest.mark.asyncio
    async def test_get_work_items_compact_payload(self, async_session, seeded_order):
        service = AgentService(OrderService())
        page = await service.get_work_items(async_session)

        assert len(page.items) == 2
        assert page.next_cursor is None

        item = page.items[0]
        assert item.order_external_id == "TEST-001"
        assert item.suggested_action != ""
        assert item.age >= 0
        assert set(item.model_dump()) == {
            "id",
            "exception_type",
            "severity",
            "order_external_id",
            "suggested_action",
            "age",
        }

    @pytest.mark.asyncio
    async def test_get_work_items_standard_adds_order_summary(
        self, async_session, seeded_order
    ):
        service = AgentService(OrderService())
        page = await service.get_work_items(async_session, view="standard")

        assert len(page.items) == 2
        assert page.next_cursor is None

        item = page.items[0]
        assert set(item.model_dump()) == {
            "id",
            "exception_type",
            "severity",
            "order_external_id",
            "suggested_action",
            "age",
            "order_summary",
        }
        assert item.order_summary is not None
        assert item.order_summary.external_order_id == "TEST-001"
        assert item.order_summary.source_channel == SourceChannel.SHOPIFY

    @pytest.mark.asyncio
    async def test_get_work_items_full_adds_timeline_and_raw_payload(
        self, async_session, seeded_order
    ):
        service = AgentService(OrderService())
        page = await service.get_work_items(async_session, view="full")

        assert len(page.items) == 2
        assert page.next_cursor is None

        item = page.items[0]
        assert set(item.model_dump()) == {
            "id",
            "exception_type",
            "severity",
            "order_external_id",
            "suggested_action",
            "age",
            "order_summary",
            "raw_payload",
            "event_timeline",
        }
        assert item.order_summary is not None
        assert item.raw_payload == '{"source":"shopify","order":"TEST-001"}'
        assert len(item.event_timeline) == 3

    @pytest.mark.asyncio
    async def test_get_work_items_cursor_pagination(self, async_session, seeded_order):
        service = AgentService(OrderService())

        first_page = await service.get_work_items(async_session, limit=1)
        assert len(first_page.items) == 1
        assert first_page.next_cursor is not None

        second_page = await service.get_work_items(
            async_session,
            limit=1,
            cursor=first_page.next_cursor,
        )
        assert len(second_page.items) == 1
        assert second_page.next_cursor is None
        assert second_page.items[0].id != first_page.items[0].id

    @pytest.mark.asyncio
    async def test_get_order_context(self, async_session, seeded_order):
        service = AgentService(OrderService())
        context = await service.get_order_context(async_session, seeded_order.id)

        assert context is not None
        assert context.order_id == seeded_order.id
        assert len(context.line_items) == 1
        assert len(context.event_timeline) == 3
        assert context.computed_metadata["exception_count"] == 3
        assert context.computed_metadata["has_data_discrepancies"] is True

    @pytest.mark.asyncio
    async def test_resolve_exception(self, async_session, seeded_order):
        service = AgentService(OrderService())

        # Get an unresolved exception
        exceptions = await service.get_open_exceptions(async_session)
        exc_id = exceptions[0].id

        event = await service.resolve_exception(
            async_session, exc_id, "agent", "Auto-resolved after retry"
        )
        assert event.resolved is True
        assert event.resolved_by == "agent"

        # Should have one fewer open exception
        remaining = await service.get_open_exceptions(async_session)
        assert len(remaining) == 1

    @pytest.mark.asyncio
    async def test_summary(self, async_session, seeded_order):
        service = AgentService(OrderService())
        summary = await service.get_summary(async_session)

        assert summary.total_open == 2
        assert "error" in summary.by_severity
