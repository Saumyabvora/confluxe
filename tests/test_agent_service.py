import hashlib
import uuid
from datetime import datetime, timedelta, timezone

import pytest
import pytest_asyncio

from src.agent.schemas import ContextSection, SuggestedActionType
from src.agent.service import AgentService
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
from src.domain.models import OrderEvent, OrderLineItem, RawIngest, UnifiedOrder
from src.domain.service import OrderService


class TestAgentService:
    @pytest_asyncio.fixture
    async def seeded_order(self, async_session):
        """Create an order with events including exceptions."""
        now = datetime.now(timezone.utc)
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
            placed_at=now,
            metadata_={"agent_flags": {"requires_review": True}},
        )
        async_session.add(order)
        await async_session.flush()

        raw_ingest = RawIngest(
            order_id=order.id,
            source_channel=SourceChannel.SHOPIFY,
            raw_payload='{"id": "TEST-001"}',
            content_type="application/json",
            received_at=now - timedelta(minutes=20),
            checksum="agent-service-checksum",
            processing_status=ProcessingStatus.PROCESSED,
        )
        async_session.add(raw_ingest)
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
            received_at=now - timedelta(minutes=5),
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
                metadata_={"adapter_name": "shopify", "correlation_id": "corr-agent-service"},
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
            action = exc.suggested_action
            assert action.id
            assert action.method == "POST"
            assert action.endpoint.startswith("/agent/actions/")
            assert action.idempotency_key == (
                f"agent-action:{exc.id}:{action.action_type.value}"
            )
            assert action.payload_schema["required"] == [
                "exception_id",
                "idempotency_key",
            ]
            assert exc.next_step_hints

        actions_by_type = {
            exc.exception_type: exc.suggested_action.action_type
            for exc in exceptions
        }
        assert actions_by_type[ExceptionType.DATA_DISCREPANCY] == (
            SuggestedActionType.ESCALATE
        )
        assert actions_by_type[ExceptionType.TRANSFORMATION_ERROR] == (
            SuggestedActionType.MARK_REVIEW
        )
        by_type = {exc.exception_type: exc for exc in exceptions}
        assert (
            "Compare source totals, line items, and the unified order values."
            in by_type[ExceptionType.DATA_DISCREPANCY].next_step_hints
        )
        assert (
            "Inspect transformation metadata and the original raw payload."
            in by_type[ExceptionType.TRANSFORMATION_ERROR].next_step_hints
        )

        data_discrepancy = next(
            exc for exc in exceptions if exc.exception_type == ExceptionType.DATA_DISCREPANCY
        )
        assert data_discrepancy.trace_context.correlation_id == "corr-agent-service"
        assert data_discrepancy.trace_context.order_id == seeded_order.id
        assert data_discrepancy.trace_context.event_id == data_discrepancy.id
        assert data_discrepancy.trace_context.raw_ingest_id is not None
        assert data_discrepancy.trace_context.source_channel == SourceChannel.SHOPIFY
        assert data_discrepancy.trace_context.adapter_name == "shopify"
        assert data_discrepancy.trace_context.external_order_id == "TEST-001"
        assert data_discrepancy.trace_context.checksum == "agent-service-checksum"

    @pytest.mark.asyncio
    async def test_get_work_items_compact_payload(self, async_session, seeded_order):
        service = AgentService(OrderService())
        page = await service.get_work_items(async_session)

        assert len(page.items) == 2
        assert page.next_cursor is None

        item = page.items[0]
        assert item.order_id == seeded_order.id
        assert item.order_external_id == "TEST-001"
        assert item.suggested_action != ""
        assert item.action.endpoint.startswith("/agent/actions/")
        assert item.action.idempotency_key == (
            f"agent-action:{item.id}:{item.action.action_type.value}"
        )
        assert item.action.payload_schema["required"] == [
            "exception_id",
            "idempotency_key",
        ]
        assert item.age >= 0
        assert set(item.model_dump()) == {
            "id",
            "exception_type",
            "severity",
            "order_id",
            "order_external_id",
            "suggested_action",
            "action",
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
            "order_id",
            "order_external_id",
            "suggested_action",
            "action",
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
            "order_id",
            "order_external_id",
            "suggested_action",
            "action",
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
        assert context.trace_context.correlation_id == "corr-agent-service"
        assert context.trace_context.order_id == seeded_order.id
        assert context.trace_context.raw_ingest_id is not None
        assert context.trace_context.source_channel == SourceChannel.SHOPIFY
        assert context.trace_context.adapter_name == "shopify"
        assert context.trace_context.external_order_id == "TEST-001"
        assert context.trace_context.checksum == "agent-service-checksum"
        assert context.computed_metadata["exception_count"] == 3
        assert context.computed_metadata["has_data_discrepancies"] is True
        assert context.next_step_hints
        assert (
            "Resolve open exceptions before moving the order out of requires_review."
            in context.next_step_hints
        )
        assert all(exc.next_step_hints for exc in context.open_exceptions)

    @pytest.mark.asyncio
    async def test_get_order_context_v2_sections_redact_and_digest(
        self, async_session, seeded_order
    ):
        service = AgentService(OrderService())
        context = await service.get_order_context_v2(
            async_session,
            seeded_order.id,
            {
                ContextSection.SUMMARY,
                ContextSection.RAW,
                ContextSection.DIFF,
            },
        )

        assert context is not None
        assert context.sections == [
            ContextSection.SUMMARY,
            ContextSection.RAW,
            ContextSection.DIFF,
        ]
        assert context.summary is not None
        assert context.summary.customer_email == "[REDACTED_EMAIL]"
        assert context.summary.customer_name == "[REDACTED]"
        assert context.timeline is None
        assert context.exceptions is None
        assert context.raw is not None
        assert context.raw[0].payload_sha256 == hashlib.sha256(
            b'{"id": "TEST-001"}'
        ).hexdigest()
        assert context.raw[0].payload_bytes == len(b'{"id": "TEST-001"}')
        assert context.diff is not None
        external_id = next(
            entry for entry in context.diff if entry.field == "external_order_id"
        )
        assert external_id.status == "matched"
        assert external_id.source_path == "$.id"
        email = next(entry for entry in context.diff if entry.field == "customer_email")
        assert email.normalized_value == "[REDACTED_EMAIL]"

    @pytest.mark.asyncio
    async def test_resolve_exception(self, async_session, seeded_order):
        service = AgentService(OrderService())

        # Get an unresolved exception
        exceptions = await service.get_open_exceptions(async_session)
        exc_id = exceptions[0].id

        result = await service.resolve_exception(
            async_session, exc_id, "agent", "Auto-resolved after retry"
        )
        event = await async_session.get(OrderEvent, exc_id)
        assert result.status == "resolved"
        assert result.event_id == exc_id
        assert result.exception_id == exc_id
        assert result.resolution_event_id is not None
        assert result.already_resolved is False
        assert event is not None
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
