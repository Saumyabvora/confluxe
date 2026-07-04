import uuid
from datetime import datetime, timezone

import pytest
import pytest_asyncio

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


class TestAgentExceptionsAPI:
    @pytest.mark.asyncio
    async def test_list_exceptions_empty(self, client):
        response = await client.get("/agent/exceptions")
        assert response.status_code == 200
        assert response.json() == []

    @pytest.mark.asyncio
    async def test_exception_summary_empty(self, client):
        response = await client.get("/agent/summary")
        assert response.status_code == 200
        data = response.json()
        assert data["total_open"] == 0


class TestAgentWithSeededData:
    @pytest_asyncio.fixture
    async def seeded_data(self, session_factory):
        """Seed an order with exceptions directly in the DB."""
        async with session_factory() as session:
            order = UnifiedOrder(
                id=uuid.uuid4(),
                external_order_id="AGENT-TEST-001",
                source_channel=SourceChannel.SHOPIFY,
                status=OrderStatus.REQUIRES_REVIEW,
                customer_email="agent@test.com",
                customer_name="Agent Test",
                currency="INR",
                total_amount=5000.00,
                subtotal_amount=4500.00,
                tax_amount=337.50,
                shipping_amount=162.50,
                discount_amount=0,
                placed_at=datetime.now(timezone.utc),
                metadata_={"agent_flags": {"requires_review": True}},
            )
            session.add(order)
            await session.flush()

            raw_ingest = RawIngest(
                order_id=order.id,
                source_channel=SourceChannel.SHOPIFY,
                raw_payload='{"id": "AGENT-TEST-001"}',
                content_type="application/json",
                checksum="agent-api-checksum",
                processing_status=ProcessingStatus.PROCESSED,
            )
            session.add(raw_ingest)
            await session.flush()

            li = OrderLineItem(
                order_id=order.id,
                external_line_item_id="LI-A1",
                sku="AGENT-SKU",
                product_name="Agent Product",
                quantity=1,
                unit_price=4500.00,
                total_price=4500.00,
                fulfillment_status=FulfillmentStatus.PENDING,
            )
            session.add(li)

            # Unresolved exception
            exc_event = OrderEvent(
                order_id=order.id,
                event_type=EventType.DATA_DISCREPANCY_DETECTED,
                source=EventSource.SYSTEM,
                severity=Severity.ERROR,
                title="Line item total mismatch",
                exception_type=ExceptionType.DATA_DISCREPANCY,
                resolved=False,
                metadata_={"adapter_name": "shopify", "correlation_id": "corr-agent-api"},
            )
            session.add(exc_event)
            await session.flush()

            await session.commit()
            return {
                "order_id": order.id,
                "exception_id": exc_event.id,
                "raw_ingest_id": raw_ingest.id,
            }

    @pytest.mark.asyncio
    async def test_list_exceptions_with_data(self, client, seeded_data):
        response = await client.get("/agent/exceptions")
        assert response.status_code == 200
        exceptions = response.json()
        assert len(exceptions) >= 1
        trace_context = exceptions[0]["trace_context"]
        assert trace_context["correlation_id"] == "corr-agent-api"
        assert trace_context["event_id"] == str(seeded_data["exception_id"])
        assert trace_context["order_id"] == str(seeded_data["order_id"])
        assert trace_context["raw_ingest_id"] == str(seeded_data["raw_ingest_id"])
        assert trace_context["source_channel"] == "shopify"
        assert trace_context["adapter_name"] == "shopify"
        assert trace_context["external_order_id"] == "AGENT-TEST-001"
        assert trace_context["checksum"] == "agent-api-checksum"

    @pytest.mark.asyncio
    async def test_get_order_context(self, client, seeded_data):
        order_id = str(seeded_data["order_id"])
        response = await client.get(f"/agent/orders/{order_id}/context")
        assert response.status_code == 200
        data = response.json()
        assert data["order_id"] == order_id
        assert len(data["line_items"]) == 1
        assert len(data["event_timeline"]) >= 1
        trace_context = data["trace_context"]
        assert trace_context["correlation_id"] == "corr-agent-api"
        assert trace_context["event_id"] == str(seeded_data["exception_id"])
        assert trace_context["order_id"] == order_id
        assert trace_context["raw_ingest_id"] == str(seeded_data["raw_ingest_id"])
        assert trace_context["source_channel"] == "shopify"
        assert trace_context["adapter_name"] == "shopify"
        assert trace_context["external_order_id"] == "AGENT-TEST-001"
        assert trace_context["checksum"] == "agent-api-checksum"

    @pytest.mark.asyncio
    async def test_get_order_context_not_found(self, client):
        fake_id = str(uuid.uuid4())
        response = await client.get(f"/agent/orders/{fake_id}/context")
        assert response.status_code == 404

    @pytest.mark.asyncio
    async def test_resolve_exception(self, client, seeded_data):
        exc_id = str(seeded_data["exception_id"])
        response = await client.post(
            f"/agent/exceptions/{exc_id}/resolve",
            json={"resolved_by": "agent", "resolution_notes": "Auto-resolved"},
        )
        assert response.status_code == 200
        data = response.json()
        assert data["status"] == "resolved"

    @pytest.mark.asyncio
    async def test_resolve_exception_not_found(self, client):
        fake_id = str(uuid.uuid4())
        response = await client.post(
            f"/agent/exceptions/{fake_id}/resolve",
            json={"resolved_by": "agent"},
        )
        assert response.status_code == 404

    @pytest.mark.asyncio
    async def test_exception_summary_with_data(self, client, seeded_data):
        response = await client.get("/agent/summary")
        assert response.status_code == 200
        data = response.json()
        assert data["total_open"] >= 1
        assert "error" in data["by_severity"]
