import uuid
from datetime import datetime, timedelta, timezone

import pytest
import pytest_asyncio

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
            now = datetime.now(timezone.utc)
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
                placed_at=now,
                metadata_={"agent_flags": {"requires_review": True}},
            )
            session.add(order)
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

            raw_ingest = RawIngest(
                order_id=order.id,
                source_channel=SourceChannel.SHOPIFY,
                raw_payload='{"source":"shopify","order":"AGENT-TEST-001"}',
                content_type="application/json",
                checksum="test-api-agent-raw",
            )
            session.add(raw_ingest)

            # Unresolved exception
            exc_event = OrderEvent(
                order_id=order.id,
                event_type=EventType.DATA_DISCREPANCY_DETECTED,
                source=EventSource.SYSTEM,
                severity=Severity.ERROR,
                title="Line item total mismatch",
                exception_type=ExceptionType.DATA_DISCREPANCY,
                raw_data={"source_total": 4500, "unified_total": 5000},
                resolved=False,
                created_at=now - timedelta(minutes=10),
                metadata_={"adapter_name": "shopify"},
            )
            session.add(exc_event)

            newer_exc_event = OrderEvent(
                order_id=order.id,
                event_type=EventType.TRANSFORMATION_FAILED,
                source=EventSource.SYSTEM,
                severity=Severity.WARNING,
                title="Transformation failed",
                exception_type=ExceptionType.TRANSFORMATION_ERROR,
                raw_data={"payload_fragment": "do not include"},
                resolved=False,
                created_at=now,
                metadata_={"adapter_name": "shopify"},
            )
            session.add(newer_exc_event)
            await session.flush()

            await session.commit()
            return {
                "order_id": order.id,
                "exception_id": exc_event.id,
                "newer_exception_id": newer_exc_event.id,
            }

    @pytest.mark.asyncio
    async def test_list_exceptions_with_data(self, client, seeded_data):
        response = await client.get("/agent/exceptions")
        assert response.status_code == 200
        exceptions = response.json()
        assert len(exceptions) >= 1

    @pytest.mark.asyncio
    async def test_list_work_items_compact_with_data(self, client, seeded_data):
        response = await client.get("/agent/work-items?view=compact")
        assert response.status_code == 200
        data = response.json()

        assert set(data) == {"items", "next_cursor"}
        assert data["next_cursor"] is None
        assert len(data["items"]) == 2

        item = data["items"][0]
        assert set(item) == {
            "id",
            "exception_type",
            "severity",
            "order_external_id",
            "suggested_action",
            "age",
        }
        assert item["order_external_id"] == "AGENT-TEST-001"
        assert item["suggested_action"] != ""
        assert item["age"] >= 0
        assert "raw_data" not in item
        assert "raw_payload" not in item
        assert "event_timeline" not in item

    @pytest.mark.asyncio
    async def test_list_work_items_standard_with_data(self, client, seeded_data):
        response = await client.get("/agent/work-items?view=standard")
        assert response.status_code == 200
        data = response.json()

        assert set(data) == {"items", "next_cursor"}
        assert data["next_cursor"] is None
        assert len(data["items"]) == 2

        item = data["items"][0]
        assert set(item) == {
            "id",
            "exception_type",
            "severity",
            "order_external_id",
            "suggested_action",
            "age",
            "order_summary",
        }
        assert item["order_summary"]["external_order_id"] == "AGENT-TEST-001"
        assert item["order_summary"]["source_channel"] == "shopify"
        assert "raw_data" not in item
        assert "raw_payload" not in item
        assert "event_timeline" not in item

    @pytest.mark.asyncio
    async def test_list_work_items_full_with_data(self, client, seeded_data):
        response = await client.get("/agent/work-items?view=full")
        assert response.status_code == 200
        data = response.json()

        assert set(data) == {"items", "next_cursor"}
        assert data["next_cursor"] is None
        assert len(data["items"]) == 2

        item = data["items"][0]
        assert set(item) == {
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
        assert item["order_summary"]["external_order_id"] == "AGENT-TEST-001"
        assert item["raw_payload"] == '{"source":"shopify","order":"AGENT-TEST-001"}'
        assert len(item["event_timeline"]) == 2

    @pytest.mark.asyncio
    async def test_list_work_items_cursor_pagination(self, client, seeded_data):
        first_response = await client.get("/agent/work-items", params={"limit": 1})
        assert first_response.status_code == 200
        first_page = first_response.json()

        assert len(first_page["items"]) == 1
        assert first_page["next_cursor"] is not None

        second_response = await client.get(
            "/agent/work-items",
            params={"limit": 1, "cursor": first_page["next_cursor"]},
        )
        assert second_response.status_code == 200
        second_page = second_response.json()

        assert len(second_page["items"]) == 1
        assert second_page["next_cursor"] is None
        assert second_page["items"][0]["id"] != first_page["items"][0]["id"]

    @pytest.mark.asyncio
    async def test_list_work_items_rejects_invalid_cursor(self, client, seeded_data):
        response = await client.get(
            "/agent/work-items",
            params={"cursor": "not-a-valid-cursor"},
        )
        assert response.status_code == 400
        assert response.json()["detail"] == "Invalid work-items cursor"

    @pytest.mark.asyncio
    async def test_get_order_context(self, client, seeded_data):
        order_id = str(seeded_data["order_id"])
        response = await client.get(f"/agent/orders/{order_id}/context")
        assert response.status_code == 200
        data = response.json()
        assert data["order_id"] == order_id
        assert len(data["line_items"]) == 1
        assert len(data["event_timeline"]) >= 1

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
