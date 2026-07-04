import hashlib
import uuid
from datetime import datetime, timedelta, timezone

import pytest
import pytest_asyncio
from sqlalchemy import select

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
            now = datetime.now(timezone.utc)
            order = UnifiedOrder(
                id=uuid.uuid4(),
                external_order_id="AGENT-TEST-001",
                source_channel=SourceChannel.SHOPIFY,
                status=OrderStatus.FAILED,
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

            trace_raw_ingest = RawIngest(
                order_id=order.id,
                source_channel=SourceChannel.SHOPIFY,
                raw_payload='{"id": "AGENT-TEST-001"}',
                content_type="application/json",
                received_at=now - timedelta(minutes=20),
                checksum="agent-api-checksum",
                processing_status=ProcessingStatus.PROCESSED,
            )
            session.add(trace_raw_ingest)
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

            work_item_raw_ingest = RawIngest(
                order_id=order.id,
                source_channel=SourceChannel.SHOPIFY,
                raw_payload='{"source":"shopify","order":"AGENT-TEST-001"}',
                content_type="application/json",
                received_at=now - timedelta(minutes=5),
                checksum="test-api-agent-raw",
            )
            session.add(work_item_raw_ingest)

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
                metadata_={
                    "adapter_name": "shopify",
                    "correlation_id": "corr-agent-api",
                },
            )
            session.add(exc_event)

            newer_exc_event = OrderEvent(
                order_id=order.id,
                event_type=EventType.TRANSFORMATION_FAILED,
                source=EventSource.SYSTEM,
                severity=Severity.WARNING,
                title="Transformation failed for agent@test.com",
                detail="Buyer phone +1 555 010 2222 failed validation.",
                exception_type=ExceptionType.TRANSFORMATION_ERROR,
                raw_data={
                    "payload_fragment": "agent@test.com",
                    "buyer": {"phone": "+1 555 010 2222"},
                },
                resolved=False,
                created_at=now,
                metadata_={
                    "adapter_name": "shopify",
                    "buyer_email": "agent@test.com",
                },
            )
            session.add(newer_exc_event)
            await session.flush()

            await session.commit()
            return {
                "order_id": order.id,
                "exception_id": exc_event.id,
                "raw_ingest_id": trace_raw_ingest.id,
                "newer_exception_id": newer_exc_event.id,
            }

    @pytest.mark.asyncio
    async def test_list_exceptions_with_data(self, client, seeded_data):
        response = await client.get("/agent/exceptions")
        assert response.status_code == 200
        exceptions = response.json()
        assert len(exceptions) >= 1
        exception = next(
            item
            for item in exceptions
            if item["id"] == str(seeded_data["exception_id"])
        )
        trace_context = exception["trace_context"]
        assert trace_context["correlation_id"] == "corr-agent-api"
        assert trace_context["event_id"] == str(seeded_data["exception_id"])
        assert trace_context["order_id"] == str(seeded_data["order_id"])
        assert trace_context["raw_ingest_id"] == str(seeded_data["raw_ingest_id"])
        assert trace_context["source_channel"] == "shopify"
        assert trace_context["adapter_name"] == "shopify"
        assert trace_context["external_order_id"] == "AGENT-TEST-001"
        assert trace_context["checksum"] == "agent-api-checksum"
        assert (
            "Compare source totals, line items, and the unified order values."
            in exception["next_step_hints"]
        )

        action = exception["suggested_action"]
        assert action["action_type"] == "escalate"
        assert action["taxonomy_action"] == "compare_source_and_unified_data"
        assert action["endpoint"] == "/agent/actions/escalate"
        assert action["method"] == "POST"
        assert action["payload_schema"]["required"] == [
            "exception_id",
            "idempotency_key",
        ]

    @pytest.mark.asyncio
    async def test_list_exceptions_filters_source_channel_before_limit(
        self, client, session_factory, seeded_data
    ):
        async with session_factory() as session:
            now = datetime.now(timezone.utc)
            ebay_order = UnifiedOrder(
                id=uuid.uuid4(),
                external_order_id="AGENT-EBAY-001",
                source_channel=SourceChannel.EBAY,
                status=OrderStatus.FAILED,
                customer_email="buyer@example.com",
                customer_name="Ebay Buyer",
                currency="USD",
                total_amount=25.00,
                subtotal_amount=25.00,
                tax_amount=0,
                shipping_amount=0,
                discount_amount=0,
                placed_at=now,
            )
            session.add(ebay_order)
            await session.flush()

            session.add(
                OrderEvent(
                    order_id=ebay_order.id,
                    event_type=EventType.VALIDATION_FAILED,
                    source=EventSource.SYSTEM,
                    severity=Severity.ERROR,
                    title="Newer eBay validation failure",
                    exception_type=ExceptionType.VALIDATION_ERROR,
                    resolved=False,
                    created_at=now + timedelta(minutes=1),
                    metadata_={"adapter_name": "ebay"},
                )
            )
            await session.commit()

        response = await client.get(
            "/agent/exceptions",
            params={"source_channel": "shopify", "limit": 1},
        )

        assert response.status_code == 200
        exceptions = response.json()
        assert len(exceptions) == 1
        assert exceptions[0]["order_summary"]["source_channel"] == "shopify"
        assert exceptions[0]["id"] in {
            str(seeded_data["exception_id"]),
            str(seeded_data["newer_exception_id"]),
        }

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
            "order_id",
            "order_external_id",
            "suggested_action",
            "action",
            "age",
        }
        assert item["order_id"] == str(seeded_data["order_id"])
        assert item["order_external_id"] == "AGENT-TEST-001"
        assert item["suggested_action"] != ""
        assert item["action"]["endpoint"].startswith("/agent/actions/")
        assert item["action"]["idempotency_key"] == (
            f"agent-action:{item['id']}:{item['action']['action_type']}"
        )
        assert item["action"]["payload_schema"]["required"] == [
            "exception_id",
            "idempotency_key",
        ]
        assert item["age"] >= 0
        assert "raw_data" not in item
        assert "raw_payload" not in item
        assert "event_timeline" not in item

    @pytest.mark.asyncio
    async def test_list_work_items_filters_source_channel_before_limit(
        self, client, session_factory, seeded_data
    ):
        async with session_factory() as session:
            now = datetime.now(timezone.utc)
            ebay_order = UnifiedOrder(
                id=uuid.uuid4(),
                external_order_id="AGENT-EBAY-WORK-001",
                source_channel=SourceChannel.EBAY,
                status=OrderStatus.FAILED,
                customer_email="buyer@example.com",
                customer_name="Ebay Buyer",
                currency="USD",
                total_amount=25.00,
                subtotal_amount=25.00,
                tax_amount=0,
                shipping_amount=0,
                discount_amount=0,
                placed_at=now,
            )
            session.add(ebay_order)
            await session.flush()

            session.add(
                OrderEvent(
                    order_id=ebay_order.id,
                    event_type=EventType.VALIDATION_FAILED,
                    source=EventSource.SYSTEM,
                    severity=Severity.ERROR,
                    title="Newer eBay validation failure",
                    exception_type=ExceptionType.VALIDATION_ERROR,
                    resolved=False,
                    created_at=now + timedelta(minutes=1),
                    metadata_={"adapter_name": "ebay"},
                )
            )
            await session.commit()

        response = await client.get(
            "/agent/work-items",
            params={"source_channel": "shopify", "limit": 1},
        )

        assert response.status_code == 200
        data = response.json()
        assert len(data["items"]) == 1
        assert data["items"][0]["order_id"] == str(seeded_data["order_id"])
        assert data["items"][0]["order_external_id"] == "AGENT-TEST-001"

    @pytest.mark.asyncio
    async def test_compact_work_item_can_drive_context_and_action(
        self, client, seeded_data
    ):
        response = await client.get("/agent/work-items", params={"limit": 1})
        assert response.status_code == 200
        item = response.json()["items"][0]

        context_response = await client.get(
            f"/agent/orders/{item['order_id']}/context"
        )
        assert context_response.status_code == 200
        assert context_response.json()["order_id"] == item["order_id"]

        action = item["action"]
        action_response = await client.post(
            action["endpoint"],
            json={
                "exception_id": item["id"],
                "idempotency_key": action["idempotency_key"],
                "requested_by": "agent",
                "notes": "Handled from compact work item.",
            },
        )
        assert action_response.status_code == 200
        action_result = action_response.json()
        assert action_result["action_type"] == action["action_type"]
        assert action_result["idempotency_key"] == action["idempotency_key"]
        assert action_result["exception_id"] == item["id"]
        assert action_result["order_id"] == item["order_id"]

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
            "order_id",
            "order_external_id",
            "suggested_action",
            "action",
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
            "order_id",
            "order_external_id",
            "suggested_action",
            "action",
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
        trace_context = data["trace_context"]
        assert trace_context["correlation_id"] == "corr-agent-api"
        assert trace_context["event_id"] == str(seeded_data["exception_id"])
        assert trace_context["order_id"] == order_id
        assert trace_context["raw_ingest_id"] == str(seeded_data["raw_ingest_id"])
        assert trace_context["source_channel"] == "shopify"
        assert trace_context["adapter_name"] == "shopify"
        assert trace_context["external_order_id"] == "AGENT-TEST-001"
        assert trace_context["checksum"] == "agent-api-checksum"
        assert data["next_step_hints"]
        assert all(exc["next_step_hints"] for exc in data["open_exceptions"])

    @pytest.mark.asyncio
    async def test_get_order_context_v2_sections_redact_and_digest(
        self, client, seeded_data
    ):
        order_id = str(seeded_data["order_id"])
        response = await client.get(
            f"/agent/orders/{order_id}/context-v2",
            params={"sections": "summary,raw,diff"},
        )
        assert response.status_code == 200
        data = response.json()

        assert data["order_id"] == order_id
        assert data["sections"] == ["summary", "raw", "diff"]
        assert data["summary"]["customer_email"] == "[REDACTED_EMAIL]"
        assert data["summary"]["customer_name"] == "[REDACTED]"
        assert "timeline" not in data
        assert "exceptions" not in data
        assert "raw_payload" not in data["raw"][0]
        assert data["raw"][0]["payload_sha256"] == hashlib.sha256(
            b'{"id": "AGENT-TEST-001"}'
        ).hexdigest()

        external_id = next(
            entry for entry in data["diff"] if entry["field"] == "external_order_id"
        )
        assert external_id["status"] == "matched"
        assert external_id["source_path"] == "$.id"
        email = next(
            entry for entry in data["diff"] if entry["field"] == "customer_email"
        )
        assert email["normalized_value"] == "[REDACTED_EMAIL]"

    @pytest.mark.asyncio
    async def test_get_order_context_v2_rejects_invalid_sections(
        self, client, seeded_data
    ):
        order_id = str(seeded_data["order_id"])
        response = await client.get(
            f"/agent/orders/{order_id}/context-v2",
            params={"sections": "summary,secrets"},
        )
        assert response.status_code == 400
        assert "Invalid context-v2 sections: secrets" in response.json()["detail"]

    @pytest.mark.asyncio
    async def test_get_order_context_v2_exceptions_are_redacted(
        self, client, seeded_data
    ):
        order_id = str(seeded_data["order_id"])
        response = await client.get(
            f"/agent/orders/{order_id}/context-v2",
            params={"sections": "timeline,exceptions"},
        )
        assert response.status_code == 200
        data = response.json()

        assert data["sections"] == ["timeline", "exceptions"]
        assert "summary" not in data
        assert "raw" not in data
        assert data["exceptions"]
        exception = next(
            item
            for item in data["exceptions"]
            if item["id"] == str(seeded_data["newer_exception_id"])
        )
        assert "raw_payload" not in exception
        assert "agent@test.com" not in str(exception)
        assert "+1 555 010 2222" not in str(exception)
        assert exception["title"] == "Transformation failed for [REDACTED_EMAIL]"
        assert exception["detail"] == "Buyer phone [REDACTED_PHONE] failed validation."
        assert exception["raw_data"]["payload_fragment"] == "[REDACTED_EMAIL]"
        assert exception["raw_data"]["buyer"]["phone"] == "[REDACTED_PHONE]"
        assert exception["metadata"]["buyer_email"] == "[REDACTED_EMAIL]"
        assert exception["order_summary"]["customer_email"] == "[REDACTED_EMAIL]"

        timeline_entry = next(
            item
            for item in data["timeline"]
            if item["id"] == str(seeded_data["newer_exception_id"])
        )
        assert "agent@test.com" not in str(timeline_entry)
        assert "+1 555 010 2222" not in str(timeline_entry)
        assert timeline_entry["title"] == "Transformation failed for [REDACTED_EMAIL]"
        assert timeline_entry["detail"] == (
            "Buyer phone [REDACTED_PHONE] failed validation."
        )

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
        assert data["event_id"] == exc_id
        assert data["exception_id"] == exc_id
        assert data["resolution_event_id"] is not None
        assert data["already_resolved"] is False

    @pytest.mark.asyncio
    async def test_resolve_exception_is_idempotent_after_agent_action(
        self, client, session_factory, seeded_data
    ):
        queue_response = await client.get("/agent/work-items")
        assert queue_response.status_code == 200
        item = next(
            work_item
            for work_item in queue_response.json()["items"]
            if work_item["id"] == str(seeded_data["exception_id"])
        )

        context_response = await client.get(
            f"/agent/orders/{item['order_id']}/context-v2",
            params={"sections": "summary,exceptions"},
        )
        assert context_response.status_code == 200
        assert context_response.json()["order_id"] == item["order_id"]

        action = item["action"]
        action_response = await client.post(
            action["endpoint"],
            json={
                "exception_id": item["id"],
                "idempotency_key": action["idempotency_key"],
                "requested_by": "agent",
                "notes": "Action taken before resolving.",
            },
        )
        assert action_response.status_code == 200

        resolve_body = {
            "resolved_by": "agent",
            "resolution_notes": "Evidence recorded after action.",
        }
        first = await client.post(
            f"/agent/exceptions/{item['id']}/resolve",
            json=resolve_body,
        )
        second = await client.post(
            f"/agent/exceptions/{item['id']}/resolve",
            json=resolve_body,
        )

        assert first.status_code == 200
        assert second.status_code == 200
        assert first.json()["status"] == "resolved"
        assert second.json()["status"] == "resolved"
        assert (
            first.json()["resolution_event_id"]
            == second.json()["resolution_event_id"]
        )
        assert first.json()["already_resolved"] is False
        assert second.json()["already_resolved"] is True

        async with session_factory() as session:
            result = await session.execute(
                select(OrderEvent).where(
                    OrderEvent.event_type == EventType.EXCEPTION_RESOLVED
                )
            )
            matching_resolution_events = [
                event
                for event in result.scalars().all()
                if (event.metadata_ or {}).get("resolved_exception_id") == item["id"]
            ]

        assert len(matching_resolution_events) == 1

    @pytest.mark.asyncio
    async def test_resolve_exception_not_found(self, client):
        fake_id = str(uuid.uuid4())
        response = await client.post(
            f"/agent/exceptions/{fake_id}/resolve",
            json={"resolved_by": "agent"},
        )
        assert response.status_code == 404

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("endpoint", "action_type", "status", "event_type"),
        [
            (
                "/agent/actions/retry-ingest",
                "retry_ingest",
                "retry_scheduled",
                EventType.RETRY_SCHEDULED,
            ),
            (
                "/agent/actions/escalate",
                "escalate",
                "escalated",
                EventType.EXCEPTION_RAISED,
            ),
            (
                "/agent/actions/mark-review",
                "mark_review",
                "marked_review",
                EventType.STATUS_CHANGED,
            ),
        ],
    )
    async def test_action_endpoint_idempotency(
        self,
        client,
        session_factory,
        seeded_data,
        endpoint,
        action_type,
        status,
        event_type,
    ):
        key = f"test-key:{seeded_data['exception_id']}:{action_type}"
        body = {
            "exception_id": str(seeded_data["exception_id"]),
            "idempotency_key": key,
        }

        first = await client.post(endpoint, json=body)
        second = await client.post(endpoint, json=body)

        assert first.status_code == 200
        assert second.status_code == 200
        assert first.json() == second.json()

        data = first.json()
        assert data["action_type"] == action_type
        assert data["idempotency_key"] == key
        assert data["status"] == status
        assert data["exception_id"] == str(seeded_data["exception_id"])

        async with session_factory() as session:
            result = await session.execute(
                select(OrderEvent).where(OrderEvent.source == EventSource.AGENT)
            )
            matching_events = [
                event
                for event in result.scalars().all()
                if (event.metadata_ or {}).get("idempotency_key") == key
            ]

            assert len(matching_events) == 1
            assert matching_events[0].event_type == event_type

            if action_type == "mark_review":
                order = await session.get(UnifiedOrder, seeded_data["order_id"])
                assert order.status == OrderStatus.REQUIRES_REVIEW

    @pytest.mark.asyncio
    async def test_action_endpoint_rejects_resolved_exception(
        self, client, session_factory, seeded_data
    ):
        queue_response = await client.get("/agent/work-items")
        assert queue_response.status_code == 200
        item = next(
            work_item
            for work_item in queue_response.json()["items"]
            if work_item["id"] == str(seeded_data["exception_id"])
        )

        resolve_response = await client.post(
            f"/agent/exceptions/{item['id']}/resolve",
            json={
                "resolved_by": "agent",
                "resolution_notes": "Resolved before stale action.",
            },
        )
        assert resolve_response.status_code == 200

        action = item["action"]
        stale_response = await client.post(
            action["endpoint"],
            json={
                "exception_id": item["id"],
                "idempotency_key": action["idempotency_key"],
                "requested_by": "agent",
                "notes": "Stale action after resolution.",
            },
        )

        assert stale_response.status_code == 409
        assert stale_response.json()["detail"] == (
            f"Exception {item['id']} is already resolved"
        )

        async with session_factory() as session:
            result = await session.execute(
                select(OrderEvent).where(OrderEvent.source == EventSource.AGENT)
            )
            action_events = [
                event
                for event in result.scalars().all()
                if (event.metadata_ or {}).get("idempotency_key")
                == action["idempotency_key"]
            ]
            assert action_events == []

    @pytest.mark.asyncio
    async def test_exception_summary_with_data(self, client, seeded_data):
        response = await client.get("/agent/summary")
        assert response.status_code == 200
        data = response.json()
        assert data["total_open"] >= 1
        assert "error" in data["by_severity"]

    @pytest.mark.asyncio
    async def test_exception_summary_uses_order_channel_without_metadata(
        self, client, session_factory, seeded_data
    ):
        async with session_factory() as session:
            now = datetime.now(timezone.utc)
            ebay_order = UnifiedOrder(
                id=uuid.uuid4(),
                external_order_id="AGENT-EBAY-SUMMARY-001",
                source_channel=SourceChannel.EBAY,
                status=OrderStatus.FAILED,
                customer_email="buyer@example.com",
                customer_name="Ebay Buyer",
                currency="USD",
                total_amount=25.00,
                subtotal_amount=25.00,
                tax_amount=0,
                shipping_amount=0,
                discount_amount=0,
                placed_at=now,
            )
            session.add(ebay_order)
            await session.flush()

            session.add(
                OrderEvent(
                    order_id=ebay_order.id,
                    event_type=EventType.VALIDATION_FAILED,
                    source=EventSource.SYSTEM,
                    severity=Severity.ERROR,
                    title="eBay validation failure without adapter metadata",
                    exception_type=ExceptionType.VALIDATION_ERROR,
                    resolved=False,
                    created_at=now,
                )
            )
            await session.commit()

        response = await client.get("/agent/summary")

        assert response.status_code == 200
        data = response.json()
        assert data["by_channel"]["ebay"] == 1
        assert "unknown" not in data["by_channel"]
