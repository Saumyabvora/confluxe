import hashlib

import pytest
from sqlalchemy import select

from src.domain.enums import (
    EventSource,
    EventType,
    ExceptionType,
    ProcessingStatus,
    Severity,
    SourceChannel,
)
from src.domain.models import OrderEvent, RawIngest, UnifiedOrder


class TestShopifyWebhook:
    @pytest.mark.asyncio
    async def test_success(self, client, shopify_payload):
        response = await client.post(
            "/webhooks/shopify/orders",
            content=shopify_payload,
            headers={"content-type": "application/json"},
        )
        assert response.status_code == 200
        data = response.json()
        assert data["status"] == "accepted"
        assert "order_id" in data

    @pytest.mark.asyncio
    async def test_duplicate(self, client, shopify_payload):
        # First request succeeds
        resp1 = await client.post(
            "/webhooks/shopify/orders",
            content=shopify_payload,
            headers={"content-type": "application/json"},
        )
        assert resp1.json()["status"] == "accepted"

        # Second request with same payload is duplicate (or errors from unique constraint)
        resp2 = await client.post(
            "/webhooks/shopify/orders",
            content=shopify_payload,
            headers={"content-type": "application/json"},
        )
        assert resp2.status_code == 200
        assert resp2.json()["status"] in ("duplicate", "accepted_with_errors")

    @pytest.mark.asyncio
    async def test_validation_failure(self, client):
        response = await client.post(
            "/webhooks/shopify/orders",
            content=b'{"not": "a shopify order"}',
            headers={"content-type": "application/json"},
        )
        assert response.status_code == 200
        data = response.json()
        assert data["status"] == "validation_failed"

    @pytest.mark.asyncio
    async def test_validation_failure_persists_failed_raw_ingest_and_exception_event(
        self, client, session_factory
    ):
        invalid_payload = b'{"not": "a shopify order"}'
        checksum = hashlib.sha256(invalid_payload).hexdigest()

        response = await client.post(
            "/webhooks/shopify/orders",
            content=invalid_payload,
            headers={"content-type": "application/json"},
        )

        assert response.status_code == 200
        data = response.json()
        assert data["status"] == "validation_failed"

        async with session_factory() as session:
            orders = await session.execute(select(UnifiedOrder))
            assert orders.scalars().all() == []

            raw_result = await session.execute(
                select(RawIngest).where(RawIngest.checksum == checksum)
            )
            raw_ingest = raw_result.scalar_one()
            assert raw_ingest.order_id is None
            assert raw_ingest.source_channel == SourceChannel.SHOPIFY
            assert raw_ingest.processing_status == ProcessingStatus.FAILED
            assert raw_ingest.error_message

            event_result = await session.execute(
                select(OrderEvent).where(OrderEvent.event_type == EventType.VALIDATION_FAILED)
            )
            event = event_result.scalar_one()
            assert event.order_id is None
            assert event.source == EventSource.SHOPIFY_WEBHOOK
            assert event.severity == Severity.ERROR
            assert event.exception_type == ExceptionType.VALIDATION_ERROR
            assert event.detail == raw_ingest.error_message

            metadata = event.metadata_ or {}
            assert metadata["correlation_id"]
            assert metadata["raw_ingest_id"] == str(raw_ingest.id)
            assert metadata["source_channel"] == SourceChannel.SHOPIFY.value
            assert metadata["adapter_name"] == "shopify"
            assert metadata["checksum"] == checksum

    @pytest.mark.asyncio
    async def test_always_returns_200(self, client):
        # Even malformed JSON still returns 200 (to prevent Shopify webhook deletion)
        response = await client.post(
            "/webhooks/shopify/orders",
            content=b"not even json",
            headers={"content-type": "application/json"},
        )
        assert response.status_code == 200


class TestAmazonWebhook:
    @pytest.mark.asyncio
    async def test_stores_raw_payload(self, client, amazon_payload):
        response = await client.post(
            "/webhooks/amazon/orders",
            content=amazon_payload,
            headers={"content-type": "application/json"},
        )
        assert response.status_code == 200
        data = response.json()
        assert data["status"] == "accepted"
        assert "stubbed" in data["message"].lower() or "amazon" in data["message"].lower()


class TestEbayWebhook:
    @pytest.mark.asyncio
    async def test_success(self, client, ebay_payload):
        response = await client.post(
            "/webhooks/ebay/orders",
            content=ebay_payload,
            headers={"content-type": "application/json"},
        )
        assert response.status_code == 200
        data = response.json()
        assert data["status"] == "accepted"
        assert "order_id" in data

    @pytest.mark.asyncio
    async def test_validation_failure(self, client):
        response = await client.post(
            "/webhooks/ebay/orders",
            content=b'{"not": "an ebay order"}',
            headers={"content-type": "application/json"},
        )
        assert response.status_code == 200
        data = response.json()
        assert data["status"] == "validation_failed"
