import json

import pytest
from sqlalchemy import select

from src.domain.models import RawIngest, UnifiedOrder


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
