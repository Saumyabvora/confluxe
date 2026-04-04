import pytest
from unittest.mock import AsyncMock, patch

import httpx

from src.adapters.shopify.client import ShopifyClient
from src.config import Settings
from src.ingestion.rate_limiter import TokenBucketRateLimiter


@pytest.fixture
def rate_limiter():
    limiter = TokenBucketRateLimiter(rate=2.0, capacity=40.0, adapter_name="shopify")
    return limiter


@pytest.fixture
def settings():
    return Settings(
        SHOPIFY_SHOP_DOMAIN="test-shop.myshopify.com",
        SHOPIFY_API_KEY="test-key",
        SHOPIFY_API_VERSION="2024-01",
    )


@pytest.fixture
def client(settings, rate_limiter):
    return ShopifyClient(settings, rate_limiter)


class TestShopifyClient:
    @pytest.mark.asyncio
    async def test_get_order(self, client, httpx_mock):
        httpx_mock.add_response(
            url="https://test-shop.myshopify.com/admin/api/2024-01/orders/123.json",
            json={"order": {"id": 123, "name": "#1001"}},
        )
        order = await client.get_order("123")
        assert order["id"] == 123

    @pytest.mark.asyncio
    async def test_list_orders(self, client, httpx_mock):
        httpx_mock.add_response(
            url="https://test-shop.myshopify.com/admin/api/2024-01/orders.json",
            json={"orders": [{"id": 1}, {"id": 2}]},
        )
        orders = await client.list_orders()
        assert len(orders) == 2

    @pytest.mark.asyncio
    async def test_rate_limit_header_sync(self, client, httpx_mock):
        httpx_mock.add_response(
            url="https://test-shop.myshopify.com/admin/api/2024-01/orders/456.json",
            json={"order": {"id": 456}},
            headers={"X-Shopify-Shop-Api-Call-Limit": "10/40"},
        )
        await client.get_order("456")
        # After sync, remaining should be 40-10=30
        # Give the background task a moment
        import asyncio
        await asyncio.sleep(0.05)
        assert client.rate_limiter.available_tokens == 30.0

    @pytest.mark.asyncio
    async def test_http_error_raises(self, client, httpx_mock):
        httpx_mock.add_response(
            url="https://test-shop.myshopify.com/admin/api/2024-01/orders/999.json",
            status_code=404,
        )
        with pytest.raises(httpx.HTTPStatusError):
            await client.get_order("999")

    @pytest.mark.asyncio
    async def test_close(self, client):
        await client.close()
        # Verify the internal client is closed
        assert client._client.is_closed

    @pytest.mark.asyncio
    async def test_request_includes_auth_header(self, client, httpx_mock):
        httpx_mock.add_response(
            url="https://test-shop.myshopify.com/admin/api/2024-01/orders.json",
            json={"orders": []},
        )
        await client.list_orders()
        request = httpx_mock.get_request()
        assert request.headers["x-shopify-access-token"] == "test-key"
