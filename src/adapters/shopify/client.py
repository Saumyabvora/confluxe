"""Async Shopify REST Admin API client with rate limiting."""

import asyncio
import logging
from typing import Any

import httpx

from src.config import Settings
from src.ingestion.rate_limiter import TokenBucketRateLimiter

logger = logging.getLogger(__name__)


class ShopifyClient:
    """HTTP client for Shopify REST Admin API with adaptive rate limiting."""

    def __init__(self, settings: Settings, rate_limiter: TokenBucketRateLimiter) -> None:
        self.base_url = (
            f"https://{settings.SHOPIFY_SHOP_DOMAIN}"
            f"/admin/api/{settings.SHOPIFY_API_VERSION}"
        )
        self.rate_limiter = rate_limiter
        self._client = httpx.AsyncClient(
            headers={"X-Shopify-Access-Token": settings.SHOPIFY_API_KEY},
            timeout=httpx.Timeout(10.0),
        )

    async def get_order(self, order_id: str) -> dict[str, Any]:
        """Fetch a single order by ID from the Shopify REST Admin API."""
        await self.rate_limiter.acquire()
        response = await self._client.get(f"{self.base_url}/orders/{order_id}.json")
        self._sync_rate_limit(response)
        response.raise_for_status()
        return response.json()["order"]

    async def list_orders(self, params: dict | None = None) -> list[dict[str, Any]]:
        """Fetch orders with optional query parameters."""
        await self.rate_limiter.acquire()
        response = await self._client.get(
            f"{self.base_url}/orders.json", params=params or {}
        )
        self._sync_rate_limit(response)
        response.raise_for_status()
        return response.json()["orders"]

    def _sync_rate_limit(self, response: httpx.Response) -> None:
        """Parse X-Shopify-Shop-Api-Call-Limit header and sync local bucket."""
        header = response.headers.get("X-Shopify-Shop-Api-Call-Limit")
        if header:
            try:
                current, capacity = header.split("/")
                remaining = int(capacity) - int(current)
                asyncio.create_task(self.rate_limiter.sync_tokens(remaining))
            except (ValueError, TypeError):
                logger.debug("Could not parse rate limit header: %s", header)

    async def close(self) -> None:
        """Close the underlying HTTP client connection."""
        await self._client.aclose()
