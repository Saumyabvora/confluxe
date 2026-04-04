import asyncio
import time

import pytest

from src.ingestion.rate_limiter import AsyncTokenBucket, TokenBucketRateLimiter


class TestAsyncTokenBucket:
    @pytest.mark.asyncio
    async def test_acquire_within_capacity(self):
        bucket = AsyncTokenBucket(rate=10.0, capacity=10.0)
        assert await bucket.acquire() is True

    @pytest.mark.asyncio
    async def test_tokens_deplete(self):
        bucket = AsyncTokenBucket(rate=1.0, capacity=2.0)
        assert await bucket.acquire() is True
        assert await bucket.acquire() is True
        # Third should timeout since we only had 2 tokens
        assert await bucket.acquire(timeout=0.1) is False

    @pytest.mark.asyncio
    async def test_tokens_replenish(self):
        bucket = AsyncTokenBucket(rate=100.0, capacity=2.0)
        await bucket.acquire()
        await bucket.acquire()
        # Wait a bit for replenishment (100/sec rate)
        await asyncio.sleep(0.05)
        assert await bucket.acquire(timeout=0.1) is True

    @pytest.mark.asyncio
    async def test_exceeds_capacity_raises(self):
        bucket = AsyncTokenBucket(rate=1.0, capacity=1.0)
        with pytest.raises(ValueError, match="exceeds capacity"):
            await bucket.acquire(tokens=5.0)


class TestTokenBucketRateLimiter:
    @pytest.mark.asyncio
    async def test_sync_tokens(self):
        limiter = TokenBucketRateLimiter(rate=2.0, capacity=40.0, adapter_name="test")
        await limiter.sync_tokens(5.0)
        assert limiter.available_tokens == 5.0

    @pytest.mark.asyncio
    async def test_backoff(self):
        limiter = TokenBucketRateLimiter(rate=2.0, capacity=40.0, adapter_name="test")
        await limiter.backoff(0.01)
        # After backoff, tokens should be near 0 (plus tiny refill during sleep)
        assert limiter.available_tokens < 1.0
