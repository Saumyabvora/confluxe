import asyncio
import logging
import time
from typing import Optional

logger = logging.getLogger(__name__)


class AsyncTokenBucket:
    """Core token bucket with lazy refill."""

    def __init__(self, rate: float, capacity: Optional[float] = None) -> None:
        self._rate = float(rate)
        self._capacity = float(capacity if capacity is not None else rate)
        self._tokens = self._capacity  # Start full
        self._last_refill = time.monotonic()
        self._lock = asyncio.Lock()

    async def acquire(self, tokens: float = 1.0, timeout: Optional[float] = None) -> bool:
        """Acquire tokens from the bucket, waiting if necessary until available or timeout."""
        if tokens > self._capacity:
            raise ValueError(f"Requested {tokens} exceeds capacity {self._capacity}")
        deadline = None if timeout is None else time.monotonic() + timeout
        while True:
            async with self._lock:
                self._refill()
                if self._tokens >= tokens:
                    self._tokens -= tokens
                    return True
                wait_time = (tokens - self._tokens) / self._rate
            # Lock released during sleep — other coroutines can proceed
            if deadline is not None:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return False
                wait_time = min(wait_time, remaining)
            await asyncio.sleep(wait_time)

    def _refill(self) -> None:
        now = time.monotonic()
        elapsed = now - self._last_refill
        if elapsed > 0:
            self._tokens = min(self._capacity, self._tokens + elapsed * self._rate)
            self._last_refill = now

    @property
    def available_tokens(self) -> float:
        """Return the current number of available tokens."""
        return self._tokens

    async def __aenter__(self) -> "AsyncTokenBucket":
        await self.acquire()
        return self

    async def __aexit__(self, *exc) -> None:
        pass


class AdaptiveTokenBucket(AsyncTokenBucket):
    """Extends token bucket to sync with server-reported remaining capacity."""

    async def sync_tokens(self, server_remaining: float) -> None:
        """Sync local token count with server's reported remaining capacity."""
        async with self._lock:
            self._tokens = min(self._capacity, max(0.0, server_remaining))
            self._last_refill = time.monotonic()

    async def backoff(self, seconds: float) -> None:
        """Zero tokens and wait for the specified backoff period."""
        async with self._lock:
            self._tokens = 0.0
            self._last_refill = time.monotonic()
        await asyncio.sleep(seconds)


class TokenBucketRateLimiter:
    """High-level rate limiter wrapper with logging and adapter context."""

    def __init__(self, rate: float, capacity: float, adapter_name: str = "") -> None:
        self._bucket = AdaptiveTokenBucket(rate=rate, capacity=capacity)
        self.adapter_name = adapter_name
        self.rate = rate
        self.capacity = capacity

    async def acquire(self, timeout: Optional[float] = None) -> bool:
        """Acquire a token, logging a warning on timeout."""
        acquired = await self._bucket.acquire(timeout=timeout)
        if not acquired:
            logger.warning(
                "Rate limit: token acquisition timed out for %s", self.adapter_name
            )
        return acquired

    async def sync_tokens(self, server_remaining: float) -> None:
        """Sync local token count with the server-reported remaining capacity."""
        await self._bucket.sync_tokens(server_remaining)
        logger.debug(
            "Rate limiter synced: %.1f tokens remaining for %s",
            server_remaining,
            self.adapter_name,
        )

    async def backoff(self, seconds: float) -> None:
        """Zero tokens and wait for the specified backoff period."""
        logger.warning(
            "Rate limiter backoff: %.1fs for %s", seconds, self.adapter_name
        )
        await self._bucket.backoff(seconds)

    @property
    def available_tokens(self) -> float:
        """Return the current number of available tokens."""
        return self._bucket.available_tokens
