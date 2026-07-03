import asyncio
import functools
import logging
import random
from collections.abc import Awaitable, Callable
from typing import Optional, TypeVar

logger = logging.getLogger(__name__)

T = TypeVar("T")


async def with_retry(
    coro_factory: Callable[[], Awaitable[T]],
    *,
    max_attempts: int = 5,
    base_delay: float = 1.0,
    max_delay: float = 60.0,
    per_attempt_timeout: Optional[float] = None,
    retryable_exceptions: tuple[type[Exception], ...] = (Exception,),
    on_retry: Optional[Callable[[int, Exception], Awaitable[None]]] = None,
    on_exhausted: Optional[Callable[[Exception], Awaitable[None]]] = None,
) -> T:
    """
    Retry an async operation with exponential backoff and full jitter.

    coro_factory must return a NEW coroutine each call — a coroutine object
    cannot be awaited twice.

    If per_attempt_timeout is set, each individual attempt is bounded by that
    many seconds; a timed-out attempt raises asyncio.TimeoutError, which is
    retried like any other retryable exception.
    """
    if per_attempt_timeout is not None:
        caught_exceptions = retryable_exceptions + (asyncio.TimeoutError,)
    else:
        caught_exceptions = retryable_exceptions
    last_exception: Exception | None = None
    for attempt in range(max_attempts):
        try:
            if per_attempt_timeout is not None:
                return await asyncio.wait_for(coro_factory(), per_attempt_timeout)
            return await coro_factory()
        except caught_exceptions as e:
            last_exception = e
            if attempt == max_attempts - 1:
                logger.error(
                    "Retry exhausted after %d attempts: %s", max_attempts, e
                )
                if on_exhausted:
                    await on_exhausted(e)
                raise
            # Full jitter (AWS "Exponential Backoff And Jitter"): spread retries
            # across the window to avoid a synchronized thundering herd.
            backoff = min(base_delay * (2 ** attempt), max_delay)
            delay = random.uniform(0, backoff)
            logger.warning(
                "Retry %d/%d after %.2fs: %s",
                attempt + 1,
                max_attempts,
                delay,
                e,
            )
            if on_retry:
                await on_retry(attempt + 1, e)
            await asyncio.sleep(delay)
    # Should not reach here, but satisfies type checker
    raise last_exception  # type: ignore[misc]


def retryable(
    max_attempts: int = 5,
    base_delay: float = 1.0,
    max_delay: float = 60.0,
    per_attempt_timeout: Optional[float] = None,
    retryable_exceptions: tuple[type[Exception], ...] = (Exception,),
):
    """Decorator form of with_retry."""

    def decorator(func: Callable[..., Awaitable[T]]) -> Callable[..., Awaitable[T]]:
        @functools.wraps(func)
        async def wrapper(*args, **kwargs) -> T:
            return await with_retry(
                lambda: func(*args, **kwargs),
                max_attempts=max_attempts,
                base_delay=base_delay,
                max_delay=max_delay,
                per_attempt_timeout=per_attempt_timeout,
                retryable_exceptions=retryable_exceptions,
            )
        return wrapper

    return decorator
