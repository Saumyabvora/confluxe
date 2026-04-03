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
    retryable_exceptions: tuple[type[Exception], ...] = (Exception,),
    on_retry: Optional[Callable[[int, Exception], Awaitable[None]]] = None,
    on_exhausted: Optional[Callable[[Exception], Awaitable[None]]] = None,
) -> T:
    """
    Retry an async operation with exponential backoff and jitter.

    coro_factory must return a NEW coroutine each call — a coroutine object
    cannot be awaited twice.
    """
    last_exception: Exception | None = None
    for attempt in range(max_attempts):
        try:
            return await coro_factory()
        except retryable_exceptions as e:
            last_exception = e
            if attempt == max_attempts - 1:
                logger.error(
                    "Retry exhausted after %d attempts: %s", max_attempts, e
                )
                if on_exhausted:
                    await on_exhausted(e)
                raise
            delay = min(
                base_delay * (2 ** attempt) + random.uniform(0, 1.0),
                max_delay,
            )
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
                retryable_exceptions=retryable_exceptions,
            )
        return wrapper

    return decorator
