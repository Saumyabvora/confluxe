import asyncio
from unittest.mock import AsyncMock

import pytest

from src.ingestion.retry import with_retry
from src.ingestion import retry as retry_module


class TestRetry:
    @pytest.mark.asyncio
    async def test_succeeds_first_try(self):
        mock = AsyncMock(return_value="ok")
        result = await with_retry(mock, max_attempts=3)
        assert result == "ok"
        assert mock.call_count == 1

    @pytest.mark.asyncio
    async def test_retries_on_transient_error(self):
        call_count = 0

        async def flaky():
            nonlocal call_count
            call_count += 1
            if call_count < 3:
                raise ValueError("transient")
            return "success"

        result = await with_retry(
            flaky,
            max_attempts=5,
            base_delay=0.01,
            retryable_exceptions=(ValueError,),
        )
        assert result == "success"
        assert call_count == 3

    @pytest.mark.asyncio
    async def test_respects_max_attempts(self):
        mock = AsyncMock(side_effect=ValueError("always fails"))
        with pytest.raises(ValueError):
            await with_retry(
                mock,
                max_attempts=3,
                base_delay=0.01,
                retryable_exceptions=(ValueError,),
            )
        assert mock.call_count == 3

    @pytest.mark.asyncio
    async def test_non_retryable_error(self):
        mock = AsyncMock(side_effect=TypeError("not retryable"))
        with pytest.raises(TypeError):
            await with_retry(
                mock,
                max_attempts=5,
                base_delay=0.01,
                retryable_exceptions=(ValueError,),
            )
        assert mock.call_count == 1

    @pytest.mark.asyncio
    async def test_callbacks_called(self):
        on_retry = AsyncMock()
        on_exhausted = AsyncMock()
        mock = AsyncMock(side_effect=ValueError("fail"))

        with pytest.raises(ValueError):
            await with_retry(
                mock,
                max_attempts=3,
                base_delay=0.01,
                retryable_exceptions=(ValueError,),
                on_retry=on_retry,
                on_exhausted=on_exhausted,
            )

        assert on_retry.call_count == 2  # Called for attempts 1 and 2 (not the final failure)
        assert on_exhausted.call_count == 1


class TestPerAttemptTimeout:
    @pytest.mark.asyncio
    async def test_slow_attempt_times_out_and_retries(self):
        # First attempt hangs past the per-attempt timeout; second attempt is
        # fast and succeeds. The timeout must be treated as retryable.
        call_count = 0

        async def sometimes_slow():
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                await asyncio.sleep(5)  # far longer than the per-attempt timeout
            return "recovered"

        result = await with_retry(
            sometimes_slow,
            max_attempts=3,
            base_delay=0.01,
            per_attempt_timeout=0.05,
            retryable_exceptions=(ValueError,),
        )
        assert result == "recovered"
        assert call_count == 2

    @pytest.mark.asyncio
    async def test_all_attempts_time_out_raises_timeout(self):
        call_count = 0

        async def always_slow():
            nonlocal call_count
            call_count += 1
            await asyncio.sleep(5)

        with pytest.raises(asyncio.TimeoutError):
            await with_retry(
                always_slow,
                max_attempts=3,
                base_delay=0.01,
                per_attempt_timeout=0.05,
            )
        assert call_count == 3

    @pytest.mark.asyncio
    async def test_no_timeout_when_unset_allows_slow_success(self):
        # Without per_attempt_timeout, a slow-but-successful attempt is not
        # cut short and asyncio.TimeoutError is NOT silently swallowed.
        async def slow_ok():
            await asyncio.sleep(0.05)
            return "done"

        result = await with_retry(slow_ok, max_attempts=2, base_delay=0.01)
        assert result == "done"


class TestFullJitterBackoff:
    @pytest.mark.asyncio
    async def test_delay_never_exceeds_capped_backoff(self, monkeypatch):
        # Capture the delay handed to asyncio.sleep on every retry and prove it
        # stays within the full-jitter window [0, min(base*2**attempt, max_delay)]
        # and is therefore always capped by max_delay.
        sleeps: list[float] = []

        async def fake_sleep(d):
            sleeps.append(d)

        monkeypatch.setattr(retry_module.asyncio, "sleep", fake_sleep)

        base_delay = 1.0
        max_delay = 10.0
        max_attempts = 8
        mock = AsyncMock(side_effect=ValueError("always"))
        with pytest.raises(ValueError):
            await with_retry(
                mock,
                max_attempts=max_attempts,
                base_delay=base_delay,
                max_delay=max_delay,
                retryable_exceptions=(ValueError,),
            )

        assert len(sleeps) == max_attempts - 1
        for attempt, delay in enumerate(sleeps):
            window = min(base_delay * (2 ** attempt), max_delay)
            assert 0.0 <= delay <= window
            assert delay <= max_delay  # cap holds even at high attempt counts
