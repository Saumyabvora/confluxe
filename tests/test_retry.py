import asyncio
from unittest.mock import AsyncMock

import pytest

from src.ingestion.retry import with_retry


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
