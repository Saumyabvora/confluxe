import json

import pytest

from src.adapters.amazon.adapter import AmazonAdapter


@pytest.fixture
def adapter():
    return AmazonAdapter()


class TestAmazonAdapter:
    def test_channel_name(self, adapter):
        assert adapter.channel_name == "amazon"

    @pytest.mark.asyncio
    async def test_validate_valid_payload(self, adapter, amazon_payload):
        valid, error = await adapter.validate_payload(amazon_payload)
        assert valid is True
        assert error is None

    @pytest.mark.asyncio
    async def test_validate_with_payload_wrapper(self, adapter, amazon_payload_dict):
        # The fixture already has the {"payload": {...}} wrapper
        raw = json.dumps(amazon_payload_dict).encode()
        valid, error = await adapter.validate_payload(raw)
        assert valid is True

    @pytest.mark.asyncio
    async def test_validate_direct_order(self, adapter, amazon_payload_dict):
        # Pass the inner payload directly (no wrapper)
        inner = amazon_payload_dict["payload"]
        raw = json.dumps(inner).encode()
        valid, error = await adapter.validate_payload(raw)
        assert valid is True

    @pytest.mark.asyncio
    async def test_validate_invalid_json(self, adapter):
        valid, error = await adapter.validate_payload(b"not json at all")
        assert valid is False
        assert "Invalid JSON" in error

    @pytest.mark.asyncio
    async def test_validate_invalid_schema(self, adapter):
        valid, error = await adapter.validate_payload(b'{"random": "data"}')
        assert valid is False

    @pytest.mark.asyncio
    async def test_transform_raises_not_implemented(self, adapter, amazon_payload):
        with pytest.raises(NotImplementedError):
            await adapter.transform(amazon_payload)

    @pytest.mark.asyncio
    async def test_acknowledge(self, adapter):
        result = await adapter.acknowledge("407-1234567-8901234")
        assert result is True
