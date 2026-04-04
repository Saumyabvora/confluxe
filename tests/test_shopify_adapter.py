import base64
import hashlib
import hmac
import json

import pytest

from src.adapters.shopify.adapter import ShopifyAdapter
from src.config import Settings
from src.domain.schemas import UnifiedOrderCreate


@pytest.fixture
def adapter():
    return ShopifyAdapter(Settings(SHOPIFY_WEBHOOK_SECRET="test-secret"))


@pytest.fixture
def adapter_no_secret():
    return ShopifyAdapter(Settings(SHOPIFY_WEBHOOK_SECRET=""))


def _compute_hmac(payload: bytes, secret: str) -> str:
    digest = hmac.new(secret.encode("utf-8"), payload, hashlib.sha256).digest()
    return base64.b64encode(digest).decode("utf-8")


class TestShopifyAdapter:
    def test_channel_name(self, adapter):
        assert adapter.channel_name == "shopify"

    @pytest.mark.asyncio
    async def test_validate_valid_payload(self, adapter, shopify_payload):
        valid, error = await adapter.validate_payload(shopify_payload)
        assert valid is True
        assert error is None

    @pytest.mark.asyncio
    async def test_validate_invalid_json(self, adapter):
        valid, error = await adapter.validate_payload(b"not json")
        assert valid is False
        assert "Invalid JSON" in error

    @pytest.mark.asyncio
    async def test_validate_invalid_schema(self, adapter):
        valid, error = await adapter.validate_payload(b'{"key": "value"}')
        assert valid is False
        assert "validation failed" in error.lower() or "validation" in error.lower()

    @pytest.mark.asyncio
    async def test_hmac_valid(self, adapter, shopify_payload):
        hmac_value = _compute_hmac(shopify_payload, "test-secret")
        headers = {"x-shopify-hmac-sha256": hmac_value}
        valid, error = await adapter.validate_payload(shopify_payload, headers=headers)
        assert valid is True

    @pytest.mark.asyncio
    async def test_hmac_invalid(self, adapter, shopify_payload):
        headers = {"x-shopify-hmac-sha256": "wrong-hmac-value"}
        valid, error = await adapter.validate_payload(shopify_payload, headers=headers)
        assert valid is False
        assert "HMAC" in error

    @pytest.mark.asyncio
    async def test_hmac_missing_no_secret(self, adapter_no_secret, shopify_payload):
        # No HMAC header + no secret configured = allow (dev mode)
        valid, error = await adapter_no_secret.validate_payload(shopify_payload)
        assert valid is True

    @pytest.mark.asyncio
    async def test_hmac_missing_with_secret(self, adapter, shopify_payload):
        # No HMAC header but secret configured = still allow (warning logged)
        headers = {"content-type": "application/json"}
        valid, error = await adapter.validate_payload(shopify_payload, headers=headers)
        assert valid is True

    @pytest.mark.asyncio
    async def test_transform(self, adapter, shopify_payload):
        result = await adapter.transform(shopify_payload)
        assert isinstance(result, UnifiedOrderCreate)
        assert result.source_channel.value == "shopify"

    @pytest.mark.asyncio
    async def test_acknowledge(self, adapter):
        result = await adapter.acknowledge("12345")
        assert result is True
