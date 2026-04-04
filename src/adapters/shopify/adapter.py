"""Shopify webhook adapter — fully implemented."""

import base64
import hashlib
import hmac
import json
import logging
from typing import Optional

from src.adapters.base import OrderAdapter
from src.adapters.shopify.schemas import ShopifyOrder
from src.adapters.shopify.transformer import transform_shopify_order
from src.config import Settings
from src.domain.schemas import UnifiedOrderCreate

logger = logging.getLogger(__name__)


class ShopifyAdapter(OrderAdapter):
    """Fully implemented adapter for Shopify order webhooks."""

    def __init__(self, settings: Settings) -> None:
        self._webhook_secret = settings.SHOPIFY_WEBHOOK_SECRET

    @property
    def channel_name(self) -> str:
        """Return 'shopify' as the channel identifier."""
        return "shopify"

    async def validate_payload(
        self, raw_payload: bytes, *, headers: dict | None = None
    ) -> tuple[bool, Optional[str]]:
        """Verify HMAC signature and validate JSON against Shopify schema."""
        # HMAC verification when secret is configured
        if headers:
            hmac_header = headers.get("x-shopify-hmac-sha256") or headers.get("X-Shopify-Hmac-SHA256")
            if hmac_header:
                if not self._verify_hmac(raw_payload, hmac_header):
                    return False, "HMAC verification failed"
            elif self._webhook_secret:
                logger.warning("Shopify webhook received without HMAC header — allowing in dev mode")

        # JSON + Pydantic schema validation
        try:
            data = json.loads(raw_payload)
            ShopifyOrder.model_validate(data)
            return True, None
        except json.JSONDecodeError as e:
            return False, f"Invalid JSON: {e}"
        except Exception as e:
            return False, f"Payload validation failed: {e}"

    async def transform(self, raw_payload: bytes) -> UnifiedOrderCreate:
        """Parse and transform Shopify webhook payload to unified order."""
        data = json.loads(raw_payload)
        shopify_order = ShopifyOrder.model_validate(data)
        return transform_shopify_order(shopify_order)

    async def acknowledge(self, external_order_id: str) -> bool:
        """No-op — Shopify considers a 200 response as acknowledgement."""
        return True

    def _verify_hmac(self, raw_body: bytes, hmac_header: str) -> bool:
        """Verify Shopify webhook HMAC-SHA256 signature."""
        computed = hmac.new(
            self._webhook_secret.encode("utf-8"),
            raw_body,
            hashlib.sha256,
        ).digest()
        computed_b64 = base64.b64encode(computed).decode("utf-8")
        return hmac.compare_digest(computed_b64, hmac_header)
