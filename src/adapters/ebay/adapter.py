"""eBay webhook adapter."""

import json
import logging
from typing import Optional

from src.adapters.base import OrderAdapter
from src.adapters.ebay.schemas import EbayOrder
from src.adapters.ebay.transformer import transform_ebay_order
from src.domain.schemas import UnifiedOrderCreate

logger = logging.getLogger(__name__)


class EbayAdapter(OrderAdapter):
    """Adapter for eBay order webhooks."""

    @property
    def channel_name(self) -> str:
        """Return 'ebay' as the channel identifier."""
        return "ebay"

    async def validate_payload(
        self, raw_payload: bytes, *, headers: dict | None = None
    ) -> tuple[bool, Optional[str]]:
        """Validate JSON payload against eBay order schema."""
        try:
            data = json.loads(raw_payload)
            EbayOrder.model_validate(self._extract_order_data(data))
            return True, None
        except json.JSONDecodeError as e:
            return False, f"Invalid JSON: {e}"
        except Exception as e:
            return False, f"Payload validation failed: {e}"

    async def transform(self, raw_payload: bytes) -> UnifiedOrderCreate:
        """Parse and transform eBay webhook payload to unified order."""
        data = json.loads(raw_payload)
        ebay_order = EbayOrder.model_validate(self._extract_order_data(data))
        return transform_ebay_order(ebay_order)

    async def acknowledge(self, external_order_id: str) -> bool:
        """No-op - eBay considers a 200 response as acknowledgement."""
        return True

    def _extract_order_data(self, data: dict) -> dict:
        """Handle direct order payloads and simple wrapper formats."""
        if not isinstance(data, dict):
            return data
        if "orderId" in data:
            return data
        for key in ("payload", "order", "resourceData", "data"):
            value = data.get(key)
            if isinstance(value, dict):
                extracted = self._extract_order_data(value)
                if isinstance(extracted, dict) and "orderId" in extracted:
                    return extracted
        return data
