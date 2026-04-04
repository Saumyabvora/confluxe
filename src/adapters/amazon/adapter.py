import json
import logging
from typing import Optional

from src.adapters.amazon.schemas import AmazonOrder
from src.adapters.amazon.transformer import transform_amazon_order
from src.domain.schemas import UnifiedOrderCreate

logger = logging.getLogger(__name__)

# Import or define base
try:
    from src.adapters.base import OrderAdapter
except ImportError:
    from abc import ABC, abstractmethod
    class OrderAdapter(ABC):
        @property
        @abstractmethod
        def channel_name(self) -> str: pass
        @abstractmethod
        async def validate_payload(self, raw_payload: bytes, *, headers: dict | None = None) -> tuple[bool, Optional[str]]: pass
        @abstractmethod
        async def transform(self, raw_payload: bytes) -> UnifiedOrderCreate: pass
        @abstractmethod
        async def acknowledge(self, external_order_id: str) -> bool: pass


class AmazonAdapter(OrderAdapter):
    """Stubbed adapter for Amazon SP-API orders."""

    @property
    def channel_name(self) -> str:
        """Return 'amazon' as the channel identifier."""
        return "amazon"

    async def validate_payload(
        self, raw_payload: bytes, *, headers: dict | None = None
    ) -> tuple[bool, Optional[str]]:
        """Validate JSON payload against Amazon SP-API schema."""
        # Production: verify SNS message signature
        try:
            data = json.loads(raw_payload)
            # Handle SP-API wrapper format
            order_data = data.get("payload", data)
            AmazonOrder.model_validate(order_data)
            return True, None
        except json.JSONDecodeError as e:
            return False, f"Invalid JSON: {e}"
        except Exception as e:
            return False, f"Amazon payload validation failed: {e}"

    async def transform(self, raw_payload: bytes) -> UnifiedOrderCreate:
        """Transform Amazon order to unified model (stubbed)."""
        data = json.loads(raw_payload)
        order_data = data.get("payload", data)
        amazon_order = AmazonOrder.model_validate(order_data)
        return transform_amazon_order(amazon_order)

    async def acknowledge(self, external_order_id: str) -> bool:
        """No-op — Amazon does not require explicit acknowledgement."""
        # Amazon SP-API does not require explicit webhook acknowledgement
        return True
