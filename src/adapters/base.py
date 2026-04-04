"""Abstract base class for all order channel adapters."""

from abc import ABC, abstractmethod
from typing import Optional

from src.domain.schemas import UnifiedOrderCreate


class OrderAdapter(ABC):
    """
    Base class that every channel adapter must implement.

    Subclasses handle:
    1. Payload validation (schema + authenticity checks)
    2. Transformation to unified order model
    3. Acknowledgement back to the source system
    """

    @property
    @abstractmethod
    def channel_name(self) -> str:
        """Return the canonical channel name (e.g. 'amazon', 'legacy_3pl')."""
        ...

    @abstractmethod
    async def validate_payload(
        self,
        raw_payload: bytes,
        *,
        headers: dict | None = None,
    ) -> tuple[bool, Optional[str]]:
        """
        Validate an incoming raw payload.

        Returns (True, None) on success, or (False, error_message) on failure.
        """
        ...

    @abstractmethod
    async def transform(self, raw_payload: bytes) -> UnifiedOrderCreate:
        """Transform a validated raw payload into the unified order model."""
        ...

    @abstractmethod
    async def acknowledge(self, external_order_id: str) -> bool:
        """
        Send an acknowledgement to the source system.

        Returns True if acknowledged successfully (or if the channel
        does not require acknowledgement).
        """
        ...
