"""Ingestion engine — orchestrates raw ingest, validation, transformation, and persistence."""

import hashlib
import logging
import uuid
from datetime import datetime, timezone

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from src.adapters.base import OrderAdapter
from src.domain.enums import (
    EventSource,
    EventType,
    ExceptionType,
    ProcessingStatus,
    Severity,
    SourceChannel,
)
from src.domain.exceptions import DuplicateIngestError, IngestionError, ValidationError
from src.domain.models import UnifiedOrder
from src.domain.schemas import OrderEventCreate, RawIngestCreate
from src.domain.service import OrderService

logger = logging.getLogger(__name__)

# Map source channel string to EventSource for event creation
_EVENT_SOURCE_MAP = {
    "shopify": EventSource.SHOPIFY_WEBHOOK,
    "amazon": EventSource.AMAZON_WEBHOOK,
    "legacy_3pl": EventSource.LEGACY_3PL_POLL,
}


class IngestionEngine:
    """
    Orchestrates the full ingestion pipeline:
    raw payload -> store raw -> deduplicate -> validate -> transform -> persist order.

    Every step creates OrderEvent entries for auditability.
    Raw payload is persisted in a separate session for durability.
    """

    def __init__(
        self,
        order_service: OrderService,
        session_factory: async_sessionmaker,
    ) -> None:
        self.order_service = order_service
        self.session_factory = session_factory
        self._adapters: dict[str, OrderAdapter] = {}

    def register_adapter(self, adapter: OrderAdapter) -> None:
        """Register a channel adapter in the routing registry."""
        self._adapters[adapter.channel_name] = adapter
        logger.info("Registered adapter: %s", adapter.channel_name)

    async def ingest(
        self,
        session: AsyncSession,
        source_channel: str,
        raw_payload: bytes,
        content_type: str = "application/json",
        headers: dict | None = None,
    ) -> UnifiedOrder:
        """Execute the full ingestion pipeline: store raw -> validate -> transform -> persist."""
        correlation_id = str(uuid.uuid4())
        event_source = _EVENT_SOURCE_MAP.get(source_channel, EventSource.SYSTEM)
        checksum = hashlib.sha256(raw_payload).hexdigest()

        # Step 1: Persist raw ingest in SEPARATE session for durability
        # This survives even if the main transaction rolls back
        raw_ingest = await self._persist_raw_ingest(
            source_channel=source_channel,
            raw_payload=raw_payload,
            content_type=content_type,
            checksum=checksum,
        )

        # Step 2: Check for duplicates
        if await self.order_service.check_duplicate(session, checksum, exclude_id=raw_ingest.id):
            logger.info("Duplicate payload detected (checksum=%s)", checksum[:12])
            raise DuplicateIngestError(
                "Duplicate payload detected", adapter_name=source_channel
            )

        # Step 3: Look up adapter
        adapter = self._adapters.get(source_channel)
        if not adapter:
            raise IngestionError(
                f"No adapter registered for channel: {source_channel}",
                adapter_name=source_channel,
            )

        # Step 4: INGESTION_STARTED event
        await self.order_service.create_event(
            session,
            OrderEventCreate(
                event_type=EventType.INGESTION_STARTED,
                source=event_source,
                severity=Severity.INFO,
                title=f"Ingestion started from {source_channel}",
                metadata={"correlation_id": correlation_id, "adapter_name": source_channel},
            ),
        )

        try:
            # Step 5: Validate
            is_valid, error_msg = await adapter.validate_payload(raw_payload, headers=headers)
            if not is_valid:
                await self._mark_raw_ingest_failed(raw_ingest.id, error_msg or "Validation failed")
                await self.order_service.create_event(
                    session,
                    OrderEventCreate(
                        event_type=EventType.VALIDATION_FAILED,
                        source=event_source,
                        severity=Severity.ERROR,
                        title="Payload validation failed",
                        detail=error_msg or "",
                        exception_type=ExceptionType.VALIDATION_ERROR,
                        metadata={"correlation_id": correlation_id},
                    ),
                )
                await session.flush()
                raise ValidationError(
                    error_msg or "Validation failed", adapter_name=source_channel
                )

            await self.order_service.create_event(
                session,
                OrderEventCreate(
                    event_type=EventType.VALIDATION_PASSED,
                    source=event_source,
                    severity=Severity.INFO,
                    title="Payload validation passed",
                    metadata={"correlation_id": correlation_id},
                ),
            )

            # Step 6: Transform
            unified_order_data = await adapter.transform(raw_payload)

            await self.order_service.create_event(
                session,
                OrderEventCreate(
                    event_type=EventType.TRANSFORMATION_COMPLETED,
                    source=event_source,
                    severity=Severity.INFO,
                    title="Transformation completed",
                    metadata={"correlation_id": correlation_id},
                ),
            )

            # Step 7: Persist order
            order = await self.order_service.create_order(session, unified_order_data)

            # Step 8: Link raw ingest to order
            await self.order_service.link_raw_ingest_to_order(session, raw_ingest.id, order.id)

            # Step 9: Update raw ingest status
            await self._mark_raw_ingest_processed(raw_ingest.id)

            # Step 10: INGESTION_COMPLETED event (linked to order)
            await self.order_service.create_event(
                session,
                OrderEventCreate(
                    order_id=order.id,
                    event_type=EventType.INGESTION_COMPLETED,
                    source=event_source,
                    severity=Severity.INFO,
                    title=f"Order {order.external_order_id} ingested successfully",
                    metadata={"correlation_id": correlation_id},
                ),
            )

            await session.commit()
            return order

        except (ValidationError, IngestionError):
            await session.rollback()
            raise
        except Exception as e:
            await session.rollback()
            await self._mark_raw_ingest_failed(raw_ingest.id, str(e))
            logger.exception("Unexpected ingestion failure for %s", source_channel)
            raise IngestionError(
                f"Ingestion failed: {e}", adapter_name=source_channel
            ) from e

    async def _persist_raw_ingest(
        self,
        source_channel: str,
        raw_payload: bytes,
        content_type: str,
        checksum: str,
    ) -> "RawIngest":
        """Persist raw payload in a separate session for durability."""
        async with self.session_factory() as sep_session:
            raw_ingest = await self.order_service.create_raw_ingest(
                sep_session,
                RawIngestCreate(
                    source_channel=SourceChannel(source_channel),
                    raw_payload=raw_payload.decode("utf-8", errors="replace"),
                    content_type=content_type,
                    checksum=checksum,
                ),
            )
            await sep_session.commit()
            return raw_ingest

    async def _mark_raw_ingest_failed(self, raw_ingest_id, error_message: str) -> None:
        async with self.session_factory() as sep_session:
            from src.domain.models import RawIngest

            result = await sep_session.get(RawIngest, raw_ingest_id)
            if result:
                result.processing_status = ProcessingStatus.FAILED
                result.error_message = error_message
                await sep_session.commit()

    async def _mark_raw_ingest_processed(self, raw_ingest_id) -> None:
        async with self.session_factory() as sep_session:
            from src.domain.models import RawIngest

            result = await sep_session.get(RawIngest, raw_ingest_id)
            if result:
                result.processing_status = ProcessingStatus.PROCESSED
                await sep_session.commit()
