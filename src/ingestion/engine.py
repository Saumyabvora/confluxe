"""Ingestion engine — orchestrates raw ingest, validation, transformation, and persistence."""

import hashlib
import logging
import uuid

from sqlalchemy.exc import IntegrityError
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
from src.domain.models import RawIngest, UnifiedOrder
from src.domain.schemas import OrderEventCreate, RawIngestCreate
from src.domain.service import OrderService

logger = logging.getLogger(__name__)

# Map source channel string to EventSource for event creation
_EVENT_SOURCE_MAP = {
    "shopify": EventSource.SHOPIFY_WEBHOOK,
    "amazon": EventSource.AMAZON_WEBHOOK,
    "ebay": EventSource.EBAY_WEBHOOK,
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

        # Step 1: Persist raw ingest immediately for durability.
        # This uses a separate transaction so validation failures cannot roll
        # back the audit record.
        raw_ingest = await self._persist_raw_ingest(
            source_channel=source_channel,
            raw_payload=raw_payload,
            content_type=content_type,
            checksum=checksum,
        )

        # Step 2: Look up adapter
        adapter = self._adapters.get(source_channel)
        if not adapter:
            raise IngestionError(
                f"No adapter registered for channel: {source_channel}",
                adapter_name=source_channel,
            )

        trace_metadata = self._build_trace_metadata(
            correlation_id=correlation_id,
            source_channel=source_channel,
            raw_ingest_id=raw_ingest.id,
            checksum=checksum,
        )

        try:
            # Step 3: Validate before opening the main order transaction.
            is_valid, error_msg = await adapter.validate_payload(raw_payload, headers=headers)
            if not is_valid:
                failure_message = error_msg or "Validation failed"
                await self._record_validation_failure(
                    raw_ingest_id=raw_ingest.id,
                    event_source=event_source,
                    error_message=failure_message,
                    trace_metadata=trace_metadata,
                )
                raise ValidationError(failure_message, adapter_name=source_channel)

            # Step 4: INGESTION_STARTED event
            await self.order_service.create_event(
                session,
                OrderEventCreate(
                    event_type=EventType.INGESTION_STARTED,
                    source=event_source,
                    severity=Severity.INFO,
                    title=f"Ingestion started from {source_channel}",
                    metadata=trace_metadata,
                ),
            )

            await self.order_service.create_event(
                session,
                OrderEventCreate(
                    event_type=EventType.VALIDATION_PASSED,
                    source=event_source,
                    severity=Severity.INFO,
                    title="Payload validation passed",
                    metadata=trace_metadata,
                ),
            )

            # Step 5: Transform
            unified_order_data = await adapter.transform(raw_payload)

            await self.order_service.create_event(
                session,
                OrderEventCreate(
                    event_type=EventType.TRANSFORMATION_COMPLETED,
                    source=event_source,
                    severity=Severity.INFO,
                    title="Transformation completed",
                    metadata=self._build_trace_metadata(
                        correlation_id=correlation_id,
                        source_channel=source_channel,
                        raw_ingest_id=raw_ingest.id,
                        checksum=checksum,
                        external_order_id=unified_order_data.external_order_id,
                    ),
                ),
            )

            # Step 6: Persist order
            order = await self.order_service.create_order(session, unified_order_data)

            # Step 7: Link raw ingest to order
            await self.order_service.link_raw_ingest_to_order(session, raw_ingest.id, order.id)

            # Step 8: Update raw ingest status
            persisted_raw_ingest = await session.get(RawIngest, raw_ingest.id)
            if persisted_raw_ingest:
                persisted_raw_ingest.processing_status = ProcessingStatus.PROCESSED

            # Step 9: INGESTION_COMPLETED event (linked to order)
            await self.order_service.create_event(
                session,
                OrderEventCreate(
                    order_id=order.id,
                    event_type=EventType.INGESTION_COMPLETED,
                    source=event_source,
                    severity=Severity.INFO,
                    title=f"Order {order.external_order_id} ingested successfully",
                    metadata=self._build_trace_metadata(
                        correlation_id=correlation_id,
                        source_channel=source_channel,
                        raw_ingest_id=raw_ingest.id,
                        checksum=checksum,
                        order_id=order.id,
                        external_order_id=order.external_order_id,
                    ),
                ),
            )

            await session.commit()
            return order

        except (ValidationError, IngestionError):
            await session.rollback()
            raise
        except Exception as e:
            await session.rollback()
            logger.exception("Unexpected ingestion failure for %s", source_channel)
            raise IngestionError(
                f"Ingestion failed: {e}", adapter_name=source_channel
            ) from e

    async def _record_validation_failure(
        self,
        *,
        raw_ingest_id: uuid.UUID,
        event_source: EventSource,
        error_message: str,
        trace_metadata: dict,
    ) -> None:
        """Durably mark the raw ingest failed and persist the validation exception."""
        async with self.session_factory() as durable_session:
            raw_ingest = await durable_session.get(RawIngest, raw_ingest_id)
            if raw_ingest is not None:
                raw_ingest.processing_status = ProcessingStatus.FAILED
                raw_ingest.error_message = error_message

            await self.order_service.create_event(
                durable_session,
                OrderEventCreate(
                    event_type=EventType.VALIDATION_FAILED,
                    source=event_source,
                    severity=Severity.ERROR,
                    title="Payload validation failed",
                    detail=error_message,
                    exception_type=ExceptionType.VALIDATION_ERROR,
                    metadata=trace_metadata,
                ),
            )
            await durable_session.commit()

    async def _persist_raw_ingest(
        self,
        source_channel: str,
        raw_payload: bytes,
        content_type: str,
        checksum: str,
    ) -> RawIngest:
        """Persist raw payload in its own transaction before risky processing."""
        async with self.session_factory() as durable_session:
            try:
                raw_ingest = await self.order_service.create_raw_ingest(
                    durable_session,
                    RawIngestCreate(
                        source_channel=SourceChannel(source_channel),
                        raw_payload=raw_payload.decode("utf-8", errors="replace"),
                        content_type=content_type,
                        checksum=checksum,
                    ),
                )
                await durable_session.commit()
                return raw_ingest
            except IntegrityError as exc:
                await durable_session.rollback()
                logger.info("Duplicate payload detected (checksum=%s)", checksum[:12])
                raise DuplicateIngestError(
                    "Duplicate payload detected", adapter_name=source_channel
                ) from exc

    def _build_trace_metadata(
        self,
        *,
        correlation_id: str,
        source_channel: str,
        raw_ingest_id: uuid.UUID,
        checksum: str,
        order_id: uuid.UUID | None = None,
        external_order_id: str | None = None,
    ) -> dict[str, str]:
        metadata = {
            "correlation_id": correlation_id,
            "raw_ingest_id": str(raw_ingest_id),
            "source_channel": source_channel,
            "adapter_name": source_channel,
            "checksum": checksum,
        }
        if order_id is not None:
            metadata["order_id"] = str(order_id)
        if external_order_id is not None:
            metadata["external_order_id"] = external_order_id
        return metadata
