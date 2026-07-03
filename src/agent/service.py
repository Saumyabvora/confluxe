import logging
from datetime import datetime, timezone
from uuid import UUID

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from src.agent.schemas import (
    NEXT_STEP_HINTS,
    SUGGESTED_ACTIONS,
    EnrichedExceptionView,
    EventTimelineEntry,
    ExceptionSummary,
    OrderContextView,
    OrderSummary,
)
from src.domain.enums import (
    EventType,
    ExceptionType,
    OrderStatus,
    Severity,
    SourceChannel,
)
from src.domain.models import OrderEvent, RawIngest, UnifiedOrder
from src.domain.schemas import OrderEventCreate
from src.domain.service import OrderService

logger = logging.getLogger(__name__)


class AgentService:
    """Query layer for AI agent consumption -- enriched exceptions and order context."""

    def __init__(self, order_service: OrderService) -> None:
        self.order_service = order_service

    async def get_open_exceptions(
        self,
        session: AsyncSession,
        severity: Severity | None = None,
        exception_type: ExceptionType | None = None,
        source_channel: SourceChannel | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[EnrichedExceptionView]:
        """Return unresolved exceptions with full context for agent reasoning."""
        query = (
            select(OrderEvent)
            .where(OrderEvent.exception_type.isnot(None))
            .where(OrderEvent.resolved == False)  # noqa: E712
            .order_by(OrderEvent.created_at.desc())
        )

        if severity:
            query = query.where(OrderEvent.severity == severity)
        if exception_type:
            query = query.where(OrderEvent.exception_type == exception_type)

        query = query.offset(offset).limit(limit)
        result = await session.execute(query)
        events = result.scalars().all()

        enriched = []
        for event in events:
            view = await self._enrich_exception(session, event, source_channel)
            if view:
                enriched.append(view)
        return enriched

    async def get_order_context(
        self, session: AsyncSession, order_id: UUID
    ) -> OrderContextView | None:
        """Build complete order context for agent reasoning."""
        order = await self.order_service.get_order(session, order_id)
        if not order:
            return None

        # Build timeline
        timeline = sorted(order.events, key=lambda e: e.created_at)
        timeline_entries = [
            EventTimelineEntry(
                id=e.id,
                event_type=e.event_type,
                source=e.source,
                severity=e.severity,
                title=e.title,
                detail=e.detail,
                exception_type=e.exception_type,
                resolved=e.resolved,
                created_at=e.created_at,
                metadata=e.metadata_,
            )
            for e in timeline
        ]

        # Open exceptions
        open_exceptions = [
            await self._enrich_exception(session, e)
            for e in order.events
            if e.exception_type and not e.resolved
        ]
        open_exceptions = [e for e in open_exceptions if e]
        next_step_hints = self._order_context_next_step_hints(
            order,
            open_exceptions,
        )

        # Line items as dicts
        line_items = [
            {
                "id": str(li.id),
                "sku": li.sku,
                "product_name": li.product_name,
                "quantity": li.quantity,
                "unit_price": str(li.unit_price),
                "total_price": str(li.total_price),
                "fulfillment_status": li.fulfillment_status.value,
                "variant_info": li.variant_info,
            }
            for li in order.line_items
        ]

        # Raw ingests
        raw_ingests = [
            {
                "id": str(ri.id),
                "content_type": ri.content_type,
                "processing_status": ri.processing_status.value,
                "received_at": ri.received_at.isoformat() if ri.received_at else None,
                "checksum": ri.checksum,
            }
            for ri in order.raw_ingests
        ]

        # Computed metadata
        now = datetime.now(timezone.utc)
        placed_at_utc = order.placed_at.replace(tzinfo=timezone.utc) if order.placed_at.tzinfo is None else order.placed_at
        time_since_placed = (now - placed_at_utc).total_seconds()
        exception_count = sum(1 for e in order.events if e.exception_type)
        retry_count = sum(1 for e in order.events if e.event_type in (EventType.RETRY_SCHEDULED, EventType.RETRY_SUCCEEDED))

        computed = {
            "time_since_placed_hours": round(time_since_placed / 3600, 1),
            "exception_count": exception_count,
            "current_retry_count": retry_count,
            "has_data_discrepancies": any(
                e.exception_type == ExceptionType.DATA_DISCREPANCY for e in order.events
            ),
            "event_count": len(order.events),
            "line_item_count": len(order.line_items),
        }

        return OrderContextView(
            order_id=order.id,
            external_order_id=order.external_order_id,
            source_channel=order.source_channel,
            status=order.status,
            customer_email=order.customer_email,
            customer_name=order.customer_name,
            currency=order.currency,
            total_amount=order.total_amount,
            placed_at=order.placed_at,
            metadata=order.metadata_,
            line_items=line_items,
            event_timeline=timeline_entries,
            raw_ingests=raw_ingests,
            open_exceptions=open_exceptions,
            next_step_hints=next_step_hints,
            computed_metadata=computed,
        )

    async def resolve_exception(
        self,
        session: AsyncSession,
        event_id: UUID,
        resolved_by: str,
        resolution_notes: str = "",
    ) -> OrderEvent:
        """Mark an exception as resolved and log resolution event."""
        event = await session.get(OrderEvent, event_id)
        if not event:
            raise ValueError(f"Event {event_id} not found")
        if not event.exception_type:
            raise ValueError(f"Event {event_id} is not an exception")

        event.resolved = True
        event.resolved_at = datetime.now(timezone.utc)
        event.resolved_by = resolved_by

        # Create resolution event
        from src.domain.enums import EventSource
        await self.order_service.create_event(
            session,
            OrderEventCreate(
                order_id=event.order_id,
                event_type=EventType.EXCEPTION_RESOLVED,
                source=EventSource.AGENT if resolved_by == "agent" else EventSource.MANUAL,
                severity=Severity.INFO,
                title=f"Exception resolved by {resolved_by}",
                detail=resolution_notes,
                metadata={"resolved_exception_id": str(event_id)},
            ),
        )
        await session.commit()
        return event

    async def get_summary(self, session: AsyncSession) -> ExceptionSummary:
        """Aggregate counts for dashboard."""
        base_query = (
            select(OrderEvent)
            .where(OrderEvent.exception_type.isnot(None))
            .where(OrderEvent.resolved == False)  # noqa: E712
        )

        result = await session.execute(base_query.order_by(OrderEvent.created_at.asc()))
        events = result.scalars().all()

        by_severity: dict[str, int] = {}
        by_type: dict[str, int] = {}
        by_channel: dict[str, int] = {}
        oldest = None

        for event in events:
            sev = event.severity.value
            by_severity[sev] = by_severity.get(sev, 0) + 1

            if event.exception_type:
                et = event.exception_type.value
                by_type[et] = by_type.get(et, 0) + 1

            # Get channel from event metadata or order
            adapter = (event.metadata_ or {}).get("adapter_name", "unknown")
            by_channel[adapter] = by_channel.get(adapter, 0) + 1

            if oldest is None:
                oldest = event.created_at

        return ExceptionSummary(
            total_open=len(events),
            by_severity=by_severity,
            by_exception_type=by_type,
            by_channel=by_channel,
            oldest_unresolved_at=oldest,
        )

    async def _enrich_exception(
        self,
        session: AsyncSession,
        event: OrderEvent,
        channel_filter: SourceChannel | None = None,
    ) -> EnrichedExceptionView | None:
        """Enrich a single exception event with order context."""
        order_summary = None
        raw_payload = None
        timeline = []

        if event.order_id:
            order = await self.order_service.get_order(session, event.order_id)
            if order:
                if channel_filter and order.source_channel != channel_filter:
                    return None

                order_summary = OrderSummary(
                    order_id=order.id,
                    external_order_id=order.external_order_id,
                    source_channel=order.source_channel,
                    status=order.status,
                    placed_at=order.placed_at,
                    total_amount=order.total_amount,
                    customer_email=order.customer_email,
                )

                timeline = [
                    EventTimelineEntry(
                        id=e.id,
                        event_type=e.event_type,
                        source=e.source,
                        severity=e.severity,
                        title=e.title,
                        detail=e.detail,
                        exception_type=e.exception_type,
                        resolved=e.resolved,
                        created_at=e.created_at,
                        metadata=e.metadata_,
                    )
                    for e in sorted(order.events, key=lambda x: x.created_at)
                ]

                if order.raw_ingests:
                    raw_payload = order.raw_ingests[0].raw_payload

        suggested = SUGGESTED_ACTIONS.get(event.exception_type, "investigate_manually")
        next_step_hints = self._exception_next_step_hints(event, suggested)

        now = datetime.now(timezone.utc)
        created_utc = event.created_at.replace(tzinfo=timezone.utc) if event.created_at.tzinfo is None else event.created_at

        return EnrichedExceptionView(
            id=event.id,
            event_type=event.event_type,
            severity=event.severity,
            title=event.title,
            detail=event.detail,
            exception_type=event.exception_type,
            created_at=event.created_at,
            metadata=event.metadata_,
            raw_data=event.raw_data,
            order_summary=order_summary,
            raw_payload=raw_payload,
            event_timeline=timeline,
            suggested_action=suggested,
            next_step_hints=next_step_hints,
            computed_metadata={
                "time_since_created_hours": round((now - created_utc).total_seconds() / 3600, 1),
                "retry_count": (event.metadata_ or {}).get("retry_count", 0),
                "is_retryable": suggested.startswith("retry"),
            },
        )

    def _exception_next_step_hints(
        self,
        event: OrderEvent,
        suggested_action: str,
    ) -> list[str]:
        """Return concrete next steps for a single exception event."""
        if event.resolved:
            return [
                "Review resolution notes before reopening or taking further action.",
            ]

        hints = list(
            NEXT_STEP_HINTS.get(
                event.exception_type,
                [
                    "Inspect the event timeline and raw ingest metadata.",
                    "Decide whether to retry, correct data, or escalate manually.",
                ],
            )
        )

        metadata = event.metadata_ or {}
        retry_count = metadata.get("retry_count")
        if suggested_action.startswith("retry"):
            if retry_count:
                hints.insert(
                    1,
                    f"Review retry_count={retry_count} before scheduling another retry.",
                )
            else:
                hints.insert(
                    1,
                    "Confirm no retry is already scheduled before starting one.",
                )

        if event.event_type == EventType.RETRY_EXHAUSTED:
            hints.append("Escalate because automated retries are exhausted.")
        if event.severity == Severity.CRITICAL:
            hints.insert(0, "Escalate immediately because severity is critical.")

        hints.append("Resolve the exception only after action and evidence are recorded.")
        return self._dedupe_hints(hints)

    def _order_context_next_step_hints(
        self,
        order: UnifiedOrder,
        open_exceptions: list[EnrichedExceptionView],
    ) -> list[str]:
        """Aggregate actionable hints from order state and open exceptions."""
        hints: list[str] = []

        for exception in open_exceptions:
            hints.extend(exception.next_step_hints)

        if open_exceptions and order.status == OrderStatus.REQUIRES_REVIEW:
            hints.append(
                "Resolve open exceptions before moving the order out of requires_review."
            )
        elif open_exceptions and order.status == OrderStatus.FAILED:
            hints.append(
                "Resolve or escalate open exceptions before retrying failed processing."
            )
        elif not open_exceptions and order.status == OrderStatus.REQUIRES_REVIEW:
            hints.append(
                "Inspect the event timeline to identify why the order requires review."
            )
        elif not open_exceptions and order.status == OrderStatus.FAILED:
            hints.append("Inspect the latest error event before deciding on a retry.")

        return self._dedupe_hints(hints)

    @staticmethod
    def _dedupe_hints(hints: list[str]) -> list[str]:
        deduped = []
        seen = set()
        for hint in hints:
            if hint in seen:
                continue
            seen.add(hint)
            deduped.append(hint)
        return deduped
