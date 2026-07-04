import base64
import json
import logging
from datetime import datetime, timezone
from typing import Literal
from uuid import UUID

from sqlalchemy import String, and_, cast, func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from src.agent.schemas import (
    SUGGESTED_ACTIONS,
    AgentFullWorkItem,
    AgentFullWorkItemsPage,
    AgentStandardWorkItem,
    AgentStandardWorkItemsPage,
    AgentWorkItem,
    AgentWorkItemsPage,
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

WorkItemView = Literal["compact", "standard", "full"]


class AgentService:
    """Query layer for AI agent consumption -- enriched exceptions and order context."""

    def __init__(self, order_service: OrderService) -> None:
        self.order_service = order_service

    async def get_work_items(
        self,
        session: AsyncSession,
        limit: int = 50,
        cursor: str | None = None,
        view: WorkItemView = "compact",
    ) -> AgentWorkItemsPage | AgentStandardWorkItemsPage | AgentFullWorkItemsPage:
        """Return open-exception work items with cursor pagination."""
        created_at_expr = OrderEvent.created_at
        cursor_created_at = None
        cursor_id = None
        if cursor:
            cursor_created_at, cursor_id = self._decode_work_items_cursor(cursor)
            if session.get_bind().dialect.name == "sqlite":
                created_at_expr = cast(OrderEvent.created_at, String)
                cursor_created_at = self._sqlite_datetime_key(cursor_created_at)

        query = (
            select(OrderEvent)
            .options(selectinload(OrderEvent.order))
            .where(OrderEvent.exception_type.isnot(None))
            .where(OrderEvent.resolved == False)  # noqa: E712
            .order_by(created_at_expr.desc(), OrderEvent.id.desc())
        )

        if cursor:
            query = query.where(
                or_(
                    created_at_expr < cursor_created_at,
                    and_(
                        created_at_expr == cursor_created_at,
                        OrderEvent.id < cursor_id,
                    ),
                )
            )

        result = await session.execute(query.limit(limit + 1))
        events = result.scalars().all()
        page_events = list(events[:limit])

        next_cursor = None
        if len(events) > limit and page_events:
            last_event = page_events[-1]
            next_cursor = self._encode_work_items_cursor(
                last_event.created_at,
                last_event.id,
            )

        now = datetime.now(timezone.utc)
        if view == "full":
            full_items = []
            for event in page_events:
                full_items.append(
                    await self._build_full_work_item(session, event, now)
                )
            return AgentFullWorkItemsPage(
                items=full_items,
                next_cursor=next_cursor,
            )

        if view == "standard":
            return AgentStandardWorkItemsPage(
                items=[
                    self._build_standard_work_item(event, now) for event in page_events
                ],
                next_cursor=next_cursor,
            )

        return AgentWorkItemsPage(
            items=[self._build_work_item(event, now) for event in page_events],
            next_cursor=next_cursor,
        )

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

    def _build_work_item(self, event: OrderEvent, now: datetime) -> AgentWorkItem:
        """Build the compact card without timeline or raw payload fields."""
        created_utc = (
            event.created_at.replace(tzinfo=timezone.utc)
            if event.created_at.tzinfo is None
            else event.created_at
        )
        order_external_id = event.order.external_order_id if event.order else None
        suggested = SUGGESTED_ACTIONS.get(event.exception_type, "investigate_manually")

        return AgentWorkItem(
            id=event.id,
            exception_type=event.exception_type,
            severity=event.severity,
            order_external_id=order_external_id,
            suggested_action=suggested,
            age=round(max((now - created_utc).total_seconds(), 0) / 3600, 1),
        )

    def _build_standard_work_item(
        self, event: OrderEvent, now: datetime
    ) -> AgentStandardWorkItem:
        """Build a work item with the compact card and lightweight order summary."""
        compact = self._build_work_item(event, now)
        return AgentStandardWorkItem(
            **compact.model_dump(),
            order_summary=self._build_order_summary(event.order),
        )

    async def _build_full_work_item(
        self, session: AsyncSession, event: OrderEvent, now: datetime
    ) -> AgentFullWorkItem:
        """Build a work item with timeline and raw payload context."""
        compact = self._build_work_item(event, now)
        order = None
        if event.order_id:
            order = await self.order_service.get_order(session, event.order_id)

        raw_payload = None
        timeline: list[EventTimelineEntry] = []
        if order:
            raw_payload = (
                order.raw_ingests[0].raw_payload if order.raw_ingests else None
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

        return AgentFullWorkItem(
            **compact.model_dump(),
            order_summary=self._build_order_summary(order or event.order),
            raw_payload=raw_payload,
            event_timeline=timeline,
        )

    @staticmethod
    def _build_order_summary(order: UnifiedOrder | None) -> OrderSummary | None:
        if not order:
            return None

        return OrderSummary(
            order_id=order.id,
            external_order_id=order.external_order_id,
            source_channel=order.source_channel,
            status=order.status,
            placed_at=order.placed_at,
            total_amount=order.total_amount,
            customer_email=order.customer_email,
        )

    @staticmethod
    def _encode_work_items_cursor(created_at: datetime, event_id: UUID) -> str:
        payload = {
            "v": 1,
            "created_at": created_at.isoformat(),
            "id": str(event_id),
        }
        raw = json.dumps(payload, separators=(",", ":")).encode("utf-8")
        return base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")

    @staticmethod
    def _decode_work_items_cursor(cursor: str) -> tuple[datetime, UUID]:
        try:
            padding = "=" * (-len(cursor) % 4)
            payload = json.loads(
                base64.urlsafe_b64decode((cursor + padding).encode("ascii"))
            )
            if payload.get("v") != 1:
                raise ValueError
            return datetime.fromisoformat(payload["created_at"]), UUID(payload["id"])
        except (KeyError, TypeError, ValueError, json.JSONDecodeError) as exc:
            raise ValueError("Invalid work-items cursor") from exc

    @staticmethod
    def _sqlite_datetime_key(value: datetime) -> str:
        if value.microsecond:
            return value.strftime("%Y-%m-%d %H:%M:%S.%f")
        return value.strftime("%Y-%m-%d %H:%M:%S")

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
            computed_metadata={
                "time_since_created_hours": round((now - created_utc).total_seconds() / 3600, 1),
                "retry_count": (event.metadata_ or {}).get("retry_count", 0),
                "is_retryable": suggested.startswith("retry"),
            },
        )
