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
    ActionRisk,
    AgentActionRequest,
    AgentActionResult,
    AgentFullWorkItem,
    AgentFullWorkItemsPage,
    AgentStandardWorkItem,
    AgentStandardWorkItemsPage,
    AgentWorkItem,
    AgentWorkItemsPage,
    EnrichedExceptionView,
    EventTimelineEntry,
    ExceptionSummary,
    NEXT_STEP_HINTS,
    OrderContextView,
    OrderSummary,
    SUGGESTED_ACTIONS,
    SuggestedAction,
    SuggestedActionType,
    TraceContext,
)
from src.domain.enums import (
    ActionType,
    EventSource,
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


class AgentActionNotFound(ValueError):
    """Raised when an agent action targets a missing exception."""


class AgentActionConflict(ValueError):
    """Raised when an idempotency key is reused for a different action."""


class AgentActionInvalid(ValueError):
    """Raised when an action cannot be applied to the target exception."""


ACTION_ENDPOINTS: dict[SuggestedActionType, str] = {
    SuggestedActionType.RETRY_INGEST: "/agent/actions/retry-ingest",
    SuggestedActionType.ESCALATE: "/agent/actions/escalate",
    SuggestedActionType.MARK_REVIEW: "/agent/actions/mark-review",
}

ACTION_EVENT_TYPES: dict[SuggestedActionType, EventType] = {
    SuggestedActionType.RETRY_INGEST: EventType.RETRY_SCHEDULED,
    SuggestedActionType.ESCALATE: EventType.EXCEPTION_RAISED,
    SuggestedActionType.MARK_REVIEW: EventType.STATUS_CHANGED,
}

ACTION_STATUSES: dict[SuggestedActionType, str] = {
    SuggestedActionType.RETRY_INGEST: "retry_scheduled",
    SuggestedActionType.ESCALATE: "escalated",
    SuggestedActionType.MARK_REVIEW: "marked_review",
}

ACTION_RECOMMENDATIONS: dict[
    ExceptionType,
    tuple[SuggestedActionType, str, ActionRisk, str],
] = {
    ExceptionType.RATE_LIMIT_HIT: (
        SuggestedActionType.RETRY_INGEST,
        "Retry ingest with backoff",
        ActionRisk.LOW,
        "A retry is scheduled for the affected ingestion flow.",
    ),
    ExceptionType.SOURCE_UNREACHABLE: (
        SuggestedActionType.RETRY_INGEST,
        "Retry ingest after source recovery",
        ActionRisk.MEDIUM,
        "A retry is scheduled for the affected ingestion flow.",
    ),
    ExceptionType.FULFILLMENT_FAILURE: (
        SuggestedActionType.RETRY_INGEST,
        "Retry fulfillment ingest",
        ActionRisk.MEDIUM,
        "A retry is scheduled for the affected fulfillment update.",
    ),
    ExceptionType.HANDOFF_FAILURE: (
        SuggestedActionType.RETRY_INGEST,
        "Retry downstream handoff",
        ActionRisk.MEDIUM,
        "A retry is scheduled for the affected downstream handoff.",
    ),
    ExceptionType.VALIDATION_ERROR: (
        SuggestedActionType.MARK_REVIEW,
        "Mark order for review",
        ActionRisk.MEDIUM,
        "The order is marked as requiring review.",
    ),
    ExceptionType.TRANSFORMATION_ERROR: (
        SuggestedActionType.MARK_REVIEW,
        "Mark transformed order for review",
        ActionRisk.MEDIUM,
        "The order is marked as requiring review.",
    ),
    ExceptionType.DATA_DISCREPANCY: (
        SuggestedActionType.ESCALATE,
        "Escalate data discrepancy",
        ActionRisk.HIGH,
        "The discrepancy is escalated for human operations review.",
    ),
}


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
        ordered_raw_ingests = self._sort_raw_ingests(order.raw_ingests)
        raw_ingests = [
            {
                "id": str(ri.id),
                "content_type": ri.content_type,
                "processing_status": ri.processing_status.value,
                "received_at": ri.received_at.isoformat() if ri.received_at else None,
                "checksum": ri.checksum,
            }
            for ri in ordered_raw_ingests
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
        trace_event = self._select_trace_event(timeline)
        trace_raw_ingest = ordered_raw_ingests[0] if ordered_raw_ingests else None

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
            trace_context=self._build_trace_context(
                event=trace_event,
                order=order,
                raw_ingest=trace_raw_ingest,
            ),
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

    async def execute_action(
        self,
        session: AsyncSession,
        action_type: SuggestedActionType,
        request: AgentActionRequest,
    ) -> AgentActionResult:
        """Execute an agent action once and replay the same result for duplicate keys."""
        existing = await self._find_action_event(session, request.idempotency_key)
        if existing:
            return self._result_from_action_event(
                existing,
                action_type,
                request.exception_id,
            )

        exception_event = await session.get(OrderEvent, request.exception_id)
        if not exception_event:
            raise AgentActionNotFound(f"Exception {request.exception_id} not found")
        if not exception_event.exception_type:
            raise AgentActionInvalid(f"Event {request.exception_id} is not an exception")

        expected_result = self._expected_result_for(action_type, exception_event.exception_type)
        if action_type == SuggestedActionType.MARK_REVIEW:
            await self._mark_order_for_review(session, exception_event)

        status = ACTION_STATUSES[action_type]
        metadata = {
            "agent_action": True,
            "idempotency_key": request.idempotency_key,
            "action_type": action_type.value,
            "status": status,
            "exception_id": str(exception_event.id),
            "source_exception_type": exception_event.exception_type.value,
            "requested_by": request.requested_by,
            "notes": request.notes,
            "expected_result": expected_result,
        }

        action_event = await self.order_service.create_event(
            session,
            OrderEventCreate(
                order_id=exception_event.order_id,
                event_type=ACTION_EVENT_TYPES[action_type],
                source=EventSource.AGENT,
                severity=Severity.INFO,
                title=self._title_for_action(action_type),
                detail=f"{self._title_for_action(action_type)} requested by {request.requested_by}",
                metadata=metadata,
            ),
        )
        await session.commit()
        return self._action_result(
            action_event,
            action_type,
            request.idempotency_key,
            status,
            exception_event.id,
            expected_result,
        )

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
        suggested = SUGGESTED_ACTIONS.get(
            event.exception_type,
            ActionType.INVESTIGATE_MANUALLY,
        )

        return AgentWorkItem(
            id=event.id,
            exception_type=event.exception_type,
            severity=event.severity,
            order_external_id=order_external_id,
            suggested_action=suggested.value,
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
            ordered_raw_ingests = self._sort_raw_ingests(order.raw_ingests)
            raw_payload = (
                ordered_raw_ingests[-1].raw_payload if ordered_raw_ingests else None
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
        trace_raw_ingest = None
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

                ordered_raw_ingests = self._sort_raw_ingests(order.raw_ingests)
                if ordered_raw_ingests:
                    trace_raw_ingest = ordered_raw_ingests[0]
                    raw_payload = trace_raw_ingest.raw_payload
        else:
            order = None

        trace_context = self._build_trace_context(
            event=event,
            order=order,
            raw_ingest=trace_raw_ingest,
        )
        if channel_filter and trace_context.source_channel != channel_filter:
            return None

        suggested = self._suggested_action_for(event)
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
            trace_context=trace_context,
            next_step_hints=next_step_hints,
            computed_metadata={
                "time_since_created_hours": round((now - created_utc).total_seconds() / 3600, 1),
                "retry_count": (event.metadata_ or {}).get("retry_count", 0),
                "is_retryable": suggested.action_type == SuggestedActionType.RETRY_INGEST,
            },
        )

    def _exception_next_step_hints(
        self,
        event: OrderEvent,
        suggested_action: SuggestedAction,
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
        if suggested_action.action_type == SuggestedActionType.RETRY_INGEST:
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

    def _build_trace_context(
        self,
        *,
        event: OrderEvent | None = None,
        order: UnifiedOrder | None = None,
        raw_ingest: RawIngest | None = None,
    ) -> TraceContext:
        metadata = event.metadata_ if event and event.metadata_ else {}
        source_channel = self._resolve_source_channel(metadata, order)

        return TraceContext(
            correlation_id=metadata.get("correlation_id"),
            event_id=event.id if event else metadata.get("event_id"),
            order_id=order.id if order else (event.order_id if event else metadata.get("order_id")),
            raw_ingest_id=metadata.get("raw_ingest_id") or (raw_ingest.id if raw_ingest else None),
            source_channel=source_channel,
            adapter_name=metadata.get("adapter_name")
            or (source_channel.value if source_channel else None),
            external_order_id=(order.external_order_id if order else metadata.get("external_order_id")),
            checksum=metadata.get("checksum") or (raw_ingest.checksum if raw_ingest else None),
        )

    def _resolve_source_channel(
        self,
        metadata: dict,
        order: UnifiedOrder | None,
    ) -> SourceChannel | None:
        if order:
            return order.source_channel

        for key in ("source_channel", "adapter_name"):
            value = metadata.get(key)
            if value is None:
                continue
            try:
                return SourceChannel(value)
            except ValueError:
                continue
        return None

    def _select_trace_event(self, events: list[OrderEvent]) -> OrderEvent | None:
        if not events:
            return None

        for event in events:
            if event.metadata_ and event.metadata_.get("correlation_id"):
                return event
        return events[-1]

    def _sort_raw_ingests(self, raw_ingests: list[RawIngest]) -> list[RawIngest]:
        return sorted(
            raw_ingests,
            key=lambda ri: (
                ri.received_at or datetime.min.replace(tzinfo=timezone.utc),
                str(ri.id),
            ),
        )

    def _suggested_action_for(self, event: OrderEvent) -> SuggestedAction:
        action_type, label, risk, expected_result = ACTION_RECOMMENDATIONS[
            event.exception_type
        ]
        taxonomy_action = SUGGESTED_ACTIONS.get(
            event.exception_type,
            ActionType.INVESTIGATE_MANUALLY,
        )
        idempotency_key = f"agent-action:{event.id}:{action_type.value}"
        return SuggestedAction(
            id=f"{action_type.value}:{event.id}",
            label=label,
            action_type=action_type,
            taxonomy_action=taxonomy_action,
            endpoint=ACTION_ENDPOINTS[action_type],
            payload_schema=self._payload_schema(event.id, idempotency_key),
            idempotency_key=idempotency_key,
            risk=risk,
            expected_result=expected_result,
        )

    def _payload_schema(self, exception_id: UUID, idempotency_key: str) -> dict:
        return {
            "type": "object",
            "required": ["exception_id", "idempotency_key"],
            "properties": {
                "exception_id": {
                    "type": "string",
                    "format": "uuid",
                    "const": str(exception_id),
                },
                "idempotency_key": {
                    "type": "string",
                    "const": idempotency_key,
                },
                "requested_by": {
                    "type": "string",
                    "default": "agent",
                },
                "notes": {
                    "type": "string",
                    "default": "",
                },
            },
        }

    async def _find_action_event(
        self,
        session: AsyncSession,
        idempotency_key: str,
    ) -> OrderEvent | None:
        result = await session.execute(
            select(OrderEvent)
            .where(OrderEvent.source == EventSource.AGENT)
            .order_by(OrderEvent.created_at.asc())
        )
        for event in result.scalars().all():
            metadata = event.metadata_ or {}
            if metadata.get("agent_action") and metadata.get("idempotency_key") == idempotency_key:
                return event
        return None

    def _result_from_action_event(
        self,
        event: OrderEvent,
        requested_action_type: SuggestedActionType,
        requested_exception_id: UUID,
    ) -> AgentActionResult:
        metadata = event.metadata_ or {}
        action_type = SuggestedActionType(metadata["action_type"])
        exception_id = UUID(metadata["exception_id"])
        if action_type != requested_action_type or exception_id != requested_exception_id:
            raise AgentActionConflict("Idempotency key is already used by a different action")

        return self._action_result(
            event,
            action_type,
            metadata["idempotency_key"],
            metadata["status"],
            exception_id,
            metadata["expected_result"],
        )

    async def _mark_order_for_review(
        self,
        session: AsyncSession,
        exception_event: OrderEvent,
    ) -> None:
        if not exception_event.order_id:
            raise AgentActionInvalid("Cannot mark review for an exception without an order")

        order = await session.get(UnifiedOrder, exception_event.order_id)
        if not order:
            raise AgentActionNotFound(f"Order {exception_event.order_id} not found")

        order.status = OrderStatus.REQUIRES_REVIEW
        order.last_updated_at = datetime.now(timezone.utc)

    def _expected_result_for(
        self,
        action_type: SuggestedActionType,
        exception_type: ExceptionType,
    ) -> str:
        for candidate_exception_type, recommendation in ACTION_RECOMMENDATIONS.items():
            candidate_action_type, _, _, expected_result = recommendation
            if (
                candidate_exception_type == exception_type
                and candidate_action_type == action_type
            ):
                return expected_result

        if action_type == SuggestedActionType.RETRY_INGEST:
            return "A retry is scheduled for the affected ingestion flow."
        if action_type == SuggestedActionType.MARK_REVIEW:
            return "The order is marked as requiring review."
        return "The exception is escalated for human operations review."

    def _title_for_action(self, action_type: SuggestedActionType) -> str:
        titles = {
            SuggestedActionType.RETRY_INGEST: "Agent requested retry ingest",
            SuggestedActionType.ESCALATE: "Agent escalated exception",
            SuggestedActionType.MARK_REVIEW: "Agent marked order for review",
        }
        return titles[action_type]

    def _action_result(
        self,
        event: OrderEvent,
        action_type: SuggestedActionType,
        idempotency_key: str,
        status: str,
        exception_id: UUID,
        expected_result: str,
    ) -> AgentActionResult:
        return AgentActionResult(
            action_type=action_type,
            idempotency_key=idempotency_key,
            status=status,
            event_id=event.id,
            exception_id=exception_id,
            order_id=event.order_id,
            expected_result=expected_result,
        )
