from typing import Literal
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query, Request
from sqlalchemy.ext.asyncio import AsyncSession
from src.agent.schemas import (
    AgentActionRequest,
    AgentFullWorkItemsPage,
    AgentStandardWorkItemsPage,
    AgentWorkItemsPage,
    ContextSection,
    OrderContextV2View,
    ResolveExceptionRequest,
    SuggestedActionType,
)
from src.agent.service import (
    AgentActionConflict,
    AgentActionInvalid,
    AgentActionNotFound,
    AgentService,
    CONTEXT_V2_SECTION_ORDER,
)
from src.database import get_session
from src.domain.enums import ExceptionType, Severity, SourceChannel

router = APIRouter(prefix="/agent", tags=["agent"])
VALID_CONTEXT_V2_SECTIONS = {section.value for section in ContextSection}


def _get_agent_service(request: Request) -> AgentService:
    return request.app.state.agent_service


@router.get("/exceptions")
async def list_exceptions(
    session: AsyncSession = Depends(get_session),
    agent_service: AgentService = Depends(_get_agent_service),
    severity: Severity | None = None,
    exception_type: ExceptionType | None = None,
    source_channel: SourceChannel | None = None,
    limit: int = Query(default=50, le=200),
    offset: int = Query(default=0, ge=0),
):
    """List open exceptions with optional severity/type/channel filters."""
    return await agent_service.get_open_exceptions(
        session, severity, exception_type, source_channel, limit, offset
    )


@router.get(
    "/work-items",
    response_model=(
        AgentFullWorkItemsPage | AgentStandardWorkItemsPage | AgentWorkItemsPage
    ),
)
async def list_work_items(
    session: AsyncSession = Depends(get_session),
    agent_service: AgentService = Depends(_get_agent_service),
    view: Literal["compact", "standard", "full"] = Query(default="compact"),
    severity: Severity | None = None,
    exception_type: ExceptionType | None = None,
    source_channel: SourceChannel | None = None,
    limit: int = Query(default=50, ge=1, le=200),
    cursor: str | None = None,
):
    """List open-exception work items with cursor pagination."""
    try:
        return await agent_service.get_work_items(
            session,
            severity=severity,
            exception_type=exception_type,
            source_channel=source_channel,
            limit=limit,
            cursor=cursor,
            view=view,
        )
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))


@router.get("/orders/{order_id}/context")
async def get_order_context(
    order_id: UUID,
    session: AsyncSession = Depends(get_session),
    agent_service: AgentService = Depends(_get_agent_service),
):
    """Return complete order context for agent reasoning."""
    context = await agent_service.get_order_context(session, order_id)
    if not context:
        raise HTTPException(status_code=404, detail="Order not found")
    return context


@router.get(
    "/orders/{order_id}/context-v2",
    response_model=OrderContextV2View,
    response_model_exclude_none=True,
)
async def get_order_context_v2(
    order_id: UUID,
    session: AsyncSession = Depends(get_session),
    agent_service: AgentService = Depends(_get_agent_service),
    sections: str = Query(
        default=",".join(section.value for section in CONTEXT_V2_SECTION_ORDER)
    ),
):
    """Return sectioned, redacted order context for agent reasoning."""
    try:
        requested_sections = _parse_context_v2_sections(sections)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))

    context = await agent_service.get_order_context_v2(
        session,
        order_id,
        requested_sections,
    )
    if not context:
        raise HTTPException(status_code=404, detail="Order not found")
    return context


@router.post("/exceptions/{exception_id}/resolve")
async def resolve_exception(
    exception_id: UUID,
    body: ResolveExceptionRequest,
    session: AsyncSession = Depends(get_session),
    agent_service: AgentService = Depends(_get_agent_service),
):
    """Mark an exception as resolved and log a resolution event."""
    try:
        result = await agent_service.resolve_exception(
            session, exception_id, body.resolved_by, body.resolution_notes
        )
        return result
    except ValueError as e:
        raise HTTPException(status_code=404, detail=str(e))


async def _execute_action(
    action_type: SuggestedActionType,
    body: AgentActionRequest,
    session: AsyncSession,
    agent_service: AgentService,
):
    try:
        return await agent_service.execute_action(session, action_type, body)
    except AgentActionNotFound as e:
        raise HTTPException(status_code=404, detail=str(e))
    except AgentActionConflict as e:
        raise HTTPException(status_code=409, detail=str(e))
    except AgentActionInvalid as e:
        raise HTTPException(status_code=400, detail=str(e))


@router.post("/actions/retry-ingest")
async def retry_ingest_action(
    body: AgentActionRequest,
    session: AsyncSession = Depends(get_session),
    agent_service: AgentService = Depends(_get_agent_service),
):
    """Schedule a retry for the ingestion flow associated with an exception."""
    return await _execute_action(
        SuggestedActionType.RETRY_INGEST,
        body,
        session,
        agent_service,
    )


@router.post("/actions/escalate")
async def escalate_action(
    body: AgentActionRequest,
    session: AsyncSession = Depends(get_session),
    agent_service: AgentService = Depends(_get_agent_service),
):
    """Escalate an exception for human operations review."""
    return await _execute_action(
        SuggestedActionType.ESCALATE,
        body,
        session,
        agent_service,
    )


@router.post("/actions/mark-review")
async def mark_review_action(
    body: AgentActionRequest,
    session: AsyncSession = Depends(get_session),
    agent_service: AgentService = Depends(_get_agent_service),
):
    """Mark the affected order as requiring review."""
    return await _execute_action(
        SuggestedActionType.MARK_REVIEW,
        body,
        session,
        agent_service,
    )


@router.get("/summary")
async def exception_summary(
    session: AsyncSession = Depends(get_session),
    agent_service: AgentService = Depends(_get_agent_service),
):
    """Return aggregate exception counts grouped by severity, type, and channel."""
    return await agent_service.get_summary(session)


def _parse_context_v2_sections(sections: str) -> set[ContextSection]:
    raw_sections = [section.strip() for section in sections.split(",") if section.strip()]
    if not raw_sections:
        raise ValueError("sections must include at least one context-v2 section")

    invalid = sorted(set(raw_sections) - VALID_CONTEXT_V2_SECTIONS)
    if invalid:
        valid = ", ".join(sorted(VALID_CONTEXT_V2_SECTIONS))
        raise ValueError(
            f"Invalid context-v2 sections: {', '.join(invalid)}. "
            f"Valid sections: {valid}"
        )

    return {ContextSection(section) for section in raw_sections}
