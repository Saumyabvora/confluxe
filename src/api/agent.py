from typing import Literal
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query, Request
from sqlalchemy.ext.asyncio import AsyncSession
from src.agent.schemas import (
    AgentFullWorkItemsPage,
    AgentStandardWorkItemsPage,
    AgentWorkItemsPage,
    ResolveExceptionRequest,
)
from src.agent.service import AgentService
from src.database import get_session
from src.domain.enums import ExceptionType, Severity, SourceChannel

router = APIRouter(prefix="/agent", tags=["agent"])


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
    limit: int = Query(default=50, ge=1, le=200),
    cursor: str | None = None,
):
    """List open-exception work items with cursor pagination."""
    try:
        return await agent_service.get_work_items(
            session,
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


@router.post("/exceptions/{exception_id}/resolve")
async def resolve_exception(
    exception_id: UUID,
    body: ResolveExceptionRequest,
    session: AsyncSession = Depends(get_session),
    agent_service: AgentService = Depends(_get_agent_service),
):
    """Mark an exception as resolved and log a resolution event."""
    try:
        event = await agent_service.resolve_exception(
            session, exception_id, body.resolved_by, body.resolution_notes
        )
        return {"status": "resolved", "event_id": str(event.id)}
    except ValueError as e:
        raise HTTPException(status_code=404, detail=str(e))


@router.get("/summary")
async def exception_summary(
    session: AsyncSession = Depends(get_session),
    agent_service: AgentService = Depends(_get_agent_service),
):
    """Return aggregate exception counts grouped by severity, type, and channel."""
    return await agent_service.get_summary(session)
