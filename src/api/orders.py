from uuid import UUID
from fastapi import APIRouter, Depends, HTTPException, Query, Request
from sqlalchemy.ext.asyncio import AsyncSession
from src.database import get_session
from src.domain.enums import OrderStatus, SourceChannel
from src.domain.schemas import UnifiedOrderRead
from src.domain.service import OrderService

router = APIRouter(prefix="/orders", tags=["orders"])


def _get_order_service(request: Request) -> OrderService:
    return request.app.state.order_service


@router.get("/")
async def list_orders(
    session: AsyncSession = Depends(get_session),
    order_service: OrderService = Depends(_get_order_service),
    source_channel: SourceChannel | None = None,
    status: OrderStatus | None = None,
    limit: int = Query(default=50, le=200),
    offset: int = Query(default=0, ge=0),
):
    """List orders with optional source_channel, status, and pagination filters."""
    orders = await order_service.list_orders(
        session, source_channel=source_channel, status=status, limit=limit, offset=offset
    )
    return [UnifiedOrderRead.model_validate(o) for o in orders]


@router.get("/{order_id}")
async def get_order(
    order_id: UUID,
    session: AsyncSession = Depends(get_session),
    order_service: OrderService = Depends(_get_order_service),
):
    """Retrieve a single order by ID with line items and events."""
    order = await order_service.get_order(session, order_id)
    if not order:
        raise HTTPException(status_code=404, detail="Order not found")
    return UnifiedOrderRead.model_validate(order)
