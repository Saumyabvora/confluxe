import hashlib
import logging
from fastapi import APIRouter, Depends, Request
from sqlalchemy.ext.asyncio import AsyncSession
from src.database import get_session
from src.domain.enums import ProcessingStatus, SourceChannel
from src.domain.exceptions import DuplicateIngestError, ValidationError
from src.domain.models import RawIngest
from src.ingestion.engine import IngestionEngine

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/webhooks", tags=["webhooks"])


def get_engine(request: Request) -> IngestionEngine:
    return request.app.state.engine


@router.post("/shopify/orders", status_code=200)
async def shopify_webhook(
    request: Request,
    session: AsyncSession = Depends(get_session),
    engine: IngestionEngine = Depends(get_engine),
):
    """
    Receive Shopify orders/create and orders/updated webhooks.
    MUST return 200 within 5 seconds — Shopify deletes webhooks after 8 consecutive failures.
    """
    # Read raw body BEFORE any JSON parsing — critical for HMAC verification
    raw_body = await request.body()
    headers = dict(request.headers)

    try:
        order = await engine.ingest(
            session=session,
            source_channel="shopify",
            raw_payload=raw_body,
            content_type="application/json",
            headers=headers,
        )
        return {"status": "accepted", "order_id": str(order.id)}
    except DuplicateIngestError:
        return {"status": "duplicate", "message": "Payload already processed"}
    except ValidationError as e:
        # Still return 200 to prevent webhook deletion
        logger.warning("Shopify validation failed: %s", e)
        return {"status": "validation_failed", "message": str(e)}
    except Exception:
        # Always return 200 — raw payload is already persisted for retry
        logger.exception("Shopify webhook processing failed")
        return {"status": "accepted_with_errors", "message": "Stored for retry"}


@router.post("/amazon/orders", status_code=200)
async def amazon_webhook(
    request: Request,
    session: AsyncSession = Depends(get_session),
):
    """Stubbed: stores raw payload, acknowledges receipt."""
    raw_body = await request.body()
    checksum = hashlib.sha256(raw_body).hexdigest()

    # Check for duplicate before inserting
    from sqlalchemy import select
    existing = await session.execute(
        select(RawIngest.id).where(RawIngest.checksum == checksum).limit(1)
    )
    if existing.scalar_one_or_none() is not None:
        return {"status": "duplicate", "message": "Payload already processed"}

    raw_ingest = RawIngest(
        source_channel=SourceChannel.AMAZON,
        raw_payload=raw_body.decode("utf-8", errors="replace"),
        content_type="application/json",
        checksum=checksum,
        processing_status=ProcessingStatus.PENDING,
    )
    session.add(raw_ingest)
    await session.commit()

    return {"status": "accepted", "message": "Amazon adapter is stubbed — raw payload stored"}


@router.post("/ebay/orders", status_code=200)
async def ebay_webhook(
    request: Request,
    session: AsyncSession = Depends(get_session),
    engine: IngestionEngine = Depends(get_engine),
):
    """Receive eBay order webhooks."""
    raw_body = await request.body()
    headers = dict(request.headers)

    try:
        order = await engine.ingest(
            session=session,
            source_channel="ebay",
            raw_payload=raw_body,
            content_type="application/json",
            headers=headers,
        )
        return {"status": "accepted", "order_id": str(order.id)}
    except DuplicateIngestError:
        return {"status": "duplicate", "message": "Payload already processed"}
    except ValidationError as e:
        logger.warning("eBay validation failed: %s", e)
        return {"status": "validation_failed", "message": str(e)}
    except Exception:
        logger.exception("eBay webhook processing failed")
        return {"status": "accepted_with_errors", "message": "Stored for retry"}
