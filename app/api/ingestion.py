from __future__ import annotations

from datetime import datetime
from typing import Literal

from fastapi import APIRouter, HTTPException, status
from pydantic import BaseModel, Field

from app.domain.models import Event
from app.infrastructure.database import get_pool
from app.infrastructure.logging_config import get_logger
from app.services.event_service import EventService

router = APIRouter(tags=["ingestion"])
logger = get_logger("api.ingestion")
service = EventService()


class EventInput(BaseModel):
    store_id: str = Field(min_length=1)
    event_type: Literal["page_view", "add_to_cart", "checkout_start", "checkout_success"]
    session_id: str = Field(min_length=1)
    timestamp: datetime
    user_ip: str = Field(min_length=1)
    event_object_id: str = Field(min_length=1)


class BatchEventsInput(BaseModel):
    events: list[EventInput] = Field(min_length=1, max_length=100)


def _to_domain_event(payload: EventInput) -> Event:
    return Event(
        store_id=payload.store_id,
        event_type=payload.event_type,
        session_id=payload.session_id,
        timestamp=payload.timestamp,
        user_ip=payload.user_ip,
        event_object_id=payload.event_object_id,
    )


@router.post("/events", status_code=status.HTTP_202_ACCEPTED)
async def ingest_event(payload: EventInput) -> dict[str, object]:
    try:
        event = _to_domain_event(payload)
        job_id = await service.accept_event(event)
        return {"status": "accepted", "job_id": job_id}
    except ValueError as exc:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail={"error": "invalid_event", "message": str(exc)},
        ) from exc


@router.post("/events/batch", status_code=status.HTTP_202_ACCEPTED)
async def ingest_batch(payload: list[EventInput]) -> dict[str, object]:
    if len(payload) == 0 or len(payload) > 100:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail={"error": "invalid_batch_size", "message": "batch size must be 1..100"},
        )
    events = [_to_domain_event(item) for item in payload]
    job_ids = await service.accept_batch(events)
    return {"status": "accepted", "count": len(job_ids), "job_ids": job_ids}

@router.get("/health")
async def health() -> dict[str, str]:
    try:
        async with get_pool().connection() as conn:
            await conn.execute("SELECT 1")
        return {"status": "ok"}
    except Exception as exc:
        logger.error("healthcheck failed", extra={"error": str(exc)})
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail={"error": "service_unavailable", "message": "database unreachable"},
        ) from exc