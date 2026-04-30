"""Reporting endpoints.

GET /stores/{store_id}/report   — daily analytics from aggregates_daily.
GET /conversions/{checkout_id}/journey — full session journey for a checkout.
"""

from __future__ import annotations

from datetime import date, datetime

from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel

from app.infrastructure.database import get_pool
from app.repositories import aggregate_repository, reporting_repository

router = APIRouter(tags=["reporting"])


# ---------- Response models ----------


class DailyMetrics(BaseModel):
    date: date
    unique_users: int
    sessions: int
    page_views: int
    add_to_carts: int
    checkouts_started: int
    checkouts_completed: int


class StoreReportResponse(BaseModel):
    store_id: str
    from_date: date
    to_date: date
    days: list[DailyMetrics]


class EventEntry(BaseModel):
    event_type: str
    timestamp: datetime
    event_object_id: str


class SessionEntry(BaseModel):
    session_id: str
    store_id: str
    first_seen: datetime
    last_seen: datetime
    events: list[EventEntry]


class JourneyResponse(BaseModel):
    checkout_id: str
    user_id: int
    sessions: list[SessionEntry]


# ---------- Endpoints ----------


@router.get("/stores/{store_id}/report", response_model=StoreReportResponse)
async def get_store_report(
    store_id: str,
    from_date: date = Query(..., alias="from"),
    to_date: date = Query(..., alias="to"),
) -> StoreReportResponse:
    if from_date > to_date:
        raise HTTPException(status_code=422, detail="'from' must be <= 'to'")
    pool = get_pool()
    async with pool.connection() as conn:
        rows = await aggregate_repository.fetch_store_report(
            conn, store_id, from_date, to_date
        )
    return StoreReportResponse(
        store_id=store_id,
        from_date=from_date,
        to_date=to_date,
        days=[
            DailyMetrics(
                date=r.date,
                unique_users=r.unique_users,
                sessions=r.sessions,
                page_views=r.page_views,
                add_to_carts=r.add_to_carts,
                checkouts_started=r.checkouts_started,
                checkouts_completed=r.checkouts_completed,
            )
            for r in rows
        ],
    )


@router.get("/conversions/{checkout_id}/journey", response_model=JourneyResponse)
async def get_conversion_journey(checkout_id: str) -> JourneyResponse:
    pool = get_pool()
    async with pool.connection() as conn:
        result = await reporting_repository.fetch_journey(conn, checkout_id)
    if result is None:
        raise HTTPException(status_code=404, detail="checkout not found")
    return JourneyResponse(
        checkout_id=checkout_id,
        user_id=result.user_id,
        sessions=[
            SessionEntry(
                session_id=s.session_id,
                store_id=s.store_id,
                first_seen=s.first_seen,
                last_seen=s.last_seen,
                events=[
                    EventEntry(
                        event_type=e.event_type,
                        timestamp=e.timestamp,
                        event_object_id=e.event_object_id,
                    )
                    for e in s.events
                ],
            )
            for s in result.sessions
        ],
    )
