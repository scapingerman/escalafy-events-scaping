"""Aggregate-related queries: aggregates_daily and aggregator_cursor.

This repository is the sole writer to aggregates_daily. It is read-only
with respect to events and session_users — it never modifies identity data.

Cursor semantics: last_event_time is the MAX(timestamp) of events that have
already been incorporated into the daily aggregates. On first run the cursor
is absent; callers should treat that as epoch (process all events).
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime

from psycopg import AsyncConnection

from app.infrastructure.logging_config import get_logger

logger = get_logger("repositories.aggregate")


async def fetch_cursor(conn: AsyncConnection, store_id: str) -> datetime | None:
    """Latest event timestamp already aggregated for a given store."""
    result = await conn.execute(
        "SELECT last_event_time FROM aggregator_cursor WHERE store_id = %s",
        (store_id,),
    )
    row = await result.fetchone()
    return row[0] if row else None


async def update_cursor(
    conn: AsyncConnection, store_id: str, last_event_time: datetime
) -> None:
    """Advance (or create) the aggregator cursor for a store."""
    await conn.execute(
        """
        INSERT INTO aggregator_cursor (store_id, last_event_time, updated_at)
        VALUES (%s, %s, NOW())
        ON CONFLICT (store_id) DO UPDATE SET
            last_event_time = EXCLUDED.last_event_time,
            updated_at = NOW()
        """,
        (store_id, last_event_time),
    )


async def fetch_active_stores(
    conn: AsyncConnection, since: datetime | None
) -> list[str]:
    """Stores with at least one event newer than `since`. None means all stores."""
    if since is None:
        result = await conn.execute("SELECT DISTINCT store_id FROM events")
    else:
        result = await conn.execute(
            'SELECT DISTINCT store_id FROM events WHERE "timestamp" > %s',
            (since,),
        )
    rows = await result.fetchall()
    return [row[0] for row in rows]


async def fetch_max_event_time_for_store(
    conn: AsyncConnection, store_id: str
) -> datetime | None:
    """MAX(timestamp) across all events for a store. Used to advance the cursor."""
    result = await conn.execute(
        'SELECT MAX("timestamp") FROM events WHERE store_id = %s',
        (store_id,),
    )
    row = await result.fetchone()
    return row[0] if row and row[0] is not None else None


async def upsert_daily_aggregates(
    conn: AsyncConnection, store_id: str, since: datetime
) -> int:
    """Recompute and upsert daily aggregates for all dates that have events newer than `since`.

    The CTE finds which calendar dates are "dirty" (have at least one new event),
    then recomputes metrics from ALL events on those dates — not just the new ones.
    This guarantees correctness when a date spans multiple aggregator cycles.

    Returns the number of (store_id, date) rows inserted or updated.
    """
    result = await conn.execute(
        """
        WITH affected_dates AS (
            SELECT DISTINCT "timestamp"::date AS d
            FROM events
            WHERE store_id = %s AND "timestamp" > %s
        ),
        computed AS (
            SELECT
                e.store_id,
                e."timestamp"::date                                                AS date,
                COUNT(DISTINCT su.user_id)                                         AS unique_users,
                COUNT(DISTINCT e.session_id)                                       AS sessions,
                COUNT(*) FILTER (WHERE e.event_type = 'page_view')                AS page_views,
                COUNT(*) FILTER (WHERE e.event_type = 'add_to_cart')              AS add_to_carts,
                COUNT(*) FILTER (WHERE e.event_type = 'checkout_start')           AS checkouts_started,
                COUNT(*) FILTER (WHERE e.event_type = 'checkout_success')         AS checkouts_completed
            FROM events e
            JOIN affected_dates ON e."timestamp"::date = affected_dates.d
            LEFT JOIN session_users su ON su.session_id = e.session_id
            WHERE e.store_id = %s
            GROUP BY e.store_id, e."timestamp"::date
        )
        INSERT INTO aggregates_daily
            (store_id, date, unique_users, sessions, page_views,
             add_to_carts, checkouts_started, checkouts_completed, updated_at)
        SELECT store_id, date, unique_users, sessions, page_views,
               add_to_carts, checkouts_started, checkouts_completed, NOW()
        FROM computed
        ON CONFLICT (store_id, date) DO UPDATE SET
            unique_users        = EXCLUDED.unique_users,
            sessions            = EXCLUDED.sessions,
            page_views          = EXCLUDED.page_views,
            add_to_carts        = EXCLUDED.add_to_carts,
            checkouts_started   = EXCLUDED.checkouts_started,
            checkouts_completed = EXCLUDED.checkouts_completed,
            updated_at          = EXCLUDED.updated_at
        """,
        (store_id, since, store_id),
    )
    return result.rowcount or 0


@dataclass(frozen=True)
class DailyAggregate:
    date: date
    unique_users: int
    sessions: int
    page_views: int
    add_to_carts: int
    checkouts_started: int
    checkouts_completed: int


async def fetch_store_report(
    conn: AsyncConnection, store_id: str, from_date: date, to_date: date
) -> list[DailyAggregate]:
    """Read pre-computed daily aggregates for a store within a date range."""
    result = await conn.execute(
        """
        SELECT date, unique_users, sessions, page_views, add_to_carts,
               checkouts_started, checkouts_completed
        FROM aggregates_daily
        WHERE store_id = %s AND date BETWEEN %s AND %s
        ORDER BY date
        """,
        (store_id, from_date, to_date),
    )
    rows = await result.fetchall()
    return [
        DailyAggregate(
            date=r[0],
            unique_users=r[1],
            sessions=r[2],
            page_views=r[3],
            add_to_carts=r[4],
            checkouts_started=r[5],
            checkouts_completed=r[6],
        )
        for r in rows
    ]