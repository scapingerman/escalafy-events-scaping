"""Read-only queries for reporting endpoints.

Touches events, sessions, and session_users to reconstruct user journeys.
Never writes to any table.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime

from psycopg import AsyncConnection

from app.infrastructure.logging_config import get_logger

logger = get_logger("repositories.reporting")


@dataclass(frozen=True)
class EventRow:
    event_type: str
    timestamp: datetime
    event_object_id: str


@dataclass(frozen=True)
class SessionRow:
    session_id: str
    store_id: str
    first_seen: datetime
    last_seen: datetime
    events: tuple[EventRow, ...]


@dataclass(frozen=True)
class JourneyResult:
    user_id: int
    sessions: tuple[SessionRow, ...]


async def fetch_journey(
    conn: AsyncConnection, checkout_id: str
) -> JourneyResult | None:
    """Return the full session journey for the user associated with a checkout id.

    Looks up the user via a checkout event (checkout_start or checkout_success
    with the given event_object_id), then fetches all sessions for that user
    ordered chronologically with their events.

    Returns None if no event matches the checkout_id.
    """
    result = await conn.execute(
        """
        SELECT su.user_id
        FROM events e
        JOIN session_users su ON su.session_id = e.session_id
        WHERE e.event_object_id = %s
          AND e.event_type IN ('checkout_start', 'checkout_success')
        LIMIT 1
        """,
        (checkout_id,),
    )
    row = await result.fetchone()
    if row is None:
        return None
    user_id: int = row[0]

    result = await conn.execute(
        """
        SELECT s.session_id, s.store_id, s.first_seen, s.last_seen
        FROM sessions s
        JOIN session_users su ON su.session_id = s.session_id
        WHERE su.user_id = %s
        ORDER BY s.first_seen
        """,
        (user_id,),
    )
    session_rows = await result.fetchall()

    sessions: list[SessionRow] = []
    for session_id, store_id, first_seen, last_seen in session_rows:
        result = await conn.execute(
            """
            SELECT event_type, "timestamp", event_object_id
            FROM events
            WHERE session_id = %s
            ORDER BY "timestamp"
            """,
            (session_id,),
        )
        event_rows = await result.fetchall()
        sessions.append(
            SessionRow(
                session_id=session_id,
                store_id=store_id,
                first_seen=first_seen,
                last_seen=last_seen,
                events=tuple(
                    EventRow(event_type=r[0], timestamp=r[1], event_object_id=r[2])
                    for r in event_rows
                ),
            )
        )

    return JourneyResult(user_id=user_id, sessions=tuple(sessions))
