"""Identity-related queries: sessions, users, session→user mapping.

This repository operates on the derived identity model. It does NOT touch
events directly except via read-only queries; it never modifies events.
The consumer worker writes events; this worker resolves identity over them.

Concurrency notes:
* Safe to run alongside the consumer: writes target sessions/users/session_users
  while the consumer writes events/event_jobs. No table contention.
* Safe to run as multiple replicas: every write uses UPSERT semantics, and
  union operations live inside transactions managed by the caller.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Any

from psycopg import AsyncConnection

from app.infrastructure.logging_config import get_logger

logger = get_logger("repositories.identity")


@dataclass(frozen=True)
class SessionRecord:
    """A row from the sessions table."""

    session_id: str
    store_id: str
    user_ip: str
    first_seen: datetime
    last_seen: datetime


async def fetch_max_event_time(conn: AsyncConnection) -> datetime | None:
    """Latest event timestamp across all events. Used to advance the cursor."""
    result = await conn.execute('SELECT MAX("timestamp") FROM events')
    row = await result.fetchone()
    return row[0] if row and row[0] is not None else None


async def fetch_cursor(conn: AsyncConnection, store_id: str) -> datetime | None:
    """Latest event time already processed for a given store."""
    result = await conn.execute(
        "SELECT last_event_time FROM aggregator_cursor WHERE store_id = %s",
        (store_id,),
    )
    row = await result.fetchone()
    return row[0] if row else None


async def update_cursor(
    conn: AsyncConnection, store_id: str, last_event_time: datetime
) -> None:
    """Advance (or create) the cursor for a store."""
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
    """Stores with at least one event newer than `since`. None means 'all stores'."""
    if since is None:
        result = await conn.execute("SELECT DISTINCT store_id FROM events")
    else:
        result = await conn.execute(
            'SELECT DISTINCT store_id FROM events WHERE "timestamp" > %s',
            (since,),
        )
    rows = await result.fetchall()
    return [row[0] for row in rows]


async def upsert_sessions_from_events(
    conn: AsyncConnection, store_id: str, since: datetime | None
) -> int:
    """Insert or update sessions table from events newer than `since`.

    For each (store_id, session_id, user_ip) seen in events, ensure a row in
    sessions exists with the correct first_seen/last_seen aggregates.
    """
    base_select = """
        SELECT
            session_id,
            store_id,
            (ARRAY_AGG(user_ip ORDER BY "timestamp"))[1] AS user_ip,
            MIN("timestamp") AS first_seen,
            MAX("timestamp") AS last_seen
        FROM events
        WHERE store_id = %s
    """
    on_conflict = """
        ON CONFLICT (session_id) DO UPDATE SET
            last_seen = GREATEST(sessions.last_seen, EXCLUDED.last_seen),
            updated_at = NOW()
    """

    if since is None:
        query = f"""
            INSERT INTO sessions (session_id, store_id, user_ip, first_seen, last_seen)
            {base_select}
            GROUP BY session_id, store_id
            {on_conflict}
        """
        params: tuple[object, ...] = (store_id,)
    else:
        query = f"""
            INSERT INTO sessions (session_id, store_id, user_ip, first_seen, last_seen)
            {base_select}
              AND "timestamp" > %s
            GROUP BY session_id, store_id
            {on_conflict}
        """
        params = (store_id, since)

    result = await conn.execute(query, params)
    return result.rowcount or 0


async def assign_users_to_new_sessions(
    conn: AsyncConnection, store_id: str
) -> int:
    """Create a user for every session in `store_id` that has no user yet.

    One new user per orphan session. Subsequent merges (by IP / checkout) will
    coalesce these users when applicable.
    """
    query = """
        WITH new_users AS (
            INSERT INTO users (store_id)
            SELECT s.store_id
            FROM sessions s
            LEFT JOIN session_users su ON su.session_id = s.session_id
            WHERE s.store_id = %s AND su.session_id IS NULL
            RETURNING id
        )
        SELECT COUNT(*) FROM new_users
    """
    # The CTE is execution-only; we need a second pass to wire session→user.
    # We do both in a single query by bundling the inserts together.
    bundled = """
        WITH orphan_sessions AS (
            SELECT s.session_id, s.store_id
            FROM sessions s
            LEFT JOIN session_users su ON su.session_id = s.session_id
            WHERE s.store_id = %s AND su.session_id IS NULL
        ),
        new_users AS (
            INSERT INTO users (store_id)
            SELECT store_id FROM orphan_sessions
            RETURNING id
        ),
        numbered_orphans AS (
            SELECT session_id, ROW_NUMBER() OVER () AS rn
            FROM orphan_sessions
        ),
        numbered_users AS (
            SELECT id, ROW_NUMBER() OVER () AS rn
            FROM new_users
        )
        INSERT INTO session_users (session_id, user_id)
        SELECT no.session_id, nu.id
        FROM numbered_orphans no
        JOIN numbered_users nu ON nu.rn = no.rn
        RETURNING session_id
    """
    result = await conn.execute(bundled, (store_id,))
    rows = await result.fetchall()
    return len(rows)


async def merge_users_by_shared_ip(
    conn: AsyncConnection, store_id: str
) -> int:
    """Apply the shared-IP rule.

    For each (store_id, user_ip) where multiple distinct user_ids exist among
    that group's sessions, pick the smallest user_id as the canonical one and
    repoint the rest. Returns the number of session_users rows repointed.
    """
    query = """
        WITH ip_groups AS (
            SELECT
                s.user_ip,
                MIN(su.user_id) AS canonical_user_id
            FROM sessions s
            JOIN session_users su ON su.session_id = s.session_id
            WHERE s.store_id = %s
            GROUP BY s.user_ip
            HAVING COUNT(DISTINCT su.user_id) > 1
        ),
        repointed AS (
            UPDATE session_users su
            SET user_id = ig.canonical_user_id, updated_at = NOW()
            FROM sessions s, ip_groups ig
            WHERE su.session_id = s.session_id
              AND s.store_id = %s
              AND s.user_ip = ig.user_ip
              AND su.user_id <> ig.canonical_user_id
            RETURNING su.session_id
        )
        SELECT COUNT(*) FROM repointed
    """
    result = await conn.execute(query, (store_id, store_id))
    row = await result.fetchone()
    return int(row[0]) if row else 0


async def merge_users_by_shared_checkout(
    conn: AsyncConnection, store_id: str
) -> int:
    """Apply the shared-checkout rule.

    Two sessions that emit events with the same checkout id (event_object_id
    where event_type ∈ {checkout_start, checkout_success}) belong to the same
    user. Repoint to the smallest user_id of the group.
    """
    query = """
        WITH checkout_groups AS (
            SELECT
                e.event_object_id,
                MIN(su.user_id) AS canonical_user_id
            FROM events e
            JOIN session_users su ON su.session_id = e.session_id
            WHERE e.store_id = %s
              AND e.event_type IN ('checkout_start', 'checkout_success')
            GROUP BY e.event_object_id
            HAVING COUNT(DISTINCT su.user_id) > 1
        ),
        repointed AS (
            UPDATE session_users su
            SET user_id = cg.canonical_user_id, updated_at = NOW()
            FROM events e, checkout_groups cg
            WHERE su.session_id = e.session_id
              AND e.store_id = %s
              AND e.event_type IN ('checkout_start', 'checkout_success')
              AND e.event_object_id = cg.event_object_id
              AND su.user_id <> cg.canonical_user_id
            RETURNING su.session_id
        )
        SELECT COUNT(*) FROM repointed
    """
    result = await conn.execute(query, (store_id, store_id))
    row = await result.fetchone()
    return int(row[0]) if row else 0


async def cleanup_orphan_users(conn: AsyncConnection, store_id: str) -> int:
    """Delete users in `store_id` that no longer have any session pointing to them.

    These appear after merges: when user X is repointed away, no session_users
    row references it anymore. Removing them keeps the users table clean.
    """
    result = await conn.execute(
        """
        DELETE FROM users
        WHERE store_id = %s
          AND id NOT IN (SELECT user_id FROM session_users)
        """,
        (store_id,),
    )
    return result.rowcount or 0


async def fetch_identity_cursor(conn: AsyncConnection, store_id: str) -> datetime | None:
    """Latest event time already processed by the identity worker for a given store."""
    result = await conn.execute(
        "SELECT last_event_time FROM identity_cursor WHERE store_id = %s",
        (store_id,),
    )
    row = await result.fetchone()
    return row[0] if row else None


async def update_identity_cursor(
    conn: AsyncConnection, store_id: str, last_event_time: datetime
) -> None:
    """Advance (or create) the identity cursor for a store."""
    await conn.execute(
        """
        INSERT INTO identity_cursor (store_id, last_event_time, updated_at)
        VALUES (%s, %s, NOW())
        ON CONFLICT (store_id) DO UPDATE SET
            last_event_time = EXCLUDED.last_event_time,
            updated_at = NOW()
        """,
        (store_id, last_event_time),
    )