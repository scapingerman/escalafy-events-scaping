from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from psycopg import AsyncConnection
from psycopg.types.json import Jsonb

from app.domain.models import Event
from app.infrastructure.logging_config import get_logger

logger = get_logger("repositories.job")


@dataclass(frozen=True)
class Job:
    id: int
    payload: dict[str, Any]
    attempts: int


class JobRepository:
    @staticmethod
    def _event_to_payload(event: Event) -> dict[str, str]:
        return {
            "store_id": event.store_id,
            "event_type": event.event_type,
            "session_id": event.session_id,
            "timestamp": event.timestamp.isoformat(),
            "user_ip": event.user_ip,
            "event_object_id": event.event_object_id,
        }

    async def enqueue_event(self, conn: AsyncConnection, event: Event) -> int:
        query = """
            INSERT INTO event_jobs (payload, status)
            VALUES (%s, 'pending')
            RETURNING id
        """
        result = await conn.execute(query, (Jsonb(self._event_to_payload(event)),))
        row = await result.fetchone()
        if row is None:
            raise RuntimeError("failed to enqueue event job")
        job_id = int(row[0])
        logger.info("job enqueued", extra={"job_id": job_id})
        return job_id

    async def enqueue_events(
        self, conn: AsyncConnection, events: list[Event]
    ) -> list[int]:
        if not events:
            return []
        query = """
            INSERT INTO event_jobs (payload, status)
            SELECT payload, 'pending'
            FROM jsonb_array_elements(%s::jsonb) AS payload
            RETURNING id
        """
        payloads = [self._event_to_payload(event) for event in events]
        result = await conn.execute(query, (Jsonb(payloads),))
        rows = await result.fetchall()
        job_ids = [int(row[0]) for row in rows]
        logger.info("jobs enqueued", extra={"count": len(job_ids)})
        return job_ids

    async def fetch_pending_jobs(
        self, conn: AsyncConnection, limit: int
    ) -> list[Job]:
        query = """
            SELECT id, payload, attempts
            FROM event_jobs
            WHERE status = 'pending'
            ORDER BY id
            LIMIT %s
            FOR UPDATE SKIP LOCKED
        """
        result = await conn.execute(query, (limit,))
        rows = await result.fetchall()
        return [Job(id=int(row[0]), payload=dict(row[1]), attempts=int(row[2])) for row in rows]

    async def mark_jobs_processed(
        self, conn: AsyncConnection, job_ids: list[int]
    ) -> None:
        if not job_ids:
            return
        query = """
            UPDATE event_jobs
            SET status = 'processed',
                processed_at = NOW()
            WHERE id = ANY(%s)
        """
        await conn.execute(query, (job_ids,))
        logger.info("jobs marked processed", extra={"count": len(job_ids)})

    async def mark_job_failed(
        self, conn: AsyncConnection, job_id: int, error_message: str
    ) -> None:
        query = """
            UPDATE event_jobs
            SET status = 'failed',
                attempts = attempts + 1,
                error_message = %s,
                processed_at = NOW()
            WHERE id = %s
        """
        await conn.execute(query, (error_message[:1000], job_id))
        logger.warning("job marked failed", extra={"job_id": job_id})
