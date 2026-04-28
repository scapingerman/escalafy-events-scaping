from __future__ import annotations

from app.domain.models import Event
from app.infrastructure.database import get_pool
from app.infrastructure.logging_config import get_logger
from app.repositories.job_repository import JobRepository

logger = get_logger("services.event")


class EventService:
    def __init__(self, job_repository: JobRepository | None = None) -> None:
        self._job_repository = job_repository or JobRepository()

    async def accept_event(self, event: Event) -> int:
        async with get_pool().connection() as conn:
            async with conn.transaction():
                job_id = await self._job_repository.enqueue_event(conn, event)
        logger.info(
            "event accepted and enqueued",
            extra={"job_id": job_id, "store_id": event.store_id},
        )
        return job_id

    async def accept_batch(self, events: list[Event]) -> list[int]:
        async with get_pool().connection() as conn:
            async with conn.transaction():
                job_ids = await self._job_repository.enqueue_events(conn, events)

        logger.info(
            "batch accepted and enqueued",
            extra={"count": len(job_ids)},
        )
        return job_ids