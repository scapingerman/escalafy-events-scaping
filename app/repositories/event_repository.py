from __future__ import annotations

from app.domain.models import Event
from app.infrastructure.database import get_pool
from app.infrastructure.logging_config import get_logger

logger = get_logger("repositories.event")


class EventRepository:
    async def insert_event(self, event: Event) -> bool:
        query = """
            INSERT INTO events (
                store_id,
                session_id,
                user_ip,
                event_type,
                event_object_id,
                "timestamp"
            )
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT ON CONSTRAINT events_dedup_key DO NOTHING
            RETURNING id
        """
        async with get_pool().connection() as conn:
            result = await conn.execute(
                query,
                (
                    event.store_id,
                    event.session_id,
                    event.user_ip,
                    event.event_type,
                    event.event_object_id,
                    event.timestamp,
                ),
            )
            row = await result.fetchone()
            inserted = row is not None

        if inserted:
            logger.info("event inserted", extra={"store_id": event.store_id})
        else:
            logger.info(
                "event deduplicated",
                extra={"store_id": event.store_id, "event_type": event.event_type},
            )
        return inserted