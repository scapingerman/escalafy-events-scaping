"""Aggregator worker.

Periodically computes daily analytics from raw events and upserts them into
aggregates_daily. Designed to run alongside the identity worker without
coordination — it uses its own cursor (aggregator_cursor) so both workers
advance independently.

Each cycle:
  1. Find stores with any events.
  2. For each store, inside a single transaction:
     a. Read the per-store cursor (last processed timestamp).
     b. Recompute aggregates for every date that has events newer than cursor.
     c. Advance the cursor to MAX(timestamp) for that store.

Recomputing the full date (not just new events) keeps counts correct when a
date spans multiple aggregator cycles.
"""

from __future__ import annotations

import asyncio
import os
import signal
import sys
from datetime import datetime, timezone
from typing import Final

from app.infrastructure.database import close_pool, get_pool, open_pool
from app.infrastructure.logging_config import configure_logging, get_logger
from app.repositories import aggregate_repository

_logger = get_logger("aggregator")

_DEFAULT_INTERVAL_SECONDS: Final[float] = 30.0
_EPOCH: Final[datetime] = datetime(1970, 1, 1, tzinfo=timezone.utc)

_shutdown_requested: bool = False


def _install_signal_handlers() -> None:
    def _handler(signum: int, _frame: object) -> None:
        global _shutdown_requested
        _shutdown_requested = True
        _logger.info(
            "shutdown signal received, will exit after current cycle",
            extra={"signal": signal.Signals(signum).name},
        )

    signal.signal(signal.SIGTERM, _handler)
    signal.signal(signal.SIGINT, _handler)


async def _process_store(store_id: str) -> dict[str, int]:
    """Run the full aggregation pipeline for one store, in one transaction."""
    pool = get_pool()
    async with pool.connection() as conn:
        async with conn.transaction():
            cursor = await aggregate_repository.fetch_cursor(conn, store_id)
            since = cursor if cursor is not None else _EPOCH

            dates_updated = await aggregate_repository.upsert_daily_aggregates(
                conn, store_id, since
            )

            new_cursor = await aggregate_repository.fetch_max_event_time_for_store(
                conn, store_id
            )
            if new_cursor is not None and (cursor is None or new_cursor > cursor):
                await aggregate_repository.update_cursor(conn, store_id, new_cursor)

    return {"dates_updated": dates_updated}


async def _run_cycle() -> None:
    """One full cycle: process every store."""
    pool = get_pool()
    async with pool.connection() as conn:
        stores = await aggregate_repository.fetch_active_stores(conn, since=None)

    if not stores:
        return

    for store_id in stores:
        try:
            outcome = await _process_store(store_id)
        except Exception as exc:  # noqa: BLE001  (logged and continue)
            _logger.error(
                "store aggregation cycle failed",
                extra={
                    "store_id": store_id,
                    "error_type": type(exc).__name__,
                    "error": str(exc),
                },
            )
            continue

        if outcome["dates_updated"] > 0:
            _logger.info(
                "store aggregation cycle ok",
                extra={"store_id": store_id, **outcome},
            )


async def run() -> None:
    interval = float(
        os.getenv("AGGREGATION_INTERVAL_SECONDS", _DEFAULT_INTERVAL_SECONDS)
    )
    _logger.info("aggregator worker starting", extra={"interval_s": interval})

    while not _shutdown_requested:
        try:
            await _run_cycle()
        except Exception as exc:  # noqa: BLE001  (logged and retry)
            _logger.error(
                "aggregator cycle unexpected error",
                extra={"error_type": type(exc).__name__, "error": str(exc)},
            )
        await asyncio.sleep(interval)

    _logger.info("aggregator worker exited cleanly")


async def main() -> None:
    configure_logging(os.getenv("LOG_LEVEL", "INFO"))
    _install_signal_handlers()
    await open_pool()
    try:
        await run()
    finally:
        await close_pool()


if __name__ == "__main__":
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    asyncio.run(main())
