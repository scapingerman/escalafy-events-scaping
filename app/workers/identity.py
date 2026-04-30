"""Identity worker.

Periodically resolves user identity from raw events. Implements the union-find
rules: same IP within a store => same user; same checkout id => same user.

Runs as a long-lived process. Each cycle:
  1. Pick up events newer than the per-store cursor.
  2. Upsert sessions from those events.
  3. Create users for orphan sessions.
  4. Merge users by shared IP.
  5. Merge users by shared checkout id.
  6. Clean up orphan users.
  7. Advance the cursor.

All steps for a given store run inside a single transaction. Cursor
advancement is the last step, so a crash mid-cycle just replays the same
events on the next run — idempotent thanks to UPSERT semantics.
"""

from __future__ import annotations

import asyncio
import os
import signal
import sys
from typing import Final

from app.infrastructure.database import close_pool, get_pool, open_pool
from app.infrastructure.logging_config import configure_logging, get_logger
from app.repositories.identity_repository import (
    assign_users_to_new_sessions,
    cleanup_orphan_users,
    fetch_active_stores,
    fetch_identity_cursor,
    fetch_max_event_time,
    merge_users_by_shared_checkout,
    merge_users_by_shared_ip,
    update_identity_cursor,
    upsert_sessions_from_events,
)

_logger = get_logger("identity")

_DEFAULT_INTERVAL_SECONDS: Final[float] = 30.0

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
    """Run the full identity pipeline for one store, in one transaction."""
    pool = get_pool()
    async with pool.connection() as conn:
        async with conn.transaction():
            cursor = await fetch_identity_cursor(conn, store_id)
            sessions_upserted = await upsert_sessions_from_events(
                conn, store_id, cursor
            )
            users_created = await assign_users_to_new_sessions(conn, store_id)
            ip_merges = await merge_users_by_shared_ip(conn, store_id)
            checkout_merges = await merge_users_by_shared_checkout(conn, store_id)
            orphan_users_cleaned = await cleanup_orphan_users(conn, store_id)

            new_cursor = await fetch_max_event_time(conn)
            if new_cursor is not None:
                await update_identity_cursor(conn, store_id, new_cursor)

    return {
        "sessions_upserted": sessions_upserted,
        "users_created": users_created,
        "ip_merges": ip_merges,
        "checkout_merges": checkout_merges,
        "orphan_users_cleaned": orphan_users_cleaned,
    }


async def _run_cycle() -> None:
    """One full cycle: process every store with new events."""
    pool = get_pool()
    async with pool.connection() as conn:
        # Stores active since the oldest cursor — for a first run, all stores.
        stores = await fetch_active_stores(conn, since=None)

    if not stores:
        return

    for store_id in stores:
        try:
            outcome = await _process_store(store_id)
        except Exception as exc:  # noqa: BLE001  (logged and continue)
            _logger.error(
                "store identity cycle failed",
                extra={
                    "store_id": store_id,
                    "error_type": type(exc).__name__,
                    "error": str(exc),
                },
            )
            continue

        if any(outcome.values()):
            _logger.info(
                "store identity cycle ok",
                extra={"store_id": store_id, **outcome},
            )


async def run() -> None:
    interval = float(os.getenv("IDENTITY_INTERVAL_SECONDS", _DEFAULT_INTERVAL_SECONDS))
    _logger.info("identity worker starting", extra={"interval_s": interval})

    while not _shutdown_requested:
        try:
            await _run_cycle()
        except Exception as exc:  # noqa: BLE001  (logged and retry)
            _logger.error(
                "identity cycle unexpected error",
                extra={"error_type": type(exc).__name__, "error": str(exc)},
            )
        await asyncio.sleep(interval)

    _logger.info("identity worker exited cleanly")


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