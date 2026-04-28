"""Consumer worker.

Drains the event_jobs queue continuously and persists events into the
events table. Runs as a long-lived process; one or more replicas can run
concurrently and they coordinate through Postgres' SELECT FOR UPDATE SKIP
LOCKED semantics — no external coordination needed.

Delivery guarantees:
* At-least-once: all per-job work happens inside a single transaction that
  also holds the row locks. A crash before COMMIT triggers an automatic
  ROLLBACK, releasing the locks and returning jobs to 'pending'.
* Idempotent inserts: the events table has a UNIQUE constraint on the
  business identity columns. Duplicate events become INSERT ... ON CONFLICT
  DO NOTHING — silently absorbed.
* Poison-pill tolerant: malformed payloads (bad JSON, missing fields, bad
  enum values) are caught per-job and the job is marked 'failed' without
  affecting the rest of the batch.
"""

from __future__ import annotations

import asyncio
import os
import signal
import sys
from dataclasses import dataclass
from datetime import datetime
from typing import Final

from app.domain.models import Event
from app.infrastructure.database import close_pool, get_pool, open_pool
from app.infrastructure.logging_config import configure_logging, get_logger
from app.repositories.event_repository import EventRepository
from app.repositories.job_repository import Job, JobRepository

_logger = get_logger("consumer")

_DEFAULT_BATCH_SIZE: Final[int] = 100
_DEFAULT_POLL_INTERVAL_SECONDS: Final[float] = 1.0

# Module-level flag flipped by the SIGTERM handler. The main loop checks it
# at the top of each iteration. Module-global is appropriate here: there is
# exactly one consumer process per container, and signals are process-wide.
_shutdown_requested: bool = False
_job_repository = JobRepository()
_event_repository = EventRepository()


@dataclass(frozen=True)
class BatchOutcome:
    """Result of processing a single batch. Used for logging and metrics."""

    fetched: int
    succeeded: int
    failed: int
    deduplicated: int


def _install_signal_handlers() -> None:
    """Wire SIGTERM and SIGINT to a graceful shutdown flag.

    Docker sends SIGTERM on `docker stop`; SIGINT covers Ctrl+C in local dev.
    We flip the flag and let the loop finish its current batch cleanly.
    """

    def _handler(signum: int, _frame: object) -> None:
        global _shutdown_requested
        _shutdown_requested = True
        _logger.info(
            "shutdown signal received, will exit after current batch",
            extra={"signal": signal.Signals(signum).name},
        )

    signal.signal(signal.SIGTERM, _handler)
    signal.signal(signal.SIGINT, _handler)


def _payload_to_event(payload: dict[str, object]) -> Event:
    """Reconstruct an Event from a queued JSON payload.

    Raises:
        KeyError: if a required field is missing.
        ValueError: if a field has an invalid value (e.g. naive timestamp,
            unknown event_type).
        TypeError: if a field has the wrong shape.
    These are caught by the caller and treated as poison-pill signals.
    """
    timestamp_raw = payload["timestamp"]
    if not isinstance(timestamp_raw, str):
        raise TypeError("timestamp must be a string")
    timestamp = datetime.fromisoformat(timestamp_raw.replace("Z", "+00:00"))

    event_type = payload["event_type"]
    if event_type not in (
        "page_view",
        "add_to_cart",
        "checkout_start",
        "checkout_success",
    ):
        raise ValueError(f"unknown event_type: {event_type!r}")

    return Event(
        store_id=str(payload["store_id"]),
        event_type=event_type,  # type: ignore[arg-type]
        session_id=str(payload["session_id"]),
        timestamp=timestamp,
        user_ip=str(payload["user_ip"]),
        event_object_id=str(payload["event_object_id"]),
    )


async def _process_batch(batch_size: int) -> BatchOutcome:
    """Atomically fetch and process up to `batch_size` jobs.

    Everything happens inside one transaction: the SELECT FOR UPDATE that
    locks the rows, the inserts into events, and the status updates on
    event_jobs. The COMMIT (implicit at the end of the `transaction()`
    block) releases the locks. A crash before COMMIT triggers ROLLBACK and
    the jobs return to 'pending'.
    """
    pool = get_pool()
    async with pool.connection() as conn:
        async with conn.transaction():
            jobs: list[Job] = await _job_repository.fetch_pending_jobs(conn, limit=batch_size)
            if not jobs:
                return BatchOutcome(fetched=0, succeeded=0, failed=0, deduplicated=0)

            successful_ids: list[int] = []
            failures: list[tuple[int, str]] = []
            deduplicated = 0

            for job in jobs:
                try:
                    event = _payload_to_event(job.payload)
                    inserted = await _event_repository.insert_event(conn, event)
                    if not inserted:
                        deduplicated += 1
                    successful_ids.append(job.id)
                except (KeyError, ValueError, TypeError) as exc:
                    failures.append((job.id, f"{type(exc).__name__}: {exc}"))

            if successful_ids:
                await _job_repository.mark_jobs_processed(conn, successful_ids)
            for job_id, message in failures:
                await _job_repository.mark_job_failed(conn, job_id, message)

            return BatchOutcome(
                fetched=len(jobs),
                succeeded=len(successful_ids),
                failed=len(failures),
                deduplicated=deduplicated,
            )


async def run() -> None:
    """Main consumer loop. Polls the queue, processes batches, repeats."""
    batch_size = int(os.getenv("BATCH_SIZE", _DEFAULT_BATCH_SIZE))
    poll_interval = float(
        os.getenv("POLL_INTERVAL_SECONDS", _DEFAULT_POLL_INTERVAL_SECONDS)
    )

    _logger.info(
        "consumer starting",
        extra={"batch_size": batch_size, "poll_interval_s": poll_interval},
    )

    while not _shutdown_requested:
        try:
            outcome = await _process_batch(batch_size)
        except Exception as exc:
            # An unexpected error here is a bug, not a poison pill.
            # Log loudly, sleep, retry. We do not crash the worker — that
            # would just trigger a Docker restart loop with no diagnostics.
            _logger.error(
                "unexpected error processing batch",
                extra={"error_type": type(exc).__name__, "error": str(exc)},
            )
            await asyncio.sleep(poll_interval)
            continue

        if outcome.fetched == 0:
            await asyncio.sleep(poll_interval)
            continue

        _logger.info(
            "batch processed",
            extra={
                "fetched": outcome.fetched,
                "succeeded": outcome.succeeded,
                "failed": outcome.failed,
                "deduplicated": outcome.deduplicated,
            },
        )

    _logger.info("consumer loop exited cleanly")


async def main() -> None:
    """Entrypoint for `python -m app.workers.consumer`."""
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