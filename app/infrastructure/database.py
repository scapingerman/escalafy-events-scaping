"""PostgreSQL connection pool.

Single source of truth for database connectivity. Every layer that needs to
talk to Postgres goes through ``get_pool()``. The pool is created once at
process startup and reused for the entire process lifetime.

Pool sizing rationale: at this stage we serve a moderate-throughput API plus
two background workers. A small pool (default 5) keeps connection state low
on the Postgres side while leaving headroom for bursts. Tunable via env vars.
"""

from __future__ import annotations

import os
from typing import Final

from psycopg_pool import AsyncConnectionPool

from app.infrastructure.logging_config import get_logger

_logger = get_logger("infrastructure.database")

_DEFAULT_MIN_SIZE: Final[int] = 1
_DEFAULT_MAX_SIZE: Final[int] = 5

_pool: AsyncConnectionPool | None = None


def _build_dsn() -> str:
    """Build the Postgres DSN from environment, with a local-dev fallback."""
    dsn = os.getenv("DATABASE_URL")
    if not dsn:
        raise RuntimeError(
            "DATABASE_URL environment variable is required. "
            "Example: postgresql://user:pass@host:5432/dbname"
        )
    return dsn


async def open_pool() -> AsyncConnectionPool:
    """Create and open the connection pool. Idempotent.

    Reads pool sizing from POOL_MIN_SIZE and POOL_MAX_SIZE env vars, falling
    back to safe defaults. Should be called once at process startup, before
    any code attempts to acquire a connection.
    """
    global _pool
    if _pool is not None:
        return _pool

    min_size = int(os.getenv("POOL_MIN_SIZE", _DEFAULT_MIN_SIZE))
    max_size = int(os.getenv("POOL_MAX_SIZE", _DEFAULT_MAX_SIZE))

    pool = AsyncConnectionPool(
        conninfo=_build_dsn(),
        min_size=min_size,
        max_size=max_size,
        open=False,
    )
    await pool.open()
    await pool.wait()  # block until min_size connections are ready

    _logger.info(
        "database pool opened",
        extra={"min_size": min_size, "max_size": max_size},
    )
    _pool = pool
    return _pool


async def close_pool() -> None:
    """Close the connection pool. Safe to call even if never opened."""
    global _pool
    if _pool is None:
        return
    await _pool.close()
    _logger.info("database pool closed")
    _pool = None


def get_pool() -> AsyncConnectionPool:
    """Return the active pool. Raises if ``open_pool`` was not called."""
    if _pool is None:
        raise RuntimeError(
            "database pool not initialized; call open_pool() at startup"
        )
    return _pool