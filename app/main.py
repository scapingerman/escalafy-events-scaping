from __future__ import annotations

import asyncio
import os
import sys
from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.api.ingestion import router as ingestion_router
from app.api.reporting import router as reporting_router
from app.infrastructure.database import close_pool, open_pool
from app.infrastructure.logging_config import configure_logging, get_logger

logger = get_logger("app.main")


if sys.platform == "win32":
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())


@asynccontextmanager
async def lifespan(_: FastAPI):
    configure_logging(os.getenv("LOG_LEVEL", "INFO"))
    await open_pool()
    logger.info("application started")
    try:
        yield
    finally:
        await close_pool()
        logger.info("application stopped")


app = FastAPI(title="Escalafy Events API", version="0.1.0", lifespan=lifespan)
app.include_router(ingestion_router)
app.include_router(reporting_router)