# -*- coding: utf-8 -*-
import asyncio
import logging
from contextlib import asynccontextmanager
from typing import AsyncIterator

from fastapi import FastAPI

from app.api.payments import router as payments_router
from app.broker import broker, declare_topology
from app.services.outbox import outbox_relay_loop

logging.basicConfig(level = logging.INFO)


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    await declare_topology()
    relay_task: asyncio.Task = asyncio.create_task(outbox_relay_loop())
    yield
    relay_task.cancel()
    await broker.close()


app: FastAPI = FastAPI(title = "Payments Processing Service", lifespan = lifespan)
app.include_router(payments_router)


@app.get("/health")
async def health() -> dict:
    payload: dict = \
    {
        "status": "ok"
    }
    return payload