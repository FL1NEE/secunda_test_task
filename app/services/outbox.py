# -*- coding: utf-8 -*-
import asyncio
import logging

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.broker import broker, payments_exchange
from app.config import settings
from app.database import async_session_maker
from app.models import OutboxEvent, OutboxStatus

logger: logging.Logger = logging.getLogger("outbox_relay")

MAX_PUBLISH_ATTEMPTS: int = 5


async def _publish_batch() -> int:
    db: AsyncSession
    async with async_session_maker() as db:
        result = await db.execute(
            select(OutboxEvent)
            .where(OutboxEvent.status == OutboxStatus.PENDING)
            .order_by(OutboxEvent.created_at)
            .limit(settings.outbox_batch_size)
            .with_for_update(skip_locked = True)
        )
        events: list[OutboxEvent] = list(result.scalars().all())
        if not events:
            return 0

        event: OutboxEvent
        for event in events:
            try:
                await broker.publish(
                    event.payload,
                    exchange = payments_exchange,
                    routing_key = settings.payments_new_queue,
                    persist = True,
                    headers = \
                    {
                        "x-retry-count": "0"
                    }
                )
                event.status = OutboxStatus.PUBLISHED
                event.published_at = func.now()
            except Exception:
                logger.exception("Failed to publish outbox event %s", event.id)
                event.attempts += 1
                event.status = (
                    OutboxStatus.FAILED
                    if event.attempts >= MAX_PUBLISH_ATTEMPTS
                    else OutboxStatus.PENDING
                )

        await db.commit()
        return len(events)


async def outbox_relay_loop() -> None:
    logger.info("Outbox relay loop started")
    while True:
        try:
            await _publish_batch()
        except Exception:
            logger.exception("Outbox relay iteration failed")
        await asyncio.sleep(settings.outbox_poll_interval_seconds)