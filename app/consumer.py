# -*- coding: utf-8 -*-
import logging

from faststream import FastStream
from faststream.rabbit import RabbitMessage

from app.broker import (
    broker,
    declare_topology,
    dlx_exchange,
    payments_new_queue,
    retry_exchange,
    retry_routing_key
)
from app.config import settings
from app.services.payment_processor import process_payment_message

logger: logging.Logger = logging.getLogger("consumer")

app: FastStream = FastStream(broker, title = "Payments Consumer")


@app.on_startup
async def on_startup() -> None:
    await declare_topology()


@broker.subscriber(payments_new_queue, no_ack = True)
async def handle_payment_new(payload: dict, message: RabbitMessage) -> None:
    retry_count: int = int(message.headers.get("x-retry-count", "0"))

    try:
        await process_payment_message(payload)
    except Exception:
        logger.exception(
            "Failed to process payment message (attempt %s): %s",
            retry_count + 1,
            payload
        )
        await _handle_failure(payload, retry_count)
        await message.ack()
        return

    await message.ack()


async def _handle_failure(payload: dict, retry_count: int) -> None:
    next_attempt: int = retry_count + 1

    if next_attempt > settings.max_delivery_attempts:
        logger.error(
            "Payment message exceeded max delivery attempts, sending to DLQ: %s",
            payload
        )
        await broker.publish(
            payload,
            exchange = dlx_exchange,
            routing_key = settings.payments_dlq,
            persist = True,
            headers = \
            {
                "x-retry-count": str(next_attempt)
            }
        )
        return

    logger.warning(
        "Scheduling retry %s/%s for payment message: %s",
        next_attempt,
        settings.max_delivery_attempts,
        payload
    )
    await broker.publish(
        payload,
        exchange = retry_exchange,
        routing_key = retry_routing_key(next_attempt),
        persist = True,
        headers = \
        {
            "x-retry-count": str(next_attempt)
        }
    )