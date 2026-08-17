# -*- coding: utf-8 -*-
from faststream.rabbit import ExchangeType, RabbitBroker, RabbitExchange, RabbitQueue

from app.config import settings

broker: RabbitBroker = RabbitBroker(settings.rabbitmq_url)

payments_exchange: RabbitExchange = RabbitExchange(
    settings.payments_exchange, type = ExchangeType.DIRECT, durable = True
)
retry_exchange: RabbitExchange = RabbitExchange(
    settings.payments_retry_exchange, type = ExchangeType.DIRECT, durable = True
)
dlx_exchange: RabbitExchange = RabbitExchange(
    settings.payments_dlx_exchange, type = ExchangeType.DIRECT, durable = True
)

payments_new_queue: RabbitQueue = RabbitQueue(
    settings.payments_new_queue,
    durable = True,
    routing_key = settings.payments_new_queue
)

dlq_queue: RabbitQueue = RabbitQueue(
    settings.payments_dlq,
    durable = True,
    routing_key = settings.payments_dlq
)


def retry_routing_key(attempt: int) -> str:
    key: str = f"retry.{attempt}"
    return key


def retry_queue_for_attempt(attempt: int) -> RabbitQueue:
    delay_ms: int = settings.retry_base_delay_ms * (2 ** (attempt - 1))
    queue: RabbitQueue = RabbitQueue(
        f"payments.retry.{attempt}",
        durable = True,
        routing_key = retry_routing_key(attempt),
        arguments = \
        {
            "x-message-ttl": delay_ms,
            "x-dead-letter-exchange": settings.payments_exchange,
            "x-dead-letter-routing-key": settings.payments_new_queue
        }
    )
    return queue


async def declare_topology() -> None:
    await broker.connect()

    declared_payments_exchange = await broker.declare_exchange(payments_exchange)
    declared_new_queue = await broker.declare_queue(payments_new_queue)
    await declared_new_queue.bind(
        declared_payments_exchange, routing_key = settings.payments_new_queue
    )

    declared_retry_exchange = await broker.declare_exchange(retry_exchange)
    attempt: int
    for attempt in (1, 2, 3):
        retry_queue: RabbitQueue = retry_queue_for_attempt(attempt)
        declared_retry_queue = await broker.declare_queue(retry_queue)
        await declared_retry_queue.bind(
            declared_retry_exchange, routing_key = retry_routing_key(attempt)
        )

    declared_dlx_exchange = await broker.declare_exchange(dlx_exchange)
    declared_dlq_queue = await broker.declare_queue(dlq_queue)
    await declared_dlq_queue.bind(
        declared_dlx_exchange, routing_key = settings.payments_dlq
    )