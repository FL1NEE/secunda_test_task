# -*- coding: utf-8 -*-
import uuid

from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import OutboxEvent, Payment, PaymentStatus
from app.schemas import PaymentCreateRequest


class IdempotencyKeyConflict(Exception):
    pass


async def get_payment_by_idempotency_key(
    db: AsyncSession, idempotency_key: str
) -> Payment | None:
    result = await db.execute(
        select(Payment).where(Payment.idempotency_key == idempotency_key)
    )
    payment: Payment | None = result.scalar_one_or_none()
    return payment


async def get_payment(db: AsyncSession, payment_id: uuid.UUID) -> Payment | None:
    result = await db.execute(select(Payment).where(Payment.id == payment_id))
    payment: Payment | None = result.scalar_one_or_none()
    return payment


async def create_payment_with_outbox_event(
    db: AsyncSession, idempotency_key: str, data: PaymentCreateRequest
) -> Payment:
    payment: Payment = Payment(
        amount = data.amount,
        currency = data.currency,
        description = data.description,
        meta_data = data.metadata,
        status = PaymentStatus.PENDING,
        idempotency_key = idempotency_key,
        webhook_url = str(data.webhook_url)
    )
    db.add(payment)
    await db.flush()  # populate payment.id, created_at

    payload: dict = \
    {
        "payment_id": str(payment.id),
        "amount": str(payment.amount),
        "currency": payment.currency.value,
        "webhook_url": payment.webhook_url
}
    outbox_event: OutboxEvent = OutboxEvent(
        aggregate_type = "payment",
        aggregate_id = payment.id,
        event_type = "payment.created",
        payload = payload
    )
    db.add(outbox_event)

    await db.commit()
    await db.refresh(payment)
    return payment


def _payload_matches(payment: Payment, data: PaymentCreateRequest) -> bool:
    matches: bool = (
        payment.amount == data.amount
        and payment.currency == data.currency
        and payment.description == data.description
        and payment.meta_data == data.metadata
        and payment.webhook_url == str(data.webhook_url)
    )
    return matches


async def get_or_create_payment(
    db: AsyncSession, idempotency_key: str, data: PaymentCreateRequest
) -> Payment:
    existing: Payment | None = await get_payment_by_idempotency_key(db, idempotency_key)
    if existing is not None:
        if not _payload_matches(existing, data):
            raise IdempotencyKeyConflict(idempotency_key)
        return existing

    try:
        return await create_payment_with_outbox_event(db, idempotency_key, data)
    except IntegrityError:
        # Concurrent request raced us and created the row with this key first.
        await db.rollback()
        existing = await get_payment_by_idempotency_key(db, idempotency_key)
        if existing is None:
            raise
        if not _payload_matches(existing, data):
            raise IdempotencyKeyConflict(idempotency_key)
        return existing