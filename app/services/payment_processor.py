# -*- coding: utf-8 -*-
import asyncio
import logging
import random
import uuid

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import settings
from app.database import async_session_maker
from app.models import Payment, PaymentStatus
from app.services.webhook import send_webhook

logger: logging.Logger = logging.getLogger("payment_processor")


class PaymentNotFound(Exception):
    pass


async def _simulate_gateway_call() -> PaymentStatus:
    delay_seconds: float = random.uniform(
        settings.processing_min_seconds, settings.processing_max_seconds
    )
    await asyncio.sleep(delay_seconds)

    roll: float = random.random()
    outcome: PaymentStatus = (
        PaymentStatus.SUCCEEDED
        if roll < settings.processing_success_rate
        else PaymentStatus.FAILED
    )
    return outcome


async def _load_payment_for_update(db: AsyncSession, payment_id: uuid.UUID) -> Payment:
    # locks the row so a duplicate delivery of the same message can't
    # re-run the gateway call in parallel with this one
    result = await db.execute(
        select(Payment).where(Payment.id == payment_id).with_for_update()
    )
    payment: Payment | None = result.scalar_one_or_none()
    if payment is None:
        raise PaymentNotFound(f"Payment {payment_id} not found")
    return payment


async def process_payment_message(payload: dict) -> None:
    payment_id: uuid.UUID = uuid.UUID(payload["payment_id"])
    webhook_url: str = payload["webhook_url"]

    db: AsyncSession
    async with async_session_maker() as db:
        payment: Payment = await _load_payment_for_update(db, payment_id)

        if payment.status == PaymentStatus.PENDING:
            outcome: PaymentStatus = await _simulate_gateway_call()
            payment.status = outcome
            payment.processed_at = func.now()
            await db.commit()
            await db.refresh(payment)
            logger.info("Payment %s processed with status=%s", payment_id, outcome.value)

        processed_at_iso: str | None = (
            payment.processed_at.isoformat() if payment.processed_at else None
        )
        webhook_body: dict = \
        {
            "payment_id": str(payment.id),
            "status": payment.status.value,
            "amount": str(payment.amount),
            "currency": payment.currency.value,
            "processed_at": processed_at_iso
        }

    delivered: bool = await send_webhook(webhook_url, webhook_body)
    if not delivered:
        raise RuntimeError(f"Webhook delivery failed for payment {payment_id}")