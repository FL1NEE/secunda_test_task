# -*- coding: utf-8 -*-
import uuid

from fastapi import APIRouter, Depends, Header, HTTPException, status
from sqlalchemy.ext.asyncio import AsyncSession

from app.database import get_db
from app.schemas import (
    PaymentCreateRequest,
    PaymentCreateResponse,
    PaymentDetailResponse
)
from app.security import verify_api_key
from app.services.payment_service import (
    IdempotencyKeyConflict,
    get_or_create_payment,
    get_payment
)

router: APIRouter = APIRouter(
    prefix="/api/v1/payments",
    tags=["payments"],
    dependencies=[Depends(verify_api_key)]
)


@router.post(
    "",
    response_model=PaymentCreateResponse,
    status_code=status.HTTP_202_ACCEPTED
)
async def create_payment(
    data: PaymentCreateRequest,
    idempotency_key: str = Header(..., alias="Idempotency-Key"),
    db: AsyncSession = Depends(get_db)
) -> PaymentCreateResponse:
    try:
        payment = await get_or_create_payment(db, idempotency_key, data)
    except IdempotencyKeyConflict:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=(
                f"Idempotency-Key {idempotency_key!r} was already used "
                "with a different request payload"
            )
        )

    return PaymentCreateResponse(
        payment_id=payment.id,
        status=payment.status,
        created_at=payment.created_at
    )


@router.get("/{payment_id}", response_model=PaymentDetailResponse)
async def get_payment_detail(
    payment_id: uuid.UUID,
    db: AsyncSession = Depends(get_db)
) -> PaymentDetailResponse:
    payment = await get_payment(db, payment_id)
    if payment is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, detail="Payment not found"
        )
    return payment
