# -*- coding: utf-8 -*-
import uuid
from datetime import datetime
from decimal import Decimal

from pydantic import BaseModel, ConfigDict, Field, HttpUrl

from app.models import Currency, PaymentStatus


class PaymentCreateRequest(BaseModel):
    amount: Decimal = Field(..., gt = 0, description = "Payment amount, must be positive")
    currency: Currency
    description: str | None = Field(default = None, max_length = 1024)
    metadata: dict | None = Field(default = None)
    webhook_url: HttpUrl


class PaymentCreateResponse(BaseModel):
    payment_id: uuid.UUID
    status: PaymentStatus
    created_at: datetime


class PaymentDetailResponse(BaseModel):
    model_config = ConfigDict(from_attributes = True)

    payment_id: uuid.UUID = Field(validation_alias = "id")
    amount: Decimal
    currency: Currency
    description: str | None
    metadata: dict | None = Field(validation_alias = "meta_data")
    status: PaymentStatus
    idempotency_key: str
    webhook_url: str
    created_at: datetime
    processed_at: datetime | None