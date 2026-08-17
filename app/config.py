# -*- coding: utf-8 -*-
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file = ".env", extra = "ignore")

    database_url: str = (
        "postgresql+asyncpg://postgres:postgres@localhost:5432/payments"
    )
    rabbitmq_url: str = "amqp://guest:guest@localhost:5672/"

    api_key: str = "supersecret-api-key"

    # RabbitMQ topology
    payments_exchange: str = "payments"
    payments_new_queue: str = "payments.new"
    payments_retry_exchange: str = "payments.retry"
    payments_dlx_exchange: str = "payments.dlx"
    payments_dlq: str = "payments.new.dlq"

    max_delivery_attempts: int = 3
    retry_base_delay_ms: int = 2000  # exponential backoff base: 2s, 4s, 8s

    # Outbox relay
    outbox_poll_interval_seconds: float = 1.0
    outbox_batch_size: int = 20

    # Payment processing emulation
    processing_min_seconds: float = 2.0
    processing_max_seconds: float = 5.0
    processing_success_rate: float = 0.9

    # Webhook delivery
    webhook_max_attempts: int = 3
    webhook_timeout_seconds: float = 5.0


settings: Settings = Settings()