# -*- coding: utf-8 -*-
import logging

import httpx
from tenacity import (
    retry,
    retry_if_exception,
    stop_after_attempt,
    wait_exponential
)

from app.config import settings

logger: logging.Logger = logging.getLogger("webhook")


def _is_retryable(exc: BaseException) -> bool:
    if isinstance(exc, httpx.TransportError):
        return True
    if isinstance(exc, httpx.HTTPStatusError):
        return exc.response.status_code >= 500
    return False


@retry(
    reraise = True,
    stop = stop_after_attempt(settings.webhook_max_attempts),
    wait = wait_exponential(multiplier = 1, min = 1, max = 10),
    retry = retry_if_exception(_is_retryable)
)
async def _post_webhook(url: str, body: dict) -> None:
    async with httpx.AsyncClient(timeout = settings.webhook_timeout_seconds) as client:
        response: httpx.Response = await client.post(url, json = body)
        response.raise_for_status()


async def send_webhook(url: str, body: dict) -> bool:
    try:
        await _post_webhook(url, body)
    except (httpx.HTTPStatusError, httpx.TransportError):
        logger.exception("Webhook delivery to %s failed", url)
        return False
    return True