# -*- coding: utf-8 -*-
from fastapi import Header, HTTPException, status

from app.config import settings


async def verify_api_key(
    x_api_key: str = Header(default = None, alias = "X-API-Key")
) -> None:
    is_valid: bool = x_api_key == settings.api_key
    if not is_valid:
        raise HTTPException(
            status_code = status.HTTP_401_UNAUTHORIZED,
            detail = "Invalid or missing API key"
        )