# -*- coding: utf-8 -*-
from typing import AsyncIterator

from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine
)
from sqlalchemy.orm import DeclarativeBase

from app.config import settings

engine: AsyncEngine = create_async_engine(settings.database_url, pool_pre_ping = True)
async_session_maker: async_sessionmaker = async_sessionmaker(
    engine, expire_on_commit = False, class_ = AsyncSession
)


class Base(DeclarativeBase):
    pass


async def get_db() -> AsyncIterator[AsyncSession]:
    session: AsyncSession
    async with async_session_maker() as session:
        yield session