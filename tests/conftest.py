import os
from contextlib import asynccontextmanager

import httpx
from asgi_lifespan import LifespanManager

from app.config import Settings
from app.main import create_app


def make_app(tmp_path, capacity_bytes: int, chunk_size: int = 16):
    settings = Settings(
        data_dir=str(tmp_path),
        capacity_bytes=capacity_bytes,
        chunk_size=chunk_size,
    )
    return create_app(settings)


@asynccontextmanager
async def make_async_client(app):
    async with LifespanManager(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(
            transport=transport, base_url="http://test"
        ) as client:
            yield client


async def upload(client, data: bytes, filename: str | None = None):
    params = {"filename": filename} if filename else None
    return await client.post("/backups", content=data, params=params)


def count_block_files(data_dir: str) -> int:
    total = 0
    blocks = os.path.join(data_dir, "blocks")
    for _root, _dirs, files in os.walk(blocks):
        total += len(files)
    return total
