from __future__ import annotations

import urllib.parse
from contextlib import asynccontextmanager
from typing import AsyncIterator

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, StreamingResponse

from .config import Settings
from .storage import (
    BackupNotFoundError,
    BackupStore,
    InsufficientCapacityError,
    StorageSaveError,
)


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or Settings.from_env()
    store = BackupStore(
        data_dir=settings.data_dir,
        capacity_bytes=settings.capacity_bytes,
        chunk_size=settings.chunk_size,
    )

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        await store.startup()
        app.state.store = store
        yield

    app = FastAPI(
        title="单机组份仓",
        version="1.0.0",
        description=(
            "内容寻址、定长分块、去重存储的备份仓库。容量按不同块总字节数计，"
            "不足时按入仓顺序淘汰最早备份。"
        ),
        lifespan=lifespan,
    )
    app.state.store = store

    @app.exception_handler(InsufficientCapacityError)
    async def _capacity_handler(_: Request, exc: InsufficientCapacityError) -> JSONResponse:
        return JSONResponse(
            status_code=507,
            content={"detail": "insufficient_storage", "message": str(exc)},
        )

    @app.exception_handler(BackupNotFoundError)
    async def _not_found_handler(_: Request, exc: BackupNotFoundError) -> JSONResponse:
        return JSONResponse(
            status_code=404,
            content={"detail": "backup_not_found", "backup_id": str(exc).split()[-1]},
        )

    @app.exception_handler(StorageSaveError)
    async def _save_handler(_: Request, exc: StorageSaveError) -> JSONResponse:
        return JSONResponse(
            status_code=500,
            content={"detail": "backup_save_failed", "message": str(exc)},
        )

    @app.get("/health")
    async def health() -> dict:
        return {"status": "ok", **store.stats()}

    @app.get("/storage")
    async def storage_info() -> dict:
        return store.stats()

    @app.get("/backups")
    async def list_backups() -> dict:
        return {"backups": store.list_backups()}

    @app.get("/backups/{backup_id}")
    async def get_backup(backup_id: str) -> dict:
        return store.get_backup(backup_id).to_dict()

    @app.post("/backups", status_code=201)
    async def upload_backup(request: Request, filename: str | None = None) -> dict:
        async def stream() -> AsyncIterator[bytes]:
            async for chunk in request.stream():
                yield chunk

        result = await store.save_backup(stream(), filename=filename)
        return result

    @app.get("/backups/{backup_id}/download")
    async def download_backup(backup_id: str) -> StreamingResponse:
        record, pinned = await store.open_restore(backup_id)

        async def generator() -> AsyncIterator[bytes]:
            try:
                for digest, _ in record.blocks:
                    yield await store.read_block(digest)
            finally:
                await store.close_restore(pinned)

        headers = {}
        if record.filename:
            quoted = urllib.parse.quote(record.filename)
            headers["Content-Disposition"] = (
                f"attachment; filename*=UTF-8''{quoted}"
            )
        return StreamingResponse(
            generator(),
            media_type="application/octet-stream",
            headers={
                "Content-Length": str(record.size),
                "X-Backup-Id": record.id,
                **headers,
            },
        )

    return app


app = create_app()
