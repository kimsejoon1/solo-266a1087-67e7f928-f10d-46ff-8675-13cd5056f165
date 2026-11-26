import hashlib
import os

import pytest

from conftest import count_block_files, make_app, make_async_client, upload
from app.storage import (
    BackupStore,
    BackupNotFoundError,
    InsufficientCapacityError,
)


async def _feed(store: BackupStore, data: bytes, filename=None):
    async def stream():
        for i in range(0, len(data), store.chunk_size):
            yield data[i : i + store.chunk_size]

    return await store.save_backup(stream(), filename=filename)


@pytest.mark.asyncio
async def test_inflight_restore_survives_eviction_and_frees_space_after(tmp_path):
    """At the store layer: a restore opened before eviction keeps its blocks
    on disk and counted; eviction proceeds without waiting, and the blocks are
    reclaimed only once the restore closes."""
    store = BackupStore(str(tmp_path), capacity_bytes=64, chunk_size=16)
    await store.startup()

    old = await _feed(store, b"A" * 16 + b"Z" * 16)
    second = await _feed(store, b"B" * 16)
    survivor = await _feed(store, b"C" * 16)
    assert store.used_bytes == 64

    # Open a restore and read the first block; the pin stays held until close.
    record, pinned = await store.open_restore(old["id"])
    first = await store.read_block(record.blocks[0][0])
    assert first == b"A" * 16
    assert store._active_restores == 1
    assert set(store._pins) == {d for d, _ in record.blocks}

    # A new distinct backup triggers FIFO eviction. A and Z are pinned, so
    # evicting `old` releases nothing and FIFO continues to the next backup.
    result = await _feed(store, b"D" * 16)
    assert result["evicted_backup_ids"] == [old["id"], second["id"]]

    # The evicted backup refuses a brand-new restore.
    with pytest.raises(BackupNotFoundError):
        await store.open_restore(old["id"])

    # But the already-open restore still reads every pinned block to the end.
    rebuilt = b"".join(
        [await store.read_block(digest) for digest, _ in record.blocks]
    )
    assert rebuilt == b"A" * 16 + b"Z" * 16

    # While open, A and Z remain on disk and keep counting as orphans.
    assert store.used_bytes == 64
    assert count_block_files(str(tmp_path)) == 4
    assert set(store._orphan_bytes) == {d for d, _ in record.blocks}

    await store.close_restore(pinned)
    assert store._active_restores == 0
    assert store.used_bytes == 32  # C, D only
    assert count_block_files(str(tmp_path)) == 2
    # surviving backups remain intact
    rec = store.get_backup(survivor["id"])
    got = b"".join([await store.read_block(d) for d, _ in rec.blocks])
    assert got == b"C" * 16


@pytest.mark.asyncio
async def test_pinned_blocks_count_against_capacity_and_failure_keeps_backups(tmp_path):
    store = BackupStore(str(tmp_path), capacity_bytes=64, chunk_size=16)
    await store.startup()

    old = await _feed(store, b"A" * 16 + b"Z" * 16)
    other = await _feed(store, b"B" * 16)
    assert store.used_bytes == 48

    record, pinned = await store.open_restore(old["id"])
    await store.read_block(record.blocks[0][0])

    # Five distinct new blocks (80 bytes) cannot fit: even after evicting
    # every backup, A and Z stay pinned (32 bytes), leaving only 32 free.
    big = b"".join(bytes([i]) * 16 for i in range(5))
    with pytest.raises(InsufficientCapacityError):
        await _feed(store, big)

    # Nothing was evicted and no state changed on the failed admission.
    assert store.stats()["backup_count"] == 2
    assert store.used_bytes == 48
    assert set(store._backups) == {old["id"], other["id"]}

    await store.close_restore(pinned)
    assert store._active_restores == 0
    assert store.used_bytes == 48


@pytest.mark.asyncio
async def test_repeated_block_restore_balances_pin_counts(tmp_path):
    """A backup that repeats the same content block must not leak a pin."""
    store = BackupStore(str(tmp_path), capacity_bytes=1000, chunk_size=16)
    await store.startup()
    saved = await _feed(store, b"A" * 16 * 4)  # one distinct block, 4 refs
    assert store.stats()["distinct_blocks"] == 1

    record, pinned = await store.open_restore(saved["id"])
    assert len(pinned) == 1
    assert store._pins == {record.blocks[0][0]: 1}
    await store.read_block(record.blocks[0][0])
    await store.close_restore(pinned)

    assert store._pins == {}
    assert store._active_restores == 0
    assert store._orphan_bytes == {}
    # block still present and retrievable (still referenced by the backup)
    assert store.used_bytes == 16


@pytest.mark.asyncio
async def test_evicted_backup_returns_404_over_http(tmp_path):
    app = make_app(tmp_path, capacity_bytes=32, chunk_size=16)
    async with make_async_client(app) as client:
        a = (await upload(client, b"A" * 16)).json()
        await upload(client, b"B" * 16)
        r = await upload(client, b"C" * 16)
        assert r.status_code == 201
        assert r.json()["evicted_backup_ids"] == [a["id"]]
        assert (await client.get(f"/backups/{a['id']}/download")).status_code == 404


@pytest.mark.asyncio
async def test_save_failure_rolls_back_everything(tmp_path, monkeypatch):
    from app import storage as storage_mod

    app = make_app(tmp_path, capacity_bytes=10_000, chunk_size=16)
    async with make_async_client(app) as client:
        first = (await upload(client, b"Q" * 16)).json()

        real_replace = os.replace
        calls = {"n": 0}

        def flaky_replace(src, dst):
            if os.path.basename(src).startswith("stg-"):
                calls["n"] += 1
                if calls["n"] == 1:
                    raise OSError("simulated disk failure")
            return real_replace(src, dst)

        monkeypatch.setattr(storage_mod.os, "replace", flaky_replace)
        resp = await upload(client, b"R" * 16)
        assert resp.status_code == 500
        monkeypatch.undo()

        dl = await client.get(f"/backups/{first['id']}/download")
        assert dl.content == b"Q" * 16
        backups = (await client.get("/backups")).json()["backups"]
        assert [b["id"] for b in backups] == [first["id"]]
        assert os.listdir(os.path.join(str(tmp_path), "tmp")) == []
        assert count_block_files(str(tmp_path)) == 1

        ok = await upload(client, b"S" * 16)
        assert ok.status_code == 201
        assert (await client.get("/storage")).json()["backup_count"] == 2


@pytest.mark.asyncio
async def test_chunk_boundaries_and_streaming_order(tmp_path):
    app = make_app(tmp_path, capacity_bytes=100_000, chunk_size=16)
    async with make_async_client(app) as client:
        payload = hashlib.sha256(b"seed").digest() * 20  # 640 bytes
        bid = (await upload(client, payload)).json()["id"]
        got = await client.get(f"/backups/{bid}/download")
        assert got.content == payload
        stats = (await client.get("/storage")).json()
        distinct = len(
            {payload[i : i + 16] for i in range(0, len(payload), 16)}
        )
        assert stats["distinct_blocks"] == distinct
