"""Regression tests for concurrent uploads and exact capacity projection.

Covered scenarios:
* A slow upload reuses blocks already in the vault; another backup commits
  first and evicts the backup that provided those blocks.  The slow upload
  must still commit successfully and download the original bytes (and keep
  doing so after a restart).
* While a slow upload waits for more data, other uploads that fit can
  commit and rotate the vault.
* Capacity projection counts the exact post-commit distinct block set
  (new backup + retained backups + in-flight pins); blocks shared between
  the new backup and an evicted backup are never treated as releasable.
"""

import asyncio

import pytest

from conftest import count_block_files, make_app, make_async_client, upload
from app.storage import BackupStore, InsufficientCapacityError
from tests.test_eviction_and_restore import _feed


@pytest.mark.asyncio
async def test_inflight_upload_keeps_reusable_blocks_during_eviction(tmp_path):
    """Store layer: a block reused by an in-flight upload is claimed, so
    eviction may remove the donor backup but never the block itself."""
    store = BackupStore(str(tmp_path), capacity_bytes=48, chunk_size=16)
    await store.startup()
    old = await _feed(store, b"S" * 16 + b"A" * 16)  # S, A -> used 32

    sent = asyncio.Event()
    resume = asyncio.Event()

    async def slow_stream():
        yield b"S" * 16  # reused from the vault -> claimed, not staged
        sent.set()
        await resume.wait()
        yield b"N" * 16  # new block -> staged

    task = asyncio.create_task(store.save_backup(slow_stream(), filename=None))
    await sent.wait()  # the claim on S is taken before `sent` is set

    other = await _feed(store, b"C" * 16 + b"D" * 16)
    assert other["evicted_backup_ids"] == [old["id"]]
    # S survives as a pinned orphan (still counted); only A was recycled.
    assert store.used_bytes == 48
    assert count_block_files(str(tmp_path)) == 3

    resume.set()
    result = await task
    # Committing the slow upload evicts the other backup to make room.
    assert result["evicted_backup_ids"] == [other["id"]]
    assert store.used_bytes == 32

    rec = store.get_backup(result["id"])
    got = b"".join([await store.read_block(d) for d, _ in rec.blocks])
    assert got == b"S" * 16 + b"N" * 16
    # Claims were released once the commit referenced the blocks.
    assert store._pins == {}
    assert store._orphan_bytes == {}


@pytest.mark.asyncio
async def test_failed_inflight_upload_releases_claimed_orphans(tmp_path):
    """A 507 for the in-flight upload must release its claims; the orphan
    block kept alive only by that claim is reclaimed afterwards."""
    store = BackupStore(str(tmp_path), capacity_bytes=48, chunk_size=16)
    await store.startup()
    old = await _feed(store, b"S" * 16 + b"A" * 16)  # S, A -> used 32

    sent = asyncio.Event()
    resume = asyncio.Event()

    async def slow_stream():
        yield b"S" * 16
        sent.set()
        await resume.wait()
        # Three brand-new blocks: S + 48 new bytes = 64 can never fit in a
        # 48-byte vault, even with every old backup evicted.
        yield b"X" * 16 + b"Y" * 16 + b"Z" * 16

    task = asyncio.create_task(store.save_backup(slow_stream(), filename=None))
    await sent.wait()

    other = await _feed(store, b"C" * 16 + b"D" * 16)
    assert other["evicted_backup_ids"] == [old["id"]]
    assert count_block_files(str(tmp_path)) == 3  # S kept alive by the claim

    resume.set()
    with pytest.raises(InsufficientCapacityError):
        await task

    # Claim released: S is no longer needed and disappears from disk.
    assert store._pins == {}
    assert store._orphan_bytes == {}
    assert store.used_bytes == 32
    assert count_block_files(str(tmp_path)) == 2
    # The pre-commit backup is untouched.
    rec = store.get_backup(other["id"])
    got = b"".join([await store.read_block(d) for d, _ in rec.blocks])
    assert got == b"C" * 16 + b"D" * 16


@pytest.mark.asyncio
async def test_shared_block_with_evicted_backup_is_not_releasable(tmp_path):
    """No concurrency: blocks shared between the new backup and an evicted
    backup stay on disk, so eviction must continue until the exact
    post-commit set fits within capacity."""
    store = BackupStore(str(tmp_path), capacity_bytes=48, chunk_size=16)
    await store.startup()
    a = await _feed(store, b"S" * 16 + b"A" * 16)  # S, A
    b = await _feed(store, b"B" * 16)              # used 48

    # New backup shares S with the oldest backup; C and D are new.
    r = await _feed(store, b"S" * 16 + b"C" * 16 + b"D" * 16)
    # Evicting only `a` would leave B+S+C+D = 64 > 48, so `b` must go too.
    assert r["evicted_backup_ids"] == [a["id"], b["id"]]
    assert store.used_bytes == 48

    rec = store.get_backup(r["id"])
    got = b"".join([await store.read_block(d) for d, _ in rec.blocks])
    assert got == b"S" * 16 + b"C" * 16 + b"D" * 16


@pytest.mark.asyncio
async def test_slow_upload_does_not_block_rotation_and_survives_restart(tmp_path):
    """HTTP layer: while one upload waits for more body data, another
    upload commits and rotates the vault; the slow upload still succeeds
    and its backup downloads in full, including after a restart."""
    app = make_app(tmp_path, capacity_bytes=48, chunk_size=16)
    async with make_async_client(app) as client:
        a = (await upload(client, b"S" * 16 + b"A" * 16)).json()

        sent = asyncio.Event()
        resume = asyncio.Event()

        async def trickle():
            yield b"S" * 16
            sent.set()
            await resume.wait()
            yield b"N" * 16

        pending = asyncio.create_task(client.post("/backups", content=trickle()))
        await sent.wait()

        other = await upload(client, b"C" * 16 + b"D" * 16)
        assert other.status_code == 201
        assert other.json()["evicted_backup_ids"] == [a["id"]]

        resume.set()
        resp = await pending
        assert resp.status_code == 201, resp.text
        slow_id = resp.json()["id"]
        dl = await client.get(f"/backups/{slow_id}/download")
        assert dl.status_code == 200
        assert dl.content == b"S" * 16 + b"N" * 16

    app2 = make_app(tmp_path, capacity_bytes=48, chunk_size=16)
    async with make_async_client(app2) as client2:
        dl = await client2.get(f"/backups/{slow_id}/download")
        assert dl.status_code == 200
        assert dl.content == b"S" * 16 + b"N" * 16
        assert (await client2.get("/storage")).json()["used_bytes"] == 32
