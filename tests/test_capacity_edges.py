import pytest

from app.storage import BackupStore, InsufficientCapacityError
from tests.test_eviction_and_restore import _feed


@pytest.mark.asyncio
async def test_single_backup_larger_than_capacity_rejected(tmp_path):
    store = BackupStore(str(tmp_path), capacity_bytes=16, chunk_size=16)
    await store.startup()
    # Three distinct 16-byte blocks can never fit in a 16-byte store, even
    # with zero pre-existing backups.
    with pytest.raises(InsufficientCapacityError):
        await _feed(store, b"A" * 16 + b"B" * 16 + b"C" * 16)
    assert store.stats()["backup_count"] == 0
    assert store.used_bytes == 0


@pytest.mark.asyncio
async def test_exact_fit_does_not_evict(tmp_path):
    store = BackupStore(str(tmp_path), capacity_bytes=32, chunk_size=16)
    await store.startup()
    first = await _feed(store, b"A" * 16)
    second = await _feed(store, b"B" * 16)  # exactly fills capacity
    assert second["evicted_backup_ids"] == []
    assert store.used_bytes == 32
    assert set(store._backups) == {first["id"], second["id"]}


@pytest.mark.asyncio
async def test_partial_tail_chunk_counts_its_real_size(tmp_path):
    # Capacity 48 holds three full 16-byte blocks.
    store = BackupStore(str(tmp_path), capacity_bytes=48, chunk_size=16)
    await store.startup()
    await _feed(store, b"A" * 16)
    await _feed(store, b"B" * 16)
    await _feed(store, b"C" * 16)  # full at 48
    # A 17-byte backup = one 16-byte block + one distinct 1-byte tail block.
    # Evicting one old backup frees 16, but the tail adds a 17th byte so a
    # second old backup has to be evicted as well.
    result = await _feed(store, b"D" * 17)
    assert len(result["evicted_backup_ids"]) == 2
    # Post-eviction live set: one surviving old block (16) + new blocks (17)
    # = 33 bytes, within the 48-byte capacity.
    assert store.used_bytes == 33
    assert store.stats()["backup_count"] == 2
