import hashlib
import os

import pytest

from conftest import count_block_files, make_app, make_async_client, upload


@pytest.mark.asyncio
async def test_upload_download_roundtrip_and_headers(tmp_path):
    app = make_app(tmp_path, capacity_bytes=10_000)
    async with make_async_client(app) as client:
        payload = bytes(range(256)) * 10  # 2560 bytes
        resp = await upload(client, payload, filename="dump.sql")
        assert resp.status_code == 201, resp.text
        body = resp.json()
        backup_id = body["id"]
        assert body["sha256"] == hashlib.sha256(payload).hexdigest()
        assert body["size"] == len(payload)
        assert body["evicted_backup_ids"] == []

        meta = await client.get(f"/backups/{backup_id}")
        assert meta.json()["id"] == backup_id

        dl = await client.get(f"/backups/{backup_id}/download")
        assert dl.status_code == 200
        assert dl.content == payload
        assert dl.headers["content-length"] == str(len(payload))
        assert "dump.sql" in dl.headers["content-disposition"]
        assert dl.headers["x-backup-id"] == backup_id


@pytest.mark.asyncio
async def test_dedup_within_and_across_backups(tmp_path):
    app = make_app(tmp_path, capacity_bytes=1_000_000, chunk_size=16)
    async with make_async_client(app) as client:
        block = b"ABCDEFGHIJKLMNOP"
        payload = block * 4  # four identical 16-byte chunks
        r1 = (await upload(client, payload)).json()
        assert count_block_files(str(tmp_path)) == 1
        stats = (await client.get("/storage")).json()
        assert stats["used_bytes"] == 16
        assert stats["distinct_blocks"] == 1
        assert r1["new_distinct_bytes"] == 16

        r2 = await upload(client, payload)
        assert count_block_files(str(tmp_path)) == 1
        assert r2.json()["new_distinct_bytes"] == 0

        for bid in (r1["id"], r2.json()["id"]):
            dl = await client.get(f"/backups/{bid}/download")
            assert dl.content == payload


@pytest.mark.asyncio
async def test_empty_file_roundtrip(tmp_path):
    app = make_app(tmp_path, capacity_bytes=1000)
    async with make_async_client(app) as client:
        bid = (await upload(client, b"")).json()["id"]
        dl = await client.get(f"/backups/{bid}/download")
        assert dl.status_code == 200
        assert dl.content == b""
        assert dl.headers["content-length"] == "0"
        assert (await client.get("/storage")).json()["used_bytes"] == 0


@pytest.mark.asyncio
async def test_eviction_fifo_stops_early_and_preserves_needed_backup(tmp_path):
    app = make_app(tmp_path, capacity_bytes=32, chunk_size=16)
    async with make_async_client(app) as client:
        a = (await upload(client, b"A" * 16)).json()
        b = (await upload(client, b"B" * 16)).json()
        assert (await client.get("/storage")).json()["used_bytes"] == 32

        r = await upload(client, b"C" * 16)
        assert r.status_code == 201
        c = r.json()
        assert c["evicted_backup_ids"] == [a["id"]]

        assert (await client.get(f"/backups/{a['id']}/download")).status_code == 404
        assert (await client.get(f"/backups/{a['id']}")).status_code == 404
        assert (await client.get(f"/backups/{b['id']}/download")).content == b"B" * 16
        assert (await client.get(f"/backups/{c['id']}/download")).content == b"C" * 16
        assert count_block_files(str(tmp_path)) == 2

        listing = (await client.get("/backups")).json()["backups"]
        assert [item["id"] for item in listing] == [b["id"], c["id"]]


@pytest.mark.asyncio
async def test_eviction_only_as_much_as_needed(tmp_path):
    app = make_app(tmp_path, capacity_bytes=48, chunk_size=16)
    async with make_async_client(app) as client:
        ids = [(await upload(client, bytes([i]) * 16)).json()["id"] for i in range(3)]
        r = await upload(client, b"\x03" * 16)
        assert r.json()["evicted_backup_ids"] == [ids[0]]
        assert (await client.get("/storage")).json()["used_bytes"] == 48
        for bid in ids[1:]:
            assert (await client.get(f"/backups/{bid}/download")).status_code == 200


@pytest.mark.asyncio
async def test_insufficient_capacity_rejects_and_keeps_all_old_backups(tmp_path):
    # Capacity holds exactly one 16-byte block.  The upload below has two
    # distinct blocks; even after evicting the old backup it cannot fit.
    app = make_app(tmp_path, capacity_bytes=16, chunk_size=16)
    async with make_async_client(app) as client:
        a = (await upload(client, b"A" * 16)).json()
        resp = await upload(client, b"B" * 16 + b"C" * 16)
        assert resp.status_code == 507
        assert resp.json()["detail"] == "insufficient_storage"

        dl = await client.get(f"/backups/{a['id']}/download")
        assert dl.content == b"A" * 16
        stats = (await client.get("/storage")).json()
        assert stats["used_bytes"] == 16
        assert stats["backup_count"] == 1
        assert count_block_files(str(tmp_path)) == 1
        assert os.listdir(os.path.join(str(tmp_path), "tmp")) == []


@pytest.mark.asyncio
async def test_persistence_across_restart(tmp_path):
    app = make_app(tmp_path, capacity_bytes=10_000, chunk_size=16)
    payload = b"0123456789abcdef" * 3 + b"tail"  # 52 bytes: 3x16 + 4
    async with make_async_client(app) as client:
        bid = (await upload(client, payload, filename="f.bin")).json()["id"]

    app2 = make_app(tmp_path, capacity_bytes=10_000, chunk_size=16)
    async with make_async_client(app2) as client:
        dl = await client.get(f"/backups/{bid}/download")
        assert dl.status_code == 200
        assert dl.content == payload
        backups = (await client.get("/backups")).json()["backups"]
        assert backups[0]["filename"] == "f.bin"
        # The three 16-byte chunks are identical content; only they and the
        # distinct 4-byte tail chunk count toward capacity.
        assert (await client.get("/storage")).json()["used_bytes"] == 16 + 4


@pytest.mark.asyncio
async def test_restart_reconciles_orphan_block_files(tmp_path):
    app = make_app(tmp_path, capacity_bytes=1000, chunk_size=16)
    async with make_async_client(app) as client:
        bid = (await upload(client, b"X" * 16)).json()["id"]

    orphan = os.path.join(str(tmp_path), "blocks", "de", "ad", "deadbeef")
    os.makedirs(os.path.dirname(orphan), exist_ok=True)
    with open(orphan, "wb") as fh:
        fh.write(b"junk")

    app2 = make_app(tmp_path, capacity_bytes=1000, chunk_size=16)
    async with make_async_client(app2) as client:
        assert not os.path.exists(orphan)
        dl = await client.get(f"/backups/{bid}/download")
        assert dl.content == b"X" * 16


@pytest.mark.asyncio
async def test_shared_blocks_are_not_released_until_last_backup_evicted(tmp_path):
    app = make_app(tmp_path, capacity_bytes=48, chunk_size=16)
    async with make_async_client(app) as client:
        shared = b"S" * 16
        a = (await upload(client, shared + b"A" * 16)).json()  # blocks S, A
        b = (await upload(client, shared + b"B" * 16)).json()  # blocks S, B
        # used = 48 (S, A, B); a new block forces eviction of the oldest (a),
        # but shared block S must survive because b still references it.
        r = await upload(client, b"C" * 16)
        assert r.status_code == 201
        assert r.json()["evicted_backup_ids"] == [a["id"]]
        assert (await client.get(f"/backups/{a['id']}/download")).status_code == 404
        dl = await client.get(f"/backups/{b['id']}/download")
        assert dl.content == shared + b"B" * 16
        # S and B remain; A is gone.
        assert (await client.get("/storage")).json()["used_bytes"] == 48
