"""Content-addressed block store with capacity-based FIFO eviction.

Design summary
--------------
* Backup bytes are split into fixed-length chunks.  Each chunk is stored in
  a sharded directory keyed by its SHA-256 digest, so identical chunks are
  written and counted exactly once (deduplication within and across backups).
* Capacity is measured by the total byte size of *distinct* blocks held.
* Admission projects the exact post-commit occupancy: the distinct blocks
  of the new backup plus the backups that would stay in the vault, plus
  every block still pinned by an in-flight restore or upload.  Whole
  backups are evicted in FIFO order (oldest first), stopping as soon as
  that projection fits.  Admittance never waits for in-flight restores.
* Blocks pinned by an in-flight restore survive eviction: they remain on
  disk and keep counting against capacity until every restore using them
  finishes, even when no backup references them any more ("orphan" blocks).
* A streaming upload claims every block it reuses from the vault (a pin
  taken while the chunk is ingested), so a concurrent commit may evict the
  backup that provided the block but can never recycle the block itself
  before the upload commits.  Slow uploads therefore never block other
  uploads, yet every committed backup stays fully downloadable.
* A JSON manifest (atomically replaced, with a backup copy) is the source of
  truth on restart; block files are reconciled against it at startup.
"""

from __future__ import annotations

import hashlib
import json
import os
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import AsyncIterator

import anyio

MANIFEST_NAME = "manifest.json"
MANIFEST_TMP = "manifest.json.tmp"
MANIFEST_BAK = "manifest.json.bak"
BLOCKS_DIRNAME = "blocks"
TMP_DIRNAME = "tmp"


class InsufficientCapacityError(Exception):
    """Even after evicting every evictable backup, the backup cannot fit."""


class BackupNotFoundError(Exception):
    """The backup id is unknown (never existed or already evicted)."""


class StorageSaveError(Exception):
    """Persisting the backup failed; all previously stored backups survive."""


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


@dataclass
class BackupRecord:
    id: str
    filename: str | None
    size: int
    chunk_size: int
    created_at: str
    seq: int
    # Ordered (digest, size) list; its order defines the original byte stream.
    blocks: list[tuple[str, int]] = field(default_factory=list)

    def to_dict(self) -> dict:
        return {
            "id": self.id,
            "filename": self.filename,
            "size": self.size,
            "chunk_size": self.chunk_size,
            "created_at": self.created_at,
            "seq": self.seq,
            "blocks": [[digest, size] for digest, size in self.blocks],
        }

    @classmethod
    def from_dict(cls, data: dict) -> "BackupRecord":
        return cls(
            id=data["id"],
            filename=data.get("filename"),
            size=int(data["size"]),
            chunk_size=int(data["chunk_size"]),
            created_at=data["created_at"],
            seq=int(data["seq"]),
            blocks=[(str(d), int(s)) for d, s in data.get("blocks", [])],
        )


class BackupStore:
    def __init__(self, data_dir: str, capacity_bytes: int, chunk_size: int) -> None:
        self.data_dir = data_dir
        self.capacity_bytes = int(capacity_bytes)
        self.chunk_size = int(chunk_size)

        self.blocks_dir = os.path.join(self.data_dir, BLOCKS_DIRNAME)
        self.tmp_dir = os.path.join(self.data_dir, TMP_DIRNAME)
        self.manifest_path = os.path.join(self.data_dir, MANIFEST_NAME)
        self.manifest_tmp_path = os.path.join(self.data_dir, MANIFEST_TMP)
        self.manifest_bak_path = os.path.join(self.data_dir, MANIFEST_BAK)

        # Serialises commits/eviction and protects all mutable state below.
        # It is never held while a request body is streaming in, so a slow
        # upload cannot block other uploads from committing.
        self._lock = anyio.Lock()

        self._block_refs: dict[str, int] = {}       # digest -> size
        self._backups: dict[str, BackupRecord] = {}
        self._order: list[str] = []                  # FIFO, oldest first
        # digest -> pin count.  Pins come from in-flight restores and from
        # in-flight uploads reusing a vault block; a pinned block is never
        # deleted and keeps counting against capacity.
        self._pins: dict[str, int] = {}
        # digest -> size for blocks kept on disk only by in-flight restores.
        self._orphan_bytes: dict[str, int] = {}
        self._seq = 0
        self._active_restores = 0

    # ------------------------------------------------------------------ paths
    def block_path(self, digest: str) -> str:
        return os.path.join(self.blocks_dir, digest[:2], digest[2:4], digest)

    def _staging_path(self, upload_id: str, digest: str) -> str:
        return os.path.join(self.tmp_dir, f"stg-{upload_id}-{digest}")

    def _has_block(self, digest: str) -> bool:
        return digest in self._block_refs or digest in self._orphan_bytes

    # ---------------------------------------------------------------- startup
    async def startup(self) -> None:
        os.makedirs(self.blocks_dir, exist_ok=True)
        os.makedirs(self.tmp_dir, exist_ok=True)

        data = await anyio.to_thread.run_sync(self._load_manifest)
        if data is not None:
            self.capacity_bytes = int(data.get("capacity_bytes", self.capacity_bytes))
            self.chunk_size = int(data.get("chunk_size", self.chunk_size))
            self._seq = int(data.get("next_seq", 0))
            for item in data.get("backups", []):
                record = BackupRecord.from_dict(item)
                self._backups[record.id] = record
                self._order.append(record.id)
                for digest, size in record.blocks:
                    self._block_refs.setdefault(digest, size)

        referenced = set(self._block_refs)
        await anyio.to_thread.run_sync(self._reconcile_blocks, referenced)
        await anyio.to_thread.run_sync(self._cleanup_tmp)
        # Persist once so capacity/chunk-size configuration changes stick.
        await self._persist_manifest()

    def _load_manifest(self) -> dict | None:
        for path in (self.manifest_path, self.manifest_bak_path):
            if os.path.exists(path):
                with open(path, "r", encoding="utf-8") as fh:
                    return json.load(fh)
        return None

    def _reconcile_blocks(self, referenced: set[str]) -> None:
        on_disk: set[str] = set()
        if os.path.isdir(self.blocks_dir):
            for shard1 in os.scandir(self.blocks_dir):
                if not shard1.is_dir():
                    continue
                for shard2 in os.scandir(shard1.path):
                    if not shard2.is_dir():
                        continue
                    for block in os.scandir(shard2.path):
                        if block.is_file():
                            on_disk.add(block.name)
        # Orphan files from a crash mid-commit are safe to drop.
        for digest in on_disk - referenced:
            try:
                os.unlink(self.block_path(digest))
            except FileNotFoundError:
                pass
        missing = [d for d in referenced if not os.path.exists(self.block_path(d))]
        if missing:
            raise RuntimeError(
                f"corrupt storage: {len(missing)} referenced block(s) missing, "
                f"first: {missing[0]}"
            )

    def _cleanup_tmp(self) -> None:
        if not os.path.isdir(self.tmp_dir):
            return
        for entry in os.scandir(self.tmp_dir):
            if entry.is_file():
                try:
                    os.unlink(entry.path)
                except FileNotFoundError:
                    pass

    # --------------------------------------------------------------- manifest
    def _serialize(self) -> dict:
        return {
            "version": 1,
            "capacity_bytes": self.capacity_bytes,
            "chunk_size": self.chunk_size,
            "next_seq": self._seq,
            "backups": [self._backups[b].to_dict() for b in self._order],
        }

    def _write_manifest_sync(self) -> None:
        payload = json.dumps(self._serialize(), ensure_ascii=False)
        with open(self.manifest_tmp_path, "w", encoding="utf-8") as fh:
            fh.write(payload)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(self.manifest_tmp_path, self.manifest_path)
        with open(self.manifest_bak_path, "w", encoding="utf-8") as fh:
            fh.write(payload)
            fh.flush()
            os.fsync(fh.fileno())

    async def _persist_manifest(self) -> None:
        await anyio.to_thread.run_sync(self._write_manifest_sync)

    # ------------------------------------------------------------- statistics
    @property
    def used_bytes(self) -> int:
        return sum(self._block_refs.values()) + sum(self._orphan_bytes.values())

    def stats(self) -> dict:
        return {
            "capacity_bytes": self.capacity_bytes,
            "used_bytes": self.used_bytes,
            "free_bytes": max(0, self.capacity_bytes - self.used_bytes),
            "distinct_blocks": len(self._block_refs) + len(self._orphan_bytes),
            "backup_count": len(self._backups),
            "active_restores": self._active_restores,
            "chunk_size": self.chunk_size,
        }

    def list_backups(self) -> list[dict]:
        return [self._backups[b].to_dict() for b in self._order]

    def get_backup(self, backup_id: str) -> BackupRecord:
        record = self._backups.get(backup_id)
        if record is None:
            raise BackupNotFoundError(backup_id)
        return record

    # ----------------------------------------------------------------- upload
    async def save_backup(
        self, stream: AsyncIterator[bytes], filename: str | None
    ) -> dict:
        upload_id = uuid.uuid4().hex
        ordered: list[tuple[str, int]] = []
        seen: set[str] = set()
        staged: set[str] = set()
        claimed: set[str] = set()
        total_size = 0
        whole = hashlib.sha256()
        buf = bytearray()
        chunk_size = self.chunk_size

        async def handle(chunk: bytes) -> None:
            digest = hashlib.sha256(chunk).hexdigest()
            ordered.append((digest, len(chunk)))
            if digest in seen:
                return
            seen.add(digest)
            async with self._lock:
                if self._has_block(digest):
                    # The block is still in the vault: reuse it directly
                    # instead of staging a duplicate copy, and pin it so a
                    # concurrent commit cannot recycle it before this
                    # upload commits.  The check and the pin are atomic
                    # with respect to eviction (same lock).
                    self._pins[digest] = self._pins.get(digest, 0) + 1
                    claimed.add(digest)
                    return
            # Not in the vault: stage a private copy for this upload.
            path = self._staging_path(upload_id, digest)
            await anyio.to_thread.run_sync(self._write_staging, path, chunk)
            staged.add(digest)

        try:
            async for piece in stream:
                if not piece:
                    continue
                buf.extend(piece)
                whole.update(piece)
                total_size += len(piece)
                while len(buf) >= chunk_size:
                    await handle(bytes(buf[:chunk_size]))
                    del buf[:chunk_size]
            if buf:
                await handle(bytes(buf))
            # An empty upload produces no blocks and needs no staging files.
        except Exception:
            await self._discard_staging(upload_id, staged)
            await self._release_claims(claimed)
            raise

        try:
            result = await self._commit(
                upload_id=upload_id,
                filename=filename,
                ordered=ordered,
                total_size=total_size,
                whole_sha256=whole.hexdigest(),
                staged=staged,
            )
        except InsufficientCapacityError:
            await self._discard_staging(upload_id, staged)
            raise
        except Exception as exc:
            await self._discard_staging(upload_id, staged)
            raise StorageSaveError(str(exc)) from exc
        finally:
            # On success the claimed blocks are referenced by the new
            # backup; on failure any orphans kept alive only by this
            # upload are released here.
            await self._release_claims(claimed)
        return result

    @staticmethod
    def _write_staging(path: str, data: bytes) -> None:
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "wb") as fh:
            fh.write(data)
            fh.flush()
            os.fsync(fh.fileno())

    async def _discard_staging(self, upload_id: str, staged: set[str]) -> None:
        def _remove() -> None:
            for digest in staged:
                try:
                    os.unlink(self._staging_path(upload_id, digest))
                except FileNotFoundError:
                    pass

        await anyio.to_thread.run_sync(_remove)

    # ----------------------------------------------------------------- commit
    async def _commit(
        self,
        upload_id: str,
        filename: str | None,
        ordered: list[tuple[str, int]],
        total_size: int,
        whole_sha256: str,
        staged: set[str],
    ) -> dict:
        async with self._lock:
            # Plan first: on 507 nothing has been mutated and every
            # pre-commit backup stays in the vault.
            to_evict = self._plan_eviction(ordered)
            new_needed = self._distinct_new_bytes(ordered)

            # 1. Move staged blocks into their final sharded locations.
            await anyio.to_thread.run_sync(self._place_staged, upload_id, staged)

            try:
                # 2. Build the post-commit view without touching live state.
                evicted_set = set(to_evict)
                live_refs: dict[str, int] = {}
                for backup_id in self._order:
                    if backup_id in evicted_set:
                        continue
                    for digest, size in self._backups[backup_id].blocks:
                        live_refs.setdefault(digest, size)
                for digest, size in ordered:
                    live_refs.setdefault(digest, size)

                dead = [d for d in self._block_refs if d not in live_refs]
                deletable = [d for d in dead if self._pins.get(d, 0) == 0]
                pinned_orphans = [d for d in dead if self._pins.get(d, 0) > 0]

                new_block_refs = {
                    d: s for d, s in self._block_refs.items() if d not in dead
                }
                for digest, size in ordered:
                    new_block_refs.setdefault(digest, size)

                record = BackupRecord(
                    id=upload_id,
                    filename=filename,
                    size=total_size,
                    chunk_size=self.chunk_size,
                    created_at=_utc_now_iso(),
                    seq=self._seq,
                    blocks=list(ordered),
                )
                new_backups = {
                    bid: rec
                    for bid, rec in self._backups.items()
                    if bid not in evicted_set
                }
                new_backups[upload_id] = record
                new_order = [b for b in self._order if b not in evicted_set]
                new_order.append(upload_id)
            except Exception:
                await self._discard_staging(upload_id, staged)
                raise

            # 3. Persist the new manifest *before* swapping state or deleting
            #    files.  On failure here, old in-memory state and the old
            #    manifest are untouched; placed blocks become harmless orphans
            #    reconciled at next startup, and staging copies are removed.
            old_state = (
                self._block_refs,
                self._backups,
                self._order,
                self._seq,
                dict(self._orphan_bytes),
            )
            # Capture sizes from the *old* live map before swapping state,
            # since pinned dead blocks are excluded from the new map.
            orphan_sizes = {d: self._block_refs[d] for d in pinned_orphans}
            old_orphan_snapshot = dict(self._orphan_bytes)

            try:
                self._block_refs = new_block_refs
                self._backups = new_backups
                self._order = new_order
                self._seq += 1

                # Reconcile the orphan accounting with the new live set.
                # A block is a "live" block exactly when some surviving (or
                # newly committed) backup still references it.
                new_orphans: dict[str, int] = {}
                for digest, size in old_orphan_snapshot.items():
                    if digest in live_refs:
                        continue  # reclaimed by a surviving/new backup
                    # Its pin may have been released since it became orphaned;
                    # close_restore() removes the entry itself in that case,
                    # so anything still present is genuinely still pinned.
                    new_orphans[digest] = size
                for digest in pinned_orphans:
                    # Dead blocks kept alive only by an in-flight restore.
                    new_orphans.setdefault(digest, orphan_sizes[digest])
                    new_block_refs.pop(digest, None)
                self._orphan_bytes = new_orphans

                await self._persist_manifest()
            except Exception:
                (
                    self._block_refs,
                    self._backups,
                    self._order,
                    self._seq,
                    self._orphan_bytes,
                ) = old_state
                await self._discard_staging(upload_id, staged)
                raise

            # 4. Manifest is durable. Remove blocks no one references or pins.
            await anyio.to_thread.run_sync(self._delete_blocks, deletable)
            await self._discard_staging(upload_id, staged)

            return record.to_dict() | {
                "sha256": whole_sha256,
                "new_distinct_bytes": new_needed,
                "evicted_backup_ids": to_evict,
            }

    def _distinct_new_bytes(self, ordered: list[tuple[str, int]]) -> int:
        seen: set[str] = set()
        total = 0
        for digest, size in ordered:
            if digest in seen or self._has_block(digest):
                continue
            seen.add(digest)
            total += size
        return total

    def _plan_eviction(self, ordered: list[tuple[str, int]]) -> list[str]:
        """Return the FIFO prefix of backups that must be evicted.

        The projected post-commit occupancy is computed exactly: the
        distinct blocks of the surviving backups plus the new backup, plus
        every pinned block outside that set (in-flight restores/uploads
        keep such blocks on disk as orphans, so they still occupy space).
        Blocks the new backup shares with an evicted backup are therefore
        *not* treated as releasable.  Raises InsufficientCapacityError when
        even evicting every stored backup cannot make the projection fit.
        """
        sizes: dict[str, int] = {}
        refs: dict[str, int] = {}
        for backup_id in self._order:
            for digest, size in self._backups[backup_id].blocks:
                refs[digest] = refs.get(digest, 0) + 1
                sizes.setdefault(digest, size)
        new_digests: set[str] = set()
        for digest, size in ordered:
            new_digests.add(digest)
            sizes.setdefault(digest, size)

        live = {d for d, count in refs.items() if count > 0} | new_digests
        live_total = sum(sizes[d] for d in live)
        # Pinned blocks outside the live set are exactly the current orphan
        # blocks: they stay on disk and keep counting after the commit.
        pinned_extra = sum(
            self._orphan_bytes[d]
            for d, count in self._pins.items()
            if count > 0 and d not in live
        )

        if live_total + pinned_extra <= self.capacity_bytes:
            return []

        evicted: list[str] = []
        for backup_id in self._order:
            evicted.append(backup_id)
            for digest, _size in self._backups[backup_id].blocks:
                refs[digest] -= 1
                if refs[digest] == 0 and digest not in new_digests:
                    live_total -= sizes[digest]
                    if self._pins.get(digest, 0) > 0:
                        # No surviving backup references it, but a pin keeps
                        # the block on disk: it becomes a counted orphan.
                        pinned_extra += sizes[digest]
            if live_total + pinned_extra <= self.capacity_bytes:
                return evicted

        raise InsufficientCapacityError(
            f"projected post-commit usage exceeds capacity "
            f"{self.capacity_bytes} byte(s) even after evicting every "
            "stored backup"
        )

    def _place_staged(self, upload_id: str, staged: set[str]) -> None:
        for digest in staged:
            src = self._staging_path(upload_id, digest)
            dst = self.block_path(digest)
            os.makedirs(os.path.dirname(dst), exist_ok=True)
            # Content is addressed by digest; overwriting an identical file
            # placed by a concurrent upload is harmless.
            os.replace(src, dst)

    def _delete_blocks(self, digests: list[str]) -> None:
        for digest in digests:
            try:
                os.unlink(self.block_path(digest))
            except FileNotFoundError:
                pass

    async def _release_claims(self, digests: set[str]) -> None:
        """Drop the pins an in-flight upload took on reused vault blocks."""
        if not digests:
            return
        async with self._lock:
            expired = self._unpin_locked(digests)
            if expired:
                await anyio.to_thread.run_sync(self._delete_blocks, expired)

    def _unpin_locked(self, digests) -> list[str]:
        """Decrement pins; drop and return orphan digests whose last pin
        vanished.  Caller must hold ``self._lock``."""
        expired: list[str] = []
        for digest in digests:
            count = self._pins.get(digest, 0) - 1
            if count <= 0:
                self._pins.pop(digest, None)
            else:
                self._pins[digest] = count
            if digest not in self._pins and digest in self._orphan_bytes:
                self._orphan_bytes.pop(digest, None)
                expired.append(digest)
        return expired

    # ---------------------------------------------------------------- restore
    async def open_restore(self, backup_id: str) -> tuple[BackupRecord, set[str]]:
        async with self._lock:
            record = self._backups.get(backup_id)
            if record is None:
                raise BackupNotFoundError(backup_id)
            # Pin each *distinct* block once even if a backup repeats the same
            # content block, so the count is balanced by close_restore().
            pinned = {digest for digest, _ in record.blocks}
            for digest in pinned:
                self._pins[digest] = self._pins.get(digest, 0) + 1
            self._active_restores += 1
            return record, pinned

    async def read_block(self, digest: str) -> bytes:
        def _read() -> bytes:
            with open(self.block_path(digest), "rb") as fh:
                return fh.read()

        return await anyio.to_thread.run_sync(_read)

    async def close_restore(self, pinned: set[str]) -> None:
        async with self._lock:
            self._active_restores = max(0, self._active_restores - 1)
            expired = self._unpin_locked(pinned)
            if expired:
                await anyio.to_thread.run_sync(self._delete_blocks, expired)
