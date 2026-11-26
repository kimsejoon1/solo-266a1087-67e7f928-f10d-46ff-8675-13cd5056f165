from __future__ import annotations

import os
from dataclasses import dataclass

DEFAULT_DATA_DIR = "/data"
DEFAULT_CAPACITY_BYTES = 10 * 1024**3  # 10 GiB
DEFAULT_CHUNK_SIZE = 1024**2  # 1 MiB


def _env_int(name: str, default: int) -> int:
    raw = os.environ.get(name)
    if raw is None or raw.strip() == "":
        return default
    try:
        value = int(raw)
    except ValueError as exc:
        raise ValueError(f"{name} must be an integer, got {raw!r}") from exc
    if value <= 0:
        raise ValueError(f"{name} must be a positive integer, got {value}")
    return value


@dataclass(frozen=True)
class Settings:
    data_dir: str
    capacity_bytes: int
    chunk_size: int

    @classmethod
    def from_env(cls) -> "Settings":
        return cls(
            data_dir=os.environ.get("BACKUP_DATA_DIR", DEFAULT_DATA_DIR),
            capacity_bytes=_env_int("BACKUP_CAPACITY_BYTES", DEFAULT_CAPACITY_BYTES),
            chunk_size=_env_int("BACKUP_CHUNK_SIZE", DEFAULT_CHUNK_SIZE),
        )
