"""Application configuration, sourced from the environment."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from typing import Optional


def _bool(value: str | None, default: bool) -> bool:
    if value is None or value == "":
        return default
    return value.strip().lower() in {"1", "true", "yes", "on"}


def _int(value: str | None, default: int) -> int:
    if value is None or value == "":
        return default
    return int(value)


@dataclass(frozen=True)
class Config:
    data_dir: Path
    host: str = "0.0.0.0"
    port: int = 8080
    max_segment_bytes: int = 512 * 1024 * 1024
    verify_writes: bool = True
    recompress_delay_ms: int = 100
    recompress_batch_size: int = 8
    worker_enabled: bool = True
    max_recompress_attempts: int = 5
    # Read-only incident mode: the archive volume is mounted read-only.  All
    # write endpoints are disabled and the SQLite sidecar files live in
    # ``runtime_dir`` instead of next to the (immutable) database.
    read_only: bool = False
    runtime_dir: Optional[Path] = None

    def __post_init__(self) -> None:
        if self.read_only:
            # A read-only mount can never run the conversion worker, no matter
            # what the caller or environment asked for.
            object.__setattr__(self, "worker_enabled", False)
        if self.read_only and self.runtime_dir is None:
            raise ValueError("read-only mode requires a writable runtime_dir")

    @classmethod
    def from_env(cls) -> "Config":
        data_dir = Path(os.environ.get("DATA_DIR", "/data"))
        read_only = _bool(os.environ.get("READ_ONLY"), False)
        runtime_raw = os.environ.get("RUNTIME_DIR")
        runtime_dir = Path(runtime_raw) if runtime_raw else None
        if read_only and runtime_dir is None:
            # A writable scratch location is mandatory when the data volume
            # is mounted read-only; default to a sibling directory that the
            # compose file mounts from a separate writable volume.
            runtime_dir = Path("/runtime")
        return cls(
            data_dir=data_dir,
            host=os.environ.get("HOST", "0.0.0.0"),
            port=_int(os.environ.get("PORT"), 8080),
            max_segment_bytes=_int(
                os.environ.get("MAX_SEGMENT_BYTES"), 512 * 1024 * 1024
            ),
            verify_writes=_bool(os.environ.get("VERIFY_WRITES"), True),
            recompress_delay_ms=max(0, _int(os.environ.get("RECOMPRESS_DELAY_MS"), 100)),
            recompress_batch_size=max(
                1, _int(os.environ.get("RECOMPRESS_BATCH_SIZE"), 8)
            ),
            worker_enabled=_bool(os.environ.get("WORKER_ENABLED"), True),
            max_recompress_attempts=max(
                1, _int(os.environ.get("MAX_RECOMPRESS_ATTEMPTS"), 5)
            ),
            read_only=read_only,
            runtime_dir=runtime_dir,
        )
