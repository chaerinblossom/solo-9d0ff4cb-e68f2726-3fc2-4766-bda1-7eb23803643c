"""SQLite metadata store for dictionaries and archived log segments."""

from __future__ import annotations

import logging
import shutil
import sqlite3
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator, Optional

log = logging.getLogger(__name__)

SCHEMA = """
CREATE TABLE IF NOT EXISTS dictionaries (
    id          TEXT PRIMARY KEY,
    name        TEXT NOT NULL,
    size        INTEGER NOT NULL,
    sha256      TEXT NOT NULL,
    active      INTEGER NOT NULL DEFAULT 0,
    created_at  TEXT NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS dictionaries_one_active
    ON dictionaries(active) WHERE active = 1;

CREATE TABLE IF NOT EXISTS segments (
    number                INTEGER PRIMARY KEY AUTOINCREMENT,
    filename              TEXT NOT NULL,
    original_sha256       TEXT NOT NULL,
    original_size         INTEGER NOT NULL,
    blob_name             TEXT NOT NULL UNIQUE,
    compressed_sha256     TEXT NOT NULL,
    compressed_size       INTEGER NOT NULL,
    dictionary_id         TEXT REFERENCES dictionaries(id),
    created_at            TEXT NOT NULL,
    recompress_state      TEXT,
    recompress_token      TEXT,
    recompress_attempts   INTEGER NOT NULL DEFAULT 0,
    recompress_next_at    REAL NOT NULL DEFAULT 0,
    recompress_error      TEXT
);
CREATE INDEX IF NOT EXISTS segments_dictionary
    ON segments(dictionary_id);
CREATE INDEX IF NOT EXISTS segments_recompress
    ON segments(recompress_state, recompress_next_at);
"""


class Database:
    def __init__(self, path: Path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)

    def connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(
            self.path,
            timeout=30.0,
            isolation_level=None,
            check_same_thread=False,
        )
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA busy_timeout = 30000")
        conn.execute("PRAGMA foreign_keys = ON")
        return conn

    def initialise(self) -> None:
        conn = self.connect()
        try:
            conn.execute("PRAGMA journal_mode = WAL")
            conn.execute("PRAGMA synchronous = FULL")
            conn.executescript(SCHEMA)
        finally:
            conn.close()

    @contextmanager
    def read(self) -> Iterator[sqlite3.Connection]:
        conn = self.connect()
        try:
            yield conn
        finally:
            conn.close()

    @contextmanager
    def write(self) -> Iterator[sqlite3.Connection]:
        """A serialised read-modify-write transaction.

        BEGIN IMMEDIATE takes the write lock up front so a read followed by a
        conditional write cannot interleave with dictionary activation or a
        concurrent recompression.
        """
        conn = self.connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            try:
                yield conn
            except BaseException:
                conn.execute("ROLLBACK")
                raise
            conn.execute("COMMIT")
        finally:
            conn.close()

    def query_one(self, sql: str, params: tuple[Any, ...] = ()) -> Optional[sqlite3.Row]:
        with self.read() as conn:
            return conn.execute(sql, params).fetchone()

    def query_all(self, sql: str, params: tuple[Any, ...] = ()) -> list[sqlite3.Row]:
        with self.read() as conn:
            return conn.execute(sql, params).fetchall()


def prepare_writable_copy(source_path: Path, runtime_dir: Path) -> Path:
    """Materialise a writable SQLite database from a read-only archive volume.

    The incident scenario leaves the original host's data volume mounted
    read-only, often *without* an ``-shm`` sidecar and with committed rows
    still sitting in the ``-wal`` file.  SQLite cannot open such a database
    in place: ``mode=ro`` needs the directory writable to recreate the shared
    memory file, while ``immutable=1`` skips WAL recovery altogether and
    hides every committed-but-uncheckpointed row.

    Only the small SQLite sidecar files are copied (never the blobs), so the
    copy lands in an independent writable directory and the original volume
    is never touched.  A ``TRUNCATE`` checkpoint then folds the recovered WAL
    frames into the main database file, guaranteeing the segments list sees
    rows that existed only in the WAL.
    """
    source_path = Path(source_path)
    runtime_dir = Path(runtime_dir)
    runtime_dir.mkdir(parents=True, exist_ok=True)
    target_path = runtime_dir / source_path.name

    if not source_path.exists():
        raise FileNotFoundError(
            f"archive database not found on mounted volume: {source_path}"
        )

    # The runtime directory may persist across container restarts.  Drop any
    # sidecar files from a previous incident so a stale WAL/SHM can never be
    # confused with the freshly copied database.
    for suffix in ("", "-wal", "-shm", "-journal"):
        stale = target_path.with_name(target_path.name + suffix)
        if stale.exists():
            stale.unlink()

    shutil.copyfile(source_path, target_path)
    copied_sidecars = [target_path.name]
    wal_source = source_path.with_name(source_path.name + "-wal")
    if wal_source.exists():
        shutil.copyfile(
            wal_source, target_path.with_name(target_path.name + "-wal")
        )
        copied_sidecars.append(target_path.name + "-wal")
    # The -shm file is deliberately not copied: it is volatile shared-memory
    # state and SQLite rebuilds it from the main file plus the WAL.

    database = Database(target_path)
    conn = database.connect()
    try:
        conn.execute("PRAGMA journal_mode = WAL")
        # Recover every committed WAL frame and fold it into the main file.
        # The pragma returns (busy, log_frames, checkpointed_frames).
        busy, log_frames, checkpointed = conn.execute(
            "PRAGMA wal_checkpoint(TRUNCATE)"
        ).fetchone()
        if busy:
            # No other connection exists on this private copy, so a blocked
            # checkpoint would be unexpected; surface it rather than silently
            # serving an uncheckpointed view.
            raise sqlite3.OperationalError(
                "could not checkpoint recovered WAL "
                f"(busy={busy}, log={log_frames}, checkpointed={checkpointed})"
            )
        conn.executescript(SCHEMA)
    finally:
        conn.close()
    log.info(
        "prepared writable metadata copy %s from read-only volume files %s",
        target_path,
        copied_sidecars,
    )
    return target_path
