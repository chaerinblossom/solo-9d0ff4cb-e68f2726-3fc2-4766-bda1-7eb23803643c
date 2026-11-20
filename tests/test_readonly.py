"""Tests for read-only incident mode.

The incident scenario: the writer host stopped abruptly, its data volume is
attached to another host and mounted read-only, often without an ``-shm``
sidecar and with committed segment rows still sitting only in the WAL.

These tests reproduce that state with real files and real directory
permissions (the test user is non-root, so a chmod 0555 directory genuinely
rejects writes), then start the service the way the compose
``logarchive-readonly`` profile does.
"""

from __future__ import annotations

import hashlib
import http.client
import json
import os
import shutil
import sqlite3
import stat
import tempfile
import threading
import unittest
import uuid
from pathlib import Path

from logarchive.archive import ArchiveService, ReadOnlyError
from logarchive.config import Config
from logarchive.app import ArchiveServer

DICT_V1 = b"timestamp= severity=INFO service= user_id= request_id= endpoint=" * 4
SAMPLE = b"timestamp=2026-11-20T00:00:00Z severity=INFO service=api user_id=7\n" * 500


def _multipart(files: dict[str, tuple[str, bytes]]) -> tuple[bytes, str]:
    boundary = f"----test{uuid.uuid4().hex}"
    chunks: list[bytes] = []
    for name, (filename, data) in files.items():
        chunks.append(
            (
                f"--{boundary}\r\nContent-Disposition: form-data; name=\"{name}\"; "
                f"filename=\"{filename}\"\r\nContent-Type: application/octet-stream\r\n\r\n"
            ).encode()
            + data
            + b"\r\n"
        )
    chunks.append(f"--{boundary}--\r\n".encode())
    return b"".join(chunks), f"multipart/form-data; boundary={boundary}"


class ReadOnlyFixture:
    """Build a crash-like volume: one row in the main DB, one row only in WAL."""

    def __init__(self, root: Path):
        self.live = root / "live"
        self.snapshot = root / "volume"
        self.runtime = root / "runtime"
        self.live.mkdir()
        self.snapshot.mkdir()
        self.runtime.mkdir()

        service = ArchiveService(
            Config(data_dir=self.live, worker_enabled=False, recompress_delay_ms=0)
        )
        dictionary = service.create_dictionary("v1", DICT_V1)
        service.activate_dictionary(dictionary["id"])
        first = service.ingest_file(
            self._write_sample(root, "first.log", SAMPLE), "first.log"
        )
        service.stop_worker()

        # Keep a second connection open while inserting the last segment with
        # auto-checkpoint disabled: its row commits into the WAL but never gets
        # folded into the main database file.
        db_path = self.live / "archive.sqlite3"
        holder = sqlite3.connect(db_path)
        holder.execute("PRAGMA wal_autocheckpoint=0")
        # An open read transaction pins the WAL: without it, the last
        # connection closing after the second service stops would trigger the
        # default checkpoint and fold the new row back into the main file.
        holder.execute("BEGIN")
        holder.execute("SELECT count(*) FROM segments").fetchone()
        try:
            service2 = ArchiveService(
                Config(data_dir=self.live, worker_enabled=False, recompress_delay_ms=0)
            )
            try:
                wal_only = service2.ingest_file(
                    self._write_sample(root, "second.log", SAMPLE + b"x\n"),
                    "second.log",
                )
            finally:
                service2.stop_worker()

            shutil.copyfile(db_path, self.snapshot / "archive.sqlite3")
            shutil.copytree(self.live / "blobs", self.snapshot / "blobs")
            shutil.copytree(
                self.live / "dictionaries", self.snapshot / "dictionaries"
            )
            shutil.copyfile(
                db_path.with_name(db_path.name + "-wal"),
                self.snapshot / (db_path.name + "-wal"),
            )
            # Deliberately NO -shm file, mirroring a detached/crashed volume.
        finally:
            holder.rollback()
            holder.close()

        self.first_number = first["number"]
        self.wal_only_number = wal_only["number"]
        self.wal_only_bytes = SAMPLE + b"x\n"

    @staticmethod
    def _write_sample(root: Path, name: str, data: bytes) -> Path:
        path = root / name
        path.write_bytes(data)
        return path

    def freeze(self) -> None:
        """Make the simulated mounted volume strictly read-only."""
        for dirpath, dirnames, filenames in os.walk(self.snapshot):
            os.chmod(dirpath, stat.S_IRUSR | stat.S_IXUSR | stat.S_IRGRP | stat.S_IXGRP)
            for filename in filenames:
                os.chmod(os.path.join(dirpath, filename), stat.S_IRUSR | stat.S_IRGRP)

    def thaw(self) -> None:
        for dirpath, dirnames, filenames in os.walk(self.snapshot):
            os.chmod(dirpath, 0o755)
            for filename in filenames:
                os.chmod(os.path.join(dirpath, filename), 0o644)

    def file_hashes(self) -> dict[str, str]:
        hashes: dict[str, str] = {}
        for dirpath, _dirnames, filenames in os.walk(self.snapshot):
            for filename in filenames:
                full = Path(dirpath) / filename
                hashes[str(full.relative_to(self.snapshot))] = hashlib.sha256(
                    full.read_bytes()
                ).hexdigest()
        return hashes


class ReadOnlyServiceTests(unittest.TestCase):
    def setUp(self) -> None:
        self.root = Path(tempfile.mkdtemp(prefix="logarchive-ro-"))
        self.fixture = ReadOnlyFixture(self.root)
        self.fixture.freeze()
        self.before = self.fixture.file_hashes()

        self.config = Config(
            data_dir=self.fixture.snapshot,
            runtime_dir=self.fixture.runtime,
            read_only=True,
            worker_enabled=True,  # must be forced off internally
        )
        self.service = ArchiveService(self.config)

        self.server = ArchiveServer(("127.0.0.1", 0), self.service)
        self.port = self.server.server_address[1]
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def tearDown(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(5)
        self.service.stop_worker()
        self.fixture.thaw()
        shutil.rmtree(self.root, ignore_errors=True)

    def request(self, method: str, path: str, *, body=None, headers=None):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=30)
        try:
            conn.request(method, path, body=body, headers=headers or {})
            response = conn.getresponse()
            payload = response.read()
            return response.status, {
                k.lower(): v for k, v in response.getheaders()
            }, payload
        finally:
            conn.close()

    # ------------------------------------------------------------- core cases

    def test_wal_only_segment_is_listed_without_shm_file(self) -> None:
        self.assertFalse(
            (self.fixture.snapshot / "archive.sqlite3-shm").exists()
        )
        listing = self.service.list_segments(limit=100)
        self.assertEqual(listing["total"], 2)
        numbers = {item["number"] for item in listing["items"]}
        self.assertEqual(numbers, {self.fixture.first_number, self.fixture.wal_only_number})

        status, _headers, payload = self.request("GET", "/api/segments?limit=100")
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(payload)["total"], 2)

    def test_wal_only_segment_downloads_with_original_number_and_bytes(self) -> None:
        number = self.fixture.wal_only_number
        status, headers, body = self.request(
            "GET", f"/api/segments/{number}/download"
        )
        self.assertEqual(status, 200)
        self.assertEqual(body, self.fixture.wal_only_bytes)
        self.assertEqual(headers["x-segment-number"], str(number))
        self.assertEqual(
            headers["x-segment-sha256"],
            hashlib.sha256(self.fixture.wal_only_bytes).hexdigest(),
        )

        # Service-level path returns the same bytes via the writable runtime
        # temp directory, never touching the read-only volume's tmp/.
        row, temp_path = self.service.spool_segment(number)
        try:
            self.assertEqual(temp_path.read_bytes(), self.fixture.wal_only_bytes)
            self.assertTrue(
                str(temp_path).startswith(str(self.fixture.runtime))
            )
        finally:
            os.unlink(temp_path)
        self.assertEqual(row["number"], number)

    def test_single_range_request_still_works(self) -> None:
        number = self.fixture.wal_only_number
        payload = self.fixture.wal_only_bytes
        status, headers, body = self.request(
            "GET",
            f"/api/segments/{number}/download",
            headers={"Range": "bytes=10-29"},
        )
        self.assertEqual(status, 206)
        self.assertEqual(body, payload[10:30])
        self.assertEqual(headers["content-range"], f"bytes 10-29/{len(payload)}")
        self.assertEqual(headers["accept-ranges"], "bytes")

    def test_integrity_failure_is_reported_not_silently_served(self) -> None:
        # Corrupt the blob of the WAL-only segment inside the (now thawed)
        # volume, then re-freeze.  The SHA-256 check on download must fail.
        self.fixture.thaw()
        row = self.service.get_segment(self.fixture.wal_only_number)
        blob = self.fixture.snapshot / "blobs" / self._blob_name(row["number"])
        data = bytearray(blob.read_bytes())
        data[0] ^= 0xFF
        blob.write_bytes(bytes(data))
        self.fixture.freeze()

        with self.assertRaises(Exception):
            self.service.spool_segment(self.fixture.wal_only_number)
        status, _headers, body = self.request(
            "GET", f"/api/segments/{self.fixture.wal_only_number}/download"
        )
        self.assertEqual(status, 500)
        self.assertEqual(json.loads(body)["error"]["code"], "storage_error")

    def _blob_name(self, number: int) -> str:
        with self.service.db.read() as conn:
            return conn.execute(
                "SELECT blob_name FROM segments WHERE number = ?", (number,)
            ).fetchone()["blob_name"]

    def test_write_endpoints_are_rejected_over_http(self) -> None:
        body, content_type = _multipart({"file": ("x.log", b"hello")})
        for method, path in (
            ("POST", "/api/segments"),
            ("POST", "/api/dictionaries"),
            ("POST", "/api/recompression/retry"),
            ("DELETE", "/api/dictionaries/00000000000000000000000000000000"),
        ):
            status, headers, payload = self.request(
                method,
                path,
                body=body if method == "POST" else None,
                headers={"Content-Type": content_type, "Content-Length": str(len(body))}
                if method == "POST"
                else None,
            )
            self.assertEqual(status, 405, (method, path, payload))
            self.assertEqual(headers["allow"], "GET, HEAD")
            self.assertEqual(
                json.loads(payload)["error"]["code"], "read_only_mode"
            )

    def test_service_level_writes_raise_and_status_is_read_only(self) -> None:
        with self.assertRaises(ReadOnlyError):
            self.service.create_dictionary("x", b"d")
        with self.assertRaises(ReadOnlyError):
            self.service.ingest_file(self.root / "nope.log", "nope.log")
        with self.assertRaises(ReadOnlyError):
            self.service.activate_dictionary("x")
        with self.assertRaises(ReadOnlyError):
            self.service.delete_dictionary("x")
        with self.assertRaises(ReadOnlyError):
            self.service.retry_recompression(None)
        with self.assertRaises(ReadOnlyError):
            self.service.run_recompression_once()

        status = self.service.status()
        self.assertTrue(status["read_only"])
        self.assertFalse(status["worker"]["enabled"])
        status_code, _h, payload = self.request("GET", "/api/status")
        self.assertEqual(status_code, 200)
        self.assertTrue(json.loads(payload)["read_only"])

    def test_read_only_volume_is_byte_identical_after_browsing_and_downloads(self) -> None:
        self.request("GET", "/api/status")
        self.request("GET", "/api/segments?limit=100")
        self.request("GET", "/api/dictionaries")
        self.request(
            "GET",
            f"/api/segments/{self.fixture.wal_only_number}/download",
        )
        self.request(
            "GET",
            f"/api/segments/{self.fixture.first_number}/download",
            headers={"Range": "bytes=0-3"},
        )
        self.assertEqual(self.fixture.file_hashes(), self.before)
        # No -shm or other artefacts may appear on the read-only volume.
        self.assertEqual(
            sorted(p.name for p in self.fixture.snapshot.iterdir()),
            ["archive.sqlite3", "archive.sqlite3-wal", "blobs", "dictionaries"],
        )
        # Runtime scratch holds the private DB copy and the tmp spool dir.
        self.assertTrue((self.fixture.runtime / "archive.sqlite3").exists())
        self.assertTrue((self.fixture.runtime / "tmp").is_dir())


class ReadOnlyPreparationTests(unittest.TestCase):
    def setUp(self) -> None:
        self.root = Path(tempfile.mkdtemp(prefix="logarchive-ro-prep-"))

    def tearDown(self) -> None:
        shutil.rmtree(self.root, ignore_errors=True)

    def test_missing_database_raises_clear_error(self) -> None:
        empty_volume = self.root / "volume"
        empty_volume.mkdir()
        runtime = self.root / "runtime"
        with self.assertRaises(FileNotFoundError):
            ArchiveService(
                Config(
                    data_dir=empty_volume,
                    runtime_dir=runtime,
                    read_only=True,
                )
            )

    def test_volume_without_wal_still_opens(self) -> None:
        live = self.root / "live"
        service = ArchiveService(Config(data_dir=live, worker_enabled=False))
        dictionary = service.create_dictionary("v1", DICT_V1)
        service.activate_dictionary(dictionary["id"])
        sample = self.root / "a.log"
        sample.write_bytes(SAMPLE)
        segment = service.ingest_file(sample, "a.log")
        service.stop_worker()

        snapshot = self.root / "volume"
        snapshot.mkdir()
        shutil.copyfile(live / "archive.sqlite3", snapshot / "archive.sqlite3")
        shutil.copytree(live / "blobs", snapshot / "blobs")
        shutil.copytree(live / "dictionaries", snapshot / "dictionaries")
        os.chmod(snapshot, 0o555)
        try:
            ro = ArchiveService(
                Config(
                    data_dir=snapshot,
                    runtime_dir=self.root / "runtime",
                    read_only=True,
                )
            )
            try:
                self.assertEqual(ro.list_segments()["total"], 1)
                row, path = ro.spool_segment(segment["number"])
                try:
                    self.assertEqual(path.read_bytes(), SAMPLE)
                finally:
                    os.unlink(path)
            finally:
                ro.stop_worker()
        finally:
            os.chmod(snapshot, 0o755)


if __name__ == "__main__":
    unittest.main()
