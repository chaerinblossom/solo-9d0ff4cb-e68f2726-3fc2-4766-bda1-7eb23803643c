#!/usr/bin/env python3
"""End-to-end check of read-only incident mode on a locally "mounted" volume.

Docker is not required.  The script reproduces the incident state on disk:

1. A normal archive writes some segments.
2. One more segment is committed while the WAL cannot be checkpointed, so its
   row exists *only* in ``archive.sqlite3-wal``.
3. A volume snapshot is taken without any ``-shm`` file and made strictly
   read-only with file permissions (chmod 0555), equivalent to a ``:ro``
   mount for an unprivileged process.
4. The service is started in ``READ_ONLY=1`` against that read-only directory
   with a separate writable runtime directory, exactly like the
   ``logarchive-readonly`` compose service.
5. The script verifies over HTTP that the WAL-only segment is listed and
   downloadable by its original segment number (full body and a single
   Range request), that write endpoints answer 405, and that the read-only
   volume is byte-identical afterwards.

Usage:
    python3 -I scripts/readonly_mount_demo.py [--workdir DIR] [--port PORT]
"""

from __future__ import annotations

import argparse
import hashlib
import http.client
import json
import os
import shutil
import socket
import sqlite3
import stat
import subprocess
import sys
import tempfile
import time
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT))

from logarchive.archive import ArchiveService  # noqa: E402
from logarchive.config import Config  # noqa: E402

DICT_BYTES = b"timestamp= severity=INFO service= user_id= request_id= endpoint=" * 4
SAMPLE = (
    b"timestamp=2026-11-20T00:00:00Z severity=INFO service=api user_id=7\n" * 500
)


def _chmod_tree_writable(root: Path) -> None:
    for dirpath, dirnames, filenames in os.walk(root):
        for name in dirnames + filenames:
            try:
                os.chmod(os.path.join(dirpath, name), 0o755)
            except OSError:
                pass
        try:
            os.chmod(dirpath, 0o755)
        except OSError:
            pass


def log(message: str) -> None:
    print(f"[demo] {message}")


def make_incident_volume(workdir: Path) -> tuple[Path, dict[int, bytes]]:
    """Create a read-only volume containing a segment present only in WAL."""
    live = workdir / "live"
    volume = workdir / "volume"
    live.mkdir(parents=True, exist_ok=True)
    volume.mkdir(parents=True, exist_ok=True)

    service = ArchiveService(Config(data_dir=live, worker_enabled=False))
    dictionary = service.create_dictionary("incident-v1", DICT_BYTES)
    service.activate_dictionary(dictionary["id"])

    expected: dict[int, bytes] = {}
    first_file = workdir / "seg-first.log"
    first_file.write_bytes(SAMPLE)
    first = service.ingest_file(first_file, "seg-first.log")
    expected[first["number"]] = SAMPLE
    service.stop_worker()

    db_path = live / "archive.sqlite3"
    holder = sqlite3.connect(db_path)
    holder.execute("PRAGMA wal_autocheckpoint=0")
    # Pin the WAL with an open read transaction.
    holder.execute("BEGIN")
    holder.execute("SELECT count(*) FROM segments").fetchone()
    try:
        second_service = ArchiveService(Config(data_dir=live, worker_enabled=False))
        try:
            wal_file = workdir / "seg-wal-only.log"
            wal_bytes = SAMPLE + b"EXTRA-LINE-FROM-WAL\n"
            wal_file.write_bytes(wal_bytes)
            wal_only = second_service.ingest_file(wal_file, "seg-wal-only.log")
            expected[wal_only["number"]] = wal_bytes
        finally:
            second_service.stop_worker()

        shutil.copyfile(db_path, volume / "archive.sqlite3")
        shutil.copyfile(
            db_path.with_name(db_path.name + "-wal"),
            volume / (db_path.name + "-wal"),
        )
        shutil.copytree(live / "blobs", volume / "blobs")
        shutil.copytree(live / "dictionaries", volume / "dictionaries")
        # NO -shm file: the crashed/detached volume does not carry one.
    finally:
        holder.rollback()
        holder.close()

    for dirpath, _dirnames, filenames in os.walk(volume):
        os.chmod(dirpath, stat.S_IRUSR | stat.S_IXUSR | stat.S_IRGRP | stat.S_IXGRP)
        for filename in filenames:
            os.chmod(os.path.join(dirpath, filename), stat.S_IRUSR | stat.S_IRGRP)

    log(f"read-only volume prepared at {volume} (no -shm, WAL contains segment "
        f"#{wal_only['number']})")
    return volume, expected


def directory_hashes(root: Path) -> dict[str, str]:
    result: dict[str, str] = {}
    for dirpath, _dirnames, filenames in os.walk(root):
        for filename in filenames:
            full = Path(dirpath) / filename
            result[str(full.relative_to(root))] = hashlib.sha256(
                full.read_bytes()
            ).hexdigest()
    return result


def wait_for_port(port: int, timeout: float = 15.0) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=1):
                return
        except OSError:
            time.sleep(0.25)
    raise RuntimeError(f"server did not open port {port}")


def http_get(port: int, path: str, headers: dict[str, str] | None = None):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=30)
    try:
        conn.request("GET", path, headers=headers or {})
        response = conn.getresponse()
        return response.status, dict(response.getheaders()), response.read()
    finally:
        conn.close()


def http_request(port: int, method: str, path: str) -> tuple[int, bytes]:
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=30)
    try:
        conn.request(method, path)
        response = conn.getresponse()
        return response.status, response.read()
    finally:
        conn.close()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--workdir",
        help="scratch directory (created fresh; a temp dir is used otherwise)",
    )
    parser.add_argument("--port", type=int, default=8091)
    args = parser.parse_args()

    workdir = Path(args.workdir) if args.workdir else Path(
        tempfile.mkdtemp(prefix="readonly-demo-")
    )
    _chmod_tree_writable(workdir)
    shutil.rmtree(workdir, ignore_errors=True)
    workdir.mkdir(parents=True, exist_ok=True)
    runtime = workdir / "runtime"
    runtime.mkdir(exist_ok=True)

    volume, expected = make_incident_volume(workdir)
    before = directory_hashes(volume)
    wal_only_number = max(expected)

    env = dict(os.environ)
    env.update(
        {
            "DATA_DIR": str(volume),
            "RUNTIME_DIR": str(runtime),
            "READ_ONLY": "true",
            "WORKER_ENABLED": "false",
            "PORT": str(args.port),
            "HOST": "127.0.0.1",
        }
    )
    log("starting read-only archive service as a subprocess ...")
    # -I keeps the interpreter insulated from the environment; an inline
    # sys.path insert makes the in-repo package importable without installing it.
    startup = (
        f"import sys; sys.path.insert(0, {str(REPO_ROOT)!r}); "
        "from logarchive.app import main; raise SystemExit(main())"
    )
    server = subprocess.Popen(
        [sys.executable, "-I", "-c", startup],
        env=env,
        cwd=REPO_ROOT,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    failures: list[str] = []
    try:
        wait_for_port(args.port)
        log(f"service is up on http://127.0.0.1:{args.port}")

        status_code, _h, body = http_get(args.port, "/healthz")
        assert status_code == 200, body
        log("healthz OK")

        status_code, _h, body = http_get(args.port, "/api/status")
        status = json.loads(body)
        assert status_code == 200 and status["read_only"] is True, body
        assert status["worker"]["enabled"] is False, body
        log(f"status reports read_only=True, segments={status['segments']}")

        status_code, _h, body = http_get(args.port, "/api/segments?limit=100")
        listing = json.loads(body)
        numbers = sorted(item["number"] for item in listing["items"])
        assert sorted(expected) == numbers, (expected, numbers)
        log(f"segment listing contains {numbers} "
            f"(including WAL-only #{wal_only_number})")

        metadata_code, _h, body = http_get(
            args.port, f"/api/segments/{wal_only_number}"
        )
        assert metadata_code == 200, body
        log(f"WAL-only segment metadata visible: #{wal_only_number} "
            f"{json.loads(body)['filename']}")

        status_code, headers, body = http_get(
            args.port, f"/api/segments/{wal_only_number}/download"
        )
        assert status_code == 200, body
        assert body == expected[wal_only_number], "full download bytes mismatch"
        assert headers["X-Segment-Number"] == str(wal_only_number)
        assert (
            headers["X-Segment-Sha256"]
            == hashlib.sha256(expected[wal_only_number]).hexdigest()
        )
        log(f"full download of WAL-only segment #{wal_only_number} matches "
            f"original bytes ({len(body)} bytes)")

        range_code, range_headers, range_body = http_get(
            args.port,
            f"/api/segments/{wal_only_number}/download",
            headers={"Range": "bytes=16-47"},
        )
        assert range_code == 206, range_body
        assert range_body == expected[wal_only_number][16:48]
        assert range_headers["Content-Range"].startswith("bytes 16-47/")
        log(f"single Range request still works: HTTP 206, "
            f"{range_headers['Content-Range']}")

        first_number = min(expected)
        status_code, _h, body = http_get(
            args.port, f"/api/segments/{first_number}/download"
        )
        assert status_code == 200 and body == expected[first_number]
        log(f"checkpointed segment #{first_number} also downloads correctly")

        for method, path in (
            ("POST", "/api/segments"),
            ("POST", "/api/dictionaries"),
            ("POST", "/api/recompression/retry"),
            ("DELETE", "/api/dictionaries/00000000000000000000000000000000"),
        ):
            code, body = http_request(args.port, method, path)
            assert code == 405, (method, path, code)
            assert json.loads(body)["error"]["code"] == "read_only_mode", body
        log("all write endpoints rejected with HTTP 405 read_only_mode")

        after = directory_hashes(volume)
        assert after == before, "read-only volume changed while serving"
        assert not (volume / "archive.sqlite3-shm").exists()
        assert sorted(p.name for p in volume.iterdir()) == [
            "archive.sqlite3",
            "archive.sqlite3-wal",
            "blobs",
            "dictionaries",
        ]
        log("read-only volume is byte-identical and gained no sidecar files")
        log(f"writable runtime directory holds: "
            f"{sorted(p.name for p in runtime.iterdir())}")
    except AssertionError as exc:
        failures.append(str(exc))
    finally:
        server.terminate()
        try:
            server.wait(timeout=10)
        except subprocess.TimeoutExpired:
            server.kill()
        if server.stdout is not None:
            output = server.stdout.read()
            log("--- server output ---")
            print(output)

    # Make the temp tree removable despite the read-only permissions.
    _chmod_tree_writable(workdir)
    if not args.workdir:
        shutil.rmtree(workdir, ignore_errors=True)

    if failures:
        for failure in failures:
            print(f"[demo] FAILED: {failure}", file=sys.stderr)
        return 1
    log("ALL CHECKS PASSED")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
