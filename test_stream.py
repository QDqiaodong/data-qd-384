"""Tests for chunked streaming hand-over: ``Store.put_stream`` / ``Store.open_stream``.

Covers argument and chunk validation, commit-time base-revision judgment,
source disconnects, witness repair of streamed records, edit-sheet
invalidation, bounded verified reads pinned to one revision, the
multi-process acceptance scenarios (paused device, force-stops, 64 MiB
commit/read under an RSS budget), and damaged old libraries.
"""

import hashlib
import os
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path

from store import DamagedRecord, StaleRepair, Store, digest
from stream_worker import deterministic_chunks, deterministic_digest

KI = 1024
MI = 1024 * KI
WORKER = Path(__file__).with_name("stream_worker.py")
RSS_BUDGET = 24 * MI


def staging_files(directory):
    return [n for n in os.listdir(directory) if ".putstream-" in n]


class PutStreamValidationTests(unittest.TestCase):
    def setUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.addCleanup(self._td.cleanup)
        self.path = Path(self._td.name) / "records.sqlite"
        self.store = Store(self.path)
        self.body = b"abc"
        self.dg = digest(self.body)

    def test_name_validation(self):
        for bad in ("", "x" * 129, "é" * 65, None, 42, b"name"):
            with self.assertRaises(ValueError, msg=repr(bad)):
                self.store.put_stream(bad, 0, [self.body], size=3, expected_digest=self.dg)
        # 128 UTF-8 bytes is the largest legal name.
        name = "é" * 64
        self.assertEqual(len(name.encode("utf-8")), 128)
        self.assertEqual(
            self.store.put_stream(name, 0, [self.body], size=3, expected_digest=self.dg), 1
        )
        self.assertEqual(self.store.read(name), (1, self.body))

    def test_base_revision_validation(self):
        for bad in (-1, True, "1", None, 1.5):
            with self.assertRaises(ValueError, msg=repr(bad)):
                self.store.put_stream("d", bad, [self.body], size=3, expected_digest=self.dg)

    def test_size_validation(self):
        for bad in (0, -1, 64 * MI + 1, True, "3", None, 3.0):
            with self.assertRaises(ValueError, msg=repr(bad)):
                self.store.put_stream("d", 0, [self.body], size=bad, expected_digest=self.dg)

    def test_digest_validation(self):
        for bad in (b"x" * 31, b"x" * 33, "ab" * 32, None, 42, [0] * 32):
            with self.assertRaises(ValueError, msg=repr(bad)):
                self.store.put_stream("d", 0, [self.body], size=3, expected_digest=bad)
        # bytes-like digests are accepted.
        self.assertEqual(
            self.store.put_stream("d", 0, [self.body], size=3,
                                  expected_digest=bytearray(self.dg)), 1)
        self.assertEqual(
            self.store.put_stream("e", 0, [self.body], size=3,
                                  expected_digest=memoryview(self.dg)), 1)

    def test_chunks_must_be_an_iterable_of_bytes_chunks(self):
        with self.assertRaises(ValueError):
            self.store.put_stream("d", 0, 42, size=3, expected_digest=self.dg)
        # A bare bytes object iterates as integers, not chunks.
        with self.assertRaises(ValueError):
            self.store.put_stream("d", 0, b"abc", size=3, expected_digest=self.dg)
        for bad_chunk in ("abc", 42, None, b"", b"x" * (256 * KI + 1), [b"a"]):
            with self.assertRaises(ValueError, msg=repr(bad_chunk)):
                self.store.put_stream("d", 0, [bad_chunk], size=3, expected_digest=self.dg)
        with self.assertRaises(KeyError):
            self.store.read("d")

    def test_invalid_arguments_do_not_touch_the_source(self):
        def gen():
            raise AssertionError("source must not be consumed")
            yield

        for kwargs in (
            dict(size=0, expected_digest=b"x" * 32),
            dict(size=64 * MI + 1, expected_digest=b"x" * 32),
            dict(size=3, expected_digest=b"short"),
        ):
            with self.assertRaises(ValueError):
                self.store.put_stream("d", 0, gen(), **kwargs)

    def test_non_writable_roles_reject_without_consuming(self):
        def gen():
            raise AssertionError("source must not be consumed")
            yield

        standby = Store(Path(self._td.name) / "standby.sqlite", standby=True)
        with self.assertRaises(ValueError):
            standby.put_stream("d", 0, gen(), size=3, expected_digest=self.dg)
        self.store.seal_source()
        with self.assertRaises(ValueError):
            self.store.put_stream("d", 0, gen(), size=3, expected_digest=self.dg)


class PutStreamTests(unittest.TestCase):
    def setUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.addCleanup(self._td.cleanup)
        self.path = Path(self._td.name) / "records.sqlite"
        self.store = Store(self.path)

    def test_create_replace_and_revision_progression(self):
        body1 = os.urandom(100 * KI)
        rev = self.store.put_stream("doc", 0, [body1], size=len(body1),
                                    expected_digest=digest(body1))
        self.assertEqual(rev, 1)
        self.assertEqual(self.store.read("doc"), (1, body1))
        body2 = os.urandom(64 * KI)
        rev = self.store.put_stream("doc", 1, iter([body2]), size=len(body2),
                                    expected_digest=digest(body2))
        self.assertEqual(rev, 2)
        self.assertEqual(self.store.read("doc"), (2, body2))
        # put() continues from the streamed revision and vice versa.
        self.assertEqual(self.store.put("doc", b"plain"), 3)
        body4 = os.urandom(10)
        rev = self.store.put_stream("doc", 3, [body4], size=10,
                                    expected_digest=digest(body4))
        self.assertEqual(rev, 4)
        self.assertEqual(self.store.read("doc"), (4, body4))

    def test_stale_and_missing_bases(self):
        self.store.put("doc", b"v1")
        with self.assertRaises(StaleRepair):   # base 0 but the name exists
            self.store.put_stream("doc", 0, [b"x"], size=1, expected_digest=digest(b"x"))
        with self.assertRaises(StaleRepair):   # base ahead of the record
            self.store.put_stream("doc", 5, [b"x"], size=1, expected_digest=digest(b"x"))
        with self.assertRaises(StaleRepair):   # positive base, missing name
            self.store.put_stream("ghost", 1, [b"x"], size=1, expected_digest=digest(b"x"))
        self.assertEqual(self.store.read("doc"), (1, b"v1"))

    def test_chunk_shapes(self):
        body = os.urandom(1 + 256 * KI + 100 + 200 * KI)
        chunks = [
            memoryview(body[:1]),
            bytearray(body[1:1 + 256 * KI]),
            body[1 + 256 * KI:1 + 256 * KI + 100],
            body[1 + 256 * KI + 100:],
        ]
        rev = self.store.put_stream("doc", 0, iter(chunks), size=len(body),
                                    expected_digest=digest(body))
        self.assertEqual(rev, 1)
        self.assertEqual(self.store.read("doc"), (1, body))

    def test_single_byte_body_and_many_tiny_chunks(self):
        rev = self.store.put_stream("d", 0, [b"\x42"], size=1,
                                    expected_digest=digest(b"\x42"))
        self.assertEqual(rev, 1)
        self.assertEqual(self.store.read("d"), (1, b"\x42"))
        body = os.urandom(4096)
        rev = self.store.put_stream(
            "t", 0, (body[i:i + 1] for i in range(len(body))),
            size=len(body), expected_digest=digest(body),
        )
        self.assertEqual(rev, 1)
        self.assertEqual(self.store.read("t"), (1, body))

    def test_length_mismatches_are_value_errors(self):
        dg = digest(b"abc")
        with self.assertRaises(ValueError):   # short stream
            self.store.put_stream("d", 0, [b"ab"], size=3, expected_digest=dg)
        with self.assertRaises(ValueError):   # empty stream
            self.store.put_stream("d", 0, [], size=3, expected_digest=dg)
        with self.assertRaises(ValueError):   # long stream
            self.store.put_stream("d", 0, [b"abcd"], size=3, expected_digest=dg)
        with self.assertRaises(ValueError):   # extra chunk after size reached
            self.store.put_stream("d", 0, [b"abc", b"d"], size=3, expected_digest=dg)
        with self.assertRaises(KeyError):
            self.store.read("d")

    def test_digest_mismatch_raises_damaged_record(self):
        with self.assertRaises(DamagedRecord):
            self.store.put_stream("d", 0, [b"abc"], size=3,
                                  expected_digest=digest(b"abd"))
        with self.assertRaises(KeyError):
            self.store.read("d")

    def test_source_exception_propagates_and_old_revision_survives(self):
        self.store.put("doc", b"confirmed")

        class Boom(Exception):
            pass

        def gen():
            yield b"abc"
            raise Boom("device disconnected")

        with self.assertRaises(Boom):
            self.store.put_stream("doc", 1, gen(), size=100,
                                  expected_digest=digest(b"x" * 100))
        self.assertEqual(self.store.read("doc"), (1, b"confirmed"))
        self.assertEqual(staging_files(self.path.parent), [])

    def test_rejections_leave_no_staging_debris(self):
        with self.assertRaises(ValueError):
            self.store.put_stream("doc", 0, [b"ab"], size=3,
                                  expected_digest=digest(b"abc"))
        with self.assertRaises(DamagedRecord):
            self.store.put_stream("doc", 0, [b"abc"], size=3,
                                  expected_digest=digest(b"abd"))
        with self.assertRaises(StaleRepair):
            self.store.put_stream("doc", 9, [b"abc"], size=3,
                                  expected_digest=digest(b"abc"))
        self.assertEqual(staging_files(self.path.parent), [])

    def test_witness_repairs_streamed_record(self):
        body = os.urandom(300 * KI)
        chunks = [body[:256 * KI], body[256 * KI:]]
        self.store.put_stream("doc", 0, chunks, size=len(body),
                              expected_digest=digest(body))
        damaged = bytearray(body)
        damaged[10] ^= 0xFF
        damaged[-5] ^= 0xFF
        with self.store.writer() as db:
            db.execute("UPDATE records SET payload = ? WHERE name = ?",
                       (bytes(damaged), "doc"))
        ticket = self.store.ticket("doc")
        self.assertIsNotNone(ticket)
        self.assertEqual(self.store.repair(ticket), (1, body))
        self.assertIsNone(self.store.ticket("doc"))

    def test_full_replacement_invalidates_edit_sheets(self):
        body = b"0123456789" * 8
        self.store.put("r", body)
        self.store.patch("r", 1, [(0, b"01", b"AB")])   # rev 2
        new_body = os.urandom(1000)
        rev = self.store.put_stream("r", 2, [new_body], size=1000,
                                    expected_digest=digest(new_body))
        self.assertEqual(rev, 3)
        with self.assertRaises(StaleRepair):
            self.store.patch("r", 2, [(0, b"AB", b"CD")])
        self.store.patch("r", 3, [(0, new_body[0:1], b"Z")])
        self.assertEqual(self.store.read("r")[0], 4)

    def test_put_stream_during_paused_patch_invalidates_sheet(self):
        body = b"".join(bytes([v]) * 8 for v in range(16))
        self.store.put("r", body)
        paused = threading.Event()
        release = threading.Event()
        outcome = {}

        def first():
            def ready():
                paused.set()
                release.wait(10)
            try:
                self.store.patch("r", 1, [(0, body[0:2], b"QQ")], ready=ready)
            except Exception as exc:  # noqa: BLE001 - asserted below
                outcome["exc"] = exc

        thread = threading.Thread(target=first)
        thread.start()
        self.assertTrue(paused.wait(10))
        new_body = os.urandom(500)
        rev = self.store.put_stream("r", 1, [new_body], size=500,
                                    expected_digest=digest(new_body))
        self.assertEqual(rev, 2)
        release.set()
        thread.join(10)
        self.assertIsInstance(outcome.get("exc"), StaleRepair)
        self.assertEqual(self.store.read("r"), (2, new_body))

    def test_reads_and_writes_continue_while_source_is_paused(self):
        self.store.put("doc", b"old-body")
        pause = threading.Event()
        release = threading.Event()
        outcome = {}
        new_body = os.urandom(10 * KI)

        def writer():
            def gen():
                yield new_body[:100]
                pause.set()
                release.wait(10)
                yield new_body[100:]
            try:
                outcome["rev"] = self.store.put_stream(
                    "doc", 1, gen(), size=len(new_body),
                    expected_digest=digest(new_body),
                )
            except Exception as exc:  # noqa: BLE001 - asserted below
                outcome["exc"] = exc

        thread = threading.Thread(target=writer)
        thread.start()
        self.assertTrue(pause.wait(10))
        # Uncommitted input is invisible; other writes keep serving.
        self.assertEqual(self.store.read("doc"), (1, b"old-body"))
        other = Store(self.path)
        self.assertEqual(other.put("doc", b"interim"), 2)
        release.set()
        thread.join(10)
        # The paused stream's base is stale by the time it commits.
        self.assertIsInstance(outcome.get("exc"), StaleRepair)
        self.assertEqual(other.read("doc"), (2, b"interim"))


class OpenStreamTests(unittest.TestCase):
    def setUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.addCleanup(self._td.cleanup)
        self.path = Path(self._td.name) / "records.sqlite"
        self.store = Store(self.path)

    def test_missing_name_is_key_error(self):
        with self.assertRaises(KeyError):
            with self.store.open_stream("ghost"):
                pass

    def test_read_sizes_and_eof(self):
        body = os.urandom(100 * KI)
        self.store.put("doc", body)
        with self.store.open_stream("doc") as (rev, reader):
            self.assertEqual(rev, 1)
            for bad in (0, -1, 256 * KI + 1, 10**9, "8", None, True, 3.5):
                with self.assertRaises(ValueError, msg=repr(bad)):
                    reader.read(bad)
            got = b""
            while True:
                piece = reader.read(7 * KI)
                if not piece:
                    break
                self.assertLessEqual(len(piece), 7 * KI)
                got += piece
            self.assertEqual(got, body)
            self.assertEqual(reader.read(1), b"")
        # The reader is closed with the context.
        with self.assertRaises(ValueError):
            reader.read(1)

    def test_empty_body(self):
        self.store.put("empty", b"")
        with self.store.open_stream("empty") as (rev, reader):
            self.assertEqual(rev, 1)
            self.assertEqual(reader.read(1), b"")

    def test_open_reader_keeps_its_verified_revision_after_overwrite(self):
        body = os.urandom(300 * KI)
        self.store.put("doc", body)
        other = Store(self.path)
        with other.open_stream("doc") as (rev, reader):
            self.assertEqual(rev, 1)
            first = reader.read(KI)
            # Another connection replaces the record mid-read.
            self.assertEqual(self.store.put("doc", b"v2"), 2)
            got = first
            while True:
                piece = reader.read(64 * KI)
                if not piece:
                    break
                got += piece
            self.assertEqual(got, body)
        # Later readers see the new revision.
        self.assertEqual(other.read("doc"), (2, b"v2"))
        with other.open_stream("doc") as (rev2, reader2):
            self.assertEqual(rev2, 2)
            self.assertEqual(reader2.read(2), b"v2")

    def test_damaged_body_refused_at_entry_even_with_healthy_witness(self):
        body = os.urandom(300 * KI)
        self.store.put("doc", body)
        damaged = bytearray(body)
        damaged[-1] ^= 0xFF          # damage confined to the last chunk
        with self.store.writer() as db:
            db.execute("UPDATE records SET payload = ? WHERE name = ?",
                       (bytes(damaged), "doc"))
        with self.assertRaises(DamagedRecord):
            with self.store.open_stream("doc"):
                pass
        # The healthy witness repairs it; streaming then works.
        ticket = self.store.ticket("doc")
        self.assertIsNotNone(ticket)
        self.assertEqual(self.store.repair(ticket), (1, body))
        with self.store.open_stream("doc") as (rev, reader):
            self.assertEqual(rev, 1)
            got = b""
            while True:
                piece = reader.read(256 * KI)
                if not piece:
                    break
                got += piece
            self.assertEqual(got, body)

    def test_damaged_witness_does_not_affect_open_stream(self):
        body = os.urandom(100 * KI)
        self.store.put("doc", body)
        with self.store.writer() as db:
            db.execute("UPDATE witnesses SET payload = ? WHERE name = ?",
                       (b"!" * len(body), "doc"))
        with self.store.open_stream("doc") as (rev, reader):
            self.assertEqual(rev, 1)
            self.assertEqual(reader.read(len(body)), body)

    def test_corrupted_stored_digest_refused(self):
        self.store.put("doc", b"abcdef")
        with self.store.writer() as db:
            db.execute("UPDATE record_heads SET digest = ? WHERE name = ?",
                       (b"\x00" * 32, "doc"))
        with self.assertRaises(DamagedRecord):
            with self.store.open_stream("doc"):
                pass
        with self.store.writer() as db:
            db.execute("UPDATE record_heads SET digest = ? WHERE name = ?",
                       (b"\x00", "doc"))
        with self.assertRaises(DamagedRecord):
            with self.store.open_stream("doc"):
                pass

    def test_open_stream_works_on_a_standby(self):
        body = os.urandom(100 * KI)
        self.store.put("s", body)
        standby = Store(Path(self._td.name) / "standby.sqlite", standby=True)
        _cut, packet = self.store.make_delta()
        standby.apply_delta(packet)
        with standby.open_stream("s") as (rev, reader):
            self.assertEqual(rev, 1)
            self.assertEqual(reader.read(len(body)), body)

    @staticmethod
    def _make_legacy_library(path, name, body, revision=7, damage_tail=False):
        """Build a pre-sidecar library with raw SQL (records/witnesses only)."""
        db = sqlite3.connect(path)
        db.execute("CREATE TABLE records (name TEXT PRIMARY KEY, "
                   "revision INTEGER NOT NULL, payload BLOB NOT NULL, "
                   "digest BLOB NOT NULL)")
        db.execute("CREATE TABLE witnesses (name TEXT PRIMARY KEY, "
                   "revision INTEGER NOT NULL, payload BLOB NOT NULL)")
        stored = body[:-1] + bytes([body[-1] ^ 0xFF]) if damage_tail else body
        db.execute("INSERT INTO records VALUES (?, ?, ?, ?)",
                   (name, revision, stored, digest(body)))
        db.execute("INSERT INTO witnesses VALUES (?, ?, ?)",
                   (name, revision, body))
        db.commit()
        db.close()

    def test_legacy_library_streams_in_scope_body(self):
        path = Path(self._td.name) / "legacy.sqlite"
        body = os.urandom(200 * KI + 13)
        self._make_legacy_library(path, "old", body)
        store = Store(path)
        with store.open_stream("old") as (rev, reader):
            self.assertEqual(rev, 7)
            got = b""
            while True:
                piece = reader.read(32 * KI)
                if not piece:
                    break
                got += piece
        self.assertEqual(got, body)

    def test_legacy_library_tail_damage_refused_at_entry(self):
        path = Path(self._td.name) / "legacy.sqlite"
        body = os.urandom(200 * KI + 13)
        self._make_legacy_library(path, "old", body, damage_tail=True)
        store = Store(path)
        # The witness is healthy -- ticket/repair could fix this -- yet
        # open_stream refuses to hand out anything while entering.
        with self.assertRaises(DamagedRecord):
            with store.open_stream("old"):
                pass
        ticket = store.ticket("old")
        self.assertIsNotNone(ticket)
        self.assertEqual(store.repair(ticket), (7, body))
        with store.open_stream("old") as (rev, reader):
            self.assertEqual(rev, 7)
            self.assertEqual(reader.read(len(body)), body)


class StreamAcceptanceTests(unittest.TestCase):
    """Multi-process acceptance: paused devices, force-stops, RSS budgets."""

    def setUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.addCleanup(self._td.cleanup)
        self.root = Path(self._td.name)
        self.db = self.root / "lib" / "records.sqlite"
        self.db.parent.mkdir()
        self.store = Store(self.db)

    def _worker(self, *args):
        return subprocess.Popen(
            [sys.executable, "-B", str(WORKER), *map(str, args)],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        )

    def _wait_marker(self, marker, timeout=30):
        deadline = time.monotonic() + timeout
        while not marker.exists() and time.monotonic() < deadline:
            time.sleep(0.02)
        self.assertTrue(marker.exists(), f"worker never reached {marker.name}")

    @staticmethod
    def _drain(proc):
        if proc.stdout is not None:
            proc.stdout.close()
        if proc.stderr is not None:
            proc.stderr.close()

    @staticmethod
    def _stop(proc):
        if proc.poll() is None:
            proc.kill()
        return proc.wait()

    def test_paused_device_old_base_rejected_after_concurrent_writes(self):
        seed = "scenario-pause"
        size = 512 * KI
        v1 = b"version-one-body" * 100
        self.store.put("doc", v1)
        stream_digest = deterministic_digest(seed.encode(), size)
        pause = self.root / "pause.marker"
        release = self.root / "release.marker"
        result = self.root / "result.txt"
        worker = self._worker("paused-commit", self.db, "doc", 1, size,
                              stream_digest.hex(), seed, pause, release, result)
        try:
            self._wait_marker(pause)
            # Uncommitted input is invisible to readers.
            self.assertEqual(self.store.read("doc"), (1, v1))
            # Another process writes normally; every call returns fast.
            start = time.monotonic()
            self.assertEqual(self.store.put("doc", b"main-put"), 2)
            self.assertLess(time.monotonic() - start, 5.0)
            start = time.monotonic()
            self.assertEqual(
                self.store.patch("doc", 2, [(0, b"main", b"MAIN")]), 3)
            self.assertLess(time.monotonic() - start, 5.0)
            release.write_text("go")
            self._wait_marker(result)
            self.assertEqual(result.read_text(), "exc StaleRepair")
        finally:
            self._stop(worker)
            self._drain(worker)
        # The rejection committed nothing and left no staging debris.
        self.assertEqual(self.store.read("doc"), (3, b"MAIN-put"))
        self.assertEqual(staging_files(self.db.parent), [])
        # A retry on the fresh base commits as a full replacement.
        rev = self.store.put_stream(
            "doc", 3, deterministic_chunks(seed.encode(), size),
            size=size, expected_digest=stream_digest,
        )
        self.assertEqual(rev, 4)
        self.assertEqual(
            self.store.read("doc"),
            (4, b"".join(deterministic_chunks(seed.encode(), size))),
        )

    def test_force_stop_while_paused_reopens_on_confirmed_revisions(self):
        seed = "scenario-sigkill"
        size = 512 * KI
        v1 = b"confirmed-body" * 100
        self.store.put("doc", v1)
        stream_digest = deterministic_digest(seed.encode(), size)
        pause = self.root / "pause.marker"
        release = self.root / "release.marker"
        result = self.root / "result.txt"
        worker = self._worker("paused-commit", self.db, "doc", 1, size,
                              stream_digest.hex(), seed, pause, release, result)
        self._wait_marker(pause)
        worker.kill()
        self.assertEqual(worker.wait(timeout=15), -9)
        self._drain(worker)
        # Direct reopen: only the confirmed revision is visible.
        reopened = Store(self.db)
        self.assertEqual(reopened.read("doc"), (1, v1))
        self.assertEqual(reopened.put("doc", b"after-crash"), 2)
        self.assertEqual(Store(self.db).read("doc"), (2, b"after-crash"))

    def test_big_commit_and_streamed_read_across_processes(self):
        seed = "scenario-big"
        size = 64 * MI
        stream_digest = deterministic_digest(seed.encode(), size)

        # --- 64 MiB commit in a fresh process, force-stopped on confirmation.
        commit_result = self.root / "commit.result"
        worker = self._worker("commit-big", self.db, "big", size,
                              stream_digest.hex(), seed, commit_result)
        try:
            self._wait_marker(commit_result, timeout=180)
            parts = commit_result.read_text().split()
            self.assertEqual(parts[0], "ok", commit_result.read_text())
            self.assertEqual(parts[1], "1")
            self.assertLessEqual(int(parts[2]), RSS_BUDGET,
                                 f"commit RSS delta {parts[2]}")
            worker.kill()
            self.assertEqual(worker.wait(timeout=15), -9)
        finally:
            self._stop(worker)
            self._drain(worker)

        # --- A new process opens directly and takes the first chunk.
        first = self.root / "first.marker"
        release = self.root / "release.marker"
        read_result = self.root / "read.result"
        reader = self._worker("read-big", self.db, "big", 1,
                              stream_digest.hex(), first, release, read_result)
        try:
            self._wait_marker(first, timeout=180)
            # An ordinary put overwrites the name while the reader is paused.
            start = time.monotonic()
            self.assertEqual(self.store.put("big", b"replacement"), 2)
            self.assertLess(time.monotonic() - start, 5.0)
            release.write_text("go")
            # The pinned reader still finishes the old revision and verifies
            # it independently against the original digest.
            self._wait_marker(read_result, timeout=180)
            parts = read_result.read_text().split()
            self.assertEqual(parts[0], "ok", read_result.read_text())
            self.assertLessEqual(int(parts[1]), RSS_BUDGET,
                                 f"read RSS delta {parts[1]}")
            self.assertEqual(reader.wait(timeout=30), 0)
        finally:
            self._stop(reader)
            self._drain(reader)
        self.assertEqual(Store(self.db).read("big"), (2, b"replacement"))


if __name__ == "__main__":
    unittest.main(verbosity=2)
