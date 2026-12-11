"""Tests for pausable retained verification views and WAL reclamation.

Covers ``Store.open_stream(name, retained=True)`` validation and read
conventions, the shared per-revision copy, the 64 MiB retention budget and
``RetentionFull``, force-stop reaping, ``Store.checkpoint()``, and the
multi-process acceptance scenario (48/32 MiB readers under a 24 MiB RSS
budget, checkpoint latency and WAL size, and the 88 MiB directory budget
against a control library).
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

from store import (
    DamagedRecord,
    RetentionFull,
    StaleRepair,
    Store,
    digest,
)
from stream_worker import deterministic_chunks, deterministic_digest

KI = 1024
MI = 1024 * KI
CHUNK = 256 * KI
WORKER = Path(__file__).with_name("stream_worker.py")
RSS_BUDGET = 24 * MI
DISK_BUDGET = 88 * MI


def dir_total(path):
    """Logical length of regular files in ``path``, counted once per inode."""
    total = 0
    seen = set()
    for entry in Path(path).iterdir():
        if entry.is_file() and not entry.is_symlink():
            st = entry.stat()
            key = (st.st_dev, st.st_ino)
            if key not in seen:
                seen.add(key)
                total += st.st_size
    return total


def deleted_open_files(directory):
    """Sizes of unlinked-but-still-open regular files under ``directory``."""
    prefix = os.path.realpath(directory)
    total = 0
    seen = set()
    for pid in filter(str.isdigit, os.listdir("/proc")):
        fd_dir = f"/proc/{pid}/fd"
        try:
            fds = os.listdir(fd_dir)
        except OSError:
            continue
        for fd in fds:
            try:
                target = os.readlink(f"{fd_dir}/{fd}")
            except OSError:
                continue
            if target.startswith(prefix) and target.endswith(" (deleted)"):
                try:
                    st = os.stat(f"/proc/{pid}/fd/{fd}")
                except OSError:
                    continue
                key = (st.st_dev, st.st_ino)
                if key not in seen:
                    seen.add(key)
                    total += st.st_size
    return total


def det_body(seed, size):
    return b"".join(deterministic_chunks(seed, size))
from stream_worker import RssSampler, deterministic_chunks, deterministic_digest

KI = 1024
MI = 1024 * KI
CHUNK = 256 * KI
WORKER = Path(__file__).with_name("stream_worker.py")


def dir_total(path):
    """Logical length of regular files in ``path``, counted once per inode."""
    total = 0
    seen = set()
    for entry in Path(path).iterdir():
        if entry.is_file() and not entry.is_symlink():
            st = entry.stat()
            key = (st.st_dev, st.st_ino)
            if key not in seen:
                seen.add(key)
                total += st.st_size
    return total


def read_all(reader):
    got = bytearray()
    while True:
        piece = reader.read(CHUNK)
        if not piece:
            break
        got += piece
    return bytes(got)


class RetainedValidationTests(unittest.TestCase):
    def setUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.addCleanup(self._td.cleanup)
        self.path = Path(self._td.name) / "records.sqlite"
        self.store = Store(self.path)
        self.store.put("doc", b"abcdef")

    def test_name_validation(self):
        for bad in ("", "x" * 129, "é" * 65, None, 42, b"name"):
            with self.assertRaises(ValueError, msg=repr(bad)):
                with self.store.open_stream(bad, retained=True):
                    pass
        name = "é" * 64  # exactly 128 UTF-8 bytes
        self.store.put(name, b"ok")
        with self.store.open_stream(name, retained=True) as (rev, reader):
            self.assertEqual(rev, 1)
            self.assertEqual(reader.read(2), b"ok")

    def test_missing_name_is_key_error(self):
        with self.assertRaises(KeyError):
            with self.store.open_stream("ghost", retained=True):
                pass

    def test_non_writable_roles_rejected(self):
        standby = Store(Path(self._td.name) / "standby.sqlite", standby=True)
        with self.assertRaises(ValueError):
            with standby.open_stream("doc", retained=True):
                pass
        self.store.seal_source()
        with self.assertRaises(ValueError):
            with self.store.open_stream("doc", retained=True):
                pass

    def test_body_size_range(self):
        self.store.put("empty", b"")
        with self.assertRaises(ValueError):
            with self.store.open_stream("empty", retained=True):
                pass
        big = os.urandom(64 * MI + 1)
        self.store.put("toobig", big)
        with self.assertRaises(ValueError):
            with self.store.open_stream("toobig", retained=True):
                pass

    def test_at_most_four_views(self):
        contexts = [
            self.store.open_stream("doc", retained=True) for _ in range(4)
        ]
        readers = [ctx.__enter__() for ctx in contexts]
        try:
            with self.assertRaises(ValueError):
                with self.store.open_stream("doc", retained=True):
                    pass
        finally:
            for ctx in contexts:
                ctx.__exit__(None, None, None)
        # After releasing, a new view opens fine.
        with self.store.open_stream("doc", retained=True) as (rev, reader):
            self.assertEqual(reader.read(6), b"abcdef")

    def test_damaged_body_refused_at_entry(self):
        with self.store.writer() as db:
            db.execute("UPDATE records SET payload = ? WHERE name = ?", (b"XXXXXX", "doc"))
        with self.assertRaises(DamagedRecord):
            with self.store.open_stream("doc", retained=True):
                pass


class RetainedViewTests(unittest.TestCase):
    def setUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.addCleanup(self._td.cleanup)
        self.path = Path(self._td.name) / "records.sqlite"
        self.store = Store(self.path)

    def test_read_sizes_eof_and_closed_reader(self):
        body = os.urandom(100 * KI)
        self.store.put("doc", body)
        with self.store.open_stream("doc", retained=True) as (rev, reader):
            self.assertEqual(rev, 1)
            for bad in (0, -1, 256 * KI + 1, 10**9, "8", None, True, 3.5):
                with self.assertRaises(ValueError, msg=repr(bad)):
                    reader.read(bad)
            self.assertEqual(read_all(reader), body)
            self.assertEqual(reader.read(1), b"")
        with self.assertRaises(ValueError):
            reader.read(1)

    def test_view_survives_checkpoint(self):
        body = os.urandom(2 * MI)
        self.store.put("doc", body)
        keeper = self.store.connect()   # keep the WAL from vanishing on close
        self.addCleanup(keeper.close)
        try:
            for _ in range(4):
                self.store.put("misc", os.urandom(2 * MI))
            with self.store.open_stream("doc", retained=True) as (rev, reader):
                self.assertEqual(rev, 1)
                first = reader.read(100)
                # Reclaim the WAL while the view is paused; the view's
                # remaining bytes must not change.
                self.assertIsNone(self.store.checkpoint())
                self.assertEqual(first + read_all(reader), body)
        finally:
            keeper.close()

    def test_view_survives_overwrite_and_shares_one_copy(self):
        body1 = os.urandom(300 * KI)
        self.store.put("doc", body1)
        ctx1 = self.store.open_stream("doc", retained=True)
        ctx2 = self.store.open_stream("doc", retained=True)
        (rev1, r1), (rev2, r2) = ctx1.__enter__(), ctx2.__enter__()
        try:
            self.assertEqual((rev1, rev2), (1, 1))
            # Two views of one revision share a single on-disk copy.
            segments = [n for n in os.listdir(self._td.name) if ".retseg-" in n]
            self.assertEqual(len(segments), 1)
            first = r1.read(KI)
            self.store.put("doc", b"v2")
            self.assertEqual(first + read_all(r1), body1)
            self.assertEqual(read_all(r2), body1)
        finally:
            ctx1.__exit__(None, None, None)
            ctx2.__exit__(None, None, None)
        # Both views released: the shared copy is reclaimed.
        leftovers = [n for n in os.listdir(self._td.name) if ".retseg-" in n]
        self.assertEqual(leftovers, [])
        self.assertEqual(self.store.read("doc"), (2, b"v2"))

    def test_retention_full_leaves_everything_untouched(self):
        body = os.urandom(48 * MI)
        self.store.put("doc", body)
        ctx1 = self.store.open_stream("doc", retained=True)
        ctx2 = self.store.open_stream("doc", retained=True)
        (rev1, r1), (rev2, r2) = ctx1.__enter__(), ctx2.__enter__()
        try:
            self.store.put("doc", os.urandom(32 * MI))  # rev 2: 48 <= 64, fits
            ctx3 = self.store.open_stream("doc", retained=True)
            _, r3 = ctx3.__enter__()
            try:
                # 48 (rev1 unread) + 32 (rev2 unread) = 80 > 64: rejected.
                with self.assertRaises(RetentionFull):
                    self.store.put("doc", b"rejected")
                # Nothing moved: body, revision and witness are intact.
                self.assertEqual(self.store.read("doc")[0], 2)
                self.assertIsNone(self.store.ticket("doc"))
            finally:
                ctx3.__exit__(None, None, None)
        finally:
            ctx1.__exit__(None, None, None)
            ctx2.__exit__(None, None, None)

    def test_checkpoint_truncates_wal(self):
        self.store.put("doc", os.urandom(2 * MI))
        # Keep one connection open so the WAL accumulates instead of being
        # checkpointed away on the last close.
        keeper = self.store.connect()
        self.addCleanup(keeper.close)
        try:
            for i in range(8):
                self.store.put("doc", os.urandom(2 * MI))
            wal = Path(str(self.path) + "-wal")
            self.assertGreater(wal.stat().st_size, MI)
            self.assertIsNone(self.store.checkpoint())
            self.assertLessEqual(wal.stat().st_size, 256 * KI)
            self.assertEqual(self.store.read("doc")[0], 9)
        finally:
            keeper.close()

    def test_streamed_and_patched_bodies(self):
        # A put_stream body (zeroblob placeholder digest in the base row).
        body = os.urandom(3 * MI)
        chunks = [body[i:i + CHUNK] for i in range(0, len(body), CHUNK)]
        self.store.put_stream("doc", 0, chunks, size=len(body), expected_digest=digest(body))
        with self.store.open_stream("doc", retained=True) as (rev, reader):
            self.assertEqual(rev, 1)
            self.assertEqual(read_all(reader), body)
        # A patch-edited body (sidecar head carries the authoritative digest).
        edited = bytearray(body)
        edited[:8] = b"PATCHED!"
        self.store.patch("doc", 1, [(0, body[:8], b"PATCHED!")])
        with self.store.open_stream("doc", retained=True) as (rev, reader):
            self.assertEqual(rev, 2)
            self.assertEqual(read_all(reader), bytes(edited))

    def test_reading_the_current_revision_frees_budget(self):
        # The about-to-be-old revision is charged only for its still-unread
        # tail, not its whole body.
        b48a = os.urandom(48 * MI)
        b48b = os.urandom(48 * MI)
        self.store.put("doc", b48a)                      # rev 1
        self.store.put("doc", b48b)                      # rev 2 (rev 1 now old)
        ctx1 = self.store.open_stream("doc", retained=True)
        _, r1 = ctx1.__enter__()                         # view on old rev 1
        ctx2 = self.store.open_stream("doc", retained=True)
        _, r2 = ctx2.__enter__()                         # view on current rev 2
        try:
            # Old rev 1: read 16 MiB -> 32 MiB still retained.
            got = 0
            while got < 16 * MI:
                got += len(r1.read(CHUNK))
            # Current rev 2: read 32 MiB -> only its 16 MiB tail is charged.
            got = 0
            while got < 32 * MI:
                got += len(r2.read(CHUNK))
            # 32 (rev 1 unread) + 16 (rev 2 unread tail) = 48 <= 64: fits.
            self.store.put("doc", os.urandom(16 * MI))
            self.assertEqual(self.store.read("doc")[0], 3)
        finally:
            ctx1.__exit__(None, None, None)
            ctx2.__exit__(None, None, None)

    def test_put_stream_respects_the_budget(self):
        b48 = os.urandom(48 * MI)
        b32 = os.urandom(32 * MI)
        b16 = os.urandom(16 * MI)

        def chunks(body):
            return [body[i:i + CHUNK] for i in range(0, len(body), CHUNK)]

        self.store.put("doc", b48)
        ctx1 = self.store.open_stream("doc", retained=True)
        ctx1.__enter__()
        try:
            # Superseding the 48 MiB current revision costs 48 <= 64: fits.
            rev = self.store.put_stream("doc", 1, chunks(b32), size=len(b32),
                                        expected_digest=digest(b32))
            self.assertEqual(rev, 2)
            ctx2 = self.store.open_stream("doc", retained=True)
            ctx2.__enter__()
            try:
                # Now 48 (rev 1 unread) + 32 (rev 2 about to be old) = 80 > 64.
                with self.assertRaises(RetentionFull):
                    self.store.put_stream("doc", 2, chunks(b16), size=len(b16),
                                          expected_digest=digest(b16))
                self.assertEqual(self.store.read("doc"), (2, b32))
            finally:
                ctx2.__exit__(None, None, None)
        finally:
            ctx1.__exit__(None, None, None)
        # Once both views are released the same stream commits immediately.
        rev = self.store.put_stream("doc", 2, chunks(b16), size=len(b16),
                                    expected_digest=digest(b16))
        self.assertEqual(rev, 3)
        self.assertEqual(self.store.read("doc"), (3, b16))


class RetainedAcceptanceTests(unittest.TestCase):
    """The multi-process acceptance scenario: pausable retained readers, WAL
    reclamation, the retention budget, force-stop reaping, and the RSS and
    directory budgets against a control library."""

    def setUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.addCleanup(self._td.cleanup)
        self.root = Path(self._td.name)
        self.lib = self.root / "lib"
        self.lib.mkdir()
        self.db = self.lib / "records.sqlite"
        self.control_dir = self.root / "control"
        self.control_dir.mkdir()
        self.control_db = self.control_dir / "records.sqlite"
        self.store = Store(self.db)
        self.control = Store(self.control_db)
        self._procs = []
        self.addCleanup(self._stop_all)

    def _spawn(self, *args):
        proc = subprocess.Popen(
            [sys.executable, "-B", str(WORKER), *map(str, args)],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        )
        self._procs.append(proc)
        return proc

    def _stop_all(self):
        for proc in self._procs:
            if proc.poll() is None:
                proc.kill()
        for proc in self._procs:
            proc.wait()
            for stream in (proc.stdout, proc.stderr):
                if stream is not None:
                    stream.close()

    def _wait_file(self, path, timeout=300):
        deadline = time.monotonic() + timeout
        while not Path(path).exists() and time.monotonic() < deadline:
            time.sleep(0.02)
        self.assertTrue(Path(path).exists(), f"never saw {path}")

    def _cmd(self, ready, token, text):
        Path(ready + f".cmd.{token}").write_text(text)
        self._wait_file(ready + f".done.{token}")

    def _result(self, ready):
        self._wait_file(ready + ".result")
        parts = Path(ready + ".result").read_text().split()
        self.assertEqual(parts[0], "ok", Path(ready + ".result").read_text())
        return int(parts[1])

    def test_acceptance(self):
        b48 = det_body(b"doc-48", 48 * MI)
        b32 = det_body(b"doc-32", 32 * MI)
        b_new = det_body(b"doc-new", 16 * MI)
        d48, d32 = digest(b48).hex(), digest(b32).hex()
        self.store.put("doc", b48)                       # doc rev 1 (48 MiB)
        self.control.put("doc", b48)

        # Two independent readers open the same 48 MiB revision and pause.
        r1, r2, r3 = (str(self.root / f"r{i}.ready") for i in (1, 2, 3))
        self._spawn("view-driver", self.db, "doc", 1, r1, d48)
        self._spawn("view-driver", self.db, "doc", 1, r2, d48)
        self._wait_file(r1)
        self._wait_file(r2)

        # The writer can replace it with a 32 MiB body.
        self.store.put("doc", b32)                       # doc rev 2 (32 MiB)
        self.control.put("doc", b32)

        # A third reader opens the new revision; one of the first two reads
        # only the first 16 MiB.
        self._spawn("view-driver", self.db, "doc", 2, r3, d32)
        self._wait_file(r3)
        self._cmd(r2, "a", f"read {16 * MI}")

        # The next replacement must be refused: 48 + 32 unread old bytes.
        with self.assertRaises(RetentionFull):
            self.store.put("doc", b_new)
        self.assertEqual(self.store.read("doc")[0], 2)

        # While all three views are paused, overwrite another name 24 times
        # (256 KiB each), then reclaim the WAL.
        for i in range(24):
            body = det_body(b"misc-" + str(i).encode(), 256 * KI)
            self.store.put("misc", body)
            self.control.put("misc", body)
        start = time.monotonic()
        self.assertIsNone(self.store.checkpoint())
        elapsed = time.monotonic() - start
        self.assertLessEqual(elapsed, 3.0, f"checkpoint took {elapsed:.2f}s")
        self.control.checkpoint()
        wal = Path(str(self.db) + "-wal")
        # A fully reclaimed WAL may be truncated to a stub or removed outright.
        wal_size = wal.stat().st_size if wal.exists() else 0
        self.assertLessEqual(wal_size, 256 * KI)

        # The dedicated directory may exceed the control's by at most 88 MiB,
        # counting regular files once per inode plus unlinked-but-open ones.
        extra = dir_total(self.lib) - dir_total(self.control_dir)
        self.assertLessEqual(extra, DISK_BUDGET, f"directory is {extra} bytes over")
        self.assertEqual(deleted_open_files(self.lib), 0)

        # The reader that never read stayed inside its RSS budget, then is
        # force-stopped; the other two readers keep paused views.
        peak1 = int(Path(r1 + ".peak").read_text())
        self.assertLessEqual(peak1, RSS_BUDGET, f"reader1 RSS {peak1}")
        self._procs[0].kill()
        self.assertEqual(self._procs[0].wait(timeout=15), -9)

        # A delivery-bound edit is staged and paused in ready(): it still had
        # headroom at this point.
        task_v1 = det_body(b"task-v1", 1 * MI)
        self.store.put("task", task_v1)
        self.store.enable_delivery("task", ["qa-a", "qa-b"])
        self.store.ack_delivery("task", "qa-a", 1)
        self.store.ack_delivery("task", "qa-b", 1)
        after = det_body(b"task-edit", 4 * KI)
        paused, release = threading.Event(), threading.Event()
        outcome = {}

        def edit():
            try:
                outcome["rev"] = self.store.patch(
                    "task", 1, [(0, task_v1[:4 * KI], after)],
                    ready=lambda: (paused.set(), release.wait(60)),
                )
            except Exception as exc:  # noqa: BLE001 - asserted below
                outcome["exc"] = exc

        thread = threading.Thread(target=edit)
        thread.start()
        self.assertTrue(paused.wait(60))

        # Retrying the original replacement now succeeds, exactly using the
        # headroom freed by reaping the force-stopped reader.
        self.store.put("doc", b_new)                     # doc rev 3 (16 MiB)
        self.assertEqual(self.store.read("doc")[0], 3)

        # Releasing the edit must raise RetentionFull and produce no item.
        release.set()
        thread.join(60)
        self.assertIsInstance(outcome.get("exc"), RetentionFull)
        self.assertIsNone(self.store.next_delivery("task", "qa-a"))

        # The two paused readers still finish and verify their own revisions,
        # inside the RSS budget.
        self._cmd(r2, "b", "finish")
        self.assertLessEqual(self._result(r2), RSS_BUDGET, "reader2 RSS")
        self._cmd(r3, "c", "finish")
        self.assertLessEqual(self._result(r3), RSS_BUDGET, "reader3 RSS")

        # With the budget freed, resubmitting the edit succeeds and the
        # delivery side receives exactly the edit's body and nothing else.
        rev = self.store.patch("task", 1, [(0, task_v1[:4 * KI], after)])
        self.assertEqual(rev, 2)
        expected_task = after + task_v1[4 * KI:]
        item_rev, item_body = self.store.next_delivery("task", "qa-a")
        self.assertEqual(item_rev, 2)
        self.assertEqual(item_body, expected_task)
        self.store.ack_delivery("task", "qa-a", 2)
        self.assertIsNone(self.store.next_delivery("task", "qa-a"))
        self.assertEqual(self.store.read("task"), (2, expected_task))


if __name__ == "__main__":
    unittest.main(verbosity=2)
