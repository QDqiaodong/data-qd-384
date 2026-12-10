"""Tests for byte-level ``Store.patch`` editing.

Covers edit validation, disjoint-range merging, range-conflict and stale
base rejection, the staged ``ready()`` publish window, SIGKILL crash
semantics, the library-directory growth budget, and repair of damaged
edited bytes through the existing ticket/repair entry points.
"""

import os
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from contextlib import closing
from pathlib import Path

from store import DamagedRecord, StaleRepair, Store, digest


KI = 1024
BLOCK = 4 * KI


def dir_total(path):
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


class PatchValidationTests(unittest.TestCase):
    def setUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.addCleanup(self._td.cleanup)
        self.path = Path(self._td.name) / "records.sqlite"
        self.store = Store(self.path)
        self.store.put("doc", b"abcdefgh" * 16)

    def test_validation_failures_leave_everything_untouched(self):
        rev_before, payload_before = self.store.read("doc")
        bad_edits = [
            "not-a-sequence",
            [],
            [(0, b"a")],
            [(0, b"a", b"bc")],
            [(0, b"", b"")],
            [(0, "a", b"b")],
            [(-1, b"a", b"b")],
            [(0, b"ab", b"cd"), (1, b"x", b"y")],          # overlap
            [(1000, b"ab", b"cd")],                          # beyond body
            [((i * 3), b"aa", b"bb") for i in range(17)],   # too many
        ]
        for edits in bad_edits:
            with self.assertRaises(ValueError):
                self.store.patch("doc", rev_before, edits)
        # Total edited length above 64 KiB (16 edits of 4097 bytes).
        big = [(i * 4097, b"x" * 4097, b"y" * 4097) for i in range(16)]
        with self.assertRaises(ValueError):
            self.store.patch("doc", rev_before, big)
        with self.assertRaises(ValueError):
            self.store.patch("doc", 0, [(0, b"a", b"b")])
        with self.assertRaises(ValueError):
            self.store.patch("doc", True, [(0, b"a", b"b")])
        with self.assertRaises(ValueError):
            self.store.patch("doc", rev_before, [(0, b"a", b"b")], ready=42)
        self.assertEqual(self.store.read("doc"), (rev_before, payload_before))

    def test_single_edit_can_span_the_full_64_kib_limit(self):
        body = os.urandom(70 * KI)
        self.store.put("wide", body)
        limit = 64 * KI
        new_rev = self.store.patch(
            "wide", 1, [(0, body[:limit], b"\x7f" * limit)]
        )
        self.assertEqual(new_rev, 2)
        _, payload = self.store.read("wide")
        self.assertEqual(payload[:limit], b"\x7f" * limit)
        self.assertEqual(payload[limit:], body[limit:])
        # One byte beyond the total cap is rejected.
        with self.assertRaises(ValueError):
            self.store.patch(
                "wide", 2, [(0, b"\x7f" * limit, b"\x1e" * limit),
                            (limit, body[limit:limit + 1], b"\x00")]
            )
        # The packed sheet survives its own encode/decode round trip.
        edits = [(10, b"ab", b"cd"), (0, body[0:3], b"XYZ")]
        packed = Store._pack_edits(edits)
        self.assertEqual(Store._unpack_edits(packed), [(10, b"ab", b"cd"), (0, body[0:3], b"XYZ")])
        with self.assertRaises(DamagedRecord):
            Store._unpack_edits(packed[:-2])

    def test_missing_name_is_key_error(self):
        with self.assertRaises(KeyError):
            self.store.patch("ghost", 1, [(0, b"a", b"b")])

    def test_non_writable_library_rejects_patches(self):
        standby_path = Path(self._td.name) / "standby.sqlite"
        standby = Store(standby_path, standby=True)
        with self.assertRaises(ValueError):
            standby.patch("doc", 1, [(0, b"a", b"b")])
        self.store.seal_source()
        with self.assertRaises(ValueError):
            self.store.patch("doc", 1, [(0, b"a", b"b")])

    def test_stale_base_revisions(self):
        self.store.patch("doc", 1, [(0, b"ab", b"XY")])  # rev 2, touched [0, 2)
        with self.assertRaises(StaleRepair):
            self.store.patch("doc", 99, [(2, b"c", b"Z")])       # future base
        # Byte 1 was touched by revision 2: overlapping old sheet is stale
        # even though its before value matches the current byte.
        with self.assertRaises(StaleRepair):
            self.store.patch("doc", 1, [(1, b"Y", b"Z")])
        # An adjacent range (offset 2) merges; so does a disjoint one.
        adjacent_rev = self.store.patch("doc", 1, [(2, b"c", b"Z")])
        self.assertEqual(adjacent_rev, 3)
        new_rev = self.store.patch("doc", 1, [(4, b"e", b"Q")])
        self.assertEqual(new_rev, 4)
        rev, payload = self.store.read("doc")
        self.assertEqual(payload[:6], b"XYZdQf")

    def test_thirty_two_revision_window(self):
        # Distinct blocks so every single-byte patch genuinely changes the body.
        body = b"".join(bytes([(v * 257 + 3) & 0xFF]) * BLOCK for v in range(40))
        self.store.put("win", body)
        # 33 patches on disjoint blocks; bases always current.
        for i in range(33):
            off = i * BLOCK
            self.store.patch("win", i + 1, [(off, body[off:off + 1], b"\x01")])
        rev, _ = self.store.read("win")
        self.assertEqual(rev, 34)
        # base 2 lags by exactly 32 revisions: allowed (disjoint block 33).
        off = 33 * BLOCK
        self.store.patch("win", 2, [(off, body[off:off + 1], b"\x02")])
        # base 1 now lags by 33 revisions: refused.
        with self.assertRaises(StaleRepair):
            self.store.patch("win", 1, [(off + 1, body[off + 1:off + 2], b"\x03")])

    def test_full_put_resets_baseline_and_same_value_put_still_rejects_old_sheet(self):
        body = b"0123456789" * 8
        self.store.put("r", body)
        self.store.patch("r", 1, [(0, body[0:2], b"AA")])  # rev 2
        # A same-value full replacement still counts as a full put.
        rev2, current = self.store.read("r")
        rev3 = self.store.put("r", current)
        self.assertEqual(rev3, 3)
        with self.assertRaises(StaleRepair):
            self.store.patch("r", 1, [(4, body[4:5], b"Z")])
        # The current revision remains the only fresh baseline.
        self.store.patch("r", 3, [(4, current[4:5], b"Z")])
        self.assertEqual(self.store.read("r")[0], 4)

    def test_legacy_record_without_patch_state_edits_from_current_revision(self):
        # Simulate a library predating patch support: drop every patch/head
        # row while keeping the original record and witness.
        with self.store.writer() as db:
            db.execute("DELETE FROM patch_state")
            db.execute("DELETE FROM patch_history")
            db.execute("DELETE FROM patch_pending")
            db.execute("DELETE FROM record_heads")
            db.execute("DELETE FROM witness_heads")
        reopened = Store(self.path)
        rev, payload = reopened.read("doc")
        # Give the record a second revision so a positive legacy base exists.
        reopened.put("doc", payload)
        base_rev, _ = reopened.read("doc")
        new_rev = reopened.patch("doc", base_rev, [(0, payload[0:2], b"QQ")])
        self.assertEqual(new_rev, base_rev + 1)
        self.assertEqual(reopened.read("doc")[1][:2], b"QQ")
        # Drop the patch bookkeeping again: the surviving base is now below
        # the floor even though it is a positive revision number.
        with reopened.writer() as db:
            db.execute("DELETE FROM patch_state")
        with self.assertRaises(StaleRepair):
            reopened.patch("doc", 1, [(4, payload[4:5], b"Z")])

    def test_damaged_body_or_witness_blocks_publish_without_changes(self):
        rev, payload = self.store.read("doc")
        with self.store.writer() as db:
            db.execute("UPDATE records SET payload = ? WHERE name = ?", (b"?" * len(payload), "doc"))
        with self.assertRaises(DamagedRecord):
            self.store.patch("doc", rev, [(0, b"??", b"ZZ")])
        # Restore the body, then corrupt only the witness.
        with self.store.writer() as db:
            db.execute("UPDATE records SET payload = ? WHERE name = ?", (payload, "doc"))
            db.execute("UPDATE witnesses SET payload = ? WHERE name = ?", (b"!" * len(payload), "doc"))
        with self.assertRaises(DamagedRecord):
            self.store.patch("doc", rev, [(0, payload[0:2], b"ZZ")])
        self.assertEqual(self.store.read("doc"), (rev, payload))

    def test_ready_runs_once_while_readers_keep_old_revision_and_exception_propagates(self):
        rev, payload = self.store.read("doc")
        entered = threading.Event()
        release = threading.Event()
        observed = {}

        def reader():
            other = Store(self.path)
            entered.wait(10)
            observed["during"] = other.read("doc")
            release.set()

        reader_thread = threading.Thread(target=reader)

        def ready():
            entered.set()
            release.wait(10)

        reader_thread.start()
        new_rev = self.store.patch("doc", rev, [(0, payload[0:2], b"PP")], ready=ready)
        reader_thread.join(10)
        self.assertEqual(new_rev, rev + 1)
        self.assertEqual(observed["during"], (rev, payload))

        class Boom(Exception):
            pass

        with self.assertRaises(Boom):
            self.store.patch(
                "doc", new_rev, [(2, payload[2:3], b"K")],
                ready=lambda: (_ for _ in ()).throw(Boom()),
            )
        # The failed callback published nothing.
        self.assertEqual(self.store.read("doc")[0], new_rev)


    def test_same_value_put_during_callback_supersedes_old_sheet(self):
        body = b"".join(bytes([v]) * 8 for v in range(16))
        self.store.put("r", body)
        other = Store(self.path)
        paused = threading.Event()
        release = threading.Event()
        outcome = {}

        def first():
            def ready():
                paused.set()
                release.wait(10)
            try:
                # A disjoint range so that, without the put, it would merge.
                self.store.patch(
                    "r", 1, [(0, body[0:2], b"QQ")], ready=ready
                )
            except Exception as exc:  # noqa: BLE001 - asserted below
                outcome["exc"] = exc

        thread = threading.Thread(target=first)
        thread.start()
        self.assertTrue(paused.wait(10))
        # A full replacement with byte-identical content still moves the
        # floor and discards the pre-put edit history.
        same_rev = other.put("r", body)
        self.assertEqual(same_rev, 2)
        release.set()
        thread.join(10)
        self.assertIsInstance(outcome.get("exc"), StaleRepair)
        self.assertEqual(other.read("r"), (2, body))
        # The old base 1 is now below the floor; base 2 patches normally.
        with self.assertRaises(StaleRepair):
            other.patch("r", 1, [(4, body[4:5], b"Z")])
        self.assertEqual(other.patch("r", 2, [(4, body[4:5], b"Z")]), 3)

    def test_damaged_witness_while_body_healthy_never_publishes(self):
        rev, payload = self.store.read("doc")
        paused = threading.Event()
        release = threading.Event()
        other = Store(self.path)
        outcome = {}

        def first():
            def ready():
                paused.set()
                release.wait(10)
            try:
                self.store.patch(
                    "doc", rev, [(0, payload[0:2], b"ZZ")], ready=ready
                )
            except Exception as exc:  # noqa: BLE001 - asserted below
                outcome["exc"] = exc

        thread = threading.Thread(target=first)
        thread.start()
        self.assertTrue(paused.wait(10))
        # Stage succeeds against the healthy body; now break the witness
        # before publish.  Re-judging must refuse without a revision change.
        with other.writer() as db:
            db.execute(
                "UPDATE witnesses SET payload = ? WHERE name = ?",
                (b"!" * len(payload), "doc"),
            )
        release.set()
        thread.join(10)
        self.assertIsInstance(outcome.get("exc"), DamagedRecord)
        self.assertEqual(other.read("doc"), (rev, payload))
        # A disjoint patch attempted directly is likewise refused.
        with self.assertRaises(DamagedRecord):
            other.patch("doc", rev, [(4, payload[4:5], b"K")])


class PatchMergeTests(unittest.TestCase):
    def setUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.addCleanup(self._td.cleanup)
        self.path = Path(self._td.name) / "records.sqlite"
        self.store = Store(self.path)
        self.body = bytes((i * 131 + 17) & 0xFF for i in range(64 * KI))
        self.store.put("doc", self.body)

    def test_adjacent_and_disjoint_edits_merge_and_witness_repairs(self):
        r1 = self.store.patch("doc", 1, [(0, self.body[0:BLOCK], b"\xAA" * BLOCK)])
        r2 = self.store.patch("doc", 1, [(BLOCK, self.body[BLOCK:2 * BLOCK], b"\xBB" * BLOCK)])
        self.assertEqual((r1, r2), (2, 3))
        rev, payload = self.store.read("doc")
        self.assertEqual(payload[:BLOCK], b"\xAA" * BLOCK)
        self.assertEqual(payload[BLOCK:2 * BLOCK], b"\xBB" * BLOCK)
        self.assertEqual(payload[2 * BLOCK:], self.body[2 * BLOCK:])

        # Damage a byte inside an edited range; ticket/repair must restore
        # the merged body without moving the revision.
        damaged = bytearray(payload)
        damaged[10] ^= 0xFF
        with self.store.writer() as db:
            db.execute(
                "UPDATE records SET payload = ? WHERE name = ?", (bytes(damaged), "doc")
            )
        ticket = self.store.ticket("doc")
        self.assertIsNotNone(ticket)
        self.assertEqual(ticket.revision, rev)
        fixed_rev, fixed = self.store.repair(ticket)
        self.assertEqual((fixed_rev, fixed), (rev, payload))
        self.assertIsNone(self.store.ticket("doc"))
        # A further patch builds on the repaired revision.
        next_rev = self.store.patch("doc", rev, [(10 * KI, payload[10 * KI:10 * KI + 1], b"Z")])
        self.assertEqual(next_rev, rev + 1)

    def test_touch_and_revert_during_callback_still_conflicts(self):
        paused = threading.Event()
        release = threading.Event()
        other = Store(self.path)
        outcome = {}

        def first():
            def ready():
                paused.set()
                release.wait(10)
            try:
                outcome["rev"] = self.store.patch(
                    "doc", 1, [(0, self.body[0:BLOCK], b"\xCC" * BLOCK)], ready=ready
                )
            except Exception as exc:  # noqa: BLE001 - asserted below
                outcome["exc"] = exc

        thread = threading.Thread(target=first)
        thread.start()
        self.assertTrue(paused.wait(10))
        # Another proofreader edits the same range, then changes it back.
        other.patch("doc", 1, [(0, self.body[0:BLOCK], b"\xDD" * BLOCK)])
        other.patch("doc", 2, [(0, b"\xDD" * BLOCK, b"\xEE" * BLOCK)])
        other.patch("doc", 3, [(0, b"\xEE" * BLOCK, self.body[0:BLOCK])])
        rev_before, _ = other.read("doc")
        release.set()
        thread.join(10)
        self.assertIsInstance(outcome.get("exc"), StaleRepair)
        # The rejection changed neither body nor revision.
        self.assertEqual(other.read("doc")[0], rev_before)

    def test_disjoint_edit_completes_while_callback_is_paused(self):
        paused = threading.Event()
        release = threading.Event()
        other = Store(self.path)
        timing = {}

        def first():
            def ready():
                paused.set()
                release.wait(10)
            self.store.patch(
                "doc", 1, [(0, self.body[0:BLOCK], b"\xAA" * BLOCK)], ready=ready
            )

        thread = threading.Thread(target=first)
        thread.start()
        self.assertTrue(paused.wait(10))
        start = time.monotonic()
        rev_two = other.patch(
            "doc", 1, [(BLOCK, self.body[BLOCK:2 * BLOCK], b"\xBB" * BLOCK)]
        )
        timing["elapsed"] = time.monotonic() - start
        release.set()
        thread.join(10)
        self.assertLess(timing["elapsed"], 2.0)
        self.assertEqual(rev_two, 2)
        rev, payload = Store(self.path).read("doc")
        self.assertEqual(rev, 3)
        self.assertEqual(payload[:BLOCK], b"\xAA" * BLOCK)
        self.assertEqual(payload[BLOCK:2 * BLOCK], b"\xBB" * BLOCK)


class PatchCrashAcceptanceTests(unittest.TestCase):
    """The full two-proofreader, force-stop acceptance scenario on 16 MiB."""

    def setUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.addCleanup(self._td.cleanup)
        self.root = Path(self._td.name)
        self.db = self.root / "lib" / "records.sqlite"
        self.db.parent.mkdir()
        self.body = os.urandom(16 * 1024 * KI)
        self.store = Store(self.db)
        self.store.put("big", self.body)

    def test_disk_growth_stays_under_budget_after_every_edit(self):
        # The read transaction is held from before the first edit, mirroring
        # the acceptance condition that keeps the earliest WAL frames live.
        reader = self.store.connect()
        self.addCleanup(reader.close)
        reader.execute("BEGIN")
        reader.execute(
            "SELECT length(payload) FROM records WHERE name='big'"
        ).fetchone()
        baseline = dir_total(self.db.parent)

        def growth():
            return dir_total(self.db.parent) - baseline

        marker = {}

        def ready():
            marker["paused"] = True
            marker["release"].wait(10)

        marker["release"] = threading.Event()
        thread = threading.Thread(target=lambda: self.store.patch(
            "big", 1, [(0, self.body[:BLOCK], b"\xAA" * BLOCK)], ready=ready
        ))
        thread.start()
        self.assertTrue(self._wait_for(marker, "paused"))
        self.assertLessEqual(growth(), 2 * 1024 * KI)
        marker["release"].set()
        thread.join(10)

        current_rev = 2
        for block in range(1, 10):
            offset = block * BLOCK
            current_rev = self.store.patch(
                "big", current_rev,
                [(offset, self.body[offset:offset + BLOCK],
                  bytes([0x30 + block]) * BLOCK)],
            )
            # Checked after every single edit returns, not just at the end.
            self.assertLessEqual(
                growth(), 2 * 1024 * KI,
                f"growth exceeded the budget after block {block}: {growth()}",
            )
        rev, payload = Store(self.db).read("big")
        self.assertEqual(rev, 11)
        self.assertEqual(payload[:BLOCK], b"\xAA" * BLOCK)
        self.assertEqual(payload[9 * BLOCK:10 * BLOCK], bytes([0x39]) * BLOCK)
        reader.rollback()

    @staticmethod
    def _wait_for(marker, key, timeout=10):
        deadline = time.monotonic() + timeout
        while key not in marker and time.monotonic() < deadline:
            time.sleep(0.01)
        return key in marker

    def _worker(self, *args):
        return subprocess.Popen(
            [sys.executable, "-B", __file__, *map(str, args)],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        )

    def _wait_marker(self, marker, timeout=30):
        deadline = time.monotonic() + timeout
        while not marker.exists() and time.monotonic() < deadline:
            time.sleep(0.02)
        self.assertTrue(marker.exists(), "worker never reached its marker")

    def test_force_stop_acceptance_and_disk_budget(self):
        # A read transaction open since before any edit pins the first WAL
        # snapshot for the whole scenario.
        reader = self.store.connect()
        self.addCleanup(reader.close)
        reader.execute("BEGIN")
        self.assertEqual(
            reader.execute("SELECT length(payload) FROM records WHERE name='big'").fetchone()[0],
            len(self.body),
        )

        baseline = dir_total(self.db.parent)

        def growth():
            return dir_total(self.db.parent) - baseline

        # --- First proofreader pauses inside ready() ----------------------
        marker1 = self.root / "pause1.marker"
        worker1 = self._worker("patch-pause", self.db, marker1, 0)
        try:
            self._wait_marker(marker1)
            self.assertLessEqual(growth(), 2 * 1024 * KI, "growth while paused in ready()")

            # Second proofreader edits the adjacent 4 KiB block and must
            # return promptly while the first is still paused.
            other = Store(self.db)
            start = time.monotonic()
            rev_two = other.patch(
                "big", 1,
                [(BLOCK, self.body[BLOCK:2 * BLOCK], b"\xBB" * BLOCK)],
            )
            self.assertLess(time.monotonic() - start, 2.0)
            self.assertEqual(rev_two, 2)
            self.assertLessEqual(growth(), 2 * 1024 * KI, "growth after second edit")

            # Force-stop the paused first proofreader.
            worker1.kill()
            self.assertEqual(worker1.wait(timeout=15), -9)
        finally:
            if worker1.poll() is None:
                worker1.kill()
                worker1.wait()
            self._drain(worker1)

        # Before the first reopen: only the second edit exists on disk.
        self.assertLessEqual(growth(), 2 * 1024 * KI, "growth after first force-stop")
        reopened = Store(self.db)
        rev, payload = reopened.read("big")
        self.assertEqual(rev, 2)
        self.assertEqual(payload[:BLOCK], self.body[:BLOCK])
        self.assertEqual(payload[BLOCK:2 * BLOCK], b"\xBB" * BLOCK)

        # Re-submitting the first edit merges both changes.
        rev_three = reopened.patch(
            "big", 1, [(0, self.body[0:BLOCK], b"\xAA" * BLOCK)]
        )
        self.assertEqual(rev_three, 3)
        self.assertLessEqual(growth(), 2 * 1024 * KI, "growth after merged re-submit")

        # --- Eight more disjoint 4 KiB edits in a child, killed right
        # after the last one returns --------------------------------------
        marker2 = self.root / "seq.marker"
        worker2 = self._worker("patch-seq", self.db, marker2)
        try:
            self._wait_marker(marker2)
            # The child sleeps after the final successful return; kill it.
            worker2.kill()
            self.assertEqual(worker2.wait(timeout=15), -9)
        finally:
            if worker2.poll() is None:
                worker2.kill()
                worker2.wait()
            self._drain(worker2)

        self.assertLessEqual(growth(), 2 * 1024 * KI, "growth after second force-stop")
        final_store = Store(self.db)
        final_rev, final_payload = final_store.read("big")
        self.assertEqual(final_rev, 11)
        self.assertEqual(final_payload[:BLOCK], b"\xAA" * BLOCK)
        self.assertEqual(final_payload[BLOCK:2 * BLOCK], b"\xBB" * BLOCK)
        for block in range(2, 10):
            start_off = block * BLOCK
            self.assertEqual(
                final_payload[start_off:start_off + BLOCK],
                bytes([0x10 + block]) * BLOCK,
                f"block {block} missing",
            )
        self.assertEqual(final_payload[10 * BLOCK:], self.body[10 * BLOCK:])

        # Damage one byte inside an already edited range; the original
        # ticket/repair entry points restore the merged bytes, same revision.
        # The damage itself is a single corrupted page (incremental BLOB
        # write), exactly the failure mode repair must be able to reverse
        # without rewriting the 16 MiB body.
        with final_store.writer() as db:
            rowid = db.execute(
                "SELECT rowid FROM records WHERE name = 'big'"
            ).fetchone()[0]
            blob = db.blobopen("records", "payload", rowid)
            blob.seek(BLOCK + 7)
            current = blob[BLOCK + 7:BLOCK + 8]
            blob.seek(BLOCK + 7)
            blob.write(bytes([current[0] ^ 0x01]))
            blob.close()
        ticket = final_store.ticket("big")
        self.assertEqual(ticket.revision, 11)
        fixed_rev, fixed = final_store.repair(ticket)
        self.assertEqual(fixed_rev, 11)
        self.assertEqual(fixed, final_payload)
        self.assertIsNone(final_store.ticket("big"))
        self.assertLessEqual(growth(), 2 * 1024 * KI, "growth after repair")

    @staticmethod
    def _drain(proc):
        if proc.stdout is not None:
            proc.stdout.close()
        if proc.stderr is not None:
            proc.stderr.close()


def _worker_pause(db_path, marker, block_index):
    block_index = int(block_index)
    offset = block_index * BLOCK
    store = Store(db_path)
    _rev, body = store.read("big")

    def ready():
        Path(marker).write_text("paused")
        while True:
            time.sleep(3600)

    store.patch(
        "big", 1,
        [(offset, body[offset:offset + BLOCK], b"\xAA" * BLOCK)],
        ready=ready,
    )


def _worker_seq(db_path, marker):
    store = Store(db_path)
    rev, body = store.read("big")
    assert rev == 3, f"expected revision 3 before the eight edits, got {rev}"
    for block in range(2, 10):
        offset = block * BLOCK
        rev = store.patch(
            "big", rev,
            [(offset, body[offset:offset + BLOCK], bytes([0x10 + block]) * BLOCK)],
        )
    assert rev == 11
    Path(marker).write_text("done")
    while True:
        time.sleep(3600)


if __name__ == "__main__":
    if len(sys.argv) >= 2 and sys.argv[1] == "patch-pause":
        _worker_pause(*sys.argv[2:5])
    elif len(sys.argv) == 4 and sys.argv[1] == "patch-seq":
        _worker_seq(sys.argv[2], sys.argv[3])
    else:
        unittest.main(verbosity=2)
