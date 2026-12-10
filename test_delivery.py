"""Tests for the two-party delivery queue.

Covers enable/next/ack validation, independent in-order pickup of every
confirmed revision, item production by put/patch/put_stream, the
16-pending-revision capacity gate (DeliveryFull), delivery payload size
limits, repair not producing items, damaged-payload rejection, SIGKILL
durability of writes and confirmations, and the two acceptance scenarios
with their library-directory growth budgets.
"""

import hashlib
import os
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path

from store import DamagedRecord, DeliveryFull, StaleRepair, Store, digest

KI = 1024
MI = 1024 * KI
BLOCK = 4 * KI
BUDGET = 4 * MI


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


def block_fill(block):
    """Deterministic incompressible 4 KiB edit payload for ``block``."""
    return hashlib.sha256(b"delivery-accept" + block.to_bytes(4, "big")).digest() * (BLOCK // 32)


class DeliveryTestCase(unittest.TestCase):
    """Base class with a spin-proof equality check for large payloads.

    ``assertEqual`` on tuples carrying megabyte bodies renders its failure
    diff through pprint/difflib, which is quadratic on huge strings; compare
    revisions and payloads separately instead.
    """

    def assertRevPayload(self, actual, expected):
        self.assertIsNotNone(actual)
        actual_rev, actual_payload = actual
        expected_rev, expected_payload = expected
        self.assertEqual(actual_rev, expected_rev)
        self.assertTrue(
            actual_payload == expected_payload,
            f"payload mismatch at revision {expected_rev}",
        )


class EnableDeliveryValidationTests(unittest.TestCase):
    def setUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.addCleanup(self._td.cleanup)
        self.path = Path(self._td.name) / "records.sqlite"
        self.store = Store(self.path)
        self.store.put("doc", b"payload")

    def test_name_validation(self):
        for bad in ("", "x" * 129, "é" * 65, None, 42, b"doc"):
            with self.assertRaises(ValueError, msg=repr(bad)):
                self.store.enable_delivery(bad, ["a", "b"])
        # A 128-byte UTF-8 name is the largest legal one.
        name = "é" * 64
        self.assertEqual(len(name.encode("utf-8")), 128)
        self.store.put(name, b"x")
        self.assertIsNone(self.store.enable_delivery(name, ["a", "b"]))

    def test_consumers_validation(self):
        for bad in ("ab", b"ab", 42, None, ["only"], ["a", "a"], ["a", "b", "c"],
                    ["", "b"], ["a", "é"], ["x" * 33, "b"], ["a", 42],
                    [None, "b"], [b"a", "b"], [["a"], "b"]):
            with self.assertRaises(ValueError, msg=repr(bad)):
                self.store.enable_delivery("doc", bad)
        # 32-byte ASCII consumer names are the largest legal ones.
        self.assertIsNone(self.store.enable_delivery("doc", ["x" * 32, "y" * 32]))

    def test_missing_name_is_key_error(self):
        with self.assertRaises(KeyError):
            self.store.enable_delivery("ghost", ["a", "b"])

    def test_damaged_payload_is_damaged_record(self):
        with self.store.writer() as db:
            db.execute(
                "UPDATE records SET payload = ? WHERE name = ?", (b"XXXXXXX", "doc")
            )
        with self.assertRaises(DamagedRecord):
            self.store.enable_delivery("doc", ["a", "b"])

    def test_payload_size_limits(self):
        self.store.put("empty", b"")
        with self.assertRaises(ValueError):
            self.store.enable_delivery("empty", ["a", "b"])
        self.store.put("toobig", os.urandom(8 * MI + 1))
        with self.assertRaises(ValueError):
            self.store.enable_delivery("toobig", ["a", "b"])
        exact = os.urandom(8 * MI)
        self.store.put("exact", exact)
        self.assertIsNone(self.store.enable_delivery("exact", ["a", "b"]))

    def test_non_writable_roles_rejected(self):
        standby = Store(Path(self._td.name) / "standby.sqlite", standby=True)
        with self.assertRaises(ValueError):
            standby.enable_delivery("doc", ["a", "b"])
        self.store.seal_source()
        with self.assertRaises(ValueError):
            self.store.enable_delivery("doc", ["a", "b"])

    def test_one_name_per_library_and_binding_retries(self):
        self.store.put("other", b"other")
        self.assertIsNone(self.store.enable_delivery("doc", ["alice", "bob"]))
        # Same name and the same two parties (either order): a no-op.
        self.assertIsNone(self.store.enable_delivery("doc", ["alice", "bob"]))
        self.assertIsNone(self.store.enable_delivery("doc", ["bob", "alice"]))
        # A second name or a changed party is a binding conflict.
        with self.assertRaises(ValueError):
            self.store.enable_delivery("other", ["alice", "bob"])
        with self.assertRaises(ValueError):
            self.store.enable_delivery("doc", ["alice", "carol"])

    def test_retry_does_not_reset_progress(self):
        self.store.enable_delivery("doc", ["alice", "bob"])
        self.store.put("doc", b"v2")
        self.store.ack_delivery("doc", "alice", 1)
        self.assertIsNone(self.store.enable_delivery("doc", ["alice", "bob"]))
        # alice keeps her progress; bob is untouched.
        self.assertEqual(self.store.next_delivery("doc", "alice"), (2, b"v2"))
        self.assertEqual(self.store.next_delivery("doc", "bob"), (1, b"payload"))


class DeliveryQueueTests(DeliveryTestCase):
    def setUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.addCleanup(self._td.cleanup)
        self.path = Path(self._td.name) / "records.sqlite"
        self.store = Store(self.path)
        self.store.put("doc", b"v1")
        self.store.enable_delivery("doc", ["alice", "bob"])

    def test_initial_item_and_independent_progress(self):
        self.assertEqual(self.store.next_delivery("doc", "alice"), (1, b"v1"))
        self.assertEqual(self.store.next_delivery("doc", "bob"), (1, b"v1"))
        self.assertIsNone(self.store.ack_delivery("doc", "alice", 1))
        self.assertIsNone(self.store.next_delivery("doc", "alice"))
        # One party's confirmation never moves the other party.
        self.assertEqual(self.store.next_delivery("doc", "bob"), (1, b"v1"))

    def test_repeated_pickup_returns_same_item_after_later_commits(self):
        self.store.put("doc", b"v2")
        self.store.put("doc", b"v3")
        for _ in range(2):
            self.assertEqual(self.store.next_delivery("doc", "bob"), (1, b"v1"))
        self.store.ack_delivery("doc", "bob", 1)
        self.assertEqual(self.store.next_delivery("doc", "bob"), (2, b"v2"))
        self.store.ack_delivery("doc", "bob", 2)
        self.assertEqual(self.store.next_delivery("doc", "bob"), (3, b"v3"))
        self.store.ack_delivery("doc", "bob", 3)
        self.assertIsNone(self.store.next_delivery("doc", "bob"))

    def test_every_successful_write_produces_one_item(self):
        self.store.put("doc", b"v2")                       # rev 2 (full delta)
        self.store.put("doc", b"abcdefgh")                 # rev 3
        self.store.patch("doc", 3, [(0, b"ab", b"XY")])    # rev 4 (range delta)
        dg = digest(b"streamed")
        self.store.put_stream("doc", 4, [b"streamed"], size=8, expected_digest=dg)  # rev 5
        self.store.put("doc", b"streamed")                 # rev 6: identical body, still an item
        expected = [
            (1, b"v1"), (2, b"v2"), (3, b"abcdefgh"), (4, b"XYcdefgh"),
            (5, b"streamed"), (6, b"streamed"),
        ]
        for rev, payload in expected:
            self.assertEqual(self.store.next_delivery("doc", "bob"), (rev, payload))
            self.assertIsNone(self.store.ack_delivery("doc", "bob", rev))
        self.assertIsNone(self.store.next_delivery("doc", "bob"))
        self.assertEqual(self.store.read("doc"), (6, b"streamed"))

    def test_ack_validation(self):
        with self.assertRaises(ValueError):
            self.store.ack_delivery("doc", "alice", 2)      # skips the first item
        with self.assertRaises(ValueError):
            self.store.ack_delivery("doc", "alice", 99)
        with self.assertRaises(ValueError):
            self.store.ack_delivery("doc", "alice", 0)
        with self.assertRaises(ValueError):
            self.store.ack_delivery("doc", "alice", -1)
        with self.assertRaises(ValueError):
            self.store.ack_delivery("doc", "alice", True)
        with self.assertRaises(ValueError):
            self.store.ack_delivery("doc", "alice", "1")
        with self.assertRaises(ValueError):
            self.store.ack_delivery("doc", "alice", None)
        with self.assertRaises(ValueError):
            self.store.ack_delivery("doc", "carol", 1)      # unbound consumer
        with self.assertRaises(ValueError):
            self.store.ack_delivery("other", "alice", 1)    # unbound name
        with self.assertRaises(ValueError):
            self.store.next_delivery("other", "alice")
        with self.assertRaises(ValueError):
            self.store.next_delivery("doc", "carol")
        with self.assertRaises(ValueError):
            self.store.next_delivery("doc", 42)
        # Confirming the next item works; retrying it is a no-op.
        self.assertIsNone(self.store.ack_delivery("doc", "alice", 1))
        self.assertIsNone(self.store.ack_delivery("doc", "alice", 1))
        # An older-than-most-recent confirmation is not a legal retry.
        self.store.put("doc", b"v2")
        self.assertIsNone(self.store.ack_delivery("doc", "alice", 2))
        with self.assertRaises(ValueError):
            self.store.ack_delivery("doc", "alice", 1)
        # Confirming past the current revision is illegal as well.
        with self.assertRaises(ValueError):
            self.store.ack_delivery("doc", "alice", 3)

    def test_repair_produces_no_item(self):
        self.store.put("doc", b"v2")
        with self.store.writer() as db:
            db.execute("UPDATE records SET payload = ? WHERE name = ?", (b"XX", "doc"))
        ticket = self.store.ticket("doc")
        self.assertIsNotNone(ticket)
        self.store.repair(ticket)
        # The queue still holds exactly the two committed revisions.
        self.assertEqual(self.store.next_delivery("doc", "bob"), (1, b"v1"))
        self.store.ack_delivery("doc", "bob", 1)
        self.assertEqual(self.store.next_delivery("doc", "bob"), (2, b"v2"))
        self.store.ack_delivery("doc", "bob", 2)
        self.assertIsNone(self.store.next_delivery("doc", "bob"))

    def test_damaged_current_payload_blocks_delivery_until_repaired(self):
        body = os.urandom(4 * KI)
        self.store.put("doc", body)                          # rev 2
        self.store.patch("doc", 2, [(0, body[:16], b"X" * 16)])  # rev 3
        # bob is past the enable-time item; its next pickups reconstruct
        # from the live record through the patch delta.
        self.store.ack_delivery("doc", "bob", 1)
        # Damage one byte outside every delta range.
        with self.store.writer() as db:
            rowid = db.execute(
                "SELECT rowid FROM records WHERE name = 'doc'"
            ).fetchone()[0]
            blob = db.blobopen("records", "payload", rowid)
            blob.seek(1000)
            original = blob[1000:1001]
            blob.seek(1000)
            blob.write(bytes([original[0] ^ 0x01]))
            blob.close()
        # Reconstruction of revision 2 crosses the damaged byte.
        with self.assertRaises(DamagedRecord):
            self.store.next_delivery("doc", "bob")
        ticket = self.store.ticket("doc")
        self.store.repair(ticket)
        self.assertRevPayload(self.store.next_delivery("doc", "bob"), (2, body))
        self.store.ack_delivery("doc", "bob", 2)
        self.assertRevPayload(
            self.store.next_delivery("doc", "bob"), (3, b"X" * 16 + body[16:])
        )

    def test_capacity_sixteen_then_delivery_full(self):
        for i in range(15):
            self.store.put("doc", f"v{i + 2}".encode())      # items 2..16
        with self.assertRaises(DeliveryFull):
            self.store.put("doc", b"overflow")
        # The rejection moved nothing and left no queue side effects.
        self.assertEqual(self.store.read("doc"), (16, b"v16"))
        self.assertEqual(self.store.next_delivery("doc", "bob"), (1, b"v1"))
        # One party confirming everything still frees nothing.
        for rev in range(1, 17):
            self.store.ack_delivery("doc", "alice", rev)
        with self.assertRaises(DeliveryFull):
            self.store.put("doc", b"overflow")
        # The other party confirming the oldest item frees exactly one slot.
        self.store.ack_delivery("doc", "bob", 1)
        self.assertEqual(self.store.put("doc", b"v17"), 17)
        with self.assertRaises(DeliveryFull):
            self.store.put("doc", b"overflow2")
        self.assertEqual(self.store.read("doc"), (17, b"v17"))

    def test_patch_and_stream_are_blocked_when_full(self):
        for i in range(15):
            self.store.put("doc", f"v{i + 2}".encode())
        with self.assertRaises(DeliveryFull):
            self.store.patch("doc", 16, [(0, b"v", b"W")])
        dg = digest(b"new")
        with self.assertRaises(DeliveryFull):
            self.store.put_stream("doc", 16, [b"new"], size=3, expected_digest=dg)
        self.assertEqual(self.store.read("doc"), (16, b"v16"))
        # No staging garbage was left behind by the rejected stream.
        leftovers = [n for n in os.listdir(self._td.name) if ".putstream-" in n]
        self.assertEqual(leftovers, [])

    def test_updates_must_stay_within_delivery_size_range(self):
        with self.assertRaises(ValueError):
            self.store.put("doc", b"")
        with self.assertRaises(ValueError):
            self.store.put("doc", os.urandom(8 * MI + 1))
        big = os.urandom(9 * MI)
        with self.assertRaises(ValueError):
            self.store.put_stream(
                "doc", 1, [big], size=len(big), expected_digest=digest(big)
            )
        self.assertEqual(self.store.read("doc"), (1, b"v1"))
        # Exactly 8 MiB is still inside the range.
        exact = os.urandom(8 * MI)
        self.assertEqual(self.store.put("doc", exact), 2)
        self.assertEqual(self.store.next_delivery("doc", "bob"), (1, b"v1"))
        self.store.ack_delivery("doc", "bob", 1)
        self.assertRevPayload(self.store.next_delivery("doc", "bob"), (2, exact))

    def test_other_names_and_reads_are_unaffected(self):
        self.store.put("plain", b"unbound")
        self.store.patch("plain", 1, [(0, b"u", b"U")])
        self.assertEqual(self.store.read("plain"), (2, b"Unbound"))
        with self.assertRaises(ValueError):
            self.store.next_delivery("plain", "alice")
        # Ordinary reads of the bound name still return the latest commit.
        self.store.put("doc", b"v2")
        self.assertEqual(self.store.read("doc"), (2, b"v2"))


class DeliveryCrashTests(unittest.TestCase):
    def setUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.addCleanup(self._td.cleanup)
        self.root = Path(self._td.name)
        self.db = self.root / "lib" / "records.sqlite"
        self.db.parent.mkdir()
        self.store = Store(self.db)
        self.store.put("doc", b"v1")
        self.store.enable_delivery("doc", ["alice", "bob"])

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

    @staticmethod
    def _drain(proc):
        if proc.stdout is not None:
            proc.stdout.close()
        if proc.stderr is not None:
            proc.stderr.close()

    def test_confirmation_survives_immediate_force_stop(self):
        self.store.put("doc", b"v2")
        marker = self.root / "ack.marker"
        worker = self._worker("ack", self.db, "doc", "bob", 1, marker)
        try:
            self._wait_marker(marker)
            worker.kill()
            self.assertEqual(worker.wait(timeout=15), -9)
        finally:
            if worker.poll() is None:
                worker.kill()
                worker.wait()
            self._drain(worker)
        reopened = Store(self.db)
        # bob's confirmation of revision 1 is durable; its next item is rev 2.
        self.assertEqual(reopened.next_delivery("doc", "bob"), (2, b"v2"))
        self.assertEqual(reopened.next_delivery("doc", "alice"), (1, b"v1"))

    def test_committed_write_and_item_survive_force_stop(self):
        marker = self.root / "put.marker"
        worker = self._worker("put", self.db, "doc", "v2", marker)
        try:
            self._wait_marker(marker)
            worker.kill()
            self.assertEqual(worker.wait(timeout=15), -9)
        finally:
            if worker.poll() is None:
                worker.kill()
                worker.wait()
            self._drain(worker)
        reopened = Store(self.db)
        # The current record and both queued items are visible together.
        self.assertEqual(reopened.read("doc"), (2, b"v2"))
        self.assertEqual(reopened.next_delivery("doc", "bob"), (1, b"v1"))
        reopened.ack_delivery("doc", "bob", 1)
        self.assertEqual(reopened.next_delivery("doc", "bob"), (2, b"v2"))


class DeliveryAcceptanceTests(DeliveryTestCase):
    """The acceptance scenarios: 8 MiB body with disjoint 4 KiB edits,
    two force-stops and the 4 MiB growth budget; and repeated 2 MiB full
    replacements under a steady-state directory budget."""

    def setUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.addCleanup(self._td.cleanup)
        self.root = Path(self._td.name)
        self.db = self.root / "lib" / "records.sqlite"
        self.db.parent.mkdir()
        self.body = os.urandom(8 * MI)
        self.store = Store(self.db)
        self.store.put("doc", self.body)

    def _worker(self, *args):
        return subprocess.Popen(
            [sys.executable, "-B", __file__, *map(str, args)],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        )

    def _wait_marker(self, marker, timeout=60):
        deadline = time.monotonic() + timeout
        while not marker.exists() and time.monotonic() < deadline:
            time.sleep(0.02)
        self.assertTrue(marker.exists(), "worker never reached its marker")

    @staticmethod
    def _drain(proc):
        if proc.stdout is not None:
            proc.stdout.close()
        if proc.stderr is not None:
            proc.stderr.close()

    def _stop(self, proc):
        try:
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=15)
        finally:
            self._drain(proc)

    def test_acceptance_two_consumers_force_stops_and_budget(self):
        store = self.store
        store.enable_delivery("doc", ["alice", "bob"])
        baseline = dir_total(self.db.parent)

        def growth():
            return dir_total(self.db.parent) - baseline

        expected = {1: self.body}
        current = bytearray(self.body)

        def apply_edit(rev, block):
            off = block * BLOCK
            current[off:off + BLOCK] = block_fill(block)
            expected[rev] = bytes(current)

        # alice confirms continuously; bob holds back for now.
        store.ack_delivery("doc", "alice", 1)

        # Fourteen disjoint 4 KiB edits: revisions 2..15, fifteen pending
        # items -- exactly one slot remains.
        rev = 1
        for block in range(14):
            off = block * BLOCK
            rev = store.patch(
                "doc", rev, [(off, bytes(current[off:off + BLOCK]), block_fill(block))]
            )
            apply_edit(rev, block)
            store.ack_delivery("doc", "alice", rev)
            self.assertLessEqual(growth(), BUDGET, f"growth after edit {rev}")
        self.assertEqual(rev, 15)

        # --- Pause an edit inside ready(), force-stop it, reopen ---------
        marker1 = self.root / "pause1.marker"
        worker1 = self._worker(
            "patch-pause", self.db, "doc", 14,
            marker1, self.root / "release1.marker", self.root / "result1.txt",
        )
        try:
            self._wait_marker(marker1)
            self.assertLessEqual(growth(), BUDGET, "growth while paused")
            worker1.kill()  # force-stop #1 inside the ready() callback
            self.assertEqual(worker1.wait(timeout=15), -9)
        finally:
            self._stop(worker1)
        self.assertLessEqual(growth(), BUDGET, "growth after force-stop #1")

        reopened = Store(self.db)
        # Nothing published early, and the free slot survived the crash.
        self.assertRevPayload(reopened.read("doc"), (15, expected[15]))
        self.assertRevPayload(reopened.next_delivery("doc", "bob"), (1, self.body))

        # --- Pause the same edit again; a concurrent edit takes the
        # last slot; the resumed edit must fail with DeliveryFull --------
        marker2 = self.root / "pause2.marker"
        release2 = self.root / "release2.marker"
        result2 = self.root / "result2.txt"
        worker2 = self._worker(
            "patch-pause", self.db, "doc", 14, marker2, release2, result2,
        )
        try:
            self._wait_marker(marker2)
            self.assertLessEqual(growth(), BUDGET, "growth while re-paused")
            # Other verifications keep serving while the edit is paused.
            self.assertRevPayload(reopened.next_delivery("doc", "bob"), (1, self.body))
            self.assertIsNone(reopened.next_delivery("doc", "alice"))
            off = 15 * BLOCK
            rev = reopened.patch(
                "doc", 15, [(off, bytes(current[off:off + BLOCK]), block_fill(15))]
            )
            self.assertEqual(rev, 16)
            apply_edit(rev, 15)
            reopened.ack_delivery("doc", "alice", rev)
            self.assertLessEqual(growth(), BUDGET, "growth after the 16th item")
            release2.touch()
            self.assertEqual(worker2.wait(timeout=30), 0)
        finally:
            self._stop(worker2)
        self.assertEqual(result2.read_text(), "exc DeliveryFull")
        self.assertRevPayload(reopened.read("doc"), (16, expected[16]))

        # --- The laggard confirms the first item, freeing the first slot;
        # the rejected edit now succeeds ------------------------------
        reopened.ack_delivery("doc", "bob", 1)
        self.assertLessEqual(growth(), BUDGET, "growth after the first freed slot")
        off = 14 * BLOCK
        rev = reopened.patch(
            "doc", 16, [(off, bytes(current[off:off + BLOCK]), block_fill(14))]
        )
        self.assertEqual(rev, 17)
        apply_edit(rev, 14)
        reopened.ack_delivery("doc", "alice", rev)
        self.assertLessEqual(growth(), BUDGET, "growth after the retried edit")

        # --- A confirmation returns and the process is force-stopped at
        # once; the progress must survive ------------------------------
        marker3 = self.root / "ack.marker"
        worker3 = self._worker("ack", self.db, "doc", "bob", 2, marker3)
        try:
            self._wait_marker(marker3)
            worker3.kill()  # force-stop #2 right after the ack returned
            self.assertEqual(worker3.wait(timeout=15), -9)
        finally:
            self._stop(worker3)
        self.assertLessEqual(growth(), BUDGET, "growth after force-stop #2")

        # --- Reopen and let the laggard pick up every missed revision in
        # order, up to and including the final one ----------------------
        final = Store(self.db)
        for rev in range(3, 18):
            self.assertRevPayload(
                final.next_delivery("doc", "bob"), (rev, expected[rev]),
            )
            final.ack_delivery("doc", "bob", rev)
        self.assertIsNone(final.next_delivery("doc", "bob"))
        self.assertRevPayload(final.read("doc"), (17, expected[17]))
        self.assertLessEqual(growth(), BUDGET, "growth after the final drain")

    def test_acceptance_repeated_full_replacements_budget(self):
        db = self.root / "lib2" / "records.sqlite"
        db.parent.mkdir()
        store = Store(db)
        bodies = [os.urandom(2 * MI) for _ in range(7)]
        store.put("doc", bodies[0])
        store.enable_delivery("doc", ["alice", "bob"])
        sizes = []
        for i in range(1, 7):
            rev = store.put("doc", bodies[i])
            self.assertEqual(rev, i + 1)
            # Both parties confirm everything pending before the next
            # replacement (revision r carries bodies[r - 1]).
            for consumer in ("alice", "bob"):
                while True:
                    item = store.next_delivery("doc", consumer)
                    if item is None:
                        break
                    self.assertRevPayload(item, (item[0], bodies[item[0] - 1]))
                    store.ack_delivery("doc", consumer, item[0])
            sizes.append(dir_total(db.parent))
        self.assertLessEqual(
            sizes[-1] - sizes[0], BUDGET,
            f"directory grew {sizes[-1] - sizes[0]} bytes across six replacements",
        )
        self.assertRevPayload(store.read("doc"), (7, bodies[6]))


def _worker_patch_pause(db, name, block, marker, release, result):
    """Stage a 4 KiB patch for ``block``, pause inside ready() until the
    release marker appears, then report the outcome to ``result``."""
    block = int(block)
    store = Store(db)
    rev, body = store.read(name)
    off = block * BLOCK
    before = body[off:off + BLOCK]

    def ready():
        Path(marker).write_text("paused")
        deadline = time.monotonic() + 300
        while not Path(release).exists():
            if time.monotonic() > deadline:
                raise TimeoutError("never released")
            time.sleep(0.02)

    try:
        store.patch(name, rev, [(off, before, block_fill(block))], ready=ready)
        Path(result).write_text("ok")
    except Exception as exc:  # noqa: BLE001 - reported to the parent
        Path(result).write_text(f"exc {type(exc).__name__}")


def _worker_ack(db, name, consumer, revision, marker):
    """Confirm one delivery item, mark, then sleep for the SIGKILL."""
    store = Store(db)
    store.ack_delivery(name, consumer, int(revision))
    Path(marker).write_text("acked")
    while True:
        time.sleep(3600)


def _worker_put(db, name, payload, marker):
    """Commit one full replacement, mark, then sleep for the SIGKILL."""
    store = Store(db)
    store.put(name, payload.encode("utf-8"))
    Path(marker).write_text("put")
    while True:
        time.sleep(3600)


if __name__ == "__main__":
    if len(sys.argv) >= 2 and sys.argv[1] == "patch-pause":
        _worker_patch_pause(*sys.argv[2:8])
    elif len(sys.argv) >= 2 and sys.argv[1] == "ack":
        _worker_ack(*sys.argv[2:7])
    elif len(sys.argv) >= 2 and sys.argv[1] == "put":
        _worker_put(*sys.argv[2:6])
    else:
        unittest.main(verbosity=2)
