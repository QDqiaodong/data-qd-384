"""Tests for whole-library source/standby sync, sealing and promotion."""

import random
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from contextlib import closing
from pathlib import Path

from store import DamagedRecord, Store, Ticket, digest


def damage(db, name, body=b"damaged"):
    db.execute("UPDATE records SET payload = ? WHERE name = ?", (body, name))


class SyncTestBase(unittest.TestCase):
    def setUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.addCleanup(self._td.cleanup)
        self.root = Path(self._td.name)
        self.src_path = self.root / "src" / "records.sqlite"
        self.src_path.parent.mkdir()
        self.stb_path = self.root / "stb" / "records.sqlite"
        self.stb_path.parent.mkdir()
        self.source = Store(self.src_path)
        self.standby = Store(self.stb_path, standby=True)

    def sync_once(self, base=None, ready=None):
        cut, packet = self.source.make_delta(base)
        self.assertIsInstance(cut, str)
        self.assertNotEqual(cut, "")
        self.assertIsInstance(packet, bytes)
        self.assertEqual(self.standby.apply_delta(packet, ready=ready), cut)
        return cut, packet


class RoleTests(SyncTestBase):
    def test_fresh_library_defaults_to_source_and_role_persists(self):
        self.source.put("a", b"1")
        # Reopening without the flag keeps the stored role.
        self.assertEqual(Store(self.src_path).read("a"), (1, b"1"))
        Store(self.src_path).put("a", b"2")
        # A standby stays a standby and keeps rejecting writes.
        with self.assertRaises(ValueError):
            Store(self.stb_path).put("x", b"y")
        Store(self.stb_path, standby=True)  # matching reopen is fine
        # A source cannot be reopened as a standby.
        with self.assertRaises(ValueError):
            Store(self.src_path, standby=True)

    def test_standby_rejects_all_write_roles_operations(self):
        self.source.put("a", b"body")
        self.sync_once()
        with self.assertRaises(ValueError):
            self.standby.put("b", b"x")
        with self.assertRaises(ValueError):
            self.standby.repair(Ticket("a", 1, b"body", digest(b"body")))
        with self.assertRaises(ValueError):
            self.standby.retire_witnesses(self.root / "nowhere", {"a": (1, digest(b"body"))})
        with self.assertRaises(ValueError):
            self.standby.repair_from_archive("a", self.root / "nowhere",
                                             {"a": (1, digest(b"body"))})
        with self.assertRaises(ValueError):
            self.standby.make_delta()
        with self.assertRaises(ValueError):
            self.standby.seal_source()
        with self.assertRaises(ValueError):
            self.source.apply_delta(b"whatever")
        with self.assertRaises(ValueError):
            self.source.promote("whatever")

    def test_legacy_library_without_role_stays_a_source(self):
        with self.source.writer() as db:
            db.execute("DELETE FROM store_meta WHERE key = 'role'")
        reopened = Store(self.src_path)
        reopened.put("legacy", b"still writable")
        self.assertEqual(reopened.read("legacy"), (1, b"still writable"))


class ChainTests(SyncTestBase):
    def test_basic_chain_and_identical_retries(self):
        self.source.put("a", b"alpha")
        self.source.put("b", b"beta")
        cut1, packet1 = self.source.make_delta()
        # Retrying with the just-issued packet's own base (None) is identical.
        self.assertEqual(self.source.make_delta(), (cut1, packet1))
        self.assertEqual(self.source.make_delta(None), (cut1, packet1))
        # Even after more writes and a reopen.
        self.source.put("c", b"gamma")
        self.assertEqual(Store(self.src_path).make_delta(None), (cut1, packet1))

        notes = []
        self.assertEqual(self.standby.apply_delta(packet1, ready=lambda: notes.append(1)), cut1)
        self.assertEqual(notes, [1])
        self.assertEqual(self.standby.read("a"), (1, b"alpha"))
        # Byte-identical retry answers the cut without another callback.
        self.assertEqual(
            self.standby.apply_delta(packet1, ready=lambda: notes.append(2)), cut1
        )
        self.assertEqual(notes, [1])
        self.assertEqual(self.standby.apply_delta(bytearray(packet1)), cut1)

        cut2, packet2 = self.source.make_delta(cut1)
        self.assertNotEqual(cut2, cut1)
        self.assertEqual(self.source.make_delta(cut1), (cut2, packet2))
        self.assertEqual(self.standby.apply_delta(packet2), cut2)
        self.assertEqual(self.standby.read("c"), (1, b"gamma"))

    def test_make_delta_rejects_foreign_bases(self):
        with self.assertRaises(ValueError):
            self.source.make_delta("")
        with self.assertRaises(ValueError):
            self.source.make_delta(123)
        cut1, _packet1 = self.source.make_delta()
        with self.assertRaises(ValueError):
            self.source.make_delta("some-other-cut")
        cut2, _packet2 = self.source.make_delta(cut1)
        # The older cut is no longer a continuation, only a retry of the
        # just-issued packet (base cut1) or a continuation from cut2 works.
        with self.assertRaises(ValueError):
            self.source.make_delta("some-other-cut")
        self.assertEqual(self.source.make_delta(cut1)[0], cut2)
        with self.assertRaises(ValueError):
            self.standby.make_delta()

    def test_apply_rejects_bad_packets_and_keeps_read_point(self):
        self.source.put("a", b"alpha")
        cut1, packet1 = self.source.make_delta()
        self.standby.apply_delta(packet1)
        self.source.put("a", b"alpha-2")
        cut2, packet2 = self.source.make_delta(cut1)
        self.source.put("a", b"alpha-3")
        cut3, packet3 = self.source.make_delta(cut2)

        # Out of order: packet3 before packet2.
        with self.assertRaises(ValueError):
            self.standby.apply_delta(packet3)
        # Truncated.
        with self.assertRaises(ValueError):
            self.standby.apply_delta(packet2[:60])
        with self.assertRaises(ValueError):
            self.standby.apply_delta(b"")
        with self.assertRaises(ValueError):
            self.standby.apply_delta("not-bytes")
        # Altered body bytes.
        altered = bytearray(packet2)
        altered[-10] ^= 0xFF
        with self.assertRaises(ValueError):
            self.standby.apply_delta(bytes(altered))
        # Altered header bytes.
        altered = bytearray(packet2)
        altered[10] ^= 0xFF
        with self.assertRaises(ValueError):
            self.standby.apply_delta(bytes(altered))
        # The read point never moved.
        self.assertEqual(self.standby.read("a"), (1, b"alpha"))
        # The chain still continues exactly from the accepted cut.
        self.assertEqual(self.standby.apply_delta(packet2), cut2)
        self.assertEqual(self.standby.apply_delta(packet3), cut3)
        self.assertEqual(self.standby.read("a"), (3, b"alpha-3"))

    def test_apply_rejects_packet_from_another_source(self):
        other_path = self.root / "other" / "records.sqlite"
        other_path.parent.mkdir()
        other = Store(other_path)
        self.source.put("a", b"alpha")
        other.put("a", b"alpha")
        cut1, packet1 = self.source.make_delta()
        other_cut1, other_packet1 = other.make_delta()
        # The first accepted packet binds the standby to its source.
        self.assertEqual(self.standby.apply_delta(packet1), cut1)
        # From then on packets from any other source are rejected, whether
        # they open that source's chain or continue it.
        with self.assertRaises(ValueError):
            self.standby.apply_delta(other_packet1)
        other.put("a", b"alpha-2")
        _other_cut2, other_packet2 = other.make_delta(other_cut1)
        with self.assertRaises(ValueError):
            self.standby.apply_delta(other_packet2)
        self.assertEqual(self.standby.read("a"), (1, b"alpha"))
        # The bound source's own chain still continues.
        self.source.put("a", b"alpha-2")
        cut2, packet2 = self.source.make_delta(cut1)
        self.assertEqual(self.standby.apply_delta(packet2), cut2)
        self.assertEqual(self.standby.read("a"), (2, b"alpha-2"))

    def test_witness_state_follows_the_chain(self):
        self.source.put("a", b"alpha")
        self.source.put("b", b"beta")
        cut1, _ = self.sync_once()
        # Retire a's witness on the source via a real archive, then sync.
        expected = self.source.export_archive("batch", ["a"], self.root / "arch")
        self.assertEqual(self.source.retire_witnesses(self.root / "arch", expected), 1)
        cut2, _ = self.sync_once(cut1)
        with closing(self.standby.connect()) as db:
            self.assertIsNone(
                db.execute("SELECT 1 FROM witnesses WHERE name = 'a'").fetchone()
            )
            self.assertIsNotNone(
                db.execute("SELECT 1 FROM witnesses WHERE name = 'b'").fetchone()
            )
        # Damage is still detected on the standby, and the missing witness
        # is not fabricated: ticket() must fail for "a" but work for "b".
        with self.standby.writer() as db:
            damage(db, "a")
            damage(db, "b")
        with self.assertRaises(DamagedRecord):
            self.standby.read("a")
        with self.assertRaises(DamagedRecord):
            self.standby.ticket("a")
        ticket = self.standby.ticket("b")
        self.assertEqual(ticket.revision, 1)
        del cut2

    def test_sync_scope_violations_reject_new_packets_but_allow_retry(self):
        for i in range(128):
            self.source.put(f"n{i:03d}", b"x")
        cut1, packet1 = self.source.make_delta()
        self.source.put("one-too-many", b"x")
        with self.assertRaises(ValueError):
            self.source.make_delta(cut1)
        # The already issued packet can still be retried.
        self.assertEqual(self.source.make_delta(None), (cut1, packet1))

        small_path = self.root / "small" / "records.sqlite"
        small_path.parent.mkdir()
        small = Store(small_path)
        small.put("ok", b"payload")
        first_cut, first_packet = small.make_delta()
        small.put("n" * 129, b"long-name")
        with self.assertRaises(ValueError):
            small.make_delta(first_cut)
        small.put("huge", b"z" * (256 * 1024 + 1))
        with self.assertRaises(ValueError):
            small.make_delta(first_cut)
        self.assertEqual(small.make_delta(None), (first_cut, first_packet))


    def test_empty_library_chain(self):
        cut1, _packet1 = self.sync_once()
        with self.assertRaises(KeyError):
            self.standby.read("ghost")
        self.source.put("a", b"alpha")
        self.sync_once(cut1)
        self.assertEqual(self.standby.read("a"), (1, b"alpha"))

    def test_concurrent_make_delta_calls_agree_on_one_packet(self):
        results, errors = [], []

        def call():
            try:
                results.append(self.source.make_delta(None))
            except Exception as exc:  # pragma: no cover - failure path
                errors.append(exc)

        threads = [threading.Thread(target=call) for _ in range(6)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(10)
        self.assertFalse(errors)
        self.assertEqual(len(results), 6)
        # One thread issued the packet; the rest got the identical retry.
        self.assertEqual(len(set(results)), 1)

    def test_concurrent_identical_apply_calls_callback_once(self):
        self.source.put("a", b"alpha")
        cut1, packet1 = self.source.make_delta()
        calls, results, errors = [], [], []
        barrier = threading.Barrier(6)

        def call():
            try:
                barrier.wait(10)
                results.append(
                    self.standby.apply_delta(packet1, ready=lambda: calls.append(1))
                )
            except Exception as exc:  # pragma: no cover - failure path
                errors.append(exc)

        threads = [threading.Thread(target=call) for _ in range(6)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(10)
        self.assertFalse(errors)
        self.assertEqual(results, [cut1] * 6)
        self.assertEqual(calls, [1])

    def test_apply_and_promote_requests_are_serialized(self):
        self.source.put("a", b"alpha")
        cut1, _packet1 = self.sync_once()
        self.source.seal_source()
        cut2, packet2 = self.source.make_delta(cut1)
        entered = threading.Event()
        release = threading.Event()
        log = []

        def run_apply():
            def ready():
                log.append("ready-enter")
                entered.set()
                release.wait(10)
                log.append("ready-exit")

            self.standby.apply_delta(packet2, ready=ready)
            log.append("apply-done")

        thread = threading.Thread(target=run_apply)
        thread.start()
        self.assertTrue(entered.wait(10))
        finished = threading.Event()

        def run_promote():
            self.standby.promote(cut2)
            log.append("promote-done")
            finished.set()

        pthread = threading.Thread(target=run_promote)
        pthread.start()
        time.sleep(0.2)
        # The promote request is still waiting for the in-flight accept.
        self.assertEqual(log[-1], "ready-enter")
        self.assertFalse(finished.is_set())
        release.set()
        thread.join(10)
        pthread.join(10)
        self.assertFalse(thread.is_alive())
        self.assertFalse(pthread.is_alive())
        self.assertEqual(log[-2:], ["apply-done", "promote-done"])
        self.assertEqual(self.standby.read("a"), (1, b"alpha"))


class SealPromoteTests(SyncTestBase):
    def test_seal_final_packet_and_promote(self):
        self.source.put("a", b"alpha")
        cut1, packet1 = self.sync_once()
        self.source.put("a", b"alpha-2")
        self.source.seal_source()
        self.assertIsNone(self.source.seal_source())  # safe retry
        with self.assertRaises(ValueError):
            self.source.put("a", "alpha-3")
        # The final packet continues from the latest cut and carries every
        # write confirmed before the seal.
        cut2, packet2 = self.source.make_delta(cut1)
        self.assertEqual(self.source.make_delta(cut1), (cut2, packet2))
        with self.assertRaises(ValueError):
            self.source.make_delta(cut2)
        with self.assertRaises(ValueError):
            self.source.make_delta(None)
        # A normal (non-final) point cannot be promoted.
        with self.assertRaises(ValueError):
            self.standby.promote(cut1)
        with self.assertRaises(ValueError):
            self.standby.promote("nonsense")
        self.assertEqual(self.standby.apply_delta(packet2), cut2)
        self.assertEqual(self.standby.read("a"), (2, b"alpha-2"))
        # Promote with the wrong cut is refused; the right one works and
        # is safely retryable.
        with self.assertRaises(ValueError):
            self.standby.promote(cut1)
        self.assertIsNone(self.standby.promote(cut2))
        self.assertIsNone(self.standby.promote(cut2))
        with self.assertRaises(ValueError):
            self.standby.promote(cut1)
        # The promoted library writes independently; revisions continue
        # from the accepted ones, and it no longer follows the chain.
        self.assertEqual(self.standby.put("a", b"promoted-body"), 3)
        self.assertEqual(self.standby.put("fresh", b"new"), 1)
        with self.assertRaises(ValueError):
            self.standby.apply_delta(packet2)
        with self.assertRaises(ValueError):
            self.standby.make_delta()
        # Promotion survives reopening.
        reopened = Store(self.stb_path)
        self.assertEqual(reopened.read("a"), (3, b"promoted-body"))
        self.assertIsNone(reopened.promote(cut2))
        reopened.put("a", b"after-reopen")
        # The sealed source keeps refusing writes, even reopened alone.
        sealed = Store(self.src_path)
        with self.assertRaises(ValueError):
            sealed.put("a", b"nope")
        with self.assertRaises(ValueError):
            sealed.repair(Ticket("a", 2, b"alpha-2", digest(b"alpha-2")))
        # Only the final packet may be re-issued.
        self.assertEqual(sealed.make_delta(cut1), (cut2, packet2))
        with self.assertRaises(ValueError):
            sealed.make_delta(cut2)

    def test_seal_survives_force_stop(self):
        self.source.put("a", b"alpha")
        cut1, _ = self.sync_once()
        self.source.seal_source()
        # Reopen (simulating a restart) and confirm the seal still holds.
        reopened = Store(self.src_path)
        with self.assertRaises(ValueError):
            reopened.put("b", b"x")
        cut2, packet2 = reopened.make_delta(cut1)
        self.assertEqual(self.standby.apply_delta(packet2), cut2)
        self.assertIsNone(self.standby.promote(cut2))

    def test_promoted_store_can_archive_and_repair(self):
        self.source.put("a", b"alpha")
        cut1, _ = self.sync_once()
        self.source.seal_source()
        cut2, packet2 = self.source.make_delta(cut1)
        self.standby.apply_delta(packet2)
        self.standby.promote(cut2)
        expected = self.standby.export_archive("post-promote", ["a"], self.root / "arch2")
        self.assertEqual(expected, {"a": (1, digest(b"alpha"))})
        self.assertEqual(self.standby.retire_witnesses(self.root / "arch2", expected), 1)
        with self.standby.writer() as db:
            damage(db, "a")
        self.assertEqual(
            self.standby.repair_from_archive("a", self.root / "arch2", expected),
            (1, b"alpha"),
        )


class AcceptanceTests(SyncTestBase):
    """The maintenance-window failover scenario end to end."""

    def test_maintenance_failover(self):
        rng = random.Random(384)
        background = {f"bg-{i:02d}": rng.randbytes(64 * 1024) for i in range(96)}
        for name, payload in background.items():
            self.source.put(name, payload)
        self.source.put("short-a", b"alpha-body")
        self.source.put("short-b", b"beta-body")
        # One short record's body is damaged; its witness stays intact.
        with self.source.writer() as db:
            damage(db, "short-a", b"torn-body")
        with self.assertRaises(DamagedRecord):
            self.source.read("short-a")

        cut1, packet1 = self.source.make_delta()
        notes = []
        self.assertEqual(
            self.standby.apply_delta(packet1, ready=lambda: notes.append(cut1)), cut1
        )
        self.assertEqual(notes, [cut1])
        # The standby reports the same damage; the witness made it across.
        with self.assertRaises(DamagedRecord):
            self.standby.read("short-a")
        self.assertEqual(self.standby.ticket("short-a").revision, 1)
        self.assertEqual(self.standby.read("bg-00"), (1, background["bg-00"]))

        # An old read transaction stays open on the source.
        old_reader = self.source.connect()
        self.addCleanup(old_reader.close)
        old_reader.execute("BEGIN")
        self.assertEqual(
            old_reader.execute(
                "SELECT payload FROM records WHERE name = 'short-a'"
            ).fetchone()[0],
            b"torn-body",
        )

        # Repair the short record without changing its revision.
        ticket = self.source.ticket("short-a")
        self.assertEqual(self.source.repair(ticket), (1, b"alpha-body"))
        # The pinned reader still sees the pre-repair body.
        self.assertEqual(
            old_reader.execute(
                "SELECT payload FROM records WHERE name = 'short-a'"
            ).fetchone()[0],
            b"torn-body",
        )

        # A second write transaction hovers without committing.
        hovering = self.source.connect()
        self.addCleanup(hovering.close)
        hovering.execute("BEGIN IMMEDIATE")
        hovering.execute(
            "INSERT INTO records VALUES ('hover-ghost', 1, ?, ?)",
            (b"ghost", digest(b"ghost")),
        )

        # The next packet must return promptly and stay small even though
        # 96 incompressible 64 KiB records are replicated and a writer is
        # hovering uncommitted.
        start = time.monotonic()
        cut2, packet2 = self.source.make_delta(cut1)
        elapsed = time.monotonic() - start
        self.assertLess(elapsed, 8, f"make_delta took {elapsed:.2f}s")
        self.assertLessEqual(len(packet2), 128 * 1024,
                             f"packet is {len(packet2)} bytes")
        self.assertEqual(self.source.make_delta(cut1), (cut2, packet2))
        hovering.rollback()

        # The standby pauses inside the acceptance callback and is killed.
        packet_file = self.root / "packet2.bin"
        packet_file.write_bytes(packet2)
        staged_file = self.root / "staged.marker"
        proc = subprocess.Popen(
            [sys.executable, "-B", __file__, "sync-apply-pause",
             str(self.stb_path), str(packet_file), str(staged_file)],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        )
        try:
            deadline = time.monotonic() + 30
            while not staged_file.exists() and time.monotonic() < deadline:
                time.sleep(0.02)
            self.assertTrue(staged_file.exists(), "child never staged the packet")
            # While the accept is paused, readers keep the previous point.
            with self.assertRaises(DamagedRecord):
                Store(self.stb_path).read("short-a")
            proc.kill()
            self.assertEqual(proc.wait(timeout=15), -9)
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait()
            if proc.stdout is not None:
                proc.stdout.close()
            if proc.stderr is not None:
                proc.stderr.close()

        # Reopening still reports the record damaged: the staged point was
        # never published.
        with self.assertRaises(DamagedRecord):
            Store(self.stb_path).read("short-a")

        # Retrying the accept publishes the staged point without firing the
        # callback again.
        fired = []
        self.assertEqual(
            Store(self.stb_path, standby=True).apply_delta(
                packet2, ready=lambda: fired.append(1)
            ),
            cut2,
        )
        self.assertEqual(fired, [])
        self.assertEqual(self.standby.read("short-a"), (1, b"alpha-body"))
        # The uncommitted hovering write never became visible.
        with self.assertRaises(KeyError):
            self.standby.read("hover-ghost")
        for name, payload in background.items():
            self.assertEqual(self.standby.read(name), (1, payload)), name

        # Both stations are now in sync.  Sealing changes no record, yet a
        # normal packet still cannot be promoted.
        self.source.seal_source()
        cut3, packet3 = self.source.make_delta(cut2)
        self.assertLess(len(packet3), 4096, "sealing changed no record")
        with self.assertRaises(ValueError):
            self.standby.promote(cut2)

        # The source issues its final packet; isolate the source path and
        # fail over using nothing but the final packet's bytes.
        isolated = self.root / "isolated-src"
        (self.src_path.parent).rename(isolated)
        self.assertEqual(self.standby.apply_delta(packet3), cut3)
        self.assertIsNone(self.standby.promote(cut3))
        self.assertEqual(self.standby.put("short-a", b"post-failover"), 2)
        self.assertEqual(self.standby.put("new-record", b"fresh"), 1)
        self.assertEqual(Store(self.stb_path).read("short-a"), (2, b"post-failover"))

        # The source, reopened alone from its isolated path, still refuses
        # writes and only re-issues the final packet.
        lone = Store(isolated / "records.sqlite")
        with self.assertRaises(ValueError):
            lone.put("short-a", b"nope")
        self.assertEqual(lone.make_delta(cut2), (cut3, packet3))
        with self.assertRaises(ValueError):
            lone.make_delta(cut3)


def _worker_apply_pause(db_path, packet_file, staged_file):
    packet = Path(packet_file).read_bytes()

    def ready():
        Path(staged_file).write_text("staged")
        while True:
            time.sleep(3600)

    Store(db_path, standby=True).apply_delta(packet, ready=ready)


if __name__ == "__main__":
    if len(sys.argv) >= 2 and sys.argv[1] == "sync-apply-pause":
        _worker_apply_pause(*sys.argv[2:5])
    else:
        unittest.main(verbosity=2)
