import tempfile
import unittest
from pathlib import Path

from demo import crash_writer, damage
from store import DamagedRecord, StaleRepair, Store


class StoreTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.path = Path(temporary.name) / "records.sqlite"
        self.store = Store(self.path)

    def test_crash_recovers_committed_frames(self):
        self.assertEqual(crash_writer(self.store, self.path), (1, b"original"))
        self.assertEqual(Store(self.path).read("scan"), (1, b"original"))

    def damaged_ticket(self):
        self.store.put("x", b"payload")
        with self.store.writer() as db:
            damage(db, "x")
        with self.assertRaises(DamagedRecord):
            self.store.read("x")
        return self.store.ticket("x")

    def test_repair_persists_without_updating_revision(self):
        ticket = self.damaged_ticket()
        self.assertEqual(self.store.repair(ticket), (1, b"payload"))
        self.assertEqual(Store(self.path).read("x"), (1, b"payload"))
        self.assertIsNone(self.store.ticket("x"))
        with self.assertRaises(StaleRepair):
            self.store.repair(ticket)

    def test_stale_ticket_cannot_overwrite_other_writer(self):
        ticket = self.damaged_ticket()
        Store(self.path).put("x", b"new")
        with self.assertRaises(StaleRepair):
            self.store.repair(ticket)
        self.assertEqual(self.store.read("x"), (2, b"new"))

    def test_corrupt_witness_after_inspection_rejects_repair(self):
        ticket = self.damaged_ticket()
        with self.store.writer() as db:
            db.execute("UPDATE witnesses SET payload = ? WHERE name = ?", (b"bad", "x"))
        with self.assertRaises(DamagedRecord):
            self.store.repair(ticket)
        with self.assertRaises(DamagedRecord):
            self.store.read("x")
