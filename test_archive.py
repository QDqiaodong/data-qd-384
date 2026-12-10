"""Tests for sealed archive export, independent verification, witness
retirement and archive-backed repair."""

import json
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from contextlib import closing
from pathlib import Path

from store import DamagedRecord, StaleRepair, Store, digest


def damage(db, name, body=b"damaged"):
    db.execute("UPDATE records SET payload = ? WHERE name = ?", (body, name))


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


class ArchiveTests(unittest.TestCase):
    def setUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.addCleanup(self._td.cleanup)
        self.root = Path(self._td.name)
        self.lib_dir = self.root / "lib"
        self.lib_dir.mkdir()
        self.db = self.lib_dir / "records.sqlite"
        self.store = Store(self.db)
        self.names = ["alpha", "beta", "gamma"]
        self.payloads = {n: (n.encode() * 4096) for n in self.names}
        for name in self.names:
            self.store.put(name, self.payloads[name])
        self.expected = {n: (1, digest(p)) for n, p in self.payloads.items()}

    def test_export_roundtrip_and_progress(self):
        arch = self.root / "arch"
        notes = []
        result = self.store.export_archive(
            "batch-1", self.names, arch, progress=lambda n, r: notes.append((n, r))
        )
        self.assertEqual(result, self.expected)
        self.assertEqual(notes, [(n, 1) for n in self.names])
        # Class-level call must work without opening the online library.
        restored = Store.read_archive(arch, self.expected)
        self.assertEqual(
            {n: restored[n] for n in self.names},
            {n: (1, self.payloads[n]) for n in self.names},
        )

    def test_paused_batch_is_not_verifiable_and_can_finish(self):
        arch = self.root / "paused"
        entered = threading.Event()
        release = threading.Event()
        captured = {}

        def progress(name, revision):
            entered.set()
            release.wait(10)

        def run():
            captured["result"] = self.store.export_archive(
                "paused-batch", self.names, arch, progress=progress
            )

        thread = threading.Thread(target=run)
        thread.start()
        self.assertTrue(entered.wait(10))
        with self.assertRaises(DamagedRecord):
            Store.read_archive(arch, self.expected)
        release.set()
        thread.join(10)
        self.assertFalse(thread.is_alive())
        self.assertEqual(captured["result"], self.expected)
        restored = Store.read_archive(arch, self.expected)
        self.assertEqual(restored["beta"], (1, self.payloads["beta"]))

    def test_binding_changes_raise_value_error(self):
        arch = self.root / "arch"
        self.store.export_archive("bound", self.names, arch)
        with self.assertRaises(ValueError):
            self.store.export_archive("bound", self.names[:2], arch)
        with self.assertRaises(ValueError):
            self.store.export_archive("bound", list(reversed(self.names)), arch)
        with self.assertRaises(ValueError):
            self.store.export_archive("bound", self.names, self.root / "other-dir")
        # Identical binding is an idempotent resume.
        self.store.export_archive("bound", self.names, arch)

    def test_one_active_batch_per_library(self):
        arch_a = self.root / "act-a"
        arch_b = self.root / "act-b"
        entered = threading.Event()
        release = threading.Event()

        def progress(name, revision):
            entered.set()
            release.wait(10)

        thread = threading.Thread(
            target=lambda: self.store.export_archive("active-a", self.names, arch_a,
                                                    progress=progress),
            daemon=True,
        )
        thread.start()
        self.assertTrue(entered.wait(10))
        try:
            with self.assertRaises(RuntimeError):
                self.store.export_archive("active-b", self.names, arch_b)
        finally:
            release.set()
            thread.join(10)
        self.assertFalse(thread.is_alive())
        # Completing the first batch frees the slot.
        self.store.export_archive("active-b", self.names, arch_b)

    def test_name_validation(self):
        cases = [
            [],
            [f"n{i}" for i in range(9)],
            ["alpha", "alpha"],
            ["alpha", 7],
            "alpha",
        ]
        for index, bad in enumerate(cases):
            with self.assertRaises(ValueError):
                self.store.export_archive(f"bad-{index}", bad, self.root / f"bad-{index}")
        self.store.put("huge", b"z" * (256 * 1024 + 1))
        with self.assertRaises(ValueError):
            self.store.export_archive("huge-batch", ["huge"], self.root / "huge")

    def test_wrong_checklist_and_corruption_rejected(self):
        arch = self.root / "arch"
        self.store.export_archive("b", self.names, arch)

        wrong_digest = dict(self.expected)
        wrong_digest["alpha"] = (1, b"\x01" * 32)
        with self.assertRaises(DamagedRecord):
            Store.read_archive(arch, wrong_digest)

        wrong_rev = dict(self.expected)
        wrong_rev["gamma"] = (99, self.expected["gamma"][1])
        with self.assertRaises(DamagedRecord):
            Store.read_archive(arch, wrong_rev)

        extra = dict(self.expected)
        extra["ghost"] = (1, b"\x02" * 32)
        with self.assertRaises(DamagedRecord):
            Store.read_archive(arch, extra)

        # Corrupt a sealed item body.
        bad_item = self.root / "item-corrupt"
        shutil.copytree(arch, bad_item)
        item = bad_item / "items" / "item-00.arc"
        blob = bytearray(item.read_bytes())
        blob[2000] ^= 0xFF
        item.write_bytes(bytes(blob))
        with self.assertRaises(DamagedRecord):
            Store.read_archive(bad_item, self.expected)

        # Corrupt the completion manifest.
        bad_manifest = self.root / "manifest-corrupt"
        shutil.copytree(arch, bad_manifest)
        manifest = bad_manifest / "archive-manifest.json"
        text = manifest.read_text()
        manifest.write_text(text.replace('"revision": 1', '"revision": 2', 1))
        with self.assertRaises(DamagedRecord):
            Store.read_archive(bad_manifest, self.expected)

        # Missing completion marker means an incomplete archive.
        incomplete = self.root / "incomplete"
        shutil.copytree(arch, incomplete)
        (incomplete / "archive-manifest.json").unlink()
        with self.assertRaises(DamagedRecord):
            Store.read_archive(incomplete, self.expected)

        # Missing directory.
        with self.assertRaises(DamagedRecord):
            Store.read_archive(self.root / "does-not-exist", self.expected)

    def test_retire_verifies_live_group_and_is_idempotent(self):
        # Eight 256 KiB records so witness reclamation is visibly large.
        big_names = [f"big-{i}" for i in range(8)]
        big_payloads = {n: bytes(((k * 97 + i) & 0xFF) for k in range(262144))
                        for i, n in enumerate(big_names)}
        for n, p in big_payloads.items():
            self.store.put(n, p)
        big_expected = {n: (1, digest(p)) for n, p in big_payloads.items()}
        arch = self.root / "big-arch"
        self.store.export_archive("big-batch", big_names, arch)

        before = dir_total(self.lib_dir)
        retired = self.store.retire_witnesses(arch, big_expected)
        after = dir_total(self.lib_dir)
        self.assertEqual(retired, 8)
        self.assertGreaterEqual(before - after, 1024 * 1024,
                                f"directory did not shrink by 1 MiB: {before} -> {after}")
        with closing(self.store.connect()) as db:
            # The eight big witnesses are gone; the three setUp witnesses stay.
            self.assertEqual(
                db.execute("SELECT count(*) FROM witnesses WHERE name LIKE 'big-%'").fetchone()[0], 0
            )
            self.assertEqual(db.execute("SELECT count(*) FROM witnesses").fetchone()[0], 3)
        # Retrying with identical parameters counts nothing again.
        self.assertEqual(self.store.retire_witnesses(arch, big_expected), 0)

    def test_retire_stale_and_damaged_refusals_keep_witnesses(self):
        arch = self.root / "arch"
        self.store.export_archive("b", self.names, arch)

        # Move beta to a new revision after sealing.
        self.store.put("beta", b"new-beta-body")
        stale_expected = dict(self.expected)
        with self.assertRaises(StaleRepair):
            self.store.retire_witnesses(arch, stale_expected)
        with closing(self.store.connect()) as db:
            self.assertEqual(db.execute("SELECT count(*) FROM witnesses").fetchone()[0], 3)
            row = db.execute("SELECT revision FROM witnesses WHERE name='beta'").fetchone()
            self.assertEqual(row, (2,))

        # Archive corruption is DamagedRecord and also keeps witnesses.
        bad = self.root / "bad-arch"
        shutil.copytree(arch, bad)
        item = bad / "items" / "item-01.arc"
        blob = bytearray(item.read_bytes())
        blob[100] ^= 0x5A
        item.write_bytes(bytes(blob))
        with self.assertRaises(DamagedRecord):
            self.store.retire_witnesses(bad, self.expected)
        with closing(self.store.connect()) as db:
            self.assertEqual(db.execute("SELECT count(*) FROM witnesses").fetchone()[0], 3)

    def test_repair_from_archive_after_retire(self):
        arch = self.root / "arch"
        self.store.export_archive("b", self.names, arch)
        self.assertEqual(self.store.retire_witnesses(arch, self.expected), 3)

        # Damage alpha, then try a corrupted archive copy first.
        with self.store.writer() as db:
            damage(db, "alpha", b"corrupted-alpha")
        bad_copy = self.root / "repair-bad-copy"
        shutil.copytree(arch, bad_copy)
        item = bad_copy / "items" / "item-00.arc"
        blob = bytearray(item.read_bytes())
        blob[5000] ^= 0x01
        item.write_bytes(bytes(blob))
        with self.assertRaises(DamagedRecord):
            self.store.repair_from_archive("alpha", bad_copy, self.expected)
        with closing(self.store.connect()) as db:
            self.assertEqual(
                db.execute("SELECT payload FROM records WHERE name='alpha'").fetchone()[0],
                b"corrupted-alpha",
            )

        # Good archive repairs without rebuilding the witness.
        revision, payload = self.store.repair_from_archive("alpha", arch, self.expected)
        self.assertEqual((revision, payload), (1, self.payloads["alpha"]))
        self.assertEqual(self.store.read("alpha"), (1, self.payloads["alpha"]))
        self.assertIsNone(self.store.ticket("alpha"))
        with self.store.writer() as db:
            damage(db, "alpha", b"again")
        with self.assertRaises(DamagedRecord):
            self.store.ticket("alpha")

        # Healthy target is StaleRepair.
        with self.assertRaises(StaleRepair):
            self.store.repair_from_archive("beta", arch, self.expected)
        # Target absent from the archive is DamagedRecord.
        with self.assertRaises(DamagedRecord):
            self.store.repair_from_archive("ghost", arch, self.expected)

    def test_repair_from_old_archive_is_stale_after_overwrite(self):
        arch = self.root / "old-arch"
        self.store.export_archive("old", self.names, arch)
        self.store.put("gamma", b"gamma-revision-2")
        with self.assertRaises(StaleRepair):
            self.store.repair_from_archive("gamma", arch, self.expected)
        # Online body untouched.
        self.assertEqual(self.store.read("gamma"), (2, b"gamma-revision-2"))

    def test_damaged_export_does_not_disturb_existing_archive(self):
        good = self.root / "good"
        self.store.export_archive("good", ["alpha"], good)
        with self.store.writer() as db:
            damage(db, "alpha", b"unverifiable")
        with self.assertRaises(DamagedRecord):
            self.store.export_archive("bad", ["alpha"], self.root / "bad-dir")
        restored = Store.read_archive(good, {"alpha": (1, digest(self.payloads["alpha"]))})
        self.assertEqual(restored["alpha"], (1, self.payloads["alpha"]))

    def test_subprocess_kill_resumes_original_revisions(self):
        work = self.root / "crash"
        work.mkdir()
        db = work / "crash.sqlite"
        lib = db.parent
        arch = work / "arch"
        names = [f"n{i}" for i in range(8)]
        payloads = {n: bytes((k * 31 + i) & 0xFF for k in range(8192))
                    for i, n in enumerate(names)}
        s = Store(db)
        for n in names:
            s.put(n, payloads[n])
        expected_old = {n: (1, digest(p)) for n, p in payloads.items()}

        ready = work / "ready.json"
        log = work / "pause.log"
        proc = subprocess.Popen(
            [sys.executable, "-B", __file__, "archive-pause", str(db), "crash-batch",
             json.dumps(names), str(arch), str(ready), str(log)],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        )
        try:
            deadline = time.monotonic() + 30
            while not ready.exists() and time.monotonic() < deadline:
                time.sleep(0.02)
            self.assertTrue(ready.exists())
            first = json.loads(ready.read_text())
            self.assertEqual(first, {"name": names[0], "revision": 1})

            # The paused archive cannot verify.
            with self.assertRaises(DamagedRecord):
                Store.read_archive(arch, expected_old)

            # Overwrite the last name several times while the child is paused.
            for i in range(6):
                s.put(names[-1], payloads[names[-1]][:-1] + bytes([i]))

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

        result_json = work / "expected.json"
        resume_log = work / "resume.log"
        run = subprocess.run(
            [sys.executable, "-B", __file__, "archive-resume", str(db), "crash-batch",
             json.dumps(names), str(arch), str(result_json), str(resume_log)],
            capture_output=True, text=True, timeout=60,
        )
        self.assertEqual(run.returncode, 0, run.stderr)
        resumed = {n: (int(v[0]), bytes.fromhex(v[1]))
                   for n, v in json.loads(result_json.read_text()).items()}
        # The original (pre-overwrite) revisions must be sealed.
        self.assertEqual(resumed, expected_old)
        restored = Store.read_archive(arch, resumed)
        for n in names:
            self.assertEqual(restored[n], (1, payloads[n]))
        # Duplicate progress notifications were delivered on resume.
        notes = resume_log.read_text().splitlines()
        self.assertEqual(notes, [f"notify {n} 1" for n in names])

        # The old archive now predates the overwritten last record, so it
        # cannot retire witnesses.
        s2 = Store(db)
        with self.assertRaises(StaleRepair):
            s2.retire_witnesses(arch, resumed)

        # Seal and retire the latest whole group (last name is at revision 7).
        arch_latest = work / "arch-latest"
        latest_expected = s2.export_archive("crash-latest", names, arch_latest)
        self.assertEqual(latest_expected[names[-1]][0], 7)
        self.assertEqual(s2.retire_witnesses(arch_latest, latest_expected), 8)

        # Damage a non-overwritten record and recover it in a fresh process
        # directly from the retired archive; no local witness is rebuilt.
        target = names[3]
        with s2.writer() as dbw:
            damage(dbw, target, b"post-retire-damage")
        latest_json = work / "latest-expected.json"
        latest_json.write_text(json.dumps(
            {n: [rev, dig.hex()] for n, (rev, dig) in latest_expected.items()},
            sort_keys=True,
        ))
        repair_result = work / "repair.txt"
        repaired = subprocess.run(
            [sys.executable, "-B", __file__, "archive-repair", str(db), target,
             str(arch_latest), str(latest_json), str(repair_result)],
            capture_output=True, text=True, timeout=60,
        )
        self.assertEqual(repaired.returncode, 0, repaired.stderr)
        self.assertTrue(repair_result.read_text().startswith("OK 1 8192"))
        self.assertEqual(Store(db).read(target), (1, payloads[target]))
        # Archive repair does not recreate the witness: re-damage -> ticket fails.
        with Store(db).writer() as dbw:
            damage(dbw, target, b"redamaged")
        with self.assertRaises(DamagedRecord):
            Store(db).ticket(target)


def _worker_pause(db, export_id, names_json, directory, ready_file, log_file):
    names = json.loads(names_json)
    Path(log_file).write_text("")

    def progress(name, revision):
        with open(log_file, "a") as log:
            log.write(f"notify {name} {revision}\n")
        Path(ready_file).write_text(json.dumps({"name": name, "revision": revision}))
        while True:
            time.sleep(3600)

    Store(db).export_archive(export_id, names, directory, progress=progress)


def _worker_resume(db, export_id, names_json, directory, result_file, log_file):
    names = json.loads(names_json)
    notes = []

    def progress(name, revision):
        notes.append((name, revision))
        with open(log_file, "a") as log:
            log.write(f"notify {name} {revision}\n")

    expected = Store(db).export_archive(export_id, names, directory, progress=progress)
    Path(result_file).write_text(json.dumps(
        {n: [rev, dig.hex()] for n, (rev, dig) in expected.items()}, sort_keys=True))


def _worker_repair(db, name, directory, expected_file, result_file):
    raw = json.loads(Path(expected_file).read_text())
    expected = {n: (int(v[0]), bytes.fromhex(v[1])) for n, v in raw.items()}
    revision, payload = Store(db).repair_from_archive(name, directory, expected)
    Path(result_file).write_text(f"OK {revision} {len(payload)}")


if __name__ == "__main__":
    if len(sys.argv) >= 2 and sys.argv[1].startswith("archive-"):
        command = sys.argv[1]
        if command == "archive-pause":
            _worker_pause(*sys.argv[2:8])
        elif command == "archive-resume":
            _worker_resume(*sys.argv[2:8])
        elif command == "archive-repair":
            _worker_repair(*sys.argv[2:7])
        else:
            raise SystemExit(f"unknown worker command {command}")
    else:
        unittest.main(verbosity=2)
