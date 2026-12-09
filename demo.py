"""Exercise repair and process termination on synthetic records."""

import os
import subprocess
import sys
import tempfile
from contextlib import closing
from pathlib import Path

from store import DamagedRecord, StaleRepair, Store


def damage(db, name):
    db.execute("UPDATE records SET payload = ? WHERE name = ?", (b"damaged", name))


def crash_writer(store, path):
    # Keep a live reader pinned so the child cannot checkpoint its committed WAL.
    with closing(store.connect()) as reader:
        reader.execute("BEGIN")
        reader.execute("SELECT count(*) FROM records").fetchone()
        result = subprocess.run([sys.executable, "-B", __file__, "crash", str(path)], check=False)
        if result.returncode != 77 or Path(f"{path}-wal").stat().st_size <= 32:
            raise RuntimeError("child did not leave committed WAL frames")
        return Store(path).read("scan")


def main():
    with tempfile.TemporaryDirectory() as temporary:
        path = Path(temporary) / "records.sqlite"
        store = Store(path)
        assert crash_writer(store, path) == (1, b"original")
        with store.writer() as db:
            damage(db, "scan")
        try:
            store.read("scan")
        except DamagedRecord:
            pass
        else:
            raise AssertionError("damage went undetected")
        first = store.ticket("scan")
        assert store.repair(first) == (1, b"original")
        with store.writer() as db:
            damage(db, "scan")
        stale = store.ticket("scan")
        store.put("scan", b"replacement")
        try:
            store.repair(stale)
        except StaleRepair:
            pass
        else:
            raise AssertionError("stale repair accepted")
        assert store.read("scan") == (2, b"replacement")
        print("WAL reopen: revision 1 survived exit 77; uncommitted damage rolled back")
        print("Revision 1 repaired; stale ticket rejected; revision 2 replacement preserved")


if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] == "crash":
        child_store = Store(sys.argv[2])
        child_store.put("scan", b"original")
        with child_store.writer() as writer:
            damage(writer, "scan")
            os._exit(77)
    else:
        main()
