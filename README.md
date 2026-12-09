# Revision-bound WAL repair

Store named binary records in SQLite WAL mode with a SHA-256 digest and a same-revision witness. `Store.read()` detects payload corruption. An operator can obtain a `ticket()` after validating the witness, then `repair()` restores the payload only while the record still matches the ticket. A new write increments the revision and replaces the record and witness atomically. The repair rechecks the witness under the same write lock used for the update.

Python 3.11 with the standard-library `sqlite3` module and SQLite WAL support. The synthetic demo uses a temporary database and injects record-level damage through SQL. It does not modify SQLite page bytes. A child commits one revision, begins a second transaction and exits without closing SQLite. A pinned reader keeps the committed frames in the WAL while a new connection verifies recovery.

```sh
python3 -B -m unittest -v
python3 -B demo.py
```

The demo reports that revision 1 survived exit 77 and the uncommitted damage rolled back. It then repairs revision 1, rejects a stale ticket, and keeps the revision 2 replacement.
