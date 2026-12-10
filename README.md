# Revision-bound WAL repair and sealed archives

`Store` is a named binary record store in SQLite WAL mode. Every record carries
a revision, a SHA-256 digest of its body and a same-revision witness in the
`witnesses` table. `Store.read()` detects payload corruption; `ticket()` plus
`repair()` restore a damaged current payload from the local witness while the
record still matches the ticket. A new `put()` increments the revision and
replaces record and witness atomically.

In addition, `Store` can seal a deterministic group of revisions into a
dedicated archive directory on an external disk:

```python
expected = store.export_archive(
    "batch-2026-12-10",          # export_id binds (names, directory)
    ["a", "b", "c"],             # 1..8 distinct existing names, delivery order
    "/var/archive/batch-2026-12-10",
    progress=lambda name, rev: ...,   # optional; may block; may repeat on resume
)
# expected == {"a": (revision, sha256(payload)), ...}  (32-byte digests)

# Verify from the archive disk alone (no online library is opened):
bodies = Store.read_archive("/var/archive/batch-2026-12-10", expected)

# After operations confirms the archive covers the live group, remove the
# local witness rows and reclaim the disk (returns rows actually retired):
removed = store.retire_witnesses("/var/archive/batch-2026-12-10", expected)

# Repair a damaged current record straight from a verified archive; the local
# witness is not rebuilt (a later re-damage still makes ticket() fail):
revision, payload = store.repair_from_archive(
    "a", "/var/archive/batch-2026-12-10", expected
)
```

Semantics:

* The whole name group is snapshotted in one read transaction before the first
  `progress` notification; every sealed item and the staging state are durable
  on the archive disk before notifications start. Killing the process while
  the first progress callback is blocked therefore lets the same
  `(export_id, names, directory)` call resume and complete the *original*
  revisions, re-notifying progress as needed.
* The completion manifest is published only after all progress callbacks
  return, so a paused/interrupted batch never passes `read_archive`.
* Same `export_id` with different names or directory raises `ValueError`;
  only one unfinished batch may exist per library (a different active id
  raises `RuntimeError`).
* Any archive that is incomplete or whose names, revisions, digests or bodies
  do not match the external checklist raises `DamagedRecord`; a failed export
  never touches already completed archives.
* `retire_witnesses` and `repair_from_archive` verify the archive first and
  then require the live `(revision, original digest)` group to match; online
  drift raises `StaleRepair` before any data changes. Retiring deletes the
  matching witnesses and runs VACUUM/checkpoint so the library directory
  shrinks immediately; retrying the same retirement returns `0`.

Python 3.11 with the standard-library `sqlite3` module and SQLite WAL support.
The synthetic demo uses a temporary database and injects record-level damage
through SQL. It does not modify SQLite page bytes. A child commits one
revision, begins a second transaction and exits without closing SQLite. A
pinned reader keeps the committed frames in the WAL while a new connection
verifies recovery.

```sh
python3 -B -m unittest -v
python3 -B demo.py
```

The demo reports that revision 1 survived exit 77 and the uncommitted damage
rolled back. It then repairs revision 1, rejects a stale ticket, and keeps the
revision 2 replacement. `test_archive.py` covers export/resume across SIGKILL,
independent verification, corruption rejection, witness retirement with disk
reclamation, and archive-backed repair.
