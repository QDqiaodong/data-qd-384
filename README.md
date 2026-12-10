# Revision-bound WAL repair, sealed archives and standby failover

`Store` is a named binary record store in SQLite WAL mode. Every record carries
a revision, a SHA-256 digest of its body and a same-revision witness in the
`witnesses` table. `Store.read()` detects payload corruption; `ticket()` plus
`repair()` restore a damaged current payload from the local witness while the
record still matches the ticket. A new `put()` increments the revision and
replaces record and witness atomically.

## Source / standby replication

A whole library (up to 128 names of 1–128 UTF-8 bytes each, payloads up to
256 KiB) can be followed by a read-only standby over a single chain of
self-contained byte packets — the two stations only ever exchange bytes:

```python
source = Store("/station-a/records.sqlite")          # fresh library: source
standby = Store("/station-b/records.sqlite", standby=True)  # empty replica

cut1, packet1 = source.make_delta()                  # first packet: base=None
standby.apply_delta(packet1, ready=lambda: ...)      # publishes cut1

cut2, packet2 = source.make_delta(cut1)              # continues from cut1
standby.apply_delta(packet2)                         # returns cut2

source.seal_source()                                 # permanent end of writes
cut3, packet3 = source.make_delta(cut2)              # the final packet
standby.apply_delta(packet3)
standby.promote(cut3)                                # now independently writable
```

Semantics:

* Roles persist in the library: a fresh library is a writable source,
  `standby=True` creates an empty standby, and reopening keeps the stored
  role (`standby=True` on a non-standby raises `ValueError`). `put()`,
  `repair()`, `repair_from_archive()` and `retire_witnesses()` only succeed
  in a writable role; a following standby or a sealed source raises
  `ValueError`.
* `make_delta(base)` returns `(cut, packet)`. Each new packet advances the
  chain to the complete committed state at some instant of the call and
  carries, self-contained, the records changed since `base` (name, revision,
  payload, original digest and the same-revision witness state). The chain
  state lives in a sidecar `<path>.sync` database, so issuing a packet never
  needs the library write lock: a hovering uncommitted writer neither blocks
  nor leaks into a packet, and a pinned old reader does not matter either.
  Re-requesting with the just-issued packet's own base returns the identical
  `(cut, packet)` even after more writes or a reopen; any other base raises
  `ValueError`. A library outside the sync scope (more than 128 names, a
  129-byte name, a payload over 256 KiB) makes new packets raise `ValueError`
  while the already issued packet stays retryable.
* `apply_delta(packet, ready=None)` stages the new point durably, invokes
  `ready()` exactly once while readers still see the previous point, and
  publishes only after the callback returns. A force-stop while `ready()`
  is blocked therefore reopens on the old point; re-applying the same packet
  finishes publishing without invoking `ready()` again. Re-applying the most
  recently accepted packet returns its cut with no callback. Packets from
  another source, out of order, truncated or altered raise `ValueError` and
  leave the current read point untouched. The standby keeps every record's
  name, revision, payload, original digest and same-revision witness state,
  so `read()`/`ticket()` detect damage exactly as on the source, and a
  witness retired on the source stays missing (never fabricated).
* `seal_source()` permanently stops source writes (safe to retry, survives
  force-stops). The next `make_delta` issues the final packet, reflecting
  every write confirmed before the seal; afterwards only that packet's own
  retry is allowed. `promote(cut)` succeeds only with the final packet's
  cut once it is accepted and published — a normal packet's point cannot be
  promoted even if sealing changed no record. Promotion is retryable with
  the same cut, survives reopening, and afterwards the library writes
  independently with revisions continuing from the accepted ones.
* `make_delta`/`seal_source` are mutually serialized, as are
  `apply_delta`/`promote`.

## Sealed archives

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
reclamation, and archive-backed repair. `test_sync.py` covers the source /
standby packet chain: identical retries, rejection of foreign/out-of-order/
truncated/altered packets, crash-safe staging across SIGKILL, the hovering
uncommitted writer during a packet fetch, sealing, and final-packet failover
with promotion.
