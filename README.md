# Revision-bound WAL repair, byte-level patches, sealed archives and standby failover

`Store` is a named binary record store in SQLite WAL mode. Every record carries
a revision, a SHA-256 digest of its body and a same-revision witness in the
`witnesses` table. `Store.read()` detects payload corruption; `ticket()` plus
`repair()` restore a damaged current payload from the local witness while the
record still matches the ticket. A new `put()` increments the revision and
replaces record and witness atomically.

## Chunked streaming hand-over

A collection device can hand a large record over in fixed-size chunks and a
verifier can drain a committed record piece by piece — neither side ever holds
the whole body in memory, so a 64 MiB record changes hands inside a small
constant RSS budget:

```python
new_revision = store.put_stream(
    name, base_revision,                      # revision the device saw (0 = new name)
    chunks,                                   # one-shot iterable of bytes chunks
    size=size,                                # declared total length
    expected_digest=sha256_of_the_whole_body, # 32 bytes
)

with store.open_stream(name) as (revision, body):
    while chunk := body.read(256 * 1024):     # 1 byte .. 256 KiB per call
        ...
```

Semantics:

* `put_stream` accepts names of 1–128 UTF-8 bytes, bodies of 1 byte to 64 MiB
  and chunks of 1 byte to 256 KiB.  The source may pause or fail at any point;
  its own exceptions propagate unchanged.  Bad arguments, a non-writable role,
  illegal chunks or a length mismatch raise `ValueError`; a body whose SHA-256
  differs from `expected_digest` raises `DamagedRecord`.  Only a stream that
  reaches EOF at exactly `size` with a matching digest may commit.
* While the source is paused, `read()`, `put()` and `patch()` keep serving:
  the input is spooled to a private staging file with no database lock held.
  The commit re-judges `base_revision` against the authoritative revision at
  that instant and raises `StaleRepair` on a mismatch.  Uncommitted input is
  invisible to readers; a disconnect, a rejection or a force-stop before the
  commit leaves every confirmed result untouched.
* A successful commit is one atomic full replacement — body, digest, revision
  and same-revision witness take effect together, an immediate force-stop
  reopens cleanly, and older edit sheets are invalidated exactly as with
  `put()`.  The body crosses into the database through SQLite's incremental
  BLOB API over zeroblob-reserved rows (the records row carries a
  `zeroblob(32)` placeholder digest so the zeroblob fast path applies; the
  authoritative digest lives in `record_heads`, which every read path
  prefers via `COALESCE`).
* `open_stream` pins one committed revision in a read transaction and
  independently re-hashes the ENTIRE body against the stored digest before
  handing anything out: a missing name raises `KeyError`, a damaged body
  raises `DamagedRecord` while entering the context — even with a healthy
  witness or damage confined to the last chunk.  The pinned snapshot keeps
  the verified revision readable to its end even if other processes
  overwrite the name; readers that open later see the new revision.  Bodies
  in pre-sidecar libraries are served the same way.

## Pausable retained verification views and WAL reclamation

A verifier that pauses halfway through a 48 MiB record would otherwise pin
the WAL: while its read snapshot stays open, no checkpoint can truncate the
log and the directory grows without bound.  `open_stream(name, retained=True)`
hands out a *pausable* view instead, and `Store.checkpoint()` lets operations
reclaim the WAL underneath it:

```python
with store.open_stream(name, retained=True) as (revision, body):
    while chunk := body.read(256 * 1024):   # 1 byte .. 256 KiB per call
        ...                                  # may pause here arbitrarily

store.checkpoint()                            # truncates the WAL; returns None
```

Semantics:

* Retained views are only for writable libraries, names of 1–128 UTF-8 bytes
  and bodies of 1 byte to 64 MiB, and at most four may be open per library at
  once; any of these violations, or a non-writable role, raises `ValueError`.
  Entering the context selects the then-current committed revision and
  re-verifies the WHOLE body against the stored digest before handing out
  `(revision, body)` — `KeyError`, `DamagedRecord`, read-size and EOF
  conventions are exactly as with the default `open_stream()`.
* The verified body is spooled to a shared on-disk copy (one per
  `(name, revision)`, shared by every view of that revision) and the read
  snapshot is released before anything is handed out.  The view then reads
  from its own file descriptor, so no later commit and no WAL reclamation
  can change its remaining bytes, and a paused view holds no database
  transaction at all.  Bytes already handed out by `read()` immediately stop
  counting.  Closing the view — or the owning process exiting, even by
  force-stop — releases it (its lock-file flock is reaped by any other
  process); views held by other processes stay valid.
* One library retains at most 64 MiB of not-yet-read OLD revision bodies.
  The current revision never counts, and a byte still needed by several
  views of one revision counts only once.  `put()`, `put_stream()` and
  `patch()` — after their own commit checks — add the still-unread part of
  the revision they are about to supersede to that total and raise
  `RetentionFull` when it would exceed the budget: the current body,
  revision, witness and delivery progress are all left untouched and no
  delivery item is produced.  Reading or closing views frees budget, so the
  same write can simply be retried; a `patch()` paused inside `ready()`
  reserves nothing and is judged from live state only when it resumes.
* `Store.checkpoint()` returns `None` once it has reclaimed the library's
  WAL.  With no ordinary stream reader mid-read, no write transaction
  committing and every retained view paused (not reading or closing), the
  reclamation completes.  Normal writes, delivery and the default
  `open_stream()` keep their original behavior, and a 48 MiB or 32 MiB
  retained read in a fresh process stays within a 24 MiB peak-RSS increase.

## Byte-level patches with range-conflict merging

Two proofreaders editing different byte ranges of the same record no longer
clobber each other by round-tripping a full `put()` body. `patch()` submits
only the changed bytes and merges non-conflicting edits:

```python
new_revision = store.patch(
    "doc",
    base_revision,                                  # revision the editor saw
    [(offset, before, after), ...],                 # 1-16 equal-length edits
    ready=lambda: ...,                              # optional, may block
)
```

Semantics:

* Records from 1 byte to 16 MiB are patchable. Each edit is a
  `(offset, before, after)` tuple of equal-length, non-empty `bytes`; offsets
  are zero-based, edits may arrive out of order but their ranges must not
  overlap or run past the body, and the total edited length is at most 64 KiB.
  Bad arguments, or a library that is not writable, raise `ValueError`; an
  unknown name raises `KeyError`.
* `base_revision` must be a positive revision the editor observed. A base
  newer than the current revision, lagging more than 32 revisions, or older
  than the name's most recent full `put()` (or a body taken over from the
  standby) raises `StaleRepair`. After the base revision, any successful edit
  that touched one of this sheet's bytes — even bytes later changed back to
  their original value — also raises `StaleRepair`; a current byte that does
  not equal `before` is refused the same way. Edits confined to other ranges
  merge, and adjacent (non-overlapping) byte ranges are accepted together.
* A healthy body or same-revision witness that cannot be authenticated raises
  `DamagedRecord`. Every rejection leaves the body, revision and witnesses
  untouched.
* Each success increments the revision by one and atomically installs the new
  body, the new digest and a new witness that can independently repair the
  whole body — including bytes inside the just-edited ranges. The byte
  changes use SQLite's incremental BLOB API through small sidecar revision
  rows, so patching a few KiB of a 16 MiB record dirties only the touched
  pages: the total logical size of ordinary files in the library directory
  grows by well under 2 MiB even after ten edits with a reader pinned on the
  original snapshot.
* `ready()` is called at most once, only the first time the publish
  conditions hold, after the small edit sheet is durable but while readers
  still see the old revision; other reads and disjoint edits continue during
  the callback. The conditions are re-judged from live state at publish time,
  and an exception raised by the callback propagates unchanged. A force-stop
  inside `ready()` leaves the old revision as the latest visible state (the
  uncommitted sheet is discarded on reopen); a force-stop after a successful
  return preserves the complete new revision. Names written before patch
  support (no recorded edit history) become editable from their current
  revision.
* `read()`, `ticket()` and `repair()` keep their original behavior — repair
  restores damaged edited bytes without moving the revision — and archives and
  source/standby sync continue to work within their own size limits.

## Two-party revision delivery

Two verifier parties that poll a record only occasionally would otherwise
miss intermediate revisions: after two quick edits, `read()` only shows the
latest.  One name per library can instead be placed under delivery
supervision, giving both parties an independent, in-order pickup queue of
every confirmed revision:

```python
store.enable_delivery("doc", ["qa-a", "qa-b"])     # current revision = first item

item = store.next_delivery("doc", "qa-a")          # (revision, payload) or None
store.ack_delivery("doc", "qa-a", item[0])         # confirm exactly that item
```

Semantics:

* `enable_delivery(name, consumers)` binds one existing name (1–128 UTF-8
  bytes, payload 1 byte to 8 MiB) to exactly two distinct 1–32 byte ASCII
  consumer names and returns `None`.  The revision current at enable time is
  both parties' first item.  Only one name per library may be bound;
  retrying with the same name and the same two parties is a no-op that never
  resets progress.  Bad parameters, a non-writable role or a conflicting
  binding raise `ValueError`, an unknown name raises `KeyError`, and a
  payload that fails verification raises `DamagedRecord`.
* Every successful `put()`, `patch()` and `put_stream()` on the bound name
  adds exactly one item — including revisions whose payload is identical to
  the previous one.  `repair()` of the same revision adds none.  Ordinary
  `read()` still returns the latest commit, and unbound names work exactly
  as before.
* `next_delivery(name, consumer)` returns the consumer's oldest unconfirmed
  `(revision, payload)`, or `None` when caught up.  Repeated calls return
  the same revision with its original payload even after later commits; the
  body is reconstructed from the live record plus compact reverse deltas
  (a patch's overwritten ranges, a replacement's previous body) and verified
  against the item's original digest on every pickup — failure raises
  `DamagedRecord`.  Pickup needs no held connection between calls.
* `ack_delivery(name, consumer, revision)` durably confirms exactly the
  consumer's next item and returns `None`; retrying the most recent
  confirmation is a no-op, while skipped, out-of-order or unknown
  confirmations and unbound names/consumers raise `ValueError`.  One party's
  progress never moves the other's, and a returned confirmation survives an
  immediate force-stop.
* At most 16 revisions not yet confirmed by BOTH parties may be outstanding.
  A write that would take effect while the queue is full fails with
  `DeliveryFull` and changes nothing — the current revision does not move
  and no queue side effect is left behind.  One party's confirmations alone
  never free a slot.  For `patch()` the capacity is judged at publish time,
  so a sheet paused inside `ready()` neither publishes nor reserves a slot
  (other verifications and legal writes proceed meanwhile), and the updated
  payload must stay within the 1 byte – 8 MiB delivery range.
* A committed write and its queue item are durable together, so a
  force-stop right after a write or a confirmation reopens with both the
  current record and every pending item intact.  Because queued revisions
  are stored as reverse deltas rather than full copies, sixteen pending
  4 KiB edits of an 8 MiB record grow the library directory by well under
  4 MiB, and repeated full 2 MiB replacements (each confirmed by both
  parties before the next) keep the directory at a steady size.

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
with promotion. `test_patch.py` covers byte-level patching: edit validation,
disjoint/adjacent merging, touch-and-revert and stale-base rejection, the
32-revision window, full-`put`/takeover floors, the paused-`ready()` merge
window, the library growth budget, SIGKILL before and after publishing, and
ticket/repair restoration of damaged edited bytes. `test_stream.py` covers the
chunked hand-over: argument/chunk validation, commit-time base-revision
judgment, source disconnects, witness repair of streamed records, edit-sheet
invalidation, bounded verified reads pinned to one revision, a paused device
racing concurrent `put()`/`patch()` calls, SIGKILL mid-stream, a 64 MiB commit
and streamed read in separate processes under a 24 MiB RSS budget, and
tail-damaged legacy libraries. `test_delivery.py` covers the two-party
delivery queue: enable/next/ack validation, independent in-order pickup,
item production by every write path, the 16-pending capacity gate and
`DeliveryFull`, delivery size limits, repair producing no items, SIGKILL
durability of writes and confirmations, and both acceptance scenarios with
their library-directory growth budgets. `test_retained.py` covers the
pausable retained views: validation and role/size/fan-out limits, damaged
bodies, shared per-revision copies, the 64 MiB retention budget and
`RetentionFull` (including the exact-headroom and read-to-free-budget
cases), WAL reclamation with `checkpoint()`, force-stop reaping, and the
multi-process acceptance scenario with its checkpoint latency, WAL-size,
RSS and directory budgets against a control library.
