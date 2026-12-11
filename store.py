"""A SQLite WAL record store with revision-bound repair evidence.

Large records can also change hands without ever materializing in memory:
``Store.put_stream(name, base_revision, chunks, *, size, expected_digest)``
commits a body of up to 64 MiB delivered as a one-shot stream of chunks of
up to 256 KiB, spooling the input to a private staging file while other
reads and writes continue, and publishing body, digest, revision and
same-revision witness as one atomic replacement once the stream reaches
EOF at exactly the declared size with a matching SHA-256 and the base
revision still matches the authoritative one.  ``Store.open_stream(name)``
pins one committed revision in a read snapshot, independently re-verifies
the whole body against the stored digest before handing anything out, and
then yields a bounded ``read(n)`` reader that keeps serving the verified
revision even if other processes overwrite the name.

A verifier that pauses mid-read would otherwise pin the WAL forever:
``Store.open_stream(name, retained=True)`` instead spools the verified body
to a shared on-disk copy and releases the read snapshot before handing
anything out, so a paused view never blocks WAL reclamation and
``Store.checkpoint()`` can truncate the WAL while readers are paused.  A
library retains at most 64 MiB of not-yet-read OLD revision bodies (the
current revision never counts, and a byte still needed by several views of
one revision counts once); ``put``/``put_stream``/``patch`` judge after
their own commit checks whether the revision they supersede still has
unread retained bytes and refuse with ``RetentionFull`` -- changing nothing
-- when the budget would be exceeded, so the write can simply be retried
once readers advance or views close.  A view is released on close or when
its process dies (its lock-file flock is reaped by any other process);
views held by other processes stay valid.

Two proofreaders can edit different byte ranges of the same record through
``Store.patch(name, base_revision, edits, *, ready=None)`` instead of
round-tripping a full replacement body.  A patch carries only the changed
``(offset, before, after)`` bytes; disjoint ranges merge across concurrent
editors while any byte touched by a later revision (even if changed back)
rejects the older sheet with ``StaleRepair``.  The revision, digest and a
full same-revision repair witness advance together, the byte changes go
through SQLite's incremental BLOB API so a small edit never rewrites a
16 MiB body, and the durable-staging/``ready()``/publish sequence makes an
in-progress patch invisible until it commits.

In addition to the original revision-bound witness repair, the store can
seal a consistent point-in-time group of revisions into a dedicated archive
directory on an external disk.  The archive is self-verifying:

* ``export_archive`` snapshots the whole name group in one read transaction
  before the first ``progress`` notification and stages every sealed item
  durably before notifications start, so a SIGKILL while the first progress
  callback is blocked leaves enough state to resume the *same* revisions.
* ``read_archive`` verifies an archive entirely from disk plus an external
  ``{name: (revision, digest)}`` checklist, without opening the online DB.
* ``retire_witnesses`` removes the local witness rows only after the archive
  and the live revisions/digests both match the checklist, then reclaims the
  freed pages.
* ``repair_from_archive`` restores a damaged current payload from a verified
  archive without rebuilding the local witness.

One record per library can additionally be placed under two-party delivery
supervision (``Store.enable_delivery(name, consumers)``).  Every confirmed
revision of that name -- starting with the revision current at enable time
and continuing with every successful ``put``/``patch``/``put_stream`` --
becomes one queue item that each of the two bound consumers must pick up
independently and in order through ``Store.next_delivery(name, consumer)``
and confirm through ``Store.ack_delivery(name, consumer, revision)``.  Items
are reconstructed from the live record plus compact reverse deltas, verified
against their original digests on every pickup, and at most 16 revisions not
yet confirmed by BOTH parties may be outstanding: a write that would take
effect with a full queue is refused with ``DeliveryFull`` and changes
nothing.

The store also replicates a whole library (up to 128 names of 1-128 UTF-8
bytes each, payloads up to 256 KiB) from a writable source to a read-only
standby over a single self-contained byte-packet chain:

* ``Store(path, standby=True)`` creates an empty standby; a fresh library
  defaults to a source and reopening keeps the stored role.
* ``make_delta(base=None)`` on the source returns ``(cut, packet)``; each
  new packet advances the chain to the complete committed state at some
  instant of the call, and re-requesting with the just-issued packet's own
  base returns the identical ``(cut, packet)``.
* ``apply_delta(packet, ready=None)`` on the standby stages the new point
  durably, calls ``ready()`` once while readers still see the old point,
  and publishes only after the callback returns.
* ``seal_source()`` permanently stops source writes; the next issued
  packet is the final one, and only a standby that accepted that final
  packet can ``promote(cut)`` to an independent writable library.
"""

import fcntl
import hashlib
import hmac
import json
import os
import sqlite3
import struct
import tempfile
import threading
import time
from contextlib import closing, contextmanager
from dataclasses import dataclass
from pathlib import Path


MAX_ARCHIVE_NAMES = 8
MAX_PAYLOAD_BYTES = 256 * 1024

# Byte-level patch (Store.patch) limits.
MAX_PATCH_PAYLOAD_BYTES = 16 * 1024 * 1024
MAX_PATCH_EDITS = 16
MAX_PATCH_TOTAL_BYTES = 64 * 1024
MAX_PATCH_AGE = 32

# Chunked streaming hand-over (Store.put_stream / Store.open_stream) limits.
MAX_STREAM_NAME_BYTES = 128
MAX_STREAM_CHUNK_BYTES = 256 * 1024
MAX_STREAM_PAYLOAD_BYTES = 64 * 1024 * 1024
_STREAM_COPY_CHUNK = 1024 * 1024

# Pausable retained verification views (Store.open_stream(retained=True)).
# A retained view reads from a private on-disk copy of one committed revision
# instead of pinning a WAL snapshot, so operations can reclaim the WAL while
# readers are paused.  The library retains at most MAX_RETAINED_BYTES of
# not-yet-read OLD revision bodies; the current revision never counts.
MAX_RETAINED_NAME_BYTES = 128
MAX_RETAINED_PAYLOAD_BYTES = 64 * 1024 * 1024
MAX_RETAINED_VIEWS = 4
MAX_RETAINED_BYTES = 64 * 1024 * 1024

# Whole-library sync (source -> standby packet chain) limits.
MAX_SYNC_NAMES = 128
MAX_SYNC_NAME_BYTES = 128

# Two-party delivery queue (Store.enable_delivery / next_delivery /
# ack_delivery) limits.
MAX_DELIVERY_NAME_BYTES = 128
MAX_DELIVERY_PAYLOAD_BYTES = 8 * 1024 * 1024
MAX_DELIVERY_PENDING = 16
MAX_DELIVERY_CONSUMER_BYTES = 32

ROLE_SOURCE = "source"
ROLE_STANDBY = "standby"
ROLE_PRIMARY = "primary"

_PACKET_MAGIC = b"QDP1"
_PACKET_FORMAT = "qd-sync-packet/1"
_STATE_SYNCING = "syncing"
_STATE_PUBLISHED = "published"

STATE_FILE = "archive-batch-state.json"
MANIFEST_FILE = "archive-manifest.json"
ITEMS_DIR = "items"
FORMAT_STATE = "qd-archive-state/1"
FORMAT_MANIFEST = "qd-archive-manifest/1"
ITEM_MAGIC = b"QDA1"


class DamagedRecord(Exception):
    pass


class StaleRepair(Exception):
    pass


class DeliveryFull(Exception):
    pass


class RetentionFull(Exception):
    pass


@dataclass(frozen=True)
class Ticket:
    name: str
    revision: int
    observed: bytes
    digest: bytes


class _StreamReader:
    """Bounded ordered reader over one verified record snapshot.

    Wraps an open read-only incremental BLOB whose transaction stays pinned
    by ``Store.open_stream`` for the whole context.  Each ``read(n)``
    requests between 1 byte and 256 KiB and returns up to ``n`` bytes in
    order, ``b""`` once the body is exhausted.
    """

    def __init__(self, blob):
        self._blob = blob
        self._closed = False

    def read(self, n):
        if isinstance(n, bool) or not isinstance(n, int) \
                or not 1 <= n <= MAX_STREAM_CHUNK_BYTES:
            raise ValueError("stream reads must request 1 byte to 256 KiB")
        if self._closed:
            raise ValueError("the stream reader is closed")
        return self._blob.read(n)

    def close(self):
        self._closed = True


class _RetainedReader:
    """Bounded ordered reader over one retained on-disk copy of a revision.

    A retained view serves bytes from a private open file descriptor on the
    shared per-(name, revision) copy, so a paused view holds NO database
    transaction and never blocks WAL reclamation.  Each ``read(n)`` (1 byte
    to 256 KiB) returns up to ``n`` bytes in order and ``b""`` at the end;
    every handed-out byte immediately stops counting against the library's
    retention budget, and the new position is persisted so other processes
    can recompute the budget and so a force-stop leaves a consistent state.
    """

    def __init__(self, store, view_id, seg_key, seg_fd, lock_fd, lock_name, size):
        self._store = store
        self._view_id = view_id
        self._seg_key = seg_key
        self._seg_fd = seg_fd
        self._lock_fd = lock_fd
        self._lock_name = lock_name
        self._size = size
        self._pos = 0
        self._closed = False
        self._registry = None

    def read(self, n):
        if isinstance(n, bool) or not isinstance(n, int) \
                or not 1 <= n <= MAX_STREAM_CHUNK_BYTES:
            raise ValueError("stream reads must request 1 byte to 256 KiB")
        if self._closed:
            raise ValueError("the stream reader is closed")
        data = os.pread(self._seg_fd, min(n, self._size - self._pos), self._pos)
        if data:
            self._pos += len(data)
            if self._registry is None:
                self._registry = self._store._connect_registry(create=False)
            if self._registry is not None:
                self._registry.execute(
                    "UPDATE ret_views SET pos = ? WHERE view_id = ?",
                    (self._pos, self._view_id),
                )
        return data

    def close(self):
        if self._closed:
            return
        self._closed = True
        if self._registry is not None:
            self._registry.close()
            self._registry = None
        self._store._release_retained_view(
            self._view_id, self._seg_key, self._seg_fd,
            self._lock_fd, self._lock_name,
        )


def digest(payload):
    return hashlib.sha256(payload).digest()


def _fsync_directory(path):
    """Durably persist directory entry changes (rename/create/unlink)."""
    flags = os.O_RDONLY
    if hasattr(os, "O_DIRECTORY"):
        flags |= os.O_DIRECTORY
    fd = os.open(os.fspath(path), flags)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _atomic_write_bytes(path, data):
    """Write ``data`` to ``path`` atomically with durable contents."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=path.parent)
    tmp = Path(tmp_name)
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp, path)
        _fsync_directory(path.parent)
    except BaseException:
        try:
            tmp.unlink()
        except OSError:
            pass
        raise


def _atomic_write_json(path, value):
    _atomic_write_bytes(path, (json.dumps(value, ensure_ascii=False, sort_keys=True) + "\n").encode("utf-8"))


def _encode_item(name, revision, expected_digest, payload):
    name_bytes = name.encode("utf-8")
    if len(name_bytes) > 0xFFFF:
        raise ValueError("name too long")
    body = (
        ITEM_MAGIC
        + struct.pack(">H", len(name_bytes))
        + name_bytes
        + struct.pack(">Q", revision)
        + expected_digest
        + struct.pack(">Q", len(payload))
        + payload
    )
    return body + hashlib.sha256(body).digest()


def _decode_item(blob):
    """Return ``(name, revision, digest, payload)`` or raise DamagedRecord."""
    try:
        if len(blob) < len(ITEM_MAGIC) + 2 + 8 + 32 + 8 + 32:
            raise DamagedRecord("archive item truncated")
        offset = 0
        if blob[offset:offset + 4] != ITEM_MAGIC:
            raise DamagedRecord("archive item magic mismatch")
        offset += 4
        (name_len,) = struct.unpack(">H", blob[offset:offset + 2])
        offset += 2
        name_bytes = blob[offset:offset + name_len]
        if len(name_bytes) != name_len:
            raise DamagedRecord("archive item name truncated")
        name = name_bytes.decode("utf-8")
        offset += name_len
        (revision,) = struct.unpack(">Q", blob[offset:offset + 8])
        offset += 8
        item_digest = blob[offset:offset + 32]
        if len(item_digest) != 32:
            raise DamagedRecord("archive item digest truncated")
        offset += 32
        (payload_len,) = struct.unpack(">Q", blob[offset:offset + 8])
        offset += 8
        payload = blob[offset:offset + payload_len]
        if len(payload) != payload_len:
            raise DamagedRecord("archive item payload truncated")
        offset += payload_len
        trailer = blob[offset:offset + 32]
        if len(trailer) != 32 or offset + 32 != len(blob):
            raise DamagedRecord("archive item trailer truncated")
        if hashlib.sha256(blob[:offset]).digest() != trailer:
            raise DamagedRecord("archive item checksum mismatch")
        return name, revision, item_digest, payload
    except DamagedRecord:
        raise
    except (struct.error, UnicodeDecodeError, IndexError) as exc:
        raise DamagedRecord("unparseable archive item") from exc


def _normalize_expected(expected):
    """Validate the external checklist and return ``{name: (rev, digest)}``."""
    if not isinstance(expected, dict) or not expected:
        raise DamagedRecord("archive checklist must be a non-empty mapping")
    normalized = {}
    for name, value in expected.items():
        if not isinstance(name, str) or not name:
            raise DamagedRecord("archive checklist has an invalid name")
        if not isinstance(value, (tuple, list)) or len(value) != 2:
            raise DamagedRecord(f"archive checklist entry for {name!r} must be (revision, digest)")
        revision, item_digest = value
        if isinstance(revision, bool) or not isinstance(revision, int) or revision < 1:
            raise DamagedRecord(f"archive checklist revision for {name!r} is invalid")
        if isinstance(item_digest, str):
            try:
                item_digest = bytes.fromhex(item_digest)
            except ValueError as exc:
                raise DamagedRecord(f"archive checklist digest for {name!r} is not hex") from exc
        if not isinstance(item_digest, (bytes, bytearray)) or len(item_digest) != 32:
            raise DamagedRecord(f"archive checklist digest for {name!r} must be 32 bytes")
        normalized[name] = (revision, bytes(item_digest))
    if len(normalized) > MAX_ARCHIVE_NAMES:
        raise DamagedRecord("archive checklist covers more than 8 names")
    return normalized


def _validate_names(names):
    if isinstance(names, (str, bytes)):
        raise ValueError("names must be an ordered sequence of 1 to 8 distinct names")
    try:
        names = list(names)
    except TypeError as exc:
        raise ValueError("names must be an ordered sequence of 1 to 8 distinct names") from exc
    if not 1 <= len(names) <= MAX_ARCHIVE_NAMES:
        raise ValueError("names must contain between 1 and 8 entries")
    seen = set()
    for name in names:
        if not isinstance(name, str) or not name:
            raise ValueError("archive names must be non-empty strings")
        if name in seen:
            raise ValueError(f"duplicate archive name: {name!r}")
        seen.add(name)
    return list(names)


def _directory_key(directory):
    return os.path.realpath(os.path.abspath(os.fspath(directory)))


class Store:
    def __init__(self, path, standby=False):
        self.path = path
        self._sync_lock = threading.Lock()   # serializes make_delta / seal_source
        self._apply_lock = threading.Lock()  # serializes apply_delta / promote
        self._patch_lock = threading.Lock()  # serializes patch ready/publish phases
        with closing(self.connect()) as db:
            mode, = db.execute("PRAGMA journal_mode=WAL").fetchone()
            if mode != "wal":
                raise RuntimeError("SQLite WAL mode unavailable")
            db.executescript("""
                CREATE TABLE IF NOT EXISTS records (
                    name TEXT PRIMARY KEY, revision INTEGER NOT NULL,
                    payload BLOB NOT NULL, digest BLOB NOT NULL
                );
                CREATE TABLE IF NOT EXISTS witnesses (
                    name TEXT PRIMARY KEY, revision INTEGER NOT NULL, payload BLOB NOT NULL
                );
                CREATE TABLE IF NOT EXISTS archive_batches (
                    export_id TEXT PRIMARY KEY,
                    names TEXT NOT NULL,
                    directory TEXT NOT NULL,
                    status TEXT NOT NULL DEFAULT 'active',
                    created_at REAL NOT NULL,
                    completed_at REAL
                );
                CREATE TABLE IF NOT EXISTS store_meta (
                    key TEXT PRIMARY KEY, value TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS sync_state (
                    id INTEGER PRIMARY KEY CHECK (id = 1),
                    cut TEXT NOT NULL,
                    packet BLOB NOT NULL,
                    state TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS patch_state (
                    name TEXT PRIMARY KEY,
                    floor_revision INTEGER NOT NULL
                );
                CREATE TABLE IF NOT EXISTS patch_history (
                    name TEXT NOT NULL,
                    revision INTEGER NOT NULL,
                    start_off INTEGER NOT NULL,
                    end_off INTEGER NOT NULL,
                    PRIMARY KEY (name, revision, start_off, end_off)
                );
                CREATE TABLE IF NOT EXISTS patch_pending (
                    name TEXT PRIMARY KEY,
                    base_revision INTEGER NOT NULL,
                    edits BLOB NOT NULL
                );
                -- Mutable revision/digest bookkeeping lives in these small
                -- rows so a byte-level patch never has to scalar-update a row
                -- holding a multi-megabyte BLOB: doing so makes SQLite rewrite
                -- the whole overflow chain.  The columns inside records/
                -- witnesses stay in place as the fallback for libraries that
                -- predate these tables; COALESCE picks the sidecar when present.
                CREATE TABLE IF NOT EXISTS record_heads (
                    name TEXT PRIMARY KEY,
                    revision INTEGER NOT NULL,
                    digest BLOB NOT NULL
                );
                CREATE TABLE IF NOT EXISTS witness_heads (
                    name TEXT PRIMARY KEY,
                    revision INTEGER NOT NULL
                );
                -- Two-party delivery queue: one bound name per library, one
                -- queue item per confirmed revision of that name, and one
                -- progress row per bound consumer.  An item's delta is the
                -- REVERSE delta that turns this revision's payload back into
                -- the previous revision's payload (a full old body for
                -- put/put_stream, the touched byte ranges for a patch), so
                -- any queued revision can be reconstructed from the live
                -- record without storing per-revision copies.  Items are
                -- deleted as soon as BOTH consumers have confirmed them.
                CREATE TABLE IF NOT EXISTS delivery_state (
                    id INTEGER PRIMARY KEY CHECK (id = 1),
                    name TEXT NOT NULL,
                    consumer_a TEXT NOT NULL,
                    consumer_b TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS delivery_items (
                    name TEXT NOT NULL,
                    revision INTEGER NOT NULL,
                    digest BLOB NOT NULL,
                    delta BLOB,
                    PRIMARY KEY (name, revision)
                );
                CREATE TABLE IF NOT EXISTS delivery_progress (
                    name TEXT NOT NULL,
                    consumer TEXT NOT NULL,
                    acked_revision INTEGER NOT NULL,
                    PRIMARY KEY (name, consumer)
                );
            """)
            row = db.execute("SELECT value FROM store_meta WHERE key = 'role'").fetchone()
            if row is None:
                # A fresh library becomes a writable source by default;
                # standby=True creates an empty replica instead.  An existing
                # library without a stored role predates replication support
                # and keeps its original writable-source behavior.
                legacy = db.execute("SELECT 1 FROM records LIMIT 1").fetchone() is not None
                if standby and legacy:
                    raise ValueError("a non-empty existing library cannot become a standby")
                role = ROLE_SOURCE if legacy else (ROLE_STANDBY if standby else ROLE_SOURCE)
                with db:
                    db.execute("INSERT INTO store_meta VALUES ('role', ?)", (role,))
            elif standby and row[0] != ROLE_STANDBY:
                raise ValueError(f"this library's stored role is {row[0]!r}, not 'standby'")
            # A staged-but-unpublished sheet belongs to a patch call that no
            # longer exists (a process stopped inside its ready callback).  It
            # never became a revision, so drop it; the same name stays editable.
            with db:
                db.execute("DELETE FROM patch_pending")

    @staticmethod
    def _meta_in(db, key):
        row = db.execute("SELECT value FROM store_meta WHERE key = ?", (key,)).fetchone()
        return None if row is None else row[0]

    @staticmethod
    def _set_meta_in(db, key, value):
        db.execute(
            "INSERT INTO store_meta (key, value) VALUES (?, ?) "
            "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            (key, value),
        )

    def _meta(self, key):
        with closing(self.connect()) as db:
            return self._meta_in(db, key)

    def _role(self):
        return self._meta("role")

    @classmethod
    def _check_writable_in(cls, db):
        """Only a writable role may write: an unsealed source, or a standby
        that has been promoted.  Sealed sources and following standbys
        reject writes with ValueError."""
        role = cls._meta_in(db, "role")
        if role == ROLE_PRIMARY:
            return
        if role == ROLE_SOURCE and cls._meta_in(db, "sealed") is None:
            return
        raise ValueError("this library is not in a writable role")

    def _require_writable(self):
        with closing(self.connect()) as db:
            self._check_writable_in(db)

    def connect(self):
        db = sqlite3.connect(self.path, timeout=5)
        db.execute("PRAGMA synchronous=FULL")
        return db

    @contextmanager
    def writer(self):
        with closing(self.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            yield db

    def put(self, name, payload):
        self._require_writable()
        with self._retained_lock():
            with self.writer() as db:
                self._check_writable_in(db)
                delivery = self._delivery_enabled_in(db, name)
                if delivery and not 1 <= len(payload) <= MAX_DELIVERY_PAYLOAD_BYTES:
                    raise ValueError("delivery payloads must be 1 byte to 8 MiB")
                old_payload = None
                if db.execute("SELECT 1 FROM records WHERE name = ?", (name,)).fetchone() is None:
                    revision = 1
                else:
                    # The sidecar head, not the base table column, holds the
                    # authoritative revision once byte-level patches exist.
                    state = self.record(db, name)
                    revision = state[0] + 1
                    if delivery:
                        # The replaced body becomes the new item's reverse delta.
                        old_payload = bytes(state[1])
                if delivery:
                    self._require_delivery_slot_in(db, name)
                if revision > 1:
                    # Superseding the current revision turns it into an old
                    # one; its still-unread retained bytes must fit the budget.
                    self._check_retention_in(db, name, state[0], len(state[1]))
                body_digest = digest(payload)
                db.execute("REPLACE INTO records VALUES (?, ?, ?, ?)", (name, revision, payload, body_digest))
                db.execute("REPLACE INTO witnesses VALUES (?, ?, ?)", (name, revision, payload))
                self._sync_heads_in(db, name, revision, body_digest, revision)
                # A full replacement resets every byte-level editing baseline:
                # any sheet based on an older body is stale from now on, and the
                # earliest still-acceptable patch revision moves to this one.
                db.execute(
                    "INSERT INTO patch_state (name, floor_revision) VALUES (?, ?) "
                    "ON CONFLICT(name) DO UPDATE SET floor_revision = excluded.floor_revision",
                    (name, revision),
                )
                db.execute("DELETE FROM patch_history WHERE name = ?", (name,))
                db.execute("DELETE FROM patch_pending WHERE name = ?", (name,))
                if delivery:
                    self._append_delivery_item_in(
                        db, name, revision, body_digest, self._delivery_delta_full(old_payload)
                    )
        return revision

    @staticmethod
    def _sync_heads_in(db, name, record_revision, record_digest, witness_revision):
        """Point the small revision/digest sidecars at the current row state.

        Keeping these scalars out of the BLOB-bearing rows lets byte-level
        patches advance the revision without rewriting a large overflow chain.
        """
        db.execute(
            "INSERT INTO record_heads (name, revision, digest) VALUES (?, ?, ?) "
            "ON CONFLICT(name) DO UPDATE SET revision = excluded.revision, "
            "digest = excluded.digest",
            (name, record_revision, bytes(record_digest)),
        )
        db.execute(
            "INSERT INTO witness_heads (name, revision) VALUES (?, ?) "
            "ON CONFLICT(name) DO UPDATE SET revision = excluded.revision",
            (name, witness_revision),
        )

    @staticmethod
    def record(db, name):
        """Return the live ``(revision, payload, digest)`` tuple for ``name``.

        The authoritative revision/digest come from the small sidecar rows
        once they exist (they always do for any write made by this version);
        libraries predating the sidecars fall back to the base table columns.
        """
        row = db.execute(
            "SELECT r.payload, COALESCE(h.revision, r.revision), "
            "COALESCE(h.digest, r.digest) "
            "FROM records AS r LEFT JOIN record_heads AS h ON h.name = r.name "
            "WHERE r.name = ?",
            (name,),
        ).fetchone()
        if row is None:
            raise KeyError(name)
        return row[1], row[0], row[2]

    @staticmethod
    def witness(db, name, revision, expected):
        row = db.execute(
            "SELECT w.payload, COALESCE(h.revision, w.revision) "
            "FROM witnesses AS w LEFT JOIN witness_heads AS h ON h.name = w.name "
            "WHERE w.name = ?",
            (name,),
        ).fetchone()
        if row is None or row[1] != revision or digest(row[0]) != expected:
            raise DamagedRecord("repair witness failed verification")
        return row[0]

    def read(self, name):
        with closing(self.connect()) as db:
            revision, payload, expected = self.record(db, name)
        if digest(payload) != expected:
            raise DamagedRecord("record checksum mismatch")
        return revision, payload

    def ticket(self, name):
        with closing(self.connect()) as db, db:
            db.execute("BEGIN")
            revision, payload, expected = self.record(db, name)
            if digest(payload) == expected:
                return None
            self.witness(db, name, revision, expected)
            return Ticket(name, revision, payload, expected)

    def repair(self, ticket):
        self._require_writable()
        with self.writer() as db:
            self._check_writable_in(db)
            state = self.record(db, ticket.name)
            if state != (ticket.revision, ticket.observed, ticket.digest) or digest(state[1]) == state[2]:
                raise StaleRepair("record changed since inspection")
            payload = self.witness(db, ticket.name, ticket.revision, ticket.digest)
            rowid = db.execute(
                "SELECT rowid FROM records WHERE name = ?", (ticket.name,)
            ).fetchone()[0]
            blob = db.blobopen("records", "payload", rowid)
            try:
                if len(blob) != len(payload):
                    # Same-digest bodies of different lengths cannot occur in
                    # practice; keep a safe full-row fallback just in case.
                    db.execute(
                        "UPDATE records SET payload = ?, revision = ?, digest = ? WHERE name = ?",
                        (payload, ticket.revision, ticket.digest, ticket.name),
                    )
                else:
                    # Incremental restore: rewrite only the pages whose bytes
                    # differ, so one corrupted byte in a 16 MiB body dirties a
                    # single page instead of the whole overflow chain.
                    step = 4096
                    for offset in range(0, len(payload), step):
                        chunk = payload[offset:offset + step]
                        if blob[offset:offset + len(chunk)] != chunk:
                            blob.seek(offset)
                            blob.write(chunk)
            finally:
                blob.close()
            if digest(self.record(db, ticket.name)[1]) != ticket.digest:
                raise DamagedRecord("restored body failed verification")
            # Keep the sidecar revision/digest as the authoritative
            # unchanged-revision state.
            self._sync_heads_in(
                db, ticket.name, ticket.revision, ticket.digest, ticket.revision
            )
            return ticket.revision, payload

    # ------------------------------------------------------------------
    # Byte-level patch editing with range-conflict detection
    # ------------------------------------------------------------------
    #
    # A patch carries only the changed bytes (1-16 equal-length
    # ``(offset, before, after)`` edits totalling at most 64 KiB) rather
    # than a full replacement body, so two proofreaders editing disjoint
    # byte ranges can both succeed.  Every successful patch increments the
    # revision by one and records the byte ranges it touched; a later sheet
    # whose base revision predates a recorded touch that overlaps any of its
    # own ranges is rejected as StaleRepair (even when the bytes were later
    # changed back to their original values).  A full ``put`` or taking the
    # body over from a standby packet resets the floor and clears the
    # history for that name.
    #
    # Publishing is staged like ``apply_delta``: the (small) edit sheet is
    # persisted durably in ``patch_pending`` first, ``ready()`` fires exactly
    # once while readers still see the old revision, and only after the
    # callback returns is the current state re-checked and the new revision
    # published.  The actual byte changes use SQLite's incremental BLOB API,
    # so even on a 16 MiB record a 4 KiB edit dirties only a handful of
    # pages in both the record and the witness; the witness is edited in the
    # same transaction, keeping it a complete same-revision repair image.

    @staticmethod
    def _pack_edits(edits):
        """Validate and normalize an edit sequence into a compact blob.

        Structural validation (types, counts, lengths, overlap, total
        touched bytes) happens before any database state is consulted.
        Raises ValueError for anything outside the patch contract.
        """
        if isinstance(edits, (str, bytes, bytearray)):
            raise ValueError("edits must be a sequence of 1 to 16 (offset, before, after) tuples")
        try:
            edits = list(edits)
        except TypeError as exc:
            raise ValueError("edits must be a sequence of 1 to 16 (offset, before, after) tuples") from exc
        if not 1 <= len(edits) <= MAX_PATCH_EDITS:
            raise ValueError(f"edits must contain between 1 and {MAX_PATCH_EDITS} entries")
        normalized = []
        total = 0
        for edit in edits:
            if not isinstance(edit, (tuple, list)) or len(edit) != 3:
                raise ValueError("each edit must be a (offset, before, after) tuple")
            offset, before, after = edit
            if isinstance(offset, bool) or not isinstance(offset, int) or offset < 0:
                raise ValueError("edit offset must be a non-negative integer")
            if not isinstance(before, (bytes, bytearray)) or not isinstance(after, (bytes, bytearray)):
                raise ValueError("edit before/after values must be bytes")
            before, after = bytes(before), bytes(after)
            if len(before) == 0 or len(before) != len(after):
                raise ValueError("edit before and after must be equal-length, non-empty bytes")
            normalized.append((offset, before, after))
            total += len(before)
        if total > MAX_PATCH_TOTAL_BYTES:
            raise ValueError("total edited length must not exceed 64 KiB")
        spans = sorted((offset, offset + len(before)) for offset, before, _after in normalized)
        for (start1, end1), (start2, end2) in zip(spans, spans[1:]):
            if start2 < end1:
                raise ValueError("edit ranges must not overlap")
        packed = bytearray()
        packed += struct.pack(">H", len(normalized))
        for offset, before, after in normalized:
            # A single edit may be as long as 64 KiB (65536 bytes), which
            # needs a 32-bit length field rather than an unsigned short.
            packed += struct.pack(">QI", offset, len(before))
            packed += before
            packed += after
        return bytes(packed)

    @staticmethod
    def _unpack_edits(packed):
        """Reverse :meth:`_pack_edits`; raise DamagedRecord for bad sheets."""
        try:
            if not isinstance(packed, (bytes, bytearray)) or len(packed) < 2:
                raise DamagedRecord("staged patch sheet is truncated")
            view = bytes(packed)
            (count,) = struct.unpack(">H", view[:2])
            pos = 2
            edits = []
            for _ in range(count):
                offset, length = struct.unpack(">QI", view[pos:pos + 12])
                pos += 12
                before = view[pos:pos + length]
                pos += length
                after = view[pos:pos + length]
                pos += length
                if len(before) != length or len(after) != length:
                    raise DamagedRecord("staged patch sheet is truncated")
                edits.append((offset, before, after))
            if pos != len(view) or not edits:
                raise DamagedRecord("staged patch sheet has a malformed layout")
        except struct.error as exc:
            raise DamagedRecord("staged patch sheet is unparseable") from exc
        return edits

    def patch(self, name, base_revision, edits, *, ready=None):
        """Apply byte-level edits to ``name`` on top of ``base_revision``.

        Returns the new revision number on success.  Edits targeting ranges
        untouched since the base revision merge alongside concurrent edits;
        overlapping history, stale/future base revisions, wrong ``before``
        bytes and unverifiable bodies raise StaleRepair or DamagedRecord
        without changing anything.
        """
        if not isinstance(name, str) or not name:
            raise ValueError("patch name must be a non-empty string")
        if isinstance(base_revision, bool) or not isinstance(base_revision, int) or base_revision < 1:
            raise ValueError("base_revision must be a positive integer")
        if ready is not None and not callable(ready):
            raise ValueError("ready must be a callable")
        packed = self._pack_edits(edits)
        self._require_writable()
        # The ready/publish window is per-process serialized so a blocked
        # callback cannot deadlock another patch of the same Store object;
        # separate Store instances (and processes) still interleave at the
        # SQLite level, where every conflict is re-detected on publish.
        with self._patch_lock:
            with self.writer() as db:
                self._check_writable_in(db)
                self._stage_patch(db, name, base_revision, packed)
            # The edit sheet is now durable; readers still see the old
            # revision while the callback may block.  Other Store instances
            # (and threads with their own Store objects) can still stage and
            # publish disjoint edits during this window.
            if ready is not None:
                try:
                    ready()
                except BaseException:
                    # The callback failed before publishing: drop our own
                    # staging row and let the original exception propagate.
                    # Nothing published, so no revision changed.
                    self._discard_pending(name, packed)
                    raise
            try:
                with self._retained_lock():
                    with self.writer() as db:
                        self._check_writable_in(db)
                        published = self._publish_patch(db, name, base_revision, packed)
            except BaseException:
                # A rejected publish (stale bytes, conflict, damage) commits
                # nothing; remove the now-dead staging row as well.  Matched on
                # the exact sheet bytes so a concurrent editor's row survives.
                self._discard_pending(name, packed)
                raise
        return published

    def _discard_pending(self, name, packed):
        try:
            with closing(self.connect()) as cleanup_db, cleanup_db:
                cleanup_db.execute("BEGIN IMMEDIATE")
                cleanup_db.execute(
                    "DELETE FROM patch_pending WHERE name = ? AND edits = ?",
                    (name, packed),
                )
        except sqlite3.Error:
            # A cleanup failure must not mask the StaleRepair/DamagedRecord
            # that triggered it; a leftover staging row is harmless and is
            # reclaimed on the next reopen or successful publish.
            pass

    def _stage_patch(self, db, name, base_revision, packed):
        """Validate everything against the committed state and persist the sheet.

        The staged row is crash-recovery bookkeeping only; publishing always
        re-judges against the live state, so a sheet left staged by a process
        that stopped inside ``ready()`` never blocks another proofreader.
        """
        edits = self._unpack_edits(packed)
        revision, payload, expected = self.record(db, name)
        if len(payload) > MAX_PATCH_PAYLOAD_BYTES:
            raise ValueError(f"record {name!r} payload exceeds the 16 MiB patch scope")
        if not isinstance(expected, (bytes, bytearray)) or len(expected) != 32:
            raise DamagedRecord(f"record {name!r} has no valid original digest")
        expected = bytes(expected)
        payload = bytes(payload)
        if digest(payload) != expected:
            raise DamagedRecord(f"record {name!r} failed verification")
        # A new revision must keep a full local repair image: refuse to stage
        # anything if the same-revision witness cannot be authenticated.
        self.witness(db, name, revision, expected)
        if base_revision > revision:
            raise StaleRepair("base revision is newer than the current revision")
        if revision - base_revision > MAX_PATCH_AGE:
            raise StaleRepair("base revision lags more than 32 revisions behind")
        floor_row = db.execute(
            "SELECT floor_revision FROM patch_state WHERE name = ?", (name,)
        ).fetchone()
        # Names created before patch support have no state row: their current
        # revision is the first legal editing baseline.
        floor = revision if floor_row is None else floor_row[0]
        if base_revision < floor:
            raise StaleRepair(
                "base revision predates the last full replacement or standby takeover"
            )

        spans = []
        for offset, before, after in edits:
            end = offset + len(before)
            if end > len(payload):
                raise ValueError("edit range extends beyond the record body")
            if bytes(payload[offset:end]) != before:
                raise StaleRepair("current bytes do not match the edit's before value")
            spans.append((offset, end))

        # Any successful revision strictly after the base that touched one of
        # this sheet's bytes conflicts -- even if those bytes were changed
        # back to their original values.  Adjacent ranges (end == next start)
        # do not overlap and are allowed to merge.
        if base_revision < revision:
            conflicts = db.execute(
                "SELECT 1 FROM patch_history WHERE name = ? AND revision > ? AND revision <= ? "
                "AND start_off < ? AND end_off > ? LIMIT 1",
                (name, base_revision, revision,
                 max(end for _s, end in spans),
                 min(start for start, _e in spans)),
            ).fetchone()
            if conflicts is not None:
                raise StaleRepair("an intervening edit already touched one of these bytes")

        db.execute(
            "INSERT INTO patch_pending (name, base_revision, edits) "
            "VALUES (?, ?, ?) "
            "ON CONFLICT(name) DO UPDATE SET base_revision = excluded.base_revision, "
            "edits = excluded.edits",
            (name, base_revision, packed),
        )

    def _publish_patch(self, db, name, base_revision, packed):
        """Re-judge against the live state and publish the staged sheet.

        Everything decided here is recomputed from committed rows, never from
        the staging row: a disjoint edit committed while ``ready()`` was
        running therefore merges instead of being rejected.
        """
        edits = self._unpack_edits(packed)
        revision, payload, expected = self.record(db, name)
        new_revision = revision + 1
        if len(payload) > MAX_PATCH_PAYLOAD_BYTES:
            raise ValueError(f"record {name!r} payload exceeds the 16 MiB patch scope")
        if not isinstance(expected, (bytes, bytearray)) or len(expected) != 32:
            raise DamagedRecord(f"record {name!r} has no valid original digest")
        expected = bytes(expected)
        if digest(bytes(payload)) != expected:
            raise DamagedRecord(f"record {name!r} failed verification")
        if base_revision > revision or revision - base_revision > MAX_PATCH_AGE:
            raise StaleRepair("base revision is no longer within the accepted window")
        floor_row = db.execute(
            "SELECT floor_revision FROM patch_state WHERE name = ?", (name,)
        ).fetchone()
        floor = revision if floor_row is None else floor_row[0]
        if base_revision < floor:
            raise StaleRepair(
                "base revision predates the last full replacement or standby takeover"
            )

        spans = []
        payload_len = len(payload)
        for offset, before, _after in edits:
            end = offset + len(before)
            if end > payload_len:
                raise ValueError("edit range extends beyond the record body")
            if bytes(payload[offset:end]) != before:
                raise StaleRepair("current bytes do not match the edit's before value")
            spans.append((offset, end))
        if base_revision < revision:
            conflict = db.execute(
                "SELECT 1 FROM patch_history WHERE name = ? AND revision > ? AND revision <= ? "
                "AND start_off < ? AND end_off > ? LIMIT 1",
                (name, base_revision, revision,
                 max(end for _s, end in spans),
                 min(start for start, _e in spans)),
            ).fetchone()
            if conflict is not None:
                raise StaleRepair("an intervening edit already touched one of these bytes")

        # The same-revision witness must be an intact repair image of the
        # body currently on record before any byte is touched.
        self.witness(db, name, revision, expected)

        # A delivery-bound name admits this edit only while its queue still
        # has a free slot at the moment the edit takes effect.
        delivery = self._delivery_enabled_in(db, name)
        if delivery:
            self._require_delivery_slot_in(db, name)

        # Publishing supersedes the current revision; its still-unread
        # retained bytes must fit the budget.  A sheet paused in ready()
        # reserved nothing -- this is judged from live state only now.
        self._check_retention_in(db, name, revision, payload_len)

        record_rowid = db.execute(
            "SELECT rowid FROM records WHERE name = ?", (name,)
        ).fetchone()[0]
        witness_rowid = db.execute(
            "SELECT rowid FROM witnesses WHERE name = ?",
            (name,),
        ).fetchone()[0]
        record_blob = db.blobopen("records", "payload", record_rowid)
        witness_blob = db.blobopen("witnesses", "payload", witness_rowid)
        try:
            for offset, _before, after in edits:
                record_blob.seek(offset)
                record_blob.write(after)
                witness_blob.seek(offset)
                witness_blob.write(after)
        finally:
            record_blob.close()
            witness_blob.close()

        # Read both images back and verify them explicitly.  A no-op edit
        # (after == before) legitimately leaves the body identical, so the
        # proof is "each edited range now holds after", not a changed digest.
        new_payload = bytes(self.record(db, name)[1])
        for offset, _before, after in edits:
            if new_payload[offset:offset + len(after)] != after:
                raise DamagedRecord(f"record {name!r} failed verification after patching")
        witness_row = db.execute(
            "SELECT w.payload, COALESCE(h.revision, w.revision) AS wrev "
            "FROM witnesses AS w LEFT JOIN witness_heads AS h ON h.name = w.name "
            "WHERE w.name = ?",
            (name,),
        ).fetchone()
        if witness_row is None or witness_row[1] != revision or \
                digest(bytes(witness_row[0])) != digest(new_payload):
            raise DamagedRecord(f"witness for {name!r} failed verification after patching")

        new_digest = digest(new_payload)
        # Advance the revision through the small sidecar rows only: the
        # BLOB-bearing rows keep their overflow chains untouched.  The upsert
        # also covers a library whose record predates the sidecar tables.
        db.execute(
            "INSERT INTO record_heads (name, revision, digest) VALUES (?, ?, ?) "
            "ON CONFLICT(name) DO UPDATE SET revision = excluded.revision, "
            "digest = excluded.digest",
            (name, new_revision, new_digest),
        )
        db.execute(
            "INSERT INTO witness_heads (name, revision) VALUES (?, ?) "
            "ON CONFLICT(name) DO UPDATE SET revision = excluded.revision",
            (name, new_revision),
        )
        db.executemany(
            "INSERT INTO patch_history (name, revision, start_off, end_off) "
            "VALUES (?, ?, ?, ?)",
            [(name, new_revision, start, end) for start, end in spans],
        )
        # Conflict detection never consults revisions at or below the oldest
        # still-acceptable base (current minus the 32-revision window), so
        # drop the dead history to keep long-running libraries bounded.
        db.execute(
            "DELETE FROM patch_history WHERE name = ? AND revision <= ?",
            (name, new_revision - MAX_PATCH_AGE),
        )
        if delivery:
            # The overwritten byte ranges are the new item's reverse delta.
            self._append_delivery_item_in(
                db, name, new_revision, new_digest,
                self._delivery_delta_ranges(
                    [(offset, before) for offset, before, _after in edits]
                ),
            )
        if floor_row is None:
            db.execute(
                "INSERT INTO patch_state (name, floor_revision) VALUES (?, ?)",
                (name, base_revision),
            )
        # Clear our own staging row only; another proofreader's sheet staged
        # while the callback was running must stay until it publishes.
        db.execute(
            "DELETE FROM patch_pending WHERE name = ? AND edits = ?",
            (name, packed),
        )
        return new_revision

    # ------------------------------------------------------------------
    # Chunked streaming hand-over of whole records
    # ------------------------------------------------------------------
    #
    # A collection device hands a large body over in fixed-size chunks
    # through ``put_stream``; a verifier drains a committed body through
    # ``open_stream``.  Neither side ever holds the whole record in memory:
    #
    # * ``put_stream`` spools the incoming chunks into a private staging
    #   file next to the library while hashing them, holding NO database
    #   lock, so ``read()``/``put()``/``patch()`` keep serving while the
    #   source is paused.  Only once the source reaches EOF at exactly the
    #   declared ``size`` with a matching SHA-256 does a short write
    #   transaction re-check ``base_revision`` against the authoritative
    #   revision and install body, digest, revision and same-revision
    #   witness as one atomic full replacement (invalidating older edit
    #   sheets exactly like ``put()``).  A disconnect, a rejection or a
    #   process exit before that commit leaves every confirmed result
    #   untouched; the staged bytes are never visible to readers.
    # * ``open_stream`` pins one committed revision in a WAL read
    #   transaction, independently re-hashes the ENTIRE body against the
    #   stored digest before handing anything out, and only then yields a
    #   bounded reader.  The pinned snapshot keeps the verified revision
    #   readable even if other processes overwrite the name afterwards.

    def put_stream(self, name, base_revision, chunks, *, size, expected_digest):
        """Commit a whole record delivered as a one-shot chunk stream.

        ``chunks`` is iterated exactly once; each chunk must be 1 byte to
        256 KiB of bytes and the stream must total exactly ``size`` bytes
        (1 byte to 64 MiB) whose SHA-256 equals ``expected_digest``.
        ``base_revision`` is the revision the caller observed (0 when the
        name should not exist yet) and is judged against the authoritative
        revision at commit time.  Returns the new revision.  Raises
        ValueError for bad arguments, a non-writable role, illegal chunks
        or a length mismatch, DamagedRecord for a content digest mismatch,
        and StaleRepair when the base no longer matches at commit time;
        exceptions raised by the source itself propagate unchanged.
        """
        if not isinstance(name, str):
            raise ValueError("stream name must be a string")
        if not 1 <= len(name.encode("utf-8")) <= MAX_STREAM_NAME_BYTES:
            raise ValueError("stream name must be 1 to 128 UTF-8 bytes")
        if isinstance(base_revision, bool) or not isinstance(base_revision, int) \
                or base_revision < 0:
            raise ValueError("base_revision must be a non-negative integer")
        if isinstance(size, bool) or not isinstance(size, int) \
                or not 1 <= size <= MAX_STREAM_PAYLOAD_BYTES:
            raise ValueError("size must be between 1 byte and 64 MiB")
        if not isinstance(expected_digest, (bytes, bytearray, memoryview)):
            raise ValueError("expected_digest must be a 32-byte SHA-256 digest")
        expected = bytes(expected_digest)
        if len(expected) != 32:
            raise ValueError("expected_digest must be a 32-byte SHA-256 digest")
        # A non-writable role is rejected before a single chunk is pulled
        # from the source; the commit re-checks it inside the transaction.
        self._require_writable()
        try:
            iterator = iter(chunks)
        except TypeError as exc:
            raise ValueError("chunks must be an iterable of bytes chunks") from exc

        staging_dir = Path(self.path).parent
        fd, staging_name = tempfile.mkstemp(
            prefix=f".{Path(self.path).name}.putstream-", dir=staging_dir
        )
        staging = Path(staging_name)
        try:
            hasher = hashlib.sha256()
            total = 0
            with os.fdopen(fd, "wb") as out:
                while True:
                    try:
                        chunk = next(iterator)
                    except StopIteration:
                        break
                    if not isinstance(chunk, (bytes, bytearray, memoryview)):
                        raise ValueError("stream chunks must be bytes")
                    piece = bytes(chunk)
                    if not 1 <= len(piece) <= MAX_STREAM_CHUNK_BYTES:
                        raise ValueError("stream chunks must be 1 byte to 256 KiB")
                    if total + len(piece) > size:
                        raise ValueError("stream delivers more than the declared size")
                    out.write(piece)
                    hasher.update(piece)
                    total += len(piece)
            if total != size:
                raise ValueError("stream length does not match the declared size")
            if hasher.digest() != expected:
                raise DamagedRecord("stream content does not match the expected digest")
            return self._commit_stream(name, base_revision, staging, size, expected)
        finally:
            # Committed bytes live in the database; anything else (rejected,
            # truncated, disconnected input) must not linger once this call
            # is over.  A force-stopped process can leave the file behind,
            # which is harmless: readers never consult it.
            try:
                staging.unlink()
            except OSError:
                pass

    @staticmethod
    def _copy_into_blob(source, blob, size, expected):
        """Stream ``size`` bytes from ``source`` into an open incremental
        BLOB, proving along the way that the staged bytes still hash to the
        digest the commit is about to publish."""
        hasher = hashlib.sha256()
        remaining = size
        while remaining:
            piece = source.read(min(_STREAM_COPY_CHUNK, remaining))
            if not piece:
                raise DamagedRecord("staged stream shrank before commit")
            blob.write(piece)
            hasher.update(piece)
            remaining -= len(piece)
        if hasher.digest() != expected:
            raise DamagedRecord("staged stream failed verification at commit")

    def _install_stream_blob(self, db, table, name, source, size, expected):
        rowid = db.execute(
            f"SELECT rowid FROM {table} WHERE name = ?", (name,)
        ).fetchone()[0]
        blob = db.blobopen(table, "payload", rowid)
        try:
            self._copy_into_blob(source, blob, size, expected)
        finally:
            blob.close()

    def _commit_stream(self, name, base_revision, staging, size, expected):
        """Install the fully verified staging file as one atomic replacement.

        The base revision is judged here, against the authoritative revision
        at commit time -- writes confirmed while the source was still
        streaming make an older base stale."""
        with self._retained_lock():
            with self.writer() as db:
                self._check_writable_in(db)
                row = db.execute(
                    "SELECT COALESCE(h.revision, r.revision), length(r.payload) "
                    "FROM records AS r LEFT JOIN record_heads AS h ON h.name = r.name "
                    "WHERE r.name = ?",
                    (name,),
                ).fetchone()
                current = None if row is None else row[0]
                old_size = None if row is None else row[1]
                if base_revision == 0:
                    if current is not None:
                        raise StaleRepair(f"record {name!r} already exists")
                    new_revision = 1
                elif current is None or current != base_revision:
                    raise StaleRepair(
                        "base revision does not match the authoritative revision"
                    )
                else:
                    new_revision = current + 1
                # A delivery-bound name keeps its own size range and capacity
                # gate; the replaced body becomes the new item's reverse delta.
                delivery = self._delivery_enabled_in(db, name)
                old_payload = None
                if delivery:
                    if not 1 <= size <= MAX_DELIVERY_PAYLOAD_BYTES:
                        raise ValueError("delivery payloads must be 1 byte to 8 MiB")
                    self._require_delivery_slot_in(db, name)
                    old_payload = bytes(self.record(db, name)[1])
                if current is not None:
                    # Superseding the current revision turns it into an old
                    # one; its still-unread retained bytes must fit the budget.
                    self._check_retention_in(db, name, current, old_size)
                # Reserve both overflow chains up front as zeroblobs, then fill
                # them through the incremental BLOB API: the 64 MiB body crosses
                # into the database in small pieces, never as one allocation.
                # SQLite only applies the zeroblob fast path (zero pages written
                # without materializing the blob) when every trailing column is
                # NULL, empty or itself a zeroblob -- a real 32-byte digest after
                # the payload would force the whole record to materialize in
                # memory.  So the records row carries a zeroblob(32) placeholder
                # digest; the authoritative digest lives in record_heads, which
                # every read path prefers via COALESCE.
                db.execute(
                    "REPLACE INTO records (name, revision, payload, digest) "
                    "VALUES (?, ?, zeroblob(?), zeroblob(32))",
                    (name, new_revision, size),
                )
                db.execute(
                    "REPLACE INTO witnesses (name, revision, payload) "
                    "VALUES (?, ?, zeroblob(?))",
                    (name, new_revision, size),
                )
                with open(staging, "rb") as source:
                    self._install_stream_blob(db, "records", name, source, size, expected)
                    source.seek(0)
                    self._install_stream_blob(db, "witnesses", name, source, size, expected)
                self._sync_heads_in(db, name, new_revision, expected, new_revision)
                # A full replacement resets every byte-level editing baseline,
                # exactly like put(): older sheets are stale from now on.
                db.execute(
                    "INSERT INTO patch_state (name, floor_revision) VALUES (?, ?) "
                    "ON CONFLICT(name) DO UPDATE SET floor_revision = excluded.floor_revision",
                    (name, new_revision),
                )
                db.execute("DELETE FROM patch_history WHERE name = ?", (name,))
                db.execute("DELETE FROM patch_pending WHERE name = ?", (name,))
                if delivery:
                    self._append_delivery_item_in(
                        db, name, new_revision, expected,
                        self._delivery_delta_full(old_payload),
                    )
        return new_revision

    @contextmanager
    def open_stream(self, name, *, retained=False):
        """Yield ``(revision, body)`` for one committed revision of ``name``.

        The whole body is independently re-hashed against the digest stored
        for the selected revision BEFORE anything is handed out: a damaged
        body raises DamagedRecord while entering the context even when the
        witness is healthy or only the last chunk is corrupt, and a missing
        name raises KeyError.  ``body.read(n)`` returns at most ``n`` bytes
        (1 byte to 256 KiB per call) in order and ``b""`` at the end.

        With the default ``retained=False`` the read transaction stays open
        for the whole context, so the verified revision remains fully
        readable even if other processes overwrite the name in the meantime;
        readers that open later see the new revision.

        With ``retained=True`` the verified body is instead spooled to a
        shared on-disk copy and the read transaction is released before
        anything is handed out, so a paused view never blocks WAL
        reclamation (see ``checkpoint``).  Retained views are limited to
        writable libraries, names of 1-128 UTF-8 bytes and bodies of 1 byte
        to 64 MiB, and at most four may be open per library at once; the
        violations raise ValueError.  Later commits and WAL reclamation
        cannot change the remaining bytes of an already handed-out view.
        """
        if retained:
            if not isinstance(name, str) \
                    or not 1 <= len(name.encode("utf-8")) <= MAX_RETAINED_NAME_BYTES:
                raise ValueError("retained view name must be 1 to 128 UTF-8 bytes")
            self._require_writable()
            revision, reader = self._open_retained_view(name)
            try:
                yield revision, reader
            finally:
                reader.close()
            return
        db = self.connect()
        blob = None
        reader = None
        try:
            db.execute("BEGIN")
            row = db.execute(
                "SELECT r.rowid, COALESCE(h.revision, r.revision), "
                "COALESCE(h.digest, r.digest) "
                "FROM records AS r LEFT JOIN record_heads AS h ON h.name = r.name "
                "WHERE r.name = ?",
                (name,),
            ).fetchone()
            if row is None:
                raise KeyError(name)
            rowid, revision, expected = row
            if not isinstance(expected, (bytes, bytearray)) or len(expected) != 32:
                raise DamagedRecord(f"record {name!r} has no valid original digest")
            expected = bytes(expected)
            blob = db.blobopen("records", "payload", rowid, readonly=True)
            hasher = hashlib.sha256()
            while True:
                piece = blob.read(_STREAM_COPY_CHUNK)
                if not piece:
                    break
                hasher.update(piece)
            if hasher.digest() != expected:
                raise DamagedRecord(f"record {name!r} failed verification")
            # Verified: rewind and hand out the bounded reader.  The open
            # transaction pins this snapshot, so the bytes just proven stay
            # readable to their very end regardless of later commits.
            blob.seek(0)
            reader = _StreamReader(blob)
            yield revision, reader
        finally:
            if reader is not None:
                reader.close()
            try:
                if blob is not None:
                    blob.close()
            finally:
                try:
                    db.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
                db.close()

    # ------------------------------------------------------------------
    # Pausable retained verification views and WAL reclamation
    # ------------------------------------------------------------------
    #
    # A retained view (``open_stream(name, retained=True)``) lets operations
    # reclaim the WAL while a verification read is paused.  Instead of
    # pinning a WAL snapshot, the view spools the verified body to a shared
    # on-disk copy named by (name, revision) and serves every ``read`` from
    # a private file descriptor on that copy, so a paused view holds no
    # database transaction at all.  Views are tracked in a small sidecar
    # registry next to the library; each view's liveness is an exclusive
    # flock on its own lock file, which the kernel releases even on a
    # force-stop, so any other process can reap the dead view.
    #
    # The library retains at most MAX_RETAINED_BYTES of not-yet-read OLD
    # revision bodies (the current revision never counts, and a byte still
    # needed by several views of one revision counts once).  ``put``,
    # ``put_stream`` and ``patch`` therefore judge -- after their own commit
    # checks -- whether the revision they are about to supersede still has
    # unread retained bytes; if keeping them would exceed the budget they
    # raise RetentionFull and change nothing.  Reading or closing views
    # frees budget, so the same write can simply be retried.
    #
    # ``checkpoint()`` reclaims the WAL once no ordinary stream reader is
    # mid-read, no write transaction is committing and every retained view
    # is paused.

    def _retained_prefix(self):
        return f".{Path(self.path).name}."

    def _registry_path(self):
        return Path(self.path).parent / (self._retained_prefix()[:-1] + ".retreg")

    @contextmanager
    def _retained_lock(self):
        """Serialize retained-view structural changes and write judgments.

        A fresh descriptor is opened per acquisition so that every holder
        gets an independent flock; the kernel releases it on close or death.
        """
        lock_path = Path(self.path).parent / (self._retained_prefix()[:-1] + ".retlock")
        fd = os.open(lock_path, os.O_RDWR | os.O_CREAT, 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX)
            yield
        finally:
            os.close(fd)

    def _connect_registry(self, create):
        """Open the retained-view registry sidecar (or None when absent)."""
        path = self._registry_path()
        if not create and not path.exists():
            return None
        db = sqlite3.connect(os.fspath(path), timeout=5, isolation_level=None)
        db.execute("PRAGMA journal_mode=WAL")
        db.execute("PRAGMA synchronous=NORMAL")
        db.executescript("""
            CREATE TABLE IF NOT EXISTS ret_segments (
                seg_key TEXT PRIMARY KEY,
                name TEXT NOT NULL,
                revision INTEGER NOT NULL,
                size INTEGER NOT NULL,
                file TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS ret_views (
                view_id TEXT PRIMARY KEY,
                seg_key TEXT NOT NULL,
                pos INTEGER NOT NULL DEFAULT 0,
                lock_file TEXT NOT NULL
            );
        """)
        return db

    def _drop_segment_if_unused(self, registry, seg_key):
        """Delete a retained copy once no live view references it."""
        remaining = registry.execute(
            "SELECT COUNT(*) FROM ret_views WHERE seg_key = ?", (seg_key,)
        ).fetchone()[0]
        if remaining:
            return
        row = registry.execute(
            "SELECT file FROM ret_segments WHERE seg_key = ?", (seg_key,)
        ).fetchone()
        registry.execute("DELETE FROM ret_segments WHERE seg_key = ?", (seg_key,))
        if row is not None:
            try:
                os.unlink(Path(self.path).parent / row[0])
            except OSError:
                pass

    def _reap_dead_views(self, registry):
        """Remove views whose owning process is gone (its flock is free)."""
        base = Path(self.path).parent
        rows = registry.execute(
            "SELECT view_id, seg_key, lock_file FROM ret_views"
        ).fetchall()
        for view_id, seg_key, lock_file in rows:
            alive = False
            try:
                fd = os.open(base / lock_file, os.O_RDWR)
            except OSError:
                fd = None
            if fd is not None:
                try:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except OSError:
                    alive = True
                os.close(fd)
            if alive:
                continue
            registry.execute("DELETE FROM ret_views WHERE view_id = ?", (view_id,))
            try:
                os.unlink(base / lock_file)
            except OSError:
                pass
            self._drop_segment_if_unused(registry, seg_key)

    def _sweep_retained_dir(self, registry):
        """Drop orphaned spool temps and unregistered copies.

        Runs under the retained lock, so no spool is in progress and any
        leftover temp belongs to a force-stopped open.
        """
        base = Path(self.path).parent
        prefix = self._retained_prefix()
        known = {row[0] for row in registry.execute("SELECT file FROM ret_segments")}
        try:
            entries = list(base.iterdir())
        except OSError:
            return
        for entry in entries:
            name = entry.name
            if not name.startswith(prefix):
                continue
            if ".retspool-" in name or (".retseg-" in name and name not in known):
                try:
                    os.unlink(entry)
                except OSError:
                    pass

    @staticmethod
    def _verify_segment_file(path, size, expected):
        """Re-hash an existing retained copy against the stored digest."""
        try:
            if os.path.getsize(path) != size:
                return False
            hasher = hashlib.sha256()
            with open(path, "rb") as handle:
                while True:
                    piece = handle.read(_STREAM_COPY_CHUNK)
                    if not piece:
                        break
                    hasher.update(piece)
            return hasher.digest() == expected
        except OSError:
            return False

    def _spool_segment(self, blob, seg_path, size, expected):
        """Copy the verified body out of the database into ``seg_path``.

        The body is re-hashed as it crosses; only a byte-exact match with
        the stored digest is published (atomically) as the shared copy.
        """
        seg_path = Path(seg_path)
        tmp_path = seg_path.with_name(seg_path.name.replace(".retseg-", ".retspool-", 1))
        hasher = hashlib.sha256()
        try:
            with open(tmp_path, "wb") as out:
                remaining = size
                while remaining:
                    piece = blob.read(min(_STREAM_COPY_CHUNK, remaining))
                    if not piece:
                        raise DamagedRecord("record body shrank during retained spool")
                    out.write(piece)
                    hasher.update(piece)
                    remaining -= len(piece)
                out.flush()
                os.fsync(out.fileno())
            if hasher.digest() != expected:
                raise DamagedRecord("record failed verification")
            os.replace(tmp_path, seg_path)
            _fsync_directory(seg_path.parent)
        except BaseException:
            try:
                os.unlink(tmp_path)
            except OSError:
                pass
            raise

    def _open_retained_view(self, name):
        """Verify the current revision, pin a shared copy, register the view."""
        base = Path(self.path).parent
        dbname = Path(self.path).name
        with self._retained_lock():
            registry = self._connect_registry(create=True)
            view_id = None
            lock_fd = None
            lock_name = None
            seg_fd = None
            seg_key = None
            registered = False
            try:
                self._reap_dead_views(registry)
                self._sweep_retained_dir(registry)
                count = registry.execute("SELECT COUNT(*) FROM ret_views").fetchone()[0]
                if count >= MAX_RETAINED_VIEWS:
                    raise ValueError(
                        f"this library already has {MAX_RETAINED_VIEWS} retained views"
                    )
                # Select the current committed revision and read its head.
                with closing(self.connect()) as db:
                    db.execute("BEGIN")
                    row = db.execute(
                        "SELECT r.rowid, COALESCE(h.revision, r.revision), "
                        "COALESCE(h.digest, r.digest), length(r.payload) "
                        "FROM records AS r LEFT JOIN record_heads AS h ON h.name = r.name "
                        "WHERE r.name = ?",
                        (name,),
                    ).fetchone()
                    db.execute("ROLLBACK")
                if row is None:
                    raise KeyError(name)
                rowid, revision, expected, size = row
                if not isinstance(expected, (bytes, bytearray)) or len(expected) != 32:
                    raise DamagedRecord(f"record {name!r} has no valid original digest")
                expected = bytes(expected)
                if not 1 <= size <= MAX_RETAINED_PAYLOAD_BYTES:
                    raise ValueError(
                        f"record {name!r} is outside the 1 byte to 64 MiB retained-view scope"
                    )
                seg_key = hashlib.sha256(
                    name.encode("utf-8") + b"\x00" + str(revision).encode("ascii")
                ).hexdigest()
                seg_file = f"{self._retained_prefix()}retseg-{seg_key}"
                have = registry.execute(
                    "SELECT 1 FROM ret_segments WHERE seg_key = ?", (seg_key,)
                ).fetchone() is not None
                if have and self._verify_segment_file(base / seg_file, size, expected):
                    pass  # an earlier view left a good shared copy
                else:
                    if have:
                        # The shared copy no longer verifies: re-spool it.
                        registry.execute(
                            "DELETE FROM ret_segments WHERE seg_key = ?", (seg_key,)
                        )
                        try:
                            os.unlink(base / seg_file)
                        except OSError:
                            pass
                    with closing(self.connect()) as db:
                        db.execute("BEGIN")
                        blob = db.blobopen("records", "payload", rowid, readonly=True)
                        try:
                            self._spool_segment(blob, base / seg_file, size, expected)
                        finally:
                            blob.close()
                        db.execute("ROLLBACK")
                # Liveness is the flock on the view's own lock file.
                view_id = os.urandom(8).hex()
                lock_name = f"{self._retained_prefix()}retview-{view_id}"
                lock_fd = os.open(base / lock_name, os.O_RDWR | os.O_CREAT, 0o600)
                fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                registry.execute("BEGIN IMMEDIATE")
                registry.execute(
                    "INSERT OR IGNORE INTO ret_segments (seg_key, name, revision, size, file) "
                    "VALUES (?, ?, ?, ?, ?)",
                    (seg_key, name, revision, size, seg_file),
                )
                registry.execute(
                    "INSERT INTO ret_views (view_id, seg_key, pos, lock_file) "
                    "VALUES (?, ?, 0, ?)",
                    (view_id, seg_key, lock_name),
                )
                registry.execute("COMMIT")
                registered = True
                seg_fd = os.open(base / seg_file, os.O_RDONLY)
            except BaseException:
                if seg_fd is not None:
                    try:
                        os.close(seg_fd)
                    except OSError:
                        pass
                if registered:
                    registry.execute("DELETE FROM ret_views WHERE view_id = ?", (view_id,))
                    self._drop_segment_if_unused(registry, seg_key)
                if lock_fd is not None:
                    try:
                        os.close(lock_fd)
                    except OSError:
                        pass
                    try:
                        os.unlink(base / lock_name)
                    except OSError:
                        pass
                registry.close()
                raise
            registry.close()
        reader = _RetainedReader(
            self, view_id, seg_key, seg_fd, lock_fd, lock_name, size
        )
        return revision, reader

    def _release_retained_view(self, view_id, seg_key, seg_fd, lock_fd, lock_name):
        """Deregister a view and drop its copy if it was the last user.

        Best-effort: a force-stopped peer's leftovers are swept by the next
        retained operation, so a cleanup failure here must not mask the
        caller's own exception.
        """
        base = Path(self.path).parent
        try:
            os.close(seg_fd)
        except OSError:
            pass
        try:
            with self._retained_lock():
                registry = self._connect_registry(create=False)
                if registry is not None:
                    try:
                        self._reap_dead_views(registry)
                        registry.execute(
                            "DELETE FROM ret_views WHERE view_id = ?", (view_id,)
                        )
                        self._drop_segment_if_unused(registry, seg_key)
                        self._sweep_retained_dir(registry)
                    finally:
                        registry.close()
        except (OSError, sqlite3.Error):
            pass
        try:
            os.close(lock_fd)
        except OSError:
            pass
        try:
            os.unlink(base / lock_name)
        except OSError:
            pass

    def _check_retention_in(self, db, name, old_revision, old_size):
        """Admit superseding ``name``'s current revision or raise RetentionFull.

        Called under the retained lock inside the write transaction, after
        the operation's own commit checks; ``old_revision``/``old_size``
        describe the about-to-be-old body.  The judgment adds that body's
        still-unread part to the library's retained total and refuses to
        exceed the budget.  Nothing is changed on rejection, so the caller
        can simply be retried once readers advance or views close.
        """
        registry = self._connect_registry(create=False)
        if registry is None:
            retained, delta = 0, old_size
        else:
            try:
                self._reap_dead_views(registry)
                self._sweep_retained_dir(registry)
                currents = dict(db.execute(
                    "SELECT r.name, COALESCE(h.revision, r.revision) "
                    "FROM records AS r LEFT JOIN record_heads AS h ON h.name = r.name"
                ))
                retained = 0
                for sname, srev, ssize, minpos in registry.execute(
                    "SELECT s.name, s.revision, s.size, MIN(v.pos) "
                    "FROM ret_segments AS s JOIN ret_views AS v ON v.seg_key = s.seg_key "
                    "GROUP BY s.seg_key"
                ):
                    current = currents.get(sname)
                    if current is not None and srev < current:
                        retained += ssize - minpos
                row = registry.execute(
                    "SELECT MIN(v.pos) FROM ret_segments AS s "
                    "JOIN ret_views AS v ON v.seg_key = s.seg_key "
                    "WHERE s.name = ? AND s.revision = ?",
                    (name, old_revision),
                ).fetchone()
                minpos = row[0] if row is not None and row[0] is not None else 0
                delta = old_size - minpos
            finally:
                registry.close()
        if retained + delta > MAX_RETAINED_BYTES:
            raise RetentionFull(
                f"retaining the unread body of {name!r} revision {old_revision} "
                f"would exceed the {MAX_RETAINED_BYTES}-byte retention budget"
            )

    def checkpoint(self):
        """Reclaim this library's WAL and return None on success.

        Completes once no ordinary stream reader is mid-read, no write
        transaction is committing and every retained view is paused; a
        paused retained view holds no database transaction, so it cannot
        block reclamation.
        """
        deadline = time.monotonic() + 2.5
        while True:
            with closing(self.connect()) as db:
                busy = db.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()[0]
            if not busy:
                break
            if time.monotonic() >= deadline:
                raise RuntimeError("WAL checkpoint did not complete")
            time.sleep(0.05)
        registry = self._connect_registry(create=False)
        if registry is not None:
            try:
                while True:
                    busy = registry.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()[0]
                    if not busy or time.monotonic() >= deadline:
                        break
                    time.sleep(0.05)
            finally:
                registry.close()
        return None

    # ------------------------------------------------------------------
    # Two-party delivery queue for every confirmed revision of one name
    # ------------------------------------------------------------------
    #
    # ``enable_delivery`` binds ONE existing name of this library to exactly
    # two consumers.  From then on every confirmed revision of that name --
    # the revision current at enable time plus every successful
    # ``put``/``patch``/``put_stream`` -- is one queue item that each consumer
    # picks up independently and strictly in order:
    #
    # * ``next_delivery(name, consumer)`` returns the consumer's oldest
    #   unconfirmed ``(revision, payload)`` (or ``None`` when caught up).
    #   The payload is reconstructed from the live record plus the reverse
    #   deltas of every newer queued revision and is verified against the
    #   item's original digest on every pickup, so a later commit can never
    #   make an earlier pickup skip or alter a revision, and any damage
    #   surfaces as DamagedRecord.
    # * ``ack_delivery(name, consumer, revision)`` durably confirms exactly
    #   the consumer's next item (retrying the most recent confirmation is a
    #   no-op; skipping is ValueError).  One party's progress never moves the
    #   other, and an item disappears only once BOTH parties confirmed it.
    # * A write on the bound name is admitted only when fewer than
    #   MAX_DELIVERY_PENDING revisions are still unconfirmed by both parties
    #   at the moment it takes effect; otherwise it fails with DeliveryFull
    #   and changes nothing (the current revision does not move and no queue
    #   side effect is left behind).  For ``patch`` the check happens at
    #   publish time, so a sheet paused inside ``ready()`` neither publishes
    #   nor reserves a slot.
    #
    # Reverse deltas keep the queue small: a patch-produced item stores only
    # the byte ranges it overwrote, a full replacement stores the previous
    # body.  Everything lives in the main database, so a committed write and
    # its queue item (and every returned confirmation) are durable together
    # across an immediate force-stop.

    @staticmethod
    def _validate_delivery_consumers(consumers):
        """Normalize the consumer pair; raise ValueError for anything else."""
        if isinstance(consumers, (str, bytes, bytearray)):
            raise ValueError("consumers must be a pair of distinct 1-32 byte ASCII names")
        try:
            consumers = list(consumers)
        except TypeError as exc:
            raise ValueError("consumers must be a pair of distinct 1-32 byte ASCII names") from exc
        if len(consumers) != 2:
            raise ValueError("delivery requires exactly two consumers")
        for consumer in consumers:
            if not isinstance(consumer, str) or not consumer.isascii() \
                    or not 1 <= len(consumer) <= MAX_DELIVERY_CONSUMER_BYTES:
                raise ValueError("consumer names must be 1 to 32 ASCII bytes")
        if consumers[0] == consumers[1]:
            raise ValueError("the two consumers must be distinct")
        return sorted(consumers)

    @staticmethod
    def _delivery_binding_in(db, name):
        """Return the bound ``(consumer_a, consumer_b)`` for ``name``.

        Raises ValueError when this library has no delivery binding for the
        name (never enabled, or enabled for a different name).
        """
        row = db.execute(
            "SELECT name, consumer_a, consumer_b FROM delivery_state WHERE id = 1"
        ).fetchone()
        if row is None or row[0] != name:
            raise ValueError(f"record {name!r} has no delivery binding")
        return row[1], row[2]

    @staticmethod
    def _delivery_enabled_in(db, name):
        row = db.execute("SELECT name FROM delivery_state WHERE id = 1").fetchone()
        return row is not None and row[0] == name

    @staticmethod
    def _require_delivery_slot_in(db, name):
        """Admit one more item or raise DeliveryFull.

        Items confirmed by both parties are deleted at confirmation time, so
        the row count is exactly the number of revisions at least one party
        is still owed.
        """
        pending = db.execute(
            "SELECT COUNT(*) FROM delivery_items WHERE name = ?", (name,)
        ).fetchone()[0]
        if pending >= MAX_DELIVERY_PENDING:
            raise DeliveryFull(
                f"delivery queue for {name!r} holds {MAX_DELIVERY_PENDING} "
                "revisions not yet confirmed by both parties"
            )

    @staticmethod
    def _append_delivery_item_in(db, name, revision, item_digest, delta):
        db.execute(
            "INSERT INTO delivery_items (name, revision, digest, delta) "
            "VALUES (?, ?, ?, ?)",
            (name, revision, bytes(item_digest), delta),
        )

    @staticmethod
    def _delivery_delta_full(old_payload):
        return b"F" + (bytes(old_payload) if old_payload is not None else b"")

    @staticmethod
    def _delivery_delta_ranges(edits):
        """Reverse delta for a patch: the ``(offset, before)`` byte ranges."""
        packed = bytearray(b"R")
        packed += struct.pack(">H", len(edits))
        for offset, before in edits:
            packed += struct.pack(">QI", offset, len(before))
            packed += before
        return bytes(packed)

    @staticmethod
    def _apply_delivery_delta(payload, delta):
        """Apply one reverse delta to ``payload`` (a bytearray) and return the
        resulting body.  Range deltas mutate in place; a full delta replaces
        the whole body.  Anything unparseable raises DamagedRecord."""
        if not isinstance(delta, (bytes, bytearray)) or len(delta) < 1:
            raise DamagedRecord("delivery delta is missing or truncated")
        view = bytes(delta)
        tag, body = view[:1], view[1:]
        if tag == b"F":
            return bytearray(body)
        if tag != b"R":
            raise DamagedRecord("delivery delta has an unknown format")
        try:
            (count,) = struct.unpack(">H", body[:2])
            pos = 2
            for _ in range(count):
                offset, length = struct.unpack(">QI", body[pos:pos + 12])
                pos += 12
                piece = body[pos:pos + length]
                pos += length
                if len(piece) != length or offset + length > len(payload):
                    raise DamagedRecord("delivery delta is truncated or out of range")
                payload[offset:offset + length] = piece
            if pos != len(body):
                raise DamagedRecord("delivery delta has trailing bytes")
        except struct.error as exc:
            raise DamagedRecord("delivery delta is unparseable") from exc
        return payload

    def enable_delivery(self, name, consumers):
        """Bind ``name`` to two-party delivery and return None.

        The revision current at this moment becomes both consumers' first
        queue item.  Only one name per library may be bound; retrying with
        the same name and the same two consumers is a no-op that never resets
        anyone's progress.  Bad parameters, a non-writable role or a
        conflicting existing binding raise ValueError, an unknown name raises
        KeyError, and a payload that fails verification raises
        DamagedRecord.
        """
        if not isinstance(name, str) \
                or not 1 <= len(name.encode("utf-8")) <= MAX_DELIVERY_NAME_BYTES:
            raise ValueError("delivery name must be 1 to 128 UTF-8 bytes")
        pair = self._validate_delivery_consumers(consumers)
        self._require_writable()
        with self.writer() as db:
            self._check_writable_in(db)
            row = db.execute(
                "SELECT name, consumer_a, consumer_b FROM delivery_state WHERE id = 1"
            ).fetchone()
            if row is not None:
                if row[0] == name and [row[1], row[2]] == pair:
                    return None
                    # Retry of the identical binding: progress is untouched.
                raise ValueError(
                    "this library already has a different delivery binding"
                )
            revision, payload, expected = self.record(db, name)
            if not isinstance(expected, (bytes, bytearray)) or len(expected) != 32:
                raise DamagedRecord(f"record {name!r} has no valid original digest")
            expected = bytes(expected)
            payload = bytes(payload)
            if digest(payload) != expected:
                raise DamagedRecord(f"record {name!r} failed verification")
            if not 1 <= len(payload) <= MAX_DELIVERY_PAYLOAD_BYTES:
                raise ValueError("delivery payloads must be 1 byte to 8 MiB")
            db.execute(
                "INSERT INTO delivery_state (id, name, consumer_a, consumer_b) "
                "VALUES (1, ?, ?, ?)",
                (name, pair[0], pair[1]),
            )
            db.execute(
                "INSERT INTO delivery_items (name, revision, digest, delta) "
                "VALUES (?, ?, ?, NULL)",
                (name, revision, expected),
            )
            db.executemany(
                "INSERT INTO delivery_progress (name, consumer, acked_revision) "
                "VALUES (?, ?, ?)",
                [(name, pair[0], revision - 1), (name, pair[1], revision - 1)],
            )
        return None

    def next_delivery(self, name, consumer):
        """Return ``consumer``'s oldest unconfirmed ``(revision, payload)``.

        Repeated calls return the same revision with its original payload
        even after later commits; the reconstructed body is verified against
        the item's original digest before it is handed out (DamagedRecord on
        failure).  Returns None when nothing is pending.  An unbound name or
        consumer raises ValueError.
        """
        with closing(self.connect()) as db, db:
            db.execute("BEGIN")
            consumer_a, consumer_b = self._delivery_binding_in(db, name)
            if consumer not in (consumer_a, consumer_b):
                raise ValueError(f"consumer {consumer!r} is not bound for {name!r}")
            acked = db.execute(
                "SELECT acked_revision FROM delivery_progress "
                "WHERE name = ? AND consumer = ?",
                (name, consumer),
            ).fetchone()[0]
            item = db.execute(
                "SELECT revision, digest FROM delivery_items "
                "WHERE name = ? AND revision > ? ORDER BY revision ASC LIMIT 1",
                (name, acked),
            ).fetchone()
            if item is None:
                return None
            target_revision, target_digest = item
            current_revision, payload, _current_digest = self.record(db, name)
            # Every revision between the target and the current head must be
            # queued with its reverse delta; the queue is contiguous by
            # construction and this re-check proves it on every pickup.
            rows = db.execute(
                "SELECT revision, delta FROM delivery_items "
                "WHERE name = ? AND revision > ? ORDER BY revision DESC",
                (name, target_revision),
            ).fetchall()
        if len(rows) != current_revision - target_revision:
            raise DamagedRecord(f"delivery queue for {name!r} is missing revisions")
        body = bytearray(payload)
        for index, (delta_revision, delta) in enumerate(rows):
            if delta_revision != current_revision - index:
                raise DamagedRecord(f"delivery queue for {name!r} is missing revisions")
            body = self._apply_delivery_delta(body, delta)
        body = bytes(body)
        if digest(body) != bytes(target_digest):
            raise DamagedRecord(f"delivery payload for {name!r} failed verification")
        return target_revision, body

    def ack_delivery(self, name, consumer, revision):
        """Confirm ``consumer``'s next queue item and return None.

        Only the consumer's immediate next revision may be confirmed;
        retrying the most recent confirmation is a no-op.  Anything else --
        an unbound name or consumer, a skipped, repeated-older or not yet
        pending revision -- raises ValueError.  Once both parties have
        confirmed a revision its item is removed, freeing its slot.  The
        confirmation is durable before this call returns, so an immediate
        force-stop cannot lose it.
        """
        if isinstance(revision, bool) or not isinstance(revision, int) or revision < 1:
            raise ValueError("revision must be a positive integer")
        with self.writer() as db:
            consumer_a, consumer_b = self._delivery_binding_in(db, name)
            if consumer not in (consumer_a, consumer_b):
                raise ValueError(f"consumer {consumer!r} is not bound for {name!r}")
            acked = db.execute(
                "SELECT acked_revision FROM delivery_progress "
                "WHERE name = ? AND consumer = ?",
                (name, consumer),
            ).fetchone()[0]
            if revision == acked:
                return None
            if revision != acked + 1:
                raise ValueError("delivery confirmations must not skip revisions")
            if db.execute(
                "SELECT 1 FROM delivery_items WHERE name = ? AND revision = ?",
                (name, revision),
            ).fetchone() is None:
                raise ValueError(f"revision {revision} is not pending delivery")
            db.execute(
                "UPDATE delivery_progress SET acked_revision = ? "
                "WHERE name = ? AND consumer = ?",
                (revision, name, consumer),
            )
            # A slot frees only once BOTH parties moved past a revision; one
            # party's confirmation alone never does.
            db.execute(
                "DELETE FROM delivery_items WHERE name = ? AND revision <= "
                "(SELECT MIN(acked_revision) FROM delivery_progress WHERE name = ?)",
                (name, name),
            )
        return None

    # ------------------------------------------------------------------
    # Archive export / verification / retirement / archive repair
    # ------------------------------------------------------------------

    def _snapshot_group(self, names):
        """Read the whole group from one consistent WAL snapshot.

        Returns an ordered list of ``{"name", "revision", "digest",
        "payload"}`` and raises DamagedRecord if any stored body does not
        match its original digest.
        """
        entries = []
        with closing(self.connect()) as db:
            db.execute("BEGIN")
            try:
                for name in names:
                    row = self.record(db, name)
                    revision, payload, original_digest = row
                    if not isinstance(original_digest, (bytes, bytearray)) or len(original_digest) != 32:
                        raise DamagedRecord(f"record {name!r} has no valid original digest")
                    original_digest = bytes(original_digest)
                    if digest(payload) != original_digest:
                        raise DamagedRecord(f"record {name!r} failed archive verification")
                    if len(payload) > MAX_PAYLOAD_BYTES:
                        raise ValueError(f"record {name!r} payload exceeds 256 KiB")
                    entries.append({
                        "name": name,
                        "revision": revision,
                        "digest": original_digest,
                        "payload": bytes(payload),
                    })
                db.execute("COMMIT")
            except BaseException:
                db.execute("ROLLBACK")
                raise
        return entries

    def _get_batch_binding(self, export_id):
        """Return ``(names, directory_key, status)`` for a bound export id."""
        with closing(self.connect()) as db:
            row = db.execute(
                "SELECT names, directory, status FROM archive_batches WHERE export_id = ?",
                (export_id,),
            ).fetchone()
        if row is None:
            return None
        return json.loads(row[0]), row[1], row[2]

    def _insert_active_batch(self, export_id, names, directory_key):
        """Register a fresh batch atomically, enforcing one active batch per
        library.  Raises ValueError on a changed binding and RuntimeError
        when another batch is still unfinished."""
        with self.writer() as db:
            row = db.execute(
                "SELECT names, directory, status FROM archive_batches WHERE export_id = ?",
                (export_id,),
            ).fetchone()
            if row is not None:
                bound_names = json.loads(row[0])
                if bound_names != names or row[1] != directory_key:
                    raise ValueError(
                        f"export_id {export_id!r} is already bound to a different name set or directory"
                    )
                return
            active = db.execute(
                "SELECT export_id FROM archive_batches WHERE status = 'active' LIMIT 1"
            ).fetchone()
            if active is not None:
                raise RuntimeError(
                    f"another unfinished archive batch {active[0]!r} is active for this library"
                )
            db.execute(
                """INSERT INTO archive_batches
                       (export_id, names, directory, status, created_at)
                   VALUES (?, ?, ?, 'active', ?)""",
                (export_id, json.dumps(names, ensure_ascii=False), directory_key, time.time()),
            )

    def _mark_batch_complete(self, export_id):
        with self.writer() as db:
            db.execute(
                "UPDATE archive_batches SET status = 'complete', completed_at = ? WHERE export_id = ?",
                (time.time(), export_id),
            )

    @staticmethod
    def _read_batch_state(arch, export_id, names):
        """Load a durable staging state belonging to this exact binding."""
        state_path = arch / STATE_FILE
        if not state_path.is_file():
            return None
        try:
            loaded = json.loads(state_path.read_text("utf-8"))
        except (OSError, ValueError):
            return None
        if (
            isinstance(loaded, dict)
            and loaded.get("format") == FORMAT_STATE
            and loaded.get("export_id") == export_id
            and loaded.get("names") == names
            and isinstance(loaded.get("entries"), list)
            and len(loaded["entries"]) == len(names)
        ):
            return loaded
        return None

    @staticmethod
    def _entries_from_state(state, arch):
        """Rebuild sealed entries (with payloads) from persisted item files."""
        rebuilt = []
        for index, meta in enumerate(state["entries"]):
            rel_file = meta.get("file", f"{ITEMS_DIR}/item-{index:02d}.arc")
            item_path = arch / rel_file
            blob = item_path.read_bytes()
            name, revision, item_digest, payload = _decode_item(blob)
            if (
                meta.get("name") != name
                or meta.get("revision") != revision
                or meta.get("digest") != item_digest.hex()
                or meta.get("file_sha256") != hashlib.sha256(blob).hexdigest()
            ):
                raise DamagedRecord("resumed archive state does not match sealed item")
            rebuilt.append({
                "name": name,
                "revision": revision,
                "digest": item_digest,
                "payload": payload,
                "_blob": blob,
            })
        return rebuilt

    @staticmethod
    def _entry_manifest_dict(entry, index):
        return {
            "name": entry["name"],
            "revision": entry["revision"],
            "digest": entry["digest"].hex(),
            "file": f"{ITEMS_DIR}/item-{index:02d}.arc",
            "size": len(entry["payload"]),
            "file_sha256": hashlib.sha256(entry["_blob"]).hexdigest(),
        }

    def _stage_fresh_archive(self, arch, names, entries):
        """Write every sealed item durably and return manifest entry metadata."""
        items_dir = arch / ITEMS_DIR
        items_dir.mkdir(parents=True, exist_ok=True)
        # A fresh seal into a directory that still holds an abandoned batch's
        # fixed-name artifacts must not leave stale items behind.
        for old in items_dir.glob("item-*.arc"):
            try:
                old.unlink()
            except OSError:
                pass
        for stale_name in (STATE_FILE, MANIFEST_FILE):
            try:
                (arch / stale_name).unlink()
            except FileNotFoundError:
                pass
        staged = []
        for index, entry in enumerate(entries):
            blob = _encode_item(entry["name"], entry["revision"], entry["digest"], entry["payload"])
            _atomic_write_bytes(items_dir / f"item-{index:02d}.arc", blob)
            staged.append({**entry, "_blob": blob})
        return [self._entry_manifest_dict(e, i) for i, e in enumerate(staged)]

    def export_archive(self, export_id, names, directory, *, progress=None):
        """Seal a fixed revision group into ``directory`` and return the
        external checklist ``{name: (revision, digest)}``.

        The full group is snapshotted at one point in time and all sealed item
        files are durable before ``progress`` is first invoked.  The same
        ``(export_id, names, directory)`` call resumes an interrupted batch
        and may re-notify ``progress``.
        """
        if not isinstance(export_id, str) or not export_id:
            raise ValueError("export_id must be a non-empty string")
        names = _validate_names(names)
        directory_key = _directory_key(directory)
        arch = Path(directory_key)
        if arch.exists() and not arch.is_dir():
            raise ValueError("archive directory path exists and is not a directory")

        binding = self._get_batch_binding(export_id)
        if binding is not None:
            bound_names, bound_directory, _status = binding
            if bound_names != names or bound_directory != directory_key:
                raise ValueError(
                    f"export_id {export_id!r} is already bound to a different name set or directory"
                )

        state = self._read_batch_state(arch, export_id, names) if arch.is_dir() else None
        if state is not None:
            # Resume the original sealed point-in-time set from disk.
            entries = self._entries_from_state(state, arch)
            state["entries"] = [self._entry_manifest_dict(e, i) for i, e in enumerate(entries)]
            _atomic_write_json(arch / STATE_FILE, {
                "format": FORMAT_STATE,
                "export_id": export_id,
                "names": names,
                "entries": state["entries"],
            })
        else:
            # Fresh seal (or recovery of a binding whose staging state was
            # lost).  Snapshot and verify the live group BEFORE registering
            # the batch so an unverifiable/oversized record leaves no batch
            # row and no archive artifacts.
            entries = self._snapshot_group(names)
            if binding is None:
                self._insert_active_batch(export_id, names, directory_key)
            arch.mkdir(parents=True, exist_ok=True)
            manifest_entries = self._stage_fresh_archive(arch, names, entries)
            state = {
                "format": FORMAT_STATE,
                "export_id": export_id,
                "names": names,
                "entries": manifest_entries,
            }
            _atomic_write_json(arch / STATE_FILE, state)

        expected = {
            entry["name"]: (entry["revision"], bytes.fromhex(entry["digest"]))
            for entry in state["entries"]
        }

        # Each sealed item is deliverable at this point; notifications may
        # block and may be repeated on resume.  The completion manifest is
        # only published after every notification has returned, so a batch
        # paused inside the first callback can never pass verification.
        for entry in state["entries"]:
            if progress is not None:
                progress(entry["name"], entry["revision"])

        manifest = {
            "format": FORMAT_MANIFEST,
            "export_id": export_id,
            "names": names,
            "entries": state["entries"],
        }
        _atomic_write_json(arch / MANIFEST_FILE, manifest)
        self._mark_batch_complete(export_id)

        # Self-check: the published archive must verify against the checklist
        # we are about to hand back.
        self.read_archive(arch, expected)
        return expected

    @staticmethod
    def _verify_archive(directory, expected):
        """Verify a complete archive against ``expected``.

        Returns ``{name: (revision, payload)}``; raises DamagedRecord for any
        completeness, naming, revision, digest or body mismatch.  Never opens
        the online library.
        """
        checklist = _normalize_expected(expected)
        arch = Path(os.fspath(directory))
        if not arch.is_dir():
            raise DamagedRecord("archive directory does not exist")

        manifest_path = arch / MANIFEST_FILE
        try:
            manifest = json.loads(manifest_path.read_text("utf-8"))
        except FileNotFoundError as exc:
            raise DamagedRecord("archive is incomplete: completion manifest missing") from exc
        except (OSError, ValueError) as exc:
            raise DamagedRecord("archive completion manifest is unreadable") from exc

        if not isinstance(manifest, dict) or manifest.get("format") != FORMAT_MANIFEST:
            raise DamagedRecord("archive manifest has an invalid format")
        names = manifest.get("names")
        entries = manifest.get("entries")
        if not isinstance(names, list) or not isinstance(entries, list):
            raise DamagedRecord("archive manifest has invalid name/entry lists")
        if not 1 <= len(names) <= MAX_ARCHIVE_NAMES or len(names) != len(entries):
            raise DamagedRecord("archive manifest has an invalid group size")
        if len(set(names)) != len(names) or set(names) != set(checklist):
            raise DamagedRecord("archive name set does not match the external checklist")

        arch_resolved = arch.resolve()
        result = {}
        for meta in entries:
            if not isinstance(meta, dict):
                raise DamagedRecord("archive manifest entry is invalid")
            name = meta.get("name")
            rel_file = meta.get("file")
            if not isinstance(name, str) or name not in checklist:
                raise DamagedRecord("archive manifest references an unknown name")
            revision, wanted_digest = checklist[name]
            if meta.get("revision") != revision:
                raise DamagedRecord(f"archive revision mismatch for {name!r}")
            try:
                manifest_digest = bytes.fromhex(meta.get("digest", ""))
            except (TypeError, ValueError) as exc:
                raise DamagedRecord(f"archive digest metadata invalid for {name!r}") from exc
            if manifest_digest != wanted_digest:
                raise DamagedRecord(f"archive digest mismatch for {name!r}")
            if not isinstance(rel_file, str) or not rel_file:
                raise DamagedRecord(f"archive item path missing for {name!r}")
            item_path = (arch / rel_file)
            try:
                item_resolved = item_path.resolve()
                if arch_resolved not in item_resolved.parents and item_resolved != arch_resolved:
                    raise DamagedRecord("archive item escapes the archive directory")
                blob = item_path.read_bytes()
            except OSError as exc:
                raise DamagedRecord(f"archive item for {name!r} is unreadable") from exc
            if meta.get("file_sha256") != hashlib.sha256(blob).hexdigest():
                raise DamagedRecord(f"archive item integrity mismatch for {name!r}")
            item_name, item_revision, item_digest, payload = _decode_item(blob)
            if (item_name, item_revision, item_digest) != (name, revision, wanted_digest):
                raise DamagedRecord(f"archive item metadata mismatch for {name!r}")
            if digest(payload) != wanted_digest:
                raise DamagedRecord(f"archive body digest mismatch for {name!r}")
            result[name] = (revision, payload)

        if set(result) != set(checklist) or len(result) != len(checklist):
            raise DamagedRecord("archive is missing required entries")
        return result

    @staticmethod
    def read_archive(directory, expected):
        """Verify an archive directory against the external checklist.

        Does not open the online library.  Returns
        ``{name: (revision, payload)}`` or raises DamagedRecord.
        """
        return Store._verify_archive(directory, expected)

    def retire_witnesses(self, directory, expected):
        """Verify the archive and the live group, then delete the matching
        local witness rows and reclaim their space.

        Returns the number of witness rows actually removed; retrying with
        the same arguments returns 0 without double counting.  Any
        verification/state rejection happens before a single row is changed.
        """
        self._require_writable()
        self.read_archive(directory, expected)
        checklist = _normalize_expected(expected)

        deleted = 0
        with self.writer() as db:
            self._check_writable_in(db)
            # Confirm the whole sealed group still equals the live revisions
            # and their original digests before touching any witness.
            for name, (revision, original_digest) in checklist.items():
                try:
                    current_revision, _payload, current_digest = self.record(db, name)
                except KeyError as exc:
                    raise StaleRepair(f"record {name!r} is absent from the online library") from exc
                if current_revision != revision or bytes(current_digest) != original_digest:
                    raise StaleRepair(
                        f"online revision/digest for {name!r} no longer matches the archive"
                    )
            for name, (revision, _original_digest) in checklist.items():
                cursor = db.execute(
                    "DELETE FROM witnesses WHERE name = ?",
                    (name,),
                )
                db.execute("DELETE FROM witness_heads WHERE name = ?", (name,))
                deleted += cursor.rowcount if cursor.rowcount is not None and cursor.rowcount > 0 else 0

        if deleted:
            self._vacuum_database()
        return deleted

    def _vacuum_database(self):
        """Rebuild the database so freed witness pages shrink the file.

        A checkpoint after VACUUM is required so that, even while other idle
        connections are open, the rebuilt image is merged into the main
        database file and the WAL is truncated before this call returns.
        """
        with closing(self.connect()) as db:
            db.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
        with closing(self.connect()) as db:
            db.execute("VACUUM")
        with closing(self.connect()) as db:
            db.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()

    def repair_from_archive(self, name, directory, expected):
        """Restore one damaged current record from a verified archive.

        The archive entry must match the target's current revision and
        original digest.  The local witness table is not rebuilt.
        """
        self._require_writable()
        if not isinstance(name, str) or not name:
            raise DamagedRecord("repair target name is invalid")
        verified = self.read_archive(directory, expected)
        checklist = _normalize_expected(expected)
        if name not in verified or name not in checklist:
            raise DamagedRecord(f"archive does not contain target {name!r}")
        revision, archived_payload = verified[name]
        wanted_revision, wanted_digest = checklist[name]

        with self.writer() as db:
            self._check_writable_in(db)
            try:
                current_revision, current_payload, current_digest = self.record(db, name)
            except KeyError as exc:
                raise DamagedRecord(f"online record {name!r} is missing") from exc
            if current_revision != wanted_revision or bytes(current_digest) != wanted_digest:
                raise StaleRepair(
                    f"online revision/digest for {name!r} does not match the archive"
                )
            if digest(current_payload) == current_digest:
                raise StaleRepair(f"record {name!r} is already healthy")
            db.execute(
                "UPDATE records SET payload = ? WHERE name = ?",
                (archived_payload, name),
            )
        return revision, archived_payload

    # ------------------------------------------------------------------
    # Whole-library sync: source packet chain, standby follow, promotion
    # ------------------------------------------------------------------
    #
    # A source maintains ONE packet chain.  ``make_delta`` returns
    # ``(cut, packet)`` where the packet is a self-contained delta against
    # the state at ``base``: applying it needs nothing but the packet bytes
    # and a standby that sits at the base cut.  The cut names the complete
    # committed state the packet advances to.  The most recently issued
    # packet and the base state it was diffed against are persisted, so a
    # retry with the just-issued packet's base returns the identical
    # ``(cut, packet)`` even across writes and reopening.

    @staticmethod
    def _new_cut():
        return f"{time.time_ns():016x}-{os.urandom(8).hex()}"

    @staticmethod
    def _validate_sync_scope(state):
        """Reject libraries outside the whole-library sync scope."""
        if len(state) > MAX_SYNC_NAMES:
            raise ValueError(
                f"library holds {len(state)} names, beyond the {MAX_SYNC_NAMES}-name sync scope"
            )
        for name, entry in state.items():
            name_bytes = name.encode("utf-8")
            if not 1 <= len(name_bytes) <= MAX_SYNC_NAME_BYTES:
                raise ValueError(f"record {name!r} name is outside the 1-128 byte sync scope")
            if len(entry["payload"]) > MAX_PAYLOAD_BYTES:
                raise ValueError(f"record {name!r} payload exceeds 256 KiB")

    @staticmethod
    def _hash_or_none(payload):
        return None if payload is None else digest(payload)

    def _sync_state_snapshot(self, db):
        """Read the committed sync state inside ``db``'s transaction.

        Returns ``{name: entry}`` in name order where an entry carries the
        revision, original digest, current payload, the same-revision
        witness payload (or None) and content hashes used for diffing.
        """
        state = {}
        rows = db.execute(
            "SELECT r.name, COALESCE(h.revision, r.revision) AS revision, r.payload, "
            "COALESCE(h.digest, r.digest) AS digest "
            "FROM records AS r LEFT JOIN record_heads AS h ON h.name = r.name "
            "ORDER BY r.name"
        ).fetchall()
        for name, revision, payload, original_digest in rows:
            witness_row = db.execute(
                "SELECT w.payload, COALESCE(wh.revision, w.revision) AS wrev "
                "FROM witnesses AS w LEFT JOIN witness_heads AS wh ON wh.name = w.name "
                "WHERE w.name = ? AND wrev = ?",
                (name, revision),
            ).fetchone()
            witness = None if witness_row is None else bytes(witness_row[0])
            payload = bytes(payload)
            state[name] = {
                "revision": revision,
                "digest": bytes(original_digest),
                "payload": payload,
                "witness": witness,
                "payload_hash": digest(payload),
                "witness_hash": self._hash_or_none(witness),
            }
        return state

    @staticmethod
    def _encode_packet(identity, secret, epoch, base, cut, final, changes):
        records = [
            {
                "name": name,
                "rev": entry["revision"],
                "dig": entry["digest"].hex(),
                "pay": entry["payload"].hex(),
                "wit": None if entry["witness"] is None else entry["witness"].hex(),
            }
            for name, entry in changes.items()
        ]
        manifest = {
            "format": _PACKET_FORMAT,
            "source": identity,
            "key": secret.hex(),
            "epoch": epoch,
            "base": base,
            "cut": cut,
            "final": bool(final),
            "changes": records,
        }
        body = json.dumps(manifest, ensure_ascii=False, sort_keys=True,
                          separators=(",", ":")).encode("utf-8")
        body_hash = hashlib.sha256(body).digest()
        header = (
            _PACKET_MAGIC
            + struct.pack(">I", len(body))
            + body_hash
            + hmac.new(secret, body_hash, hashlib.sha256).digest()
        )
        return header + body

    @staticmethod
    def _decode_packet(packet):
        """Parse and integrity-check a packet; raise ValueError on any flaw.

        Returns a dict with the chain fields, the authenticated ``changes``
        mapping, the raw ``tag`` and the ``body_hash`` for binding checks.
        """
        try:
            if not isinstance(packet, (bytes, bytearray)):
                raise ValueError("sync packet must be bytes")
            packet = bytes(packet)
            if len(packet) < 72:
                raise ValueError("sync packet is truncated")
            if packet[:4] != _PACKET_MAGIC:
                raise ValueError("sync packet magic mismatch")
            (body_len,) = struct.unpack(">I", packet[4:8])
            body_hash = packet[8:40]
            tag = packet[40:72]
            body = packet[72:]
            if len(body) != body_len:
                raise ValueError("sync packet length mismatch")
            if hashlib.sha256(body).digest() != body_hash:
                raise ValueError("sync packet body checksum mismatch")
            manifest = json.loads(body.decode("utf-8"))
            if not isinstance(manifest, dict) or manifest.get("format") != _PACKET_FORMAT:
                raise ValueError("sync packet format is unsupported")
            identity = manifest["source"]
            key_hex = manifest["key"]
            epoch = manifest["epoch"]
            base = manifest["base"]
            cut = manifest["cut"]
            final = manifest["final"]
            records = manifest["changes"]
            if not isinstance(identity, str) or not identity:
                raise ValueError("sync packet source identity is invalid")
            secret = bytes.fromhex(key_hex)
            if len(secret) != 32:
                raise ValueError("sync packet chain key is invalid")
            expected_tag = hmac.new(secret, body_hash, hashlib.sha256).digest()
            if not hmac.compare_digest(tag, expected_tag):
                raise ValueError("sync packet authentication tag mismatch")
            if not isinstance(epoch, int) or isinstance(epoch, bool) or epoch < 1:
                raise ValueError("sync packet epoch is invalid")
            if base is not None and (not isinstance(base, str) or not base):
                raise ValueError("sync packet base cut is invalid")
            if not isinstance(cut, str) or not cut:
                raise ValueError("sync packet cut is invalid")
            if not isinstance(final, bool):
                raise ValueError("sync packet final flag is invalid")
            if not isinstance(records, list) or len(records) > MAX_SYNC_NAMES:
                raise ValueError("sync packet change set is outside the sync scope")
            changes = {}
            for item in records:
                name = item["name"]
                revision = item["rev"]
                item_digest = bytes.fromhex(item["dig"])
                payload = bytes.fromhex(item["pay"])
                witness_hex = item["wit"]
                witness = None if witness_hex is None else bytes.fromhex(witness_hex)
                if not isinstance(name, str):
                    raise ValueError("sync packet record name is invalid")
                name_bytes = name.encode("utf-8")
                if not 1 <= len(name_bytes) <= MAX_SYNC_NAME_BYTES:
                    raise ValueError("sync packet record name is outside the sync scope")
                if name in changes:
                    raise ValueError("sync packet repeats a record name")
                if not isinstance(revision, int) or isinstance(revision, bool) or revision < 1:
                    raise ValueError("sync packet record revision is invalid")
                if len(item_digest) != 32:
                    raise ValueError("sync packet record digest is invalid")
                if len(payload) > MAX_PAYLOAD_BYTES:
                    raise ValueError("sync packet record payload exceeds 256 KiB")
                changes[name] = {
                    "revision": revision,
                    "digest": item_digest,
                    "payload": payload,
                    "witness": witness,
                }
        except ValueError:
            raise
        except (TypeError, KeyError, AttributeError, UnicodeDecodeError) as exc:
            raise ValueError("sync packet is unparseable") from exc
        return {
            "source": identity,
            "secret": secret,
            "epoch": epoch,
            "base": base,
            "cut": cut,
            "final": final,
            "changes": changes,
        }

    def _connect_sync(self):
        """Open the source's sidecar sync database, creating it if needed.

        The packet chain lives outside the main database file so that
        ``make_delta`` never needs the main database write lock: a hovering
        uncommitted writer on the library cannot block or delay the next
        packet, and never leaks into it either.
        """
        db = sqlite3.connect(os.fspath(self.path) + ".sync", timeout=5)
        db.execute("PRAGMA journal_mode=WAL")
        db.execute("PRAGMA synchronous=FULL")
        db.executescript("""
            CREATE TABLE IF NOT EXISTS sync_meta (
                key TEXT PRIMARY KEY, value TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS sync_chain (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                cut TEXT NOT NULL,
                base_cut TEXT NOT NULL,
                packet BLOB NOT NULL,
                final INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS sync_base (
                name TEXT PRIMARY KEY,
                revision INTEGER NOT NULL,
                digest BLOB NOT NULL,
                payload_hash BLOB NOT NULL,
                witness_hash BLOB
            );
        """)
        return db

    @staticmethod
    def _sync_meta_in(sdb, key):
        row = sdb.execute("SELECT value FROM sync_meta WHERE key = ?", (key,)).fetchone()
        return None if row is None else row[0]

    @staticmethod
    def _set_sync_meta_in(sdb, key, value):
        sdb.execute(
            "INSERT INTO sync_meta (key, value) VALUES (?, ?) "
            "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            (key, value),
        )

    def _issue_packet(self, sdb, base, final, state):
        """Build and durably persist the next chain packet.

        ``sdb`` holds an open write transaction on the sync database, so
        the stored packet and the new diff base commit atomically.
        ``state`` is the committed library snapshot this packet advances
        to.  Returns ``(cut, packet)``.
        """
        identity = self._sync_meta_in(sdb, "source_identity")
        secret_hex = self._sync_meta_in(sdb, "sync_secret")
        epoch_stored = self._sync_meta_in(sdb, "chain_epoch")
        if identity is None:
            identity = os.urandom(16).hex()
            secret_hex = os.urandom(32).hex()
            epoch = 1
            self._set_sync_meta_in(sdb, "source_identity", identity)
            self._set_sync_meta_in(sdb, "sync_secret", secret_hex)
            self._set_sync_meta_in(sdb, "chain_epoch", "1")
        else:
            epoch = int(epoch_stored) + 1
            self._set_sync_meta_in(sdb, "chain_epoch", str(epoch))

        base_rows = sdb.execute(
            "SELECT name, revision, digest, payload_hash, witness_hash FROM sync_base"
        ).fetchall()
        base_map = {row[0]: tuple(row[1:]) for row in base_rows}
        changes = {}
        for name, entry in state.items():
            previous = base_map.get(name)
            if previous is None or previous != (
                entry["revision"], entry["digest"], entry["payload_hash"], entry["witness_hash"]
            ):
                changes[name] = entry

        cut = self._new_cut()
        packet = self._encode_packet(
            identity, bytes.fromhex(secret_hex), epoch, base, cut, final, changes
        )
        sdb.execute("DELETE FROM sync_base")
        sdb.executemany(
            "INSERT INTO sync_base (name, revision, digest, payload_hash, witness_hash) "
            "VALUES (?, ?, ?, ?, ?)",
            [
                (name, entry["revision"], entry["digest"], entry["payload_hash"],
                 entry["witness_hash"])
                for name, entry in state.items()
            ],
        )
        sdb.execute(
            "INSERT INTO sync_chain (id, cut, base_cut, packet, final) VALUES (1, ?, ?, ?, ?) "
            "ON CONFLICT(id) DO UPDATE SET cut=excluded.cut, base_cut=excluded.base_cut, "
            "packet=excluded.packet, final=excluded.final",
            (cut, "" if base is None else base, packet, 1 if final else 0),
        )
        return cut, packet

    def _snapshot_for_sync(self):
        """Read the committed library state and seal flag in one consistent
        read transaction.  WAL readers never block behind a writer, so a
        hovering uncommitted write transaction is simply invisible here."""
        with closing(self.connect()) as db:
            db.execute("BEGIN")
            try:
                sealed = self._meta_in(db, "sealed") is not None
                state = self._sync_state_snapshot(db)
                db.execute("COMMIT")
            except BaseException:
                db.execute("ROLLBACK")
                raise
        return sealed, state

    def _make_delta_locked(self, sdb, base):
        chain = sdb.execute(
            "SELECT cut, base_cut, packet FROM sync_chain WHERE id = 1"
        ).fetchone()
        if chain is not None and base == (chain[1] or None):
            # Retry of the just-issued packet: identical reply, no new
            # state, even after more writes or a reopen.
            return chain[0], bytes(chain[2])
        if self._sync_meta_in(sdb, "final_base") is not None:
            # The chain is complete; only the final packet's own retry
            # (handled above) remains legal.
            raise ValueError("the source is sealed; only the final packet may be re-issued")
        sealed, state = self._snapshot_for_sync()
        expected = None if chain is None else chain[0]
        if base != expected:
            if sealed:
                raise ValueError(
                    "the sealed source's final packet must continue from the latest cut"
                )
            raise ValueError("base must be None for the first packet or the latest issued cut")
        self._validate_sync_scope(state)
        cut, packet = self._issue_packet(sdb, base, sealed, state)
        if sealed:
            # This packet is the final one; it reflects every write
            # confirmed before the seal.
            self._set_sync_meta_in(sdb, "final_base", "" if base is None else base)
            self._set_sync_meta_in(sdb, "final_cut", cut)
        return cut, packet

    def make_delta(self, base=None):
        """Return ``(cut, packet)`` advancing this source's packet chain.

        The first packet uses ``base=None``; every later packet continues
        from the cut the standby just accepted.  Each new packet moves the
        chain to the complete committed state at some instant of this call.
        Re-requesting with the just-issued packet's own base returns the
        identical ``(cut, packet)``, even after more writes or a reopen;
        any other base raises ValueError.  Once the source is sealed, the
        next issued packet is the final one and only it may be re-issued.
        """
        if base is not None and (not isinstance(base, str) or not base):
            raise ValueError("base must be None or a non-empty cut string")
        if self._role() != ROLE_SOURCE:
            raise ValueError("only a source library can issue sync packets")
        with self._sync_lock:
            with closing(self._connect_sync()) as sdb, sdb:
                sdb.execute("BEGIN IMMEDIATE")
                return self._make_delta_locked(sdb, base)

    def seal_source(self):
        """Permanently stop writes on this source; safe to retry.

        After sealing, ``make_delta`` may issue exactly one final packet
        (reflecting every write confirmed before the seal) and then only
        re-issue it.  The seal survives force-stops and reopening.
        """
        if self._role() != ROLE_SOURCE:
            raise ValueError("only a source library can be sealed")
        with self._sync_lock:
            with closing(self.connect()) as db, db:
                db.execute("BEGIN IMMEDIATE")
                if self._meta_in(db, "sealed") is None:
                    self._set_meta_in(db, "sealed", str(time.time()))
        return None

    def apply_delta(self, packet, *, ready=None):
        """Accept the next packet of the bound source chain.

        The new point is staged durably, ``ready()`` is invoked exactly
        once while readers still see the previous point, and the new point
        is published only after the callback returns; a force-stop before
        publishing therefore reopens on the old point.  Returns the
        packet's cut.  Re-applying the most recently accepted packet
        returns its cut again without invoking ``ready``.  Packets from
        another source, out of order, truncated or altered raise
        ValueError and leave the current read point untouched.
        """
        if self._role() != ROLE_STANDBY:
            raise ValueError("only a standby library can apply sync packets")
        if ready is not None and not callable(ready):
            raise ValueError("ready must be a callable")
        with self._apply_lock:
            with closing(self.connect()) as db:
                pending = db.execute(
                    "SELECT cut, packet, state FROM sync_state WHERE id = 1"
                ).fetchone()
            if (
                pending is not None
                and isinstance(packet, (bytes, bytearray))
                and bytes(packet) == bytes(pending[1])
            ):
                # Byte-identical retry of the most recently accepted
                # packet: answer its cut again without another callback.
                if pending[2] == _STATE_PUBLISHED:
                    return pending[0]
                # A previous attempt staged this packet but was stopped
                # before publishing; its callback already fired once, so
                # finish publishing without invoking it again.
                info = self._decode_packet(packet)
                with closing(self.connect()) as db, db:
                    db.execute("BEGIN IMMEDIATE")
                    row = db.execute(
                        "SELECT state FROM sync_state WHERE id = 1"
                    ).fetchone()
                    if row is not None and row[0] == _STATE_SYNCING:
                        self._publish_packet(db, info)
                        db.execute(
                            "UPDATE sync_state SET state = ? WHERE id = 1",
                            (_STATE_PUBLISHED,),
                        )
                return pending[0]
            info = self._decode_packet(packet)
            with closing(self.connect()) as db, db:
                db.execute("BEGIN IMMEDIATE")
                bound_identity = self._meta_in(db, "source_identity")
                bound_secret = self._meta_in(db, "sync_secret")
                if bound_identity is not None and (
                    info["source"] != bound_identity
                    or info["secret"].hex() != bound_secret
                ):
                    raise ValueError("sync packet comes from a different source")
                expected_epoch = int(self._meta_in(db, "chain_epoch") or "0") + 1
                if info["epoch"] != expected_epoch:
                    raise ValueError("sync packet is out of order for this chain")
                if info["base"] != self._meta_in(db, "current_cut"):
                    raise ValueError("sync packet does not continue the accepted chain")
                if bound_identity is None:
                    # The first packet binds this standby to its source.
                    self._set_meta_in(db, "source_identity", info["source"])
                    self._set_meta_in(db, "sync_secret", info["secret"].hex())
                db.execute(
                    "INSERT INTO sync_state (id, cut, packet, state) VALUES (1, ?, ?, ?) "
                    "ON CONFLICT(id) DO UPDATE SET cut=excluded.cut, "
                    "packet=excluded.packet, state=excluded.state",
                    (info["cut"], bytes(packet), _STATE_SYNCING),
                )
            # The staged point is durable; readers still see the old point.
            if ready is not None:
                ready()
            with closing(self.connect()) as db, db:
                db.execute("BEGIN IMMEDIATE")
                row = db.execute("SELECT cut, state FROM sync_state WHERE id = 1").fetchone()
                if row is None or row[0] != info["cut"]:
                    raise RuntimeError("staged sync point was disturbed while publishing")
                if row[1] == _STATE_SYNCING:
                    self._publish_packet(db, info)
                    db.execute("UPDATE sync_state SET state = ? WHERE id = 1", (_STATE_PUBLISHED,))
            return info["cut"]

    def _publish_packet(self, db, info):
        """Apply the staged packet's changes; ``db`` holds a write txn."""
        for name, entry in info["changes"].items():
            db.execute(
                "REPLACE INTO records (name, revision, payload, digest) VALUES (?, ?, ?, ?)",
                (name, entry["revision"], entry["payload"], entry["digest"]),
            )
            db.execute("DELETE FROM witnesses WHERE name = ?", (name,))
            if entry["witness"] is not None:
                db.execute(
                    "INSERT INTO witnesses (name, revision, payload) VALUES (?, ?, ?)",
                    (name, entry["revision"], entry["witness"]),
                )
            # Keep the sidecars authoritative for the accepted state; remove
            # the witness head entirely when the peer has no witness so a
            # missing witness is never fabricated (record()/witness() then
            # fall back to the base table columns).
            db.execute("DELETE FROM record_heads WHERE name = ?", (name,))
            db.execute("DELETE FROM witness_heads WHERE name = ?", (name,))
            if entry["witness"] is not None:
                self._sync_heads_in(
                    db, name, entry["revision"], entry["digest"], entry["revision"]
                )
            else:
                db.execute(
                    "INSERT INTO record_heads (name, revision, digest) VALUES (?, ?, ?)",
                    (name, entry["revision"], entry["digest"]),
                )
            # Taking the body over from the peer invalidates every locally
            # issued edit sheet: the floor moves to the accepted revision and
            # the locally observed touch history no longer describes it.
            db.execute(
                "INSERT INTO patch_state (name, floor_revision) VALUES (?, ?) "
                "ON CONFLICT(name) DO UPDATE SET floor_revision = excluded.floor_revision",
                (name, entry["revision"]),
            )
            db.execute("DELETE FROM patch_history WHERE name = ?", (name,))
            db.execute("DELETE FROM patch_pending WHERE name = ?", (name,))
        self._set_meta_in(db, "current_cut", info["cut"])
        self._set_meta_in(db, "chain_epoch", str(info["epoch"]))
        if info["final"]:
            self._set_meta_in(db, "final_cut", info["cut"])

    def promote(self, cut):
        """Promote this standby to an independent writable library.

        Only the accepted final packet's read point may be promoted:
        ``cut`` must name the source's final cut, already published here.
        Success returns None and is safely retryable with the same cut;
        anything else raises ValueError.  Afterwards this library writes
        on its own, with revisions continuing from the accepted ones.
        """
        if not isinstance(cut, str) or not cut:
            raise ValueError("promote requires the non-empty cut of the accepted final packet")
        with self._apply_lock:
            role = self._role()
            if role == ROLE_PRIMARY:
                if cut == self._meta("promoted_cut"):
                    return None
                raise ValueError("cut does not match this library's promotion point")
            if role != ROLE_STANDBY:
                raise ValueError("only a standby library can be promoted")
            with closing(self.connect()) as db, db:
                db.execute("BEGIN IMMEDIATE")
                final_cut = self._meta_in(db, "final_cut")
                current_cut = self._meta_in(db, "current_cut")
                if final_cut is None or current_cut != final_cut:
                    raise ValueError("the source's final packet has not been accepted yet")
                if cut != current_cut:
                    raise ValueError("cut does not name the accepted final read point")
                self._set_meta_in(db, "role", ROLE_PRIMARY)
                self._set_meta_in(db, "promoted_cut", cut)
        return None
