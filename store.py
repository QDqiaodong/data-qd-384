"""A SQLite WAL record store with revision-bound repair evidence.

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
"""

import hashlib
import json
import os
import sqlite3
import struct
import tempfile
import time
from contextlib import closing, contextmanager
from dataclasses import dataclass
from pathlib import Path


MAX_ARCHIVE_NAMES = 8
MAX_PAYLOAD_BYTES = 256 * 1024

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


@dataclass(frozen=True)
class Ticket:
    name: str
    revision: int
    observed: bytes
    digest: bytes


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
    def __init__(self, path):
        self.path = path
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
            """)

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
        with self.writer() as db:
            current = db.execute("SELECT revision FROM records WHERE name = ?", (name,)).fetchone()
            revision = 1 if current is None else current[0] + 1
            db.execute("REPLACE INTO records VALUES (?, ?, ?, ?)", (name, revision, payload, digest(payload)))
            db.execute("REPLACE INTO witnesses VALUES (?, ?, ?)", (name, revision, payload))
        return revision

    @staticmethod
    def record(db, name):
        row = db.execute("SELECT revision, payload, digest FROM records WHERE name = ?", (name,)).fetchone()
        if row is None:
            raise KeyError(name)
        return row

    @staticmethod
    def witness(db, name, revision, expected):
        row = db.execute("SELECT payload FROM witnesses WHERE name = ? AND revision = ?", (name, revision)).fetchone()
        if row is None or digest(row[0]) != expected:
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
        with self.writer() as db:
            state = self.record(db, ticket.name)
            if state != (ticket.revision, ticket.observed, ticket.digest) or digest(state[1]) == state[2]:
                raise StaleRepair("record changed since inspection")
            payload = self.witness(db, ticket.name, ticket.revision, ticket.digest)
            db.execute("UPDATE records SET payload = ? WHERE name = ?", (payload, ticket.name))
            return ticket.revision, payload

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
        self.read_archive(directory, expected)
        checklist = _normalize_expected(expected)

        deleted = 0
        with self.writer() as db:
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
                    "DELETE FROM witnesses WHERE name = ? AND revision = ?",
                    (name, revision),
                )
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
        if not isinstance(name, str) or not name:
            raise DamagedRecord("repair target name is invalid")
        verified = self.read_archive(directory, expected)
        checklist = _normalize_expected(expected)
        if name not in verified or name not in checklist:
            raise DamagedRecord(f"archive does not contain target {name!r}")
        revision, archived_payload = verified[name]
        wanted_revision, wanted_digest = checklist[name]

        with self.writer() as db:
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
