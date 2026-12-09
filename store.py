"""A SQLite WAL record store with revision-bound repair evidence."""

import hashlib
import sqlite3
from contextlib import closing, contextmanager
from dataclasses import dataclass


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
