"""Локальная транзакция сервиса и очередь публикаций."""

import sqlite3
from contextlib import closing, contextmanager
from pathlib import Path

from common.contracts import Charge

INFRA = """
CREATE TABLE IF NOT EXISTS outbox (
    event_id TEXT PRIMARY KEY, payload TEXT NOT NULL, sent_at TEXT
);
CREATE INDEX IF NOT EXISTS pending ON outbox(sent_at) WHERE sent_at IS NULL;
CREATE TABLE IF NOT EXISTS rejected (
    seq INTEGER PRIMARY KEY, payload BLOB NOT NULL, error TEXT NOT NULL
);
"""


class Database:
    def __init__(self, path: Path, schema: str):
        path.parent.mkdir(parents=True, exist_ok=True)
        self.path = path
        with self.connect() as db:
            db.execute("PRAGMA journal_mode=WAL")
            db.executescript(INFRA + schema)

    @contextmanager
    def connect(self, *, write=False):
        with closing(sqlite3.connect(self.path, timeout=5)) as db, db:
            db.row_factory = sqlite3.Row
            if write:
                db.execute("BEGIN IMMEDIATE")
            yield db

    def pending(self):
        with self.connect() as db:
            return db.execute(
                "SELECT event_id,payload FROM outbox WHERE sent_at IS NULL ORDER BY rowid LIMIT 50"
            ).fetchall()

    def mark_sent(self, event_id):
        with self.connect(write=True) as db:
            db.execute("UPDATE outbox SET sent_at=CURRENT_TIMESTAMP WHERE event_id=?", (event_id,))

    def reject(self, seq, payload, error):
        with self.connect(write=True) as db:
            db.execute("INSERT OR IGNORE INTO rejected VALUES (?,?,?)", (seq, payload, error))


def enqueue(db: sqlite3.Connection, event: Charge):
    db.execute(
        "INSERT INTO outbox(event_id,payload) VALUES (?,?)", (str(event.event_id), event.model_dump_json())
    )
