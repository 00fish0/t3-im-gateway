"""SQLite persistence for IM routes, deduplication, and watcher state."""

from __future__ import annotations

import sqlite3
import time
from pathlib import Path
from threading import RLock

from t3_im_gateway.models import RouteBinding, SharedSyncSlot, TrackedRun

_SCHEMA = """
CREATE TABLE IF NOT EXISTS bindings (
    channel_key TEXT PRIMARY KEY,
    data TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS shared_slots (
    slot_name TEXT PRIMARY KEY,
    data TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS seen_messages (
    platform TEXT NOT NULL,
    message_id TEXT NOT NULL,
    PRIMARY KEY (platform, message_id)
);
CREATE TABLE IF NOT EXISTS tracked_runs (
    id INTEGER PRIMARY KEY,
    channel_key TEXT NOT NULL,
    pending_request_id TEXT,
    notified_terminal INTEGER NOT NULL,
    created_at REAL NOT NULL,
    data TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS tracked_active ON tracked_runs (notified_terminal, id);
CREATE INDEX IF NOT EXISTS tracked_pending ON tracked_runs (channel_key, created_at DESC, id DESC)
    WHERE notified_terminal = 0 AND pending_request_id IS NOT NULL;
CREATE TABLE IF NOT EXISTS meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
"""


class StateStore:
    def __init__(self, db_path: Path):
        self._db_path = db_path
        self._lock = RLock()
        self._connection: sqlite3.Connection | None = None

    def init_db(self) -> None:
        with self._lock:
            if self._connection is not None:
                return
            self._db_path.parent.mkdir(parents=True, exist_ok=True)
            db = sqlite3.connect(self._db_path, check_same_thread=False)
            try:
                db.execute("PRAGMA journal_mode=WAL")
                db.executescript(_SCHEMA)
            except Exception:
                db.close()
                raise
            self._connection = db

    @property
    def _db(self) -> sqlite3.Connection:
        if self._connection is None:
            self.init_db()
        assert self._connection is not None
        return self._connection

    def close(self) -> None:
        with self._lock:
            if self._connection is not None:
                self._connection.close()
                self._connection = None

    def get_binding(self, channel_key: str) -> RouteBinding | None:
        with self._lock:
            row = self._db.execute(
                "SELECT data FROM bindings WHERE channel_key = ?", (channel_key,)
            ).fetchone()
        return RouteBinding.model_validate_json(row[0]) if row else None

    def upsert_binding(self, binding: RouteBinding) -> RouteBinding:
        binding.updated_at = time.time()
        with self._lock, self._db as db:
            db.execute(
                "INSERT INTO bindings VALUES (?, ?) ON CONFLICT(channel_key) "
                "DO UPDATE SET data = excluded.data",
                (binding.channel_key, binding.model_dump_json()),
            )
        return binding

    def get_shared_slot(self, slot_name: str = "owner") -> SharedSyncSlot:
        with self._lock:
            row = self._db.execute(
                "SELECT data FROM shared_slots WHERE slot_name = ?", (slot_name,)
            ).fetchone()
        return SharedSyncSlot.model_validate_json(row[0]) if row else SharedSyncSlot(slot_name=slot_name)

    def update_shared_slot(self, slot: SharedSyncSlot) -> SharedSyncSlot:
        slot.updated_at = time.time()
        with self._lock, self._db as db:
            db.execute(
                "INSERT INTO shared_slots VALUES (?, ?) ON CONFLICT(slot_name) "
                "DO UPDATE SET data = excluded.data",
                (slot.slot_name, slot.model_dump_json()),
            )
        return slot

    def record_message_seen(self, platform: str, message_id: str) -> bool:
        with self._lock, self._db as db:
            cursor = db.execute(
                "INSERT INTO seen_messages VALUES (?, ?) ON CONFLICT DO NOTHING",
                (platform, message_id),
            )
            return cursor.rowcount == 1

    def add_tracked_run(self, run: TrackedRun) -> TrackedRun:
        run.updated_at = time.time()
        run.created_at = run.created_at or run.updated_at
        with self._lock, self._db as db:
            cursor = db.execute(
                "INSERT INTO tracked_runs (channel_key, pending_request_id, notified_terminal, created_at, data) "
                "VALUES (?, ?, ?, ?, ?)",
                self._run_values(run),
            )
            run.id = cursor.lastrowid
        return run

    @staticmethod
    def _run_values(run: TrackedRun) -> tuple[str, str | None, bool, float, str]:
        return (
            run.channel_key, run.pending_request_id, run.notified_terminal,
            run.created_at, run.model_dump_json(exclude={"id"}),
        )

    @staticmethod
    def _load_run(row: tuple[int, str]) -> TrackedRun:
        run = TrackedRun.model_validate_json(row[1])
        run.id = row[0]
        return run

    def update_tracked_run(self, run: TrackedRun) -> None:
        if run.id is None:
            raise ValueError("Cannot update a tracked run without a database ID")
        run.updated_at = time.time()
        with self._lock, self._db as db:
            db.execute(
                "UPDATE tracked_runs SET channel_key = ?, pending_request_id = ?, "
                "notified_terminal = ?, created_at = ?, data = ? WHERE id = ?",
                (*self._run_values(run), run.id),
            )

    def list_active_tracked_runs(self) -> list[TrackedRun]:
        with self._lock:
            rows = self._db.execute(
                "SELECT id, data FROM tracked_runs WHERE notified_terminal = 0 ORDER BY id"
            ).fetchall()
        return [self._load_run(row) for row in rows]

    def get_latest_pending_run(self, channel_key: str) -> TrackedRun | None:
        with self._lock:
            row = self._db.execute(
                "SELECT id, data FROM tracked_runs WHERE channel_key = ? AND notified_terminal = 0 "
                "AND pending_request_id IS NOT NULL ORDER BY created_at DESC, id DESC LIMIT 1",
                (channel_key,),
            ).fetchone()
        return self._load_run(row) if row else None

    def get_meta(self, key: str) -> str | None:
        with self._lock:
            row = self._db.execute("SELECT value FROM meta WHERE key = ?", (key,)).fetchone()
        return row[0] if row else None

    def set_meta(self, key: str, value: str) -> None:
        with self._lock, self._db as db:
            db.execute(
                "INSERT INTO meta VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                (key, value),
            )
