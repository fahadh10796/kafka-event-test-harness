"""Event store backed by sqlite3 (stdlib).

Default is an in-memory database (``:memory:``) so the demo and tests
run anywhere with zero setup. Pass a file path for a persistent store.

Two tables:
  * ``events``       -- schema-valid events, keyed by event_id
  * ``error_events`` -- rejected events plus the validation reason
"""
from __future__ import annotations

import json
import sqlite3
import threading
from typing import Any


class EventStore:
    def __init__(self, db_path: str = ":memory:") -> None:
        # check_same_thread=False + a lock: the consumer thread writes
        # while the test thread reads (polling assertions).
        self._conn = sqlite3.connect(db_path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._lock = threading.Lock()
        with self._lock:
            self._conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS events (
                    event_id    TEXT PRIMARY KEY,
                    customer_id TEXT NOT NULL,
                    event_type  TEXT NOT NULL,
                    amount      REAL NOT NULL,
                    currency    TEXT NOT NULL,
                    occurred_at TEXT NOT NULL,
                    raw         TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS error_events (
                    id       INTEGER PRIMARY KEY AUTOINCREMENT,
                    event_id TEXT,
                    reason   TEXT NOT NULL,
                    raw      TEXT NOT NULL
                );
                """
            )
            self._conn.commit()

    # -- writes ---------------------------------------------------------
    def insert_event(self, event: dict[str, Any]) -> bool:
        """Insert a valid event. Returns False if event_id already exists
        (idempotent re-delivery: the first copy wins, no overwrite)."""
        with self._lock:
            cur = self._conn.execute(
                """
                INSERT OR IGNORE INTO events
                    (event_id, customer_id, event_type, amount, currency,
                     occurred_at, raw)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    event["event_id"],
                    event["customer_id"],
                    event["event_type"],
                    float(event["amount"]),
                    event["currency"],
                    event["occurred_at"],
                    json.dumps(event, sort_keys=True),
                ),
            )
            self._conn.commit()
            return cur.rowcount == 1

    def insert_error(self, event: Any, reason: str) -> None:
        event_id = event.get("event_id") if isinstance(event, dict) else None
        with self._lock:
            self._conn.execute(
                "INSERT INTO error_events (event_id, reason, raw) VALUES (?, ?, ?)",
                (event_id, reason, json.dumps(event, sort_keys=True, default=str)),
            )
            self._conn.commit()

    # -- reads ----------------------------------------------------------
    def get_event(self, event_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT raw FROM events WHERE event_id = ?", (event_id,)
            ).fetchone()
        return json.loads(row["raw"]) if row else None

    def list_events(
        self,
        customer_id: str | None = None,
        event_type: str | None = None,
    ) -> list[dict[str, Any]]:
        query = "SELECT raw FROM events WHERE 1=1"
        params: list[str] = []
        if customer_id is not None:
            query += " AND customer_id = ?"
            params.append(customer_id)
        if event_type is not None:
            query += " AND event_type = ?"
            params.append(event_type)
        query += " ORDER BY occurred_at, event_id"
        with self._lock:
            rows = self._conn.execute(query, params).fetchall()
        return [json.loads(r["raw"]) for r in rows]

    def list_errors(self, event_id: str | None = None) -> list[dict[str, Any]]:
        query = "SELECT event_id, reason, raw FROM error_events WHERE 1=1"
        params: list[str] = []
        if event_id is not None:
            query += " AND event_id = ?"
            params.append(event_id)
        query += " ORDER BY id"
        with self._lock:
            rows = self._conn.execute(query, params).fetchall()
        return [
            {
                "event_id": r["event_id"],
                "reason": r["reason"],
                "event": json.loads(r["raw"]),
            }
            for r in rows
        ]

    def count_events(self) -> int:
        with self._lock:
            row = self._conn.execute("SELECT COUNT(*) AS n FROM events").fetchone()
        return int(row["n"])

    def count_errors(self) -> int:
        with self._lock:
            row = self._conn.execute(
                "SELECT COUNT(*) AS n FROM error_events"
            ).fetchone()
        return int(row["n"])

    def close(self) -> None:
        with self._lock:
            self._conn.close()
