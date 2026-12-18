from __future__ import annotations

import json
import sqlite3
import time
from pathlib import Path
from typing import Any

_RUNS_MIGRATIONS = (
    ("repair_attempts", "INTEGER NOT NULL DEFAULT 0"),
    ("step_count", "INTEGER NOT NULL DEFAULT 0"),
    ("total_tokens", "INTEGER NOT NULL DEFAULT 0"),
    ("total_cost_usd", "REAL NOT NULL DEFAULT 0.0"),
)

_RUNS_UPDATABLE_FIELDS = {
    "source_fingerprint",
    "schema_fingerprint",
    "refusal_reason",
    "repair_attempts",
    "step_count",
    "total_tokens",
    "total_cost_usd",
}


class RunStore:
    """Small durable run journal. Node outputs are committed atomically as JSON artifacts."""

    def __init__(self, path: str | Path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(self.path)
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA synchronous=FULL")
        self.conn.executescript("""
        CREATE TABLE IF NOT EXISTS runs(
            run_id TEXT PRIMARY KEY,
            month TEXT NOT NULL,
            status TEXT NOT NULL,
            current_stage TEXT NOT NULL,
            source_fingerprint TEXT,
            schema_fingerprint TEXT,
            repair_attempts INTEGER NOT NULL DEFAULT 0,
            step_count INTEGER NOT NULL DEFAULT 0,
            total_tokens INTEGER NOT NULL DEFAULT 0,
            total_cost_usd REAL NOT NULL DEFAULT 0.0,
            updated_at REAL NOT NULL,
            refusal_reason TEXT
        );
        CREATE TABLE IF NOT EXISTS artifacts(run_id TEXT NOT NULL, name TEXT NOT NULL, payload TEXT NOT NULL, created_at REAL NOT NULL, PRIMARY KEY(run_id,name));
        CREATE TABLE IF NOT EXISTS events(id INTEGER PRIMARY KEY AUTOINCREMENT, run_id TEXT NOT NULL, stage TEXT NOT NULL, event TEXT NOT NULL, payload TEXT NOT NULL, created_at REAL NOT NULL);
        """)
        self._migrate_runs_table()
        self.conn.commit()

    def _migrate_runs_table(self) -> None:
        existing_cols = {
            row[1] for row in self.conn.execute("PRAGMA table_info(runs)").fetchall()
        }
        for col_name, col_def in _RUNS_MIGRATIONS:
            if col_name not in existing_cols:
                self.conn.execute(f"ALTER TABLE runs ADD COLUMN {col_name} {col_def}")

    def ensure_run(self, run_id: str, month: str):
        self.conn.execute(
            """INSERT OR IGNORE INTO runs(
                run_id, month, status, current_stage, source_fingerprint, schema_fingerprint, updated_at, refusal_reason
            ) VALUES(?,?,?,?,?,?,?,?)""",
            (run_id, month, "RUNNING", "STARTED", None, None, time.time(), None),
        )
        self.conn.commit()

    def set_stage(self, run_id: str, stage: str, status: str | None = None, **kwargs):
        fields: dict[str, Any] = {"current_stage": stage, "updated_at": time.time()}
        if status:
            fields["status"] = status
        fields.update({k: v for k, v in kwargs.items() if k in _RUNS_UPDATABLE_FIELDS})
        sql = "UPDATE runs SET " + ", ".join(f"{k}=?" for k in fields) + " WHERE run_id=?"
        self.conn.execute(sql, (*fields.values(), run_id))
        self.conn.commit()
    def save(self, run_id: str, name: str, payload: Any):
        self.conn.execute("INSERT OR REPLACE INTO artifacts VALUES(?,?,?,?)", (run_id,name,json.dumps(payload,default=str),time.time())); self.conn.commit()
    def load(self, run_id: str, name: str):
        row=self.conn.execute("SELECT payload FROM artifacts WHERE run_id=? AND name=?",(run_id,name)).fetchone()
        return json.loads(row[0]) if row else None
    def event(self, run_id: str, stage: str, event: str, payload: Any = None):
        self.conn.execute("INSERT INTO events(run_id,stage,event,payload,created_at) VALUES(?,?,?,?,?)",(run_id,stage,event,json.dumps(payload or {},default=str),time.time())); self.conn.commit()
    def events(self, run_id: str):
        return self.conn.execute("SELECT stage,event,payload,created_at FROM events WHERE run_id=? ORDER BY id", (run_id,)).fetchall()
    def close(self): self.conn.close()
