"""Durable task metadata and opaque result outbox; retains the legacy SQL table name."""

import json
from pathlib import Path
import sqlite3
import time
from uuid import uuid4


def encode(value):
    return json.dumps(value, ensure_ascii=False, allow_nan=False, separators=(",", ":"))


def without_algorithm_config(payload):
    """Hide legacy top-level config copies without rewriting historical data."""
    return {key: value for key, value in payload.items()
            if key not in {"parameters", "effective_parameters", "algorithm_config_version", "config_version",
                           "parameter_schema"}}


class Store:
    def __init__(self, directory):
        self.directory = Path(directory)

    def open(self):
        self.directory.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(self.directory / "agent.sqlite3", isolation_level=None)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS tasks (
                id TEXT PRIMARY KEY, idem TEXT UNIQUE, request TEXT NOT NULL, snapshot TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS reports (
                cursor INTEGER PRIMARY KEY AUTOINCREMENT, task_id TEXT NOT NULL,
                report_id TEXT NOT NULL UNIQUE, envelope TEXT NOT NULL, callback_url TEXT,
                callback_format TEXT NOT NULL, delivery TEXT NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0, next_attempt REAL NOT NULL DEFAULT 0,
                error TEXT, response TEXT
            );
            CREATE INDEX IF NOT EXISTS pending_reports ON reports(delivery, next_attempt);
        """)
        for row in self.db.execute("SELECT id, snapshot FROM tasks").fetchall():
            snapshot = json.loads(row["snapshot"])
            if snapshot["status"] not in {"completed", "cancelled", "failed", "interrupted"}:
                snapshot.update(status="interrupted", error="接入服务已重启；模型状态未恢复，请创建新任务",
                                updated_at=time.time())
                self.db.execute("UPDATE tasks SET snapshot=? WHERE id=?", (encode(snapshot), row["id"]))

    def close(self):
        self.db.close()

    def save_task(self, task):
        request = task.request.model_dump(mode="json")
        self.db.execute("INSERT INTO tasks VALUES (?,?,?,?) ON CONFLICT(id) DO UPDATE SET snapshot=excluded.snapshot",
                        (task.id, request["idempotency_key"], encode(request), encode(task.snapshot())))

    def by_key(self, key):
        return self.db.execute("SELECT * FROM tasks WHERE idem=?", (key,)).fetchone() if key else None

    def task(self, task_id):
        row = self.db.execute("SELECT snapshot FROM tasks WHERE id=?", (task_id,)).fetchone()
        if row is None:
            raise KeyError(task_id)
        return without_algorithm_config(json.loads(row[0]))

    def tasks(self, limit):
        return [without_algorithm_config(json.loads(row[0])) for row in self.db.execute(
            "SELECT snapshot FROM tasks ORDER BY rowid DESC LIMIT ?", (limit,))]

    def add_report(self, task, envelope):
        """Legacy report import only; new algorithm payloads use add_result()."""
        self._enqueue(task, envelope, envelope["report"]["report_id"])

    def add_result(self, task, envelope):
        # Delivery identity is independent of any algorithm-defined report/event ID.
        self._enqueue(task, envelope, uuid4().hex)

    def _enqueue(self, task, envelope, delivery_id):
        request = task.request
        self.db.execute("INSERT INTO reports(task_id, report_id, envelope, callback_url, callback_format, delivery) "
                        "VALUES (?,?,?,?,?,?)",
                        (task.id, delivery_id, encode(envelope), request.callback_url,
                         request.callback_format, "pending" if request.callback_url else "not_configured"))

    def reports(self, task_id, after=0, limit=100):
        rows = self.db.execute("SELECT * FROM reports WHERE task_id=? AND cursor>? ORDER BY cursor LIMIT ?",
                               (task_id, after, limit)).fetchall()
        return [dict(cursor=r["cursor"], **without_algorithm_config(json.loads(r["envelope"])),
                     delivery=dict(status=r["delivery"], attempts=r["attempts"], error=r["error"],
                                   response=json.loads(r["response"]) if r["response"] else None)) for r in rows]

    # Reuse the existing outbox table without deleting historical deliveries.
    results = reports

    def delivery_counts(self, task_id):
        return {r[0]: r[1] for r in self.db.execute("SELECT delivery, COUNT(*) FROM reports WHERE task_id=? GROUP BY delivery", (task_id,))}

    def pending(self):
        return self.db.execute("SELECT * FROM reports WHERE delivery='pending' AND next_attempt<=? ORDER BY cursor LIMIT 10",
                               (time.time(),)).fetchall()

    def delivered(self, cursor, status, attempts, error=None, response=None):
        self.db.execute("UPDATE reports SET delivery=?, attempts=?, error=?, response=?, next_attempt=? WHERE cursor=?",
                        (status, attempts, error, encode(response) if response is not None else None,
                         time.time() + min(60, 2 ** min(attempts, 6)), cursor))

    def retry(self, task_id):
        return self.db.execute("UPDATE reports SET delivery='pending', next_attempt=0, error=NULL "
                               "WHERE task_id=? AND delivery IN ('failed','pending')", (task_id,)).rowcount
