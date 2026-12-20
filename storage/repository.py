"""SQLite persistence for runs (schema: ``storage/schema.sql``).

Re-running the same ``run_id`` replaces that run's rows entirely (in one
transaction), so the DB never holds a half-old, half-new run.
"""
from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from typing import Any, Dict, Iterable, List, Sequence

SCHEMA_PATH = Path(__file__).with_name("schema.sql")

RUN_TABLES = ("batches", "tasks", "verification_votes", "verification_events", "trust_history",
              "scheduler_events", "pi_controller_log", "committed_outputs", "oracle_eval",
              "spark_tasks", "spark_batches", "enforcement_events", "run_summary", "experiments")


class Repository:
    def __init__(self, db_path: str):
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        with self.connect() as conn:
            conn.executescript(SCHEMA_PATH.read_text(encoding="utf-8"))

    def connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.db_path))
        conn.row_factory = sqlite3.Row
        return conn

    # ------------------------------------------------------------------
    def begin_run(self, experiment_row: Dict[str, Any]) -> None:
        run_id = experiment_row["run_id"]
        with self.connect() as conn:
            for table in RUN_TABLES:
                conn.execute(f"DELETE FROM {table} WHERE run_id = ?", (run_id,))
            self._insert(conn, "experiments", [experiment_row])

    def finish_run(self, run_id: str, completed_at: str, status: str = "completed") -> None:
        with self.connect() as conn:
            conn.execute("UPDATE experiments SET completed_at = ?, status = ? WHERE run_id = ?",
                         (completed_at, status, run_id))

    def insert(self, table: str, rows: Sequence[Dict[str, Any]]) -> None:
        if not rows:
            return
        with self.connect() as conn:
            self._insert(conn, table, rows)

    def insert_many(self, tables: Dict[str, Sequence[Dict[str, Any]]]) -> None:
        """Insert rows for several tables in one transaction."""
        with self.connect() as conn:
            for table, rows in tables.items():
                if rows:
                    self._insert(conn, table, rows)

    @staticmethod
    def _insert(conn: sqlite3.Connection, table: str, rows: Sequence[Dict[str, Any]]) -> None:
        columns = list(rows[0].keys())
        placeholders = ", ".join("?" for _ in columns)
        sql = f"INSERT INTO {table} ({', '.join(columns)}) VALUES ({placeholders})"
        conn.executemany(sql, [tuple(_sql_value(r[c]) for c in columns) for r in rows])

    # ------------------------------------------------------------------
    def query(self, sql: str, params: Iterable[Any] = ()) -> List[sqlite3.Row]:
        with self.connect() as conn:
            return list(conn.execute(sql, tuple(params)))


def _sql_value(value: Any) -> Any:
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, (list, dict, tuple)):
        return json.dumps(value)
    return value
