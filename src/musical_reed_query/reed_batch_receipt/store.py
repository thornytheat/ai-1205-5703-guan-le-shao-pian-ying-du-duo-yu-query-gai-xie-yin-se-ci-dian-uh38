"""SQLite WAL persistence for resumable batch receipts and row attempt history.

The current-state table is keyed by ``(batch_id, row_id)`` so a re-upload that
reconciles the same row updates its receipt in place (no duplicate current
receipts).  Every executed attempt is additionally appended to
``batch_row_attempts`` so superseded conclusions remain traceable without ever
rewriting the hash-chained audit ledger.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from musical_reed_query.core import open_wal_connection


class BatchReceiptStore:
    """Append-friendly SQLite store for batch receipts and per-row receipts."""

    def __init__(self, db_path: str | Path) -> None:
        self._db_path = Path(db_path)
        self._init_schema()

    def _init_schema(self) -> None:
        conn = open_wal_connection(self._db_path)
        try:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS batch_receipts (
                    batch_id TEXT PRIMARY KEY,
                    batch_key TEXT NOT NULL,
                    status TEXT NOT NULL,
                    delivery_mode TEXT NOT NULL,
                    delivery_decision_json TEXT NOT NULL,
                    input_json TEXT NOT NULL DEFAULT '[]',
                    options_json TEXT NOT NULL DEFAULT '{}',
                    created_at_utc TEXT NOT NULL,
                    updated_at_utc TEXT NOT NULL
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS batch_row_receipts (
                    batch_id TEXT NOT NULL,
                    row_id TEXT NOT NULL,
                    row_index INTEGER NOT NULL,
                    status TEXT NOT NULL,
                    attempt INTEGER NOT NULL DEFAULT 1,
                    content_fingerprint TEXT NOT NULL,
                    previous_fingerprint TEXT,
                    change_reasons_json TEXT NOT NULL DEFAULT '[]',
                    strength_signature TEXT NOT NULL DEFAULT '',
                    tip_signature TEXT NOT NULL DEFAULT '',
                    timbre_signature TEXT NOT NULL DEFAULT '',
                    verdict TEXT NOT NULL DEFAULT 'PENDING',
                    passed INTEGER NOT NULL DEFAULT 0,
                    deliverable INTEGER NOT NULL DEFAULT 0,
                    result_json TEXT,
                    conclusion_json TEXT,
                    ledger_seq_id INTEGER,
                    ledger_entry_hash TEXT,
                    error_code TEXT,
                    error_message TEXT,
                    created_at_utc TEXT NOT NULL,
                    completed_at_utc TEXT,
                    updated_at_utc TEXT NOT NULL,
                    PRIMARY KEY (batch_id, row_id)
                )
                """
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_batch_rows_batch ON batch_row_receipts(batch_id, row_index)"
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS batch_row_attempts (
                    attempt_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    batch_id TEXT NOT NULL,
                    row_id TEXT NOT NULL,
                    attempt INTEGER NOT NULL,
                    content_fingerprint TEXT NOT NULL,
                    status TEXT NOT NULL,
                    verdict TEXT NOT NULL DEFAULT 'PENDING',
                    passed INTEGER NOT NULL DEFAULT 0,
                    deliverable INTEGER NOT NULL DEFAULT 0,
                    result_json TEXT,
                    conclusion_json TEXT,
                    ledger_seq_id INTEGER,
                    ledger_entry_hash TEXT,
                    change_reasons_json TEXT NOT NULL DEFAULT '[]',
                    error_code TEXT,
                    error_message TEXT,
                    created_at_utc TEXT NOT NULL,
                    completed_at_utc TEXT,
                    superseded_at_utc TEXT
                )
                """
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_batch_attempts_row ON batch_row_attempts(batch_id, row_id, attempt)"
            )
        finally:
            conn.close()

    # ------------------------------------------------------------------ batches

    def get_batch(self, batch_id: str) -> dict[str, Any] | None:
        conn = open_wal_connection(self._db_path)
        try:
            row = conn.execute(
                "SELECT * FROM batch_receipts WHERE batch_id = ?", (batch_id,)
            ).fetchone()
            return self._batch_row_to_dict(row) if row is not None else None
        finally:
            conn.close()

    def list_batches(self, limit: int = 100) -> list[dict[str, Any]]:
        conn = open_wal_connection(self._db_path)
        try:
            rows = conn.execute(
                "SELECT * FROM batch_receipts ORDER BY updated_at_utc DESC LIMIT ?", (limit,)
            ).fetchall()
            return [self._batch_row_to_dict(r) for r in rows]
        finally:
            conn.close()

    def upsert_batch(
        self,
        *,
        batch_id: str,
        batch_key: str,
        status: str,
        delivery_mode: str,
        delivery_decision: dict[str, Any],
        input_rows: list[dict[str, Any]],
        options: dict[str, Any],
        created_at_utc: str,
        updated_at_utc: str,
    ) -> None:
        conn = open_wal_connection(self._db_path)
        try:
            conn.execute("BEGIN IMMEDIATE;")
            existing = conn.execute(
                "SELECT created_at_utc FROM batch_receipts WHERE batch_id = ?", (batch_id,)
            ).fetchone()
            created = existing["created_at_utc"] if existing is not None else created_at_utc
            conn.execute(
                """
                INSERT INTO batch_receipts(
                    batch_id, batch_key, status, delivery_mode, delivery_decision_json,
                    input_json, options_json, created_at_utc, updated_at_utc
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(batch_id) DO UPDATE SET
                    batch_key = excluded.batch_key,
                    status = excluded.status,
                    delivery_mode = excluded.delivery_mode,
                    delivery_decision_json = excluded.delivery_decision_json,
                    input_json = excluded.input_json,
                    options_json = excluded.options_json,
                    updated_at_utc = excluded.updated_at_utc
                """,
                (
                    batch_id,
                    batch_key,
                    status,
                    delivery_mode,
                    json.dumps(delivery_decision, sort_keys=True, ensure_ascii=False),
                    json.dumps(input_rows, sort_keys=True, ensure_ascii=False),
                    json.dumps(options, sort_keys=True, ensure_ascii=False),
                    created,
                    updated_at_utc,
                ),
            )
            conn.execute("COMMIT;")
        except Exception:
            conn.execute("ROLLBACK;")
            raise
        finally:
            conn.close()

    # -------------------------------------------------------------------- rows

    def list_rows(self, batch_id: str) -> list[dict[str, Any]]:
        conn = open_wal_connection(self._db_path)
        try:
            rows = conn.execute(
                """
                SELECT * FROM batch_row_receipts
                WHERE batch_id = ?
                ORDER BY row_index ASC, row_id ASC
                """,
                (batch_id,),
            ).fetchall()
            return [self._row_row_to_dict(r) for r in rows]
        finally:
            conn.close()

    def get_row(self, batch_id: str, row_id: str) -> dict[str, Any] | None:
        conn = open_wal_connection(self._db_path)
        try:
            row = conn.execute(
                "SELECT * FROM batch_row_receipts WHERE batch_id = ? AND row_id = ?",
                (batch_id, row_id),
            ).fetchone()
            return self._row_row_to_dict(row) if row is not None else None
        finally:
            conn.close()

    def upsert_row(self, row: dict[str, Any]) -> None:
        """Insert or update the current receipt row (one current row per identity)."""
        conn = open_wal_connection(self._db_path)
        try:
            conn.execute("BEGIN IMMEDIATE;")
            conn.execute(
                """
                INSERT INTO batch_row_receipts(
                    batch_id, row_id, row_index, status, attempt, content_fingerprint,
                    previous_fingerprint, change_reasons_json, strength_signature,
                    tip_signature, timbre_signature, verdict, passed, deliverable,
                    result_json, conclusion_json, ledger_seq_id, ledger_entry_hash,
                    error_code, error_message, created_at_utc, completed_at_utc, updated_at_utc
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(batch_id, row_id) DO UPDATE SET
                    row_index = excluded.row_index,
                    status = excluded.status,
                    attempt = excluded.attempt,
                    content_fingerprint = excluded.content_fingerprint,
                    previous_fingerprint = excluded.previous_fingerprint,
                    change_reasons_json = excluded.change_reasons_json,
                    strength_signature = excluded.strength_signature,
                    tip_signature = excluded.tip_signature,
                    timbre_signature = excluded.timbre_signature,
                    verdict = excluded.verdict,
                    passed = excluded.passed,
                    deliverable = excluded.deliverable,
                    result_json = excluded.result_json,
                    conclusion_json = excluded.conclusion_json,
                    ledger_seq_id = excluded.ledger_seq_id,
                    ledger_entry_hash = excluded.ledger_entry_hash,
                    error_code = excluded.error_code,
                    error_message = excluded.error_message,
                    completed_at_utc = excluded.completed_at_utc,
                    updated_at_utc = excluded.updated_at_utc
                """,
                (
                    row["batch_id"],
                    row["row_id"],
                    int(row["row_index"]),
                    row["status"],
                    int(row["attempt"]),
                    row["content_fingerprint"],
                    row.get("previous_fingerprint"),
                    json.dumps(row.get("change_reasons", []), sort_keys=True, ensure_ascii=False),
                    row.get("strength_signature", ""),
                    row.get("tip_signature", ""),
                    row.get("timbre_signature", ""),
                    row.get("verdict", "PENDING"),
                    1 if row.get("passed") else 0,
                    1 if row.get("deliverable") else 0,
                    json.dumps(row["result"], sort_keys=True, ensure_ascii=False) if row.get("result") is not None else None,
                    json.dumps(row["conclusion"], sort_keys=True, ensure_ascii=False) if row.get("conclusion") is not None else None,
                    row.get("ledger_seq_id"),
                    row.get("ledger_entry_hash"),
                    row.get("error_code"),
                    row.get("error_message"),
                    row.get("created_at_utc") or _now(),
                    row.get("completed_at_utc"),
                    row.get("updated_at_utc") or _now(),
                ),
            )
            conn.execute("COMMIT;")
        except Exception:
            conn.execute("ROLLBACK;")
            raise
        finally:
            conn.close()

    def insert_attempt(self, attempt: dict[str, Any]) -> int:
        """Append an immutable per-attempt history record; returns attempt_id."""
        conn = open_wal_connection(self._db_path)
        try:
            conn.execute("BEGIN IMMEDIATE;")
            cur = conn.execute(
                """
                INSERT INTO batch_row_attempts(
                    batch_id, row_id, attempt, content_fingerprint, status, verdict,
                    passed, deliverable, result_json, conclusion_json, ledger_seq_id,
                    ledger_entry_hash, change_reasons_json, error_code, error_message,
                    created_at_utc, completed_at_utc, superseded_at_utc
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    attempt["batch_id"],
                    attempt["row_id"],
                    int(attempt["attempt"]),
                    attempt["content_fingerprint"],
                    attempt["status"],
                    attempt.get("verdict", "PENDING"),
                    1 if attempt.get("passed") else 0,
                    1 if attempt.get("deliverable") else 0,
                    json.dumps(attempt["result"], sort_keys=True, ensure_ascii=False) if attempt.get("result") is not None else None,
                    json.dumps(attempt["conclusion"], sort_keys=True, ensure_ascii=False) if attempt.get("conclusion") is not None else None,
                    attempt.get("ledger_seq_id"),
                    attempt.get("ledger_entry_hash"),
                    json.dumps(attempt.get("change_reasons", []), sort_keys=True, ensure_ascii=False),
                    attempt.get("error_code"),
                    attempt.get("error_message"),
                    attempt.get("created_at_utc") or _now(),
                    attempt.get("completed_at_utc"),
                    attempt.get("superseded_at_utc"),
                ),
            )
            attempt_id = int(cur.lastrowid)
            conn.execute("COMMIT;")
            return attempt_id
        except Exception:
            conn.execute("ROLLBACK;")
            raise
        finally:
            conn.close()

    def mark_latest_attempts_superseded(
        self, batch_id: str, row_id: str, *, superseded_at_utc: str
    ) -> int:
        """Mark every non-superseded historical attempt of a row as superseded."""
        conn = open_wal_connection(self._db_path)
        try:
            conn.execute("BEGIN IMMEDIATE;")
            cur = conn.execute(
                """
                UPDATE batch_row_attempts
                SET superseded_at_utc = ?
                WHERE batch_id = ? AND row_id = ? AND superseded_at_utc IS NULL
                """,
                (superseded_at_utc, batch_id, row_id),
            )
            conn.execute("COMMIT;")
            return int(cur.rowcount)
        except Exception:
            conn.execute("ROLLBACK;")
            raise
        finally:
            conn.close()

    def list_attempts(self, batch_id: str, row_id: str) -> list[dict[str, Any]]:
        conn = open_wal_connection(self._db_path)
        try:
            rows = conn.execute(
                """
                SELECT * FROM batch_row_attempts
                WHERE batch_id = ? AND row_id = ?
                ORDER BY attempt ASC, attempt_id ASC
                """,
                (batch_id, row_id),
            ).fetchall()
            return [self._attempt_row_to_dict(r) for r in rows]
        finally:
            conn.close()

    # ----------------------------------------------------------------- mappers

    @staticmethod
    def _batch_row_to_dict(row: Any) -> dict[str, Any]:
        return {
            "batch_id": str(row["batch_id"]),
            "batch_key": str(row["batch_key"]),
            "status": str(row["status"]),
            "delivery_mode": str(row["delivery_mode"]),
            "delivery_decision": json.loads(str(row["delivery_decision_json"])),
            "input_rows": json.loads(str(row["input_json"])),
            "options": json.loads(str(row["options_json"])),
            "created_at_utc": str(row["created_at_utc"]),
            "updated_at_utc": str(row["updated_at_utc"]),
        }

    @staticmethod
    def _row_row_to_dict(row: Any) -> dict[str, Any]:
        return {
            "batch_id": str(row["batch_id"]),
            "row_id": str(row["row_id"]),
            "row_index": int(row["row_index"]),
            "status": str(row["status"]),
            "attempt": int(row["attempt"]),
            "content_fingerprint": str(row["content_fingerprint"]),
            "previous_fingerprint": row["previous_fingerprint"],
            "change_reasons": json.loads(str(row["change_reasons_json"])),
            "strength_signature": str(row["strength_signature"] or ""),
            "tip_signature": str(row["tip_signature"] or ""),
            "timbre_signature": str(row["timbre_signature"] or ""),
            "verdict": str(row["verdict"]),
            "passed": bool(row["passed"]),
            "deliverable": bool(row["deliverable"]),
            "result": json.loads(str(row["result_json"])) if row["result_json"] else None,
            "conclusion": json.loads(str(row["conclusion_json"])) if row["conclusion_json"] else None,
            "ledger_seq_id": int(row["ledger_seq_id"]) if row["ledger_seq_id"] is not None else None,
            "ledger_entry_hash": row["ledger_entry_hash"],
            "error_code": row["error_code"],
            "error_message": row["error_message"],
            "created_at_utc": str(row["created_at_utc"]),
            "completed_at_utc": row["completed_at_utc"],
            "updated_at_utc": str(row["updated_at_utc"]),
        }

    @staticmethod
    def _attempt_row_to_dict(row: Any) -> dict[str, Any]:
        return {
            "attempt_id": int(row["attempt_id"]),
            "batch_id": str(row["batch_id"]),
            "row_id": str(row["row_id"]),
            "attempt": int(row["attempt"]),
            "content_fingerprint": str(row["content_fingerprint"]),
            "status": str(row["status"]),
            "verdict": str(row["verdict"]),
            "passed": bool(row["passed"]),
            "deliverable": bool(row["deliverable"]),
            "result": json.loads(str(row["result_json"])) if row["result_json"] else None,
            "conclusion": json.loads(str(row["conclusion_json"])) if row["conclusion_json"] else None,
            "ledger_seq_id": int(row["ledger_seq_id"]) if row["ledger_seq_id"] is not None else None,
            "ledger_entry_hash": row["ledger_entry_hash"],
            "change_reasons": json.loads(str(row["change_reasons_json"])),
            "error_code": row["error_code"],
            "error_message": row["error_message"],
            "created_at_utc": str(row["created_at_utc"]),
            "completed_at_utc": row["completed_at_utc"],
            "superseded_at_utc": row["superseded_at_utc"],
        }


def _now() -> str:
    from .contracts import utc_now_iso

    return utc_now_iso()
