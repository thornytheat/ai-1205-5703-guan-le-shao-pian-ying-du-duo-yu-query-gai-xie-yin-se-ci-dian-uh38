"""Data contracts for the resumable multilingual reed batch inquiry receipt.

The batch receipt subsystem tracks one durable receipt per batch and one current
row receipt per ``(batch_id, row_id)``.  A row is only considered complete when
its stored conclusion was produced for the *current* content fingerprint;
changing hardness (embedded in the raw query), mouthpiece tip opening, or
timbre preference invalidates the previous conclusion and forces a re-run.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Callable

from musical_reed_query.core import canonical_json_hash


class BatchRowStatus(str, Enum):
    """Lifecycle state of a single batch inquiry row."""

    PENDING = "PENDING"            # Never processed, or reset after input changed / crash
    PROCESSING = "PROCESSING"      # Execution started but the receipt was not committed
    COMPLETED = "COMPLETED"        # A conclusion exists for the current content fingerprint
    FAILED = "FAILED"              # Execution raised; the row is retryable on resume
    STALE = "STALE"                # Superseded by a re-upload with changed business inputs
    SUPERSEDED = "SUPERSEDED"      # Historical attempt replaced by a newer attempt


class BatchStatus(str, Enum):
    """Lifecycle state of a whole batch receipt."""

    OPEN = "OPEN"                          # Receipt created, work not yet finished
    IN_PROGRESS = "IN_PROGRESS"             # Some rows remain unfinished (resume needed)
    COMPLETED = "COMPLETED"                 # Every row is COMPLETED under its current fingerprint
    COMPLETED_WITH_FAILURES = "COMPLETED_WITH_FAILURES"  # All attempts settled but some rows FAILED


class DeliveryMode(str, Enum):
    """System-adjudicated delivery posture for the current receipt snapshot."""

    DELIVER_FULL = "DELIVER_FULL"           # Whole batch is complete: hand over everything
    EARLY_PARTIAL = "EARLY_PARTIAL"         # Show time near: release ready rows now
    WAIT_FULL_BATCH = "WAIT_FULL_BATCH"     # Business conditions say wait for the whole batch


class RowVerdict(str, Enum):
    """Business verdict derived from a pipeline row result."""

    PASS = "PASS"                           # Usable cross-brand recommendation(s)
    BLOCKED = "BLOCKED"                     # Discontinued/recalled lot blocking ticket
    OOD_REJECTED = "OOD_REJECTED"           # Timbre OOD gate rejected high-confidence release
    ERROR = "ERROR"                         # Row execution failed
    PENDING = "PENDING"                     # No conclusion yet


# Canonical change-reason codes (stable English tokens used in receipt diagnostics).
CHANGE_STRENGTH = "strength"                # 硬度 changed (parsed from raw query)
CHANGE_TIP_OPENING = "tip_opening"          # 风口 / mouthpiece tip opening changed
CHANGE_TIMBRE = "timbre_preference"         # 音色偏好 changed
CHANGE_OTHER_INPUT = "other_input"         # Other conclusion-affecting field changed

# Request field aliases accepted by the entry layer.
_ROW_ID_KEYS = ("row_id", "query_id", "id", "key", "rowKey", "row_ref")
_RAW_TEXT_KEYS = ("raw_text", "raw_query", "query", "text", "content", "q")
_TIP_KEYS = ("mouthpiece_tip_mm", "tip_mm", "tip_opening_mm", "mouthpiece_tip", "tip")
_FACING_KEYS = ("mouthpiece_facing", "facing", "facing_length")
_TIMBRE_KEYS = ("target_timbre", "timbre", "timbre_preference", "target_timbre_archetype", "tone_preference")
_LOT_KEYS = ("requested_lot", "lot", "lot_code")
_AT_KEYS = ("evaluated_at", "at", "eval_at", "evaluated_at_utc")
_STRENGTH_KEYS = ("strength_value", "strength", "label_strength", "strength_number")


def utc_now_iso() -> str:
    """Current UTC timestamp in ISO-8601 form."""
    return datetime.now(timezone.utc).isoformat()


def parse_business_timestamp(value: str | datetime | None) -> datetime | None:
    """Parse an ISO-8601 business timestamp (``Z`` allowed) into aware UTC."""
    if value is None or value == "":
        return None
    if isinstance(value, datetime):
        dt = value
    else:
        raw = str(value).strip()
        if raw.endswith("Z"):
            raw = raw[:-1] + "+00:00"
        dt = datetime.fromisoformat(raw)
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _pick(mapping: dict[str, Any], keys: tuple[str, ...]) -> Any:
    for key in keys:
        if key in mapping and mapping[key] is not None:
            return mapping[key]
    return None


def normalize_optional_float(value: Any) -> float | None:
    """Coerce a numeric business field to a rounded float or ``None``."""
    if value is None or value == "":
        return None
    return round(float(value), 6)


@dataclass(frozen=True)
class BatchRowInput:
    """Normalized, fingerprinted single row of a batch inquiry."""

    row_id: str
    row_index: int
    raw_text: str
    mouthpiece_tip_mm: float | None = None
    mouthpiece_facing: str | None = None
    target_timbre: str | None = None
    requested_lot: str = ""
    evaluated_at: str | None = None
    strength_value: float | None = None
    strength_signature: str = ""
    tip_signature: str = ""
    timbre_signature: str = ""
    content_fingerprint: str = ""

    def business_dict(self) -> dict[str, Any]:
        """Canonical conclusion-affecting inputs (the fingerprint source)."""
        return {
            "raw_text": self.raw_text,
            "mouthpiece_tip_mm": self.mouthpiece_tip_mm,
            "mouthpiece_facing": self.mouthpiece_facing,
            "target_timbre": self.target_timbre,
            "requested_lot": self.requested_lot,
            "evaluated_at": self.evaluated_at,
        }

    def executor_kwargs(self) -> dict[str, Any]:
        """Keyword arguments for ``ReedQueryPipeline.run_query``."""
        return {
            "raw_text": self.raw_text,
            "query_id": self.row_id,
            "mouthpiece_tip_mm": self.mouthpiece_tip_mm,
            "mouthpiece_facing": self.mouthpiece_facing,
            "target_timbre": self.target_timbre,
            "requested_lot": self.requested_lot,
            "evaluated_at": self.evaluated_at,
        }

    def to_dict(self) -> dict[str, Any]:
        return {
            "row_id": self.row_id,
            "row_index": self.row_index,
            "raw_text": self.raw_text,
            "mouthpiece_tip_mm": self.mouthpiece_tip_mm,
            "mouthpiece_facing": self.mouthpiece_facing,
            "target_timbre": self.target_timbre,
            "requested_lot": self.requested_lot,
            "evaluated_at": self.evaluated_at,
            "strength_value": self.strength_value,
            "strength_signature": self.strength_signature,
            "tip_signature": self.tip_signature,
            "timbre_signature": self.timbre_signature,
            "content_fingerprint": self.content_fingerprint,
        }

    @classmethod
    def from_mapping(
        cls,
        item: Any,
        row_index: int,
        *,
        strength_resolver: Callable[[str], float | None] | None = None,
        timbre_resolver: Callable[[str], Any] | None = None,
    ) -> "BatchRowInput":
        """Normalize a raw row (string or mapping) into a fingerprinted input.

        ``strength_resolver`` extracts the parsed reed strength from the raw
        multilingual text (the lexer); ``timbre_resolver`` extracts parsed
        timbre hints when no explicit ``target_timbre`` field is supplied.
        These are used only for the human-readable change dimension signatures.
        The content fingerprint always covers the full raw text plus every
        explicit business field.
        """
        if isinstance(item, str):
            mapping: dict[str, Any] = {"raw_text": item}
        elif isinstance(item, dict):
            mapping = dict(item)
        else:
            raise ValueError(f"Batch row #{row_index + 1} must be an object or string")

        raw_text = _pick(mapping, _RAW_TEXT_KEYS)
        if raw_text is None or not str(raw_text).strip():
            raise ValueError(f"Batch row #{row_index + 1} is missing non-empty raw_text/query")
        raw_text = str(raw_text)

        explicit_id = _pick(mapping, _ROW_ID_KEYS)
        row_id = str(explicit_id) if explicit_id is not None and str(explicit_id).strip() else f"ROW-{row_index + 1:03d}"

        tip = normalize_optional_float(_pick(mapping, _TIP_KEYS))
        facing_value = _pick(mapping, _FACING_KEYS)
        facing = str(facing_value).strip() if facing_value is not None and str(facing_value).strip() else None
        timbre_value = _pick(mapping, _TIMBRE_KEYS)
        timbre = str(timbre_value).strip() if timbre_value is not None and str(timbre_value).strip() else None
        lot_value = _pick(mapping, _LOT_KEYS)
        lot = str(lot_value).strip() if lot_value is not None else ""
        at_value = _pick(mapping, _AT_KEYS)
        evaluated_at = str(at_value).strip() if at_value is not None and str(at_value).strip() else None

        explicit_strength = normalize_optional_float(_pick(mapping, _STRENGTH_KEYS))
        strength_value: float | None = explicit_strength
        if strength_value is None and strength_resolver is not None:
            try:
                resolved = strength_resolver(raw_text)
                strength_value = float(resolved) if resolved is not None else None
            except Exception:
                strength_value = None

        strength_signature = f"{strength_value:.4f}" if strength_value is not None else ""
        tip_signature = f"{tip:.4f}" if tip is not None else ""
        if timbre:
            timbre_signature = timbre.lower()
        elif timbre_resolver is not None:
            try:
                resolved_timbre = timbre_resolver(raw_text)
            except Exception:
                resolved_timbre = None
            if isinstance(resolved_timbre, str):
                timbre_signature = resolved_timbre.strip().lower()
            elif resolved_timbre:
                hints = tuple(str(h).strip().lower() for h in resolved_timbre if str(h).strip())
                timbre_signature = ",".join(hints)
            else:
                timbre_signature = ""
        else:
            timbre_signature = ""

        candidate = cls(
            row_id=row_id,
            row_index=row_index,
            raw_text=raw_text,
            mouthpiece_tip_mm=tip,
            mouthpiece_facing=facing,
            target_timbre=timbre,
            requested_lot=lot,
            evaluated_at=evaluated_at,
            strength_value=strength_value,
            strength_signature=strength_signature,
            tip_signature=tip_signature,
            timbre_signature=timbre_signature,
        )
        fingerprint = canonical_json_hash(candidate.business_dict())
        return cls(
            row_id=candidate.row_id,
            row_index=candidate.row_index,
            raw_text=candidate.raw_text,
            mouthpiece_tip_mm=candidate.mouthpiece_tip_mm,
            mouthpiece_facing=candidate.mouthpiece_facing,
            target_timbre=candidate.target_timbre,
            requested_lot=candidate.requested_lot,
            evaluated_at=candidate.evaluated_at,
            strength_value=candidate.strength_value,
            strength_signature=candidate.strength_signature,
            tip_signature=candidate.tip_signature,
            timbre_signature=candidate.timbre_signature,
            content_fingerprint=fingerprint,
        )


def diff_row_signatures(previous: BatchRowInput | dict[str, Any] | None, current: BatchRowInput) -> list[str]:
    """Return the canonical change dimensions between two row input versions."""
    if previous is None:
        return []
    if isinstance(previous, BatchRowInput):
        old_strength = previous.strength_signature
        old_tip = previous.tip_signature
        old_timbre = previous.timbre_signature
        old_fp = previous.content_fingerprint
    else:
        sig = previous.get("input_signatures") or {}
        old_strength = str(previous.get("strength_signature") or sig.get("strength_signature") or "")
        old_tip = str(previous.get("tip_signature") or sig.get("tip_signature") or "")
        old_timbre = str(previous.get("timbre_signature") or sig.get("timbre_signature") or "")
        old_fp = str(previous.get("content_fingerprint") or "")

    reasons: list[str] = []
    if old_strength != current.strength_signature:
        reasons.append(CHANGE_STRENGTH)
    if old_tip != current.tip_signature:
        reasons.append(CHANGE_TIP_OPENING)
    if old_timbre != current.timbre_signature:
        reasons.append(CHANGE_TIMBRE)
    if old_fp and old_fp != current.content_fingerprint and not reasons:
        reasons.append(CHANGE_OTHER_INPUT)
    elif old_fp and old_fp != current.content_fingerprint and CHANGE_OTHER_INPUT not in reasons:
        # A raw-text/lot/eval change may coexist with the named dimensions; the
        # three named dimensions above already explain the invalidation.
        pass
    return reasons


@dataclass(frozen=True)
class DeliveryDecision:
    """System adjudication of whether to release ready rows early or wait."""

    mode: DeliveryMode
    decision: str
    reason: str
    now_utc: str
    performance_at: str | None = None
    lead_minutes: float | None = None
    minutes_to_performance: float | None = None
    ready_rows: int = 0
    pending_rows: int = 0
    failed_rows: int = 0
    complete: bool = False
    business_conditions: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "mode": self.mode.value,
            "decision": self.decision,
            "reason": self.reason,
            "now_utc": self.now_utc,
            "performance_at": self.performance_at,
            "early_delivery_lead_minutes": self.lead_minutes,
            "minutes_to_performance": (
                round(self.minutes_to_performance, 2) if self.minutes_to_performance is not None else None
            ),
            "ready_rows": self.ready_rows,
            "pending_rows": self.pending_rows,
            "failed_rows": self.failed_rows,
            "complete": self.complete,
            "early_delivery": self.mode == DeliveryMode.EARLY_PARTIAL,
            "deliver_now": self.mode in (DeliveryMode.DELIVER_FULL, DeliveryMode.EARLY_PARTIAL),
            "business_conditions": dict(self.business_conditions),
        }


@dataclass(frozen=True)
class BatchRowReceipt:
    """Durable receipt for one batch row, including its latest conclusion."""

    batch_id: str
    row_id: str
    row_index: int
    status: BatchRowStatus
    attempt: int
    content_fingerprint: str
    previous_fingerprint: str | None = None
    change_reasons: tuple[str, ...] = ()
    verdict: RowVerdict = RowVerdict.PENDING
    passed: bool = False
    deliverable: bool = False
    result: dict[str, Any] | None = None
    conclusion: dict[str, Any] | None = None
    ledger_seq_id: int | None = None
    ledger_entry_hash: str | None = None
    error_code: str | None = None
    error_message: str | None = None
    created_at_utc: str = ""
    completed_at_utc: str | None = None
    updated_at_utc: str = ""

    def to_dict(self, *, include_result: bool = True) -> dict[str, Any]:
        data: dict[str, Any] = {
            "batch_id": self.batch_id,
            "row_id": self.row_id,
            "item_id": self.row_id,
            "id": self.row_id,
            "row_index": self.row_index,
            "status": self.status.value if isinstance(self.status, BatchRowStatus) else str(self.status),
            "attempt": self.attempt,
            "content_fingerprint": self.content_fingerprint,
            "previous_fingerprint": self.previous_fingerprint,
            "change_reasons": list(self.change_reasons),
            "invalidated_fields": list(self.change_reasons),
            "verdict": self.verdict.value if isinstance(self.verdict, RowVerdict) else str(self.verdict),
            "passed": bool(self.passed),
            "deliverable": bool(self.deliverable),
            "conclusion": self.conclusion or {},
            "ledger_seq_id": self.ledger_seq_id,
            "ledger_entry_hash": self.ledger_entry_hash,
            "error_code": self.error_code,
            "error_message": self.error_message,
            "created_at_utc": self.created_at_utc,
            "completed_at_utc": self.completed_at_utc,
            "updated_at_utc": self.updated_at_utc,
        }
        if include_result:
            data["result"] = self.result
        return data


class BatchReceipt(dict):
    """Resumable batch query receipt.

    The receipt is a JSON-safe mapping (so it serializes directly through the
    CLI/HTTP layers) while also exposing attribute access and ``to_dict()`` for
    callers that prefer an object-style API.
    """

    def __getattr__(self, name: str) -> Any:
        try:
            return self[name]
        except KeyError as exc:  # pragma: no cover - defensive
            raise AttributeError(f"BatchReceipt has no field {name!r}") from exc

    def to_dict(self) -> dict[str, Any]:
        """Return a plain deep-copy mapping suitable for JSON serialization."""
        return json.loads(json.dumps(dict(self), ensure_ascii=False, default=str))

    @property
    def complete(self) -> bool:
        return bool(self.get("complete"))


def build_batch_receipt_payload(
    *,
    batch_id: str,
    batch_key: str,
    status: BatchStatus,
    delivery: DeliveryDecision,
    row_receipts: tuple[BatchRowReceipt, ...] | list[BatchRowReceipt],
    run_stats: dict[str, int],
    created_at_utc: str,
    updated_at_utc: str,
    input_rows: tuple[dict[str, Any], ...] | list[dict[str, Any]] = (),
    options: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Assemble the canonical receipt mapping from current row receipts."""
    rows = [r.to_dict() for r in row_receipts]
    total = len(rows)
    completed = sum(1 for r in rows if r["status"] == BatchRowStatus.COMPLETED.value)
    waiting = sum(
        1
        for r in rows
        if r["status"]
        in (
            BatchRowStatus.PENDING.value,
            BatchRowStatus.PROCESSING.value,
            BatchRowStatus.STALE.value,
        )
    )
    failed = sum(1 for r in rows if r["status"] == BatchRowStatus.FAILED.value)
    stale = sum(1 for r in rows if r["status"] == BatchRowStatus.STALE.value)
    pending = waiting + failed  # every row not yet carrying a current conclusion
    passed = sum(1 for r in rows if r["passed"])
    usable = sum(1 for r in rows if r["verdict"] in (RowVerdict.PASS.value, RowVerdict.BLOCKED.value, RowVerdict.OOD_REJECTED.value))
    deliverable = sum(1 for r in rows if r["deliverable"])
    blocked = sum(1 for r in rows if r["verdict"] == RowVerdict.BLOCKED.value)
    ood = sum(1 for r in rows if r["verdict"] == RowVerdict.OOD_REJECTED.value)
    complete = completed == total and total > 0
    delivery_dict = delivery.to_dict()
    delivered_count = (
        deliverable
        if delivery.mode in (DeliveryMode.DELIVER_FULL, DeliveryMode.EARLY_PARTIAL)
        else 0
    )
    summary = {
        "total_rows": total,
        "total": total,
        "row_count": total,
        "completed_count": completed,
        "completed": completed,
        "succeeded_count": completed,
        "success_count": completed,
        "finished_count": completed,
        "pending_count": pending,
        "pending": pending,
        "waiting_count": waiting,
        "unfinished_count": total - completed,
        "failed_count": failed,
        "failed": failed,
        "error_count": failed,
        "stale_count": stale,
        "passed_count": passed,
        "passed": passed,
        "usable_count": usable,
        "deliverable_count": deliverable,
        "delivered_count": delivered_count,
        "blocked_count": blocked,
        "blocked": blocked,
        "ood_rejected_count": ood,
        "ood_rejected": ood,
        "complete": complete,
        "all_completed": complete,
        "processed_this_run": int(run_stats.get("processed", 0)),
        "skipped_completed_this_run": int(run_stats.get("skipped", 0)),
        "invalidated_this_run": int(run_stats.get("invalidated", 0)),
        "consistency": {
            "rows_count_matches_total": len(rows) == total,
            "counts_sum_to_total": completed + waiting + failed == total,
            "passed_not_exceed_completed": passed <= completed,
            "summary_derived_from_rows": True,
        },
    }
    ready_ids = [r["row_id"] for r in rows if r["status"] == BatchRowStatus.COMPLETED and r["deliverable"]]
    pending_ids = [
        r["row_id"]
        for r in rows
        if r["status"]
        in (
            BatchRowStatus.PENDING.value,
            BatchRowStatus.PROCESSING.value,
            BatchRowStatus.FAILED.value,
            BatchRowStatus.STALE.value,
        )
    ]
    payload: dict[str, Any] = {
        "receipt_type": "REED_BATCH_QUERY_RECEIPT",
        "batch_id": batch_id,
        "batch_ref": batch_id,
        "batch_key": batch_key,
        "status": status.value if isinstance(status, BatchStatus) else str(status),
        "complete": complete,
        "delivery_mode": delivery.mode.value,
        "delivery": delivery_dict,
        "summary": summary,
        "counts": summary,
        "batch_summary": summary,
        "totals": summary,
        "aggregate": summary,
        "total_rows": total,
        "completed_count": completed,
        "pending_count": pending,
        "failed_count": failed,
        "stale_count": stale,
        "passed_count": passed,
        "usable_count": usable,
        "deliverable_count": deliverable,
        "delivered_count": delivered_count,
        "blocked_count": blocked,
        "ood_rejected_count": ood,
        "processed_this_run": summary["processed_this_run"],
        "skipped_completed_this_run": summary["skipped_completed_this_run"],
        "invalidated_this_run": summary["invalidated_this_run"],
        "rows": rows,
        "row_receipts": rows,
        "items": rows,
        "delivered_rows": ready_ids if delivery.mode in (DeliveryMode.DELIVER_FULL, DeliveryMode.EARLY_PARTIAL) else [],
        "ready_rows": ready_ids,
        "pending_row_ids": pending_ids,
        "input_rows": list(input_rows),
        "options": dict(options or {}),
        "created_at_utc": created_at_utc,
        "updated_at_utc": updated_at_utc,
    }
    return payload
