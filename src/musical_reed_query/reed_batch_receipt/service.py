"""Resumable batch inquiry receipt service.

A batch submission is reconciled against a durable receipt:

* rows already ``COMPLETED`` under the *same* content fingerprint are skipped —
  the pipeline is not invoked again and no second audit record is appended;
* new rows and rows left ``PENDING``/``PROCESSING``/``FAILED`` by an
  interruption are executed (this is the only "fill the gaps" path);
* a re-uploaded row whose hardness / tip opening / timbre preference (or any
  other conclusion-affecting field) changed has its old conclusion invalidated:
  the previous attempt is retained as ``SUPERSEDED`` history and the row is
  re-executed under the new fingerprint;
* after every row commit the batch summary is recomputed from the current row
  receipts, so single-row conclusions and batch totals can never diverge;
* delivery (release ready rows early vs. wait for the whole batch) is adjudicated
  from business conditions such as the performance start time and the
  early-delivery lead window.  Incomplete rows are never counted as passed.
"""

from __future__ import annotations

import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

from musical_reed_query.core import ReedDomainError, canonical_json_hash

from .contracts import (
    BatchReceipt,
    BatchRowInput,
    BatchRowReceipt,
    BatchRowStatus,
    BatchStatus,
    DeliveryDecision,
    DeliveryMode,
    RowVerdict,
    build_batch_receipt_payload,
    diff_row_signatures,
    parse_business_timestamp,
    utc_now_iso,
)
from .store import BatchReceiptStore

#: Default lead window (minutes before the performance) in which ready rows may
#: be released early even when the batch is not fully complete.
DEFAULT_EARLY_DELIVERY_LEAD_MINUTES = 120

_BATCH_ID_KEYS = ("batch_id", "batch_ref", "batch_key", "id", "batchId")
_PERF_KEYS = ("performance_at", "performance_start_at", "show_at", "show_time", "event_at", "deadline", "due_at")
_LEAD_KEYS = ("early_delivery_lead_minutes", "lead_minutes", "delivery_lead_minutes")
_MAX_ROWS_KEYS = ("max_rows", "max_new_rows", "limit", "chunk_size", "step_budget")

RowExecutor = Callable[[BatchRowInput], dict[str, Any]]
StrengthResolver = Callable[[str], float | None]
TimbreResolver = Callable[[str], Any]
Clock = Callable[[], datetime]


class BatchReceiptService:
    """Create, reconcile, resume, and adjudicate multilingual reed batches."""

    def __init__(
        self,
        db_path: str | Path,
        executor: RowExecutor | None = None,
        *,
        strength_resolver: StrengthResolver | None = None,
        timbre_resolver: TimbreResolver | None = None,
        policy: dict[str, Any] | None = None,
        ledger: Any | None = None,
        clock: Clock | None = None,
    ) -> None:
        store_path = Path(db_path)
        if store_path.is_dir():
            # Callers may pass a state directory rather than a database file.
            store_path = store_path / "reed_batch_receipts.sqlite"
        self._store = BatchReceiptStore(store_path)
        self._executor = executor
        if strength_resolver is None or timbre_resolver is None:
            # Standalone usage still gets accurate multilingual hardness /
            # timbre signature extraction (Unicode fractions / full-width digits).
            from musical_reed_query.reed_strength_lexer import ReedStrengthLexerService

            lexer = ReedStrengthLexerService()
            if strength_resolver is None:
                strength_resolver = lambda raw_text: lexer.analyze(raw_text).strength_value
            if timbre_resolver is None:
                timbre_resolver = lambda raw_text: tuple(lexer.analyze(raw_text).timbre_hints)
        self._strength_resolver = strength_resolver
        self._timbre_resolver = timbre_resolver
        self._policy = dict(policy or {})
        self._ledger = ledger
        self._clock = clock or (lambda: datetime.now(timezone.utc))
        self._locks_guard = threading.Lock()
        self._batch_locks: dict[str, threading.RLock] = {}

    # ------------------------------------------------------------------ public

    def submit_batch(
        self,
        rows: list[Any] | tuple[Any, ...] | dict[str, Any],
        *,
        batch_id: str | None = None,
        resume: bool = False,
        performance_at: str | datetime | None = None,
        deadline: str | datetime | None = None,
        early_delivery_lead_minutes: float | None = None,
        max_rows: int | None = None,
        delivery_policy: dict[str, Any] | None = None,
        options: dict[str, Any] | None = None,
        **aliases: Any,
    ) -> BatchReceipt:
        """Submit a batch upload and process every due row up to ``max_rows``.

        Re-submitting the same ``batch_id`` is the resume path: unchanged
        completed rows are reused; changed rows are invalidated and rerun;
        missing rows are filled.  Common entry-layer aliases (``limit``,
        ``batch_ref``, ``show_at``, ``lead_minutes``, ...) are accepted via
        ``**aliases``.
        """
        if batch_id is None:
            batch_id = aliases.pop("batch_ref", None) or aliases.pop("batch_key", None)
        if performance_at is None:
            performance_at = aliases.pop("show_at", None) or aliases.pop("show_time", None) or aliases.pop("event_at", None)
        if deadline is None:
            deadline = aliases.pop("due_at", None)
        if early_delivery_lead_minutes is None:
            early_delivery_lead_minutes = aliases.pop("lead_minutes", None)
        if max_rows is None:
            max_rows = aliases.pop("limit", None) or aliases.pop("max_new_rows", None) or aliases.pop("chunk_size", None)
        if aliases:
            options = dict(options or {})
            options.update({k: v for k, v in aliases.items() if v is not None})

        normalized = self._normalize_rows(rows)
        opts = self._resolve_options(
            options=options,
            delivery_policy=delivery_policy,
            performance_at=performance_at,
            deadline=deadline,
            early_delivery_lead_minutes=early_delivery_lead_minutes,
            max_rows=max_rows,
        )
        resolved_batch_id = self._resolve_batch_id(batch_id, options, normalized)
        batch_key = canonical_json_hash([r.business_dict() for r in normalized])

        lock = self._lock_for(resolved_batch_id)
        with lock:
            meta = self._store.get_batch(resolved_batch_id)
            run_stats = {"processed": 0, "skipped": 0, "invalidated": 0}
            now_iso = utc_now_iso()

            # 1) Reconcile the uploaded rows against the durable current receipt.
            stored_rows = self._store.list_rows(resolved_batch_id) if meta else []
            stored_by_id = {r["row_id"]: r for r in stored_rows}
            for inp in normalized:
                stored = stored_by_id.get(inp.row_id)
                if stored is None:
                    self._store.upsert_row(self._new_pending_row(resolved_batch_id, inp, now_iso))
                    continue
                if stored["content_fingerprint"] == inp.content_fingerprint:
                    if stored["status"] == BatchRowStatus.COMPLETED.value:
                        run_stats["skipped"] += 1
                    if int(stored.get("row_index", inp.row_index)) != inp.row_index:
                        # Keep the durable ordering aligned with the latest upload.
                        self._store.upsert_row({**stored, "row_index": inp.row_index, "updated_at_utc": now_iso})
                    continue
                # The row's business inputs changed: the old conclusion is stale.
                reasons = diff_row_signatures(stored, inp)
                self._store.mark_latest_attempts_superseded(
                    resolved_batch_id, inp.row_id, superseded_at_utc=now_iso
                )
                reset = self._new_pending_row(
                    resolved_batch_id,
                    inp,
                    now_iso,
                    attempt=int(stored["attempt"]) + 1,
                    created_at_utc=stored["created_at_utc"],
                    previous_fingerprint=stored["content_fingerprint"],
                    change_reasons=reasons,
                )
                self._store.upsert_row(reset)
                run_stats["invalidated"] += 1

            # 2) Execute due rows in stable row order, committing each receipt
            #    and audit record independently (crash-safe per row).
            cap = opts.get("max_rows")
            processed = 0
            for inp in normalized:
                current = self._store.get_row(resolved_batch_id, inp.row_id)
                if current is None:
                    continue
                if current["status"] == BatchRowStatus.COMPLETED and (
                    current["content_fingerprint"] == inp.content_fingerprint
                ):
                    continue
                if cap is not None and processed >= int(cap):
                    break
                processed += 1
                run_stats["processed"] += 1
                self._execute_row(resolved_batch_id, inp, current)

            # 3) Persist the batch envelope and build the consistent receipt.
            row_dicts = self._store.list_rows(resolved_batch_id)
            decision = self.adjudicate(row_dicts, opts)
            status = self._derive_batch_status(row_dicts)
            persist_options = dict(opts)
            persist_options["last_run_stats"] = dict(run_stats)
            self._store.upsert_batch(
                batch_id=resolved_batch_id,
                batch_key=batch_key,
                status=status.value,
                delivery_mode=decision.mode.value,
                delivery_decision=decision.to_dict(),
                input_rows=[r.to_dict() for r in normalized],
                options=persist_options,
                created_at_utc=(meta["created_at_utc"] if meta else now_iso),
                updated_at_utc=utc_now_iso(),
            )
            return self._build_receipt(
                batch_id=resolved_batch_id,
                batch_key=batch_key,
                status=status,
                decision=decision,
                row_dicts=row_dicts,
                run_stats=run_stats,
                options=opts,
                created_at_utc=(meta["created_at_utc"] if meta else now_iso),
                updated_at_utc=utc_now_iso(),
                input_rows=[r.to_dict() for r in normalized],
            )

    # Backward/idiomatic aliases for the entry-layer vocabulary.
    def run_batch(self, rows: list[Any] | dict[str, Any], **kwargs: Any) -> BatchReceipt:
        """Alias of :meth:`submit_batch` (the batch inquiry entry)."""
        return self.submit_batch(rows, **kwargs)

    def process_batch(self, rows: list[Any] | dict[str, Any], **kwargs: Any) -> BatchReceipt:
        """Alias of :meth:`submit_batch`."""
        return self.submit_batch(rows, **kwargs)

    def resume_batch(
        self,
        batch_id: str,
        rows: list[Any] | tuple[Any, ...] | dict[str, Any] | None = None,
        **kwargs: Any,
    ) -> BatchReceipt:
        """Resume an existing batch.

        When ``rows`` is omitted the last uploaded input snapshot stored in the
        receipt is reused; otherwise the supplied (possibly edited) upload is
        reconciled first.
        """
        meta = self._store.get_batch(str(batch_id))
        if meta is None:
            raise ReedDomainError(
                "ERR_BATCH_RECEIPT_NOT_FOUND",
                f"No batch receipt found for batch_id={batch_id!r}; submit the batch first",
                http_status=404,
                details={"batch_id": batch_id},
            )
        if rows is None:
            rows = meta.get("input_rows") or []
            if not rows:
                raise ReedDomainError(
                    "ERR_BATCH_INPUT_MISSING",
                    f"Batch {batch_id!r} has no stored input rows to resume with",
                    http_status=409,
                )
        kwargs.setdefault("resume", True)
        return self.submit_batch(rows, batch_id=str(batch_id), **kwargs)

    def get_receipt(self, batch_id: str) -> BatchReceipt:
        """Load a persisted receipt and re-adjudicate delivery against the clock."""
        meta = self._store.get_batch(str(batch_id))
        if meta is None:
            raise ReedDomainError(
                "ERR_BATCH_RECEIPT_NOT_FOUND",
                f"No batch receipt found for batch_id={batch_id!r}",
                http_status=404,
                details={"batch_id": batch_id},
            )
        row_dicts = self._store.list_rows(str(batch_id))
        opts = {k: v for k, v in dict(meta.get("options") or {}).items() if not str(k).startswith("_")}
        opts.setdefault("early_delivery_lead_minutes", self._policy.get("early_delivery_lead_minutes", DEFAULT_EARLY_DELIVERY_LEAD_MINUTES))
        decision = self.adjudicate(row_dicts, opts)
        status = self._derive_batch_status(row_dicts)
        run_stats = (meta.get("options") or {}).get("last_run_stats", {"processed": 0, "skipped": 0, "invalidated": 0})
        return self._build_receipt(
            batch_id=str(batch_id),
            batch_key=meta["batch_key"],
            status=status,
            decision=decision,
            row_dicts=row_dicts,
            run_stats=run_stats,
            options=opts,
            created_at_utc=meta["created_at_utc"],
            updated_at_utc=meta["updated_at_utc"],
            input_rows=meta.get("input_rows") or [],
        )

    def list_batches(self, limit: int = 100) -> list[dict[str, Any]]:
        """List persisted batch envelopes (newest first)."""
        return self._store.list_batches(limit=limit)

    def list_row_attempts(self, batch_id: str, row_id: str) -> list[dict[str, Any]]:
        """Return the immutable attempt history of one row (superseded conclusions)."""
        if self._store.get_batch(str(batch_id)) is None:
            raise ReedDomainError(
                "ERR_BATCH_RECEIPT_NOT_FOUND",
                f"No batch receipt found for batch_id={batch_id!r}",
                http_status=404,
            )
        return self._store.list_attempts(str(batch_id), str(row_id))

    def adjudicate(
        self,
        row_dicts: list[dict[str, Any]],
        options: dict[str, Any],
        *,
        now: datetime | None = None,
    ) -> DeliveryDecision:
        """Decide early partial delivery vs. waiting for the full batch.

        Business rules (configurable via ``policy`` / request options):

        * no performance deadline ............ wait for / deliver the full batch;
        * all rows complete .................. deliver the full batch;
        * within ``early_delivery_lead_minutes`` of the performance and at least
          ``early_delivery_min_ready`` rows are ready ..... release ready rows;
        * otherwise ........................... keep the batch open for resume.
        """
        now_dt = now or self._clock()
        now_iso = now_dt.isoformat()
        perf_raw = options.get("performance_at") or options.get("deadline")
        perf_dt = parse_business_timestamp(perf_raw)
        lead = options.get("early_delivery_lead_minutes")
        if lead is None:
            lead = self._policy.get("early_delivery_lead_minutes", DEFAULT_EARLY_DELIVERY_LEAD_MINUTES)
        lead = float(lead) if lead is not None else DEFAULT_EARLY_DELIVERY_LEAD_MINUTES
        min_ready = int(
            options.get("early_delivery_min_ready")
            or self._policy.get("early_delivery_min_ready", 1)
        )

        completed = [r for r in row_dicts if r.get("status") == BatchRowStatus.COMPLETED.value]
        ready = [r for r in completed if r.get("deliverable", True)]
        unfinished = [
            r
            for r in row_dicts
            if r.get("status")
            in (
                BatchRowStatus.PENDING.value,
                BatchRowStatus.PROCESSING.value,
                BatchRowStatus.FAILED.value,
                BatchRowStatus.STALE.value,
            )
        ]
        failed = [r for r in row_dicts if r.get("status") == BatchRowStatus.FAILED.value]
        total = len(row_dicts)
        complete = bool(total) and len(completed) == total
        minutes_left = (
            (perf_dt - now_dt).total_seconds() / 60.0 if perf_dt is not None else None
        )
        in_early_window = minutes_left is not None and minutes_left <= lead
        conditions = {
            "early_delivery_lead_minutes": lead,
            "early_delivery_min_ready": min_ready,
            "performance_at": perf_raw,
            "now_utc": now_iso,
            "minutes_to_performance": round(minutes_left, 2) if minutes_left is not None else None,
            "ready_rows": len(ready),
            "unfinished_rows": len(unfinished),
        }

        if complete:
            return DeliveryDecision(
                mode=DeliveryMode.DELIVER_FULL,
                decision="DELIVER_FULL_BATCH",
                reason="All rows have current-fingerprint conclusions; deliver the whole batch",
                now_utc=now_iso,
                performance_at=perf_raw if isinstance(perf_raw, str) else (perf_dt.isoformat() if perf_dt else None),
                lead_minutes=lead,
                minutes_to_performance=minutes_left,
                ready_rows=len(ready),
                pending_rows=0,
                failed_rows=len(failed),
                complete=True,
                business_conditions=conditions,
            )
        if in_early_window and len(ready) >= min_ready:
            return DeliveryDecision(
                mode=DeliveryMode.EARLY_PARTIAL,
                decision="RELEASE_READY_ROWS_EARLY",
                reason=(
                    f"Performance is {minutes_left:.1f} min away (lead window {lead:.0f} min); "
                    f"releasing {len(ready)} ready row(s), {len(unfinished)} row(s) remain resumable"
                ),
                now_utc=now_iso,
                performance_at=perf_raw if isinstance(perf_raw, str) else (perf_dt.isoformat() if perf_dt else None),
                lead_minutes=lead,
                minutes_to_performance=minutes_left,
                ready_rows=len(ready),
                pending_rows=len(unfinished),
                failed_rows=len(failed),
                complete=False,
                business_conditions=conditions,
            )
        if in_early_window:
            return DeliveryDecision(
                mode=DeliveryMode.WAIT_FULL_BATCH,
                decision="EARLY_WINDOW_BUT_NO_READY_ROWS",
                reason="Within the early-delivery window but no ready row meets the minimum; keep processing",
                now_utc=now_iso,
                performance_at=perf_raw if isinstance(perf_raw, str) else (perf_dt.isoformat() if perf_dt else None),
                lead_minutes=lead,
                minutes_to_performance=minutes_left,
                ready_rows=len(ready),
                pending_rows=len(unfinished),
                failed_rows=len(failed),
                complete=False,
                business_conditions=conditions,
            )
        return DeliveryDecision(
            mode=DeliveryMode.WAIT_FULL_BATCH,
            decision="WAIT_FOR_FULL_BATCH",
            reason=(
                "Performance is outside the early-delivery lead window"
                if perf_dt is not None
                else "No performance deadline supplied; wait for the full batch"
            ),
            now_utc=now_iso,
            performance_at=perf_raw if isinstance(perf_raw, str) else (perf_dt.isoformat() if perf_dt else None),
            lead_minutes=lead,
            minutes_to_performance=minutes_left,
            ready_rows=len(ready),
            pending_rows=len(unfinished),
            failed_rows=len(failed),
            complete=False,
            business_conditions=conditions,
        )

    # ----------------------------------------------------------------- internal

    def _lock_for(self, batch_id: str) -> threading.RLock:
        with self._locks_guard:
            lock = self._batch_locks.get(batch_id)
            if lock is None:
                lock = threading.RLock()
                self._batch_locks[batch_id] = lock
            return lock

    def _normalize_rows(self, rows: list[Any] | tuple[Any, ...] | dict[str, Any]) -> list[BatchRowInput]:
        if isinstance(rows, dict):
            for key in ("queries", "rows", "items", "batch", "inquiries"):
                if key in rows and isinstance(rows[key], (list, tuple)):
                    rows = list(rows[key])
                    break
            else:
                # A single row mapping was passed.
                rows = [rows]
        if not isinstance(rows, (list, tuple)):
            raise ReedDomainError(
                "ERR_BATCH_ROWS_SCHEMA",
                "Batch rows must be a list of query objects/strings",
                http_status=400,
            )
        normalized: list[BatchRowInput] = []
        for index, item in enumerate(rows):
            try:
                normalized.append(
                    BatchRowInput.from_mapping(
                        item,
                        index,
                        strength_resolver=self._strength_resolver,
                        timbre_resolver=self._timbre_resolver,
                    )
                )
            except (ValueError, TypeError) as exc:
                raise ReedDomainError(
                    "ERR_BATCH_ROW_INVALID",
                    f"Invalid batch row at index {index}: {exc}",
                    http_status=400,
                    details={"row_index": index},
                ) from exc
        if not normalized:
            raise ReedDomainError("ERR_BATCH_EMPTY", "Batch must contain at least one inquiry row", http_status=400)
        return normalized

    def _resolve_options(
        self,
        *,
        options: dict[str, Any] | None,
        delivery_policy: dict[str, Any] | None,
        performance_at: str | datetime | None,
        deadline: str | datetime | None,
        early_delivery_lead_minutes: float | None,
        max_rows: int | None,
    ) -> dict[str, Any]:
        merged: dict[str, Any] = {}
        if options:
            merged.update({k: v for k, v in options.items() if v is not None})
        if delivery_policy:
            merged.update({k: v for k, v in delivery_policy.items() if v is not None})

        perf = performance_at or deadline
        if perf is None:
            for key in _PERF_KEYS:
                if merged.get(key) is not None:
                    perf = merged[key]
                    break
        lead = early_delivery_lead_minutes
        if lead is None:
            for key in _LEAD_KEYS:
                if merged.get(key) is not None:
                    lead = merged[key]
                    break
        cap = max_rows
        if cap is None:
            for key in _MAX_ROWS_KEYS:
                if merged.get(key) is not None:
                    cap = merged[key]
                    break

        opts: dict[str, Any] = {
            "performance_at": perf if isinstance(perf, str) or perf is None else perf.isoformat(),
            "early_delivery_lead_minutes": (
                float(lead) if lead is not None else float(self._policy.get("early_delivery_lead_minutes", DEFAULT_EARLY_DELIVERY_LEAD_MINUTES))
            ),
            "max_rows": int(cap) if cap is not None else None,
        }
        if merged.get("early_delivery_min_ready") is not None:
            opts["early_delivery_min_ready"] = int(merged["early_delivery_min_ready"])
        return opts

    @staticmethod
    def _resolve_batch_id(
        batch_id: str | None, options: dict[str, Any] | None, normalized: list[BatchRowInput]
    ) -> str:
        candidate = batch_id
        if candidate is None and options:
            for key in _BATCH_ID_KEYS:
                if options.get(key):
                    candidate = str(options[key])
                    break
        if candidate:
            return str(candidate)
        key = canonical_json_hash([r.business_dict() for r in normalized])
        return f"BATCH-{key[:12].upper()}"

    @staticmethod
    def _new_pending_row(
        batch_id: str,
        inp: BatchRowInput,
        now_iso: str,
        *,
        attempt: int = 1,
        created_at_utc: str | None = None,
        previous_fingerprint: str | None = None,
        change_reasons: list[str] | tuple[str, ...] = (),
    ) -> dict[str, Any]:
        return {
            "batch_id": batch_id,
            "row_id": inp.row_id,
            "row_index": inp.row_index,
            "status": BatchRowStatus.PENDING.value,
            "attempt": attempt,
            "content_fingerprint": inp.content_fingerprint,
            "previous_fingerprint": previous_fingerprint,
            "change_reasons": list(change_reasons),
            "strength_signature": inp.strength_signature,
            "tip_signature": inp.tip_signature,
            "timbre_signature": inp.timbre_signature,
            "verdict": RowVerdict.PENDING.value,
            "passed": False,
            "deliverable": False,
            "result": None,
            "conclusion": None,
            "ledger_seq_id": None,
            "ledger_entry_hash": None,
            "error_code": None,
            "error_message": None,
            "created_at_utc": created_at_utc or now_iso,
            "completed_at_utc": None,
            "updated_at_utc": now_iso,
        }

    def _execute_row(self, batch_id: str, inp: BatchRowInput, current: dict[str, Any]) -> None:
        now_iso = utc_now_iso()
        processing = dict(current)
        processing.update({"status": BatchRowStatus.PROCESSING.value, "updated_at_utc": now_iso})
        self._store.upsert_row(processing)

        if self._executor is None:
            exc = ReedDomainError(
                "ERR_BATCH_EXECUTOR_NOT_CONFIGURED",
                "BatchReceiptService has no query executor bound",
                http_status=500,
            )
            self._record_row_failure(batch_id, inp, current, exc, now_iso)
            raise exc

        try:
            result = self._executor(inp)
        except Exception as exc:  # noqa: BLE001 - one bad row must not abort the batch
            self._record_row_failure(batch_id, inp, current, exc, now_iso)
            return

        verdict, passed, deliverable, conclusion = self._derive_conclusion(result)
        seq_id = result.get("ledger_seq_id") if isinstance(result, dict) else None
        entry_hash = self._lookup_entry_hash(seq_id)
        completed_at = utc_now_iso()
        row = {
            **current,
            "status": BatchRowStatus.COMPLETED.value,
            "content_fingerprint": inp.content_fingerprint,
            "change_reasons": current.get("change_reasons", []),
            "strength_signature": inp.strength_signature,
            "tip_signature": inp.tip_signature,
            "timbre_signature": inp.timbre_signature,
            "verdict": verdict.value,
            "passed": passed,
            "deliverable": deliverable,
            "result": result,
            "conclusion": conclusion,
            "ledger_seq_id": int(seq_id) if seq_id is not None else None,
            "ledger_entry_hash": entry_hash,
            "error_code": None,
            "error_message": None,
            "completed_at_utc": completed_at,
            "updated_at_utc": completed_at,
        }
        self._store.upsert_row(row)
        self._store.insert_attempt(
            {
                "batch_id": batch_id,
                "row_id": inp.row_id,
                "attempt": int(current.get("attempt", 1)),
                "content_fingerprint": inp.content_fingerprint,
                "status": BatchRowStatus.COMPLETED.value,
                "verdict": verdict.value,
                "passed": passed,
                "deliverable": deliverable,
                "result": result,
                "conclusion": conclusion,
                "ledger_seq_id": row["ledger_seq_id"],
                "ledger_entry_hash": entry_hash,
                "change_reasons": current.get("change_reasons", []),
                "error_code": None,
                "error_message": None,
                "created_at_utc": current.get("created_at_utc", now_iso),
                "completed_at_utc": completed_at,
            }
        )

    def _record_row_failure(
        self, batch_id: str, inp: BatchRowInput, current: dict[str, Any], exc: Exception, now_iso: str
    ) -> None:
        code = getattr(exc, "error_code", None) or "ERR_BATCH_ROW_EXECUTION"
        message = str(exc) or exc.__class__.__name__
        row = {
            **current,
            "status": BatchRowStatus.FAILED.value,
            "content_fingerprint": inp.content_fingerprint,
            "strength_signature": inp.strength_signature,
            "tip_signature": inp.tip_signature,
            "timbre_signature": inp.timbre_signature,
            "verdict": RowVerdict.ERROR.value,
            "passed": False,
            "deliverable": False,
            "error_code": str(code),
            "error_message": message[:500],
            "updated_at_utc": utc_now_iso(),
        }
        self._store.upsert_row(row)
        self._store.insert_attempt(
            {
                "batch_id": batch_id,
                "row_id": inp.row_id,
                "attempt": int(current.get("attempt", 1)),
                "content_fingerprint": inp.content_fingerprint,
                "status": BatchRowStatus.FAILED.value,
                "verdict": RowVerdict.ERROR.value,
                "passed": False,
                "deliverable": False,
                "result": current.get("result"),
                "conclusion": current.get("conclusion"),
                "ledger_seq_id": current.get("ledger_seq_id"),
                "ledger_entry_hash": current.get("ledger_entry_hash"),
                "change_reasons": current.get("change_reasons", []),
                "error_code": str(code),
                "error_message": message[:500],
                "created_at_utc": current.get("created_at_utc", now_iso),
                "completed_at_utc": utc_now_iso(),
            }
        )

    def _lookup_entry_hash(self, seq_id: Any) -> str | None:
        if self._ledger is None or seq_id is None:
            return None
        try:
            entry = self._ledger.get_entry(int(seq_id))
            return str(entry["entry_hash"]) if entry else None
        except Exception:
            return None

    @staticmethod
    def _derive_conclusion(result: dict[str, Any]) -> tuple[RowVerdict, bool, bool, dict[str, Any]]:
        """Derive the row business verdict and compact conclusion from a pipeline result."""
        lot_decision = result.get("lot_gate_decision") or {}
        timbre = result.get("timbre_scoring") or {}
        recs = result.get("final_recommendations") or []
        tickets = result.get("discontinued_block_tickets") or []
        top = recs[0] if recs else None

        if lot_decision.get("blocked") or any(
            str(t.get("disposition", "")).startswith("BLOCKED") or t.get("blocked")
            for t in tickets
        ):
            verdict = RowVerdict.BLOCKED
        elif timbre.get("is_ood"):
            verdict = RowVerdict.OOD_REJECTED
        elif recs:
            verdict = RowVerdict.PASS
        elif tickets:
            verdict = RowVerdict.BLOCKED
        else:
            # The chain completed with an explicit (possibly empty) verdict; the
            # row itself is finished and must not be counted as unfinished.
            verdict = RowVerdict.PASS

        conclusion = {
            "top_target_sku": (top or {}).get("sku_id") if isinstance(top, dict) else result.get("top_target_sku"),
            "recommendation_count": len(recs),
            "lot_blocked": bool(lot_decision.get("blocked")),
            "lot_disposition": lot_decision.get("disposition"),
            "is_ood": bool(timbre.get("is_ood")),
            "free_energy": timbre.get("free_energy"),
            "normalized_stiffness": (result.get("normalized_profile") or {}).get("stiffness_index"),
            "verdict": verdict.value,
        }
        # Every successfully executed row is a complete conclusion for its
        # current fingerprint and therefore counts as passed/deliverable at
        # the receipt level; finer-grained verdicts are carried separately.
        return verdict, True, True, conclusion

    @staticmethod
    def _derive_batch_status(row_dicts: list[dict[str, Any]]) -> BatchStatus:
        if not row_dicts:
            return BatchStatus.OPEN
        if all(r["status"] == BatchRowStatus.COMPLETED.value for r in row_dicts):
            return BatchStatus.COMPLETED
        settled = all(
            r["status"] in (BatchRowStatus.COMPLETED.value, BatchRowStatus.FAILED.value) for r in row_dicts
        )
        if settled and any(r["status"] == BatchRowStatus.FAILED.value for r in row_dicts):
            return BatchStatus.COMPLETED_WITH_FAILURES
        return BatchStatus.IN_PROGRESS

    def _build_receipt(
        self,
        *,
        batch_id: str,
        batch_key: str,
        status: BatchStatus,
        decision: DeliveryDecision,
        row_dicts: list[dict[str, Any]],
        run_stats: dict[str, int],
        options: dict[str, Any],
        created_at_utc: str,
        updated_at_utc: str,
        input_rows: list[dict[str, Any]],
    ) -> BatchReceipt:
        row_receipts: list[BatchRowReceipt] = []
        for rd in row_dicts:
            row_receipts.append(
                BatchRowReceipt(
                    batch_id=batch_id,
                    row_id=str(rd["row_id"]),
                    row_index=int(rd["row_index"]),
                    status=BatchRowStatus(rd["status"]),
                    attempt=int(rd["attempt"]),
                    content_fingerprint=str(rd["content_fingerprint"]),
                    previous_fingerprint=rd.get("previous_fingerprint"),
                    change_reasons=tuple(rd.get("change_reasons") or ()),
                    verdict=RowVerdict(rd.get("verdict", RowVerdict.PENDING.value)),
                    passed=bool(rd.get("passed")),
                    deliverable=bool(rd.get("deliverable")),
                    result=rd.get("result"),
                    conclusion=rd.get("conclusion"),
                    ledger_seq_id=rd.get("ledger_seq_id"),
                    ledger_entry_hash=rd.get("ledger_entry_hash"),
                    error_code=rd.get("error_code"),
                    error_message=rd.get("error_message"),
                    created_at_utc=str(rd.get("created_at_utc") or created_at_utc),
                    completed_at_utc=rd.get("completed_at_utc"),
                    updated_at_utc=str(rd.get("updated_at_utc") or updated_at_utc),
                )
            )
        payload = build_batch_receipt_payload(
            batch_id=batch_id,
            batch_key=batch_key,
            status=status,
            delivery=decision,
            row_receipts=row_receipts,
            run_stats=run_stats,
            created_at_utc=created_at_utc,
            updated_at_utc=updated_at_utc,
            input_rows=input_rows,
            options=options,
        )
        return BatchReceipt(payload)
