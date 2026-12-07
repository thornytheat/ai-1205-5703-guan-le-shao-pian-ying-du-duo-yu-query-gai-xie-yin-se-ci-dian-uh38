"""Tests for the resumable multilingual batch inquiry receipt (批查回执).

Covers the task invariants:

* breakpoint resume only fills unfinished rows;
* completed row receipts and hash-chained audit records are never duplicated;
* re-uploaded rows whose hardness / tip opening / timbre preference changed are
  invalidated and re-concluded (old attempt retained as superseded history);
* near-showtime early delivery releases only ready rows and never counts
  unfinished items as passed; the system adjudicates early-vs-wait from
  business conditions;
* once the same batch input is complete, per-row conclusions and the batch
  summary are mutually consistent and match the single-query chain.
"""

from __future__ import annotations

import contextlib
import io
import json
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path
import tempfile
import threading
import unittest
import urllib.error
import urllib.request

from musical_reed_query.cli import main as cli_main
from musical_reed_query.core import project_root_dir
from musical_reed_query.pipeline import ReedQueryPipeline
from musical_reed_query.reed_batch_receipt import (
    BatchReceiptService,
    BatchRowStatus,
    DeliveryMode,
    RowVerdict,
)
from musical_reed_query.reed_rewrite_ledger.contracts import LedgerEntryKind
from musical_reed_query.server import create_http_server

SAMPLE_QUERIES = project_root_dir() / "sample_data" / "multilingual_queries.json"


def sample_rows() -> list[dict]:
    return json.loads(SAMPLE_QUERIES.read_text(encoding="utf-8-sig"))["queries"]


def query_rewrite_ids(pipe: ReedQueryPipeline) -> list[str]:
    entries = pipe.ledger.recent_entries(limit=1000, kind=LedgerEntryKind.QUERY_REWRITE)
    return [str(e["payload"].get("query_id")) for e in entries]


def near_performance(minutes: int = 30) -> str:
    return (datetime.now(timezone.utc) + timedelta(minutes=minutes)).isoformat()


def far_performance(days: int = 3) -> str:
    return (datetime.now(timezone.utc) + timedelta(days=days)).isoformat()


def fake_result(row_id: str, *, sku: str = "SKU-OK") -> dict:
    return {
        "query_id": row_id,
        "ledger_seq_id": None,
        "lot_gate_decision": {"blocked": False, "disposition": "ALLOWED"},
        "timbre_scoring": {"is_ood": False, "free_energy": -2.5},
        "final_recommendations": [{"sku_id": sku, "calibrated_prob": 0.9}],
        "discontinued_block_tickets": [],
        "normalized_profile": {"stiffness_index": 3.0},
    }


class BatchReceiptServiceUnitTests(unittest.TestCase):
    """Service-level tests with a counting executor (no full pipeline)."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp_dir = Path(self._tmp.name)
        self.calls: list[str] = []

        def executor(row):
            self.calls.append(row.row_id)
            return fake_result(row.row_id)

        self.service = BatchReceiptService(
            self.tmp_dir / "batch.sqlite",
            executor=executor,
            policy={"early_delivery_lead_minutes": 120},
        )
        self.rows = [
            {"row_id": "U1", "raw_text": "Vandoren V12 3.5 Bb clarinet", "mouthpiece_tip_mm": 1.12},
            {"row_id": "U2", "raw_text": "Rico Royal 2.5 alto sax", "mouthpiece_tip_mm": 1.9},
            {"row_id": "U3", "raw_text": "D'Addario Reserve 3 Bb Clarinet", "mouthpiece_tip_mm": 1.08},
        ]

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_full_submission_receipt_counts_and_row_payload(self) -> None:
        receipt = self.service.submit_batch(self.rows, batch_id="U-BATCH-1")
        self.assertEqual(receipt["batch_id"], "U-BATCH-1")
        self.assertEqual(receipt["status"], "COMPLETED")
        self.assertTrue(receipt["complete"])
        self.assertEqual(receipt["summary"]["total_rows"], 3)
        self.assertEqual(receipt["summary"]["completed_count"], 3)
        self.assertEqual(receipt["summary"]["passed_count"], 3)
        self.assertTrue(receipt["summary"]["consistency"]["counts_sum_to_total"])
        self.assertEqual([r["row_id"] for r in receipt["rows"]], ["U1", "U2", "U3"])
        self.assertTrue(all(r["status"] == BatchRowStatus.COMPLETED.value for r in receipt["rows"]))
        self.assertEqual(self.calls, ["U1", "U2", "U3"])
        # Mapping and attribute access both work on the receipt.
        self.assertEqual(receipt.batch_id, "U-BATCH-1")
        self.assertEqual(receipt["delivery_mode"], DeliveryMode.DELIVER_FULL.value)

    def test_resume_is_idempotent_and_never_reexecutes_completed_rows(self) -> None:
        first = self.service.submit_batch(self.rows, batch_id="U-BATCH-2", max_rows=2)
        self.assertEqual(first["status"], "IN_PROGRESS")
        self.assertEqual(first["completed_count"], 2)
        self.assertEqual(first["pending_count"], 1)
        self.assertEqual(self.calls, ["U1", "U2"])

        second = self.service.resume_batch("U-BATCH-2")
        self.assertEqual(second["completed_count"], 3)
        self.assertEqual(second["processed_this_run"], 1)
        self.assertEqual(second["skipped_completed_this_run"], 2)
        self.assertEqual(self.calls, ["U1", "U2", "U3"])

        third = self.service.resume_batch("U-BATCH-2")
        self.assertEqual(third["processed_this_run"], 0)
        self.assertEqual(third["skipped_completed_this_run"], 3)
        self.assertEqual(self.calls, ["U1", "U2", "U3"])  # no duplicate executions

        # One current receipt per row and one attempt per real execution.
        store_rows = self.service._store.list_rows("U-BATCH-2")
        self.assertEqual(len(store_rows), 3)
        for rid in ("U1", "U2", "U3"):
            self.assertEqual(len(self.service.list_row_attempts("U-BATCH-2", rid)), 1)

    def test_alias_keyword_limit_is_honored(self) -> None:
        receipt = self.service.run_batch(self.rows, batch_id="U-BATCH-3", limit=1)
        self.assertEqual(receipt["completed_count"], 1)
        self.assertEqual(receipt["pending_count"], 2)
        self.assertEqual(self.calls, ["U1"])

    def test_changed_input_invalidates_only_changed_row(self) -> None:
        self.service.submit_batch(self.rows, batch_id="U-BATCH-4")
        seq_calls_before = list(self.calls)

        edited = [
            {"row_id": "U1", "raw_text": "Vandoren V12 2.0 Bb clarinet", "mouthpiece_tip_mm": 1.25,
             "target_timbre": "bright_projecting"},
            self.rows[1],
            self.rows[2],
        ]
        # Re-upload with a zero processing cap: reconciliation alone must mark
        # the edited row unfinished and drop its current conclusion.
        reconciled = self.service.submit_batch(edited, batch_id="U-BATCH-4", max_rows=0)
        u1 = reconciled["rows"][0]
        self.assertEqual(u1["status"], BatchRowStatus.PENDING.value)
        self.assertIsNone(u1["result"])
        self.assertIn("strength", u1["change_reasons"])
        self.assertIn("tip_opening", u1["change_reasons"])
        self.assertIn("timbre_preference", u1["change_reasons"])
        self.assertEqual(reconciled["invalidated_this_run"], 1)
        self.assertEqual(reconciled["completed_count"], 2)
        self.assertEqual(reconciled["passed_count"], 2)  # edited row not counted as passed
        self.assertEqual(self.calls, seq_calls_before)  # nothing re-executed under cap

        resumed = self.service.resume_batch("U-BATCH-4", edited)
        self.assertEqual(resumed["status"], "COMPLETED")
        self.assertEqual(resumed["processed_this_run"], 1)
        self.assertEqual(resumed["skipped_completed_this_run"], 2)
        self.assertEqual(self.calls[3:], ["U1"])  # only the changed row ran again

        attempts = self.service.list_row_attempts("U-BATCH-4", "U1")
        self.assertEqual(len(attempts), 2)
        self.assertIsNotNone(attempts[0]["superseded_at_utc"])
        self.assertIsNone(attempts[1]["superseded_at_utc"])
        # Unchanged rows keep their single attempt.
        self.assertEqual(len(self.service.list_row_attempts("U-BATCH-4", "U2")), 1)

    def test_failed_row_is_retried_on_resume(self) -> None:
        attempts_by_row = Counter()

        def flaky_executor(row):
            attempts_by_row[row.row_id] += 1
            if row.row_id == "U2" and attempts_by_row["U2"] == 1:
                raise RuntimeError("simulated interruption failure")
            return fake_result(row.row_id)

        service = BatchReceiptService(self.tmp_dir / "flaky.sqlite", executor=flaky_executor)
        first = service.submit_batch(self.rows, batch_id="U-BATCH-F")
        u2 = next(r for r in first["rows"] if r["row_id"] == "U2")
        self.assertEqual(u2["status"], BatchRowStatus.FAILED.value)
        self.assertEqual(u2["verdict"], RowVerdict.ERROR.value)
        self.assertEqual(first["failed_count"], 1)
        self.assertEqual(first["completed_count"], 2)

        second = service.resume_batch("U-BATCH-F")
        u2b = next(r for r in second["rows"] if r["row_id"] == "U2")
        self.assertEqual(u2b["status"], BatchRowStatus.COMPLETED.value)
        self.assertEqual(attempts_by_row["U2"], 2)
        self.assertTrue(second["complete"])

    def test_delivery_adjudication_business_conditions(self) -> None:
        def rows(statuses):
            return [{"status": s, "deliverable": True} for s in statuses]

        opts_near = {"performance_at": near_performance(20), "early_delivery_lead_minutes": 120}
        decision = self.service.adjudicate(rows(["COMPLETED", "PENDING"]), opts_near)
        self.assertEqual(decision.mode, DeliveryMode.EARLY_PARTIAL)
        self.assertEqual(decision.decision, "RELEASE_READY_ROWS_EARLY")
        self.assertEqual(decision.ready_rows, 1)
        self.assertEqual(decision.pending_rows, 1)

        opts_far = {"performance_at": far_performance(3), "early_delivery_lead_minutes": 120}
        decision_far = self.service.adjudicate(rows(["COMPLETED", "PENDING"]), opts_far)
        self.assertEqual(decision_far.mode, DeliveryMode.WAIT_FULL_BATCH)

        decision_full = self.service.adjudicate(rows(["COMPLETED", "COMPLETED"]), opts_near)
        self.assertEqual(decision_full.mode, DeliveryMode.DELIVER_FULL)
        self.assertTrue(decision_full.complete)

        decision_no_deadline = self.service.adjudicate(rows(["COMPLETED", "PENDING"]), {})
        self.assertEqual(decision_no_deadline.mode, DeliveryMode.WAIT_FULL_BATCH)

        decision_no_ready = self.service.adjudicate(
            rows(["PENDING", "PENDING"]),
            {"performance_at": near_performance(5), "early_delivery_lead_minutes": 120},
        )
        self.assertEqual(decision_no_ready.mode, DeliveryMode.WAIT_FULL_BATCH)
        self.assertEqual(decision_no_ready.decision, "EARLY_WINDOW_BUT_NO_READY_ROWS")

    def test_empty_and_bad_rows_rejected(self) -> None:
        with self.assertRaises(Exception):
            self.service.submit_batch([], batch_id="U-EMPTY")
        with self.assertRaises(Exception):
            self.service.submit_batch([{"raw_text": "   "}], batch_id="U-BAD")

    def test_unknown_batch_receipt_404(self) -> None:
        from musical_reed_query.core import ReedDomainError

        with self.assertRaises(ReedDomainError) as ctx:
            self.service.get_receipt("DOES-NOT-EXIST")
        self.assertEqual(ctx.exception.http_status, 404)


class PipelineBatchReceiptE2ETests(unittest.TestCase):
    """Full pipeline integration: real queries, ledger, persistence, consistency."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.state_dir = Path(self._tmp.name)
        self.pipe = ReedQueryPipeline(state_dir=self.state_dir)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_sample_batch_full_run_summary_matches_rows_and_ledger(self) -> None:
        receipt = self.pipe.run_batch(sample_rows(), batch_id="E2E-SAMPLE")
        self.assertEqual(receipt["total_rows"], 6)
        self.assertEqual(receipt["status"], "COMPLETED")
        self.assertTrue(receipt["complete"])
        self.assertEqual(receipt["completed_count"], 6)
        self.assertEqual(receipt["pending_count"], 0)
        self.assertEqual(receipt["passed_count"], 6)
        self.assertEqual(receipt["blocked_count"], 2)
        self.assertEqual(receipt["ood_rejected_count"], 1)
        self.assertTrue(receipt["summary"]["consistency"]["summary_derived_from_rows"])
        # Every row carries its full single-chain result and a ledger seq.
        for row in receipt["rows"]:
            self.assertEqual(row["status"], "COMPLETED")
            self.assertIsNotNone(row["result"])
            self.assertIsNotNone(row["ledger_seq_id"])
        self.assertEqual(Counter(query_rewrite_ids(self.pipe)), Counter(
            ["Q-FR-01", "Q-DE-02", "Q-ZH-03", "Q-EN-04", "Q-MIX-05", "Q-OOD-06"]
        ))
        self.assertTrue(self.pipe.ledger.verify_integrity().valid)

        # Repeated resume of the identical completed batch adds nothing.
        again = self.pipe.resume_batch("E2E-SAMPLE", sample_rows())
        self.assertEqual(again["processed_this_run"], 0)
        self.assertEqual(again["skipped_completed_this_run"], 6)
        self.assertEqual(len(query_rewrite_ids(self.pipe)), 6)

    def test_interruption_resume_only_fills_unfinished_and_audit_never_duplicates(self) -> None:
        rows = [
            {"query_id": "P1", "raw_text": "Vandoren V12 force 3½ clarinette Sib", "mouthpiece_tip_mm": 1.12,
             "target_timbre": "dark_warm"},
            {"query_id": "P2", "raw_text": "Rico Royal 2.5 alto sax bright", "mouthpiece_tip_mm": 1.9,
             "target_timbre": "bright_projecting"},
            {"query_id": "P3", "raw_text": "降B调单簧管哨片 弯德林银盒3号半", "mouthpiece_tip_mm": 1.10,
             "target_timbre": "dark_warm"},
            {"query_id": "P4", "raw_text": "D'Addario Reserve Classic 3.5 Bb Clarinet", "mouthpiece_tip_mm": 1.08,
             "target_timbre": "dark_warm"},
        ]
        first = self.pipe.run_batch(rows, batch_id="E2E-RESUME", max_rows=2)
        self.assertEqual(first["completed_count"], 2)
        self.assertEqual(first["pending_count"], 2)
        first_seqs = {r["row_id"]: r["ledger_seq_id"] for r in first["rows"]}
        self.assertEqual(len(query_rewrite_ids(self.pipe)), 2)

        second = self.pipe.resume_batch("E2E-RESUME")  # reuse stored snapshot
        self.assertTrue(second["complete"])
        self.assertEqual(second["processed_this_run"], 2)
        self.assertEqual(second["skipped_completed_this_run"], 2)
        second_seqs = {r["row_id"]: r["ledger_seq_id"] for r in second["rows"]}
        # Already completed rows keep their original audit sequence.
        self.assertEqual(second_seqs["P1"], first_seqs["P1"])
        self.assertEqual(second_seqs["P2"], first_seqs["P2"])
        self.assertEqual(Counter(query_rewrite_ids(self.pipe)), Counter({"P1": 1, "P2": 1, "P3": 1, "P4": 1}))

        third = self.pipe.resume_batch("E2E-RESUME")
        self.assertEqual(third["processed_this_run"], 0)
        self.assertEqual(len(query_rewrite_ids(self.pipe)), 4)
        self.assertTrue(self.pipe.ledger.verify_integrity().valid)

    def test_edited_strength_tip_timbre_forces_new_conclusion(self) -> None:
        rows = [
            {"query_id": "C1", "raw_text": "Vandoren V12 force 3½ clarinette Sib bec moyen",
             "mouthpiece_tip_mm": 1.12, "mouthpiece_facing": "medium", "target_timbre": "dark_warm"},
            {"query_id": "C2", "raw_text": "Rico Royal 2.5 alto sax bright jazz",
             "mouthpiece_tip_mm": 1.90, "target_timbre": "bright_projecting"},
        ]
        original = self.pipe.run_batch(rows, batch_id="E2E-EDIT")
        c1_old = next(r for r in original["rows"] if r["row_id"] == "C1")
        old_top = c1_old["conclusion"]["top_target_sku"]
        old_stiffness = c1_old["conclusion"]["normalized_stiffness"]
        old_seq = c1_old["ledger_seq_id"]

        edited = [
            {"query_id": "C1", "raw_text": "Vandoren V12 force 2 clarinette Sib bec moyen",
             "mouthpiece_tip_mm": 1.28, "mouthpiece_facing": "medium", "target_timbre": "bright_projecting"},
            rows[1],
        ]
        # Interrupted re-upload: reconcile only (cap zero); old conclusion must
        # no longer count as complete.
        mid = self.pipe.run_batch(edited, batch_id="E2E-EDIT", max_rows=0)
        c1_mid = next(r for r in mid["rows"] if r["row_id"] == "C1")
        self.assertEqual(c1_mid["status"], "PENDING")
        self.assertIsNone(c1_mid["result"])
        self.assertEqual(set(c1_mid["change_reasons"]), {"strength", "tip_opening", "timbre_preference"})
        self.assertEqual(mid["passed_count"], 1)  # only untouched C2
        self.assertEqual(mid["completed_count"], 1)

        final = self.pipe.resume_batch("E2E-EDIT", edited)
        c1_new = next(r for r in final["rows"] if r["row_id"] == "C1")
        self.assertEqual(c1_new["status"], "COMPLETED")
        self.assertNotEqual(c1_new["ledger_seq_id"], old_seq)
        self.assertEqual(final["processed_this_run"], 1)
        self.assertEqual(final["skipped_completed_this_run"], 1)
        # The new conclusion reflects the softer strength / wider tip / brighter
        # preference (at minimum the normalized stiffness changes).
        self.assertNotAlmostEqual(
            float(c1_new["conclusion"]["normalized_stiffness"]), float(old_stiffness), places=3
        )
        # Audit trail keeps both conclusions; unchanged C2 is not duplicated.
        counts = Counter(query_rewrite_ids(self.pipe))
        self.assertEqual(counts["C1"], 2)
        self.assertEqual(counts["C2"], 1)
        self.assertTrue(self.pipe.ledger.verify_integrity().valid)
        attempts = self.pipe.batch_receipts.list_row_attempts("E2E-EDIT", "C1")
        self.assertEqual(len(attempts), 2)
        self.assertEqual([a["status"] for a in attempts], ["COMPLETED", "COMPLETED"])
        self.assertTrue(attempts[0]["superseded_at_utc"])

        # Single-row conclusions stay identical to a direct pipeline query with
        # the same (edited) inputs, and the batch summary matches the rows.
        fresh = self.pipe.run_query(
            edited[0]["raw_text"], query_id="C1-FRESH",
            mouthpiece_tip_mm=edited[0]["mouthpiece_tip_mm"],
            mouthpiece_facing=edited[0]["mouthpiece_facing"],
            target_timbre=edited[0]["target_timbre"], record_ledger=False,
        )
        stored = c1_new["result"]
        self.assertEqual(fresh["final_recommendations"], stored["final_recommendations"])
        self.assertEqual(fresh["normalized_profile"], stored["normalized_profile"])
        self.assertEqual(
            [(c["sku_id"], c["calibrated_prob"]) for c in fresh["timbre_scoring"]["ranked_candidates"]],
            [(c["sku_id"], c["calibrated_prob"]) for c in stored["timbre_scoring"]["ranked_candidates"]],
        )
        self.assertEqual(final["summary"]["passed_count"], sum(1 for r in final["rows"] if r["passed"]))
        self.assertEqual(final["summary"]["completed_count"], len([r for r in final["rows"] if r["status"] == "COMPLETED"]))
        # old_top referenced for clarity of the changed conclusion
        self.assertIsNotNone(old_top)

    def test_early_delivery_near_showtime_releases_only_ready_rows(self) -> None:
        rows = [
            {"query_id": "D1", "raw_text": "Vandoren V12 3.5 Bb clarinet", "mouthpiece_tip_mm": 1.12,
             "target_timbre": "dark_warm"},
            {"query_id": "D2", "raw_text": "Rico Royal 2.5 alto sax", "mouthpiece_tip_mm": 1.9,
             "target_timbre": "bright_projecting"},
            {"query_id": "D3", "raw_text": "降B调单簧管哨片 弯德林银盒3号半", "mouthpiece_tip_mm": 1.10,
             "target_timbre": "dark_warm"},
        ]
        receipt = self.pipe.run_batch(
            rows, batch_id="E2E-EARLY", max_rows=1, performance_at=near_performance(25)
        )
        self.assertEqual(receipt["delivery_mode"], "EARLY_PARTIAL")
        self.assertEqual(receipt["delivery"]["decision"], "RELEASE_READY_ROWS_EARLY")
        self.assertTrue(receipt["delivery"]["early_delivery"])
        self.assertEqual(receipt["completed_count"], 1)
        self.assertEqual(receipt["pending_count"], 2)
        self.assertEqual(receipt["passed_count"], 1)
        self.assertEqual(receipt["delivered_rows"], ["D1"])
        self.assertEqual(receipt["ready_rows"], ["D1"])
        # The summary must not count unfinished rows as passed.
        self.assertLessEqual(receipt["summary"]["passed_count"], receipt["summary"]["completed_count"])
        self.assertEqual(receipt["summary"]["unfinished_count"], 2)
        # Each pending row is explicitly non-passed.
        for row in receipt["rows"][1:]:
            self.assertFalse(row["passed"])
            self.assertNotEqual(row["status"], "COMPLETED")

        # Completing the same batch flips the adjudication to full delivery
        # and the summary stays consistent with the rows.
        done = self.pipe.resume_batch("E2E-EARLY")
        self.assertEqual(done["delivery_mode"], "DELIVER_FULL")
        self.assertTrue(done["complete"])
        self.assertEqual(done["delivered_count"], 3)
        self.assertEqual(done["summary"]["passed_count"], 3)

    def test_far_deadline_system_chooses_wait_for_full_batch(self) -> None:
        rows = [
            {"query_id": "F1", "raw_text": "Vandoren V12 3.5 Bb clarinet", "mouthpiece_tip_mm": 1.12},
            {"query_id": "F2", "raw_text": "Rico Royal 2.5 alto sax", "mouthpiece_tip_mm": 1.9},
        ]
        receipt = self.pipe.run_batch(
            rows, batch_id="E2E-WAIT", max_rows=1, performance_at=far_performance(2)
        )
        self.assertEqual(receipt["delivery_mode"], "WAIT_FULL_BATCH")
        self.assertEqual(receipt["delivery"]["decision"], "WAIT_FOR_FULL_BATCH")
        self.assertFalse(receipt["delivery"]["early_delivery"])
        self.assertEqual(receipt["delivered_rows"], [])
        self.assertEqual(receipt["completed_count"], 1)

    def test_receipt_survives_new_pipeline_instance(self) -> None:
        rows = [{"query_id": "N1", "raw_text": "Vandoren V12 3.5 Bb clarinet", "mouthpiece_tip_mm": 1.12}]
        first = ReedQueryPipeline(state_dir=self.state_dir)
        receipt = first.run_batch(rows, batch_id="E2E-REOPEN")
        self.assertTrue(receipt["complete"])

        second = ReedQueryPipeline(state_dir=self.state_dir)
        fetched = second.get_batch_receipt("E2E-REOPEN")
        self.assertEqual(fetched["batch_id"], "E2E-REOPEN")
        self.assertEqual(fetched["rows"][0]["ledger_seq_id"], receipt["rows"][0]["ledger_seq_id"])
        resumed = second.resume_batch("E2E-REOPEN", rows)
        self.assertEqual(resumed["processed_this_run"], 0)
        self.assertEqual(len(query_rewrite_ids(second)), 1)


class BatchReceiptHttpCliTests(unittest.TestCase):
    """HTTP and CLI entry-point acceptance for the new batch receipt."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.state_dir = Path(self._tmp.name)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_http_batch_submit_resume_and_fetch(self) -> None:
        server = create_http_server(host="127.0.0.1", port=0, state_dir=self.state_dir)
        port = server.server_address[1]
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        base = f"http://127.0.0.1:{port}"

        def call(method, path, body=None):
            data = json.dumps(body).encode("utf-8") if body is not None else None
            req = urllib.request.Request(
                base + path, data=data, headers={"Content-Type": "application/json"}, method=method
            )
            try:
                with urllib.request.urlopen(req, timeout=5) as resp:
                    return resp.status, json.loads(resp.read().decode("utf-8"))
            except urllib.error.HTTPError as exc:
                return exc.code, json.loads(exc.read().decode("utf-8"))

        try:
            rows = sample_rows()[:3]
            status, body = call(
                "POST", "/api/v1/reeds/batch",
                {"batch_id": "HTTP-BATCH", "queries": rows, "max_rows": 1,
                 "performance_at": near_performance(20)},
            )
            self.assertEqual(status, 200)
            self.assertEqual(body["status"], "IN_PROGRESS")
            self.assertEqual(body["delivery_mode"], "EARLY_PARTIAL")
            self.assertEqual(body["completed_count"], 1)

            status, body = call("POST", "/api/v1/reeds/batch/resume", {"batch_id": "HTTP-BATCH"})
            self.assertEqual(status, 200)
            self.assertTrue(body["complete"])
            self.assertEqual(body["processed_this_run"], 2)

            status, body = call("GET", "/api/v1/reeds/batch?batch_id=HTTP-BATCH")
            self.assertEqual(status, 200)
            self.assertEqual(body["total_rows"], 3)

            status, body = call("GET", "/api/v1/reeds/batch/HTTP-BATCH")
            self.assertEqual(status, 200)
            self.assertTrue(body["summary"]["consistency"]["summary_derived_from_rows"])

            status, body = call("GET", "/api/v1/reeds/batch/UNKNOWN")
            self.assertEqual(status, 404)
            self.assertEqual(body["error_code"], "ERR_BATCH_RECEIPT_NOT_FOUND")

            status, routes = call("GET", "/routes")
            self.assertEqual(status, 200)
            self.assertIn("/api/v1/reeds/batch", [r["path"] for r in routes["routes"]])
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=2)

    def test_cli_batch_then_resume_across_processes(self) -> None:
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            rc1 = cli_main([
                "--state-dir", str(self.state_dir), "batch",
                "--queries", str(SAMPLE_QUERIES), "--batch-id", "CLI-BATCH",
                "--max-rows", "3", "--performance-at", far_performance(2),
            ])
        self.assertEqual(rc1, 0)
        first = json.loads(buf.getvalue())
        self.assertEqual(first["total_rows"], 6)
        self.assertEqual(first["completed_count"], 3)
        self.assertEqual(first["delivery_mode"], "WAIT_FULL_BATCH")

        buf2 = io.StringIO()
        with contextlib.redirect_stdout(buf2):
            rc2 = cli_main([
                "--state-dir", str(self.state_dir), "batch", "--resume",
                "--queries", str(SAMPLE_QUERIES), "--batch-id", "CLI-BATCH",
            ])
        self.assertEqual(rc2, 0)
        second = json.loads(buf2.getvalue())
        self.assertTrue(second["complete"])
        self.assertEqual(second["processed_this_run"], 3)
        self.assertEqual(second["skipped_completed_this_run"], 3)

        # A third identical resume performs no work and writes no new audit rows.
        buf3 = io.StringIO()
        with contextlib.redirect_stdout(buf3):
            rc3 = cli_main([
                "--state-dir", str(self.state_dir), "batch", "--resume",
                "--batch-id", "CLI-BATCH",
            ])
        self.assertEqual(rc3, 0)
        third = json.loads(buf3.getvalue())
        self.assertEqual(third["processed_this_run"], 0)
        self.assertEqual(third["skipped_completed_this_run"], 6)

        import sqlite3

        conn = sqlite3.connect(str(self.state_dir / "reed_ledger.sqlite"))
        count = conn.execute(
            "SELECT COUNT(*) FROM ledger_entries WHERE kind = 'QUERY_REWRITE'"
        ).fetchone()[0]
        conn.close()
        self.assertEqual(count, 6)

        conn = sqlite3.connect(str(self.state_dir / "reed_batch_receipts.sqlite"))
        row_count = conn.execute("SELECT COUNT(*) FROM batch_row_receipts").fetchone()[0]
        attempt_count = conn.execute("SELECT COUNT(*) FROM batch_row_attempts").fetchone()[0]
        conn.close()
        self.assertEqual(row_count, 6)
        self.assertEqual(attempt_count, 6)


if __name__ == "__main__":
    unittest.main()
