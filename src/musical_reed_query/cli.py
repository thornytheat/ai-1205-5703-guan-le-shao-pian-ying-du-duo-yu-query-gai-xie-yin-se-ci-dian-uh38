"""Command-line interface for musical_reed_query."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys
from typing import Sequence

from musical_reed_query.core import (
    ReedDomainError,
    atomic_write_json,
    load_json_asset,
    project_root_dir,
)
from musical_reed_query.pipeline import ReedQueryPipeline
from musical_reed_query.server import run_http_server


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="musical-reed-query",
        description="Multilingual woodwind reed strength query rewrite and timbre lexicon CLI",
    )
    parser.add_argument("--state-dir", default=None, help="Writable state directory for SQLite WAL stores")
    sub = parser.add_subparsers(dest="command", required=True)

    p_demo = sub.add_parser("demo", help="Run realistic multilingual query batch from sample_data")
    p_demo.add_argument("--queries", default=None, help="Optional path to queries JSON file")
    p_demo.add_argument("--export-ledger", default=None, help="Optional JSON path to export audit manifest")

    p_batch = sub.add_parser(
        "batch",
        aliases=["batch-query", "batch-inquiry", "batch-resume"],
        help="Resumable multilingual batch inquiry with durable receipt (breakpoint resume & early delivery)",
    )
    p_batch.add_argument("--queries", "--batch-file", "--input", dest="queries", default=None,
                         help="Path to batch queries JSON (defaults to sample_data multilingual_queries.json)")
    p_batch.add_argument("--batch-id", default=None, help="Stable batch identifier (generated from input hash when omitted)")
    p_batch.add_argument("--resume", action="store_true", help="Resume an existing batch receipt, filling only unfinished/changed rows")
    p_batch.add_argument("--get", default=None, help="Fetch an existing batch receipt by id and print it")
    p_batch.add_argument("--performance-at", default=None, help="Performance start ISO-8601 timestamp driving early-delivery adjudication")
    p_batch.add_argument("--deadline", default=None, help="Alias for --performance-at")
    p_batch.add_argument("--lead-minutes", type=float, default=None, help="Early-delivery lead window in minutes (policy default 120)")
    p_batch.add_argument("--max-rows", "--limit", type=int, default=None, help="Cap newly processed rows this run (simulates interruption/step budget)")
    p_batch.add_argument("--export-receipt", "--receipt", dest="export_receipt", default=None,
                         help="Optional JSON path to atomically write the batch receipt")

    sub.add_parser("degraded", help="Run deterministic degraded-input and edge-case diagnostic suite")

    p_q = sub.add_parser("query", help="Rewrite and score a single multilingual reed query")
    p_q.add_argument("text", help="Raw query string")
    p_q.add_argument("--tip-mm", type=float, default=None, help="Mouthpiece tip opening in mm")
    p_q.add_argument("--facing", default=None, help="Mouthpiece facing length (short/medium/medium_long/long)")
    p_q.add_argument("--timbre", default=None, help="Target timbre archetype")
    p_q.add_argument("--lot", default="", help="Requested cane lot code")
    p_q.add_argument("--at", default=None, help="UTC ISO-8601 timestamp for lot gate evaluation")

    p_dep = sub.add_parser("deploy", help="Deploy a new dictionary edition with optimistic locking")
    p_dep.add_argument("--edition-id", required=True, help="New edition identifier")
    p_dep.add_argument("--expected-version", type=int, required=True, help="Expected current version")
    p_dep.add_argument("--temperature", type=float, default=None, help="Updated calibration temperature")
    p_dep.add_argument("--notes", default="cli_deploy", help="Deployment notes")

    p_rb = sub.add_parser("rollback", help="Roll back to a prior dictionary edition")
    p_rb.add_argument("--expected-version", type=int, required=True, help="Expected current version")
    p_rb.add_argument("--target-version", type=int, default=None, help="Target version number")

    p_srv = sub.add_parser("serve", help="Start the ThreadingHTTPServer API")
    p_srv.add_argument("--host", default="127.0.0.1")
    p_srv.add_argument("--port", type=int, default=8000)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command == "serve":
        run_http_server(host=args.host, port=args.port, state_dir=args.state_dir)
        return 0

    try:
        pipe = ReedQueryPipeline(state_dir=args.state_dir)
        if args.command == "demo":
            out = pipe.run_batch_demo(queries_path=args.queries)
            if args.export_ledger:
                exported = pipe.ledger.export_manifest(Path(args.export_ledger))
                out["exported_manifest"] = str(exported)
        elif args.command in ("batch", "batch-query", "batch-inquiry", "batch-resume"):
            force_resume = args.command == "batch-resume"
            if args.get:
                out = pipe.get_batch_receipt(args.get)
            else:
                queries_path = Path(args.queries) if args.queries else (
                    project_root_dir() / "sample_data" / "multilingual_queries.json"
                )
                q_data = load_json_asset(queries_path)
                rows = q_data.get("queries", q_data if isinstance(q_data, list) else [])
                batch_kwargs: dict[str, object] = {
                    "performance_at": args.performance_at or args.deadline,
                    "early_delivery_lead_minutes": args.lead_minutes,
                    "max_rows": args.max_rows,
                }
                batch_kwargs = {k: v for k, v in batch_kwargs.items() if v is not None}
                if args.resume or force_resume:
                    if not args.batch_id:
                        raise ReedDomainError(
                            "ERR_MISSING_FIELDS",
                            "batch resume requires --batch-id",
                        )
                    out = pipe.resume_batch(str(args.batch_id), rows, **batch_kwargs)
                else:
                    out = pipe.run_batch(rows, batch_id=args.batch_id, **batch_kwargs)  # type: ignore[arg-type]
            if args.export_receipt:
                written = atomic_write_json(Path(args.export_receipt), out)
                out["exported_receipt"] = str(written)
        elif args.command == "degraded":
            out = pipe.run_degraded_demo()
        elif args.command == "query":
            out = pipe.run_query(
                args.text,
                mouthpiece_tip_mm=args.tip_mm,
                mouthpiece_facing=args.facing,
                target_timbre=args.timbre,
                requested_lot=args.lot,
                evaluated_at=args.at,
            )
        elif args.command == "deploy":
            override = None
            if args.temperature is not None:
                override = {"policy": {**pipe.policy_cfg, "temperature": args.temperature}}
            out = pipe.deploy_edition(
                edition_id=args.edition_id,
                expected_version=args.expected_version,
                payload_override=override,
                notes=args.notes,
            ).to_dict()
        elif args.command == "rollback":
            out = pipe.rollback_edition(
                expected_version=args.expected_version,
                target_version=args.target_version,
            ).to_dict()
        else:
            parser.print_help()
            return 2
    except ReedDomainError as exc:
        print(json.dumps(exc.to_dict(), indent=2, ensure_ascii=False), file=sys.stderr)
        return 1

    print(json.dumps(out, indent=2, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
