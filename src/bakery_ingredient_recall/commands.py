from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Sequence

from bakery_ingredient_recall.bakery_demand_norm import DemandParseError
from bakery_ingredient_recall.coldchain_ban_gate import StaleRevisionError
from bakery_ingredient_recall.orchestrator import BakeryRecallOrchestrator, ServicePaths
from bakery_ingredient_recall.web_api import build_http_server


def _emit_json(payload: dict[str, object]) -> None:
    print(json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True))


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="bakery-recall",
        description="Central bakery near-expiry ingredient recall and cold-chain ban linkage CLI",
    )
    parser.add_argument("--db", dest="db_path", default=None, help="SQLite WAL state database path")
    parser.add_argument("--data-dir", dest="data_dir", default=None, help="Sample data directory")
    parser.add_argument("--config-dir", dest="config_dir", default=None, help="Configuration directory")

    sub = parser.add_subparsers(dest="command", required=True)

    p_seed = sub.add_parser("seed", help="Initialize SQLite WAL state from sample data")
    p_seed.add_argument("--force", action="store_true", help="Overwrite existing seeded rows")

    p_recall = sub.add_parser("recall", help="Run multi-channel recall for a store shortage order")
    p_recall.add_argument("--order-file", default=None, help="JSON file containing shortage orders")
    p_recall.add_argument("--order-index", type=int, default=0, help="Order index inside order file")
    p_recall.add_argument("--query", default=None, help="Ad-hoc single-line ingredient query")
    p_recall.add_argument("--quantity", default="5.0", help="Ad-hoc quantity value")
    p_recall.add_argument("--unit", default="kg", help="Ad-hoc quantity unit (g/kg/mL/L)")
    p_recall.add_argument("--anchor-sku", default="", help="Optional seed SKU for co-occurrence recall")
    p_recall.add_argument("--top-k", type=int, default=5, help="Top candidates to return per line")

    p_ban = sub.add_parser("ban-update", help="Update cold-chain blacklist with optimistic locking")
    p_ban.add_argument("--expected-revision", type=int, required=True, help="Expected blacklist revision")
    p_ban.add_argument("--batch-id", required=True, help="Batch ID to add to blacklist")
    p_ban.add_argument("--sku-id", required=True, help="SKU ID of the batch")
    p_ban.add_argument("--reason", default="COLDCHAIN_EXCURSION", help="Ban reason code")
    p_ban.add_argument("--detail", default="Manual cold-chain quarantine", help="Detailed ban note")
    p_ban.add_argument("--operator", default="cli_dispatcher", help="Operator name")

    sub.add_parser("dirty-check", help="Run dirty-data and trap resilience verification suite")

    p_exp = sub.add_parser("ledger-export", help="Inspect ledger status and write atomic JSON snapshot")
    p_exp.add_argument("--snapshot-out", required=True, help="Destination path for atomic JSON snapshot")

    p_serve = sub.add_parser("serve", help="Start the standard-library HTTP API server")
    p_serve.add_argument("--host", default="0.0.0.0", help="Bind host")
    p_serve.add_argument("--port", type=int, default=8000, help="Bind port")

    # ---- M8：共购小票治理与当班截单裁定 ----
    p_rload = sub.add_parser("receipt-load", help="Load copurchase receipt event scenario JSON")
    p_rload.add_argument("--file", default=None, help="Scenario JSON path (default: sample_data/copurchase_receipts.json)")
    p_rload.add_argument("--force", action="store_true", help="Clear governance tables before loading")

    p_rtrace = sub.add_parser("receipt-trace", help="Show the append-only event trail of one receipt")
    p_rtrace.add_argument("--receipt-id", required=True, help="Receipt ID")

    p_rlist = sub.add_parser("receipts-list", help="List current receipt states")
    p_rlist.add_argument("--store-id", default="", help="Filter by store")
    p_rlist.add_argument("--shift-id", default="", help="Filter by shift")
    p_rlist.add_argument("--active-only", action="store_true", help="Exclude voided receipts")

    p_ringest = sub.add_parser("receipt-ingest", help="Ingest an original copurchase receipt")
    p_ringest.add_argument("--receipt-id", required=True)
    p_ringest.add_argument("--items", required=True, help="Comma-separated SKU list")
    p_ringest.add_argument("--store-id", default="")
    p_ringest.add_argument("--shift-id", default="")
    p_ringest.add_argument("--check-status", default="PENDING", choices=["PENDING", "VERIFIED"])
    p_ringest.add_argument("--idempotency-key", default="")
    p_ringest.add_argument("--operator", default="pos_sync")
    p_ringest.add_argument("--note", default="")

    p_rcorrect = sub.add_parser("receipt-correct", help="Apply a correction to a copurchase receipt")
    p_rcorrect.add_argument("--receipt-id", required=True)
    p_rcorrect.add_argument("--items", required=True, help="Corrected full basket, comma-separated SKUs")
    p_rcorrect.add_argument("--correction-id", default="")
    p_rcorrect.add_argument("--idempotency-key", default="")
    p_rcorrect.add_argument("--check-status", default="PENDING", choices=["PENDING", "VERIFIED"])
    p_rcorrect.add_argument("--verified-by", default="")
    p_rcorrect.add_argument("--operator", default="cashier")
    p_rcorrect.add_argument("--note", default="")

    p_rvoid = sub.add_parser("receipt-void", help="Void a copurchase receipt (terminal, sticky)")
    p_rvoid.add_argument("--receipt-id", required=True)
    p_rvoid.add_argument("--reason", default="MANUAL_VOID")
    p_rvoid.add_argument("--idempotency-key", default="")
    p_rvoid.add_argument("--operator", default="supervisor")
    p_rvoid.add_argument("--note", default="")
    p_rvoid.add_argument("--store-id", default="")
    p_rvoid.add_argument("--shift-id", default="")

    p_rverify = sub.add_parser("receipt-verify", help="Mark the current receipt version as reconciled")
    p_rverify.add_argument("--receipt-id", required=True)
    p_rverify.add_argument("--version", type=int, default=None)
    p_rverify.add_argument("--verifier", default="reconciler")
    p_rverify.add_argument("--idempotency-key", default="")
    p_rverify.add_argument("--note", default="")

    p_shift = sub.add_parser("shift-adjudicate", help="Adjudicate shift-cutoff transfer issuance from shortage order")
    p_shift.add_argument("--order-file", default=None, help="Shortage orders JSON")
    p_shift.add_argument("--order-index", type=int, default=0)
    p_shift.add_argument("--order-id", default="", help="Override order id for ad-hoc lines")
    p_shift.add_argument("--store-id", default="", help="Store id (defaults to selected order)")
    p_shift.add_argument("--shift-id", required=True, help="Shift id, e.g. 20261203-AM")
    p_shift.add_argument("--cutoff-at", default=None)
    p_shift.add_argument("--max-hops", type=int, default=None)
    p_shift.add_argument("--top-k", type=int, default=None)
    p_shift.add_argument("--idempotency-key", default="")

    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    paths = ServicePaths.resolve(
        db_path=args.db_path,
        data_dir=args.data_dir,
        config_dir=args.config_dir,
    )
    orchestrator = BakeryRecallOrchestrator(paths)

    if args.command == "seed":
        _emit_json({"ok": True, "state": orchestrator.bootstrap(force=args.force)})
        return 0

    if args.command == "recall":
        if args.query:
            lines = [
                {
                    "line_no": 1,
                    "query_text": args.query,
                    "quantity": args.quantity,
                    "unit": args.unit,
                    "anchor_sku": args.anchor_sku,
                }
            ]
            order_id = "CLI-ADHOC-01"
            store_id = "STORE-CLI"
        else:
            order_path = Path(args.order_file) if args.order_file else (paths.data_dir / "store_shortage_orders.json")
            orders = json.loads(order_path.read_text(encoding="utf-8"))
            selected = orders[args.order_index]
            order_id = str(selected["order_id"])
            store_id = str(selected["store_id"])
            lines = selected["lines"]
        try:
            result = orchestrator.process_shortage_order(
                order_id=order_id,
                store_id=store_id,
                lines=lines,
                top_k=args.top_k,
            )
            _emit_json({"ok": True, **result})
            return 0
        except DemandParseError as exc:
            _emit_json({"ok": False, **exc.to_dict()})
            return 2

    if args.command == "ban-update":
        try:
            updated = orchestrator.update_blacklist(
                expected_revision=args.expected_revision,
                add_entries=[
                    {
                        "batch_id": args.batch_id,
                        "sku_id": args.sku_id,
                        "reason_code": args.reason,
                        "detail": args.detail,
                    }
                ],
                updated_by=args.operator,
            )
            _emit_json({"ok": True, "blacklist": updated})
            return 0
        except StaleRevisionError as exc:
            _emit_json({"ok": False, **exc.to_dict()})
            return 3

    if args.command == "dirty-check":
        report = orchestrator.run_dirty_diagnostics()
        _emit_json({"ok": bool(report["all_passed"]), **report})
        return 0 if report["all_passed"] else 4

    if args.command == "ledger-export":
        snap = orchestrator.export_snapshot(args.snapshot_out)
        summary = orchestrator.ledger.summary().to_dict()
        _emit_json({"ok": bool(snap["verified"]), "ledger": summary, "snapshot": snap})
        return 0 if snap["verified"] else 5

    if args.command == "receipt-load":
        summary = orchestrator.seed_copurchase_receipts(force=args.force, path=args.file)
        _emit_json({"ok": bool(summary.get("loaded", False)), "receipt_load": summary})
        return 0 if summary.get("loaded", False) else 2

    if args.command == "receipt-trace":
        _emit_json(orchestrator.get_copurchase_receipt_trace(args.receipt_id))
        return 0

    if args.command == "receipts-list":
        _emit_json(
            orchestrator.list_copurchase_receipts(
                store_id=args.store_id or None,
                shift_id=args.shift_id or None,
                include_voided=not args.active_only,
            )
        )
        return 0

    if args.command == "receipt-ingest":
        payload = {
            "receipt_id": args.receipt_id,
            "items": [sku.strip() for sku in args.items.split(",") if sku.strip()],
            "store_id": args.store_id,
            "shift_id": args.shift_id,
            "check_status": args.check_status,
            "idempotency_key": args.idempotency_key,
            "operator": args.operator,
            "note": args.note,
        }
        out = orchestrator.ingest_copurchase_receipt(payload)
        _emit_json(out)
        return 0 if out["event_result"]["accepted"] else 6

    if args.command == "receipt-correct":
        payload = {
            "receipt_id": args.receipt_id,
            "items": [sku.strip() for sku in args.items.split(",") if sku.strip()],
            "correction_id": args.correction_id,
            "idempotency_key": args.idempotency_key,
            "check_status": args.check_status,
            "verified_by": args.verified_by,
            "operator": args.operator,
            "note": args.note,
        }
        out = orchestrator.correct_copurchase_receipt(payload)
        _emit_json(out)
        return 0 if out["event_result"]["accepted"] else 6

    if args.command == "receipt-void":
        out = orchestrator.void_copurchase_receipt(
            {
                "receipt_id": args.receipt_id,
                "reason": args.reason,
                "idempotency_key": args.idempotency_key,
                "operator": args.operator,
                "note": args.note,
                "store_id": args.store_id,
                "shift_id": args.shift_id,
            }
        )
        _emit_json(out)
        return 0

    if args.command == "receipt-verify":
        out = orchestrator.verify_copurchase_receipt(
            {
                "receipt_id": args.receipt_id,
                "version": args.version,
                "verifier": args.verifier,
                "idempotency_key": args.idempotency_key,
                "note": args.note,
            }
        )
        _emit_json(out)
        return 0

    if args.command == "shift-adjudicate":
        order_path = Path(args.order_file) if args.order_file else (paths.data_dir / "store_shortage_orders.json")
        orders = json.loads(order_path.read_text(encoding="utf-8"))
        selected = orders[args.order_index]
        order_id = args.order_id or str(selected["order_id"])
        store_id = args.store_id or str(selected["store_id"])
        try:
            result = orchestrator.adjudicate_shift(
                order_id=order_id,
                store_id=store_id,
                shift_id=args.shift_id,
                lines=selected["lines"],
                cutoff_at=args.cutoff_at,
                max_hops=args.max_hops,
                top_k=args.top_k,
                request_key=args.idempotency_key,
            )
        except DemandParseError as exc:
            _emit_json({"ok": False, **exc.to_dict()})
            return 2
        receipt = result["shift_adjudication"]
        _emit_json({"ok": True, **result})
        # 有暂扣核对项不算命令失败（服务已裁定）；仅在无任何裁定输出时返回 7。
        return 0 if receipt["recommendation_total"] > 0 else 7

    if args.command == "serve":
        server = build_http_server(args.host, args.port, paths=paths)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
        finally:
            server.server_close()
        return 0

    return 1


if __name__ == "__main__":
    sys.exit(main())
