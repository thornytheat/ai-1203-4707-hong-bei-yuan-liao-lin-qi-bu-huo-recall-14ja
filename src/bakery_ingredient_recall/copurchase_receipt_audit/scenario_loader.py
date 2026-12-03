"""共购小票场景文件加载器。

样例文件结构（``sample_data/copurchase_receipts.json``）::

    {
      "dataset_version": "copurchase-receipts-2026w48",
      "receipts": [
        {
          "receipt_id": "RCP-...",
          "store_id": "STORE-...",
          "shift_id": "20261203-AM",
          "events": [
            {"type": "ORIGINAL", "idempotency_key": "...", "at": "...", "items": [...]},
            {"type": "CORRECTION", "idempotency_key": "...", "correction_id": "...", "items": [...]},
            {"type": "VOID", "idempotency_key": "...", "reason": "..."},
            {"type": "VERIFY", "version": 2, "verifier": "..."}
          ]
        }
      ]
    }

加载器把事件按顺序送入与线上完全相同的状态机；所有事件携带稳定
``idempotency_key``，因此重复执行 ``seed`` / 重启服务不会重复计入共购。
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Mapping, Sequence

from .dto import EventApplyResult, EventOutcome
from .store import CopurchaseReceiptStore


def load_receipt_scenario_file(
    store: CopurchaseReceiptStore,
    file_path: str | Path,
) -> dict[str, object]:
    path = Path(file_path)
    doc = json.loads(path.read_text(encoding="utf-8"))
    receipts = doc.get("receipts", []) if isinstance(doc, Mapping) else []

    summary: dict[str, object] = {
        "source": str(path),
        "dataset_version": str(doc.get("dataset_version", "") if isinstance(doc, Mapping) else ""),
        "receipt_declared": len(receipts),
        "events_total": 0,
        "applied": 0,
        "duplicate_replay": 0,
        "rejected_after_void": 0,
        "duplicate_void_noop": 0,
        "receipts": [],
    }
    receipt_reports: list[dict[str, object]] = []

    for receipt_doc in receipts:
        if not isinstance(receipt_doc, Mapping):
            continue
        receipt_id = str(receipt_doc.get("receipt_id", "")).strip()
        if not receipt_id:
            continue
        events = receipt_doc.get("events", [])
        event_reports: list[dict[str, object]] = []
        for index, event in enumerate(events):
            if not isinstance(event, Mapping):
                continue
            # 重放保护：场景事件携带稳定幂等键；若该事件已入账（例如服务重启
            # 后再次 bootstrap / 重复 receipt-load），直接按重放处理，不再进入
            # 可能依赖“当前版本”的状态机前置校验。
            existing_key = str(event.get("idempotency_key") or event.get("request_id") or "").strip()
            existing_event = (
                store.get_event_by_idempotency_key(existing_key) if existing_key else None
            )
            if existing_event is not None:
                result = EventApplyResult(
                    accepted=existing_event.outcome in (
                        EventOutcome.APPLIED.value,
                        EventOutcome.DUPLICATE_VOID_NOOP.value,
                    ),
                    replayed=True,
                    outcome=EventOutcome.DUPLICATE_REPLAY.value,
                    event=existing_event,
                    receipt=store.get_receipt(receipt_id),
                    error_code=existing_event.reject_code,
                )
            else:
                result = _apply_scenario_event(store, receipt_id, event, receipt_doc, index)
            summary["events_total"] = int(summary["events_total"]) + 1
            outcome = result.outcome
            if outcome == EventOutcome.APPLIED.value:
                summary["applied"] = int(summary["applied"]) + 1
            elif outcome == EventOutcome.DUPLICATE_REPLAY.value:
                summary["duplicate_replay"] = int(summary["duplicate_replay"]) + 1
            elif outcome == EventOutcome.REJECTED_AFTER_VOID.value:
                summary["rejected_after_void"] = int(summary["rejected_after_void"]) + 1
            elif outcome == EventOutcome.DUPLICATE_VOID_NOOP.value:
                summary["duplicate_void_noop"] = int(summary["duplicate_void_noop"]) + 1
            event_reports.append(
                {
                    "seq": result.event.seq,
                    "type": result.event.event_type,
                    "outcome": outcome,
                    "replayed": result.replayed,
                    "accepted": result.accepted,
                    "reject_code": result.error_code or result.event.reject_code,
                    "event_id": result.event.event_id,
                }
            )
        current = store.get_receipt(receipt_id)
        receipt_reports.append(
            {
                "receipt_id": receipt_id,
                "status": current.status if current else "MISSING",
                "check_status": current.check_status if current else "",
                "version": current.version if current else 0,
                "items": list(current.items) if current else [],
                "events": event_reports,
            }
        )

    summary["receipts"] = receipt_reports
    summary["receipts_final"] = len(receipt_reports)
    return summary


def _apply_scenario_event(
    store: CopurchaseReceiptStore,
    receipt_id: str,
    event: Mapping[str, object],
    receipt_doc: Mapping[str, object],
    index: int,
):
    event_type = str(event.get("type") or event.get("event_type") or "").strip().upper()
    key = str(event.get("idempotency_key") or event.get("request_id") or "").strip()
    at = event.get("at") or event.get("received_at") or event.get("timestamp")
    at_str = str(at) if at else None
    operator = str(event.get("operator") or event.get("verifier") or "").strip()
    note = str(event.get("note", ""))
    store_id = str(event.get("store_id") or receipt_doc.get("store_id") or "").strip()
    shift_id = str(event.get("shift_id") or receipt_doc.get("shift_id") or "").strip()

    if event_type == "ORIGINAL":
        return store.ingest_original(
            receipt_id=receipt_id,
            items=event.get("items", ()),
            store_id=store_id,
            shift_id=shift_id,
            idempotency_key=key or f"orig:{receipt_id}:{index}",
            check_status=str(event.get("check_status", "PENDING")),
            operator=operator or "pos_sync",
            note=note,
            at=at_str,
        )
    if event_type == "CORRECTION":
        return store.correct_receipt(
            receipt_id=receipt_id,
            items=event.get("items", ()),
            correction_id=str(event.get("correction_id", "")),
            idempotency_key=key,
            check_status=str(event.get("check_status", "PENDING")),
            verified_by=str(event.get("verified_by", "")),
            operator=operator or "cashier",
            note=note,
            at=at_str,
        )
    if event_type == "VOID":
        return store.void_receipt(
            receipt_id=receipt_id,
            reason=str(event.get("reason") or event.get("reason_code") or "MANUAL_VOID"),
            idempotency_key=key or f"void:{receipt_id}:{index}",
            operator=operator or "supervisor",
            note=note,
            at=at_str,
            store_id=store_id,
            shift_id=shift_id,
        )
    if event_type == "VERIFY":
        version = event.get("version") or event.get("verified_version")
        return store.verify_receipt(
            receipt_id=receipt_id,
            version=int(version) if version is not None else None,
            verifier=operator or str(event.get("verifier", "reconciler")),
            note=note,
            idempotency_key=key or f"verify:{receipt_id}:{version or 'current'}",
            at=at_str,
        )
    raise ValueError(f"Unsupported receipt scenario event type '{event_type}' for {receipt_id}")
