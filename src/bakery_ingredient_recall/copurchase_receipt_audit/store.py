"""共购小票事件台账与状态机（SQLite WAL）。

关键不变量
----------
1. **幂等重试**：每个写事件携带 ``idempotency_key``（或等价的
   ``request_id`` / ``correction_id``）。相同键 + 相同载荷摘要的重试只返回
   首次入账结果（``DUPLICATE_REPLAY``），不新增事件、不重复计入共购；
   相同键 + 不同载荷直接抛 ``IDEMPOTENCY_KEY_MISMATCH``。
2. **作废终态粘性**：``VOID`` 先入账时会建立 VOIDED 墓碑；此后晚到的
   ``ORIGINAL``（或 ``CORRECTION``）被持久化为
   ``REJECTED_AFTER_VOID`` / ``LATE_ORIGINAL_AFTER_VOID``，但绝不修改
   小票状态、绝不把原始篮子写回证据图。
3. **更正留痕**：每次更正生成新的内容版本（version+1），事件保存
   before/after 摘要；当前状态始终指向最新版本，历史事件只追加。
4. 所有写操作在 ``BEGIN IMMEDIATE`` 事务内完成，配合部分唯一索引，
   多线程/多终端并发重试也只会入账一次。
"""

from __future__ import annotations

import json
import sqlite3
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable, Iterator, Mapping, Sequence

from .dto import (
    ERR_CORRECTION_AFTER_VOID,
    ERR_EMPTY_RECEIPT_ITEMS,
    ERR_IDEMPOTENCY_KEY_MISMATCH,
    ERR_LATE_ORIGINAL_AFTER_VOID,
    ERR_RECEIPT_NOT_FOUND,
    ERR_RECEIPT_ORIGINAL_CONFLICT,
    ERR_STALE_RECEIPT_VERSION,
    ERR_VOIDED_NOT_VERIFIABLE,
    AdjudicationConfig,
    EmptyReceiptItemsError,
    EventApplyResult,
    EventOutcome,
    IdempotencyKeyConflictError,
    InvalidReceiptEventError,
    ReceiptEventRecord,
    ReceiptGovernanceError,
    ReceiptNotFoundError,
    ReceiptRecord,
    ReceiptStateConflictError,
    ReceiptStatus,
    ReceiptEventType,
    CheckStatus,
    ShiftAdjudicationReceipt,
    canonical_sha256,
    normalize_sku_list,
)

DEFAULT_TIME_FMT = "%Y-%m-%dT%H:%M:%SZ"


def utc_now_iso(clock: Callable[[], datetime] | None = None) -> str:
    moment = clock() if clock is not None else datetime.now(timezone.utc)
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    return moment.astimezone(timezone.utc).strftime(DEFAULT_TIME_FMT)


class CopurchaseReceiptStore:
    """小票事件台账 + 当班裁定回执持久化。与其余模块共用同一个 SQLite 文件。"""

    def __init__(
        self,
        db_path: str | Path,
        *,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self._db_path = Path(db_path)
        self._db_path.parent.mkdir(parents=True, exist_ok=True)
        self._clock = clock
        self._init_schema()

    @property
    def db_path(self) -> Path:
        return self._db_path

    def _now(self) -> str:
        return utc_now_iso(self._clock)

    @contextmanager
    def _open_conn(self) -> Iterator[sqlite3.Connection]:
        conn = sqlite3.connect(str(self._db_path), timeout=10.0)
        conn.row_factory = sqlite3.Row
        try:
            conn.execute("PRAGMA journal_mode=WAL;")
            conn.execute("PRAGMA synchronous=NORMAL;")
            conn.execute("PRAGMA foreign_keys=ON;")
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    def _init_schema(self) -> None:
        with self._open_conn() as conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS copurchase_receipts (
                    receipt_id TEXT PRIMARY KEY,
                    store_id TEXT NOT NULL DEFAULT '',
                    shift_id TEXT NOT NULL DEFAULT '',
                    status TEXT NOT NULL,
                    check_status TEXT NOT NULL,
                    version INTEGER NOT NULL DEFAULT 0,
                    items_json TEXT NOT NULL DEFAULT '[]',
                    content_digest TEXT NOT NULL DEFAULT '',
                    last_event_id TEXT NOT NULL DEFAULT '',
                    operator TEXT NOT NULL DEFAULT '',
                    note TEXT NOT NULL DEFAULT '',
                    void_reason TEXT NOT NULL DEFAULT '',
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS copurchase_receipt_events (
                    event_id TEXT PRIMARY KEY,
                    idempotency_key TEXT NOT NULL DEFAULT '',
                    receipt_id TEXT NOT NULL,
                    event_type TEXT NOT NULL,
                    seq INTEGER NOT NULL,
                    version_after INTEGER NOT NULL DEFAULT 0,
                    payload_json TEXT NOT NULL,
                    payload_digest TEXT NOT NULL,
                    before_digest TEXT NOT NULL DEFAULT '',
                    after_digest TEXT NOT NULL DEFAULT '',
                    outcome TEXT NOT NULL,
                    reject_code TEXT NOT NULL DEFAULT '',
                    message TEXT NOT NULL DEFAULT '',
                    operator TEXT NOT NULL DEFAULT '',
                    received_at TEXT NOT NULL
                );

                CREATE UNIQUE INDEX IF NOT EXISTS ux_receipt_events_idem
                    ON copurchase_receipt_events(idempotency_key)
                    WHERE idempotency_key <> '';

                CREATE INDEX IF NOT EXISTS ix_receipt_events_receipt_seq
                    ON copurchase_receipt_events(receipt_id, seq);

                CREATE TABLE IF NOT EXISTS shift_adjudications (
                    adjudication_id TEXT PRIMARY KEY,
                    request_key TEXT NOT NULL DEFAULT '',
                    order_id TEXT NOT NULL,
                    store_id TEXT NOT NULL,
                    shift_id TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    status TEXT NOT NULL,
                    counts_json TEXT NOT NULL,
                    payload_json TEXT NOT NULL
                );

                CREATE UNIQUE INDEX IF NOT EXISTS ux_shift_adjudications_key
                    ON shift_adjudications(request_key)
                    WHERE request_key <> '';
                """
            )

    def journal_mode(self) -> str:
        with self._open_conn() as conn:
            row = conn.execute("PRAGMA journal_mode;").fetchone()
            return str(row[0]).lower() if row else "unknown"

    # ------------------------------------------------------------------
    # 读取
    # ------------------------------------------------------------------

    def _row_to_receipt(self, row: sqlite3.Row) -> ReceiptRecord:
        return ReceiptRecord.from_row(row)

    def _get_receipt_conn(self, conn: sqlite3.Connection, receipt_id: str) -> ReceiptRecord | None:
        """在当前事务连接内读取小票（避免新连接读不到未提交行）。"""
        row = conn.execute(
            "SELECT * FROM copurchase_receipts WHERE receipt_id = ?",
            (receipt_id.strip(),),
        ).fetchone()
        return self._row_to_receipt(row) if row is not None else None

    def get_receipt(self, receipt_id: str) -> ReceiptRecord | None:
        with self._open_conn() as conn:
            row = conn.execute(
                "SELECT * FROM copurchase_receipts WHERE receipt_id = ?",
                (receipt_id.strip(),),
            ).fetchone()
            return self._row_to_receipt(row) if row is not None else None

    def list_receipts(
        self,
        *,
        store_id: str | None = None,
        shift_id: str | None = None,
        include_voided: bool = True,
    ) -> list[ReceiptRecord]:
        clauses: list[str] = []
        params: list[str] = []
        if store_id is not None and str(store_id).strip():
            clauses.append("store_id = ?")
            params.append(str(store_id).strip())
        if shift_id is not None and str(shift_id).strip():
            clauses.append("shift_id = ?")
            params.append(str(shift_id).strip())
        if not include_voided:
            clauses.append("status = ?")
            params.append(ReceiptStatus.ACTIVE.value)
        sql = "SELECT * FROM copurchase_receipts"
        if clauses:
            sql += " WHERE " + " AND ".join(clauses)
        sql += " ORDER BY shift_id ASC, receipt_id ASC"
        with self._open_conn() as conn:
            rows = conn.execute(sql, params).fetchall()
            return [self._row_to_receipt(row) for row in rows]

    def list_events(self, receipt_id: str) -> list[ReceiptEventRecord]:
        with self._open_conn() as conn:
            rows = conn.execute(
                """
                SELECT * FROM copurchase_receipt_events
                WHERE receipt_id = ?
                ORDER BY seq ASC, event_id ASC
                """,
                (receipt_id.strip(),),
            ).fetchall()
            return [ReceiptEventRecord.from_row(row) for row in rows]

    def trace(self, receipt_id: str) -> dict[str, object]:
        receipt = self.get_receipt(receipt_id)
        events = self.list_events(receipt_id)
        return {
            "receipt_id": receipt_id,
            "found": receipt is not None or bool(events),
            "receipt": receipt.to_dict() if receipt is not None else None,
            "event_count": len(events),
            "events": [event.to_dict() for event in events],
        }

    def get_event_by_idempotency_key(self, key: str) -> ReceiptEventRecord | None:
        if not key:
            return None
        with self._open_conn() as conn:
            row = conn.execute(
                "SELECT * FROM copurchase_receipt_events WHERE idempotency_key = ?",
                (key,),
            ).fetchone()
            return ReceiptEventRecord.from_row(row) if row is not None else None

    # ------------------------------------------------------------------
    # 事件入账状态机
    # ------------------------------------------------------------------

    def ingest_original(
        self,
        *,
        receipt_id: str,
        items: Sequence[object],
        store_id: str = "",
        shift_id: str = "",
        idempotency_key: str = "",
        check_status: str = CheckStatus.PENDING.value,
        operator: str = "pos_sync",
        note: str = "",
        at: str | None = None,
        extra_payload: Mapping[str, object] | None = None,
    ) -> EventApplyResult:
        rid = _require_receipt_id(receipt_id)
        skus = normalize_sku_list(items)
        if not skus:
            raise _empty_items_error("ORIGINAL", rid)
        check = _normalize_check_status(check_status)
        payload: dict[str, object] = {
            "receipt_id": rid,
            "store_id": str(store_id or "").strip(),
            "shift_id": str(shift_id or "").strip(),
            "items": list(skus),
            "check_status": check,
            "operator": operator,
            "note": note,
        }
        if extra_payload:
            payload.update({k: v for k, v in extra_payload.items() if v is not None})
        return self._apply_event(
            event_type=ReceiptEventType.ORIGINAL.value,
            receipt_id=rid,
            payload=payload,
            idempotency_key=str(idempotency_key or "").strip(),
            operator=str(operator or "").strip(),
            at=at,
        )

    def correct_receipt(
        self,
        *,
        receipt_id: str,
        items: Sequence[object],
        correction_id: str = "",
        idempotency_key: str = "",
        check_status: str = CheckStatus.PENDING.value,
        verified_by: str = "",
        operator: str = "cashier",
        note: str = "",
        at: str | None = None,
        extra_payload: Mapping[str, object] | None = None,
    ) -> EventApplyResult:
        rid = _require_receipt_id(receipt_id)
        skus = normalize_sku_list(items)
        if not skus:
            raise _empty_items_error("CORRECTION", rid)
        check = _normalize_check_status(check_status)
        key = str(idempotency_key or "").strip()
        cid = str(correction_id or "").strip()
        if not key and cid:
            key = f"correction:{rid}:{cid}"
        payload: dict[str, object] = {
            "receipt_id": rid,
            "correction_id": cid,
            "items": list(skus),
            "check_status": check,
            "verified_by": str(verified_by or "").strip(),
            "operator": operator,
            "note": note,
        }
        if extra_payload:
            payload.update({k: v for k, v in extra_payload.items() if v is not None})
        return self._apply_event(
            event_type=ReceiptEventType.CORRECTION.value,
            receipt_id=rid,
            payload=payload,
            idempotency_key=key,
            operator=str(operator or "").strip(),
            at=at,
        )

    def void_receipt(
        self,
        *,
        receipt_id: str,
        reason: str = "",
        idempotency_key: str = "",
        operator: str = "supervisor",
        note: str = "",
        at: str | None = None,
        store_id: str = "",
        shift_id: str = "",
    ) -> EventApplyResult:
        rid = _require_receipt_id(receipt_id)
        payload: dict[str, object] = {
            "receipt_id": rid,
            "reason_code": str(reason or "MANUAL_VOID").strip(),
            "note": note,
            "operator": operator,
            "store_id": str(store_id or "").strip(),
            "shift_id": str(shift_id or "").strip(),
        }
        return self._apply_event(
            event_type=ReceiptEventType.VOID.value,
            receipt_id=rid,
            payload=payload,
            idempotency_key=str(idempotency_key or "").strip()
            or f"void:{rid}:{canonical_sha256(payload)[:12]}",
            operator=str(operator or "").strip(),
            at=at,
        )

    def verify_receipt(
        self,
        *,
        receipt_id: str,
        version: int | None = None,
        verifier: str = "reconciler",
        note: str = "",
        idempotency_key: str = "",
        at: str | None = None,
    ) -> EventApplyResult:
        rid = _require_receipt_id(receipt_id)
        receipt = self.get_receipt(rid)
        if receipt is None:
            raise ReceiptNotFoundError(f"Cannot verify unknown receipt '{rid}'")
        if receipt.status == ReceiptStatus.VOIDED.value:
            raise ReceiptStateConflictError(
                f"Receipt '{rid}' is voided and cannot be verified",
                error_code=ERR_VOIDED_NOT_VERIFIABLE,
            )
        if version is not None and int(version) != receipt.version:
            raise ReceiptStateConflictError(
                f"Verify bound version {version} does not match current version {receipt.version}",
                error_code=ERR_STALE_RECEIPT_VERSION,
            )
        bound_version = receipt.version if version is None else int(version)
        key = str(idempotency_key or "").strip() or f"verify:{rid}:v{bound_version}"
        payload: dict[str, object] = {
            "receipt_id": rid,
            "verified_version": bound_version,
            "verifier": verifier,
            "note": note,
        }
        return self._apply_event(
            event_type=ReceiptEventType.VERIFY.value,
            receipt_id=rid,
            payload=payload,
            idempotency_key=key,
            operator=str(verifier or "reconciler").strip(),
            at=at,
        )

    # ------------------------------------------------------------------
    # 核心：单事务状态机
    # ------------------------------------------------------------------

    def _apply_event(
        self,
        *,
        event_type: str,
        receipt_id: str,
        payload: Mapping[str, object],
        idempotency_key: str,
        operator: str,
        at: str | None,
    ) -> EventApplyResult:
        received_at = at or self._now()
        payload_digest = canonical_sha256(payload)

        # 快速路径：相同幂等键的重试（事务外读即可，事务内还会再校验）。
        if idempotency_key:
            existing = self.get_event_by_idempotency_key(idempotency_key)
            if existing is not None:
                if existing.payload_digest != payload_digest:
                    raise IdempotencyKeyConflictError(
                        f"Idempotency key '{idempotency_key[:24]}' was already used "
                        "with a different payload"
                    )
                receipt = self.get_receipt(receipt_id)
                return EventApplyResult(
                    accepted=existing.outcome == EventOutcome.APPLIED.value
                    or existing.outcome == EventOutcome.DUPLICATE_VOID_NOOP.value,
                    replayed=True,
                    outcome=EventOutcome.DUPLICATE_REPLAY.value,
                    event=existing,
                    receipt=receipt,
                    error_code=existing.reject_code,
                )

        event_id = f"EVT-{uuid.uuid4().hex[:16].upper()}"
        with self._open_conn() as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                # 事务内再次检查幂等键（防并发重试）。
                if idempotency_key:
                    row = conn.execute(
                        "SELECT * FROM copurchase_receipt_events WHERE idempotency_key = ?",
                        (idempotency_key,),
                    ).fetchone()
                    if row is not None:
                        existing = ReceiptEventRecord.from_row(row)
                        if existing.payload_digest != payload_digest:
                            raise IdempotencyKeyConflictError(
                                f"Idempotency key '{idempotency_key[:24]}' reused with different payload"
                            )
                        receipt_row = conn.execute(
                            "SELECT * FROM copurchase_receipts WHERE receipt_id = ?",
                            (receipt_id,),
                        ).fetchone()
                        receipt = self._row_to_receipt(receipt_row) if receipt_row else None
                        return EventApplyResult(
                            accepted=existing.outcome
                            in (EventOutcome.APPLIED.value, EventOutcome.DUPLICATE_VOID_NOOP.value),
                            replayed=True,
                            outcome=EventOutcome.DUPLICATE_REPLAY.value,
                            event=existing,
                            receipt=receipt,
                            error_code=existing.reject_code,
                        )

                receipt_row = conn.execute(
                    "SELECT * FROM copurchase_receipts WHERE receipt_id = ?",
                    (receipt_id,),
                ).fetchone()
                receipt = self._row_to_receipt(receipt_row) if receipt_row is not None else None
                next_seq = int(
                    conn.execute(
                        "SELECT COALESCE(MAX(seq), 0) + 1 FROM copurchase_receipt_events WHERE receipt_id = ?",
                        (receipt_id,),
                    ).fetchone()[0]
                )

                result = self._state_transition(
                    conn=conn,
                    event_id=event_id,
                    idempotency_key=idempotency_key,
                    event_type=event_type,
                    receipt_id=receipt_id,
                    payload=payload,
                    payload_digest=payload_digest,
                    operator=operator,
                    received_at=received_at,
                    next_seq=next_seq,
                    receipt=receipt,
                )
                return result
            except sqlite3.IntegrityError as exc:
                # 并发下唯一索引兜底：转为幂等重放或冲突。
                if idempotency_key:
                    row = conn.execute(
                        "SELECT * FROM copurchase_receipt_events WHERE idempotency_key = ?",
                        (idempotency_key,),
                    ).fetchone()
                    if row is not None:
                        existing = ReceiptEventRecord.from_row(row)
                        if existing.payload_digest != payload_digest:
                            raise IdempotencyKeyConflictError(
                                f"Idempotency key '{idempotency_key[:24]}' reused with different payload"
                            ) from exc
                        receipt_row = conn.execute(
                            "SELECT * FROM copurchase_receipts WHERE receipt_id = ?",
                            (receipt_id,),
                        ).fetchone()
                        current = self._row_to_receipt(receipt_row) if receipt_row else None
                        return EventApplyResult(
                            accepted=existing.outcome in (
                                EventOutcome.APPLIED.value,
                                EventOutcome.DUPLICATE_VOID_NOOP.value,
                            ),
                            replayed=True,
                            outcome=EventOutcome.DUPLICATE_REPLAY.value,
                            event=existing,
                            receipt=current,
                            error_code=existing.reject_code,
                        )
                raise ReceiptGovernanceError(f"Event persistence conflict: {exc}") from exc

    def _insert_event(
        self,
        conn: sqlite3.Connection,
        *,
        event_id: str,
        idempotency_key: str,
        receipt_id: str,
        event_type: str,
        seq: int,
        version_after: int,
        payload: Mapping[str, object],
        payload_digest: str,
        before_digest: str,
        after_digest: str,
        outcome: str,
        reject_code: str,
        message: str,
        operator: str,
        received_at: str,
    ) -> ReceiptEventRecord:
        conn.execute(
            """
            INSERT INTO copurchase_receipt_events (
                event_id, idempotency_key, receipt_id, event_type, seq, version_after,
                payload_json, payload_digest, before_digest, after_digest,
                outcome, reject_code, message, operator, received_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                event_id,
                idempotency_key,
                receipt_id,
                event_type,
                seq,
                version_after,
                json.dumps(dict(payload), ensure_ascii=False, sort_keys=True),
                payload_digest,
                before_digest,
                after_digest,
                outcome,
                reject_code,
                message,
                operator,
                received_at,
            ),
        )
        row = conn.execute(
            "SELECT * FROM copurchase_receipt_events WHERE event_id = ?", (event_id,)
        ).fetchone()
        return ReceiptEventRecord.from_row(row)

    def _upsert_receipt(
        self,
        conn: sqlite3.Connection,
        record: ReceiptRecord,
    ) -> None:
        conn.execute(
            """
            INSERT INTO copurchase_receipts (
                receipt_id, store_id, shift_id, status, check_status, version, items_json,
                content_digest, last_event_id, operator, note, void_reason,
                created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(receipt_id) DO UPDATE SET
                store_id=excluded.store_id,
                shift_id=excluded.shift_id,
                status=excluded.status,
                check_status=excluded.check_status,
                version=excluded.version,
                items_json=excluded.items_json,
                content_digest=excluded.content_digest,
                last_event_id=excluded.last_event_id,
                operator=excluded.operator,
                note=excluded.note,
                void_reason=excluded.void_reason,
                updated_at=excluded.updated_at
            """,
            (
                record.receipt_id,
                record.store_id,
                record.shift_id,
                record.status,
                record.check_status,
                record.version,
                json.dumps(list(record.items), ensure_ascii=False, sort_keys=True),
                record.content_digest,
                record.last_event_id,
                record.operator,
                record.note,
                record.void_reason,
                record.created_at,
                record.updated_at,
            ),
        )

    def _state_transition(
        self,
        *,
        conn: sqlite3.Connection,
        event_id: str,
        idempotency_key: str,
        event_type: str,
        receipt_id: str,
        payload: Mapping[str, object],
        payload_digest: str,
        operator: str,
        received_at: str,
        next_seq: int,
        receipt: ReceiptRecord | None,
    ) -> EventApplyResult:
        note = str(payload.get("note", ""))
        event_operator = operator or str(payload.get("operator", ""))

        # ---- ORIGINAL -----------------------------------------------------
        if event_type == ReceiptEventType.ORIGINAL.value:
            items = tuple(payload["items"])  # 已归一化
            digest = canonical_sha256({"receipt_id": receipt_id, "version": 1, "items": list(items)})
            check = str(payload.get("check_status", CheckStatus.PENDING.value))
            store_id = str(payload.get("store_id", ""))
            shift_id = str(payload.get("shift_id", ""))

            if receipt is not None and receipt.status == ReceiptStatus.VOIDED.value:
                # 陷阱核心：作废先入账，晚到原始记录不得恢复共购关联。
                event = self._insert_event(
                    conn,
                    event_id=event_id,
                    idempotency_key=idempotency_key,
                    receipt_id=receipt_id,
                    event_type=event_type,
                    seq=next_seq,
                    version_after=receipt.version,
                    payload=payload,
                    payload_digest=payload_digest,
                    before_digest=receipt.content_digest,
                    after_digest=receipt.content_digest,
                    outcome=EventOutcome.REJECTED_AFTER_VOID.value,
                    reject_code=ERR_LATE_ORIGINAL_AFTER_VOID,
                    message=(
                        f"Late ORIGINAL for receipt '{receipt_id}' arrived after VOID "
                        f"at {receipt.updated_at}; void is terminal and the co-purchase "
                        "association is not restored"
                    ),
                    operator=event_operator,
                    received_at=received_at,
                )
                return EventApplyResult(
                    accepted=False,
                    replayed=False,
                    outcome=EventOutcome.REJECTED_AFTER_VOID.value,
                    event=event,
                    receipt=receipt,
                    error_code=ERR_LATE_ORIGINAL_AFTER_VOID,
                )

            if receipt is not None and receipt.status == ReceiptStatus.ACTIVE.value:
                same_basket = receipt.items == items
                if same_basket:
                    # 同一原始记录的自然键重试：幂等返回首次事件。
                    first = conn.execute(
                        """
                        SELECT * FROM copurchase_receipt_events
                        WHERE receipt_id = ? AND event_type = 'ORIGINAL'
                        ORDER BY seq ASC LIMIT 1
                        """,
                        (receipt_id,),
                    ).fetchone()
                    first_event = ReceiptEventRecord.from_row(first) if first is not None else None
                    return EventApplyResult(
                        accepted=True,
                        replayed=True,
                        outcome=EventOutcome.DUPLICATE_REPLAY.value,
                        event=first_event or self._insert_event(
                            conn,
                            event_id=event_id,
                            idempotency_key=idempotency_key,
                            receipt_id=receipt_id,
                            event_type=event_type,
                            seq=next_seq,
                            version_after=receipt.version,
                            payload=payload,
                            payload_digest=payload_digest,
                            before_digest=receipt.content_digest,
                            after_digest=receipt.content_digest,
                            outcome=EventOutcome.DUPLICATE_REPLAY.value,
                            reject_code="",
                            message="Duplicate ORIGINAL with identical basket",
                            operator=event_operator,
                            received_at=received_at,
                        ),
                        receipt=receipt,
                    )
                raise ReceiptStateConflictError(
                    f"Receipt '{receipt_id}' already exists with a different basket; "
                    "use CORRECTION to amend it",
                    error_code=ERR_RECEIPT_ORIGINAL_CONFLICT,
                )

            new_record = ReceiptRecord(
                receipt_id=receipt_id,
                store_id=store_id or (receipt.store_id if receipt else ""),
                shift_id=shift_id or (receipt.shift_id if receipt else ""),
                status=ReceiptStatus.ACTIVE.value,
                check_status=check,
                version=1,
                items=items,
                content_digest=digest,
                last_event_id=event_id,
                operator=event_operator,
                note=note,
                void_reason="",
                created_at=received_at if receipt is None else receipt.created_at,
                updated_at=received_at,
            )
            self._upsert_receipt(conn, new_record)
            event = self._insert_event(
                conn,
                event_id=event_id,
                idempotency_key=idempotency_key,
                receipt_id=receipt_id,
                event_type=event_type,
                seq=next_seq,
                version_after=1,
                payload=payload,
                payload_digest=payload_digest,
                before_digest="",
                after_digest=digest,
                outcome=EventOutcome.APPLIED.value,
                reject_code="",
                message="Original receipt recorded",
                operator=event_operator,
                received_at=received_at,
            )
            refreshed = self._get_receipt_conn(conn, receipt_id)
            return EventApplyResult(
                accepted=True, replayed=False, outcome=EventOutcome.APPLIED.value,
                event=event, receipt=refreshed,
            )

        # ---- CORRECTION ---------------------------------------------------
        if event_type == ReceiptEventType.CORRECTION.value:
            if receipt is None:
                raise ReceiptNotFoundError(f"Cannot correct unknown receipt '{receipt_id}'")
            items = tuple(payload["items"])
            if receipt.status == ReceiptStatus.VOIDED.value:
                event = self._insert_event(
                    conn,
                    event_id=event_id,
                    idempotency_key=idempotency_key,
                    receipt_id=receipt_id,
                    event_type=event_type,
                    seq=next_seq,
                    version_after=receipt.version,
                    payload=payload,
                    payload_digest=payload_digest,
                    before_digest=receipt.content_digest,
                    after_digest=receipt.content_digest,
                    outcome=EventOutcome.REJECTED_AFTER_VOID.value,
                    reject_code=ERR_CORRECTION_AFTER_VOID,
                    message=f"CORRECTION for voided receipt '{receipt_id}' is rejected",
                    operator=event_operator,
                    received_at=received_at,
                )
                return EventApplyResult(
                    accepted=False,
                    replayed=False,
                    outcome=EventOutcome.REJECTED_AFTER_VOID.value,
                    event=event,
                    receipt=receipt,
                    error_code=ERR_CORRECTION_AFTER_VOID,
                )

            new_version = receipt.version + 1
            digest = canonical_sha256(
                {"receipt_id": receipt_id, "version": new_version, "items": list(items)}
            )
            requested_check = str(payload.get("check_status", CheckStatus.PENDING.value))
            # 更正改变了依据：除非更正单本身由核对岗提交并声明 VERIFIED，
            # 否则新版本回到 PENDING，必须重新核清才能进入当班调拨。
            if requested_check == CheckStatus.VERIFIED.value and str(
                payload.get("verified_by", "")
            ).strip():
                new_check = CheckStatus.VERIFIED.value
            else:
                new_check = CheckStatus.PENDING.value
            new_record = ReceiptRecord(
                receipt_id=receipt.receipt_id,
                store_id=receipt.store_id,
                shift_id=receipt.shift_id,
                status=ReceiptStatus.ACTIVE.value,
                check_status=new_check,
                version=new_version,
                items=items,
                content_digest=digest,
                last_event_id=event_id,
                operator=event_operator,
                note=note or receipt.note,
                void_reason=receipt.void_reason,
                created_at=receipt.created_at,
                updated_at=received_at,
            )
            self._upsert_receipt(conn, new_record)
            event = self._insert_event(
                conn,
                event_id=event_id,
                idempotency_key=idempotency_key,
                receipt_id=receipt_id,
                event_type=event_type,
                seq=next_seq,
                version_after=new_version,
                payload=payload,
                payload_digest=payload_digest,
                before_digest=receipt.content_digest,
                after_digest=digest,
                outcome=EventOutcome.APPLIED.value,
                reject_code="",
                message=f"Receipt corrected to version {new_version}",
                operator=event_operator,
                received_at=received_at,
            )
            return EventApplyResult(
                accepted=True,
                replayed=False,
                outcome=EventOutcome.APPLIED.value,
                event=event,
                receipt=self._get_receipt_conn(conn, receipt_id),
            )

        # ---- VOID ---------------------------------------------------------
        if event_type == ReceiptEventType.VOID.value:
            reason = str(payload.get("reason_code", "MANUAL_VOID"))
            if receipt is None:
                # 作废先入账：建立 VOIDED 墓碑（无篮子内容），等待的原始记录
                # 到达时将被粘性规则拒收。
                tombstone_digest = canonical_sha256(
                    {"receipt_id": receipt_id, "version": 0, "items": []}
                )
                tombstone = ReceiptRecord(
                    receipt_id=receipt_id,
                    store_id=str(payload.get("store_id", "")),
                    shift_id=str(payload.get("shift_id", "")),
                    status=ReceiptStatus.VOIDED.value,
                    check_status=CheckStatus.PENDING.value,
                    version=0,
                    items=(),
                    content_digest=tombstone_digest,
                    last_event_id=event_id,
                    operator=event_operator,
                    note=note,
                    void_reason=reason,
                    created_at=received_at,
                    updated_at=received_at,
                )
                self._upsert_receipt(conn, tombstone)
                event = self._insert_event(
                    conn,
                    event_id=event_id,
                    idempotency_key=idempotency_key,
                    receipt_id=receipt_id,
                    event_type=event_type,
                    seq=next_seq,
                    version_after=0,
                    payload=payload,
                    payload_digest=payload_digest,
                    before_digest="",
                    after_digest=tombstone_digest,
                    outcome=EventOutcome.APPLIED.value,
                    reject_code="",
                    message="Void recorded before original receipt (tombstone)",
                    operator=event_operator,
                    received_at=received_at,
                )
                return EventApplyResult(
                    accepted=True,
                    replayed=False,
                    outcome=EventOutcome.APPLIED.value,
                    event=event,
                    receipt=self._get_receipt_conn(conn, receipt_id),
                )

            if receipt.status == ReceiptStatus.VOIDED.value:
                # 重复作废：幂等无操作，回指首次作废事件。
                first_void = conn.execute(
                    """
                    SELECT * FROM copurchase_receipt_events
                    WHERE receipt_id = ? AND event_type = 'VOID'
                    ORDER BY seq ASC LIMIT 1
                    """,
                    (receipt_id,),
                ).fetchone()
                first_event = ReceiptEventRecord.from_row(first_void) if first_void is not None else None
                return EventApplyResult(
                    accepted=True,
                    replayed=True,
                    outcome=EventOutcome.DUPLICATE_VOID_NOOP.value,
                    event=first_event
                    or self._insert_event(
                        conn,
                        event_id=event_id,
                        idempotency_key=idempotency_key,
                        receipt_id=receipt_id,
                        event_type=event_type,
                        seq=next_seq,
                        version_after=receipt.version,
                        payload=payload,
                        payload_digest=payload_digest,
                        before_digest=receipt.content_digest,
                        after_digest=receipt.content_digest,
                        outcome=EventOutcome.DUPLICATE_VOID_NOOP.value,
                        reject_code="",
                        message="Duplicate void on already-voided receipt",
                        operator=event_operator,
                        received_at=received_at,
                    ),
                    receipt=receipt,
                )

            voided = ReceiptRecord(
                receipt_id=receipt.receipt_id,
                store_id=receipt.store_id or str(payload.get("store_id", "")),
                shift_id=receipt.shift_id or str(payload.get("shift_id", "")),
                status=ReceiptStatus.VOIDED.value,
                check_status=receipt.check_status,
                version=receipt.version,
                items=receipt.items,  # 保留最后篮子仅供溯源，图构建时按 VOIDED 排除
                content_digest=receipt.content_digest,
                last_event_id=event_id,
                operator=event_operator,
                note=note or receipt.note,
                void_reason=reason,
                created_at=receipt.created_at,
                updated_at=received_at,
            )
            self._upsert_receipt(conn, voided)
            event = self._insert_event(
                conn,
                event_id=event_id,
                idempotency_key=idempotency_key,
                receipt_id=receipt_id,
                event_type=event_type,
                seq=next_seq,
                version_after=receipt.version,
                payload=payload,
                payload_digest=payload_digest,
                before_digest=receipt.content_digest,
                after_digest=receipt.content_digest,
                outcome=EventOutcome.APPLIED.value,
                reject_code="",
                message=f"Receipt voided: {reason}",
                operator=event_operator,
                received_at=received_at,
            )
            return EventApplyResult(
                accepted=True,
                replayed=False,
                outcome=EventOutcome.APPLIED.value,
                event=event,
                receipt=self._get_receipt_conn(conn, receipt_id),
            )

        # ---- VERIFY -------------------------------------------------------
        if event_type == ReceiptEventType.VERIFY.value:
            if receipt is None:
                raise ReceiptNotFoundError(f"Cannot verify unknown receipt '{receipt_id}'")
            if receipt.status == ReceiptStatus.VOIDED.value:
                raise ReceiptStateConflictError(
                    f"Receipt '{receipt_id}' is voided and cannot be verified",
                    error_code=ERR_VOIDED_NOT_VERIFIABLE,
                )
            bound_version = int(payload.get("verified_version", receipt.version))
            if bound_version != receipt.version:
                raise ReceiptStateConflictError(
                    f"Verify version {bound_version} != current {receipt.version}",
                    error_code=ERR_STALE_RECEIPT_VERSION,
                )
            verified = ReceiptRecord(
                receipt_id=receipt.receipt_id,
                store_id=receipt.store_id,
                shift_id=receipt.shift_id,
                status=ReceiptStatus.ACTIVE.value,
                check_status=CheckStatus.VERIFIED.value,
                version=receipt.version,
                items=receipt.items,
                content_digest=receipt.content_digest,
                last_event_id=event_id,
                operator=event_operator,
                note=note or receipt.note,
                void_reason=receipt.void_reason,
                created_at=receipt.created_at,
                updated_at=received_at,
            )
            self._upsert_receipt(conn, verified)
            event = self._insert_event(
                conn,
                event_id=event_id,
                idempotency_key=idempotency_key,
                receipt_id=receipt_id,
                event_type=event_type,
                seq=next_seq,
                version_after=receipt.version,
                payload=payload,
                payload_digest=payload_digest,
                before_digest=receipt.content_digest,
                after_digest=receipt.content_digest,
                outcome=EventOutcome.APPLIED.value,
                reject_code="",
                message=f"Receipt version {receipt.version} verified",
                operator=event_operator,
                received_at=received_at,
            )
            return EventApplyResult(
                accepted=True,
                replayed=False,
                outcome=EventOutcome.APPLIED.value,
                event=event,
                receipt=self._get_receipt_conn(conn, receipt_id),
            )

        raise ReceiptGovernanceError(f"Unknown event type '{event_type}'")

    # ------------------------------------------------------------------
    # 裁定回执持久化
    # ------------------------------------------------------------------

    def find_adjudication(self, *, adjudication_id: str = "", request_key: str = "") -> dict[str, object] | None:
        with self._open_conn() as conn:
            if adjudication_id:
                row = conn.execute(
                    "SELECT payload_json FROM shift_adjudications WHERE adjudication_id = ?",
                    (adjudication_id,),
                ).fetchone()
            elif request_key:
                row = conn.execute(
                    "SELECT payload_json FROM shift_adjudications WHERE request_key = ?",
                    (request_key,),
                ).fetchone()
            else:
                return None
            return json.loads(str(row["payload_json"])) if row is not None else None

    def record_adjudication(self, receipt: ShiftAdjudicationReceipt) -> ShiftAdjudicationReceipt:
        """持久化裁定回执；request_key 重复时返回库内首次回执（幂等）。"""
        existing = self.find_adjudication(request_key=receipt.request_key) if receipt.request_key else None
        if existing is not None:
            return ShiftAdjudicationReceipt.from_dict(existing, replayed=True)
        payload = receipt.to_dict()
        counts = {
            "recommendation_total": receipt.recommendation_count,
            "issued_count": receipt.issued_count,
            "pending_verification_count": receipt.pending_verification_count,
        }
        with self._open_conn() as conn:
            try:
                conn.execute(
                    """
                    INSERT INTO shift_adjudications (
                        adjudication_id, request_key, order_id, store_id, shift_id,
                        created_at, status, counts_json, payload_json
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        receipt.adjudication_id,
                        receipt.request_key,
                        receipt.order_id,
                        receipt.store_id,
                        receipt.shift_id,
                        receipt.adjudicated_at,
                        receipt.status,
                        json.dumps(counts, ensure_ascii=False, sort_keys=True),
                        json.dumps(payload, ensure_ascii=False, sort_keys=True),
                    ),
                )
            except sqlite3.IntegrityError:
                row = conn.execute(
                    "SELECT payload_json FROM shift_adjudications WHERE request_key = ?",
                    (receipt.request_key,),
                ).fetchone()
                if row is not None:
                    return ShiftAdjudicationReceipt.from_dict(
                        json.loads(str(row["payload_json"])), replayed=True
                    )
                raise
        return receipt

    def list_adjudications(self, *, limit: int = 20) -> list[dict[str, object]]:
        with self._open_conn() as conn:
            rows = conn.execute(
                """
                SELECT payload_json FROM shift_adjudications
                ORDER BY created_at DESC, adjudication_id DESC
                LIMIT ?
                """,
                (max(1, min(200, int(limit))),),
            ).fetchall()
            return [json.loads(str(row["payload_json"])) for row in rows]

    def audit_bundle(self, *, event_limit: int = 5000) -> dict[str, object]:
        """供原子快照导出使用的小票治理审计段。"""
        receipts = self.list_receipts(include_voided=True)
        events: list[dict[str, object]] = []
        with self._open_conn() as conn:
            rows = conn.execute(
                """
                SELECT * FROM copurchase_receipt_events
                ORDER BY received_at ASC, seq ASC, event_id ASC
                LIMIT ?
                """,
                (event_limit,),
            ).fetchall()
            events = [ReceiptEventRecord.from_row(row).to_dict() for row in rows]
            adj_rows = conn.execute(
                "SELECT payload_json FROM shift_adjudications ORDER BY created_at ASC, adjudication_id ASC"
            ).fetchall()
            adjudications = [json.loads(str(r["payload_json"])) for r in adj_rows]
        return {
            "schema": "copurchase-receipt-audit-v1",
            "receipt_count": len(receipts),
            "event_count": len(events),
            "adjudication_count": len(adjudications),
            "receipts": [r.to_dict() for r in receipts],
            "events": events,
            "adjudications": adjudications,
        }

    def reset_governance_tables(self) -> None:
        """清空治理表（仅用于测试/强制重灌场景数据）。"""
        with self._open_conn() as conn:
            conn.execute("DELETE FROM shift_adjudications;")
            conn.execute("DELETE FROM copurchase_receipt_events;")
            conn.execute("DELETE FROM copurchase_receipts;")


def _require_receipt_id(receipt_id: str) -> str:
    rid = str(receipt_id or "").strip()
    if not rid:
        raise InvalidReceiptEventError("receipt_id is required")
    return rid


def _empty_items_error(event_type: str, receipt_id: str) -> EmptyReceiptItemsError:
    return EmptyReceiptItemsError(
        f"{event_type} for receipt '{receipt_id}' requires at least one SKU item"
    )


def _normalize_check_status(value: str) -> str:
    normalized = str(value or CheckStatus.PENDING.value).strip().upper()
    if normalized not in (CheckStatus.PENDING.value, CheckStatus.VERIFIED.value):
        raise InvalidReceiptEventError(
            f"Unsupported check_status '{value}' (expected PENDING or VERIFIED)"
        )
    return normalized
