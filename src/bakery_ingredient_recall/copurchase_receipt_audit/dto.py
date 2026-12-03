"""共购小票治理与当班调拨裁定的数据契约（M8）。

业务背景
--------
门店仍从缺口单发起补货；连带推荐的依据是门店共购小票（POS 篮子）。
小票可能发生更正（correction）、作废（void），且事件可能乱序到达、
超时重试。本模块定义：

* 小票当前状态 ``ReceiptRecord`` 与只追加事件流 ``ReceiptEventRecord``；
* 带逐票来源（provenance）的多跳证据路径 ``EvidencePath``；
* 当班截单裁定回执 ``ShiftAdjudicationReceipt``，其中逐条给出
  ``ISSUED``（可交给调拨）与 ``PENDING_VERIFICATION``（仍在等核对）
  的连带推荐及证据链。

纯标准库实现，不依赖任何第三方包。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Mapping, Sequence, Tuple


# ---------------------------------------------------------------------------
# 枚举与错误码
# ---------------------------------------------------------------------------


class ReceiptStatus(str, Enum):
    """小票当前有效状态。"""

    ACTIVE = "ACTIVE"
    VOIDED = "VOIDED"


class CheckStatus(str, Enum):
    """小票依据的核对状态（“核清”与否）。"""

    PENDING = "PENDING"        # 已入账但尚未核对清楚
    VERIFIED = "VERIFIED"      # 已与 POS 流水/更正凭证核对一致


class ReceiptEventType(str, Enum):
    ORIGINAL = "ORIGINAL"      # 原始小票记录入账
    CORRECTION = "CORRECTION"  # 小票更正（产生新版本）
    VOID = "VOID"              # 小票作废（终态）
    VERIFY = "VERIFY"          # 核对通过（绑定当前版本）


class EventOutcome(str, Enum):
    APPLIED = "APPLIED"
    DUPLICATE_REPLAY = "DUPLICATE_REPLAY"
    REJECTED_AFTER_VOID = "REJECTED_AFTER_VOID"
    DUPLICATE_VOID_NOOP = "DUPLICATE_VOID_NOOP"


class DecisionVerdict(str, Enum):
    ISSUED = "ISSUED"                                  # 依据已核清，可当班发出
    PENDING_VERIFICATION = "PENDING_VERIFICATION"      # 依据未核清，暂扣待核对


class PathVerdict(str, Enum):
    CLEAR = "CLEAR"        # 路径上每一跳都有至少一张已核对有效小票支撑
    PENDING = "PENDING"    # 存在仅由待核对小票支撑的跳


# 业务错误码（同时用于错误响应与被拒事件的 reject_code）
ERR_INVALID_RECEIPT_EVENT = "INVALID_RECEIPT_EVENT"
ERR_EMPTY_RECEIPT_ITEMS = "EMPTY_RECEIPT_ITEMS"
ERR_RECEIPT_NOT_FOUND = "RECEIPT_NOT_FOUND"
ERR_IDEMPOTENCY_KEY_MISMATCH = "IDEMPOTENCY_KEY_MISMATCH"
ERR_RECEIPT_ORIGINAL_CONFLICT = "RECEIPT_ORIGINAL_CONFLICT"
ERR_RECEIPT_VOIDED = "RECEIPT_VOIDED"
ERR_LATE_ORIGINAL_AFTER_VOID = "LATE_ORIGINAL_AFTER_VOID"
ERR_CORRECTION_AFTER_VOID = "CORRECTION_AFTER_VOID"
ERR_VOIDED_NOT_VERIFIABLE = "VOIDED_RECEIPT_NOT_VERIFIABLE"
ERR_STALE_RECEIPT_VERSION = "STALE_RECEIPT_VERSION"
ERR_NO_SEED_SKUS = "NO_SEED_SKUS_FOR_ADJUDICATION"
ERR_ADJUDICATION_KEY_CONFLICT = "ADJUDICATION_KEY_CONFLICT"


class ReceiptGovernanceError(ValueError):
    """小票治理领域错误基类，携带稳定错误码与 HTTP 状态建议。"""

    error_code = "RECEIPT_GOVERNANCE_ERROR"
    http_status = 400

    def __init__(self, message: str, *, error_code: str | None = None) -> None:
        super().__init__(message)
        if error_code:
            self.error_code = error_code
        self.message = message

    def to_dict(self) -> dict[str, str]:
        return {"error_code": self.error_code, "message": self.message}


class InvalidReceiptEventError(ReceiptGovernanceError):
    error_code = ERR_INVALID_RECEIPT_EVENT


class EmptyReceiptItemsError(ReceiptGovernanceError):
    error_code = ERR_EMPTY_RECEIPT_ITEMS


class ReceiptNotFoundError(ReceiptGovernanceError):
    error_code = ERR_RECEIPT_NOT_FOUND
    http_status = 404


class IdempotencyKeyConflictError(ReceiptGovernanceError):
    error_code = ERR_IDEMPOTENCY_KEY_MISMATCH
    http_status = 409


class ReceiptStateConflictError(ReceiptGovernanceError):
    """状态机冲突（如对已作废小票再核对、版本不匹配），默认 409。"""

    http_status = 409


# ---------------------------------------------------------------------------
# 摘要工具
# ---------------------------------------------------------------------------


def canonical_sha256(payload: object) -> str:
    """对任意可 JSON 化对象计算规范化 SHA-256（键排序、无空白）。"""
    import hashlib
    import json

    raw = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode(
        "utf-8"
    )
    return hashlib.sha256(raw).hexdigest()


def normalize_sku_list(raw_items: Sequence[object] | None) -> Tuple[str, ...]:
    """把小票行项归一为去重、排序后的 SKU 元组（共购证据只关心篮子集合）。

    接受 ``["ING-A", ...]`` 或 ``[{"sku_id": "ING-A", "qty": "1"}]`` 两种形态。
    """
    if not raw_items:
        return ()
    skus: set[str] = set()
    for item in raw_items:
        if isinstance(item, Mapping):
            sku = str(item.get("sku_id") or item.get("sku") or item.get("sku_code") or "").strip()
        else:
            sku = str(item).strip()
        if sku:
            skus.add(sku)
    return tuple(sorted(skus))


# ---------------------------------------------------------------------------
# 小票状态与事件 DTO
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class ReceiptRecord:
    """一张共购小票的当前有效状态（更正后始终指向最新版本）。"""

    receipt_id: str
    store_id: str
    shift_id: str
    status: str
    check_status: str
    version: int
    items: Tuple[str, ...]
    content_digest: str
    last_event_id: str
    operator: str
    note: str
    void_reason: str
    created_at: str
    updated_at: str

    @classmethod
    def from_row(cls, row: Mapping[str, Any]) -> "ReceiptRecord":
        import json

        return cls(
            receipt_id=str(row["receipt_id"]),
            store_id=str(row["store_id"]),
            shift_id=str(row["shift_id"]),
            status=str(row["status"]),
            check_status=str(row["check_status"]),
            version=int(row["version"]),
            items=tuple(json.loads(str(row["items_json"]))),
            content_digest=str(row["content_digest"]),
            last_event_id=str(row["last_event_id"]),
            operator=str(row["operator"]),
            note=str(row["note"]),
            void_reason=str(row["void_reason"]),
            created_at=str(row["created_at"]),
            updated_at=str(row["updated_at"]),
        )

    def basis_ref(self) -> "ReceiptEvidenceRef":
        return ReceiptEvidenceRef(
            receipt_id=self.receipt_id,
            version=self.version,
            status=self.status,
            check_status=self.check_status,
            content_digest=self.content_digest,
        )

    def to_dict(self) -> dict[str, object]:
        return {
            "receipt_id": self.receipt_id,
            "store_id": self.store_id,
            "shift_id": self.shift_id,
            "status": self.status,
            "check_status": self.check_status,
            "version": self.version,
            "items": list(self.items),
            "content_digest": self.content_digest,
            "last_event_id": self.last_event_id,
            "operator": self.operator,
            "note": self.note,
            "void_reason": self.void_reason,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
        }


@dataclass(frozen=True, slots=True)
class ReceiptEventRecord:
    """只追加的小票事件台账行（含被拒事件，保证乱序陷阱可审计）。"""

    event_id: str
    idempotency_key: str
    receipt_id: str
    event_type: str
    seq: int
    version_after: int
    payload: Mapping[str, object]
    payload_digest: str
    before_digest: str
    after_digest: str
    outcome: str
    reject_code: str
    message: str
    operator: str
    received_at: str

    @classmethod
    def from_row(cls, row: Mapping[str, Any]) -> "ReceiptEventRecord":
        import json

        return cls(
            event_id=str(row["event_id"]),
            idempotency_key=str(row["idempotency_key"]),
            receipt_id=str(row["receipt_id"]),
            event_type=str(row["event_type"]),
            seq=int(row["seq"]),
            version_after=int(row["version_after"]),
            payload=json.loads(str(row["payload_json"])),
            payload_digest=str(row["payload_digest"]),
            before_digest=str(row["before_digest"]),
            after_digest=str(row["after_digest"]),
            outcome=str(row["outcome"]),
            reject_code=str(row["reject_code"]),
            message=str(row["message"]),
            operator=str(row["operator"]),
            received_at=str(row["received_at"]),
        )

    def to_dict(self) -> dict[str, object]:
        return {
            "event_id": self.event_id,
            "idempotency_key": self.idempotency_key,
            "receipt_id": self.receipt_id,
            "event_type": self.event_type,
            "seq": self.seq,
            "version_after": self.version_after,
            "payload": dict(self.payload),
            "payload_digest": self.payload_digest,
            "before_digest": self.before_digest,
            "after_digest": self.after_digest,
            "outcome": self.outcome,
            "reject_code": self.reject_code,
            "message": self.message,
            "operator": self.operator,
            "received_at": self.received_at,
        }


@dataclass(frozen=True, slots=True)
class EventApplyResult:
    """一次事件入账的裁定结果（成功应用 / 幂等重放 / 作废后拒收）。"""

    accepted: bool
    replayed: bool
    outcome: str
    event: ReceiptEventRecord
    receipt: ReceiptRecord | None
    error_code: str = ""

    def to_dict(self) -> dict[str, object]:
        return {
            "accepted": self.accepted,
            "replayed": self.replayed,
            "outcome": self.outcome,
            "error_code": self.error_code,
            "event": self.event.to_dict(),
            "receipt": self.receipt.to_dict() if self.receipt is not None else None,
        }


# ---------------------------------------------------------------------------
# 证据图与裁定 DTO
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class ReceiptEvidenceRef:
    """某条边/路径由哪张小票的哪个版本支撑（审计链的最小节点）。"""

    receipt_id: str
    version: int
    status: str
    check_status: str
    content_digest: str

    def to_dict(self) -> dict[str, object]:
        return {
            "receipt_id": self.receipt_id,
            "version": self.version,
            "status": self.status,
            "check_status": self.check_status,
            "content_digest": self.content_digest,
        }


@dataclass(frozen=True, slots=True)
class EdgeEvidence:
    """两个 SKU 之间共购边的全部来源（含已作废小票的墓碑来源）。"""

    src: str
    dst: str
    weight: float
    active_support_count: int
    refs: Tuple[ReceiptEvidenceRef, ...] = field(default_factory=tuple)

    @property
    def key(self) -> tuple[str, str]:
        return (self.src, self.dst) if self.src <= self.dst else (self.dst, self.src)

    def refs_for(self, status: str | None = None, check_status: str | None = None) -> Tuple[ReceiptEvidenceRef, ...]:
        return tuple(
            ref
            for ref in self.refs
            if (status is None or ref.status == status)
            and (check_status is None or ref.check_status == check_status)
        )

    def to_dict(self) -> dict[str, object]:
        return {
            "src": self.src,
            "dst": self.dst,
            "weight": round(self.weight, 6),
            "active_support_count": self.active_support_count,
            "supporting_receipts": [ref.to_dict() for ref in self.refs],
        }


@dataclass(frozen=True, slots=True)
class EvidencePath:
    """一条从缺口锚点到连带候选的多层关联路径及其核验结论。"""

    nodes: Tuple[str, ...]
    hops: int
    score: float
    verdict: str
    verified_refs: Tuple[ReceiptEvidenceRef, ...]
    pending_refs: Tuple[ReceiptEvidenceRef, ...]
    voided_refs: Tuple[ReceiptEvidenceRef, ...]
    blocking_receipt_ids: Tuple[str, ...]

    @property
    def node_path(self) -> list[str]:
        return list(self.nodes)

    def to_dict(self) -> dict[str, object]:
        return {
            "path": list(self.nodes),
            "hops": self.hops,
            "score": round(self.score, 6),
            "verdict": self.verdict,
            "verified_receipts": [ref.to_dict() for ref in self.verified_refs],
            "pending_receipts": [ref.to_dict() for ref in self.pending_refs],
            "voided_receipts": [ref.to_dict() for ref in self.voided_refs],
            "blocking_receipt_ids": list(self.blocking_receipt_ids),
        }


@dataclass(frozen=True, slots=True)
class LineSeedInput:
    """缺口单某一行用于共购裁定的种子 SKU。"""

    line_no: int
    query_text: str
    seed_skus: Tuple[str, ...]

    @classmethod
    def from_mapping(cls, payload: Mapping[str, object], default_line_no: int = 1) -> "LineSeedInput":
        raw_seeds = payload.get("seed_skus") or payload.get("anchor_skus") or []
        if isinstance(raw_seeds, str):
            seed_tuple = (raw_seeds.strip(),) if raw_seeds.strip() else ()
        elif isinstance(raw_seeds, (list, tuple)):
            seed_tuple = normalize_sku_list(raw_seeds)
        else:
            seed_tuple = ()
        anchor = str(payload.get("anchor_sku", "")).strip()
        if anchor and anchor not in seed_tuple:
            seed_tuple = tuple(sorted(set(seed_tuple) | {anchor}))
        return cls(
            line_no=int(payload.get("line_no", default_line_no)),
            query_text=str(payload.get("query_text", "")),
            seed_skus=seed_tuple,
        )


@dataclass(frozen=True, slots=True)
class AdjudicationConfig:
    """当班裁定参数（可由配置/请求覆盖）。"""

    max_hops: int = 3
    top_k_per_line: int = 12
    max_paths_per_candidate: int = 8
    verified_edge_weight: float = 1.0
    pending_edge_weight: float = 0.5
    hop_decay: float = 0.85

    def to_dict(self) -> dict[str, object]:
        return {
            "max_hops": self.max_hops,
            "top_k_per_line": self.top_k_per_line,
            "max_paths_per_candidate": self.max_paths_per_candidate,
            "verified_edge_weight": self.verified_edge_weight,
            "pending_edge_weight": self.pending_edge_weight,
            "hop_decay": self.hop_decay,
        }


@dataclass(frozen=True, slots=True)
class RecommendationDecision:
    """单条连带推荐的当班裁定（绑定证据链与可追溯摘要）。"""

    line_no: int
    query_text: str
    seed_sku: str
    candidate_sku: str
    rank: int
    verdict: str
    hops: int
    score: float
    path: Tuple[str, ...]
    reason_codes: Tuple[str, ...]
    reason_summary: str
    evidence_path: EvidencePath
    supporting_receipts: Tuple[ReceiptEvidenceRef, ...]
    pending_receipts: Tuple[ReceiptEvidenceRef, ...]
    voided_receipts: Tuple[ReceiptEvidenceRef, ...]
    waiting_receipt_ids: Tuple[str, ...]
    evidence_digest: str
    transfer_no: int | None = None

    def to_dict(self) -> dict[str, object]:
        return {
            "line_no": self.line_no,
            "query_text": self.query_text,
            "seed_sku": self.seed_sku,
            "candidate_sku": self.candidate_sku,
            "rank": self.rank,
            "verdict": self.verdict,
            "status": self.verdict,
            "hops": self.hops,
            "score": round(self.score, 6),
            "path": list(self.path),
            "reason_codes": list(self.reason_codes),
            "reason_summary": self.reason_summary,
            "evidence_path": self.evidence_path.to_dict(),
            "supporting_receipts": [ref.to_dict() for ref in self.supporting_receipts],
            "pending_receipts": [ref.to_dict() for ref in self.pending_receipts],
            "voided_receipts": [ref.to_dict() for ref in self.voided_receipts],
            "waiting_receipt_ids": list(self.waiting_receipt_ids),
            "evidence_digest": self.evidence_digest,
            "transfer_no": self.transfer_no,
        }


@dataclass(frozen=True, slots=True)
class ShiftTransferLine:
    """进入当班调拨清单的一行（仅含已核清依据的推荐）。"""

    transfer_no: int
    line_no: int
    order_id: str
    store_id: str
    shift_id: str
    seed_sku: str
    sku_id: str
    hops: int
    path: Tuple[str, ...]
    supporting_receipts: Tuple[ReceiptEvidenceRef, ...]
    voided_receipts_excluded: Tuple[ReceiptEvidenceRef, ...]
    evidence_digest: str
    issued_at: str

    def to_dict(self) -> dict[str, object]:
        return {
            "transfer_no": self.transfer_no,
            "line_no": self.line_no,
            "order_id": self.order_id,
            "store_id": self.store_id,
            "shift_id": self.shift_id,
            "seed_sku": self.seed_sku,
            "sku_id": self.sku_id,
            "hops": self.hops,
            "path": list(self.path),
            "supporting_receipts": [ref.to_dict() for ref in self.supporting_receipts],
            "voided_receipts_excluded": [ref.to_dict() for ref in self.voided_receipts_excluded],
            "evidence_digest": self.evidence_digest,
            "issued_at": self.issued_at,
        }


@dataclass(frozen=True, slots=True)
class ShiftAdjudicationReceipt:
    """当班截单裁定回执：能发出多少、哪些还在等核对，全部可追溯。"""

    adjudication_id: str
    request_key: str
    order_id: str
    store_id: str
    shift_id: str
    cutoff_at: str
    adjudicated_at: str
    status: str
    config: AdjudicationConfig
    line_count: int
    recommendation_count: int
    issued_count: int
    pending_verification_count: int
    issued_sku_count: int
    pending_sku_count: int
    decisions: Tuple[RecommendationDecision, ...]
    transfer_list: Tuple[ShiftTransferLine, ...]
    pending_items: Tuple[dict[str, object], ...]
    receipt_basis: Tuple[ReceiptEvidenceRef, ...]
    basis_digest: str
    list_sha256: str
    replayed: bool = False

    def pending_sku_ids(self) -> list[str]:
        return sorted({d.candidate_sku for d in self.decisions if d.verdict == DecisionVerdict.PENDING_VERIFICATION.value})

    def issued_sku_ids(self) -> list[str]:
        return sorted({d.candidate_sku for d in self.decisions if d.verdict == DecisionVerdict.ISSUED.value})

    @classmethod
    def from_dict(cls, data: Mapping[str, object], *, replayed: bool = False) -> "ShiftAdjudicationReceipt":
        def refs(raw: object) -> Tuple[ReceiptEvidenceRef, ...]:
            if not isinstance(raw, (list, tuple)):
                return ()
            return tuple(
                ReceiptEvidenceRef(
                    receipt_id=str(item["receipt_id"]),
                    version=int(item["version"]),
                    status=str(item["status"]),
                    check_status=str(item["check_status"]),
                    content_digest=str(item["content_digest"]),
                )
                for item in raw
                if isinstance(item, Mapping)
            )

        def path(raw: Mapping[str, object]) -> EvidencePath:
            return EvidencePath(
                nodes=tuple(str(x) for x in raw.get("path", ())),
                hops=int(raw.get("hops", 0)),
                score=float(raw.get("score", 0.0)),
                verdict=str(raw.get("verdict", PathVerdict.PENDING.value)),
                verified_refs=refs(raw.get("verified_receipts")),
                pending_refs=refs(raw.get("pending_receipts")),
                voided_refs=refs(raw.get("voided_receipts")),
                blocking_receipt_ids=tuple(str(x) for x in raw.get("blocking_receipt_ids", ())),
            )

        decisions: list[RecommendationDecision] = []
        for raw_decision in data.get("decisions", ()):  # type: ignore[arg-type]
            if not isinstance(raw_decision, Mapping):
                continue
            ep_raw = raw_decision.get("evidence_path")
            decisions.append(
                RecommendationDecision(
                    line_no=int(raw_decision.get("line_no", 0)),
                    query_text=str(raw_decision.get("query_text", "")),
                    seed_sku=str(raw_decision.get("seed_sku", "")),
                    candidate_sku=str(raw_decision.get("candidate_sku", "")),
                    rank=int(raw_decision.get("rank", 0)),
                    verdict=str(raw_decision.get("verdict", DecisionVerdict.PENDING_VERIFICATION.value)),
                    hops=int(raw_decision.get("hops", 0)),
                    score=float(raw_decision.get("score", 0.0)),
                    path=tuple(str(x) for x in raw_decision.get("path", ())),
                    reason_codes=tuple(str(x) for x in raw_decision.get("reason_codes", ())),
                    reason_summary=str(raw_decision.get("reason_summary", "")),
                    evidence_path=path(ep_raw) if isinstance(ep_raw, Mapping) else EvidencePath((), 0, 0.0, PathVerdict.PENDING.value, (), (), (), ()),
                    supporting_receipts=refs(raw_decision.get("supporting_receipts")),
                    pending_receipts=refs(raw_decision.get("pending_receipts")),
                    voided_receipts=refs(raw_decision.get("voided_receipts")),
                    waiting_receipt_ids=tuple(str(x) for x in raw_decision.get("waiting_receipt_ids", ())),
                    evidence_digest=str(raw_decision.get("evidence_digest", "")),
                    transfer_no=(
                        int(raw_decision["transfer_no"])
                        if raw_decision.get("transfer_no") is not None
                        else None
                    ),
                )
            )

        transfer_lines: list[ShiftTransferLine] = []
        for raw_line in data.get("transfer_list", ()):  # type: ignore[arg-type]
            if not isinstance(raw_line, Mapping):
                continue
            transfer_lines.append(
                ShiftTransferLine(
                    transfer_no=int(raw_line["transfer_no"]),
                    line_no=int(raw_line["line_no"]),
                    order_id=str(raw_line.get("order_id", "")),
                    store_id=str(raw_line.get("store_id", "")),
                    shift_id=str(raw_line.get("shift_id", "")),
                    seed_sku=str(raw_line.get("seed_sku", "")),
                    sku_id=str(raw_line.get("sku_id", "")),
                    hops=int(raw_line.get("hops", 0)),
                    path=tuple(str(x) for x in raw_line.get("path", ())),
                    supporting_receipts=refs(raw_line.get("supporting_receipts")),
                    voided_receipts_excluded=refs(raw_line.get("voided_receipts_excluded")),
                    evidence_digest=str(raw_line.get("evidence_digest", "")),
                    issued_at=str(raw_line.get("issued_at", "")),
                )
            )

        cfg_raw = data.get("config") if isinstance(data.get("config"), Mapping) else {}
        config = AdjudicationConfig(
            max_hops=int(cfg_raw.get("max_hops", 3)),
            top_k_per_line=int(cfg_raw.get("top_k_per_line", 12)),
            max_paths_per_candidate=int(cfg_raw.get("max_paths_per_candidate", 8)),
            verified_edge_weight=float(cfg_raw.get("verified_edge_weight", 1.0)),
            pending_edge_weight=float(cfg_raw.get("pending_edge_weight", 0.5)),
            hop_decay=float(cfg_raw.get("hop_decay", 0.85)),
        )
        pending_items = tuple(
            dict(item) for item in data.get("pending_items", ()) if isinstance(item, Mapping)  # type: ignore[arg-type]
        )
        return cls(
            adjudication_id=str(data.get("adjudication_id", "")),
            request_key=str(data.get("request_key", "")),
            order_id=str(data.get("order_id", "")),
            store_id=str(data.get("store_id", "")),
            shift_id=str(data.get("shift_id", "")),
            cutoff_at=str(data.get("cutoff_at", "")),
            adjudicated_at=str(data.get("adjudicated_at", "")),
            status=str(data.get("status", "ADJUDICATED")),
            config=config,
            line_count=int(data.get("line_count", 0)),
            recommendation_count=int(data.get("recommendation_total", len(decisions))),
            issued_count=int(data.get("issued_count", 0)),
            pending_verification_count=int(data.get("pending_verification_count", 0)),
            issued_sku_count=int(data.get("issued_sku_count", 0)),
            pending_sku_count=int(data.get("pending_sku_count", 0)),
            decisions=tuple(decisions),
            transfer_list=tuple(transfer_lines),
            pending_items=pending_items,
            receipt_basis=refs(data.get("receipt_basis")),
            basis_digest=str(data.get("basis_digest", "")),
            list_sha256=str(data.get("list_sha256", "")),
            replayed=replayed or bool(data.get("replayed", False)),
        )

    def to_dict(self) -> dict[str, object]:
        return {
            "adjudication_id": self.adjudication_id,
            "request_key": self.request_key,
            "order_id": self.order_id,
            "store_id": self.store_id,
            "shift_id": self.shift_id,
            "cutoff_at": self.cutoff_at,
            "adjudicated_at": self.adjudicated_at,
            "status": self.status,
            "replayed": self.replayed,
            "config": self.config.to_dict(),
            "line_count": self.line_count,
            "recommendation_total": self.recommendation_count,
            "issued_count": self.issued_count,
            "pending_verification_count": self.pending_verification_count,
            "issued_sku_count": self.issued_sku_count,
            "pending_sku_count": self.pending_sku_count,
            "issued_skus": self.issued_sku_ids(),
            "pending_skus": self.pending_sku_ids(),
            "transfer_list": [line.to_dict() for line in self.transfer_list],
            "pending_items": [dict(item) for item in self.pending_items],
            "decisions": [decision.to_dict() for decision in self.decisions],
            "receipt_basis": [ref.to_dict() for ref in self.receipt_basis],
            "basis_digest": self.basis_digest,
            "list_sha256": self.list_sha256,
        }
