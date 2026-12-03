"""当班截单裁定服务。

输入：门店缺口单的行项（含锚点 SKU）与当班小票台账；
输出：``ShiftAdjudicationReceipt`` —— 逐条连带推荐的裁定、可发出的调拨清单、
仍在等核对的清单，以及绑定小票版本摘要的防伪封条。

裁定规则（与业务叙事一一对应）
----------------------------
* 门店仍从缺口单发起：每行以锚点/召回种子 SKU 为起点遍历多层关联；
* 推荐经过几层关联时，按路径逐跳核验来源小票；
* 路径每一跳都有 ``ACTIVE + VERIFIED`` 小票支撑 → ``ISSUED``，进入调拨清单；
* 存在只由 ``PENDING`` 小票支撑的跳 → ``PENDING_VERIFICATION``，
  不交给调拨，并在回执 ``pending_items`` 中写明等待哪些小票核对；
* 路径上出现已作废小票时，其来源被标记为剔除；若同边/同路径另有
  已核对小票支撑，推荐仍可发出，回执保留作废来源以示有据可查；
* 同一裁定请求携带相同 ``request_key`` 重试时返回首次回执（幂等）。
"""

from __future__ import annotations

import dataclasses
import uuid
from datetime import datetime, timezone
from typing import Callable, Mapping, Sequence

from .dto import (
    AdjudicationConfig,
    DecisionVerdict,
    EventApplyResult,  # noqa: F401  (re-exported for callers)
    LineSeedInput,
    PathVerdict,
    RecommendationDecision,
    ReceiptEvidenceRef,
    ShiftAdjudicationReceipt,
    ShiftTransferLine,
    canonical_sha256,
)
from .evidence_graph import ReceiptEvidenceNetwork
from .store import CopurchaseReceiptStore, utc_now_iso


class ShiftCutoffAdjudicator:
    def __init__(
        self,
        store: CopurchaseReceiptStore,
        config: AdjudicationConfig | None = None,
        *,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self.store = store
        self.config = config or AdjudicationConfig()
        self._clock = clock

    def _now(self) -> str:
        return utc_now_iso(self._clock)

    def adjudicate(
        self,
        *,
        order_id: str,
        store_id: str,
        shift_id: str,
        lines: Sequence[LineSeedInput | Mapping[str, object]],
        cutoff_at: str | None = None,
        max_hops: int | None = None,
        top_k_per_line: int | None = None,
        request_key: str = "",
        adjudication_id: str = "",
        operator: str = "shift_adjudicator",
    ) -> ShiftAdjudicationReceipt:
        order_id = str(order_id).strip()
        store_id = str(store_id).strip()
        shift_id = str(shift_id).strip()
        if not order_id or not store_id or not shift_id:
            raise ValueError("order_id, store_id and shift_id are required")

        config = self._effective_config(max_hops=max_hops, top_k_per_line=top_k_per_line)

        # 幂等重试：相同 request_key 直接回读首次裁定。
        if request_key:
            existing = self.store.find_adjudication(request_key=request_key)
            if existing is not None:
                return ShiftAdjudicationReceipt.from_dict(existing, replayed=True)

        line_inputs = [
            line if isinstance(line, LineSeedInput) else LineSeedInput.from_mapping(line, default_line_no=idx + 1)
            for idx, line in enumerate(lines)
        ]
        if not line_inputs:
            raise ValueError("at least one shortage line is required")

        receipts = self.store.list_receipts(store_id=store_id, shift_id=shift_id, include_voided=True)
        network = ReceiptEvidenceNetwork(receipts, config=config)
        basis_refs = tuple(
            sorted((r.basis_ref() for r in receipts), key=lambda ref: ref.receipt_id)
        )
        basis_digest = network.basis_digest(receipts)

        adjudicated_at = self._now()
        cutoff = cutoff_at or adjudicated_at

        decisions: list[RecommendationDecision] = []
        for line in line_inputs:
            if not line.seed_skus:
                continue
            decisions.extend(self._adjudicate_line(line, network, config, adjudicated_at))

        if not decisions:
            # 所有行都没有可用种子：交由上层补齐锚点；这里给出明确错误。
            from .dto import ReceiptGovernanceError, ERR_NO_SEED_SKUS

            raise ReceiptGovernanceError(
                "No seed SKU resolved for any shortage line; provide anchor_sku/seed_skus",
                error_code=ERR_NO_SEED_SKUS,
            )

        decisions.sort(key=lambda d: (d.line_no, d.rank, d.candidate_sku))
        # 重新按行内排名编号（_adjudicate_line 已编号，这里保持稳定）。
        transfer_lines: list[ShiftTransferLine] = []
        pending_items: list[dict[str, object]] = []
        transfer_no = 0
        for decision in decisions:
            if decision.verdict == DecisionVerdict.ISSUED.value:
                transfer_no += 1
                transfer_lines.append(
                    ShiftTransferLine(
                        transfer_no=transfer_no,
                        line_no=decision.line_no,
                        order_id=order_id,
                        store_id=store_id,
                        shift_id=shift_id,
                        seed_sku=decision.seed_sku,
                        sku_id=decision.candidate_sku,
                        hops=decision.hops,
                        path=decision.path,
                        supporting_receipts=decision.supporting_receipts,
                        voided_receipts_excluded=decision.voided_receipts,
                        evidence_digest=decision.evidence_digest,
                        issued_at=adjudicated_at,
                    )
                )
            else:
                pending_items.append(
                    {
                        "line_no": decision.line_no,
                        "query_text": decision.query_text,
                        "seed_sku": decision.seed_sku,
                        "candidate_sku": decision.candidate_sku,
                        "hops": decision.hops,
                        "path": list(decision.path),
                        "reason_codes": list(decision.reason_codes),
                        "reason_summary": decision.reason_summary,
                        "waiting_receipt_ids": list(decision.waiting_receipt_ids),
                        "pending_receipts": [ref.to_dict() for ref in decision.pending_receipts],
                        "voided_receipts": [ref.to_dict() for ref in decision.voided_receipts],
                        "evidence_digest": decision.evidence_digest,
                    }
                )

        issued_decisions = [d for d in decisions if d.verdict == DecisionVerdict.ISSUED.value]
        pending_decisions = [d for d in decisions if d.verdict == DecisionVerdict.PENDING_VERIFICATION.value]
        issued_skus = sorted({d.candidate_sku for d in issued_decisions})
        pending_skus = sorted({d.candidate_sku for d in pending_decisions})

        receipt = ShiftAdjudicationReceipt(
            adjudication_id=adjudication_id or f"ADJ-{uuid.uuid4().hex[:16].upper()}",
            request_key=request_key,
            order_id=order_id,
            store_id=store_id,
            shift_id=shift_id,
            cutoff_at=cutoff,
            adjudicated_at=adjudicated_at,
            status="ADJUDICATED",
            config=config,
            line_count=len(line_inputs),
            recommendation_count=len(decisions),
            issued_count=len(issued_decisions),
            pending_verification_count=len(pending_decisions),
            issued_sku_count=len(issued_skus),
            pending_sku_count=len(pending_skus),
            decisions=tuple(decisions),
            transfer_list=tuple(transfer_lines),
            pending_items=tuple(pending_items),
            receipt_basis=basis_refs,
            basis_digest=basis_digest,
            list_sha256="",
        )
        seal_payload = {k: v for k, v in receipt.to_dict().items() if k != "list_sha256"}
        sealed = dataclasses.replace(receipt, list_sha256=canonical_sha256(seal_payload))
        return self.store.record_adjudication(sealed)

    # ------------------------------------------------------------------

    def _effective_config(self, *, max_hops: int | None, top_k_per_line: int | None) -> AdjudicationConfig:
        return AdjudicationConfig(
            max_hops=int(max_hops) if max_hops is not None else self.config.max_hops,
            top_k_per_line=int(top_k_per_line) if top_k_per_line is not None else self.config.top_k_per_line,
            max_paths_per_candidate=self.config.max_paths_per_candidate,
            verified_edge_weight=self.config.verified_edge_weight,
            pending_edge_weight=self.config.pending_edge_weight,
            hop_decay=self.config.hop_decay,
        )

    def _adjudicate_line(
        self,
        line: LineSeedInput,
        network: ReceiptEvidenceNetwork,
        config: AdjudicationConfig,
        adjudicated_at: str,
    ) -> list[RecommendationDecision]:
        seed_set = set(line.seed_skus)
        # candidate -> (best EvidencePath, seed_sku)
        best_by_candidate: dict[str, tuple[EvidencePath, str]] = {}
        for seed in line.seed_skus:
            paths_by_candidate = network.paths_from_seed(
                seed,
                max_hops=config.max_hops,
                max_paths_per_target=config.max_paths_per_candidate,
            )
            for candidate, paths in paths_by_candidate.items():
                if candidate in seed_set:
                    continue
                best_path = paths[0]
                incumbent = best_by_candidate.get(candidate)
                if incumbent is None or _path_rank_key(best_path) < _path_rank_key(incumbent[0]):
                    best_by_candidate[candidate] = (best_path, seed)

        ranked = sorted(
            best_by_candidate.items(),
            key=lambda item: (
                0 if item[1][0].verdict == PathVerdict.CLEAR.value else 1,
                item[1][0].hops,
                -item[1][0].score,
                item[0],
            ),
        )[: max(1, config.top_k_per_line)]

        decisions: list[RecommendationDecision] = []
        for rank, (candidate, (path, seed_sku)) in enumerate(ranked, start=1):
            decisions.append(
                self._build_decision(
                    line=line,
                    rank=rank,
                    seed_sku=seed_sku,
                    candidate=candidate,
                    path=path,
                )
            )
        return decisions

    def _build_decision(
        self,
        *,
        line: LineSeedInput,
        rank: int,
        seed_sku: str,
        candidate: str,
        path: EvidencePath,
    ) -> RecommendationDecision:
        evidence_digest = canonical_sha256(
            {
                "line_no": line.line_no,
                "seed_sku": seed_sku,
                "candidate_sku": candidate,
                "path": list(path.nodes),
                "verdict": path.verdict,
                "verified": [ref.to_dict() for ref in path.verified_refs],
                "pending": [ref.to_dict() for ref in path.pending_refs],
                "voided": [ref.to_dict() for ref in path.voided_refs],
                "blocking": list(path.blocking_receipt_ids),
            }
        )

        if path.verdict == PathVerdict.CLEAR.value:
            codes = ["EVIDENCE_VERIFIED"]
            if path.voided_refs:
                codes.append("VOIDED_EVIDENCE_EXCLUDED")
            support_ids = ", ".join(ref.receipt_id for ref in path.verified_refs) or "-"
            summary = (
                f"第 {line.line_no} 行锚点 {seed_sku} 经 {path.hops} 层关联 "
                f"{' -> '.join(path.nodes)}，每跳均有已核清小票支撑（{support_ids}），"
                "依据充分，可随当班调拨发出"
            )
            if path.voided_refs:
                void_ids = ", ".join(ref.receipt_id for ref in path.voided_refs)
                summary += f"；路径涉及作废小票 {void_ids}，其来源已剔除，另有有效小票支撑"
            verdict = DecisionVerdict.ISSUED.value
            waiting: tuple[str, ...] = ()
        else:
            codes = ["PENDING_RECEIPT_UNVERIFIED"]
            if path.hops >= 2:
                codes.append("MULTI_HOP_UNVERIFIED_LAYER")
            waiting = path.blocking_receipt_ids
            waiting_text = ", ".join(waiting) or "未知小票"
            summary = (
                f"第 {line.line_no} 行推荐 {candidate} 经 {path.hops} 层关联 "
                f"{' -> '.join(path.nodes)}，但仍有跳点仅由未核清小票支撑（{waiting_text}），"
                "当班截单前不得交给调拨，转核对队列"
            )
            if path.voided_refs:
                codes.append("VOIDED_RECEIPT_IN_CHAIN")
                void_ids = ", ".join(ref.receipt_id for ref in path.voided_refs)
                summary += f"；链路上另有作废小票 {void_ids} 已不计入有效依据"
            verdict = DecisionVerdict.PENDING_VERIFICATION.value

        return RecommendationDecision(
            line_no=line.line_no,
            query_text=line.query_text,
            seed_sku=seed_sku,
            candidate_sku=candidate,
            rank=rank,
            verdict=verdict,
            hops=path.hops,
            score=path.score,
            path=path.nodes,
            reason_codes=tuple(codes),
            reason_summary=summary,
            evidence_path=path,
            supporting_receipts=path.verified_refs,
            pending_receipts=path.pending_refs,
            voided_receipts=path.voided_refs,
            waiting_receipt_ids=waiting,
            evidence_digest=evidence_digest,
        )


def _path_rank_key(path: EvidencePath) -> tuple[int, int, float, tuple[str, ...]]:
    return (
        0 if path.verdict == PathVerdict.CLEAR.value else 1,
        path.hops,
        -path.score,
        path.nodes,
    )
