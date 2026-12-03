"""带小票来源的共购证据图与多层关联核验。

与 ``basket_cooccur_net`` 的静态篮子图谱不同，本图的每条边都携带来源小票
版本与核对状态：

* 仅 ``ACTIVE`` 小票的当前（更正后）篮子参与边权计算；
* ``VOIDED`` 小票最后篮子的来源保留在边的 ``refs`` 中作为墓碑证据，
  用于回执展示“该层关联曾涉及作废小票、已剔除”；
* 路径裁定要求**每一跳**都至少有一张 ``ACTIVE + VERIFIED`` 的小票支撑
  （``CLEAR``）；否则该路径为 ``PENDING``，阻塞小票进入等待核对清单。

一张推荐只要存在任意一条 ``CLEAR`` 路径即判 ``ISSUED``——即使同一条路径上
同时存在待核对或已作废的其他小票（它们只是额外/被剔除的来源，不阻断）。
"""

from __future__ import annotations

from collections import defaultdict
from typing import Sequence

from .dto import (
    AdjudicationConfig,
    EdgeEvidence,
    EvidencePath,
    PathVerdict,
    ReceiptEvidenceRef,
    ReceiptRecord,
    CheckStatus,
    ReceiptStatus,
    canonical_sha256,
)


class ReceiptEvidenceNetwork:
    """从一批小票当前状态构建的来源感知共购图。"""

    def __init__(
        self,
        receipts: Sequence[ReceiptRecord],
        config: AdjudicationConfig | None = None,
    ) -> None:
        self._config = config or AdjudicationConfig()
        self._edges: dict[tuple[str, str], EdgeEvidence] = {}
        self._adjacency: dict[str, list[str]] = defaultdict(list)
        self._build(receipts)

    @property
    def config(self) -> AdjudicationConfig:
        return self._config

    @property
    def nodes(self) -> tuple[str, ...]:
        return tuple(sorted(self._adjacency.keys()))

    @property
    def edges(self) -> dict[tuple[str, str], EdgeEvidence]:
        return dict(self._edges)

    def edge(self, src: str, dst: str) -> EdgeEvidence | None:
        key = (src, dst) if src <= dst else (dst, src)
        return self._edges.get(key)

    def _build(self, receipts: Sequence[ReceiptRecord]) -> None:
        # key=(canonical a,b) -> receipt_id -> ref（同一小票对同一边只贡献一次）
        raw: dict[tuple[str, str], dict[str, ReceiptEvidenceRef]] = defaultdict(dict)
        for receipt in receipts:
            items = list(receipt.items)
            for i in range(len(items)):
                for j in range(i + 1, len(items)):
                    a, b = items[i], items[j]
                    key = (a, b) if a <= b else (b, a)
                    ref = receipt.basis_ref()
                    # 若同一小票因数据异常重复出现，保留最新版本引用
                    raw[key][receipt.receipt_id] = ref

        for key, ref_map in raw.items():
            refs = tuple(sorted(ref_map.values(), key=lambda r: r.receipt_id))
            active_refs = [r for r in refs if r.status == ReceiptStatus.ACTIVE.value]
            if not active_refs:
                # 全部来源均已作废：边不进入活动邻接，但保留在 _edges 中供溯源？
                # 按业务不变量，作废证据不产生可遍历关联，因此不建边。
                continue
            weight = 0.0
            for ref in active_refs:
                if ref.check_status == CheckStatus.VERIFIED.value:
                    weight += self._config.verified_edge_weight
                else:
                    weight += self._config.pending_edge_weight
            edge = EdgeEvidence(
                src=key[0],
                dst=key[1],
                weight=weight,
                active_support_count=len(active_refs),
                refs=refs,
            )
            self._edges[key] = edge
            self._adjacency[key[0]].append(key[1])
            self._adjacency[key[1]].append(key[0])

        for node in self._adjacency:
            self._adjacency[node] = sorted(set(self._adjacency[node]))

    # ------------------------------------------------------------------
    # 路径枚举与核验
    # ------------------------------------------------------------------

    def paths_from_seed(
        self,
        seed: str,
        *,
        max_hops: int | None = None,
        max_paths_per_target: int | None = None,
    ) -> dict[str, list[EvidencePath]]:
        """枚举从种子出发、不超过 max_hops 的简单路径，并按候选 SKU 归集。

        每个候选最多保留 ``max_paths_per_target`` 条最优路径（先短后优）。
        """
        hops_limit = max(1, int(max_hops if max_hops is not None else self._config.max_hops))
        cap = max(1, int(max_paths_per_target or self._config.max_paths_per_candidate))
        collected: dict[str, list[EvidencePath]] = defaultdict(list)

        def walk(current: str, nodes: list[str], edge_weights: list[float]) -> None:
            depth = len(nodes) - 1
            if depth >= hops_limit:
                return
            for nxt in self._adjacency.get(current, ()):  # 活动边才遍历
                if nxt in nodes:
                    continue
                edge = self.edge(current, nxt)
                if edge is None:
                    continue
                new_nodes = nodes + [nxt]
                new_weights = edge_weights + [edge.weight]
                path = self._evaluate_path(tuple(new_nodes), tuple(new_weights))
                if nxt != seed:
                    collected[nxt].append(path)
                if len(new_nodes) - 1 < hops_limit:
                    walk(nxt, new_nodes, new_weights)

        walk(seed, [seed], [])

        result: dict[str, list[EvidencePath]] = {}
        for candidate, paths in collected.items():
            ranked = sorted(
                paths,
                key=lambda p: (
                    0 if p.verdict == PathVerdict.CLEAR.value else 1,
                    p.hops,
                    -p.score,
                    p.nodes,
                ),
            )
            # 去重（同一节点序列理论上唯一，这里防御）
            seen: set[tuple[str, ...]] = set()
            unique: list[EvidencePath] = []
            for path in ranked:
                if path.nodes in seen:
                    continue
                seen.add(path.nodes)
                unique.append(path)
                if len(unique) >= cap:
                    break
            result[candidate] = unique
        return result

    def _evaluate_path(self, nodes: tuple[str, ...], edge_weights: tuple[float, ...]) -> EvidencePath:
        verified: dict[str, ReceiptEvidenceRef] = {}
        pending: dict[str, ReceiptEvidenceRef] = {}
        voided: dict[str, ReceiptEvidenceRef] = {}
        blocking: set[str] = set()
        all_clear = True
        score = 0.0
        decay = self._config.hop_decay

        for hop_index in range(len(nodes) - 1):
            edge = self.edge(nodes[hop_index], nodes[hop_index + 1])
            if edge is None:
                all_clear = False
                continue
            hop_weight = edge_weights[hop_index] if hop_index < len(edge_weights) else edge.weight
            score += hop_weight * (decay ** hop_index)
            edge_has_verified = False
            for ref in edge.refs:
                if ref.status == ReceiptStatus.VOIDED.value:
                    voided[ref.receipt_id] = ref
                elif ref.check_status == CheckStatus.VERIFIED.value:
                    verified[ref.receipt_id] = ref
                    edge_has_verified = True
                else:
                    pending[ref.receipt_id] = ref
            if not edge_has_verified:
                all_clear = False
                for ref in edge.refs:
                    if ref.status == ReceiptStatus.ACTIVE.value and (
                        ref.check_status == CheckStatus.PENDING.value
                    ):
                        blocking.add(ref.receipt_id)

        verdict = PathVerdict.CLEAR.value if all_clear else PathVerdict.PENDING.value
        return EvidencePath(
            nodes=nodes,
            hops=len(nodes) - 1,
            score=round(score, 6),
            verdict=verdict,
            verified_refs=tuple(sorted(verified.values(), key=lambda r: r.receipt_id)),
            pending_refs=tuple(sorted(pending.values(), key=lambda r: r.receipt_id)),
            voided_refs=tuple(sorted(voided.values(), key=lambda r: r.receipt_id)),
            blocking_receipt_ids=tuple(sorted(blocking)),
        )

    def basis_digest(self, receipts: Sequence[ReceiptRecord]) -> str:
        return canonical_sha256(
            [
                {
                    "receipt_id": r.receipt_id,
                    "version": r.version,
                    "status": r.status,
                    "check_status": r.check_status,
                    "content_digest": r.content_digest,
                }
                for r in sorted(receipts, key=lambda r: r.receipt_id)
            ]
        )
