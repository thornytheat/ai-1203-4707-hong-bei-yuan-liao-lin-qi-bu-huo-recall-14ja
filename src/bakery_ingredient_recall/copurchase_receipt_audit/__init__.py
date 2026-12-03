"""M8 共购小票治理与当班调拨裁定子包。

公开入口：

* :class:`CopurchaseReceiptStore` —— 小票事件台账（幂等入账、作废粘性、审计轨迹）；
* :class:`ReceiptEvidenceNetwork` —— 带来源的多层共购证据图与路径核验；
* :class:`ShiftCutoffAdjudicator` —— 当班截单裁定服务；
* :class:`ShiftAdjudicationReceipt` / :class:`RecommendationDecision` —— 回执契约；
* :func:`load_receipt_scenario_file` —— 样例场景事件流装载。
"""

from .adjudicator import ShiftCutoffAdjudicator
from .dto import (
    AdjudicationConfig,
    CheckStatus,
    DecisionVerdict,
    EdgeEvidence,
    EvidencePath,
    EventApplyResult,
    EventOutcome,
    IdempotencyKeyConflictError,
    InvalidReceiptEventError,
    LineSeedInput,
    PathVerdict,
    ReceiptEventRecord,
    ReceiptEvidenceRef,
    ReceiptGovernanceError,
    ReceiptNotFoundError,
    ReceiptRecord,
    ReceiptStateConflictError,
    ReceiptStatus,
    ReceiptEventType,
    RecommendationDecision,
    ShiftAdjudicationReceipt,
    ShiftTransferLine,
    canonical_sha256,
    normalize_sku_list,
)
from .evidence_graph import ReceiptEvidenceNetwork
from .scenario_loader import load_receipt_scenario_file
from .store import CopurchaseReceiptStore

# 语义化别名，便于上层/测试按业务词汇引用
ReceiptEventStore = CopurchaseReceiptStore
ReceiptEvidenceGraph = ReceiptEvidenceNetwork
ShiftAdjudicator = ShiftCutoffAdjudicator
CopurchaseReceiptGovernance = ShiftCutoffAdjudicator
ReceiptStateConflict = ReceiptStateConflictError

__all__ = [
    "AdjudicationConfig",
    "CheckStatus",
    "CopurchaseReceiptStore",
    "DecisionVerdict",
    "EdgeEvidence",
    "EvidencePath",
    "EventApplyResult",
    "EventOutcome",
    "IdempotencyKeyConflictError",
    "InvalidReceiptEventError",
    "LineSeedInput",
    "PathVerdict",
    "ReceiptEventRecord",
    "ReceiptEvidenceGraph",
    "ReceiptEvidenceNetwork",
    "ReceiptEvidenceRef",
    "ReceiptGovernanceError",
    "ReceiptNotFoundError",
    "ReceiptRecord",
    "ReceiptStateConflict",
    "ReceiptStateConflictError",
    "ReceiptStatus",
    "ReceiptEventType",
    "RecommendationDecision",
    "ShiftAdjudicationReceipt",
    "ShiftAdjudicator",
    "ShiftCutoffAdjudicator",
    "ShiftTransferLine",
    "CopurchaseReceiptGovernance",
    "canonical_sha256",
    "load_receipt_scenario_file",
    "normalize_sku_list",
    "ReceiptEventStore",
]
