"""共购小票治理与当班调拨裁定的便捷导入别名模块。

实现位于 :mod:`bakery_ingredient_recall.copurchase_receipt_audit`；
本模块仅做再导出，便于按业务词汇直接引用，例如::

    from bakery_ingredient_recall.copurchase_receipts import (
        CopurchaseReceiptStore,
        ShiftCutoffAdjudicator,
        ShiftAdjudicationReceipt,
    )
"""

from .copurchase_receipt_audit import *  # noqa: F401,F403
from .copurchase_receipt_audit import (  # noqa: F401
    AdjudicationConfig,
    CheckStatus,
    CopurchaseReceiptStore,
    DecisionVerdict,
    EventApplyResult,
    EventOutcome,
    IdempotencyKeyConflictError,
    LineSeedInput,
    PathVerdict,
    ReceiptEvidenceNetwork,
    ReceiptEventRecord,
    ReceiptGovernanceError,
    ReceiptRecord,
    ReceiptStatus,
    ReceiptEventType,
    RecommendationDecision,
    ShiftAdjudicationReceipt,
    ShiftCutoffAdjudicator,
    ShiftTransferLine,
    load_receipt_scenario_file,
    normalize_sku_list,
)

# 业务语义别名
ReceiptEventStore = CopurchaseReceiptStore
ReceiptEvidenceGraph = ReceiptEvidenceNetwork
ShiftAdjudicator = ShiftCutoffAdjudicator
