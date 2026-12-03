"""共购小票治理子包的别名模块。

规范实现位于 :mod:`bakery_ingredient_recall.copurchase_receipt_audit`；
本模块再导出其公共 API，方便以 ``receipt_governance`` 业务词汇引用。
"""

from .copurchase_receipt_audit import *  # noqa: F401,F403
from .copurchase_receipt_audit import (  # noqa: F401
    CopurchaseReceiptStore,
    ReceiptEvidenceNetwork,
    ShiftAdjudicationReceipt,
    ShiftCutoffAdjudicator,
    load_receipt_scenario_file,
)

ReceiptGovernanceStore = CopurchaseReceiptStore
ReceiptAdjudicator = ShiftCutoffAdjudicator
