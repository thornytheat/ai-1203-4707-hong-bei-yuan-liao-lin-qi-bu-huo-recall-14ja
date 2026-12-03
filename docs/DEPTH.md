# 深度工程与模块架构登记

- 项目名称：`bakery_ingredient_recall`（烘焙原料临期补货召回）
- 业务领域：AI/ML - 搜索与推荐
- 交付形态：纯后端
- 视觉流派：CLI/API
- 架构特征：7 个物理隔离业务子包（严格 DAG，无跨模块循环依赖、无私有文件穿透）+ SQLite WAL 状态与台账持久化 + 原子 JSON 快照

## 功能模块

| 模块编号 | 子包名称 | 职责摘要 | 核心源码 | 对应测试 |
|---|---|---|---|---|
| M1 | `bakery_demand_norm` | 门店缺口单解析、质量/体积单位混用归一、量纲冲突拦截与 Decimal 精确累加 | `src/bakery_ingredient_recall/bakery_demand_norm/dto.py` `src/bakery_ingredient_recall/bakery_demand_norm/unit_normalizer.py` | `tests/test_bakery_demand_norm.py` |
| M2 | `ingredient_bm25` | 烘焙原料词项/别称/工艺标签加权 BM25 检索、空命中安全返回与失衡评测指标 | `src/bakery_ingredient_recall/ingredient_bm25/dto.py` `src/bakery_ingredient_recall/ingredient_bm25/bm25_engine.py` | `tests/test_ingredient_bm25.py` |
| M3 | `recipe_vector_recall` | 配方营养工艺向量召回、抗极值在线 LogSumExp/Softmax 与动态 Padding 批推理一致 | `src/bakery_ingredient_recall/recipe_vector_recall/dto.py` `src/bakery_ingredient_recall/recipe_vector_recall/softmax_ranker.py` | `tests/test_recipe_vector_recall.py` |
| M4 | `basket_cooccur_net` | 主辅料连带共购图谱 1-2 跳召回、推导图拓扑环检测与配置/上游摘要缓存失效 | `src/bakery_ingredient_recall/basket_cooccur_net/dto.py` `src/bakery_ingredient_recall/basket_cooccur_net/cooccur_graph.py` | `tests/test_basket_cooccur_net.py` |
| M5 | `coldchain_ban_gate` | 冷链超温/临期安全底线/黑名单强过滤与版本号乐观锁防陈旧写入覆盖 | `src/bakery_ingredient_recall/coldchain_ban_gate/dto.py` `src/bakery_ingredient_recall/coldchain_ban_gate/lock_guard.py` | `tests/test_coldchain_ban_gate.py` |
| M6 | `shelf_life_fusion` | 三路异构分数 RRF+分位数无尺度融合、IPS 位置去偏与安全窗口 FEFO 排序 | `src/bakery_ingredient_recall/shelf_life_fusion/dto.py` `src/bakery_ingredient_recall/shelf_life_fusion/rrf_calibrator.py` | `tests/test_shelf_life_fusion.py` |
| M7 | `restock_ledger` | 绑定黑名单版本与批次效期摘要的 SQLite WAL 台账持久化与 SHA-256 原子快照 | `src/bakery_ingredient_recall/restock_ledger/dto.py` `src/bakery_ingredient_recall/restock_ledger/wal_journal.py` | `tests/test_restock_ledger.py` |
| M8 | `copurchase_receipt_audit` | 共购小票事件台账（更正/作废/核对）、幂等重试与作废终态粘性、带来源版本的多层证据图核验、当班截单裁定回执（可发/待核对） | `src/bakery_ingredient_recall/copurchase_receipt_audit/dto.py` `src/bakery_ingredient_recall/copurchase_receipt_audit/store.py` `src/bakery_ingredient_recall/copurchase_receipt_audit/evidence_graph.py` `src/bakery_ingredient_recall/copurchase_receipt_audit/adjudicator.py` `src/bakery_ingredient_recall/copurchase_receipt_audit/scenario_loader.py` | `tests/test_copurchase_receipt_governance.py` |

## 深度登记表（TRAP 矩阵）

| TRAP 编号 | 真实业务与算法风险 | 防护实现方案 | 代码位置 | 验证测试 |
|---|---|---|---|---|
| TRAP-10 | 门店高频拆单场景下浮点累加 1000 行产生精度漂移 | 全量采用字符串初始化 `Decimal` 并按 `0.001` 刻度 `ROUND_HALF_UP` 量化汇总 | `src/bakery_ingredient_recall/bakery_demand_norm/unit_normalizer.py` | `tests/test_bakery_demand_norm.py::TestBakeryDemandNorm::test_trap10_thousand_fractional_lines_decimal_precision` |
| TRAP-15 | 缺口单混用 `g`/`kg`、`mL`/`L` 或误把质量与体积相加 | 显式划分质量/体积/计数三类量纲，按精确换算表归一且展示必带单位，跨量纲直接抛 `UNIT_DIMENSION_MISMATCH` | `src/bakery_ingredient_recall/bakery_demand_norm/unit_normalizer.py` | `tests/test_bakery_demand_norm.py::TestBakeryDemandNorm::test_trap15_mixed_mass_and_volume_unit_normalization` |
| TRAP-43 | 零命中查询或全负样本评测桶导致 `NDCG/F1/PR-AUC` 除零崩溃或虚高 | 检索返回显式 `EMPTY_CANDIDATES`/`EMPTY_QUERY`/`EMPTY_INDEX`，评测区分空正样本策略并计算 PR-AUC、宏/微平均 F1 与空集计数 | `src/bakery_ingredient_recall/ingredient_bm25/bm25_engine.py` | `tests/test_ingredient_bm25.py::TestIngredientBm25::test_trap43_all_negative_bucket_metrics_no_zero_division` |
| TRAP-31 | 极值 Logits（`±500` 或 `-800`）直接求指数导致 `Inf`/`NaN` 或 `0/0` 下溢 | 单趟在线维护运行极值与重缩放和实现 `stable_logsumexp` 与 `online_softmax`，并与 50 位 `Decimal` 参考值误差 `<1e-6` | `src/bakery_ingredient_recall/recipe_vector_recall/softmax_ranker.py` | `tests/test_recipe_vector_recall.py::TestRecipeVectorRecall::test_trap31_extreme_logits_logsumexp_and_online_softmax` |
| TRAP-53 | 变长配方特征动态 Padding 拼批时哨兵填充值污染范数与相似度，致 `batch=1` 与 `batch=8` 结果漂移 | 在标准化与余弦计算中全程透传逐样本有效掩码，严格禁止跨样本统计，保障单条与混长拼批误差 `<1e-6` | `src/bakery_ingredient_recall/recipe_vector_recall/softmax_ranker.py` | `tests/test_recipe_vector_recall.py::TestRecipeVectorRecall::test_trap53_batch1_equals_mixed_length_batch8_with_padding` |
| TRAP-54 | 共购推导图出现环路依赖或修改超参/上游篮子后静默复用陈旧缓存 | Kahn 拓扑排序加 DFS 环路径回溯阻断 `COOCCUR_GRAPH_CYCLE`；缓存键绑定 `code_version + config_hash + upstream_digest`，变更即失效并拒收旧缓存 | `src/bakery_ingredient_recall/basket_cooccur_net/cooccur_graph.py` | `tests/test_basket_cooccur_net.py::TestBasketCooccurNet::test_trap54_config_change_invalidates_stale_cache_and_recomputes` |
| TRAP-26 | 多调度终端并发修改冷链禁配黑名单时旧提交覆盖新禁配条目 | 内存门禁与 SQLite `BEGIN IMMEDIATE` 更新均校验 `expected_revision == current_revision`，陈旧版本直接拒收 `CONFLICT_STALE_REVISION` | `src/bakery_ingredient_recall/coldchain_ban_gate/lock_guard.py` | `tests/test_coldchain_ban_gate.py::TestColdChainBanGate::test_trap26_optimistic_lock_rejects_stale_revision_update` |
| TRAP-50 | BM25（`0..30`）、向量（`0..1`）与共购（`0..10`）直接相加导致单路垄断，且首屏曝光偏置压制尾部优质批次 | 采用 RRF 秩融合加经验分位数校准确保乘以常数倍不改排序，叠加 IPS 逆倾向加权纠偏提升尾部高质原料召回 | `src/bakery_ingredient_recall/shelf_life_fusion/rrf_calibrator.py` | `tests/test_shelf_life_fusion.py::TestShelfLifeFusion::test_trap50_channel_scale_invariance_under_1000x_bm25_multiplier` |
| TRAP-61 | 共购小票更正请求超时后客户端原样重试，若按请求次数累加会把同一笔更正重复计入共购支持度 | 事件表对 `idempotency_key` 建部分唯一索引，`BEGIN IMMEDIATE` 事务内先查键；同键同摘要返回 `DUPLICATE_REPLAY` 且不新增事件，证据边来源按 `receipt_id` 去重；同键异载荷拒收 `IDEMPOTENCY_KEY_MISMATCH`；8 线程并发重试仅一次 APPLIED | `src/bakery_ingredient_recall/copurchase_receipt_audit/store.py` | `tests/test_copurchase_receipt_governance.py::TestReceiptStoreStateMachine::test_correction_retry_same_key_applies_once_and_counts_once` `...::test_concurrent_correction_retries_single_apply` |
| TRAP-62 | 作废通知先于原始小票入账（乱序/延迟同步），晚到原始记录若被重新应用会恢复已作废小票的共购关联 | VOID 先入账建立 `VOIDED` 空篮子墓碑且终态粘性；晚到 ORIGINAL/CORRECTION 以 `REJECTED_AFTER_VOID`+`LATE_ORIGINAL_AFTER_VOID` 落事件表但不改状态、不进证据图；被拒晚到记录同样可审计 | `src/bakery_ingredient_recall/copurchase_receipt_audit/store.py` | `tests/test_copurchase_receipt_governance.py::TestCopurchaseReceiptScenario::test_scenario_file_loads_all_nine_receipts_and_reports_traps` `...::test_void_first_then_late_original_is_sticky_and_invisible_to_graph` |
| TRAP-63 | 当班截单前，多层连带推荐的证据链可能横穿作废小票或仅由未核清小票支撑；若整链放行会把依据不足的推荐交给调拨 | 证据图每条边携带来源小票版本/核对状态（作废来源保留为墓碑）；路径逐跳要求至少一张 ACTIVE+VERIFIED 支撑才判 ISSUED，否则 PENDING_VERIFICATION 并列出阻塞小票；存在替代已核清支撑时即使路径含作废小票仍可发出且回执留痕；裁定回执带 `basis_digest`/`list_sha256` 与 `request_key` 幂等 | `src/bakery_ingredient_recall/copurchase_receipt_audit/evidence_graph.py` `src/bakery_ingredient_recall/copurchase_receipt_audit/adjudicator.py` | `tests/test_copurchase_receipt_governance.py::TestCopurchaseReceiptScenario::test_multi_hop_chain_with_voided_receipt_still_issuable_via_other_support` `...::test_shift_adjudication_counts_and_buckets` `...::TestAdjudicatorRules` |

## 模块依赖拓扑（严格 DAG）

- 第 0 层：`bakery_demand_norm`
- 第 1 层：`ingredient_bm25`、`recipe_vector_recall`、`basket_cooccur_net`、`coldchain_ban_gate`、`copurchase_receipt_audit`（仅依赖第 0 层公共导出与标准库；M8 不反向依赖编排层或台账层）
- 第 2 层：`shelf_life_fusion`（依赖第 1 层公共导出）
- 第 3 层：`restock_ledger`（依赖 `coldchain_ban_gate` 与 `shelf_life_fusion` 公共导出；快照可接收编排层注入的 M8 审计段）
- 编排与接口层：`storage.py`、`orchestrator.py`（组合 M8 门店缺口种子解析与当班裁定）、`web_api.py`、`commands.py`
