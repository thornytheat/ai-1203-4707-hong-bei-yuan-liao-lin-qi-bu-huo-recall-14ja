> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# 烘焙原料临期补货召回引擎（`bakery_ingredient_recall`）

面向烘焙中央工厂补货调度员的纯后端多路召回与冷链禁售联动引擎。输入门店临期烘焙原料缺口单与冷链效期禁配黑名单，输出融合词项 BM25、配方向量、共购网络三路召回且严格剔除禁配批次的补货调拨清单，并在 SQLite WAL 中留存版本绑定台账与原子 JSON 快照。

在既有三路召回之上，新增 **M8 共购小票治理与当班截单裁定**：对共购小票的原始入账、更正、作废、核对做只追加事件台账与幂等控制；更正后的调拨清单绑定小票版本摘要可追溯；作废先入账时晚到原始记录无法恢复共购关联；当班截单时按多层关联路径逐跳核验小票依据，已核清的连带推荐才进入调拨清单，未核清的进入回执 `pending_items` 等待核对。

## 运行环境与依赖

- Python 3.11+ 纯标准库实现，无任何第三方 Python 包依赖。
- 本地状态持久化采用 SQLite WAL 模式，HTTP 接口基于标准库 `ThreadingHTTPServer`，容器默认监听 `8000` 并通过 `compose.yaml` 映射至宿主机 `18326`。

## 模块划分（7 个独立子包）

1. `bakery_demand_norm`：门店缺口单解析、质量/体积单位混用（`g`/`kg`、`mL`/`L`）归一与 `Decimal` 精确累加。
2. `ingredient_bm25`：原料名称、别称、品类与工艺标签加权 BM25 倒排检索，支持空命中安全返回及失衡/空正样本评测指标。
3. `recipe_vector_recall`：配方营养与工艺特征向量召回，采用数值稳定在线 `LogSumExp`/`Softmax` 与动态 Padding 掩码保持单条与拼批推理一致。
4. `basket_cooccur_net`：烘焙主辅料连带共购图谱召回，内建推导 DAG 环检测及基于代码/配置/上游摘要的缓存自动失效机制。
5. `coldchain_ban_gate`：冷链温控超限、临期安全红线与人工黑名单强联动过滤，使用版本号乐观锁拒绝陈旧覆盖。
6. `shelf_life_fusion`：三路异构得分的 RRF + 经验分位数无尺度融合、IPS 位置去偏及安全窗口内 FEFO 临期优先排序。
7. `restock_ledger`：绑定黑名单修订版本、批次效期摘要与融合策略哈希的 SQLite WAL 补货台账及带 SHA-256 封条的原子 JSON 快照。
8. `copurchase_receipt_audit`：共购小票事件台账（原始/更正/作废/核对）、幂等重试与作废终态粘性、带来源版本的多层共购证据图，以及当班截单裁定回执（`ISSUED` 调拨 / `PENDING_VERIFICATION` 待核对）。

## 快速使用（CLI）

```bash
# 1. 初始化 SQLite WAL 状态库
PYTHONPATH=src python3 -m bakery_ingredient_recall --db /tmp/bakery.db seed

# 2. 按样例缺口单执行三路召回、冷链禁配过滤与台账写入
PYTHONPATH=src python3 -m bakery_ingredient_recall --db /tmp/bakery.db recall --order-index 0 --top-k 5

# 3. 执行单条临时查询
PYTHONPATH=src python3 -m bakery_ingredient_recall --db /tmp/bakery.db recall \
  --query "发酵片油 开酥黄油 84%" --quantity 12.5 --unit kg --anchor-sku ING-BUTTER-84A

# 4. 运行脏数据与陷阱自检（单位量纲冲突、1000行Decimal、±500 Softmax、环检测、乐观锁冲突、零命中）
PYTHONPATH=src python3 -m bakery_ingredient_recall --db /tmp/bakery.db dirty-check

# 5. 使用乐观锁更新冷链禁配黑名单（传入错误版本将返回 CONFLICT_STALE_REVISION）
PYTHONPATH=src python3 -m bakery_ingredient_recall --db /tmp/bakery.db ban-update \
  --expected-revision 3 --batch-id LOT-20261203-B01 --sku-id ING-BUTTER-84A \
  --reason MICROBIAL_HOLD --detail "留样待检"

# 6. 导出原子 JSON 快照并校验 SHA-256 封条
PYTHONPATH=src python3 -m bakery_ingredient_recall --db /tmp/bakery.db ledger-export \
  --snapshot-out /tmp/restock_snapshot.json

# 7. 启动 HTTP 服务
PYTHONPATH=src python3 -m bakery_ingredient_recall --db /tmp/bakery.db serve --host 0.0.0.0 --port 8000

# 8. 装载共购小票治理场景（sample_data/copurchase_receipts.json，幂等可重放）
PYTHONPATH=src python3 -m bakery_ingredient_recall --db /tmp/bakery.db receipt-load

# 9. 小票事件生命周期（所有写事件都可用 --idempotency-key 做超时重试去重）
PYTHONPATH=src python3 -m bakery_ingredient_recall --db /tmp/bakery.db receipt-ingest \
  --receipt-id RCP-DEMO-01 --store-id STORE-SH-JINGAN --shift-id 20261203-AM \
  --items ING-BUTTER-84A,ING-FLOUR-T55,ING-YEAST-FRESH \
  --check-status VERIFIED --idempotency-key orig:RCP-DEMO-01
PYTHONPATH=src python3 -m bakery_ingredient_recall --db /tmp/bakery.db receipt-correct \
  --receipt-id RCP-DEMO-01 --correction-id CORR-DEMO-01 \
  --items ING-BUTTER-84A,ING-FLOUR-T55,ING-MILK-WHOLE \
  --idempotency-key corr:RCP-DEMO-01:REQ-TIMEOUT
PYTHONPATH=src python3 -m bakery_ingredient_recall --db /tmp/bakery.db receipt-verify \
  --receipt-id RCP-DEMO-01 --version 2 --verifier zhou_he
PYTHONPATH=src python3 -m bakery_ingredient_recall --db /tmp/bakery.db receipt-trace \
  --receipt-id RCP-SH-AM-002

# 10. 当班截单裁定：门店仍从缺口单（样例订单 0）发起，服务裁定可发出数量
PYTHONPATH=src python3 -m bakery_ingredient_recall --db /tmp/bakery.db shift-adjudicate \
  --order-index 0 --shift-id 20261203-AM --idempotency-key shift-adj-20261203-am
```

`shift-adjudicate` 回执关键字段：

- `recommendation_total` / `issued_count` / `pending_verification_count`：当班裁定的推荐总数、可发出调拨行数、仍在等核对行数；
- `transfer_list`：仅含 `ISSUED` 推荐的调拨清单，每行带 `path`（多层关联路径）、`supporting_receipts`（小票+版本+摘要）、`voided_receipts_excluded` 与 `evidence_digest`；
- `pending_items`：逐条列出待核对推荐、阻塞小票 `waiting_receipt_ids` 与原因码（`PENDING_RECEIPT_UNVERIFIED` / `MULTI_HOP_UNVERIFIED_LAYER`）；
- `receipt_basis` + `basis_digest` + `list_sha256`：裁定绑定的全部小票当前版本摘要与回执封条；相同 `--idempotency-key` 重试返回同一回执（`replayed=true`）。

样例场景 `sample_data/copurchase_receipts.json` 预置了：更正超时同键重试（只入账一次）、作废先入账+晚到原始被拒（`LATE_ORIGINAL_AFTER_VOID`）、3 层关联涉及作废小票 `RCP-SH-AM-008` 但另有 `RCP-SH-AM-004` 支撑（`ING-ALMOND-POW` 仍可发出）、以及仅由待核对小票支撑的 `ING-MATCHA-UJI`/`ING-CREAM-36C`/`ING-BERRY-FD`（共 18 行可发、6 行待核对）。

## HTTP 接口一览

- `GET /healthz`：健康检查与 WAL/黑名单版本号探活。
- `GET /routes`：返回已注册的路由清单。
- `GET /api/v1/state`：查询当前库存批次统计、黑名单修订号与台账摘要。
- `GET /api/v1/dispatches?limit=10`：查询最近补货调度回执。
- `POST /api/v1/recall`：提交门店缺口单并执行多路召回与禁配拦截。
- `POST /api/v1/blacklist/update`：携带 `expected_revision` 乐观锁更新冷链禁配清单（版本冲突返回 HTTP 409）。
- `POST /api/v1/dirty-check`：触发内置边界与异常防护自检（含小票更正幂等、作废粘性两项 M8 自检）。
- `POST /api/v1/receipts/ingest`：入账原始共购小票（支持 `idempotency_key` 重试去重，默认 `check_status=PENDING`）。
- `POST /api/v1/receipts/correct`：更正小票篮子，生成新版本与 before/after 摘要；更正后默认回到 `PENDING` 待重新核对。
- `POST /api/v1/receipts/void`：作废小票（终态；作废先入账时建立墓碑，晚到原始/更正返回 `REJECTED_AFTER_VOID`）。
- `POST /api/v1/receipts/verify`：把指定版本标记为核对通过（携带 `version` 做版本绑定，陈旧版本返回 `STALE_RECEIPT_VERSION` / 409）。
- `GET /api/v1/receipts?store_id=&shift_id=`：查询小票当前状态；`GET /api/v1/receipts/trace?receipt_id=`：查询只追加事件审计轨迹。
- `POST /api/v1/shift/adjudicate`：提交缺口单行（`lines` 同 `/recall` 契约，或仅给 `anchor_sku`/`seed_skus`）与 `shift_id`，返回当班截单裁定回执（可发调拨清单 + 待核对清单 + 证据链 + 封条；`idempotency_key` 重试返回同一回执）。
- `GET /api/v1/shift/adjudications?limit=10` 与 `GET /api/v1/shift/adjudication?adjudication_id=`（或 `request_key=`）：查询历史裁定回执。

## 单元测试与容器部署

```bash
# 本地运行全量单元测试
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v

# 容器构建与启动
docker compose up --build -d
```
