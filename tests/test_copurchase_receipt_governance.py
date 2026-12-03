from __future__ import annotations

import json
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from bakery_ingredient_recall.copurchase_receipt_audit import (
    AdjudicationConfig,
    CopurchaseReceiptStore,
    IdempotencyKeyConflictError,
    LineSeedInput,
    ReceiptEvidenceNetwork,
    ShiftCutoffAdjudicator,
)
from bakery_ingredient_recall.copurchase_receipt_audit.dto import (
    DecisionVerdict,
    ERR_LATE_ORIGINAL_AFTER_VOID,
)
from bakery_ingredient_recall.orchestrator import BakeryRecallOrchestrator, ServicePaths
from bakery_ingredient_recall.web_api import build_http_server

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DATA_DIR = PROJECT_ROOT / "sample_data"
CFG_DIR = PROJECT_ROOT / "configs"
SHIFT = "20261203-AM"
STORE = "STORE-SH-JINGAN"


def make_paths(tmpdir: str) -> ServicePaths:
    return ServicePaths(
        db_path=Path(tmpdir) / "receipt_governance.db",
        data_dir=DATA_DIR,
        config_dir=CFG_DIR,
    )


def seed_orchestrator(tmpdir: str) -> BakeryRecallOrchestrator:
    orch = BakeryRecallOrchestrator(make_paths(tmpdir))
    orch.bootstrap(force=True)
    return orch


def sample_order() -> dict:
    orders = json.loads((DATA_DIR / "store_shortage_orders.json").read_text(encoding="utf-8"))
    return orders[0]


class TestCopurchaseReceiptScenario(unittest.TestCase):
    """样例场景完整覆盖叙事中的四类陷阱与当班裁定。"""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmpdir = self._tmp.name
        self.orch = seed_orchestrator(self.tmpdir)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _adjudicate(self, key: str = "test-scenario-key") -> dict:
        order = sample_order()
        result = self.orch.adjudicate_shift(
            order_id=order["order_id"],
            store_id=STORE,
            shift_id=SHIFT,
            lines=order["lines"],
            cutoff_at="2026-12-03T01:30:00Z",
            request_key=key,
        )
        return result["shift_adjudication"]

    def test_scenario_file_loads_all_nine_receipts_and_reports_traps(self) -> None:
        receipts = self.orch.receipt_store.list_receipts(store_id=STORE, shift_id=SHIFT)
        self.assertEqual(len(receipts), 9)

        r001 = self.orch.receipt_store.get_receipt("RCP-SH-AM-001")
        assert r001 is not None
        # 更正后的最新清单：细砂糖被更正为全脂鲜奶，版本 2 且已重新核清
        self.assertEqual(r001.version, 2)
        self.assertEqual(r001.check_status, "VERIFIED")
        self.assertIn("ING-MILK-WHOLE", r001.items)
        self.assertNotIn("ING-SUGAR-FINE", r001.items)

        events = self.orch.receipt_store.list_events("RCP-SH-AM-001")
        corrections = [e for e in events if e.event_type == "CORRECTION"]
        # 重试返回首次事件行：表内只有一条 CORRECTION 行且为 APPLIED
        self.assertEqual(len(corrections), 1)
        self.assertEqual(corrections[0].outcome, "APPLIED")
        self.assertEqual(corrections[0].idempotency_key, "corr:RCP-SH-AM-001:REQ-TIMEOUT-001")
        # 用同一键再次提交更正，服务返回幂等重放且不新增事件
        retry = self.orch.receipt_store.correct_receipt(
            receipt_id="RCP-SH-AM-001",
            items=["ING-BUTTER-84A", "ING-FLOUR-T55", "ING-YEAST-FRESH", "ING-MILK-WHOLE"],
            correction_id="CORR-SH-AM-001",
            idempotency_key="corr:RCP-SH-AM-001:REQ-TIMEOUT-001",
            operator="cashier_wu",
            note="前台更正：末行细砂糖扫码错误，实为全脂鲜牛奶 1L",
        )
        self.assertTrue(retry.replayed)
        self.assertEqual(len([e for e in self.orch.receipt_store.list_events("RCP-SH-AM-001") if e.event_type == "CORRECTION"]), 1)

        # 作废先入账的 002：墓碑 + 晚到原始被拒
        r002 = self.orch.receipt_store.get_receipt("RCP-SH-AM-002")
        assert r002 is not None
        self.assertEqual(r002.status, "VOIDED")
        self.assertEqual(r002.version, 0)
        self.assertEqual(tuple(r002.items), ())
        trace002 = self.orch.get_copurchase_receipt_trace("RCP-SH-AM-002")["trace"]
        outcomes = [(e["event_type"], e["outcome"], e["reject_code"]) for e in trace002["events"]]
        self.assertIn(("VOID", "APPLIED", ""), outcomes)
        self.assertIn(("ORIGINAL", "REJECTED_AFTER_VOID", ERR_LATE_ORIGINAL_AFTER_VOID), outcomes)

    def test_shift_adjudication_counts_and_buckets(self) -> None:
        receipt = self._adjudicate()
        # 4 行缺口 × 锚点展开：24 条连带推荐裁定
        self.assertEqual(receipt["recommendation_total"], 24)
        self.assertEqual(receipt["issued_count"], 18)
        self.assertEqual(receipt["pending_verification_count"], 6)
        self.assertEqual(receipt["issued_sku_count"], 9)
        self.assertEqual(receipt["pending_sku_count"], 3)
        self.assertEqual(
            set(receipt["issued_skus"]),
            {
                "ING-FLOUR-T55",
                "ING-YEAST-FRESH",
                "ING-MILK-WHOLE",
                "ING-BUTTER-84C",
                "ING-ALMOND-POW",
                "ING-CHOCO-70",
                "ING-GELATIN-200",
                "ING-SUGAR-FINE",
                "ING-VANILLA-PASTE",
            },
        )
        self.assertEqual(
            set(receipt["pending_skus"]),
            {"ING-MATCHA-UJI", "ING-CREAM-36C", "ING-BERRY-FD"},
        )
        # 调拨清单只含已核清项，序号连续且每条带证据摘要
        self.assertEqual(len(receipt["transfer_list"]), 18)
        self.assertEqual([line["transfer_no"] for line in receipt["transfer_list"]], list(range(1, 19)))
        for line in receipt["transfer_list"]:
            self.assertTrue(line["evidence_digest"])
            self.assertGreaterEqual(len(line["supporting_receipts"]), 1)
        # 回执里看得出哪些还在等核对
        self.assertEqual(len(receipt["pending_items"]), 6)
        waiting = {(item["line_no"], item["candidate_sku"]): item["waiting_receipt_ids"] for item in receipt["pending_items"]}
        self.assertEqual(waiting[(1, "ING-MATCHA-UJI")], ["RCP-SH-AM-005"])
        self.assertEqual(waiting[(1, "ING-CREAM-36C")], ["RCP-SH-AM-005"])
        self.assertEqual(waiting[(3, "ING-BERRY-FD")], ["RCP-SH-AM-006"])
        for item in receipt["pending_items"]:
            self.assertIn("PENDING_RECEIPT_UNVERIFIED", item["reason_codes"])

    def test_multi_hop_chain_with_voided_receipt_still_issuable_via_other_support(self) -> None:
        receipt = self._adjudicate(key="void-chain-key")
        almond_l1 = next(
            d for d in receipt["decisions"]
            if d["line_no"] == 1 and d["candidate_sku"] == "ING-ALMOND-POW"
        )
        self.assertEqual(almond_l1["verdict"], DecisionVerdict.ISSUED.value)
        self.assertEqual(almond_l1["hops"], 2)
        self.assertEqual(
            almond_l1["path"],
            ["ING-BUTTER-84A", "ING-BUTTER-84C", "ING-ALMOND-POW"],
        )
        # 路径涉及已作废的 RCP-SH-AM-008（C-杏仁粉边的旧来源），但同边另有
        # 已核对的 RCP-SH-AM-004 支撑 → 裁定可发出，作废来源在回执中留痕
        voided_ids = {ref["receipt_id"] for ref in almond_l1["voided_receipts"]}
        self.assertIn("RCP-SH-AM-008", voided_ids)
        support_ids = {ref["receipt_id"] for ref in almond_l1["supporting_receipts"]}
        self.assertEqual(support_ids, {"RCP-SH-AM-003", "RCP-SH-AM-004"})
        self.assertIn("VOIDED_EVIDENCE_EXCLUDED", almond_l1["reason_codes"])
        transfer = next(l for l in receipt["transfer_list"] if l["sku_id"] == "ING-ALMOND-POW" and l["line_no"] == 1)
        self.assertEqual({r["receipt_id"] for r in transfer["voided_receipts_excluded"]}, {"RCP-SH-AM-008"})

        choco_l1 = next(
            d for d in receipt["decisions"]
            if d["line_no"] == 1 and d["candidate_sku"] == "ING-CHOCO-70"
        )
        self.assertEqual(choco_l1["verdict"], DecisionVerdict.ISSUED.value)

    def test_pending_multi_hop_layer_is_held_not_handed_to_transfer(self) -> None:
        receipt = self._adjudicate(key="pending-chain-key")
        matcha = next(
            d for d in receipt["decisions"]
            if d["line_no"] == 1 and d["candidate_sku"] == "ING-MATCHA-UJI"
        )
        self.assertEqual(matcha["verdict"], DecisionVerdict.PENDING_VERIFICATION.value)
        self.assertEqual(matcha["hops"], 2)
        self.assertEqual(matcha["waiting_receipt_ids"], ["RCP-SH-AM-005"])
        # 第一跳（黄油→T55）有已核对小票，第二跳（T55→抹茶）仅待核对小票
        self.assertTrue(any(r["receipt_id"] == "RCP-SH-AM-001" for r in matcha["supporting_receipts"]))
        self.assertNotIn("ING-MATCHA-UJI", {l["sku_id"] for l in receipt["transfer_list"]})

    def test_receipt_basis_binds_corrected_versions_and_seal(self) -> None:
        receipt = self._adjudicate(key="basis-key")
        basis = {ref["receipt_id"]: ref for ref in receipt["receipt_basis"]}
        self.assertEqual(set(basis), {f"RCP-SH-AM-00{i}" for i in range(1, 10)})
        r001 = self.orch.receipt_store.get_receipt("RCP-SH-AM-001")
        assert r001 is not None
        self.assertEqual(basis["RCP-SH-AM-001"]["version"], 2)
        self.assertEqual(basis["RCP-SH-AM-001"]["content_digest"], r001.content_digest)
        self.assertEqual(basis["RCP-SH-AM-002"]["status"], "VOIDED")
        self.assertEqual(len(receipt["basis_digest"]), 64)
        self.assertEqual(len(receipt["list_sha256"]), 64)

    def test_adjudication_request_key_replay_returns_same_receipt(self) -> None:
        first = self._adjudicate(key="idem-adj-key")
        second = self._adjudicate(key="idem-adj-key")
        self.assertEqual(second["adjudication_id"], first["adjudication_id"])
        self.assertTrue(second["replayed"])
        listed = self.orch.list_shift_adjudications(limit=50)["adjudications"]
        same_key = [a for a in listed if a.get("request_key") == "idem-adj-key"]
        self.assertEqual(len(same_key), 1)
        # 不同键产生新裁定
        third = self._adjudicate(key="another-adj-key")
        self.assertNotEqual(third["adjudication_id"], first["adjudication_id"])


class TestReceiptStoreStateMachine(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.store = CopurchaseReceiptStore(Path(self._tmp.name) / "store.db")

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_correction_retry_same_key_applies_once_and_counts_once(self) -> None:
        self.store.ingest_original(
            receipt_id="R1", items=["ING-A", "ING-B"], idempotency_key="k-orig", check_status="VERIFIED"
        )
        kwargs = dict(
            receipt_id="R1",
            items=["ING-A", "ING-C"],
            correction_id="C1",
            idempotency_key="k-corr",
            operator="tester",
        )
        first = self.store.correct_receipt(**kwargs)
        retry = self.store.correct_receipt(**kwargs)
        self.assertTrue(first.accepted and not first.replayed)
        self.assertTrue(retry.replayed and retry.outcome == "DUPLICATE_REPLAY")
        rows = [e for e in self.store.list_events("R1") if e.idempotency_key == "k-corr"]
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0].outcome, "APPLIED")
        receipt = self.store.get_receipt("R1")
        self.assertEqual(receipt.version, 2)
        network = ReceiptEvidenceNetwork([receipt])
        edge = network.edge("ING-A", "ING-C")
        self.assertIsNotNone(edge)
        self.assertEqual(edge.active_support_count, 1)
        self.assertEqual(len(edge.refs), 1)

    def test_same_idempotency_key_different_payload_conflicts(self) -> None:
        self.store.ingest_original(receipt_id="R2", items=["ING-A"], idempotency_key="k2")
        self.store.correct_receipt(receipt_id="R2", items=["ING-A", "B"], idempotency_key="k-conflict")
        with self.assertRaises(IdempotencyKeyConflictError):
            self.store.correct_receipt(receipt_id="R2", items=["ING-A", "C"], idempotency_key="k-conflict")

    def test_void_first_then_late_original_is_sticky_and_invisible_to_graph(self) -> None:
        void_res = self.store.void_receipt(receipt_id="R3", idempotency_key="k-void-first", reason="RETURN")
        self.assertTrue(void_res.accepted)
        self.assertEqual(void_res.receipt.status, "VOIDED")
        late = self.store.ingest_original(
            receipt_id="R3", items=["ING-X", "ING-Y", "ING-Z"], idempotency_key="k-late-orig"
        )
        self.assertFalse(late.accepted)
        self.assertEqual(late.error_code, ERR_LATE_ORIGINAL_AFTER_VOID)
        receipt = self.store.get_receipt("R3")
        self.assertEqual(receipt.status, "VOIDED")
        self.assertEqual(tuple(receipt.items), ())
        network = ReceiptEvidenceNetwork(self.store.list_receipts(include_voided=True))
        self.assertIsNone(network.edge("ING-X", "ING-Y"))
        trace_codes = [e.reject_code for e in self.store.list_events("R3")]
        self.assertIn(ERR_LATE_ORIGINAL_AFTER_VOID, trace_codes)
        # 作废重试幂等（载荷与首次一致）
        void_retry = self.store.void_receipt(
            receipt_id="R3", idempotency_key="k-void-first", reason="RETURN"
        )
        self.assertTrue(void_retry.replayed)

    def test_void_after_active_keeps_tombstone_provenance_but_removes_active_edge(self) -> None:
        self.store.ingest_original(
            receipt_id="R4", items=["ING-P", "ING-Q"], idempotency_key="k4-o", check_status="VERIFIED"
        )
        self.store.void_receipt(receipt_id="R4", idempotency_key="k4-v")
        receipts = self.store.list_receipts(include_voided=True)
        network = ReceiptEvidenceNetwork(receipts)
        # 唯一来源已作废 → 活动图中无边
        self.assertIsNone(network.edge("ING-P", "ING-Q"))

        # 同边另有有效小票支撑时，边保留且携带作废墓碑来源
        self.store.ingest_original(
            receipt_id="R5", items=["ING-P", "ING-Q"], idempotency_key="k5-o", check_status="VERIFIED"
        )
        network2 = ReceiptEvidenceNetwork(self.store.list_receipts(include_voided=True))
        edge = network2.edge("ING-P", "ING-Q")
        self.assertIsNotNone(edge)
        self.assertEqual(edge.active_support_count, 1)
        statuses = {(r.receipt_id, r.status) for r in edge.refs}
        self.assertIn(("R4", "VOIDED"), statuses)
        self.assertIn(("R5", "ACTIVE"), statuses)

    def test_verify_binds_version_and_rejects_stale_or_voided(self) -> None:
        self.store.ingest_original(receipt_id="R6", items=["ING-A"], idempotency_key="k6")
        with self.assertRaises(Exception) as ctx:
            self.store.verify_receipt(receipt_id="R6", version=99)
        self.assertEqual(ctx.exception.error_code, "STALE_RECEIPT_VERSION")
        ok = self.store.verify_receipt(receipt_id="R6", version=1, verifier="zhou")
        self.assertTrue(ok.accepted)
        self.assertEqual(self.store.get_receipt("R6").check_status, "VERIFIED")
        self.store.void_receipt(receipt_id="R6", idempotency_key="k6-void")
        with self.assertRaises(Exception) as ctx2:
            self.store.verify_receipt(receipt_id="R6")
        self.assertEqual(ctx2.exception.error_code, "VOIDED_RECEIPT_NOT_VERIFIABLE")

    def test_concurrent_correction_retries_single_apply(self) -> None:
        self.store.ingest_original(
            receipt_id="R7", items=["ING-A", "ING-B"], idempotency_key="k7-orig", check_status="VERIFIED"
        )
        barrier = threading.Barrier(8)

        def retry(_: int) -> object:
            barrier.wait()
            return self.store.correct_receipt(
                receipt_id="R7",
                items=["ING-A", "ING-C"],
                correction_id="C7",
                idempotency_key="k7-corr-concurrent",
            )

        with ThreadPoolExecutor(max_workers=8) as pool:
            results = list(pool.map(retry, range(8)))
        self.assertTrue(all(r.accepted for r in results))
        applied = [
            e for e in self.store.list_events("R7")
            if e.idempotency_key == "k7-corr-concurrent" and e.outcome == "APPLIED"
        ]
        self.assertEqual(len(applied), 1)
        self.assertEqual(self.store.get_receipt("R7").version, 2)


class TestAdjudicatorRules(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.store = CopurchaseReceiptStore(Path(self._tmp.name) / "adj.db")
        self.adjudicator = ShiftCutoffAdjudicator(self.store, AdjudicationConfig(max_hops=3))

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _ruling(self, lines, key="k"):
        return self.adjudicator.adjudicate(
            order_id="O", store_id="S", shift_id="SH", lines=lines, request_key=key
        )

    def _ingest(self, **kwargs):
        kwargs.setdefault("store_id", "S")
        kwargs.setdefault("shift_id", "SH")
        return self.store.ingest_original(**kwargs)

    def test_all_verified_layered_chain_is_issued(self) -> None:
        self._ingest(receipt_id="V1", items=["SEED", "MID"], idempotency_key="v1", check_status="VERIFIED")
        self._ingest(receipt_id="V2", items=["MID", "DEEP"], idempotency_key="v2", check_status="VERIFIED")
        receipt = self._ruling([LineSeedInput(1, "q", ("SEED",))])
        self.assertEqual(receipt.issued_count, 2)
        deep = next(d for d in receipt.decisions if d.candidate_sku == "DEEP")
        self.assertEqual(deep.verdict, DecisionVerdict.ISSUED.value)
        self.assertEqual(deep.hops, 2)

    def test_pending_only_basis_holds_recommendation(self) -> None:
        self._ingest(receipt_id="P1", items=["SEED", "WAIT"], idempotency_key="p1", check_status="PENDING")
        receipt = self._ruling([LineSeedInput(1, "q", ("SEED",))])
        self.assertEqual(receipt.issued_count, 0)
        self.assertEqual(receipt.pending_verification_count, 1)
        decision = receipt.decisions[0]
        self.assertEqual(decision.candidate_sku, "WAIT")
        self.assertEqual(decision.waiting_receipt_ids, ("P1",))
        self.assertEqual(len(receipt.transfer_list), 0)
        self.assertEqual(receipt.pending_items[0]["waiting_receipt_ids"], ["P1"])

    def test_voided_source_with_verified_alternative_still_issues(self) -> None:
        self._ingest(receipt_id="D1", items=["SEED", "MID", "TARGET"], idempotency_key="d1", check_status="VERIFIED")
        self.store.void_receipt(receipt_id="D1", idempotency_key="d1-void")
        self._ingest(receipt_id="D2", items=["SEED", "MID"], idempotency_key="d2", check_status="VERIFIED")
        self._ingest(receipt_id="D3", items=["MID", "TARGET"], idempotency_key="d3", check_status="VERIFIED")
        receipt = self._ruling([LineSeedInput(1, "q", ("SEED",))])
        target = next(d for d in receipt.decisions if d.candidate_sku == "TARGET")
        self.assertEqual(target.verdict, DecisionVerdict.ISSUED.value)
        voided = {r.receipt_id for r in target.voided_receipts}
        self.assertIn("D1", voided)
        support = {r.receipt_id for r in target.supporting_receipts}
        self.assertIn("D3", support)

    def test_no_seed_raises(self) -> None:
        from bakery_ingredient_recall.copurchase_receipt_audit.dto import ReceiptGovernanceError

        with self.assertRaises(ReceiptGovernanceError) as ctx:
            self._ruling([LineSeedInput(1, "q", ())], key="no-seed")
        self.assertEqual(ctx.exception.error_code, "NO_SEED_SKUS_FOR_ADJUDICATION")


class TestHttpAndCliSurface(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmpdir = self._tmp.name
        self.orch = seed_orchestrator(self.tmpdir)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_http_dispatch_new_endpoints_and_error_mapping(self) -> None:
        from bakery_ingredient_recall.web_api import BakeryApiApplication

        app = BakeryApiApplication(self.orch)

        def call(method: str, path: str, body: dict | None = None):
            return app.dispatch(method, path, body or {})

        code, payload = call(
            "POST",
            "/api/v1/receipts/ingest",
            {"receipt_id": "T-HTTP-1", "shift_id": "SHX", "store_id": "STX",
             "items": ["ING-CREAM-35A", "ING-GELATIN-200"], "check_status": "VERIFIED",
             "idempotency_key": "t-http-o"},
        )
        self.assertEqual(code, 200)
        self.assertTrue(payload["ok"])

        code, payload = call(
            "POST",
            "/api/v1/receipts/correct",
            {"receipt_id": "T-HTTP-1", "items": ["ING-CREAM-35A", "ING-BERRY-FD"],
             "idempotency_key": "t-http-c"},
        )
        self.assertEqual(code, 200)
        self.assertEqual(payload["event_result"]["receipt"]["version"], 2)

        # 同键不同载荷 → 409
        code, payload = call(
            "POST",
            "/api/v1/receipts/correct",
            {"receipt_id": "T-HTTP-1", "items": ["ING-CREAM-35A", "ING-MATCHA-UJI"],
             "idempotency_key": "t-http-c"},
        )
        self.assertEqual(code, 409)
        self.assertEqual(payload["error_code"], "IDEMPOTENCY_KEY_MISMATCH")

        # 缺 shift → 400
        code, payload = call("POST", "/api/v1/shift/adjudicate", {"lines": [{"anchor_sku": "X"}]})
        self.assertEqual(code, 400)
        self.assertEqual(payload["error_code"], "MISSING_SHIFT_ID")

        # 对样例当班裁定
        order = sample_order()
        code, payload = call(
            "POST",
            "/api/v1/shift/adjudicate",
            {"order_id": order["order_id"], "store_id": STORE, "shift_id": SHIFT,
             "idempotency_key": "http-dispatch-key", "lines": order["lines"]},
        )
        self.assertEqual(code, 200)
        adj = payload["shift_adjudication"]
        self.assertEqual(adj["issued_count"], 18)
        self.assertEqual(adj["pending_verification_count"], 6)

        code, payload = call("GET", f"/api/v1/receipts/trace?receipt_id=RCP-SH-AM-002")
        self.assertEqual(code, 200)
        self.assertEqual(payload["trace"]["receipt"]["status"], "VOIDED")

    def test_http_server_socket_adjudicate_roundtrip(self) -> None:
        server = build_http_server("127.0.0.1", 0, paths=make_paths(self.tmpdir + "_srv"))
        # build_http_server 会自建 orchestrator 并 bootstrap；使用独立目录避免锁竞争
        port = server.server_address[1]
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            order = sample_order()
            body = json.dumps(
                {
                    "order_id": order["order_id"],
                    "store_id": STORE,
                    "shift_id": SHIFT,
                    "idempotency_key": "socket-adj-key",
                    "lines": order["lines"],
                }
            ).encode("utf-8")
            req = urllib.request.Request(
                f"http://127.0.0.1:{port}/api/v1/shift/adjudicate",
                data=body,
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urllib.request.urlopen(req, timeout=10) as resp:
                out = json.loads(resp.read().decode("utf-8"))
            self.assertTrue(out["ok"])
            adj = out["shift_adjudication"]
            self.assertEqual(adj["recommendation_total"], 24)
            self.assertEqual(adj["issued_count"], 18)
            self.assertEqual(adj["pending_verification_count"], 6)

            # 路由清单包含新端点
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/routes", timeout=5) as resp:
                routes = json.loads(resp.read().decode("utf-8"))["routes"]
            paths = {r["path"] for r in routes}
            self.assertIn("/api/v1/receipts/correct", paths)
            self.assertIn("/api/v1/shift/adjudicate", paths)
        finally:
            server.shutdown()
            server.server_close()

    def test_cli_receipt_lifecycle_and_shift_adjudicate(self) -> None:
        import io
        from contextlib import redirect_stdout

        from bakery_ingredient_recall.commands import main as cli_main

        db_path = str(Path(self.tmpdir) / "cli_governance.db")
        common = ["--db", db_path, "--data-dir", str(DATA_DIR), "--config-dir", str(CFG_DIR)]

        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = cli_main(common + ["seed"])
        self.assertEqual(rc, 0)
        seed_out = json.loads(buf.getvalue())
        self.assertEqual(seed_out["state"]["copurchase_receipt_seed"]["receipts_final"], 9)

        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = cli_main(
                common
                + ["shift-adjudicate", "--order-index", "0", "--shift-id", SHIFT,
                   "--idempotency-key", "cli-adj-key"]
            )
        self.assertEqual(rc, 0)
        adj = json.loads(buf.getvalue())["shift_adjudication"]
        self.assertEqual(adj["issued_count"], 18)
        self.assertEqual(adj["pending_verification_count"], 6)

        # 作废先入账后晚到原始：CLI 以退出码 6 表达“事件被拒”，JSON 带错误码
        buf = io.StringIO()
        with redirect_stdout(io.StringIO()):
            rc_void = cli_main(
                common + ["receipt-void", "--receipt-id", "CLI-VOID-X", "--shift-id", "SX",
                          "--store-id", "STX", "--idempotency-key", "cli-void-x"]
            )
        self.assertEqual(rc_void, 0)
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc_late = cli_main(
                common + ["receipt-ingest", "--receipt-id", "CLI-VOID-X",
                          "--items", "ING-CHEESE-CR,ING-VANILLA-PASTE",
                          "--idempotency-key", "cli-late-x"]
            )
        self.assertEqual(rc_late, 6)
        late_out = json.loads(buf.getvalue())
        self.assertEqual(late_out["event_result"]["error_code"], ERR_LATE_ORIGINAL_AFTER_VOID)


class TestSnapshotAndDirtyCheckIntegration(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.orch = seed_orchestrator(self._tmp.name)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_snapshot_contains_receipt_audit_and_seal_verifies(self) -> None:
        from bakery_ingredient_recall.restock_ledger import verify_snapshot_file

        order = sample_order()
        self.orch.adjudicate_shift(
            order_id=order["order_id"], store_id=STORE, shift_id=SHIFT,
            lines=order["lines"], request_key="snap-adj-key",
        )
        snap_path = Path(self._tmp.name) / "audit_snapshot.json"
        report = self.orch.export_snapshot(snap_path)
        self.assertTrue(report["verified"])
        self.assertEqual(report["verify_reason"], "VERIFIED")
        self.assertEqual(report["copurchase_receipts"], 9)
        self.assertGreaterEqual(report["shift_adjudications"], 1)
        ok, reason = verify_snapshot_file(snap_path)
        self.assertTrue(ok, reason)
        envelope = json.loads(snap_path.read_text(encoding="utf-8"))
        audit = envelope["body"]["copurchase_receipt_audit"]
        self.assertEqual(audit["schema"], "copurchase-receipt-audit-v1")
        self.assertTrue(any(e["reject_code"] == ERR_LATE_ORIGINAL_AFTER_VOID for e in audit["events"]))

    def test_dirty_check_includes_receipt_traps_and_all_pass(self) -> None:
        report = self.orch.run_dirty_diagnostics()
        self.assertTrue(report["all_passed"], msg=json.dumps(report["checks"], ensure_ascii=False))
        self.assertTrue(report["checks"]["receipt_correction_retry_idempotent"]["passed"])
        self.assertTrue(report["checks"]["void_first_blocks_late_original"]["passed"])

    def test_dirty_check_repeatable_on_same_database(self) -> None:
        first = self.orch.run_dirty_diagnostics()
        second = self.orch.run_dirty_diagnostics()
        self.assertTrue(first["all_passed"])
        self.assertTrue(second["all_passed"])


if __name__ == "__main__":
    unittest.main()
