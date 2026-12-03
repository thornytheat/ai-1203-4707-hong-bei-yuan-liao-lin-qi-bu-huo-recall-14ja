from __future__ import annotations

import json
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Callable
from urllib.parse import parse_qs, urlparse

from bakery_ingredient_recall.bakery_demand_norm import DemandParseError
from bakery_ingredient_recall.basket_cooccur_net import CooccurError
from bakery_ingredient_recall.coldchain_ban_gate import BanGateError, StaleRevisionError
from bakery_ingredient_recall.copurchase_receipt_audit import ReceiptGovernanceError
from bakery_ingredient_recall.orchestrator import BakeryRecallOrchestrator, ServicePaths
from bakery_ingredient_recall.recipe_vector_recall import VectorRecallError
from bakery_ingredient_recall.restock_ledger import LedgerError


class BakeryApiApplication:
    def __init__(self, orchestrator: BakeryRecallOrchestrator) -> None:
        self.orchestrator = orchestrator
        self._routes: dict[tuple[str, str], Callable[[dict[str, object], dict[str, list[str]]], tuple[int, dict[str, object]]]] = {
            ("GET", "/healthz"): self._handle_healthz,
            ("GET", "/routes"): self._handle_routes,
            ("GET", "/api/v1/state"): self._handle_state,
            ("GET", "/api/v1/dispatches"): self._handle_list_dispatches,
            ("POST", "/api/v1/recall"): self._handle_recall,
            ("POST", "/api/v1/blacklist/update"): self._handle_blacklist_update,
            ("POST", "/api/v1/dirty-check"): self._handle_dirty_check,
            ("POST", "/api/v1/receipts/ingest"): self._handle_receipt_ingest,
            ("POST", "/api/v1/receipts/correct"): self._handle_receipt_correct,
            ("POST", "/api/v1/receipts/void"): self._handle_receipt_void,
            ("POST", "/api/v1/receipts/verify"): self._handle_receipt_verify,
            ("GET", "/api/v1/receipts"): self._handle_list_receipts,
            ("GET", "/api/v1/receipts/trace"): self._handle_receipt_trace,
            ("POST", "/api/v1/shift/adjudicate"): self._handle_shift_adjudicate,
            ("GET", "/api/v1/shift/adjudications"): self._handle_list_adjudications,
            ("GET", "/api/v1/shift/adjudication"): self._handle_get_adjudication,
        }

    def route_catalog(self) -> list[dict[str, str]]:
        return [
            {"method": method, "path": path}
            for method, path in sorted(self._routes.keys(), key=lambda pair: (pair[1], pair[0]))
        ]

    def dispatch(
        self,
        method: str,
        raw_path: str,
        body: dict[str, object] | None = None,
    ) -> tuple[int, dict[str, object]]:
        parsed = urlparse(raw_path)
        query = parse_qs(parsed.query)
        handler = self._routes.get((method.upper(), parsed.path))
        if handler is None:
            return HTTPStatus.NOT_FOUND, {
                "ok": False,
                "error_code": "ROUTE_NOT_FOUND",
                "message": f"Unsupported endpoint {method} {parsed.path}",
            }
        try:
            return handler(body or {}, query)
        except StaleRevisionError as exc:
            return HTTPStatus.CONFLICT, {"ok": False, **exc.to_dict()}
        except ReceiptGovernanceError as exc:
            status = HTTPStatus(int(getattr(exc, "http_status", 400) or 400))
            return status, {"ok": False, **exc.to_dict()}
        except (DemandParseError, CooccurError, BanGateError, VectorRecallError) as exc:
            return HTTPStatus.BAD_REQUEST, {"ok": False, **exc.to_dict()}
        except LedgerError as exc:
            return HTTPStatus.INTERNAL_SERVER_ERROR, {"ok": False, **exc.to_dict()}

    def _handle_healthz(
        self,
        _body: dict[str, object],
        _query: dict[str, list[str]],
    ) -> tuple[int, dict[str, object]]:
        state = self.orchestrator.repo.status_snapshot()
        return HTTPStatus.OK, {
            "ok": True,
            "service": "bakery_ingredient_recall",
            "journal_mode": state["journal_mode"],
            "blacklist_revision": state["blacklist_revision"],
        }

    def _handle_routes(
        self,
        _body: dict[str, object],
        _query: dict[str, list[str]],
    ) -> tuple[int, dict[str, object]]:
        return HTTPStatus.OK, {"ok": True, "routes": self.route_catalog()}

    def _handle_state(
        self,
        _body: dict[str, object],
        _query: dict[str, list[str]],
    ) -> tuple[int, dict[str, object]]:
        return HTTPStatus.OK, {
            "ok": True,
            "state": self.orchestrator.repo.status_snapshot(),
            "ledger": self.orchestrator.ledger.summary().to_dict(),
        }

    def _handle_list_dispatches(
        self,
        _body: dict[str, object],
        query: dict[str, list[str]],
    ) -> tuple[int, dict[str, object]]:
        limit_raw = query.get("limit", ["10"])[0]
        limit = max(1, min(50, int(limit_raw))) if limit_raw.isdigit() else 10
        return HTTPStatus.OK, {
            "ok": True,
            "dispatches": self.orchestrator.ledger.list_dispatches(limit=limit),
        }

    def _handle_recall(
        self,
        body: dict[str, object],
        _query: dict[str, list[str]],
    ) -> tuple[int, dict[str, object]]:
        order_id = str(body.get("order_id", "API-ORDER-01")).strip()
        store_id = str(body.get("store_id", "STORE-API")).strip()
        lines = body.get("lines")
        if not isinstance(lines, list) or not lines:
            return HTTPStatus.BAD_REQUEST, {
                "ok": False,
                "error_code": "MISSING_LINES",
                "message": "Request body must provide a non-empty 'lines' array",
            }
        top_k = int(body.get("top_k", 5))
        result = self.orchestrator.process_shortage_order(
            order_id=order_id,
            store_id=store_id,
            lines=lines,
            top_k=top_k,
        )
        return HTTPStatus.OK, {"ok": True, **result}

    def _handle_blacklist_update(
        self,
        body: dict[str, object],
        _query: dict[str, list[str]],
    ) -> tuple[int, dict[str, object]]:
        if "expected_revision" not in body:
            return HTTPStatus.BAD_REQUEST, {
                "ok": False,
                "error_code": "MISSING_EXPECTED_REVISION",
                "message": "expected_revision is required for optimistic locking",
            }
        updated = self.orchestrator.update_blacklist(
            expected_revision=int(body["expected_revision"]),
            add_entries=body.get("add_entries") if isinstance(body.get("add_entries"), list) else (),
            remove_batch_ids=(
                [str(x) for x in body.get("remove_batch_ids", ())]
                if isinstance(body.get("remove_batch_ids"), list)
                else ()
            ),
            updated_by=str(body.get("updated_by", "api_operator")),
        )
        return HTTPStatus.OK, {"ok": True, "blacklist": updated}

    def _handle_dirty_check(
        self,
        _body: dict[str, object],
        _query: dict[str, list[str]],
    ) -> tuple[int, dict[str, object]]:
        return HTTPStatus.OK, {"ok": True, **self.orchestrator.run_dirty_diagnostics()}

    # ------------------------------------------------------------------
    # M8：共购小票治理与当班截单裁定
    # ------------------------------------------------------------------

    def _handle_receipt_ingest(
        self,
        body: dict[str, object],
        _query: dict[str, list[str]],
    ) -> tuple[int, dict[str, object]]:
        if not str(body.get("receipt_id", "")).strip():
            return HTTPStatus.BAD_REQUEST, {
                "ok": False,
                "error_code": "MISSING_RECEIPT_ID",
                "message": "receipt_id is required",
            }
        result = self.orchestrator.ingest_copurchase_receipt(body)
        return HTTPStatus.OK, result

    def _handle_receipt_correct(
        self,
        body: dict[str, object],
        _query: dict[str, list[str]],
    ) -> tuple[int, dict[str, object]]:
        if not str(body.get("receipt_id", "")).strip():
            return HTTPStatus.BAD_REQUEST, {
                "ok": False,
                "error_code": "MISSING_RECEIPT_ID",
                "message": "receipt_id is required",
            }
        result = self.orchestrator.correct_copurchase_receipt(body)
        return HTTPStatus.OK, result

    def _handle_receipt_void(
        self,
        body: dict[str, object],
        _query: dict[str, list[str]],
    ) -> tuple[int, dict[str, object]]:
        if not str(body.get("receipt_id", "")).strip():
            return HTTPStatus.BAD_REQUEST, {
                "ok": False,
                "error_code": "MISSING_RECEIPT_ID",
                "message": "receipt_id is required",
            }
        result = self.orchestrator.void_copurchase_receipt(body)
        return HTTPStatus.OK, result

    def _handle_receipt_verify(
        self,
        body: dict[str, object],
        _query: dict[str, list[str]],
    ) -> tuple[int, dict[str, object]]:
        if not str(body.get("receipt_id", "")).strip():
            return HTTPStatus.BAD_REQUEST, {
                "ok": False,
                "error_code": "MISSING_RECEIPT_ID",
                "message": "receipt_id is required",
            }
        result = self.orchestrator.verify_copurchase_receipt(body)
        return HTTPStatus.OK, result

    def _handle_list_receipts(
        self,
        _body: dict[str, object],
        query: dict[str, list[str]],
    ) -> tuple[int, dict[str, object]]:
        store_id = query.get("store_id", [""])[0] or None
        shift_id = query.get("shift_id", [""])[0] or None
        include_voided = query.get("include_voided", ["true"])[0].lower() not in ("0", "false", "no")
        return HTTPStatus.OK, self.orchestrator.list_copurchase_receipts(
            store_id=store_id, shift_id=shift_id, include_voided=include_voided
        )

    def _handle_receipt_trace(
        self,
        _body: dict[str, object],
        query: dict[str, list[str]],
    ) -> tuple[int, dict[str, object]]:
        receipt_id = query.get("receipt_id", [""])[0].strip()
        if not receipt_id:
            return HTTPStatus.BAD_REQUEST, {
                "ok": False,
                "error_code": "MISSING_RECEIPT_ID",
                "message": "query parameter receipt_id is required",
            }
        return HTTPStatus.OK, self.orchestrator.get_copurchase_receipt_trace(receipt_id)

    def _handle_shift_adjudicate(
        self,
        body: dict[str, object],
        _query: dict[str, list[str]],
    ) -> tuple[int, dict[str, object]]:
        order_id = str(body.get("order_id", "SHIFT-ORDER-01")).strip()
        store_id = str(body.get("store_id", "STORE-API")).strip()
        shift_id = str(body.get("shift_id", "")).strip()
        if not shift_id:
            return HTTPStatus.BAD_REQUEST, {
                "ok": False,
                "error_code": "MISSING_SHIFT_ID",
                "message": "shift_id is required for shift cutoff adjudication",
            }
        lines = body.get("lines")
        if not isinstance(lines, list) or not lines:
            return HTTPStatus.BAD_REQUEST, {
                "ok": False,
                "error_code": "MISSING_LINES",
                "message": "Request body must provide a non-empty 'lines' array",
            }
        max_hops = body.get("max_hops")
        top_k = body.get("top_k")
        result = self.orchestrator.adjudicate_shift(
            order_id=order_id,
            store_id=store_id,
            shift_id=shift_id,
            lines=lines,
            cutoff_at=body.get("cutoff_at") if isinstance(body.get("cutoff_at"), str) else None,
            max_hops=int(max_hops) if isinstance(max_hops, (int, float)) else None,
            top_k=int(top_k) if isinstance(top_k, (int, float)) else None,
            request_key=str(body.get("idempotency_key") or body.get("request_id") or ""),
            adjudication_id=str(body.get("adjudication_id") or ""),
        )
        return HTTPStatus.OK, result

    def _handle_list_adjudications(
        self,
        _body: dict[str, object],
        query: dict[str, list[str]],
    ) -> tuple[int, dict[str, object]]:
        limit_raw = query.get("limit", ["10"])[0]
        limit = max(1, min(50, int(limit_raw))) if limit_raw.isdigit() else 10
        return HTTPStatus.OK, self.orchestrator.list_shift_adjudications(limit=limit)

    def _handle_get_adjudication(
        self,
        _body: dict[str, object],
        query: dict[str, list[str]],
    ) -> tuple[int, dict[str, object]]:
        adjudication_id = query.get("adjudication_id", [""])[0].strip()
        request_key = query.get("request_key", [""])[0].strip()
        if not adjudication_id and not request_key:
            return HTTPStatus.BAD_REQUEST, {
                "ok": False,
                "error_code": "MISSING_ADJUDICATION_REF",
                "message": "Provide adjudication_id or request_key query parameter",
            }
        result = self.orchestrator.get_shift_adjudication(
            adjudication_id=adjudication_id, request_key=request_key
        )
        return HTTPStatus.OK if result["ok"] else HTTPStatus.NOT_FOUND, result


def build_http_server(
    host: str,
    port: int,
    *,
    paths: ServicePaths | None = None,
) -> ThreadingHTTPServer:
    resolved = paths or ServicePaths.resolve()
    orchestrator = BakeryRecallOrchestrator(resolved)
    orchestrator.bootstrap(force=False)
    app = BakeryApiApplication(orchestrator)

    class _Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def _send_json(self, status_code: int, payload: dict[str, object]) -> None:
            raw = json.dumps(payload, ensure_ascii=False, sort_keys=True).encode("utf-8")
            self.send_response(status_code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def _read_json_body(self) -> dict[str, object]:
            length_hdr = self.headers.get("Content-Length", "0")
            length = int(length_hdr) if length_hdr.isdigit() else 0
            if length <= 0:
                return {}
            raw = self.rfile.read(length)
            parsed = json.loads(raw.decode("utf-8"))
            if not isinstance(parsed, dict):
                raise ValueError("JSON body must be an object")
            return parsed

        def do_GET(self) -> None:
            status_code, payload = app.dispatch("GET", self.path)
            self._send_json(status_code, payload)

        def do_POST(self) -> None:
            try:
                body = self._read_json_body()
            except (UnicodeDecodeError, json.JSONDecodeError, ValueError) as exc:
                self._send_json(
                    HTTPStatus.BAD_REQUEST,
                    {"ok": False, "error_code": "INVALID_JSON_BODY", "message": str(exc)},
                )
                return
            status_code, payload = app.dispatch("POST", self.path, body)
            self._send_json(status_code, payload)

        def log_message(self, format: str, *args: object) -> None:
            return

    server = ThreadingHTTPServer((host, port), _Handler)
    return server
