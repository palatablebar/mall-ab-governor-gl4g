"""纯标准库 ThreadingHTTPServer HTTP 诊断与分流治理服务。"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Sequence
from urllib.parse import urlparse

from mall_ab_governor.cli import GovernorRuntime, default_config_path, default_project_root
from mall_ab_governor.gmv_guardrail_watch.contracts import (
    CrossLayerMetricEvent,
    GuardrailMetricEvent,
)
from mall_ab_governor.ortho_layer_matrix.contracts import (
    CrossLayerContaminationError,
    WindowOverlapConflictError,
)
from mall_ab_governor.shopper_hash_router.contracts import ShopperIdentity
from mall_ab_governor.traffic_epoch_store.contracts import (
    EpochBucketRule,
    StaleEpochConflictError,
)

ROUTE_CATALOG: tuple[dict[str, str], ...] = (
    {"method": "GET", "path": "/healthz", "summary": "服务健康检查与 SQLite WAL 状态"},
    {"method": "GET", "path": "/routes", "summary": "列出全部 HTTP 接口契约"},
    {"method": "GET", "path": "/api/epochs", "summary": "查询全部正交层当前 WAL 版本与缓存统计"},
    {"method": "GET", "path": "/api/audit/orthogonality", "summary": "执行正交层盐值与时间窗互斥核验"},
    {"method": "GET", "path": "/api/ledger/summary", "summary": "查询裁决台账守恒核验、凭证、诊断单与统计"},
    {"method": "POST", "path": "/api/assign", "summary": "执行会员/设备跨层正交确定性分流并落账"},
    {"method": "POST", "path": "/api/epochs/advance", "summary": "带乐观锁版本号推进实验层分桶配置"},
    {"method": "POST", "path": "/api/srm/check", "summary": "执行 SRM 卡方偏斜检验与 Welford 方差归约"},
    {"method": "POST", "path": "/api/guardrail/check", "summary": "执行客单价/加购率护栏检验与防未来穿越截断"},
    {"method": "POST", "path": "/api/guardrail/joint", "summary": "执行跨层联合护栏诊断，定位策略叠加交互下跌组合"},
    {"method": "POST", "path": "/api/rollback/evaluate", "summary": "综合 SRM/护栏/联合诊断自动触发熔断回切（连续窗口防抖）并签发凭证"},
    {"method": "POST", "path": "/api/rollback/manual", "summary": "手动触发实验层原子回切基线并签发凭证"},
    {"method": "POST", "path": "/api/rollback/recover", "summary": "回切后受控放量恢复：阶梯推进，禁止一次性切回原权重"},
    {"method": "POST", "path": "/api/ledger/export", "summary": "原子导出 JSON 审计台账报告"},
)


class MallAbHttpServer(ThreadingHTTPServer):
    """挂载 GovernorRuntime 的多线程标准库 HTTP 服务器。"""

    allow_reuse_address = True

    def __init__(self, server_address: tuple[str, int], runtime: GovernorRuntime) -> None:
        self.runtime = runtime
        super().__init__(server_address, MallAbRequestHandler)


class MallAbRequestHandler(BaseHTTPRequestHandler):
    """处理 JSON API 请求并映射业务异常为标准 HTTP 状态码。"""

    server: MallAbHttpServer

    def log_message(self, format: str, *args: Any) -> None:
        return None

    def _send_json(self, status: int, payload: dict[str, Any]) -> None:
        body = json.dumps(payload, ensure_ascii=False, sort_keys=True).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _read_json_body(self) -> dict[str, Any]:
        length = int(self.headers.get("Content-Length", "0"))
        if length <= 0:
            return {}
        raw = self.rfile.read(length)
        parsed = json.loads(raw.decode("utf-8"))
        if not isinstance(parsed, dict):
            raise ValueError("JSON request body must be an object")
        return parsed

    def do_GET(self) -> None:
        parsed = urlparse(self.path)
        route = parsed.path
        rt = self.server.runtime
        try:
            if route == "/healthz":
                epochs = rt.epoch_store.list_active_epochs()
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "status": "ok",
                        "service": "mall-ab-governor",
                        "journal_mode": rt.database.journal_mode(),
                        "active_layers": len(epochs),
                    },
                )
            elif route == "/routes":
                self._send_json(HTTPStatus.OK, {"routes": list(ROUTE_CATALOG)})
            elif route == "/api/epochs":
                epochs = rt.epoch_store.list_active_epochs()
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "epochs": [ep.to_dict() for ep in epochs],
                        "cache_stats": rt.epoch_store.cache_stats(),
                        "snapshot_digest": rt.epoch_store.compute_cluster_snapshot_digest(),
                    },
                )
            elif route == "/api/audit/orthogonality":
                audit = rt.ortho_matrix.audit_orthogonality()
                self._send_json(HTTPStatus.OK, audit.to_dict())
            elif route == "/api/ledger/summary":
                epochs = rt.epoch_store.list_active_epochs()
                conservation = rt.verdict_db.verify_traffic_conservation(epochs)
                vouchers = rt.verdict_db.list_vouchers()
                verdicts = rt.verdict_db.list_verdicts(limit=20)
                tickets = rt.verdict_db.list_diagnostic_tickets(limit=20)
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "table_counts": rt.database.table_counts(),
                        "conservation": conservation.to_dict(),
                        "vouchers": [v.to_dict() for v in vouchers],
                        "diagnostic_tickets": [t.to_dict() for t in tickets],
                        "recent_verdicts": [v.to_dict() for v in verdicts],
                    },
                )
            else:
                self._send_json(HTTPStatus.NOT_FOUND, {"error": f"route not found: {route}"})
        except Exception as exc:
            self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"error": str(exc)})

    def do_POST(self) -> None:
        parsed = urlparse(self.path)
        route = parsed.path
        rt = self.server.runtime
        try:
            body = self._read_json_body()
            if route == "/api/assign":
                identity = ShopperIdentity.from_dict(body)
                verdict = rt.ortho_matrix.assign_request(identity)
                rt.verdict_db.record_verdict(verdict, recorded_at=identity.request_ts)
                self._send_json(HTTPStatus.OK, verdict.to_dict())
            elif route == "/api/epochs/advance":
                layer_id = str(body["layer_id"])
                expected_version = int(body["expected_version"])
                rules = [EpochBucketRule.from_dict(item) for item in body["buckets"]]
                actor = str(body.get("actor", "api_operator"))
                reason = str(body.get("reason", "api_epoch_update"))
                status = str(body.get("status", "ACTIVE"))
                updated, inv = rt.epoch_store.advance_layer_epoch(
                    layer_id=layer_id,
                    expected_version=expected_version,
                    new_buckets=rules,
                    actor=actor,
                    reason=reason,
                    status=status,
                    new_salt=body.get("layer_salt"),
                )
                self._send_json(
                    HTTPStatus.OK,
                    {"epoch": updated.to_dict(), "invalidation": inv.to_dict()},
                )
            elif route == "/api/srm/check":
                layer_id = str(body["layer_id"])
                counts = body["observed_counts"]
                latencies = body.get("bucket_latencies")
                alpha = body.get("alpha")
                epoch = rt.epoch_store.get_active_epoch(layer_id)
                report = rt.srm_detector.evaluate_layer(
                    epoch=epoch,
                    observed_counts=counts,
                    bucket_latencies=latencies,
                    alpha=float(alpha) if alpha is not None else None,
                )
                rt.verdict_db.record_srm_inspection(report, recorded_at=int(time.time()))
                self._send_json(HTTPStatus.OK, report.to_dict())
            elif route == "/api/guardrail/check":
                layer_id = str(body["layer_id"])
                cutoff_ts = int(body["decision_cutoff_ts"])
                events = [GuardrailMetricEvent.from_dict(item) for item in body.get("events", [])]
                epoch = rt.epoch_store.get_active_epoch(layer_id)
                report = rt.guardrail_watch.evaluate_layer(
                    epoch=epoch,
                    events=events,
                    decision_cutoff_ts=cutoff_ts,
                )
                rt.verdict_db.record_guardrail_inspection(report, recorded_at=cutoff_ts)
                self._send_json(HTTPStatus.OK, report.to_dict())
            elif route == "/api/guardrail/joint":
                cutoff_ts = int(body["decision_cutoff_ts"])
                events = [
                    CrossLayerMetricEvent.from_dict(item)
                    for item in body.get("events", [])
                ]
                pairs_raw = body.get("layer_pairs")
                joint_pairs = [tuple(pair) for pair in pairs_raw] if pairs_raw else None
                epochs = rt.epoch_store.list_active_epochs()
                report = rt.guardrail_watch.evaluate_cross_layer(
                    epochs=epochs,
                    events=events,
                    decision_cutoff_ts=cutoff_ts,
                    layer_pairs=joint_pairs,
                )
                rt.verdict_db.record_joint_guardrail_inspection(report, recorded_at=cutoff_ts)
                self._send_json(HTTPStatus.OK, report.to_dict())
            elif route == "/api/rollback/evaluate":
                layer_id = str(body["layer_id"])
                epoch = rt.epoch_store.get_active_epoch(layer_id)
                window_marker = body.get("window_marker")
                srm_rep = None
                if "observed_counts" in body:
                    srm_rep = rt.srm_detector.evaluate_layer(
                        epoch=epoch,
                        observed_counts=body["observed_counts"],
                        bucket_latencies=body.get("bucket_latencies"),
                    )
                    rt.verdict_db.record_srm_inspection(srm_rep)
                guard_rep = None
                if "events" in body and "decision_cutoff_ts" in body:
                    events = [GuardrailMetricEvent.from_dict(item) for item in body["events"]]
                    guard_rep = rt.guardrail_watch.evaluate_layer(
                        epoch=epoch,
                        events=events,
                        decision_cutoff_ts=int(body["decision_cutoff_ts"]),
                    )
                    rt.verdict_db.record_guardrail_inspection(guard_rep)
                joint_outcome = None
                if "joint_events" in body and "decision_cutoff_ts" in body:
                    joint_events = [
                        CrossLayerMetricEvent.from_dict(item) for item in body["joint_events"]
                    ]
                    pairs_raw = body.get("joint_layer_pairs")
                    joint_pairs = [tuple(pair) for pair in pairs_raw] if pairs_raw else None
                    joint_report = rt.guardrail_watch.evaluate_cross_layer(
                        epochs=rt.epoch_store.list_active_epochs(),
                        events=joint_events,
                        decision_cutoff_ts=int(body["decision_cutoff_ts"]),
                        layer_pairs=joint_pairs,
                    )
                    rt.verdict_db.record_joint_guardrail_inspection(joint_report)
                    joint_decision = rt.rollback_switch.evaluate_joint_and_act(
                        joint_report=joint_report,
                        actor=str(body.get("actor", "api_auto_rollback")),
                        window_marker=window_marker,
                    )
                    for layer_decision in joint_decision.layer_decisions:
                        if layer_decision.voucher is not None:
                            rt.verdict_db.record_voucher(layer_decision.voucher)
                    if joint_decision.diagnostic_ticket is not None:
                        rt.verdict_db.record_diagnostic_ticket(
                            joint_decision.diagnostic_ticket
                        )
                    joint_outcome = joint_decision.to_dict()
                decision = rt.rollback_switch.evaluate_and_act(
                    layer_id=layer_id,
                    srm_report=srm_rep,
                    guardrail_report=guard_rep,
                    actor=str(body.get("actor", "api_auto_rollback")),
                    window_marker=window_marker,
                )
                if decision.voucher is not None:
                    rt.verdict_db.record_voucher(decision.voucher)
                payload = decision.to_dict()
                if joint_outcome is not None:
                    payload["joint_decision"] = joint_outcome
                self._send_json(HTTPStatus.OK, payload)
            elif route == "/api/rollback/recover":
                layer_id = str(body["layer_id"])
                action = str(body["action"])
                actor = str(body.get("actor", "api_recovery_ops"))
                if action == "start":
                    outcome = rt.rollback_switch.start_recovery(
                        layer_id=layer_id,
                        actor=actor,
                        reason=str(body.get("reason", "controlled_recovery_start")),
                    )
                    self._send_json(HTTPStatus.OK, outcome.to_dict())
                elif action == "advance":
                    epoch = rt.epoch_store.get_active_epoch(layer_id)
                    srm_rep = None
                    if "observed_counts" in body:
                        srm_rep = rt.srm_detector.evaluate_layer(
                            epoch=epoch,
                            observed_counts=body["observed_counts"],
                            bucket_latencies=body.get("bucket_latencies"),
                        )
                        rt.verdict_db.record_srm_inspection(srm_rep)
                    guard_rep = None
                    if "events" in body and "decision_cutoff_ts" in body:
                        events = [
                            GuardrailMetricEvent.from_dict(item) for item in body["events"]
                        ]
                        guard_rep = rt.guardrail_watch.evaluate_layer(
                            epoch=epoch,
                            events=events,
                            decision_cutoff_ts=int(body["decision_cutoff_ts"]),
                        )
                        rt.verdict_db.record_guardrail_inspection(guard_rep)
                    outcome = rt.rollback_switch.advance_recovery(
                        layer_id=layer_id,
                        srm_report=srm_rep,
                        guardrail_report=guard_rep,
                        actor=actor,
                    )
                    self._send_json(HTTPStatus.OK, outcome.to_dict())
                else:
                    self._send_json(
                        HTTPStatus.BAD_REQUEST,
                        {"error": f"unknown recovery action: {action}"},
                    )
            elif route == "/api/rollback/manual":
                decision = rt.rollback_switch.manual_rollback(
                    layer_id=str(body["layer_id"]),
                    actor=str(body.get("actor", "api_manual_ops")),
                    reason=str(body.get("reason", "manual_api_rollback")),
                )
                if decision.voucher is not None:
                    rt.verdict_db.record_voucher(decision.voucher)
                self._send_json(HTTPStatus.OK, decision.to_dict())
            elif route == "/api/ledger/export":
                output_path = Path(body["output_path"])
                epochs = rt.epoch_store.list_active_epochs()
                export_obj, written = rt.verdict_db.export_audit_report(
                    epochs=epochs,
                    output_path=output_path,
                )
                self._send_json(
                    HTTPStatus.OK,
                    {"output_path": str(written), "ledger_digest": export_obj.ledger_digest},
                )
            else:
                self._send_json(HTTPStatus.NOT_FOUND, {"error": f"route not found: {route}"})
        except StaleEpochConflictError as exc:
            self._send_json(
                HTTPStatus.CONFLICT,
                {
                    "error": str(exc),
                    "expected_version": exc.expected_version,
                    "actual_version": exc.actual_version,
                },
            )
        except (WindowOverlapConflictError, CrossLayerContaminationError, ValueError, KeyError) as exc:
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(exc)})
        except Exception as exc:
            self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"error": str(exc)})


def create_http_server(
    host: str,
    port: int,
    db_path: str | Path,
    config_path: str | Path,
) -> MallAbHttpServer:
    runtime = GovernorRuntime(db_path=db_path, config_path=config_path)
    return MallAbHttpServer((host, port), runtime)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="mall-ab-server",
        description="商超首页推荐正交实验分流与流量互斥熔断 HTTP 服务",
    )
    parser.add_argument("--host", default=os.environ.get("MALL_AB_HOST", "0.0.0.0"))
    parser.add_argument("--port", type=int, default=int(os.environ.get("MALL_AB_PORT", "8000")))
    parser.add_argument(
        "--db",
        default=os.environ.get("MALL_AB_DB_PATH", str(default_project_root() / "data" / "mall_ab_governor.db")),
    )
    parser.add_argument("--config", default=str(default_config_path()))
    args = parser.parse_args(argv)

    server = create_http_server(
        host=args.host,
        port=args.port,
        db_path=args.db,
        config_path=args.config,
    )
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
