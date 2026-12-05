"""商超首页推荐正交实验分流与流量互斥熔断 CLI 入口与运行时编排。"""

from __future__ import annotations

import argparse
import json
import os
import sys
import tempfile
import time
from pathlib import Path
from typing import Any, Sequence

from mall_ab_governor.auto_rollback_switch.contracts import RollbackPolicy
from mall_ab_governor.auto_rollback_switch.service import AutoRollbackSwitchService
from mall_ab_governor.core.ab_wal_db import AbWalDatabase
from mall_ab_governor.experiment_verdict_db.service import ExperimentVerdictDbService
from mall_ab_governor.gmv_guardrail_watch.contracts import (
    GuardrailMetricEvent,
    GuardrailThresholdConfig,
)
from mall_ab_governor.gmv_guardrail_watch.service import GmvGuardrailWatchService
from mall_ab_governor.ortho_layer_matrix.service import OrthoLayerMatrixService
from mall_ab_governor.shopper_hash_router.contracts import ShopperIdentity
from mall_ab_governor.shopper_hash_router.service import ShopperHashRouterService
from mall_ab_governor.srm_chi_detector.service import SrmChiDetectorService
from mall_ab_governor.traffic_epoch_store.service import TrafficEpochStoreService


def default_project_root() -> Path:
    return Path(__file__).resolve().parents[2]


def default_config_path() -> Path:
    env_cfg = os.environ.get("MALL_AB_CONFIG_PATH")
    if env_cfg:
        return Path(env_cfg)
    return default_project_root() / "configs" / "mall_ab_layers.json"


class GovernorRuntime:
    """聚合 M1..M7 服务实例，驱动正交实验分流、监测与自动熔断全链路。"""

    def __init__(
        self,
        db_path: str | Path,
        config_path: str | Path,
        srm_alpha: float = 0.001,
        max_aov_drop_ratio: float = -0.05,
        max_atc_drop_ratio: float = -0.03,
        min_bucket_exposures: int = 3,
    ) -> None:
        self.db_path = Path(db_path)
        self.config_path = Path(config_path)
        self.database = AbWalDatabase(self.db_path)
        self.epoch_store = TrafficEpochStoreService(self.database)
        self.hash_router = ShopperHashRouterService(default_total_slots=10000)
        self.ortho_matrix = OrthoLayerMatrixService(
            epoch_store=self.epoch_store,
            hash_router=self.hash_router,
        )
        self.srm_detector = SrmChiDetectorService(alpha=srm_alpha, min_samples=30)
        self.guardrail_watch = GmvGuardrailWatchService(
            thresholds=GuardrailThresholdConfig(
                max_aov_drop_ratio=max_aov_drop_ratio,
                max_atc_drop_ratio=max_atc_drop_ratio,
                min_bucket_exposures=min_bucket_exposures,
            )
        )
        self.rollback_switch = AutoRollbackSwitchService(
            epoch_store=self.epoch_store,
            policy=RollbackPolicy(),
        )
        self.verdict_db = ExperimentVerdictDbService(self.database)
        self.epoch_store.bootstrap_from_config(self.config_path)

    def run_scenario(
        self,
        scenario_path: str | Path,
        export_path: str | Path | None = None,
    ) -> dict[str, Any]:
        payload = json.loads(Path(scenario_path).read_text(encoding="utf-8"))
        cutoff_ts = int(payload["decision_cutoff_ts"])

        identities = [ShopperIdentity.from_dict(item) for item in payload.get("requests", [])]
        orthogonality_before = self.ortho_matrix.audit_orthogonality(sample_identities=identities)

        verdicts = self.ortho_matrix.assign_batch(identities)
        self.verdict_db.record_verdicts(verdicts, recorded_at=cutoff_ts)

        epochs = self.epoch_store.list_active_epochs()
        srm_obs = payload.get("srm_observations", {})
        latencies = payload.get("bucket_latencies_ms", {})
        srm_reports = self.srm_detector.evaluate_layers(
            epochs=epochs,
            observations_by_layer=srm_obs,
            latencies_by_layer=latencies,
        )
        for rep in srm_reports:
            self.verdict_db.record_srm_inspection(rep, recorded_at=cutoff_ts)

        guardrail_events = [
            GuardrailMetricEvent.from_dict(item)
            for item in payload.get("guardrail_events", [])
        ]
        guardrail_reports = self.guardrail_watch.evaluate_layers(
            epochs=epochs,
            events=guardrail_events,
            decision_cutoff_ts=cutoff_ts,
        )
        for grep in guardrail_reports:
            self.verdict_db.record_guardrail_inspection(grep, recorded_at=cutoff_ts)

        srm_by_layer = {rep.layer_id: rep for rep in srm_reports}
        guardrail_by_layer = {rep.layer_id: rep for rep in guardrail_reports}

        rollback_decisions = []
        vouchers_issued = []
        for ep in epochs:
            decision = self.rollback_switch.evaluate_and_act(
                layer_id=ep.layer_id,
                srm_report=srm_by_layer.get(ep.layer_id),
                guardrail_report=guardrail_by_layer.get(ep.layer_id),
                actor="scenario_governor",
                now_ts=cutoff_ts + 5,
            )
            rollback_decisions.append(decision.to_dict())
            if decision.voucher is not None:
                self.verdict_db.record_voucher(decision.voucher)
                vouchers_issued.append(decision.voucher.to_dict())

        post_rollback_checks = []
        if vouchers_issued and identities:
            probe = ShopperIdentity(
                request_id=f"post_rb_{identities[0].request_id}",
                shopper_id=identities[0].shopper_id or "mbr_probe_post_rb",
                device_id=identities[0].device_id or "dev_probe_post_rb",
                store_id=identities[0].store_id,
                request_ts=cutoff_ts + 10,
                channel=identities[0].channel,
            )
            probe_verdict = self.ortho_matrix.assign_request(probe)
            self.verdict_db.record_verdict(probe_verdict, recorded_at=cutoff_ts + 10)
            post_rollback_checks.append(probe_verdict.to_dict())

        refreshed_epochs = self.epoch_store.list_active_epochs()
        conservation = self.verdict_db.verify_traffic_conservation(refreshed_epochs)

        exported_file = None
        if export_path is not None:
            _, written = self.verdict_db.export_audit_report(
                epochs=refreshed_epochs,
                output_path=export_path,
                exported_at=cutoff_ts + 15,
            )
            exported_file = str(written)

        return {
            "scenario": payload.get("scenario", "custom"),
            "journal_mode": self.database.journal_mode(),
            "orthogonality": orthogonality_before.to_dict(),
            "routed_count": len(verdicts),
            "sample_verdict": verdicts[0].to_dict() if verdicts else None,
            "srm_reports": [rep.to_dict() for rep in srm_reports],
            "guardrail_reports": [rep.to_dict() for rep in guardrail_reports],
            "rollback_decisions": rollback_decisions,
            "vouchers_issued": vouchers_issued,
            "post_rollback_checks": post_rollback_checks,
            "cache_stats": self.epoch_store.cache_stats(),
            "conservation": conservation.to_dict(),
            "active_epochs": [
                {
                    "layer_id": ep.layer_id,
                    "epoch_version": ep.epoch_version,
                    "status": ep.status,
                    "config_digest": ep.config_digest,
                }
                for ep in refreshed_epochs
            ],
            "exported_report": exported_file,
        }


def _run_with_optional_temp_db(
    db_arg: str | None,
    config_path: Path,
    callback: Any,
) -> dict[str, Any]:
    if db_arg:
        runtime = GovernorRuntime(db_path=db_arg, config_path=config_path)
        return callback(runtime)
    with tempfile.TemporaryDirectory(prefix="mall_ab_cli_") as tmp_dir:
        runtime = GovernorRuntime(
            db_path=Path(tmp_dir) / "governor.db",
            config_path=config_path,
        )
        return callback(runtime)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="mall-ab-governor",
        description="商超首页推荐正交实验分流与流量互斥熔断命令行工具",
    )
    parser.add_argument(
        "--config",
        default=str(default_config_path()),
        help="正交实验层 JSON 配置文件路径",
    )
    parser.add_argument(
        "--db",
        default=None,
        help="SQLite WAL 数据库路径（省略时在临时目录运行）",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_demo = sub.add_parser("demo", help="执行标准商超晚高峰正交流量分流与护栏巡检演示")
    p_demo.add_argument("--export", default=None, help="可选：原子导出审计报告路径")

    p_deg = sub.add_parser("degraded", help="执行 SRM 偏斜、未来事件穿越与客单价熔断回切演练")
    p_deg.add_argument("--export", default=None, help="可选：原子导出审计报告路径")

    p_assign = sub.add_parser("assign", help="对单个会员/设备请求执行多层正交确定性分流")
    p_assign.add_argument("--request-id", required=True)
    p_assign.add_argument("--shopper-id", default="")
    p_assign.add_argument("--device-id", default="")
    p_assign.add_argument("--store-id", default="store_bj_01")
    p_assign.add_argument("--request-ts", type=int, default=1741000500)
    p_assign.add_argument("--channel", default="app_home")

    p_srm = sub.add_parser("check-srm", help="对指定实验层执行 SRM 卡方样本比例失配检验")
    p_srm.add_argument("--layer-id", required=True)
    p_srm.add_argument("--counts", required=True, help="JSON 对象，如 '{\"recall_ctrl\":5000,\"recall_fresh_cf\":2500}'")
    p_srm.add_argument("--alpha", type=float, default=0.001)

    p_rb = sub.add_parser("rollback", help="手动触发指定实验层原子回切基线并签发签名凭证")
    p_rb.add_argument("--layer-id", required=True)
    p_rb.add_argument("--actor", default="ops_oncall")
    p_rb.add_argument("--reason", default="manual_emergency_rollback")

    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    config_path = Path(args.config)
    sample_dir = default_project_root() / "sample_data"

    if args.command == "demo":
        result = _run_with_optional_temp_db(
            args.db,
            config_path,
            lambda rt: rt.run_scenario(
                sample_dir / "mall_home_traffic_normal.json",
                export_path=args.export,
            ),
        )
    elif args.command == "degraded":
        result = _run_with_optional_temp_db(
            args.db,
            config_path,
            lambda rt: rt.run_scenario(
                sample_dir / "mall_home_traffic_degraded.json",
                export_path=args.export,
            ),
        )
    elif args.command == "assign":
        identity = ShopperIdentity(
            request_id=args.request_id,
            shopper_id=args.shopper_id,
            device_id=args.device_id,
            store_id=args.store_id,
            request_ts=args.request_ts,
            channel=args.channel,
        )

        def _do_assign(rt: GovernorRuntime) -> dict[str, Any]:
            verdict = rt.ortho_matrix.assign_request(identity)
            rt.verdict_db.record_verdict(verdict, recorded_at=args.request_ts)
            return verdict.to_dict()

        result = _run_with_optional_temp_db(args.db, config_path, _do_assign)
    elif args.command == "check-srm":
        counts_map = json.loads(args.counts)

        def _do_srm(rt: GovernorRuntime) -> dict[str, Any]:
            epoch = rt.epoch_store.get_active_epoch(args.layer_id)
            report = rt.srm_detector.evaluate_layer(
                epoch=epoch,
                observed_counts=counts_map,
                alpha=args.alpha,
            )
            rt.verdict_db.record_srm_inspection(report, recorded_at=int(time.time()))
            return report.to_dict()

        result = _run_with_optional_temp_db(args.db, config_path, _do_srm)
    elif args.command == "rollback":
        def _do_rollback(rt: GovernorRuntime) -> dict[str, Any]:
            decision = rt.rollback_switch.manual_rollback(
                layer_id=args.layer_id,
                actor=args.actor,
                reason=args.reason,
            )
            if decision.voucher is not None:
                rt.verdict_db.record_voucher(decision.voucher)
            return decision.to_dict()

        result = _run_with_optional_temp_db(args.db, config_path, _do_rollback)
    else:
        parser.error(f"unknown command: {args.command}")
        return 2

    print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
