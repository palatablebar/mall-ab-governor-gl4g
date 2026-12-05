"""端到端集成测试：CLI、HTTP 服务（port 0）、WAL 状态传播与降级场景演练。"""

from __future__ import annotations

import io
import json
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from contextlib import redirect_stdout
from pathlib import Path

from mall_ab_governor.cli import GovernorRuntime, main as cli_main
from mall_ab_governor.server import create_http_server


class TestEndToEndGovernor(unittest.TestCase):
    """覆盖全链路正常/降级演练、HTTP API 与跨模块状态版本传播不变量。"""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp_dir = Path(self._tmp.name)
        self.project_root = Path(__file__).resolve().parents[1]
        self.config_path = self.project_root / "configs" / "mall_ab_layers.json"

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _run_cli(self, argv: list[str]) -> dict:
        buf = io.StringIO()
        with redirect_stdout(buf):
            code = cli_main(argv)
        self.assertEqual(code, 0)
        return json.loads(buf.getvalue())

    def test_cli_demo_normal_scenario_no_rollback_and_conserved(self) -> None:
        """正常商超流量演练：正交审计通过、无熔断触发、台账守恒且支持原子报告导出。"""
        export_path = self.tmp_dir / "demo_report.json"
        out = self._run_cli(["demo", "--export", str(export_path)])
        self.assertEqual(out["journal_mode"], "wal")
        self.assertTrue(out["orthogonality"]["orthogonality_ok"])
        self.assertEqual(out["routed_count"], 12)
        self.assertEqual(len(out["vouchers_issued"]), 0)
        self.assertTrue(out["conservation"]["conserved"])
        self.assertTrue(export_path.is_file())

    def test_cli_degraded_scenario_triggers_srm_and_guardrail_rollbacks(self) -> None:
        """降级流量演练：SRM 偏斜与客单价护栏击穿触发自动回切，未来穿越被拦截，回切后 100% 命中基线。"""
        out = self._run_cli(["degraded"])
        self.assertEqual(out["journal_mode"], "wal")
        voucher_layers = {v["layer_id"] for v in out["vouchers_issued"]}
        self.assertIn("layer_home_recall", voucher_layers)
        self.assertIn("layer_home_rank", voucher_layers)
        self.assertNotIn("layer_home_rerank", voucher_layers)

        rerank_srm = next(r for r in out["srm_reports"] if r["layer_id"] == "layer_home_rerank")
        self.assertEqual(rerank_srm["status"], "INSUFFICIENT_SAMPLE")

        rank_guard = next(r for r in out["guardrail_reports"] if r["layer_id"] == "layer_home_rank")
        self.assertEqual(rank_guard["future_leakage_rejected"], 1)
        self.assertEqual(rank_guard["pre_exposure_rejected"], 1)
        self.assertTrue(rank_guard["breached"])

        post_check = out["post_rollback_checks"][0]
        by_layer = {d["layer_id"]: d for d in post_check["layer_decisions"]}
        self.assertEqual(by_layer["layer_home_recall"]["bucket_id"], "recall_ctrl")
        self.assertEqual(by_layer["layer_home_recall"]["epoch_version"], 2)
        self.assertEqual(by_layer["layer_home_rank"]["bucket_id"], "rank_ctrl")
        self.assertEqual(by_layer["layer_home_rank"]["epoch_version"], 2)
        self.assertTrue(out["conservation"]["conserved"])

    def test_cli_assign_check_srm_and_rollback_subcommands(self) -> None:
        """验证 assign、check-srm 与 rollback 三个命令行子命令均可独立运行并输出合法 JSON。"""
        db_file = str(self.tmp_dir / "cli_sub.db")
        assigned = self._run_cli(
            [
                "--db", db_file,
                "assign",
                "--request-id", "req_cli_1",
                "--shopper-id", "mbr_cli_99",
                "--store-id", "store_bj_01",
            ]
        )
        self.assertEqual(len(assigned["layer_decisions"]), 3)

        srm = self._run_cli(
            [
                "--db", db_file,
                "check-srm",
                "--layer-id", "layer_home_recall",
                "--counts", '{"recall_ctrl":6500,"recall_fresh_cf":1750,"recall_basket_graph":1750}',
            ]
        )
        self.assertTrue(srm["breached"])

        rb = self._run_cli(
            [
                "--db", db_file,
                "rollback",
                "--layer-id", "layer_home_recall",
                "--actor", "cli_ops",
                "--reason", "srm_alert",
            ]
        )
        self.assertTrue(rb["triggered"])
        self.assertEqual(rb["to_epoch"], 2)

    def test_http_server_health_routes_assign_and_conflict_handling(self) -> None:
        """在随机空闲端口启动标准库 HTTP 服务，端到端校验健康检查、分流、乐观锁 409 与熔断导出。"""
        db_file = self.tmp_dir / "http_srv.db"
        server = create_http_server("127.0.0.1", 0, db_file, self.config_path)
        host, port = server.server_address
        base = f"http://{host}:{port}"
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()

        def _req(method: str, path: str, payload: dict | None = None) -> tuple[int, dict]:
            data = None if payload is None else json.dumps(payload).encode("utf-8")
            req = urllib.request.Request(
                f"{base}{path}",
                data=data,
                method=method,
                headers={"Content-Type": "application/json"},
            )
            try:
                with urllib.request.urlopen(req, timeout=5) as resp:
                    return resp.status, json.loads(resp.read().decode("utf-8"))
            except urllib.error.HTTPError as err:
                return err.code, json.loads(err.read().decode("utf-8"))

        try:
            st, health = _req("GET", "/healthz")
            self.assertEqual(st, 200)
            self.assertEqual(health["journal_mode"], "wal")
            self.assertEqual(health["active_layers"], 3)

            st, routes = _req("GET", "/routes")
            self.assertEqual(st, 200)
            self.assertGreaterEqual(len(routes["routes"]), 10)

            st, verdict = _req(
                "POST",
                "/api/assign",
                {
                    "request_id": "http_req_1",
                    "shopper_id": "mbr_http_101",
                    "device_id": "dev_http_101",
                    "store_id": "store_sh_02",
                    "request_ts": 1741000500,
                },
            )
            self.assertEqual(st, 200)
            self.assertEqual(len(verdict["layer_decisions"]), 3)

            # 使用陈旧版本号 0 尝试推进配置应返回 409 Conflict
            st, conflict = _req(
                "POST",
                "/api/epochs/advance",
                {
                    "layer_id": "layer_home_recall",
                    "expected_version": 0,
                    "buckets": [
                        {"bucket_id": "recall_ctrl", "experiment_id": "e1", "weight": 1.0, "is_baseline": True, "start_ts": 1735689600, "end_ts": 1767225600}
                    ],
                },
            )
            self.assertEqual(st, 409)
            self.assertEqual(conflict["actual_version"], 1)

            # 触发 SRM 偏斜自动熔断
            st, rb = _req(
                "POST",
                "/api/rollback/evaluate",
                {
                    "layer_id": "layer_home_recall",
                    "observed_counts": {
                        "recall_ctrl": 6800,
                        "recall_fresh_cf": 1600,
                        "recall_basket_graph": 1600,
                    },
                },
            )
            self.assertEqual(st, 200)
            self.assertTrue(rb["triggered"])
            self.assertEqual(rb["to_epoch"], 2)

            # 原子导出审计报告
            export_file = self.tmp_dir / "http_audit.json"
            st, exp_res = _req("POST", "/api/ledger/export", {"output_path": str(export_file)})
            self.assertEqual(st, 200)
            self.assertTrue(export_file.is_file())
            self.assertEqual(len(exp_res["ledger_digest"]), 64)

            st, summary = _req("GET", "/api/ledger/summary")
            self.assertEqual(st, 200)
            self.assertTrue(summary["conservation"]["conserved"])
            self.assertEqual(len(summary["vouchers"]), 1)
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=3)

    def test_cross_module_wal_version_propagation_invariant(self) -> None:
        """验证 M3 WAL 提交 -> M2 缓存失效 -> M6 回切 -> M7 台账落库的跨模块状态传播不变量。"""
        rt = GovernorRuntime(self.tmp_dir / "prop.db", self.config_path)
        from mall_ab_governor.shopper_hash_router.contracts import ShopperIdentity

        shoppers = [
            ShopperIdentity(f"req_p_{i}", f"mbr_p_{i}", f"dev_{i}", "store_01", 1741000200)
            for i in range(40)
        ]
        before = rt.ortho_matrix.assign_batch(shoppers)
        recall_buckets_before = {v.bucket_by_layer()["layer_home_recall"] for v in before}
        self.assertGreater(len(recall_buckets_before), 1)

        ep = rt.epoch_store.get_active_epoch("layer_home_recall")
        srm = rt.srm_detector.evaluate_layer(
            ep,
            {"recall_ctrl": 7000, "recall_fresh_cf": 1500, "recall_basket_graph": 1500},
        )
        decision = rt.rollback_switch.evaluate_and_act("layer_home_recall", srm_report=srm)
        self.assertTrue(decision.triggered)
        assert decision.voucher is not None
        rt.verdict_db.record_voucher(decision.voucher)

        after = rt.ortho_matrix.assign_batch(shoppers)
        rt.verdict_db.record_verdicts(after, recorded_at=1741000300)
        recall_buckets_after = {v.bucket_by_layer()["layer_home_recall"] for v in after}
        self.assertEqual(recall_buckets_after, {"recall_ctrl"})
        self.assertGreaterEqual(rt.epoch_store.cache_stats()["stale_evictions"], 1)
        self.assertTrue(rt.verdict_db.verify_traffic_conservation(rt.epoch_store.list_active_epochs()).conserved)

    def test_determinism_across_independent_runtime_restarts(self) -> None:
        """重启独立运行时进程读取同一 WAL 数据库，同一会员的分流裁决与版本号完全一致。"""
        db_file = self.tmp_dir / "restart.db"
        from mall_ab_governor.shopper_hash_router.contracts import ShopperIdentity

        req = ShopperIdentity("req_rst", "mbr_restart_7", "dev_7", "store_01", 1741000500)
        rt1 = GovernorRuntime(db_file, self.config_path)
        v1 = rt1.ortho_matrix.assign_request(req)
        rt2 = GovernorRuntime(db_file, self.config_path)
        v2 = rt2.ortho_matrix.assign_request(req)
        self.assertEqual(v1.verdict_id, v2.verdict_id)
        self.assertEqual(v1.bucket_by_layer(), v2.bucket_by_layer())


if __name__ == "__main__":
    unittest.main()
