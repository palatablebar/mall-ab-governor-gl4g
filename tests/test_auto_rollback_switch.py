"""M6 auto_rollback_switch 单元测试（自动熔断、HMAC 凭证与版本一致性保护）。"""

from __future__ import annotations

import tempfile
import unittest
from dataclasses import replace
from pathlib import Path

from mall_ab_governor.auto_rollback_switch.contracts import RollbackPolicy
from mall_ab_governor.auto_rollback_switch.service import AutoRollbackSwitchService
from mall_ab_governor.core.ab_wal_db import AbWalDatabase
from mall_ab_governor.gmv_guardrail_watch.contracts import GuardrailWatchReport
from mall_ab_governor.srm_chi_detector.contracts import SrmEvaluationReport
from mall_ab_governor.traffic_epoch_store.contracts import EpochBucketRule
from mall_ab_governor.traffic_epoch_store.service import TrafficEpochStoreService


class TestAutoRollbackSwitch(unittest.TestCase):
    """验证 SRM/护栏击穿触发基线回切、HMAC 凭证防篡改与陈旧报告拦截。"""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db = AbWalDatabase(Path(self._tmp.name) / "rollback.db")
        self.epoch_store = TrafficEpochStoreService(self.db)
        self.epoch_store.bootstrap_layer_spec(
            layer_id="layer_recall",
            layer_name="召回层",
            layer_salt="salt_rb_1",
            total_slots=10000,
            baseline_bucket_id="ctrl",
            buckets=[
                EpochBucketRule("ctrl", "exp_1", 0.5, True, 100, 9000),
                EpochBucketRule("treat", "exp_1", 0.5, False, 100, 9000),
            ],
        )
        self.switch = AutoRollbackSwitchService(self.epoch_store, RollbackPolicy())

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _make_srm_report(self, epoch, breached: bool, status: str = "SRM_BREACH") -> SrmEvaluationReport:
        return SrmEvaluationReport(
            layer_id=epoch.layer_id,
            epoch_version=epoch.epoch_version,
            config_digest=epoch.config_digest,
            total_observed=10000,
            degrees_of_freedom=1,
            chi2_stat=240.0 if breached else 0.4,
            p_value=1e-12 if breached else 0.52,
            alpha=0.001,
            status=status if breached else "OK",
            breached=breached,
            leaked_buckets=("disabled",) if status == "ZERO_QUOTA_LEAKAGE" else (),
            bucket_details=(),
            latency_dispersions=(),
            reason="srm_skew" if breached else "ok",
        )

    def _make_guardrail_report(self, epoch, breached: bool) -> GuardrailWatchReport:
        return GuardrailWatchReport(
            layer_id=epoch.layer_id,
            epoch_version=epoch.epoch_version,
            config_digest=epoch.config_digest,
            baseline_bucket_id=epoch.baseline_bucket_id,
            decision_cutoff_ts=5000,
            accepted_events=200,
            future_leakage_rejected=0,
            pre_exposure_rejected=0,
            duplicate_event_rejected=0,
            breached=breached,
            breached_buckets=("treat",) if breached else (),
            bucket_metrics=(),
            status="GUARDRAIL_BREACH" if breached else "OK",
            reason="aov_drop" if breached else "ok",
        )

    def test_srm_breach_triggers_atomic_baseline_rollback_and_signed_voucher(self) -> None:
        """SRM 击穿时自动推进 WAL 版本至基线 100% 并签发可验证的 HMAC 凭证。"""
        ep = self.epoch_store.get_active_epoch("layer_recall")
        srm = self._make_srm_report(ep, breached=True)
        decision = self.switch.evaluate_and_act("layer_recall", srm_report=srm, now_ts=5100)

        self.assertTrue(decision.triggered)
        self.assertEqual(decision.action, "ROLLED_BACK_TO_BASELINE")
        self.assertEqual(decision.from_epoch, 1)
        self.assertEqual(decision.to_epoch, 2)
        self.assertIsNotNone(decision.voucher)
        assert decision.voucher is not None
        self.assertTrue(self.switch.verify_voucher(decision.voucher))
        self.assertEqual(self.epoch_store.get_active_epoch("layer_recall").status, "ROLLED_BACK")

    def test_tampered_voucher_fails_hmac_verification(self) -> None:
        """回切凭证任一关键字段被篡改后，HMAC 签名验签必须返回 False。"""
        ep = self.epoch_store.get_active_epoch("layer_recall")
        decision = self.switch.evaluate_and_act(
            "layer_recall",
            guardrail_report=self._make_guardrail_report(ep, breached=True),
            now_ts=5200,
        )
        assert decision.voucher is not None
        tampered = replace(decision.voucher, reason="forged_reason")
        self.assertFalse(self.switch.verify_voucher(tampered))

    def test_dual_breach_escalates_severity_to_critical(self) -> None:
        """SRM 与客单价护栏同时击穿时，触发源标记为双击穿且严重度升级为 CRITICAL。"""
        ep = self.epoch_store.get_active_epoch("layer_recall")
        decision = self.switch.evaluate_and_act(
            "layer_recall",
            srm_report=self._make_srm_report(ep, breached=True),
            guardrail_report=self._make_guardrail_report(ep, breached=True),
            now_ts=5300,
        )
        self.assertTrue(decision.triggered)
        self.assertEqual(decision.severity, "CRITICAL")
        self.assertEqual(decision.trigger_source, "SRM_AND_GUARDRAIL_DUAL_BREACH")

    def test_stale_epoch_report_ignored_without_false_rollback(self) -> None:
        """携带旧版本号或旧配置摘要的滞后报警报告不能误触发当前活跃版本的熔断回切。"""
        ep1 = self.epoch_store.get_active_epoch("layer_recall")
        stale_srm = self._make_srm_report(ep1, breached=True)
        self.epoch_store.advance_layer_epoch(
            layer_id="layer_recall",
            expected_version=1,
            new_buckets=[
                EpochBucketRule("ctrl", "exp_1", 0.6, True, 100, 9000),
                EpochBucketRule("treat", "exp_1", 0.4, False, 100, 9000),
            ],
            actor="ops",
            reason="update_before_stale_alert",
        )
        decision = self.switch.evaluate_and_act("layer_recall", srm_report=stale_srm)
        self.assertFalse(decision.triggered)
        self.assertEqual(decision.action, "STALE_REPORT_IGNORED")
        self.assertEqual(self.epoch_store.get_active_epoch("layer_recall").epoch_version, 2)

    def test_healthy_reports_keep_layer_active(self) -> None:
        """SRM 与护栏均健康时保持活跃状态且不签发凭证。"""
        ep = self.epoch_store.get_active_epoch("layer_recall")
        decision = self.switch.evaluate_and_act(
            "layer_recall",
            srm_report=self._make_srm_report(ep, breached=False),
            guardrail_report=self._make_guardrail_report(ep, breached=False),
        )
        self.assertFalse(decision.triggered)
        self.assertEqual(decision.action, "KEEP_ACTIVE")
        self.assertIsNone(decision.voucher)

    def test_manual_rollback_and_repeat_idempotency(self) -> None:
        """手动回切后再次调用自动或手动回切应幂等返回 ALREADY_ROLLED_BACK。"""
        d1 = self.switch.manual_rollback("layer_recall", actor="oncall", reason="promo_freeze", now_ts=5400)
        self.assertTrue(d1.triggered)
        self.assertIsNotNone(d1.voucher)
        d2 = self.switch.manual_rollback("layer_recall", actor="oncall", reason="repeat_click", now_ts=5405)
        self.assertFalse(d2.triggered)
        self.assertEqual(d2.action, "ALREADY_ROLLED_BACK")
        self.assertEqual(self.epoch_store.get_active_epoch("layer_recall").epoch_version, 2)


if __name__ == "__main__":
    unittest.main()
