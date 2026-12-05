"""M6 auto_rollback_switch 单元测试（防抖熔断、联合诊断单、受控恢复与 HMAC 凭证）。"""

from __future__ import annotations

import tempfile
import unittest
from dataclasses import replace
from pathlib import Path

from mall_ab_governor.auto_rollback_switch.contracts import RollbackPolicy
from mall_ab_governor.auto_rollback_switch.service import AutoRollbackSwitchService
from mall_ab_governor.core.ab_wal_db import AbWalDatabase
from mall_ab_governor.gmv_guardrail_watch.contracts import (
    GuardrailWatchReport,
    InteractionFinding,
    JointGuardrailReport,
)
from mall_ab_governor.srm_chi_detector.contracts import SrmEvaluationReport
from mall_ab_governor.traffic_epoch_store.contracts import EpochBucketRule
from mall_ab_governor.traffic_epoch_store.service import TrafficEpochStoreService


class TestAutoRollbackSwitch(unittest.TestCase):
    """验证连续窗口防抖、联合下跌诊断单定位、受控恢复阶梯与凭证防篡改。"""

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
        self.epoch_store.bootstrap_layer_spec(
            layer_id="layer_rank",
            layer_name="精排层",
            layer_salt="salt_rb_2",
            total_slots=10000,
            baseline_bucket_id="rank_ctrl",
            buckets=[
                EpochBucketRule("rank_ctrl", "exp_2", 0.5, True, 100, 9000),
                EpochBucketRule("rank_treat", "exp_2", 0.5, False, 100, 9000),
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

    def _make_guardrail_report(self, epoch, breached: bool, cutoff: int = 5000) -> GuardrailWatchReport:
        return GuardrailWatchReport(
            layer_id=epoch.layer_id,
            epoch_version=epoch.epoch_version,
            config_digest=epoch.config_digest,
            baseline_bucket_id=epoch.baseline_bucket_id,
            decision_cutoff_ts=cutoff,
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

    def _make_joint_report(self, breached: bool = True, cutoff: int = 5000) -> JointGuardrailReport:
        epochs = [self.epoch_store.get_active_epoch(lid) for lid in ("layer_recall", "layer_rank")]
        finding = InteractionFinding(
            layer_a="layer_recall",
            bucket_a="treat",
            layer_b="layer_rank",
            bucket_b="rank_treat",
            cell_exposures=12,
            cell_orders=12,
            joint_aov_delta_ratio=-0.12,
            joint_atc_delta_ratio=-0.08,
            marginal_a_aov_delta_ratio=-0.03,
            marginal_b_aov_delta_ratio=-0.02,
            marginal_a_atc_delta_ratio=-0.01,
            marginal_b_atc_delta_ratio=-0.01,
            aov_breached=True,
            atc_breached=True,
            interaction_only=True,
        )
        return JointGuardrailReport(
            layer_pairs=(("layer_recall", "layer_rank"),),
            epoch_versions={e.layer_id: e.epoch_version for e in epochs},
            config_digests={e.layer_id: e.config_digest for e in epochs},
            decision_cutoff_ts=cutoff,
            accepted_events=48,
            future_leakage_rejected=0,
            pre_exposure_rejected=0,
            duplicate_event_rejected=0,
            findings=(finding,) if breached else (),
            breached=breached,
            status="JOINT_INTERACTION_BREACH" if breached else "OK",
            reason="joint_breach" if breached else "ok",
        )

    # ------------------------------------------------------------------
    # 连续窗口确认防抖
    # ------------------------------------------------------------------

    def test_single_glitch_window_does_not_trip_breaker(self) -> None:
        """单次瞬时毛刺仅登记待确认窗口，不得直接永久熔断回切。"""
        ep = self.epoch_store.get_active_epoch("layer_recall")
        decision = self.switch.evaluate_and_act(
            "layer_recall",
            srm_report=self._make_srm_report(ep, breached=True),
            now_ts=5100,
            window_marker="w1",
        )
        self.assertFalse(decision.triggered)
        self.assertEqual(decision.action, "PENDING_CONFIRMATION")
        self.assertEqual(decision.consecutive_breaches, 1)
        self.assertEqual(decision.required_windows, 2)
        self.assertIsNone(decision.voucher)
        self.assertEqual(self.epoch_store.get_active_epoch("layer_recall").status, "ACTIVE")

    def test_consecutive_breach_windows_confirm_and_rollback(self) -> None:
        """连续两个窗口击穿才触发原子回切并签发可验证 HMAC 凭证。"""
        ep = self.epoch_store.get_active_epoch("layer_recall")
        first = self.switch.evaluate_and_act(
            "layer_recall",
            srm_report=self._make_srm_report(ep, breached=True),
            now_ts=5100,
            window_marker="w1",
        )
        self.assertEqual(first.action, "PENDING_CONFIRMATION")

        second = self.switch.evaluate_and_act(
            "layer_recall",
            srm_report=self._make_srm_report(ep, breached=True),
            now_ts=5200,
            window_marker="w2",
        )
        self.assertTrue(second.triggered)
        self.assertEqual(second.action, "ROLLED_BACK_TO_BASELINE")
        self.assertEqual(second.from_epoch, 1)
        self.assertEqual(second.to_epoch, 2)
        self.assertEqual(second.confirmed_windows, ("w1", "w2"))
        assert second.voucher is not None
        self.assertTrue(self.switch.verify_voucher(second.voucher))
        self.assertEqual(self.epoch_store.get_active_epoch("layer_recall").status, "ROLLED_BACK")

    def test_healthy_window_resets_consecutive_streak(self) -> None:
        """击穿窗口之间出现健康窗口时连续计数清零，毛刺无法跨窗口累积。"""
        ep = self.epoch_store.get_active_epoch("layer_recall")
        self.switch.evaluate_and_act(
            "layer_recall",
            srm_report=self._make_srm_report(ep, breached=True),
            now_ts=5100,
            window_marker="w1",
        )
        healthy = self.switch.evaluate_and_act(
            "layer_recall",
            srm_report=self._make_srm_report(ep, breached=False),
            now_ts=5150,
            window_marker="w2",
        )
        self.assertEqual(healthy.action, "KEEP_ACTIVE")

        third = self.switch.evaluate_and_act(
            "layer_recall",
            srm_report=self._make_srm_report(ep, breached=True),
            now_ts=5200,
            window_marker="w3",
        )
        self.assertEqual(third.action, "PENDING_CONFIRMATION")
        self.assertEqual(third.consecutive_breaches, 1)
        self.assertEqual(self.epoch_store.get_active_epoch("layer_recall").status, "ACTIVE")

    def test_same_window_repeated_evaluation_is_idempotent(self) -> None:
        """同一窗口标记重复评估不重复计数，避免单窗口毛刺被放大成连续确认。"""
        ep = self.epoch_store.get_active_epoch("layer_recall")
        for ts in (5100, 5101, 5102):
            decision = self.switch.evaluate_and_act(
                "layer_recall",
                srm_report=self._make_srm_report(ep, breached=True),
                now_ts=ts,
                window_marker="w1",
            )
            self.assertEqual(decision.action, "PENDING_CONFIRMATION")
            self.assertEqual(decision.consecutive_breaches, 1)

    def test_zero_quota_leakage_trips_immediately_without_debounce(self) -> None:
        """0 配额泄漏属于结构性泄漏，不受防抖限制立即熔断止损。"""
        ep = self.epoch_store.get_active_epoch("layer_recall")
        decision = self.switch.evaluate_and_act(
            "layer_recall",
            srm_report=self._make_srm_report(ep, breached=True, status="ZERO_QUOTA_LEAKAGE"),
            now_ts=5100,
            window_marker="w1",
        )
        self.assertTrue(decision.triggered)
        self.assertEqual(decision.trigger_source, "ZERO_QUOTA_LEAKAGE")
        self.assertEqual(decision.severity, "CRITICAL")

    def test_tampered_voucher_fails_hmac_verification(self) -> None:
        """回切凭证任一关键字段被篡改后，HMAC 签名验签必须返回 False。"""
        ep = self.epoch_store.get_active_epoch("layer_recall")
        decision = self.switch.evaluate_and_act(
            "layer_recall",
            guardrail_report=self._make_guardrail_report(ep, breached=True),
            now_ts=5200,
            window_marker="w1",
        )
        self.assertEqual(decision.action, "PENDING_CONFIRMATION")
        decision = self.switch.evaluate_and_act(
            "layer_recall",
            guardrail_report=self._make_guardrail_report(ep, breached=True),
            now_ts=5201,
            window_marker="w2",
        )
        assert decision.voucher is not None
        tampered = replace(decision.voucher, reason="forged_reason")
        self.assertFalse(self.switch.verify_voucher(tampered))

    def test_dual_breach_escalates_severity_to_critical(self) -> None:
        """SRM 与客单价护栏连续双击穿时，触发源标记为双击穿且严重度升级为 CRITICAL。"""
        ep = self.epoch_store.get_active_epoch("layer_recall")
        self.switch.evaluate_and_act(
            "layer_recall",
            srm_report=self._make_srm_report(ep, breached=True),
            guardrail_report=self._make_guardrail_report(ep, breached=True),
            now_ts=5300,
            window_marker="w1",
        )
        decision = self.switch.evaluate_and_act(
            "layer_recall",
            srm_report=self._make_srm_report(ep, breached=True),
            guardrail_report=self._make_guardrail_report(ep, breached=True),
            now_ts=5301,
            window_marker="w2",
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

    def test_breaker_streak_persists_across_service_restart(self) -> None:
        """防抖连续计数持久化于 WAL：服务重建后第二窗口击穿仍可完成确认。"""
        db_backed = AutoRollbackSwitchService(
            self.epoch_store, RollbackPolicy(), database=self.db
        )
        ep = self.epoch_store.get_active_epoch("layer_recall")
        first = db_backed.evaluate_and_act(
            "layer_recall",
            srm_report=self._make_srm_report(ep, breached=True),
            now_ts=5500,
            window_marker="w1",
        )
        self.assertEqual(first.action, "PENDING_CONFIRMATION")

        restarted = AutoRollbackSwitchService(
            self.epoch_store, RollbackPolicy(), database=self.db
        )
        second = restarted.evaluate_and_act(
            "layer_recall",
            srm_report=self._make_srm_report(ep, breached=True),
            now_ts=5501,
            window_marker="w2",
        )
        self.assertTrue(second.triggered)
        self.assertEqual(second.confirmed_windows, ("w1", "w2"))

    # ------------------------------------------------------------------
    # 跨层联合下跌诊断与精准回切
    # ------------------------------------------------------------------

    def test_joint_breach_pending_then_rolls_back_pair_with_diagnostic_ticket(self) -> None:
        """联合下跌连续窗口确认后仅回切诊断定位的交互层对，并签发定位组合与回切结果的诊断单。"""
        report = self._make_joint_report(breached=True, cutoff=5000)
        first = self.switch.evaluate_joint_and_act(report, now_ts=6000, window_marker="w1")
        self.assertEqual(first.action, "PENDING_CONFIRMATION")
        self.assertEqual(first.consecutive_breaches, 1)
        self.assertIsNone(first.diagnostic_ticket)
        self.assertEqual(self.epoch_store.get_active_epoch("layer_recall").status, "ACTIVE")

        second = self.switch.evaluate_joint_and_act(report, now_ts=6300, window_marker="w2")
        self.assertEqual(second.action, "JOINT_ROLLED_BACK")
        self.assertTrue(second.triggered)
        self.assertEqual(second.trigger_source, "CROSS_LAYER_JOINT_BREACH")

        rolled_layers = {d.layer_id for d in second.layer_decisions if d.triggered}
        self.assertEqual(rolled_layers, {"layer_recall", "layer_rank"})
        self.assertEqual(self.epoch_store.get_active_epoch("layer_recall").status, "ROLLED_BACK")
        self.assertEqual(self.epoch_store.get_active_epoch("layer_rank").status, "ROLLED_BACK")

        ticket = second.diagnostic_ticket
        assert ticket is not None
        self.assertEqual(ticket.interaction_layer_a, "layer_recall")
        self.assertEqual(ticket.interaction_bucket_a, "treat")
        self.assertEqual(ticket.interaction_layer_b, "layer_rank")
        self.assertEqual(ticket.interaction_bucket_b, "rank_treat")
        self.assertTrue(ticket.interaction_only)
        self.assertEqual(ticket.confirmed_windows, ("w1", "w2"))
        results_by_layer = {r["layer_id"]: r for r in ticket.rollback_results}
        self.assertEqual(results_by_layer["layer_recall"]["action"], "ROLLED_BACK_TO_BASELINE")
        self.assertEqual(results_by_layer["layer_recall"]["from_epoch"], 1)
        self.assertEqual(results_by_layer["layer_recall"]["to_epoch"], 2)
        self.assertIsNotNone(results_by_layer["layer_recall"]["voucher_id"])
        self.assertIsNotNone(results_by_layer["layer_rank"]["voucher_id"])

    def test_joint_healthy_report_resets_streak_and_keeps_active(self) -> None:
        """联合报告健康时清零连续计数并保持各层活跃。"""
        breached = self._make_joint_report(breached=True, cutoff=5000)
        self.switch.evaluate_joint_and_act(breached, now_ts=6000, window_marker="w1")
        healthy = self._make_joint_report(breached=False, cutoff=5300)
        keep = self.switch.evaluate_joint_and_act(healthy, now_ts=6300, window_marker="w2")
        self.assertEqual(keep.action, "KEEP_ACTIVE")

        again = self.switch.evaluate_joint_and_act(breached, now_ts=6600, window_marker="w3")
        self.assertEqual(again.action, "PENDING_CONFIRMATION")
        self.assertEqual(again.consecutive_breaches, 1)

    def test_joint_stale_report_ignored(self) -> None:
        """联合报告版本与当前 WAL 不一致时按陈旧报告拦截，不得误杀。"""
        report = self._make_joint_report(breached=True, cutoff=5000)
        self.epoch_store.advance_layer_epoch(
            layer_id="layer_rank",
            expected_version=1,
            new_buckets=[
                EpochBucketRule("rank_ctrl", "exp_2", 0.7, True, 100, 9000),
                EpochBucketRule("rank_treat", "exp_2", 0.3, False, 100, 9000),
            ],
            actor="ops",
            reason="rank_update_before_joint_alert",
        )
        decision = self.switch.evaluate_joint_and_act(report, now_ts=6000, window_marker="w1")
        self.assertEqual(decision.action, "STALE_REPORT_IGNORED")
        self.assertFalse(decision.triggered)
        self.assertEqual(self.epoch_store.get_active_epoch("layer_recall").status, "ACTIVE")

    # ------------------------------------------------------------------
    # 回切后受控放量恢复
    # ------------------------------------------------------------------

    def _rollback_recall_layer(self) -> None:
        self.switch.manual_rollback("layer_recall", actor="oncall", reason="breach", now_ts=7000)

    def test_controlled_recovery_restores_weights_stepwise(self) -> None:
        """受控恢复按阶梯逐级放量，最终恢复原权重且每级总权重守恒。"""
        self._rollback_recall_layer()
        started = self.switch.start_recovery("layer_recall", actor="ops", now_ts=7100)
        self.assertEqual(started.action, "RECOVERY_STARTED")
        self.assertEqual(started.restore_fraction, 0.25)
        self.assertEqual(started.layer_status, "RECOVERING")
        self.assertEqual(started.total_steps, 3)

        ep = self.epoch_store.get_active_epoch("layer_recall")
        weights = {b.bucket_id: b.weight for b in ep.buckets}
        self.assertAlmostEqual(weights["treat"], 0.5 * 0.25)
        self.assertAlmostEqual(weights["ctrl"], 0.5 + 0.5 * 0.75)
        self.assertAlmostEqual(sum(weights.values()), 1.0)

        healthy = self._make_srm_report(ep, breached=False)
        step2 = self.switch.advance_recovery(
            "layer_recall", srm_report=healthy, actor="ops", now_ts=7200
        )
        self.assertEqual(step2.action, "RECOVERY_STEP_ADVANCED")
        self.assertEqual(step2.restore_fraction, 0.5)
        self.assertEqual(step2.layer_status, "RECOVERING")

        ep2 = self.epoch_store.get_active_epoch("layer_recall")
        step3 = self.switch.advance_recovery(
            "layer_recall",
            srm_report=self._make_srm_report(ep2, breached=False),
            actor="ops",
            now_ts=7300,
        )
        self.assertEqual(step3.action, "RECOVERY_COMPLETED")
        self.assertEqual(step3.restore_fraction, 1.0)
        self.assertEqual(step3.layer_status, "ACTIVE")

        final_ep = self.epoch_store.get_active_epoch("layer_recall")
        final_weights = {b.bucket_id: b.weight for b in final_ep.buckets}
        self.assertAlmostEqual(final_weights["ctrl"], 0.5)
        self.assertAlmostEqual(final_weights["treat"], 0.5)
        plan = self.switch.state_repo.get_recovery_plan(started.plan_id)
        assert plan is not None
        self.assertEqual(plan.status, "COMPLETED")

    def test_recovery_advance_requires_health_evidence(self) -> None:
        """无新鲜健康证据不得放量推进（防止越权盲放）。"""
        self._rollback_recall_layer()
        self.switch.start_recovery("layer_recall", actor="ops", now_ts=7100)
        rejected = self.switch.advance_recovery("layer_recall", actor="ops", now_ts=7200)
        self.assertEqual(rejected.action, "REJECTED")
        self.assertEqual(rejected.reason, "no_fresh_health_evidence_provided")
        ep = self.epoch_store.get_active_epoch("layer_recall")
        self.assertEqual(ep.status, "RECOVERING")
        weights = {b.bucket_id: b.weight for b in ep.buckets}
        self.assertAlmostEqual(weights["treat"], 0.125)

    def test_recovery_advance_rejects_stale_evidence(self) -> None:
        """携带旧版本摘要的证据不得用于推进恢复阶梯。"""
        self._rollback_recall_layer()
        self.switch.start_recovery("layer_recall", actor="ops", now_ts=7100)
        stale_ep = replace(
            self.epoch_store.get_active_epoch("layer_recall"),
            epoch_version=1,
            config_digest="stale_digest",
        )
        stale_report = self._make_srm_report(stale_ep, breached=False)
        outcome = self.switch.advance_recovery(
            "layer_recall", srm_report=stale_report, actor="ops", now_ts=7200
        )
        self.assertEqual(outcome.action, "STALE_REPORT_IGNORED")
        self.assertEqual(
            self.epoch_store.get_active_epoch("layer_recall").status, "RECOVERING"
        )

    def test_recovery_aborts_to_baseline_on_breach_during_ramp(self) -> None:
        """恢复放量窗口再次击穿时立即中止并回切基线，恢复计划标记中止。"""
        self._rollback_recall_layer()
        started = self.switch.start_recovery("layer_recall", actor="ops", now_ts=7100)
        ep = self.epoch_store.get_active_epoch("layer_recall")
        outcome = self.switch.advance_recovery(
            "layer_recall",
            srm_report=self._make_srm_report(ep, breached=True),
            actor="ops",
            now_ts=7200,
        )
        self.assertEqual(outcome.action, "RECOVERY_ABORTED")
        self.assertEqual(self.epoch_store.get_active_epoch("layer_recall").status, "ROLLED_BACK")
        plan = self.switch.state_repo.get_recovery_plan(started.plan_id)
        assert plan is not None
        self.assertEqual(plan.status, "ABORTED")

    def test_recovery_rejects_non_rolled_back_layer_and_duplicate_start(self) -> None:
        """非回切态层不得启动恢复；同一层不得重复启动进行中的恢复计划。"""
        with self.assertRaises(ValueError):
            self.switch.start_recovery("layer_recall", actor="ops", now_ts=7100)
        self._rollback_recall_layer()
        self.switch.start_recovery("layer_recall", actor="ops", now_ts=7100)
        with self.assertRaises(ValueError):
            self.switch.start_recovery("layer_recall", actor="ops", now_ts=7200)

    def test_one_shot_restore_ladder_rejected_by_policy_validation(self) -> None:
        """恢复阶梯至少两级且末级才为 1.0：机制上禁止越权一次性切回原权重。"""
        with self.assertRaises(ValueError):
            AutoRollbackSwitchService(
                self.epoch_store, RollbackPolicy(recovery_ladder=(1.0,))
            )
        with self.assertRaises(ValueError):
            AutoRollbackSwitchService(
                self.epoch_store, RollbackPolicy(recovery_ladder=(0.5, 0.8))
            )
        with self.assertRaises(ValueError):
            AutoRollbackSwitchService(
                self.epoch_store, RollbackPolicy(recovery_ladder=(0.6, 0.4, 1.0))
            )

    def test_recovery_state_survives_service_restart(self) -> None:
        """恢复计划持久化 WAL：服务重建后仍可凭健康证据继续推进阶梯。"""
        db_backed = AutoRollbackSwitchService(
            self.epoch_store, RollbackPolicy(), database=self.db
        )
        db_backed.manual_rollback("layer_recall", actor="oncall", reason="breach", now_ts=7000)
        started = db_backed.start_recovery("layer_recall", actor="ops", now_ts=7100)
        restarted = AutoRollbackSwitchService(
            self.epoch_store, RollbackPolicy(), database=self.db
        )
        ep = self.epoch_store.get_active_epoch("layer_recall")
        outcome = restarted.advance_recovery(
            "layer_recall",
            srm_report=self._make_srm_report(ep, breached=False),
            actor="ops",
            now_ts=7200,
        )
        self.assertEqual(outcome.action, "RECOVERY_STEP_ADVANCED")
        self.assertEqual(outcome.plan_id, started.plan_id)


if __name__ == "__main__":
    unittest.main()
