"""M5 gmv_guardrail_watch 单元测试（覆盖  防未来窗口事件穿越）。"""

from __future__ import annotations

import unittest

from mall_ab_governor.gmv_guardrail_watch.contracts import (
    CrossLayerMetricEvent,
    GuardrailMetricEvent,
    GuardrailThresholdConfig,
)
from mall_ab_governor.gmv_guardrail_watch.service import GmvGuardrailWatchService
from mall_ab_governor.traffic_epoch_store.contracts import (
    EpochBucketRule,
    TrafficEpochRecord,
)


def _rank_epoch() -> TrafficEpochRecord:
    return TrafficEpochRecord(
        layer_id="layer_home_rank",
        layer_name="商超首页精排层",
        layer_salt="salt_rank",
        total_slots=10000,
        baseline_bucket_id="rank_ctrl",
        epoch_version=1,
        status="ACTIVE",
        config_digest="digest_rank_v1",
        buckets=(
            EpochBucketRule("rank_ctrl", "exp_rank", 0.5, True, 1000, 9000),
            EpochBucketRule("rank_treat", "exp_rank", 0.5, False, 1000, 9000),
        ),
        updated_at=1000,
        updated_by="test",
        reason="init",
    )


class TestGmvGuardrailWatch(unittest.TestCase):
    """验证客单价/加购率护栏统计、严格因果时序截断与去重保护。"""

    def setUp(self) -> None:
        self.epoch = _rank_epoch()
        self.watch = GmvGuardrailWatchService(
            GuardrailThresholdConfig(
                max_aov_drop_ratio=-0.05,
                max_atc_drop_ratio=-0.03,
                min_bucket_exposures=3,
            )
        )

    def test_future_window_events_excluded_exposing_true_gmv_breach(self) -> None:
        """未来窗口大额订单穿越会掩盖客单价暴跌，严格时序截断后必须准确拦截并触发护栏告警。"""
        cutoff_ts = 5000
        events = [
            GuardrailMetricEvent("c1", "layer_home_rank", "rank_ctrl", "u1", 2000, 3000, 15000, True, True),
            GuardrailMetricEvent("c2", "layer_home_rank", "rank_ctrl", "u2", 2100, 3100, 15000, True, True),
            GuardrailMetricEvent("c3", "layer_home_rank", "rank_ctrl", "u3", 2200, 3200, 15000, True, True),
            GuardrailMetricEvent("t1", "layer_home_rank", "rank_treat", "u4", 2000, 3000, 9000, True, True),
            GuardrailMetricEvent("t2", "layer_home_rank", "rank_treat", "u5", 2100, 3100, 9000, True, True),
            GuardrailMetricEvent("t3", "layer_home_rank", "rank_treat", "u6", 2200, 3200, 9000, True, True),
            # 未来窗口事件（event_ts > cutoff_ts）：若未截断会把实验组客单价拉高到 24250 从而掩盖跌落
            GuardrailMetricEvent("t_future", "layer_home_rank", "rank_treat", "u7", 2300, 7500, 70000, True, True),
        ]
        naive_treat_aov = sum(
            e.order_amount_cents for e in events if e.bucket_id == "rank_treat"
        ) / 4.0
        self.assertGreater(naive_treat_aov, 15000.0)

        report = self.watch.evaluate_layer(self.epoch, events, decision_cutoff_ts=cutoff_ts)
        self.assertTrue(report.breached)
        self.assertEqual(report.status, "GUARDRAIL_BREACH")
        self.assertEqual(report.future_leakage_rejected, 1)
        self.assertEqual(report.accepted_events, 6)
        self.assertEqual(report.breached_buckets, ("rank_treat",))
        treat_m = next(m for m in report.bucket_metrics if m.bucket_id == "rank_treat")
        self.assertAlmostEqual(treat_m.aov_cents, 9000.0)
        self.assertTrue(treat_m.aov_breached)

    def test_pre_exposure_orders_rejected(self) -> None:
        """早于曝光时间（event_ts < exposure_ts）的历史订单不能误归因至实验桶。"""
        events = [
            GuardrailMetricEvent("p1", "layer_home_rank", "rank_ctrl", "u1", 3000, 2500, 20000, True, True),
            GuardrailMetricEvent("p2", "layer_home_rank", "rank_ctrl", "u2", 3000, 3500, 10000, True, True),
        ]
        audit = self.watch.audit_temporal_leakage("layer_home_rank", events, decision_cutoff_ts=5000)
        self.assertEqual(audit["pre_exposure_rejected"], 1)
        self.assertEqual(audit["accepted_events"], 1)

    def test_healthy_treatment_passes_both_aov_and_atc_guardrails(self) -> None:
        """客单价与加购率均高于或接近基线时，护栏保持 OK 状态。"""
        events = [
            GuardrailMetricEvent("c1", "layer_home_rank", "rank_ctrl", "u1", 1000, 1500, 10000, True, True),
            GuardrailMetricEvent("c2", "layer_home_rank", "rank_ctrl", "u2", 1000, 1500, 10000, True, True),
            GuardrailMetricEvent("c3", "layer_home_rank", "rank_ctrl", "u3", 1000, 1500, 0, False, False),
            GuardrailMetricEvent("t1", "layer_home_rank", "rank_treat", "u4", 1000, 1500, 10500, True, True),
            GuardrailMetricEvent("t2", "layer_home_rank", "rank_treat", "u5", 1000, 1500, 10200, True, True),
            GuardrailMetricEvent("t3", "layer_home_rank", "rank_treat", "u6", 1000, 1500, 0, True, False),
        ]
        report = self.watch.evaluate_layer(self.epoch, events, decision_cutoff_ts=4000)
        self.assertFalse(report.breached)
        self.assertEqual(report.status, "OK")
        self.assertEqual(report.breached_buckets, ())

    def test_add_to_cart_rate_drop_triggers_atc_guardrail_breach(self) -> None:
        """即使客单价未跌，加购率相对基线大幅下滑仍应触发 atc_breached 护栏击穿。"""
        events = [
            GuardrailMetricEvent("c1", "layer_home_rank", "rank_ctrl", "u1", 1000, 1500, 10000, True, True),
            GuardrailMetricEvent("c2", "layer_home_rank", "rank_ctrl", "u2", 1000, 1500, 10000, True, True),
            GuardrailMetricEvent("c3", "layer_home_rank", "rank_ctrl", "u3", 1000, 1500, 10000, True, True),
            GuardrailMetricEvent("t1", "layer_home_rank", "rank_treat", "u4", 1000, 1500, 10500, True, True),
            GuardrailMetricEvent("t2", "layer_home_rank", "rank_treat", "u5", 1000, 1500, 0, False, False),
            GuardrailMetricEvent("t3", "layer_home_rank", "rank_treat", "u6", 1000, 1500, 0, False, False),
        ]
        report = self.watch.evaluate_layer(self.epoch, events, decision_cutoff_ts=4000)
        self.assertTrue(report.breached)
        treat_m = next(m for m in report.bucket_metrics if m.bucket_id == "rank_treat")
        self.assertFalse(treat_m.aov_breached)
        self.assertTrue(treat_m.atc_breached)

    def test_duplicate_events_deduplicated_and_empty_returns_insufficient(self) -> None:
        """重复 event_id 仅计入一次；全部事件被过滤后安全返回 INSUFFICIENT_SAMPLE。"""
        dup_events = [
            GuardrailMetricEvent("dup_1", "layer_home_rank", "rank_ctrl", "u1", 1000, 1500, 10000, True, True),
            GuardrailMetricEvent("dup_1", "layer_home_rank", "rank_ctrl", "u1", 1000, 1500, 10000, True, True),
        ]
        rep = self.watch.evaluate_layer(self.epoch, dup_events, decision_cutoff_ts=4000)
        self.assertEqual(rep.accepted_events, 1)
        self.assertEqual(rep.duplicate_event_rejected, 1)

        rep_empty = self.watch.evaluate_layer(self.epoch, [], decision_cutoff_ts=4000)
        self.assertEqual(rep_empty.status, "INSUFFICIENT_SAMPLE")
        self.assertFalse(rep_empty.breached)

    def test_negative_order_amount_rejected(self) -> None:
        """负订单金额属于脏数据，校验阶段必须拒绝。"""
        bad = [
            GuardrailMetricEvent("neg_1", "layer_home_rank", "rank_ctrl", "u1", 1000, 1500, -500, True, True)
        ]
        with self.assertRaises(ValueError):
            self.watch.evaluate_layer(self.epoch, bad, decision_cutoff_ts=4000)


def _recall_epoch() -> TrafficEpochRecord:
    return TrafficEpochRecord(
        layer_id="layer_home_recall",
        layer_name="商超首页召回层",
        layer_salt="salt_recall",
        total_slots=10000,
        baseline_bucket_id="recall_ctrl",
        epoch_version=1,
        status="ACTIVE",
        config_digest="digest_recall_v1",
        buckets=(
            EpochBucketRule("recall_ctrl", "exp_recall", 0.5, True, 1000, 9000),
            EpochBucketRule("recall_treat", "exp_recall", 0.5, False, 1000, 9000),
        ),
        updated_at=1000,
        updated_by="test",
        reason="init",
    )


def _joint_event(
    event_id: str,
    recall_bucket: str,
    rank_bucket: str,
    amount: int,
    exposure_ts: int = 2000,
    event_ts: int = 3000,
    added_to_cart: bool = True,
) -> CrossLayerMetricEvent:
    return CrossLayerMetricEvent(
        event_id=event_id,
        assignments={
            "layer_home_recall": recall_bucket,
            "layer_home_rank": rank_bucket,
        },
        shopper_id=f"shopper_{event_id}",
        exposure_ts=exposure_ts,
        event_ts=event_ts,
        order_amount_cents=amount,
        added_to_cart=added_to_cart,
        ordered=amount > 0,
    )


class TestCrossLayerJointGuardrail(unittest.TestCase):
    """验证跨层联合护栏诊断：定位单层孤立评估漏检的策略叠加交互下跌。"""

    def setUp(self) -> None:
        self.epochs = [_recall_epoch(), _rank_epoch()]
        self.watch = GmvGuardrailWatchService(
            GuardrailThresholdConfig(
                max_aov_drop_ratio=-0.05,
                max_atc_drop_ratio=-0.03,
                min_bucket_exposures=3,
            )
        )

    def _build_interaction_events(self) -> list[CrossLayerMetricEvent]:
        events: list[CrossLayerMetricEvent] = []
        # 双基线 cell：AOV 15000
        for i in range(6):
            events.append(_joint_event(f"base_{i}", "recall_ctrl", "rank_ctrl", 15000))
        # 单处理与基线组合 cell：全部健康
        for i in range(3):
            events.append(_joint_event(f"rt_{i}", "recall_treat", "rank_ctrl", 15000))
            events.append(_joint_event(f"tr_{i}", "recall_ctrl", "rank_treat", 15000))
        # 联合 cell：AOV 14000（联合跌 6.67% 击穿；两侧边际仅跌约 3.8% 不击穿）
        for i in range(4):
            events.append(_joint_event(f"joint_{i}", "recall_treat", "rank_treat", 14000))
        return events

    def test_interaction_decline_detected_when_isolated_marginals_healthy(self) -> None:
        """召回×精排策略叠加导致联合 cell 客单价击穿，而各层边际（孤立评估口径）均未击穿。"""
        events = self._build_interaction_events()
        report = self.watch.evaluate_cross_layer(
            self.epochs, events, decision_cutoff_ts=5000
        )
        self.assertEqual(report.status, "JOINT_INTERACTION_BREACH")
        self.assertTrue(report.breached)
        self.assertEqual(len(report.findings), 1)

        finding = report.findings[0]
        combo = {
            (finding.layer_a, finding.bucket_a),
            (finding.layer_b, finding.bucket_b),
        }
        self.assertEqual(
            combo,
            {
                ("layer_home_recall", "recall_treat"),
                ("layer_home_rank", "rank_treat"),
            },
        )
        self.assertAlmostEqual(finding.joint_aov_delta_ratio, -1.0 / 15.0, places=6)
        self.assertAlmostEqual(finding.marginal_a_aov_delta_ratio, -2.0 / 52.5, places=6)
        self.assertAlmostEqual(finding.marginal_b_aov_delta_ratio, -2.0 / 52.5, places=6)
        self.assertTrue(finding.aov_breached)
        self.assertTrue(finding.interaction_only)

        # 同一批数据按单层孤立评估确实查不出下跌（复现线上漏检场景）
        single_layer_events = [
            GuardrailMetricEvent(
                ev.event_id, "layer_home_recall",
                ev.assignments["layer_home_recall"], ev.shopper_id,
                ev.exposure_ts, ev.event_ts, ev.order_amount_cents,
                ev.added_to_cart, ev.ordered,
            )
            for ev in events
        ]
        isolated = self.watch.evaluate_layer(
            self.epochs[0], single_layer_events, decision_cutoff_ts=5000
        )
        self.assertFalse(isolated.breached)

    def test_joint_evaluation_rejects_future_and_pre_exposure_events(self) -> None:
        """联合评估同样执行严格因果时序截断：未来穿越与曝光前事件均被拦截。"""
        events = self._build_interaction_events()
        events.append(
            _joint_event("future_leak", "recall_treat", "rank_treat", 99000, event_ts=9999)
        )
        events.append(
            _joint_event("pre_exposure", "recall_treat", "rank_treat", 88000, exposure_ts=4500, event_ts=3000)
        )
        report = self.watch.evaluate_cross_layer(
            self.epochs, events, decision_cutoff_ts=5000
        )
        self.assertEqual(report.future_leakage_rejected, 1)
        self.assertEqual(report.pre_exposure_rejected, 1)
        finding = report.findings[0]
        self.assertAlmostEqual(finding.joint_aov_delta_ratio, -1.0 / 15.0, places=6)

    def test_joint_healthy_cells_report_ok(self) -> None:
        """所有联合 cell 均健康时联合报告为 OK 且不产生诊断 finding。"""
        events: list[CrossLayerMetricEvent] = []
        for i in range(4):
            events.append(_joint_event(f"base_{i}", "recall_ctrl", "rank_ctrl", 15000))
            events.append(_joint_event(f"rt_{i}", "recall_treat", "rank_ctrl", 15100))
            events.append(_joint_event(f"tr_{i}", "recall_ctrl", "rank_treat", 14900))
            events.append(_joint_event(f"joint_{i}", "recall_treat", "rank_treat", 15050))
        report = self.watch.evaluate_cross_layer(
            self.epochs, events, decision_cutoff_ts=5000
        )
        self.assertEqual(report.status, "OK")
        self.assertFalse(report.breached)
        self.assertEqual(report.findings, ())

    def test_joint_empty_events_insufficient_sample(self) -> None:
        """无因果有效跨层事件时安全返回 INSUFFICIENT_SAMPLE。"""
        report = self.watch.evaluate_cross_layer(
            self.epochs, [], decision_cutoff_ts=5000
        )
        self.assertEqual(report.status, "INSUFFICIENT_SAMPLE")
        self.assertFalse(report.breached)

    def test_joint_unknown_layer_pair_rejected(self) -> None:
        """指定未注册的层对时立即报错，防止对错层组合做联合诊断。"""
        with self.assertRaises(KeyError):
            self.watch.evaluate_cross_layer(
                self.epochs,
                [],
                decision_cutoff_ts=5000,
                layer_pairs=[("layer_home_recall", "layer_ghost")],
            )


if __name__ == "__main__":
    unittest.main()
