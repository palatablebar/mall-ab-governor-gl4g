"""M5 gmv_guardrail_watch 单元测试（覆盖  防未来窗口事件穿越）。"""

from __future__ import annotations

import unittest

from mall_ab_governor.gmv_guardrail_watch.contracts import (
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


if __name__ == "__main__":
    unittest.main()
