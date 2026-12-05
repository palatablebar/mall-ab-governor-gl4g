"""M4 srm_chi_detector 单元测试（覆盖  与 ）。"""

from __future__ import annotations

import math
import unittest

from mall_ab_governor.srm_chi_detector.service import SrmChiDetectorService
from mall_ab_governor.traffic_epoch_store.contracts import (
    EpochBucketRule,
    TrafficEpochRecord,
)


def _make_epoch(weights: dict[str, float]) -> TrafficEpochRecord:
    rules = tuple(
        EpochBucketRule(
            bucket_id=bid,
            experiment_id="exp_srm",
            weight=w,
            is_baseline=(idx == 0),
            start_ts=0,
            end_ts=9999999999,
        )
        for idx, (bid, w) in enumerate(weights.items())
    )
    return TrafficEpochRecord(
        layer_id="layer_srm_test",
        layer_name="SRM测试层",
        layer_salt="salt_srm",
        total_slots=10000,
        baseline_bucket_id=rules[0].bucket_id,
        epoch_version=1,
        status="ACTIVE",
        config_digest="digest_v1",
        buckets=rules,
        updated_at=1000,
        updated_by="test",
        reason="init",
    )


class TestSrmChiDetector(unittest.TestCase):
    """验证 SRM 卡方检验、零样本/空配额除零保护与 Welford 稳定方差。"""

    def setUp(self) -> None:
        self.detector = SrmChiDetectorService(alpha=0.001, min_samples=30)

    def test_balanced_traffic_passes_srm_check(self) -> None:
        """与期望配额一致的观测样本应通过卡方检验且 breached=False。"""
        ep = _make_epoch({"ctrl": 0.5, "treat_a": 0.25, "treat_b": 0.25})
        rep = self.detector.evaluate_layer(
            ep, {"ctrl": 5010, "treat_a": 2495, "treat_b": 2495}
        )
        self.assertFalse(rep.breached)
        self.assertEqual(rep.status, "OK")
        self.assertEqual(rep.degrees_of_freedom, 2)
        self.assertGreater(rep.p_value, 0.5)

    def test_severe_skew_triggers_srm_breach(self) -> None:
        """显著偏离期望比例的样本应被识别为 SRM_BREACH 且 p_value < alpha。"""
        ep = _make_epoch({"ctrl": 0.5, "treat_a": 0.25, "treat_b": 0.25})
        rep = self.detector.evaluate_layer(
            ep, {"ctrl": 6100, "treat_a": 1950, "treat_b": 1950}
        )
        self.assertTrue(rep.breached)
        self.assertEqual(rep.status, "SRM_BREACH")
        self.assertLess(rep.p_value, 0.001)
        self.assertGreater(rep.chi2_stat, 400.0)

    def test_zero_sample_and_empty_bucket_no_zero_division(self) -> None:
        """观测总样本为 0 或空字典时不抛出 ZeroDivisionError，安全返回 INSUFFICIENT_SAMPLE。"""
        ep = _make_epoch({"ctrl": 0.5, "treat": 0.5})
        rep_zero = self.detector.evaluate_layer(ep, {"ctrl": 0, "treat": 0})
        self.assertFalse(rep_zero.breached)
        self.assertEqual(rep_zero.status, "INSUFFICIENT_SAMPLE")
        self.assertEqual(rep_zero.chi2_stat, 0.0)
        self.assertEqual(rep_zero.p_value, 1.0)

        rep_empty = self.detector.evaluate_layer(ep, {})
        self.assertEqual(rep_empty.status, "INSUFFICIENT_SAMPLE")

    def test_zero_quota_bucket_traffic_leakage_detected_without_div_zero(self) -> None:
        """配额为 0 的停用/回切桶出现泄漏流量时，不除零崩溃且明确上报 ZERO_QUOTA_LEAKAGE。"""
        ep = _make_epoch({"ctrl": 1.0, "disabled_arm": 0.0})
        rep = self.detector.evaluate_layer(ep, {"ctrl": 995, "disabled_arm": 5})
        self.assertTrue(rep.breached)
        self.assertEqual(rep.status, "ZERO_QUOTA_LEAKAGE")
        self.assertEqual(rep.leaked_buckets, ("disabled_arm",))
        self.assertEqual(rep.p_value, 0.0)

    def test_welford_stable_variance_resists_catastrophic_cancellation(self) -> None:
        """在 1e9 量级基准偏移下，Welford 稳定方差避免 E[X^2]-E[X]^2 灾难性相消误差。"""
        base = 1e9
        offsets = [1.0, 2.0, 3.0, 4.0, 5.0]
        shifted = [base + x for x in offsets]

        # 朴素公式 E[X^2] - (E[X])^2 在 float64 下产生严重失真
        naive_mean = sum(shifted) / len(shifted)
        naive_var = (sum(x * x for x in shifted) / len(shifted)) - (naive_mean * naive_mean)
        self.assertGreater(abs(naive_var - 2.0), 1.0)

        summary = self.detector.compute_dispersion("ctrl", shifted)
        # 样本方差精确值 = 2.5，总体方差 = 2.0
        self.assertAlmostEqual(summary.variance, 2.5, places=6)
        self.assertAlmostEqual(summary.std_dev, math.sqrt(2.5), places=6)
        self.assertGreaterEqual(summary.variance, 0.0)

    def test_chan_parallel_shard_merge_matches_single_pass(self) -> None:
        """Chan 分片并行归约与单遍全量 Welford 计算结果一致。"""
        full = [1e9 + 0.1, 1e9 + 0.4, 1e9 + 0.9, 1e9 + 1.6, 1e9 + 2.5, 1e9 + 3.6]
        single = self.detector.compute_dispersion("arm", full)
        merged = self.detector.merge_dispersions("arm", [full[:3], full[3:]])
        self.assertEqual(single.sample_count, merged.sample_count)
        self.assertAlmostEqual(single.mean, merged.mean, places=6)
        self.assertAlmostEqual(single.variance, merged.variance, places=6)

    def test_chi2_survival_pvalue_accuracy_for_multiple_dfs(self) -> None:
        """验证自由度 1、2、4 下的卡方右尾概率精度。"""
        self.assertAlmostEqual(self.detector.pvalue_for_chi2(3.8414588, 1), 0.05, places=4)
        self.assertAlmostEqual(self.detector.pvalue_for_chi2(5.9914645, 2), 0.05, places=4)
        self.assertAlmostEqual(self.detector.pvalue_for_chi2(9.4877290, 4), 0.05, places=4)


if __name__ == "__main__":
    unittest.main()
