"""M1 shopper_hash_router 单元测试（覆盖  与 ）。"""

from __future__ import annotations

import math
import unittest

from mall_ab_governor.shopper_hash_router.contracts import BucketQuotaSpec, ShopperIdentity
from mall_ab_governor.shopper_hash_router.service import ShopperHashRouterService


class TestShopperHashRouter(unittest.TestCase):
    """验证确定性加盐分桶、最大余额法配额守恒与数值稳定对数似然计算。"""

    def setUp(self) -> None:
        self.router = ShopperHashRouterService(default_total_slots=10000)

    def test_largest_remainder_exact_slot_conservation(self) -> None:
        """验证不可整除三等分权重在最大余额法下严格守恒总槽位 10000，避免朴素截断丢失槽位。"""
        specs = [
            BucketQuotaSpec(bucket_id="arm_c", experiment_id="exp_tri", weight=1.0, is_baseline=True),
            BucketQuotaSpec(bucket_id="arm_a", experiment_id="exp_tri", weight=1.0),
            BucketQuotaSpec(bucket_id="arm_b", experiment_id="exp_tri", weight=1.0),
        ]
        # 朴素截断反例: int(10000 * (1/3)) * 3 == 9999 != 10000
        naive_truncated_sum = sum(int(10000 * (1.0 / 3.0)) for _ in specs)
        self.assertEqual(naive_truncated_sum, 9999)

        plan = self.router.build_quota_plan("layer_tri", specs, total_slots=10000)
        conservation = self.router.verify_slot_conservation(plan)
        self.assertTrue(conservation["conserved"])
        self.assertEqual(plan.exact_slot_sum, 10000)
        self.assertEqual(plan.remainder_distributed, 1)
        counts = {alloc.bucket_id: alloc.slot_count for alloc in plan.allocations}
        # 确定性字典序破平局：arm_a 获得多出的 1 个余数槽位
        self.assertEqual(counts["arm_a"], 3334)
        self.assertEqual(counts["arm_b"], 3333)
        self.assertEqual(counts["arm_c"], 3333)
        self.assertEqual(sum(counts.values()), 10000)

    def test_stable_log_softmax_extreme_logits_no_overflow(self) -> None:
        """极端大/小 logits 经 log-sum-exp 平移后不触发 math.exp OverflowError 且归一化守恒。"""
        extreme_logits = [1400.0, 1399.0, -1200.0]
        with self.assertRaises(OverflowError):
            _ = [math.exp(v) for v in extreme_logits]

        log_probs = self.router.evaluate_prior_log_softmax(extreme_logits)
        self.assertTrue(all(math.isfinite(lp) for lp in log_probs))
        prob_sum = sum(math.exp(lp) for lp in log_probs)
        self.assertAlmostEqual(prob_sum, 1.0, places=10)
        self.assertGreater(log_probs[0], log_probs[1])
        self.assertGreater(log_probs[1], log_probs[2])

    def test_log_likelihood_guards_zero_probability_arm(self) -> None:
        """0 权重停用桶若存在异常观测计数，对数似然钳制极小值而不抛 ValueError。"""
        specs = [
            BucketQuotaSpec(bucket_id="base", experiment_id="exp_z", weight=1.0, is_baseline=True),
            BucketQuotaSpec(bucket_id="disabled", experiment_id="exp_z", weight=0.0),
        ]
        plan = self.router.build_quota_plan("layer_zero_arm", specs, total_slots=1000)
        ll_summary = self.router.evaluate_observed_log_likelihood(
            plan, {"base": 998, "disabled": 2}
        )
        self.assertTrue(math.isfinite(ll_summary["log_likelihood"]))
        self.assertLess(ll_summary["log_likelihood"], -50.0)
        self.assertTrue(ll_summary["conserved"])

    def test_deterministic_salted_routing_and_device_fallback(self) -> None:
        """相同会员 ID 与盐值重复路由结果完全一致；无会员 ID 时自动降级使用 device_id。"""
        specs = [
            BucketQuotaSpec(bucket_id="ctrl", experiment_id="exp_1", weight=0.5, is_baseline=True, prior_logit=0.0),
            BucketQuotaSpec(bucket_id="treat", experiment_id="exp_1", weight=0.5, prior_logit=0.25),
        ]
        plan = self.router.build_quota_plan("layer_det", specs, total_slots=10000)

        id_shopper = ShopperIdentity("req1", "mbr_888", "dev_01", "store_01", 1741000100)
        d1 = self.router.route_request(id_shopper, "salt_v1", plan)
        d2 = self.router.route_request(id_shopper, "salt_v1", plan)
        self.assertEqual(d1.hash_slot, d2.hash_slot)
        self.assertEqual(d1.bucket_id, d2.bucket_id)
        self.assertEqual(d1.key_source, "shopper_id")

        id_guest = ShopperIdentity("req2", "", "dev_guest_77", "store_01", 1741000100)
        d_guest = self.router.route_request(id_guest, "salt_v1", plan)
        self.assertEqual(d_guest.key_source, "device_id")
        self.assertEqual(d_guest.routing_key, "device:dev_guest_77")

    def test_distinct_layer_salts_decorrelate_hash_slots(self) -> None:
        """不同实验层使用不同盐值时，同一批会员的哈希槽位分布应显著去相关。"""
        slots_a = [self.router.hash_slot_for(f"shopper:u_{i}", "salt_recall_a") for i in range(200)]
        slots_b = [self.router.hash_slot_for(f"shopper:u_{i}", "salt_rank_b") for i in range(200)]
        collisions = sum(1 for a, b in zip(slots_a, slots_b) if a == b)
        self.assertLess(collisions, 5)

    def test_invalid_weights_and_empty_identity_rejected(self) -> None:
        """负权重、重复桶 ID、非有限 logit 及缺失双 ID 均应明确拒绝。"""
        with self.assertRaises(ValueError):
            self.router.build_quota_plan(
                "layer_bad",
                [BucketQuotaSpec("b1", "e1", -0.2, True), BucketQuotaSpec("b2", "e1", 1.0)],
            )
        with self.assertRaises(ValueError):
            self.router.evaluate_prior_log_softmax([1.0, float("nan")])
        bad_id = ShopperIdentity("req_empty", "", "", "store_01", 1741000100)
        with self.assertRaises(ValueError):
            bad_id.resolve_routing_key()


if __name__ == "__main__":
    unittest.main()
