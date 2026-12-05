"""M2 ortho_layer_matrix 单元测试（覆盖  与跨层正交传播）。"""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from mall_ab_governor.core.ab_wal_db import AbWalDatabase
from mall_ab_governor.ortho_layer_matrix.contracts import (
    CrossLayerContaminationError,
    WindowOverlapConflictError,
)
from mall_ab_governor.ortho_layer_matrix.service import OrthoLayerMatrixService
from mall_ab_governor.shopper_hash_router.contracts import ShopperIdentity
from mall_ab_governor.shopper_hash_router.service import ShopperHashRouterService
from mall_ab_governor.traffic_epoch_store.contracts import EpochBucketRule
from mall_ab_governor.traffic_epoch_store.service import TrafficEpochStoreService


class TestOrthoLayerMatrix(unittest.TestCase):
    """验证多层正交矩阵、防跨层盐值污染、重叠生效窗拦截与缓存同步。"""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db = AbWalDatabase(Path(self._tmp.name) / "ortho.db")
        self.epoch_store = TrafficEpochStoreService(self.db)
        self.hash_router = ShopperHashRouterService(default_total_slots=10000)
        self.matrix = OrthoLayerMatrixService(self.epoch_store, self.hash_router)

        self.epoch_store.bootstrap_layer_spec(
            layer_id="layer_recall",
            layer_name="召回层",
            layer_salt="salt_recall_unique",
            total_slots=10000,
            baseline_bucket_id="r_ctrl",
            buckets=[
                EpochBucketRule("r_ctrl", "exp_r1", 0.5, True, 1000, 5000),
                EpochBucketRule("r_treat", "exp_r1", 0.5, False, 1000, 5000),
            ],
        )
        self.epoch_store.bootstrap_layer_spec(
            layer_id="layer_rank",
            layer_name="精排层",
            layer_salt="salt_rank_unique",
            total_slots=10000,
            baseline_bucket_id="k_ctrl",
            buckets=[
                EpochBucketRule("k_ctrl", "exp_k1", 0.5, True, 1000, 5000),
                EpochBucketRule("k_treat", "exp_k1", 0.5, False, 1000, 5000),
            ],
        )

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_overlapping_experiment_windows_blocked(self) -> None:
        """同一互斥层内不同实验的重叠生效时间窗 [1000, 3000) 与 [2500, 4000) 必须被拦截。"""
        self.epoch_store.advance_layer_epoch(
            layer_id="layer_recall",
            expected_version=1,
            new_buckets=[
                EpochBucketRule("r_ctrl", "exp_r1", 0.5, True, 1000, 3000),
                EpochBucketRule("r_treat", "exp_r2_conflict", 0.5, False, 2500, 4000),
            ],
            actor="tester",
            reason="inject_window_overlap",
        )
        report = self.matrix.audit_orthogonality()
        self.assertFalse(report.orthogonality_ok)
        self.assertEqual(len(report.window_conflicts), 1)
        self.assertEqual(report.window_conflicts[0].overlap_start, 2500)
        self.assertEqual(report.window_conflicts[0].overlap_end, 3000)

        req = ShopperIdentity("req_ov", "mbr_1", "dev_1", "store_1", 2600)
        with self.assertRaises(WindowOverlapConflictError):
            self.matrix.assign_request(req, enforce_guards=True)

    def test_adjacent_half_open_windows_allowed(self) -> None:
        """相邻半开时间窗 [1000, 2000) 与 [2000, 3000) 不重叠，不应误报冲突。"""
        self.epoch_store.advance_layer_epoch(
            layer_id="layer_recall",
            expected_version=1,
            new_buckets=[
                EpochBucketRule("r_ctrl", "exp_r_early", 0.5, True, 1000, 2000),
                EpochBucketRule("r_treat", "exp_r_next", 0.5, False, 2000, 3000),
            ],
            actor="tester",
            reason="adjacent_windows",
        )
        report = self.matrix.audit_orthogonality()
        self.assertTrue(report.orthogonality_ok)
        self.assertEqual(len(report.window_conflicts), 0)

    def test_cross_layer_duplicate_salt_contamination_blocked(self) -> None:
        """不同正交层复用相同哈希盐会引发跨层 100% 流量污染，审计与分流均须拦截。"""
        self.epoch_store.advance_layer_epoch(
            layer_id="layer_rank",
            expected_version=1,
            new_buckets=[
                EpochBucketRule("k_ctrl", "exp_k1", 0.5, True, 1000, 5000),
                EpochBucketRule("k_treat", "exp_k1", 0.5, False, 1000, 5000),
            ],
            actor="tester",
            reason="inject_duplicate_salt",
            new_salt="salt_recall_unique",
        )
        report = self.matrix.audit_orthogonality()
        self.assertFalse(report.orthogonality_ok)
        self.assertIn("salt_recall_unique", report.duplicate_salts)

        req = ShopperIdentity("req_dup", "mbr_2", "dev_2", "store_1", 2000)
        with self.assertRaises(CrossLayerContaminationError):
            self.matrix.assign_request(req, enforce_guards=True)

    def test_empirical_orthogonality_low_cramers_v_across_layers(self) -> None:
        """在 400 名独立会员样本上，不同盐值的召回层与精排层应保持低 Cramér's V 正交独立性。"""
        samples = [
            ShopperIdentity(f"r_{i}", f"mbr_{i}", f"dev_{i}", "store_01", 2000)
            for i in range(400)
        ]
        report = self.matrix.audit_orthogonality(sample_identities=samples, strict=True)
        self.assertTrue(report.orthogonality_ok)
        self.assertLess(report.max_cramers_v, 0.15)

    def test_expired_timestamp_falls_back_safely_to_baseline(self) -> None:
        """请求时间戳落在全部桶生效窗外时，安全回落到该层基线桶并标记 active_at_request_ts=False。"""
        req = ShopperIdentity("req_expired", "mbr_9", "dev_9", "store_1", 99999)
        verdict = self.matrix.assign_request(req)
        self.assertEqual(len(verdict.layer_decisions), 2)
        for entry in verdict.layer_decisions:
            self.assertFalse(entry.active_at_request_ts)
            self.assertTrue(entry.is_baseline)

    def test_epoch_commit_invalidates_matrix_routing_cache_and_updates_verdict(self) -> None:
        """M3 版本推进后，M2 路由缓存失效并在新版本上输出更新后的分流与摘要。"""
        req = ShopperIdentity("req_cache", "mbr_42", "dev_42", "store_1", 2000)
        v1 = self.matrix.assign_request(req)
        v2 = self.matrix.assign_request(req)
        self.assertTrue(all(d.cache_hit for d in v2.layer_decisions))

        self.epoch_store.rollback_layer_to_baseline("layer_recall", 1, "tester", "test_rb")
        v3 = self.matrix.assign_request(req)
        recall_entry = next(d for d in v3.layer_decisions if d.layer_id == "layer_recall")
        self.assertEqual(recall_entry.epoch_version, 2)
        self.assertEqual(recall_entry.bucket_id, "r_ctrl")
        self.assertFalse(recall_entry.cache_hit)
        self.assertNotEqual(v1.layer_snapshot_digest, v3.layer_snapshot_digest)


if __name__ == "__main__":
    unittest.main()
