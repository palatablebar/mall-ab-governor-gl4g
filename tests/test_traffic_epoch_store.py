"""M3 traffic_epoch_store 单元测试（覆盖  与 ）。"""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from mall_ab_governor.core.ab_wal_db import AbWalDatabase
from mall_ab_governor.traffic_epoch_store.contracts import (
    EpochBucketRule,
    StaleEpochConflictError,
)
from mall_ab_governor.traffic_epoch_store.service import TrafficEpochStoreService


class TestTrafficEpochStore(unittest.TestCase):
    """验证 SQLite WAL 持久化、乐观锁并发冲突拒绝与配置摘要缓存失效。"""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmp.name) / "epoch_store.db"
        self.db = AbWalDatabase(self.db_path)
        self.store = TrafficEpochStoreService(self.db)
        self.store.bootstrap_layer_spec(
            layer_id="layer_home_recall",
            layer_name="召回正交层",
            layer_salt="salt_r_1",
            total_slots=10000,
            baseline_bucket_id="ctrl",
            buckets=[
                EpochBucketRule("ctrl", "exp_1", 0.5, True, 100, 9000),
                EpochBucketRule("treat", "exp_1", 0.5, False, 100, 9000),
            ],
            now_ts=1000,
        )

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_wal_journal_mode_enabled_and_bootstrap_idempotent(self) -> None:
        """验证 SQLite 处于 WAL 模式且重复 bootstrap 不会覆盖已有版本。"""
        self.assertEqual(self.db.journal_mode(), "wal")
        again = self.store.bootstrap_layer_spec(
            layer_id="layer_home_recall",
            layer_name="召回正交层",
            layer_salt="salt_other",
            total_slots=10000,
            baseline_bucket_id="ctrl",
            buckets=[EpochBucketRule("ctrl", "exp_1", 1.0, True, 100, 9000)],
        )
        self.assertEqual(again.epoch_version, 1)
        self.assertEqual(again.layer_salt, "salt_r_1")

    def test_optimistic_lock_rejects_stale_epoch_write(self) -> None:
        """版本推进后，携带过期版本号的并发写入必须抛出 StaleEpochConflictError。"""
        updated, _ = self.store.advance_layer_epoch(
            layer_id="layer_home_recall",
            expected_version=1,
            new_buckets=[
                EpochBucketRule("ctrl", "exp_1", 0.7, True, 100, 9000),
                EpochBucketRule("treat", "exp_1", 0.3, False, 100, 9000),
            ],
            actor="writer_a",
            reason="ramp_down_treatment",
            now_ts=1100,
        )
        self.assertEqual(updated.epoch_version, 2)

        with self.assertRaises(StaleEpochConflictError) as ctx:
            self.store.advance_layer_epoch(
                layer_id="layer_home_recall",
                expected_version=1,
                new_buckets=[
                    EpochBucketRule("ctrl", "exp_1", 0.2, True, 100, 9000),
                    EpochBucketRule("treat", "exp_1", 0.8, False, 100, 9000),
                ],
                actor="stale_writer_b",
                reason="stale_overwrite_attempt",
                now_ts=1105,
            )
        self.assertEqual(ctx.exception.expected_version, 1)
        self.assertEqual(ctx.exception.actual_version, 2)
        persisted = self.store.get_active_epoch("layer_home_recall")
        self.assertEqual(persisted.epoch_version, 2)
        self.assertAlmostEqual(persisted.expected_ratio_map()["ctrl"], 0.7)

    def test_config_digest_cache_invalidation_on_commit(self) -> None:
        """配置版本提交或摘要变化后，派生缓存必须立即失效并重算新摘要产物。"""
        ep1 = self.store.get_active_epoch("layer_home_recall")
        build_calls = []

        def _builder(rec):
            build_calls.append((rec.epoch_version, rec.config_digest))
            return {"version": rec.epoch_version, "digest": rec.config_digest}

        val1, hit1 = self.store.get_cached_artifact(ep1, _builder)
        val2, hit2 = self.store.get_cached_artifact(ep1, _builder)
        self.assertFalse(hit1)
        self.assertTrue(hit2)
        self.assertEqual(val1, val2)

        ep2, inv = self.store.advance_layer_epoch(
            layer_id="layer_home_recall",
            expected_version=1,
            new_buckets=[
                EpochBucketRule("ctrl", "exp_1", 0.8, True, 100, 9000),
                EpochBucketRule("treat", "exp_1", 0.2, False, 100, 9000),
            ],
            actor="ops",
            reason="adjust_split",
        )
        self.assertEqual(inv.evicted_entries, 1)
        self.assertNotEqual(ep1.config_digest, ep2.config_digest)

        val3, hit3 = self.store.get_cached_artifact(ep2, _builder)
        self.assertFalse(hit3)
        self.assertEqual(val3["version"], 2)
        self.assertEqual(len(build_calls), 2)
        self.assertGreaterEqual(self.store.cache_stats()["stale_evictions"], 1)

    def test_stale_cache_read_evicted_even_without_explicit_notify(self) -> None:
        """即使外部直接绕过缓存更新了 WAL，新 epoch 读缓存仍因摘要不匹配自动驱逐旧项。"""
        ep1 = self.store.get_active_epoch("layer_home_recall")
        self.store.get_cached_artifact(ep1, lambda r: r.config_digest)

        # 用独立服务实例模拟另一进程提交新版本
        peer_store = TrafficEpochStoreService(self.db)
        ep2, _ = peer_store.advance_layer_epoch(
            layer_id="layer_home_recall",
            expected_version=1,
            new_buckets=[
                EpochBucketRule("ctrl", "exp_1", 0.9, True, 100, 9000),
                EpochBucketRule("treat", "exp_1", 0.1, False, 100, 9000),
            ],
            actor="peer_worker",
            reason="cross_process_update",
        )
        rebuilt, hit = self.store.get_cached_artifact(ep2, lambda r: r.config_digest)
        self.assertFalse(hit)
        self.assertEqual(rebuilt, ep2.config_digest)
        self.assertEqual(self.store.cache_stats()["stale_evictions"], 1)

    def test_rollback_to_baseline_sets_full_weight_and_records_history(self) -> None:
        """回切基线操作原子递增版本号、将基线权重置为 1.0 并写入 epoch_history。"""
        prev, rolled, _ = self.store.rollback_layer_to_baseline(
            layer_id="layer_home_recall",
            expected_version=1,
            actor="breaker",
            reason="srm_skew",
            now_ts=1200,
        )
        self.assertEqual(prev.epoch_version, 1)
        self.assertEqual(rolled.epoch_version, 2)
        self.assertEqual(rolled.status, "ROLLED_BACK")
        self.assertAlmostEqual(rolled.expected_ratio_map()["ctrl"], 1.0)
        self.assertAlmostEqual(rolled.expected_ratio_map()["treat"], 0.0)
        history = self.store.list_epoch_history("layer_home_recall")
        self.assertEqual([h.epoch_version for h in history], [1, 2])

    def test_bootstrap_from_project_config_json(self) -> None:
        """能正确解析 configs/mall_ab_layers.json 初始化三层正交配置。"""
        cfg = Path(__file__).resolve().parents[1] / "configs" / "mall_ab_layers.json"
        fresh_db = AbWalDatabase(Path(self._tmp.name) / "cfg.db")
        fresh_store = TrafficEpochStoreService(fresh_db)
        epochs = fresh_store.bootstrap_from_config(cfg)
        self.assertEqual(len(epochs), 3)
        self.assertEqual(len(fresh_store.compute_cluster_snapshot_digest()), 64)


if __name__ == "__main__":
    unittest.main()
