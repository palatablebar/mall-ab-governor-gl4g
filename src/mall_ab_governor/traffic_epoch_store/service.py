"""M3 SQLite WAL 实验层分桶版本管理对外服务门面。"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Callable, Sequence, TypeVar

from mall_ab_governor.core.ab_wal_db import AbWalDatabase, compute_sha256_hex
from mall_ab_governor.traffic_epoch_store.contracts import (
    CacheInvalidationEvent,
    EpochBucketRule,
    EpochHistoryEntry,
    TrafficEpochRecord,
)
from mall_ab_governor.traffic_epoch_store.epoch_engine import (
    ConfigDigestCache,
    EpochWalRepository,
)

T = TypeVar("T")


class TrafficEpochStoreService:
    """封装实验层分桶配置 WAL 持久化、乐观锁推进与缓存失效传播。"""

    def __init__(self, database: AbWalDatabase) -> None:
        self._db = database
        self._repo = EpochWalRepository(database)
        self._cache = ConfigDigestCache()

    def bootstrap_from_config(self, config_path: str | Path, now_ts: int | None = None) -> list[TrafficEpochRecord]:
        raw_text = Path(config_path).read_text(encoding="utf-8")
        payload = json.loads(raw_text)
        layers = payload.get("layers", [])
        if not layers:
            raise ValueError(f"no traffic layers found in {config_path}")
        records: list[TrafficEpochRecord] = []
        for layer in layers:
            rules = [EpochBucketRule.from_dict(item) for item in layer["buckets"]]
            rec = self._repo.bootstrap_layer(
                layer_id=str(layer["layer_id"]),
                layer_name=str(layer.get("layer_name", layer["layer_id"])),
                layer_salt=str(layer["layer_salt"]),
                total_slots=int(layer.get("total_slots", payload.get("default_total_slots", 10000))),
                baseline_bucket_id=str(layer["baseline_bucket_id"]),
                buckets=rules,
                actor="config_bootstrap",
                reason="bootstrap_from_json",
                now_ts=now_ts,
            )
            records.append(rec)
        return records

    def bootstrap_layer_spec(
        self,
        layer_id: str,
        layer_name: str,
        layer_salt: str,
        total_slots: int,
        baseline_bucket_id: str,
        buckets: Sequence[EpochBucketRule],
        now_ts: int | None = None,
    ) -> TrafficEpochRecord:
        return self._repo.bootstrap_layer(
            layer_id=layer_id,
            layer_name=layer_name,
            layer_salt=layer_salt,
            total_slots=total_slots,
            baseline_bucket_id=baseline_bucket_id,
            buckets=buckets,
            now_ts=now_ts,
        )

    def get_active_epoch(self, layer_id: str) -> TrafficEpochRecord:
        return self._repo.get_epoch(layer_id)

    def list_active_epochs(self) -> list[TrafficEpochRecord]:
        return self._repo.list_epochs()

    def list_epoch_history(self, layer_id: str) -> list[EpochHistoryEntry]:
        return self._repo.list_history(layer_id)

    def advance_layer_epoch(
        self,
        layer_id: str,
        expected_version: int,
        new_buckets: Sequence[EpochBucketRule],
        actor: str,
        reason: str,
        status: str = "ACTIVE",
        now_ts: int | None = None,
        new_salt: str | None = None,
    ) -> tuple[TrafficEpochRecord, CacheInvalidationEvent]:
        previous, updated = self._repo.advance_epoch_optimistic(
            layer_id=layer_id,
            expected_version=expected_version,
            new_buckets=new_buckets,
            status=status,
            actor=actor,
            reason=reason,
            now_ts=now_ts,
            new_salt=new_salt,
        )
        invalidation = self._cache.invalidate_on_commit(
            layer_id=layer_id,
            previous_version=previous.epoch_version,
            previous_digest=previous.config_digest,
            new_version=updated.epoch_version,
            new_digest=updated.config_digest,
        )
        return updated, invalidation

    def rollback_layer_to_baseline(
        self,
        layer_id: str,
        expected_version: int,
        actor: str,
        reason: str,
        now_ts: int | None = None,
    ) -> tuple[TrafficEpochRecord, TrafficEpochRecord, CacheInvalidationEvent]:
        """原子回切指定层至 100% 基线桶，并递增版本号及失效陈旧缓存。"""
        current = self._repo.get_epoch(layer_id)
        baseline_rules: list[EpochBucketRule] = []
        for rule in current.buckets:
            is_base = rule.bucket_id == current.baseline_bucket_id
            baseline_rules.append(
                EpochBucketRule(
                    bucket_id=rule.bucket_id,
                    experiment_id=rule.experiment_id,
                    weight=1.0 if is_base else 0.0,
                    is_baseline=is_base,
                    start_ts=rule.start_ts,
                    end_ts=rule.end_ts,
                    prior_logit=rule.prior_logit,
                )
            )
        previous, updated = self._repo.advance_epoch_optimistic(
            layer_id=layer_id,
            expected_version=expected_version,
            new_buckets=baseline_rules,
            status="ROLLED_BACK",
            actor=actor,
            reason=reason,
            now_ts=now_ts,
        )
        invalidation = self._cache.invalidate_on_commit(
            layer_id=layer_id,
            previous_version=previous.epoch_version,
            previous_digest=previous.config_digest,
            new_version=updated.epoch_version,
            new_digest=updated.config_digest,
        )
        return previous, updated, invalidation

    def get_cached_artifact(
        self,
        epoch: TrafficEpochRecord,
        builder: Callable[[TrafficEpochRecord], T],
    ) -> tuple[T, bool]:
        """按当前 WAL 版本与摘要读取或重建层派生路由产物，返回 (产物, 是否命中缓存)。"""
        hit, value = self._cache.get_if_fresh(
            layer_id=epoch.layer_id,
            epoch_version=epoch.epoch_version,
            config_digest=epoch.config_digest,
        )
        if hit:
            return value, True
        built = builder(epoch)
        self._cache.put(
            layer_id=epoch.layer_id,
            epoch_version=epoch.epoch_version,
            config_digest=epoch.config_digest,
            value=built,
        )
        return built, False

    def cache_stats(self) -> dict[str, Any]:
        return self._cache.stats()

    def invalidation_events(self) -> list[CacheInvalidationEvent]:
        return self._cache.events()

    def compute_cluster_snapshot_digest(self) -> str:
        epochs = self.list_active_epochs()
        summary = [
            {
                "layer_id": ep.layer_id,
                "epoch_version": ep.epoch_version,
                "config_digest": ep.config_digest,
                "status": ep.status,
            }
            for ep in epochs
        ]
        return compute_sha256_hex(summary)
