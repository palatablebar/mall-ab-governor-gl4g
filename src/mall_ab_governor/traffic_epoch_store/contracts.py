"""M3 实验层分桶版本、乐观锁异常与缓存失效契约。"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


class StaleEpochConflictError(RuntimeError):
    """当写入方携带的预期版本号落后于 SQLite WAL 最新版本时抛出。"""

    def __init__(self, layer_id: str, expected_version: int, actual_version: int) -> None:
        self.layer_id = layer_id
        self.expected_version = expected_version
        self.actual_version = actual_version
        super().__init__(
            f"stale epoch write rejected for {layer_id}: "
            f"expected={expected_version}, actual={actual_version}"
        )


@dataclass(frozen=True)
class EpochBucketRule:
    """持久化于流量配置版本中的单桶规则。"""

    bucket_id: str
    experiment_id: str
    weight: float
    is_baseline: bool
    start_ts: int
    end_ts: int
    prior_logit: float = 0.0

    def to_dict(self) -> dict[str, Any]:
        return {
            "bucket_id": self.bucket_id,
            "experiment_id": self.experiment_id,
            "weight": self.weight,
            "is_baseline": self.is_baseline,
            "start_ts": self.start_ts,
            "end_ts": self.end_ts,
            "prior_logit": self.prior_logit,
        }

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "EpochBucketRule":
        return cls(
            bucket_id=str(raw["bucket_id"]).strip(),
            experiment_id=str(raw.get("experiment_id", "default_exp")).strip(),
            weight=float(raw["weight"]),
            is_baseline=bool(raw.get("is_baseline", False)),
            start_ts=int(raw.get("start_ts", 0)),
            end_ts=int(raw.get("end_ts", 2147483647)),
            prior_logit=float(raw.get("prior_logit", 0.0)),
        )


@dataclass(frozen=True)
class TrafficEpochRecord:
    """某一正交实验层在 SQLite WAL 中的当前活跃版本快照。"""

    layer_id: str
    layer_name: str
    layer_salt: str
    total_slots: int
    baseline_bucket_id: str
    epoch_version: int
    status: str
    config_digest: str
    buckets: tuple[EpochBucketRule, ...]
    updated_at: int
    updated_by: str
    reason: str

    def expected_ratio_map(self) -> dict[str, float]:
        total_w = sum(b.weight for b in self.buckets)
        if total_w <= 0.0:
            return {b.bucket_id: 0.0 for b in self.buckets}
        return {b.bucket_id: b.weight / total_w for b in self.buckets}

    def to_dict(self) -> dict[str, Any]:
        return {
            "layer_id": self.layer_id,
            "layer_name": self.layer_name,
            "layer_salt": self.layer_salt,
            "total_slots": self.total_slots,
            "baseline_bucket_id": self.baseline_bucket_id,
            "epoch_version": self.epoch_version,
            "status": self.status,
            "config_digest": self.config_digest,
            "buckets": [item.to_dict() for item in self.buckets],
            "updated_at": self.updated_at,
            "updated_by": self.updated_by,
            "reason": self.reason,
        }


@dataclass(frozen=True)
class EpochHistoryEntry:
    """流量版本变更历史记录。"""

    layer_id: str
    epoch_version: int
    status: str
    config_digest: str
    buckets: tuple[EpochBucketRule, ...]
    changed_at: int
    actor: str
    reason: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "layer_id": self.layer_id,
            "epoch_version": self.epoch_version,
            "status": self.status,
            "config_digest": self.config_digest,
            "buckets": [item.to_dict() for item in self.buckets],
            "changed_at": self.changed_at,
            "actor": self.actor,
            "reason": self.reason,
        }


@dataclass(frozen=True)
class CacheInvalidationEvent:
    """配置摘要变更触发的路由表缓存失效记录。"""

    layer_id: str
    previous_version: int
    new_version: int
    previous_digest: str
    new_digest: str
    evicted_entries: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "layer_id": self.layer_id,
            "previous_version": self.previous_version,
            "new_version": self.new_version,
            "previous_digest": self.previous_digest,
            "new_digest": self.new_digest,
            "evicted_entries": self.evicted_entries,
        }
