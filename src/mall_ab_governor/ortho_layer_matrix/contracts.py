"""M2 多层正交实验矩阵、时间窗冲突与跨层污染核验契约。"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


class WindowOverlapConflictError(ValueError):
    """同一互斥层内存在重叠生效时间窗冲突时抛出。"""


class CrossLayerContaminationError(ValueError):
    """不同正交层复用相同哈希盐导致跨层分流污染时抛出。"""


@dataclass(frozen=True)
class WindowConflictFinding:
    """单条层内生效时间窗重叠或非法区间告警。"""

    layer_id: str
    bucket_a: str
    experiment_a: str
    bucket_b: str
    experiment_b: str
    overlap_start: int
    overlap_end: int
    conflict_kind: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "layer_id": self.layer_id,
            "bucket_a": self.bucket_a,
            "experiment_a": self.experiment_a,
            "bucket_b": self.bucket_b,
            "experiment_b": self.experiment_b,
            "overlap_start": self.overlap_start,
            "overlap_end": self.overlap_end,
            "conflict_kind": self.conflict_kind,
        }


@dataclass(frozen=True)
class OrthogonalityAuditReport:
    """全量正交层的盐值唯一性、时间窗互斥与跨层列联独立性体检报告。"""

    orthogonality_ok: bool
    duplicate_salts: dict[str, tuple[str, ...]]
    window_conflicts: tuple[WindowConflictFinding, ...]
    pairwise_cramers_v: dict[str, float]
    max_cramers_v: float
    checked_layers: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "orthogonality_ok": self.orthogonality_ok,
            "duplicate_salts": {k: list(v) for k, v in self.duplicate_salts.items()},
            "window_conflicts": [item.to_dict() for item in self.window_conflicts],
            "pairwise_cramers_v": {k: round(v, 6) for k, v in self.pairwise_cramers_v.items()},
            "max_cramers_v": round(self.max_cramers_v, 6),
            "checked_layers": list(self.checked_layers),
        }


@dataclass(frozen=True)
class LayerAssignmentEntry:
    """单层正交分流结果及所消费的 WAL 版本与摘要标识。"""

    layer_id: str
    epoch_version: int
    config_digest: str
    layer_status: str
    bucket_id: str
    experiment_id: str
    hash_slot: int
    total_slots: int
    is_baseline: bool
    cache_hit: bool
    active_at_request_ts: bool
    posterior_log_prob: float
    log_likelihood_ratio: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "layer_id": self.layer_id,
            "epoch_version": self.epoch_version,
            "config_digest": self.config_digest,
            "layer_status": self.layer_status,
            "bucket_id": self.bucket_id,
            "experiment_id": self.experiment_id,
            "hash_slot": self.hash_slot,
            "total_slots": self.total_slots,
            "is_baseline": self.is_baseline,
            "cache_hit": self.cache_hit,
            "active_at_request_ts": self.active_at_request_ts,
            "posterior_log_prob": round(self.posterior_log_prob, 8),
            "log_likelihood_ratio": round(self.log_likelihood_ratio, 8),
        }


@dataclass(frozen=True)
class MultiLayerAssignmentVerdict:
    """商超导购首页单次流量请求跨所有正交层的最终分流裁决单。"""

    verdict_id: str
    request_id: str
    routing_key: str
    key_source: str
    store_id: str
    request_ts: int
    layer_snapshot_digest: str
    orthogonality_ok: bool
    layer_decisions: tuple[LayerAssignmentEntry, ...]

    def bucket_by_layer(self) -> dict[str, str]:
        return {entry.layer_id: entry.bucket_id for entry in self.layer_decisions}

    def to_dict(self) -> dict[str, Any]:
        return {
            "verdict_id": self.verdict_id,
            "request_id": self.request_id,
            "routing_key": self.routing_key,
            "key_source": self.key_source,
            "store_id": self.store_id,
            "request_ts": self.request_ts,
            "layer_snapshot_digest": self.layer_snapshot_digest,
            "orthogonality_ok": self.orthogonality_ok,
            "layer_decisions": [item.to_dict() for item in self.layer_decisions],
        }
