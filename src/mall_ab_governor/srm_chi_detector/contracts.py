"""M4 SRM 样本比例失配检验与单遍 Welford 方差归约数据契约。"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class BucketSrmDetail:
    """单个实验桶在 SRM 卡方拟合优度检验中的观测与期望对照。"""

    bucket_id: str
    observed_count: int
    expected_ratio: float
    expected_count: float
    relative_deviation: float
    chi2_contribution: float
    zero_quota_leakage: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "bucket_id": self.bucket_id,
            "observed_count": self.observed_count,
            "expected_ratio": round(self.expected_ratio, 8),
            "expected_count": round(self.expected_count, 4),
            "relative_deviation": round(self.relative_deviation, 6),
            "chi2_contribution": round(self.chi2_contribution, 6),
            "zero_quota_leakage": self.zero_quota_leakage,
        }


@dataclass(frozen=True)
class DispersionSummary:
    """基于 Welford 单遍算法的稳定均值与方差统计摘要。"""

    bucket_id: str
    sample_count: int
    mean: float
    variance: float
    std_dev: float
    min_value: float
    max_value: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "bucket_id": self.bucket_id,
            "sample_count": self.sample_count,
            "mean": round(self.mean, 6),
            "variance": round(self.variance, 8),
            "std_dev": round(self.std_dev, 6),
            "min_value": round(self.min_value, 6),
            "max_value": round(self.max_value, 6),
        }


@dataclass(frozen=True)
class SrmEvaluationReport:
    """单个正交实验层的 SRM 样本比例失配检验报告。"""

    layer_id: str
    epoch_version: int
    config_digest: str
    total_observed: int
    degrees_of_freedom: int
    chi2_stat: float
    p_value: float
    alpha: float
    status: str
    breached: bool
    leaked_buckets: tuple[str, ...]
    bucket_details: tuple[BucketSrmDetail, ...]
    latency_dispersions: tuple[DispersionSummary, ...]
    reason: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "layer_id": self.layer_id,
            "epoch_version": self.epoch_version,
            "config_digest": self.config_digest,
            "total_observed": self.total_observed,
            "degrees_of_freedom": self.degrees_of_freedom,
            "chi2_stat": round(self.chi2_stat, 6),
            "p_value": round(self.p_value, 10),
            "alpha": self.alpha,
            "status": self.status,
            "breached": self.breached,
            "leaked_buckets": list(self.leaked_buckets),
            "bucket_details": [item.to_dict() for item in self.bucket_details],
            "latency_dispersions": [item.to_dict() for item in self.latency_dispersions],
            "reason": self.reason,
        }
