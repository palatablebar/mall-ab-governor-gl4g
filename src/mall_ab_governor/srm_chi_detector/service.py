"""M4 SRM 样本比例失配检测对外服务门面。"""

from __future__ import annotations

from typing import Mapping, Sequence

from mall_ab_governor.srm_chi_detector.chi_engine import (
    WelfordAccumulator,
    chi2_survival_pvalue,
    compute_welford_dispersion,
    evaluate_srm_chi_square,
)
from mall_ab_governor.srm_chi_detector.contracts import (
    DispersionSummary,
    SrmEvaluationReport,
)
from mall_ab_governor.traffic_epoch_store.contracts import TrafficEpochRecord


class SrmChiDetectorService:
    """编排商超正交实验层的 SRM 卡方偏斜检验与延迟/频次稳定方差分析。"""

    def __init__(self, alpha: float = 0.001, min_samples: int = 30) -> None:
        if not (0.0 < alpha < 1.0):
            raise ValueError("alpha must be inside (0, 1)")
        if min_samples < 1:
            raise ValueError("min_samples must be >= 1")
        self._alpha = alpha
        self._min_samples = min_samples

    @property
    def alpha(self) -> float:
        return self._alpha

    @property
    def min_samples(self) -> int:
        return self._min_samples

    def evaluate_layer(
        self,
        epoch: TrafficEpochRecord,
        observed_counts: Mapping[str, int],
        bucket_latencies: Mapping[str, Sequence[float]] | None = None,
        alpha: float | None = None,
        min_samples: int | None = None,
    ) -> SrmEvaluationReport:
        return evaluate_srm_chi_square(
            epoch=epoch,
            observed_counts=observed_counts,
            alpha=self._alpha if alpha is None else alpha,
            min_samples=self._min_samples if min_samples is None else min_samples,
            bucket_latencies=bucket_latencies,
        )

    def evaluate_layers(
        self,
        epochs: Sequence[TrafficEpochRecord],
        observations_by_layer: Mapping[str, Mapping[str, int]],
        latencies_by_layer: Mapping[str, Mapping[str, Sequence[float]]] | None = None,
    ) -> list[SrmEvaluationReport]:
        reports: list[SrmEvaluationReport] = []
        for epoch in epochs:
            obs = observations_by_layer.get(epoch.layer_id, {})
            lat = latencies_by_layer.get(epoch.layer_id) if latencies_by_layer else None
            reports.append(self.evaluate_layer(epoch=epoch, observed_counts=obs, bucket_latencies=lat))
        return reports

    def compute_dispersion(self, bucket_id: str, values: Sequence[float]) -> DispersionSummary:
        return compute_welford_dispersion(bucket_id=bucket_id, values=values)

    def merge_dispersions(
        self,
        bucket_id: str,
        shards: Sequence[Sequence[float]],
    ) -> DispersionSummary:
        merged = WelfordAccumulator()
        for shard in shards:
            sub = WelfordAccumulator()
            for item in shard:
                sub.update(float(item))
            merged.merge(sub)
        if merged.count == 0:
            return DispersionSummary(
                bucket_id=bucket_id,
                sample_count=0,
                mean=0.0,
                variance=0.0,
                std_dev=0.0,
                min_value=0.0,
                max_value=0.0,
            )
        var = merged.sample_variance() if merged.count > 1 else 0.0
        return DispersionSummary(
            bucket_id=bucket_id,
            sample_count=merged.count,
            mean=merged.mean,
            variance=var,
            std_dev=var ** 0.5,
            min_value=merged.min_val,
            max_value=merged.max_val,
        )

    def pvalue_for_chi2(self, chi2_stat: float, degrees_of_freedom: int) -> float:
        return chi2_survival_pvalue(chi2_stat=chi2_stat, df=degrees_of_freedom)
