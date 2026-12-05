"""M4 SRM 卡方分布尾概率计算、零样本/空桶除零保护与 Welford 稳定方差引擎。"""

from __future__ import annotations

import math
from typing import Mapping, Sequence

from mall_ab_governor.srm_chi_detector.contracts import (
    BucketSrmDetail,
    DispersionSummary,
    SrmEvaluationReport,
)
from mall_ab_governor.traffic_epoch_store.contracts import TrafficEpochRecord

GAMMA_EPS = 1e-12
GAMMA_FPMIN = 1e-300
GAMMA_MAX_ITER = 300


class WelfordAccumulator:
    """Welford/Chan 数值稳定单遍均值方差累加器，防止大基准值相消。"""

    def __init__(self) -> None:
        self.count: int = 0
        self.mean: float = 0.0
        self.m2: float = 0.0
        self.min_val: float = math.inf
        self.max_val: float = -math.inf

    def update(self, value: float) -> None:
        if not math.isfinite(value):
            raise ValueError(f"non-finite sample value rejected: {value!r}")
        self.count += 1
        delta = value - self.mean
        self.mean += delta / float(self.count)
        delta2 = value - self.mean
        self.m2 += delta * delta2
        if value < self.min_val:
            self.min_val = value
        if value > self.max_val:
            self.max_val = value

    def merge(self, other: "WelfordAccumulator") -> "WelfordAccumulator":
        """使用 Chan 并行合并公式合并两个独立分片的统计量，保持数值稳定。"""
        if other.count == 0:
            return self
        if self.count == 0:
            self.count = other.count
            self.mean = other.mean
            self.m2 = other.m2
            self.min_val = other.min_val
            self.max_val = other.max_val
            return self
        total = self.count + other.count
        delta = other.mean - self.mean
        self.mean = self.mean + delta * (other.count / float(total))
        self.m2 = self.m2 + other.m2 + (delta * delta) * (self.count * other.count / float(total))
        self.count = total
        self.min_val = min(self.min_val, other.min_val)
        self.max_val = max(self.max_val, other.max_val)
        return self

    def population_variance(self) -> float:
        if self.count <= 0:
            return 0.0
        return max(0.0, self.m2 / float(self.count))

    def sample_variance(self) -> float:
        if self.count <= 1:
            return 0.0
        return max(0.0, self.m2 / float(self.count - 1))


def compute_welford_dispersion(bucket_id: str, values: Sequence[float]) -> DispersionSummary:
    """对单桶指标序列执行 Welford 稳定方差归约。"""
    acc = WelfordAccumulator()
    for val in values:
        acc.update(float(val))
    if acc.count == 0:
        return DispersionSummary(
            bucket_id=bucket_id,
            sample_count=0,
            mean=0.0,
            variance=0.0,
            std_dev=0.0,
            min_value=0.0,
            max_value=0.0,
        )
    var = acc.sample_variance() if acc.count > 1 else 0.0
    return DispersionSummary(
        bucket_id=bucket_id,
        sample_count=acc.count,
        mean=acc.mean,
        variance=var,
        std_dev=math.sqrt(var),
        min_value=acc.min_val,
        max_value=acc.max_val,
    )


def _reg_gamma_lower_series(a: float, x: float) -> float:
    ap = a
    term = 1.0 / a
    total = term
    for _ in range(GAMMA_MAX_ITER):
        ap += 1.0
        term *= x / ap
        total += term
        if abs(term) < abs(total) * GAMMA_EPS:
            break
    log_prefactor = -x + a * math.log(x) - math.lgamma(a)
    if log_prefactor < -700.0:
        return 0.0
    return min(1.0, max(0.0, total * math.exp(log_prefactor)))


def _reg_gamma_upper_cf(a: float, x: float) -> float:
    b = x + 1.0 - a
    c = 1.0 / GAMMA_FPMIN
    d = 1.0 / b if abs(b) > GAMMA_FPMIN else 1.0 / GAMMA_FPMIN
    h = d
    for idx in range(1, GAMMA_MAX_ITER + 1):
        an = -float(idx) * (float(idx) - a)
        b += 2.0
        d = an * d + b
        if abs(d) < GAMMA_FPMIN:
            d = GAMMA_FPMIN
        c = b + an / c
        if abs(c) < GAMMA_FPMIN:
            c = GAMMA_FPMIN
        d = 1.0 / d
        delta = d * c
        h *= delta
        if abs(delta - 1.0) < GAMMA_EPS:
            break
    log_prefactor = -x + a * math.log(x) - math.lgamma(a)
    if log_prefactor < -700.0:
        return 0.0
    return min(1.0, max(0.0, math.exp(log_prefactor) * h))


def chi2_survival_pvalue(chi2_stat: float, df: int) -> float:
    """计算自由度为 df 的卡方分布右尾概率 P(X >= chi2_stat)。"""
    if df <= 0 or chi2_stat <= 0.0:
        return 1.0
    if not math.isfinite(chi2_stat):
        return 0.0
    if df == 1:
        return max(0.0, min(1.0, math.erfc(math.sqrt(chi2_stat / 2.0))))
    if df == 2:
        exponent = -0.5 * chi2_stat
        return 0.0 if exponent < -700.0 else math.exp(exponent)
    a = 0.5 * float(df)
    x = 0.5 * chi2_stat
    if x < a + 1.0:
        return max(0.0, min(1.0, 1.0 - _reg_gamma_lower_series(a, x)))
    return _reg_gamma_upper_cf(a, x)


def evaluate_srm_chi_square(
    epoch: TrafficEpochRecord,
    observed_counts: Mapping[str, int],
    alpha: float = 0.001,
    min_samples: int = 30,
    bucket_latencies: Mapping[str, Sequence[float]] | None = None,
) -> SrmEvaluationReport:
    """对单层观测分流样本执行 SRM 卡方检验，带零样本与空配额除零防护。"""
    if not (0.0 < alpha < 1.0):
        raise ValueError(f"alpha must be inside (0, 1), got {alpha}")
    expected_ratios = epoch.expected_ratio_map()

    all_bucket_ids = list(expected_ratios.keys())
    for obs_bucket in observed_counts:
        if obs_bucket not in expected_ratios:
            all_bucket_ids.append(obs_bucket)

    sanitized_counts: dict[str, int] = {}
    for bucket_id in all_bucket_ids:
        raw_val = int(observed_counts.get(bucket_id, 0))
        if raw_val < 0:
            raise ValueError(f"negative observed traffic count for {bucket_id}: {raw_val}")
        sanitized_counts[bucket_id] = raw_val

    dispersions: list[DispersionSummary] = []
    if bucket_latencies:
        for bucket_id in sorted(bucket_latencies.keys()):
            dispersions.append(compute_welford_dispersion(bucket_id, bucket_latencies[bucket_id]))

    total_observed = sum(sanitized_counts.values())
    if total_observed == 0:
        zero_details = tuple(
            BucketSrmDetail(
                bucket_id=bid,
                observed_count=0,
                expected_ratio=expected_ratios.get(bid, 0.0),
                expected_count=0.0,
                relative_deviation=0.0,
                chi2_contribution=0.0,
                zero_quota_leakage=False,
            )
            for bid in all_bucket_ids
        )
        return SrmEvaluationReport(
            layer_id=epoch.layer_id,
            epoch_version=epoch.epoch_version,
            config_digest=epoch.config_digest,
            total_observed=0,
            degrees_of_freedom=0,
            chi2_stat=0.0,
            p_value=1.0,
            alpha=alpha,
            status="INSUFFICIENT_SAMPLE",
            breached=False,
            leaked_buckets=(),
            bucket_details=zero_details,
            latency_dispersions=tuple(dispersions),
            reason="zero_observed_traffic_guarded",
        )

    details: list[BucketSrmDetail] = []
    leaked_buckets: list[str] = []
    active_arms = 0
    chi2_total = 0.0

    for bid in all_bucket_ids:
        obs = sanitized_counts[bid]
        ratio = expected_ratios.get(bid, 0.0)
        expected = ratio * float(total_observed)
        if expected <= 0.0:
            leaked = obs > 0
            if leaked:
                leaked_buckets.append(bid)
            details.append(
                BucketSrmDetail(
                    bucket_id=bid,
                    observed_count=obs,
                    expected_ratio=0.0,
                    expected_count=0.0,
                    relative_deviation=1.0 if leaked else 0.0,
                    chi2_contribution=0.0,
                    zero_quota_leakage=leaked,
                )
            )
            continue

        active_arms += 1
        diff = float(obs) - expected
        contrib = (diff * diff) / expected
        rel_dev = diff / expected
        chi2_total += contrib
        details.append(
            BucketSrmDetail(
                bucket_id=bid,
                observed_count=obs,
                expected_ratio=ratio,
                expected_count=expected,
                relative_deviation=rel_dev,
                chi2_contribution=contrib,
                zero_quota_leakage=False,
            )
        )

    df = max(0, active_arms - 1)
    if leaked_buckets:
        return SrmEvaluationReport(
            layer_id=epoch.layer_id,
            epoch_version=epoch.epoch_version,
            config_digest=epoch.config_digest,
            total_observed=total_observed,
            degrees_of_freedom=df,
            chi2_stat=chi2_total,
            p_value=0.0,
            alpha=alpha,
            status="ZERO_QUOTA_LEAKAGE",
            breached=True,
            leaked_buckets=tuple(sorted(leaked_buckets)),
            bucket_details=tuple(details),
            latency_dispersions=tuple(dispersions),
            reason=f"traffic_leaked_into_zero_quota_buckets:{','.join(sorted(leaked_buckets))}",
        )

    if total_observed < min_samples or df == 0:
        return SrmEvaluationReport(
            layer_id=epoch.layer_id,
            epoch_version=epoch.epoch_version,
            config_digest=epoch.config_digest,
            total_observed=total_observed,
            degrees_of_freedom=df,
            chi2_stat=chi2_total,
            p_value=1.0,
            alpha=alpha,
            status="INSUFFICIENT_SAMPLE",
            breached=False,
            leaked_buckets=(),
            bucket_details=tuple(details),
            latency_dispersions=tuple(dispersions),
            reason="insufficient_samples_or_single_active_bucket",
        )

    p_val = chi2_survival_pvalue(chi2_total, df)
    breached = p_val < alpha
    return SrmEvaluationReport(
        layer_id=epoch.layer_id,
        epoch_version=epoch.epoch_version,
        config_digest=epoch.config_digest,
        total_observed=total_observed,
        degrees_of_freedom=df,
        chi2_stat=chi2_total,
        p_value=p_val,
        alpha=alpha,
        status="SRM_BREACH" if breached else "OK",
        breached=breached,
        leaked_buckets=(),
        bucket_details=tuple(details),
        latency_dispersions=tuple(dispersions),
        reason="srm_chi2_pvalue_below_alpha" if breached else "srm_within_expected_bounds",
    )
