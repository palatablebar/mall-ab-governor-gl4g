"""M2 正交矩阵时间窗冲突拦截、跨层盐值污染审计与 Cramér's V 独立性核验引擎。"""

from __future__ import annotations

import math
from collections import Counter
from typing import Sequence

from mall_ab_governor.ortho_layer_matrix.contracts import (
    OrthogonalityAuditReport,
    WindowConflictFinding,
)
from mall_ab_governor.shopper_hash_router.contracts import BucketQuotaSpec
from mall_ab_governor.traffic_epoch_store.contracts import EpochBucketRule, TrafficEpochRecord


def detect_layer_window_overlaps(epochs: Sequence[TrafficEpochRecord]) -> list[WindowConflictFinding]:
    """校验同一互斥层内不同实验的生效时间窗 [start_ts, end_ts) 是否重叠或非法。"""
    findings: list[WindowConflictFinding] = []
    for epoch in epochs:
        active_rules = [rule for rule in epoch.buckets if rule.weight > 0.0]
        for rule in active_rules:
            if rule.start_ts >= rule.end_ts:
                findings.append(
                    WindowConflictFinding(
                        layer_id=epoch.layer_id,
                        bucket_a=rule.bucket_id,
                        experiment_a=rule.experiment_id,
                        bucket_b=rule.bucket_id,
                        experiment_b=rule.experiment_id,
                        overlap_start=rule.start_ts,
                        overlap_end=rule.end_ts,
                        conflict_kind="INVALID_WINDOW_BOUNDS",
                    )
                )
        for idx_a in range(len(active_rules)):
            rule_a = active_rules[idx_a]
            for idx_b in range(idx_a + 1, len(active_rules)):
                rule_b = active_rules[idx_b]
                if rule_a.experiment_id == rule_b.experiment_id:
                    continue
                overlap_start = max(rule_a.start_ts, rule_b.start_ts)
                overlap_end = min(rule_a.end_ts, rule_b.end_ts)
                if overlap_start < overlap_end:
                    findings.append(
                        WindowConflictFinding(
                            layer_id=epoch.layer_id,
                            bucket_a=rule_a.bucket_id,
                            experiment_a=rule_a.experiment_id,
                            bucket_b=rule_b.bucket_id,
                            experiment_b=rule_b.experiment_id,
                            overlap_start=overlap_start,
                            overlap_end=overlap_end,
                            conflict_kind="CROSS_EXPERIMENT_WINDOW_OVERLAP",
                        )
                    )
    return findings


def detect_duplicate_layer_salts(epochs: Sequence[TrafficEpochRecord]) -> dict[str, tuple[str, ...]]:
    """检测不同正交层是否复用同一加盐前缀，避免跨层 100% 流量污染。"""
    salt_to_layers: dict[str, list[str]] = {}
    for epoch in epochs:
        normalized_salt = epoch.layer_salt.strip()
        salt_to_layers.setdefault(normalized_salt, []).append(epoch.layer_id)
    duplicates: dict[str, tuple[str, ...]] = {}
    for salt, layer_ids in sorted(salt_to_layers.items()):
        if len(layer_ids) > 1:
            duplicates[salt] = tuple(sorted(layer_ids))
    return duplicates


def compute_cramers_v(pairs: Sequence[tuple[str, str]]) -> float:
    """基于跨层桶配对列联表计算 Cramér's V 关联强度，数值越近 0 越正交。"""
    n_total = len(pairs)
    if n_total == 0:
        return 0.0
    row_counts: Counter[str] = Counter()
    col_counts: Counter[str] = Counter()
    cell_counts: Counter[tuple[str, str]] = Counter()
    for left, right in pairs:
        row_counts[left] += 1
        col_counts[right] += 1
        cell_counts[(left, right)] += 1

    min_dim = min(len(row_counts), len(col_counts))
    if min_dim <= 1:
        return 0.0

    chi_sq = 0.0
    for row_key, r_cnt in row_counts.items():
        for col_key, c_cnt in col_counts.items():
            expected = (r_cnt * c_cnt) / float(n_total)
            if expected <= 0.0:
                continue
            observed = float(cell_counts.get((row_key, col_key), 0))
            diff = observed - expected
            chi_sq += (diff * diff) / expected

    denom = float(n_total * (min_dim - 1))
    if denom <= 0.0:
        return 0.0
    return math.sqrt(max(0.0, chi_sq / denom))


def filter_active_rules_at_timestamp(
    epoch: TrafficEpochRecord,
    request_ts: int,
) -> tuple[list[BucketQuotaSpec], bool]:
    """筛选在 request_ts 处于半开生效窗 [start_ts, end_ts) 的桶规则；全过期时安全退回基线桶。"""
    active_specs: list[BucketQuotaSpec] = []
    baseline_rule: EpochBucketRule | None = None
    for rule in epoch.buckets:
        if rule.bucket_id == epoch.baseline_bucket_id:
            baseline_rule = rule
        if rule.start_ts <= request_ts < rule.end_ts and rule.weight > 0.0:
            active_specs.append(
                BucketQuotaSpec(
                    bucket_id=rule.bucket_id,
                    experiment_id=rule.experiment_id,
                    weight=rule.weight,
                    is_baseline=rule.is_baseline,
                    start_ts=rule.start_ts,
                    end_ts=rule.end_ts,
                    prior_logit=rule.prior_logit,
                )
            )
    if active_specs:
        return active_specs, True
    if baseline_rule is None:
        baseline_rule = epoch.buckets[0]
    fallback_spec = BucketQuotaSpec(
        bucket_id=baseline_rule.bucket_id,
        experiment_id=baseline_rule.experiment_id,
        weight=1.0,
        is_baseline=True,
        start_ts=baseline_rule.start_ts,
        end_ts=baseline_rule.end_ts,
        prior_logit=baseline_rule.prior_logit,
    )
    return [fallback_spec], False


def build_epoch_quota_specs(epoch: TrafficEpochRecord) -> list[BucketQuotaSpec]:
    """将 WAL 流量版本中的桶配置转换为 M1 槽位分摊规约。"""
    return [
        BucketQuotaSpec(
            bucket_id=rule.bucket_id,
            experiment_id=rule.experiment_id,
            weight=rule.weight,
            is_baseline=rule.is_baseline,
            start_ts=rule.start_ts,
            end_ts=rule.end_ts,
            prior_logit=rule.prior_logit,
        )
        for rule in epoch.buckets
    ]


def evaluate_matrix_orthogonality(
    epochs: Sequence[TrafficEpochRecord],
    layer_assignments_by_request: Sequence[dict[str, str]] | None = None,
    cramers_v_limit: float = 0.25,
    min_empirical_samples: int = 30,
) -> OrthogonalityAuditReport:
    """执行跨层盐值污染检查、层内生效窗冲突拦截与样本列联独立性核验。"""
    duplicate_salts = detect_duplicate_layer_salts(epochs)
    window_conflicts = tuple(detect_layer_window_overlaps(epochs))
    layer_ids = tuple(sorted(ep.layer_id for ep in epochs))

    pairwise_v: dict[str, float] = {}
    sample_count = len(layer_assignments_by_request) if layer_assignments_by_request else 0
    if layer_assignments_by_request:
        for i in range(len(layer_ids)):
            for j in range(i + 1, len(layer_ids)):
                la, lb = layer_ids[i], layer_ids[j]
                pairs = [
                    (item[la], item[lb])
                    for item in layer_assignments_by_request
                    if la in item and lb in item
                ]
                if pairs:
                    pairwise_v[f"{la}__{lb}"] = compute_cramers_v(pairs)

    max_v = max(pairwise_v.values()) if pairwise_v else 0.0
    empirical_ok = (
        max_v <= cramers_v_limit
        if (pairwise_v and sample_count >= min_empirical_samples)
        else True
    )
    orthogonality_ok = (not duplicate_salts) and (not window_conflicts) and empirical_ok

    return OrthogonalityAuditReport(
        orthogonality_ok=orthogonality_ok,
        duplicate_salts=duplicate_salts,
        window_conflicts=window_conflicts,
        pairwise_cramers_v=pairwise_v,
        max_cramers_v=max_v,
        checked_layers=layer_ids,
    )
