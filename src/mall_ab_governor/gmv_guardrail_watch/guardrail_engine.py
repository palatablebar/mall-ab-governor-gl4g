"""M5 客单价/加购率护栏统计与严格时序防未来窗口事件穿越引擎。"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Sequence

from mall_ab_governor.gmv_guardrail_watch.contracts import (
    BucketGuardrailMetrics,
    CrossLayerMetricEvent,
    GuardrailMetricEvent,
    GuardrailThresholdConfig,
    GuardrailWatchReport,
    InteractionFinding,
    JointGuardrailReport,
)
from mall_ab_governor.traffic_epoch_store.contracts import TrafficEpochRecord


@dataclass
class _CausalFilterResult:
    valid_events: list[GuardrailMetricEvent]
    future_leakage_rejected: int
    pre_exposure_rejected: int
    duplicate_event_rejected: int


def filter_causal_events(
    events: Sequence[GuardrailMetricEvent],
    layer_id: str,
    decision_cutoff_ts: int,
) -> _CausalFilterResult:
    """执行严格时序点截断，拦截未来窗口事件穿越与曝光前误归因事件。"""
    valid: list[GuardrailMetricEvent] = []
    seen_event_ids: set[str] = set()
    future_rejected = 0
    pre_exposure_rejected = 0
    duplicate_rejected = 0

    for event in events:
        if event.layer_id != layer_id:
            continue
        if event.order_amount_cents < 0:
            raise ValueError(
                f"negative order_amount_cents in event {event.event_id}: {event.order_amount_cents}"
            )
        if event.event_id in seen_event_ids:
            duplicate_rejected += 1
            continue
        seen_event_ids.add(event.event_id)

        if event.event_ts > decision_cutoff_ts or event.exposure_ts > decision_cutoff_ts:
            future_rejected += 1
            continue
        if event.event_ts < event.exposure_ts:
            pre_exposure_rejected += 1
            continue
        valid.append(event)

    return _CausalFilterResult(
        valid_events=valid,
        future_leakage_rejected=future_rejected,
        pre_exposure_rejected=pre_exposure_rejected,
        duplicate_event_rejected=duplicate_rejected,
    )


def _safe_relative_change(treatment: float, baseline: float) -> float:
    if baseline <= 0.0:
        return 0.0
    return (treatment - baseline) / baseline


def evaluate_layer_guardrails(
    epoch: TrafficEpochRecord,
    events: Sequence[GuardrailMetricEvent],
    decision_cutoff_ts: int,
    thresholds: GuardrailThresholdConfig,
) -> GuardrailWatchReport:
    """在严格时序截断后评估各实验桶相对基线桶的客单价与加购率护栏。"""
    thresholds.validate()
    filtered = filter_causal_events(
        events=events,
        layer_id=epoch.layer_id,
        decision_cutoff_ts=decision_cutoff_ts,
    )

    bucket_ids = [rule.bucket_id for rule in epoch.buckets]
    for ev in filtered.valid_events:
        if ev.bucket_id not in bucket_ids:
            bucket_ids.append(ev.bucket_id)

    agg: dict[str, dict[str, int]] = {
        bid: {"exposures": 0, "cart_adds": 0, "orders": 0, "gmv_cents": 0}
        for bid in bucket_ids
    }
    for ev in filtered.valid_events:
        slot = agg[ev.bucket_id]
        slot["exposures"] += 1
        if ev.added_to_cart:
            slot["cart_adds"] += 1
        if ev.ordered and ev.order_amount_cents > 0:
            slot["orders"] += 1
            slot["gmv_cents"] += ev.order_amount_cents

    base_id = epoch.baseline_bucket_id
    base_raw = agg.get(base_id, {"exposures": 0, "cart_adds": 0, "orders": 0, "gmv_cents": 0})
    base_exposures = base_raw["exposures"]
    base_aov = (base_raw["gmv_cents"] / float(base_raw["orders"])) if base_raw["orders"] > 0 else 0.0
    base_atc = (base_raw["cart_adds"] / float(base_exposures)) if base_exposures > 0 else 0.0

    metrics_list: list[BucketGuardrailMetrics] = []
    breached_buckets: list[str] = []

    for bid in bucket_ids:
        raw = agg[bid]
        exposures = raw["exposures"]
        cart_adds = raw["cart_adds"]
        orders = raw["orders"]
        gmv = raw["gmv_cents"]
        aov = (gmv / float(orders)) if orders > 0 else 0.0
        atc = (cart_adds / float(exposures)) if exposures > 0 else 0.0
        is_base = bid == base_id

        if is_base:
            aov_delta = 0.0
            atc_delta = 0.0
            aov_breached = False
            atc_breached = False
        else:
            sufficient = (
                exposures >= thresholds.min_bucket_exposures
                and base_exposures >= thresholds.min_bucket_exposures
            )
            aov_delta = _safe_relative_change(aov, base_aov) if (sufficient and orders > 0 and base_aov > 0.0) else 0.0
            atc_delta = _safe_relative_change(atc, base_atc) if (sufficient and base_atc > 0.0) else 0.0
            aov_breached = sufficient and base_aov > 0.0 and orders > 0 and (aov_delta < thresholds.max_aov_drop_ratio)
            atc_breached = sufficient and base_atc > 0.0 and (atc_delta < thresholds.max_atc_drop_ratio)
            if aov_breached or atc_breached:
                breached_buckets.append(bid)

        metrics_list.append(
            BucketGuardrailMetrics(
                bucket_id=bid,
                is_baseline=is_base,
                exposures=exposures,
                cart_adds=cart_adds,
                orders=orders,
                total_gmv_cents=gmv,
                aov_cents=aov,
                add_to_cart_rate=atc,
                aov_delta_ratio=aov_delta,
                atc_delta_ratio=atc_delta,
                aov_breached=aov_breached,
                atc_breached=atc_breached,
            )
        )

    if len(filtered.valid_events) == 0:
        status = "INSUFFICIENT_SAMPLE"
        reason = "no_causally_valid_events_before_cutoff"
    elif breached_buckets:
        status = "GUARDRAIL_BREACH"
        reason = f"guardrail_drop_exceeded_limit:{','.join(sorted(breached_buckets))}"
    else:
        status = "OK"
        reason = "guardrails_within_tolerance"

    return GuardrailWatchReport(
        layer_id=epoch.layer_id,
        epoch_version=epoch.epoch_version,
        config_digest=epoch.config_digest,
        baseline_bucket_id=base_id,
        decision_cutoff_ts=decision_cutoff_ts,
        accepted_events=len(filtered.valid_events),
        future_leakage_rejected=filtered.future_leakage_rejected,
        pre_exposure_rejected=filtered.pre_exposure_rejected,
        duplicate_event_rejected=filtered.duplicate_event_rejected,
        breached=bool(breached_buckets),
        breached_buckets=tuple(sorted(breached_buckets)),
        bucket_metrics=tuple(metrics_list),
        status=status,
        reason=reason,
    )


@dataclass
class _CrossLayerFilterResult:
    valid_events: list[CrossLayerMetricEvent]
    future_leakage_rejected: int
    pre_exposure_rejected: int
    duplicate_event_rejected: int


def filter_cross_layer_causal_events(
    events: Sequence[CrossLayerMetricEvent],
    decision_cutoff_ts: int,
) -> _CrossLayerFilterResult:
    """对跨层联合事件执行与单层一致的严格因果时序截断与去重。"""
    valid: list[CrossLayerMetricEvent] = []
    seen_event_ids: set[str] = set()
    future_rejected = 0
    pre_exposure_rejected = 0
    duplicate_rejected = 0

    for event in events:
        if event.order_amount_cents < 0:
            raise ValueError(
                f"negative order_amount_cents in event {event.event_id}: {event.order_amount_cents}"
            )
        if event.event_id in seen_event_ids:
            duplicate_rejected += 1
            continue
        seen_event_ids.add(event.event_id)

        if event.event_ts > decision_cutoff_ts or event.exposure_ts > decision_cutoff_ts:
            future_rejected += 1
            continue
        if event.event_ts < event.exposure_ts:
            pre_exposure_rejected += 1
            continue
        valid.append(event)

    return _CrossLayerFilterResult(
        valid_events=valid,
        future_leakage_rejected=future_rejected,
        pre_exposure_rejected=pre_exposure_rejected,
        duplicate_event_rejected=duplicate_rejected,
    )


@dataclass
class _CellAggregate:
    exposures: int = 0
    cart_adds: int = 0
    orders: int = 0
    gmv_cents: int = 0

    def absorb(self, event: CrossLayerMetricEvent) -> None:
        self.exposures += 1
        if event.added_to_cart:
            self.cart_adds += 1
        if event.ordered and event.order_amount_cents > 0:
            self.orders += 1
            self.gmv_cents += event.order_amount_cents

    def aov_cents(self) -> float:
        return (self.gmv_cents / float(self.orders)) if self.orders > 0 else 0.0

    def atc_rate(self) -> float:
        return (self.cart_adds / float(self.exposures)) if self.exposures > 0 else 0.0


def evaluate_cross_layer_guardrails(
    epochs: Sequence[TrafficEpochRecord],
    events: Sequence[CrossLayerMetricEvent],
    decision_cutoff_ts: int,
    thresholds: GuardrailThresholdConfig,
    layer_pairs: Sequence[tuple[str, str]] | None = None,
) -> JointGuardrailReport:
    """跨正交层联合护栏诊断：定位单层孤立评估漏检的策略叠加交互下跌。

    对每个无序层对 (A, B) 按 (bucketA, bucketB) 联合 cell 聚合指标，与
    双基线 cell 对比得到联合回撤；同时计算各桶的层内边际回撤（等价于单层
    孤立评估口径）。当联合 cell 击穿阈值而两侧边际均未击穿时，标记
    ``interaction_only`` —— 即孤立评估无法发现的叠加下跌组合。
    """
    thresholds.validate()
    filtered = filter_cross_layer_causal_events(
        events=events,
        decision_cutoff_ts=decision_cutoff_ts,
    )

    epoch_by_layer = {ep.layer_id: ep for ep in epochs}
    if layer_pairs is None:
        layer_ids = sorted(epoch_by_layer.keys())
        pairs: list[tuple[str, str]] = [
            (layer_ids[i], layer_ids[j])
            for i in range(len(layer_ids))
            for j in range(i + 1, len(layer_ids))
        ]
    else:
        pairs = [(str(a), str(b)) for a, b in layer_pairs]
        for a, b in pairs:
            if a not in epoch_by_layer:
                raise KeyError(f"unknown traffic layer in joint pair: {a}")
            if b not in epoch_by_layer:
                raise KeyError(f"unknown traffic layer in joint pair: {b}")
            if a == b:
                raise ValueError(f"joint layer pair must be distinct layers: {a}")

    involved_layers = sorted({layer for pair in pairs for layer in pair})
    epoch_versions = {lid: epoch_by_layer[lid].epoch_version for lid in involved_layers}
    config_digests = {lid: epoch_by_layer[lid].config_digest for lid in involved_layers}

    findings: list[InteractionFinding] = []
    evaluated_pairs: list[tuple[str, str]] = []

    for layer_a, layer_b in pairs:
        ep_a = epoch_by_layer[layer_a]
        ep_b = epoch_by_layer[layer_b]
        base_a = ep_a.baseline_bucket_id
        base_b = ep_b.baseline_bucket_id

        cells: dict[tuple[str, str], _CellAggregate] = {}
        for ev in filtered.valid_events:
            bucket_a = ev.assignments.get(layer_a)
            bucket_b = ev.assignments.get(layer_b)
            if bucket_a is None or bucket_b is None:
                continue
            key = (bucket_a, bucket_b)
            if key not in cells:
                cells[key] = _CellAggregate()
            cells[key].absorb(ev)

        if not cells:
            continue
        evaluated_pairs.append((layer_a, layer_b))

        marg_a: dict[str, _CellAggregate] = {}
        marg_b: dict[str, _CellAggregate] = {}
        for (bucket_a, bucket_b), cell in cells.items():
            marg_a.setdefault(bucket_a, _CellAggregate())
            marg_a[bucket_a].exposures += cell.exposures
            marg_a[bucket_a].cart_adds += cell.cart_adds
            marg_a[bucket_a].orders += cell.orders
            marg_a[bucket_a].gmv_cents += cell.gmv_cents
            marg_b.setdefault(bucket_b, _CellAggregate())
            marg_b[bucket_b].exposures += cell.exposures
            marg_b[bucket_b].cart_adds += cell.cart_adds
            marg_b[bucket_b].orders += cell.orders
            marg_b[bucket_b].gmv_cents += cell.gmv_cents

        base_cell = cells.get((base_a, base_b), _CellAggregate())
        base_marg_a = marg_a.get(base_a, _CellAggregate())
        base_marg_b = marg_b.get(base_b, _CellAggregate())
        base_aov = base_cell.aov_cents()
        base_atc = base_cell.atc_rate()

        for (bucket_a, bucket_b), cell in sorted(cells.items()):
            if bucket_a == base_a and bucket_b == base_b:
                continue
            sufficient = (
                cell.exposures >= thresholds.min_bucket_exposures
                and base_cell.exposures >= thresholds.min_bucket_exposures
            )

            joint_aov_delta = (
                _safe_relative_change(cell.aov_cents(), base_aov)
                if (sufficient and cell.orders > 0 and base_aov > 0.0)
                else 0.0
            )
            joint_atc_delta = (
                _safe_relative_change(cell.atc_rate(), base_atc)
                if (sufficient and base_atc > 0.0)
                else 0.0
            )
            aov_breached = (
                sufficient and base_aov > 0.0 and cell.orders > 0
                and joint_aov_delta < thresholds.max_aov_drop_ratio
            )
            atc_breached = (
                sufficient and base_atc > 0.0
                and joint_atc_delta < thresholds.max_atc_drop_ratio
            )
            if not (aov_breached or atc_breached):
                continue

            cell_marg_a = marg_a[bucket_a]
            cell_marg_b = marg_b[bucket_b]
            marg_a_aov_delta = (
                _safe_relative_change(cell_marg_a.aov_cents(), base_marg_a.aov_cents())
                if (cell_marg_a.orders > 0 and base_marg_a.aov_cents() > 0.0)
                else 0.0
            )
            marg_b_aov_delta = (
                _safe_relative_change(cell_marg_b.aov_cents(), base_marg_b.aov_cents())
                if (cell_marg_b.orders > 0 and base_marg_b.aov_cents() > 0.0)
                else 0.0
            )
            marg_a_atc_delta = (
                _safe_relative_change(cell_marg_a.atc_rate(), base_marg_a.atc_rate())
                if base_marg_a.atc_rate() > 0.0
                else 0.0
            )
            marg_b_atc_delta = (
                _safe_relative_change(cell_marg_b.atc_rate(), base_marg_b.atc_rate())
                if base_marg_b.atc_rate() > 0.0
                else 0.0
            )
            marg_a_breached = (
                (base_marg_a.aov_cents() > 0.0 and cell_marg_a.orders > 0
                 and marg_a_aov_delta < thresholds.max_aov_drop_ratio)
                or (base_marg_a.atc_rate() > 0.0
                    and marg_a_atc_delta < thresholds.max_atc_drop_ratio)
            )
            marg_b_breached = (
                (base_marg_b.aov_cents() > 0.0 and cell_marg_b.orders > 0
                 and marg_b_aov_delta < thresholds.max_aov_drop_ratio)
                or (base_marg_b.atc_rate() > 0.0
                    and marg_b_atc_delta < thresholds.max_atc_drop_ratio)
            )

            findings.append(
                InteractionFinding(
                    layer_a=layer_a,
                    bucket_a=bucket_a,
                    layer_b=layer_b,
                    bucket_b=bucket_b,
                    cell_exposures=cell.exposures,
                    cell_orders=cell.orders,
                    joint_aov_delta_ratio=joint_aov_delta,
                    joint_atc_delta_ratio=joint_atc_delta,
                    marginal_a_aov_delta_ratio=marg_a_aov_delta,
                    marginal_b_aov_delta_ratio=marg_b_aov_delta,
                    marginal_a_atc_delta_ratio=marg_a_atc_delta,
                    marginal_b_atc_delta_ratio=marg_b_atc_delta,
                    aov_breached=aov_breached,
                    atc_breached=atc_breached,
                    interaction_only=not (marg_a_breached or marg_b_breached),
                )
            )

    if len(filtered.valid_events) == 0:
        status = "INSUFFICIENT_SAMPLE"
        reason = "no_causally_valid_cross_layer_events_before_cutoff"
    elif findings:
        status = "JOINT_INTERACTION_BREACH"
        combos = ",".join(
            sorted({f"{f.layer_a}:{f.bucket_a}x{f.layer_b}:{f.bucket_b}" for f in findings})
        )
        reason = f"cross_layer_joint_guardrail_breach:{combos}"
    else:
        status = "OK"
        reason = "joint_guardrails_within_tolerance"

    return JointGuardrailReport(
        layer_pairs=tuple(evaluated_pairs),
        epoch_versions=epoch_versions,
        config_digests=config_digests,
        decision_cutoff_ts=decision_cutoff_ts,
        accepted_events=len(filtered.valid_events),
        future_leakage_rejected=filtered.future_leakage_rejected,
        pre_exposure_rejected=filtered.pre_exposure_rejected,
        duplicate_event_rejected=filtered.duplicate_event_rejected,
        findings=tuple(findings),
        breached=bool(findings),
        status=status,
        reason=reason,
    )
