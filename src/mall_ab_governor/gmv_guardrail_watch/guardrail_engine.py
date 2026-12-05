"""M5 客单价/加购率护栏统计与严格时序防未来窗口事件穿越引擎。"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Sequence

from mall_ab_governor.gmv_guardrail_watch.contracts import (
    BucketGuardrailMetrics,
    GuardrailMetricEvent,
    GuardrailThresholdConfig,
    GuardrailWatchReport,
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
