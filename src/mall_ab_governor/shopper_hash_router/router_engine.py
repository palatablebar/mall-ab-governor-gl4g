"""M1 确定性加盐哈希、最大余额法配额守恒分摊与数值稳定对数似然核心算法。"""

from __future__ import annotations

import hashlib
import math
from decimal import Decimal, ROUND_FLOOR
from typing import Sequence

from mall_ab_governor.shopper_hash_router.contracts import (
    BucketQuotaSpec,
    HashBucketDecision,
    QuotaAllocationPlan,
    ShopperIdentity,
    SlotAllocation,
)

PROBABILITY_FLOOR = 1e-15


def compute_salted_hash_slot(routing_key: str, layer_salt: str, total_slots: int) -> int:
    """使用 SHA-256 对 (layer_salt, routing_key) 计算确定性无偏哈希槽位。"""
    if total_slots <= 0:
        raise ValueError("total_slots must be positive")
    if not routing_key.strip():
        raise ValueError("routing_key must not be empty")
    if not layer_salt.strip():
        raise ValueError("layer_salt must not be empty")
    material = f"{layer_salt.strip()}::{routing_key.strip()}".encode("utf-8")
    digest = hashlib.sha256(material).digest()
    numeric_hash = int.from_bytes(digest[:8], byteorder="big", signed=False)
    return numeric_hash % total_slots


def stable_log_softmax(logits: Sequence[float]) -> list[float]:
    """数值稳定 log-softmax：平移最大值消除 exp 上溢与下溢。"""
    if not logits:
        raise ValueError("logits sequence must not be empty")
    for val in logits:
        if not math.isfinite(val):
            raise ValueError(f"non-finite logit detected: {val!r}")
    max_logit = max(logits)
    shifted_sum = 0.0
    for val in logits:
        shifted_sum += math.exp(val - max_logit)
    log_denom = max_logit + math.log(shifted_sum)
    return [val - log_denom for val in logits]


def stable_log_likelihood(
    probabilities: Sequence[float],
    observed_counts: Sequence[int],
) -> float:
    """对数似然数值稳定归约：钳制极小概率并校验非负观测频次。"""
    if len(probabilities) != len(observed_counts):
        raise ValueError("probabilities and observed_counts must have identical length")
    if not probabilities:
        return 0.0
    total_ll = 0.0
    for prob, count in zip(probabilities, observed_counts):
        if count < 0:
            raise ValueError(f"negative observed count: {count}")
        if not math.isfinite(prob) or prob < 0.0:
            raise ValueError(f"invalid probability value: {prob!r}")
        if count == 0:
            continue
        clamped = max(prob, PROBABILITY_FLOOR)
        total_ll += float(count) * math.log(clamped)
    return total_ll


def compute_distribution_entropy(log_probs: Sequence[float]) -> float:
    """根据对数概率分布计算香农熵（nats），屏蔽零概率项。"""
    entropy = 0.0
    for lp in log_probs:
        if not math.isfinite(lp):
            continue
        prob = math.exp(lp)
        if prob > PROBABILITY_FLOOR:
            entropy -= prob * lp
    return max(0.0, entropy)


def allocate_bucket_slots(
    layer_id: str,
    specs: Sequence[BucketQuotaSpec],
    total_slots: int,
) -> QuotaAllocationPlan:
    """使用最大余额法（Hamilton Method）+ Decimal 精确分摊槽位，严格满足总槽位守恒。"""
    if total_slots <= 0:
        raise ValueError("total_slots must be positive")
    if not specs:
        raise ValueError(f"layer {layer_id} requires at least one bucket spec")

    seen_ids: set[str] = set()
    dec_weights: list[tuple[BucketQuotaSpec, Decimal]] = []
    total_weight = Decimal("0")
    for spec in specs:
        if not spec.bucket_id:
            raise ValueError("bucket_id must not be empty")
        if spec.bucket_id in seen_ids:
            raise ValueError(f"duplicate bucket_id in layer {layer_id}: {spec.bucket_id}")
        if not math.isfinite(spec.weight) or spec.weight < 0.0:
            raise ValueError(f"invalid weight {spec.weight} for bucket {spec.bucket_id}")
        seen_ids.add(spec.bucket_id)
        d_weight = Decimal(str(spec.weight))
        dec_weights.append((spec, d_weight))
        total_weight += d_weight

    if total_weight <= Decimal("0"):
        raise ValueError(f"layer {layer_id} total weight must be strictly positive")

    total_slots_dec = Decimal(total_slots)
    preliminary: list[dict[str, object]] = []
    floor_sum = 0
    for idx, (spec, d_weight) in enumerate(dec_weights):
        exact_quota = (d_weight * total_slots_dec) / total_weight
        floor_slots = int(exact_quota.to_integral_value(rounding=ROUND_FLOOR))
        remainder = exact_quota - Decimal(floor_slots)
        floor_sum += floor_slots
        preliminary.append(
            {
                "idx": idx,
                "spec": spec,
                "target_ratio": float(d_weight / total_weight),
                "floor_slots": floor_slots,
                "remainder": remainder,
            }
        )

    leftover = total_slots - floor_sum
    if leftover > 0:
        ranked = sorted(
            preliminary,
            key=lambda item: (
                -item["remainder"],  # type: ignore[operator]
                item["spec"].bucket_id,  # type: ignore[union-attr]
            ),
        )
        for rank_idx in range(leftover):
            ranked[rank_idx]["floor_slots"] = int(ranked[rank_idx]["floor_slots"]) + 1  # type: ignore[arg-type]

    allocations: list[SlotAllocation] = []
    cursor = 0
    for item in preliminary:
        spec = item["spec"]
        assert isinstance(spec, BucketQuotaSpec)
        count = int(item["floor_slots"])  # type: ignore[arg-type]
        slot_start = cursor
        slot_end = cursor + count
        cursor = slot_end
        allocations.append(
            SlotAllocation(
                bucket_id=spec.bucket_id,
                experiment_id=spec.experiment_id,
                slot_start=slot_start,
                slot_end=slot_end,
                slot_count=count,
                target_ratio=float(item["target_ratio"]),  # type: ignore[arg-type]
                exact_ratio=count / float(total_slots),
                is_baseline=spec.is_baseline,
                prior_logit=spec.prior_logit,
            )
        )

    logits = [alloc.prior_logit for alloc in allocations]
    log_probs = stable_log_softmax(logits)
    entropy = compute_distribution_entropy(log_probs)

    return QuotaAllocationPlan(
        layer_id=layer_id,
        total_slots=total_slots,
        allocations=tuple(allocations),
        exact_slot_sum=cursor,
        remainder_distributed=leftover,
        prior_entropy=entropy,
    )


def route_shopper_with_plan(
    identity: ShopperIdentity,
    layer_salt: str,
    plan: QuotaAllocationPlan,
) -> HashBucketDecision:
    """根据已守恒分摊的槽位表执行单层确定性路由并计算对数似然比。"""
    routing_key, key_source = identity.resolve_routing_key()
    slot = compute_salted_hash_slot(routing_key, layer_salt, plan.total_slots)
    matched = plan.find_allocation(slot)

    logits = [alloc.prior_logit for alloc in plan.allocations]
    log_probs = stable_log_softmax(logits)
    bucket_log_prob = 0.0
    baseline_log_prob = log_probs[0]
    for alloc, lp in zip(plan.allocations, log_probs):
        if alloc.bucket_id == matched.bucket_id:
            bucket_log_prob = lp
        if alloc.is_baseline:
            baseline_log_prob = lp

    return HashBucketDecision(
        request_id=identity.request_id,
        layer_id=plan.layer_id,
        routing_key=routing_key,
        key_source=key_source,
        hash_slot=slot,
        total_slots=plan.total_slots,
        bucket_id=matched.bucket_id,
        experiment_id=matched.experiment_id,
        is_baseline=matched.is_baseline,
        posterior_log_prob=bucket_log_prob,
        log_likelihood_ratio=bucket_log_prob - baseline_log_prob,
    )
