"""M1 会员/设备确定性加盐哈希分桶对外服务门面。"""

from __future__ import annotations

from typing import Any, Sequence

from mall_ab_governor.shopper_hash_router.contracts import (
    BucketQuotaSpec,
    HashBucketDecision,
    QuotaAllocationPlan,
    ShopperIdentity,
)
from mall_ab_governor.shopper_hash_router.router_engine import (
    allocate_bucket_slots,
    compute_salted_hash_slot,
    route_shopper_with_plan,
    stable_log_likelihood,
    stable_log_softmax,
)


class ShopperHashRouterService:
    """编排槽位守恒分摊、确定性加盐路由与对数似然核验。"""

    def __init__(self, default_total_slots: int = 10000) -> None:
        if default_total_slots <= 0:
            raise ValueError("default_total_slots must be positive")
        self._default_total_slots = default_total_slots

    @property
    def default_total_slots(self) -> int:
        return self._default_total_slots

    def build_quota_plan(
        self,
        layer_id: str,
        specs: Sequence[BucketQuotaSpec],
        total_slots: int | None = None,
    ) -> QuotaAllocationPlan:
        slots = self._default_total_slots if total_slots is None else total_slots
        return allocate_bucket_slots(layer_id=layer_id, specs=specs, total_slots=slots)

    def hash_slot_for(self, routing_key: str, layer_salt: str, total_slots: int | None = None) -> int:
        slots = self._default_total_slots if total_slots is None else total_slots
        return compute_salted_hash_slot(routing_key=routing_key, layer_salt=layer_salt, total_slots=slots)

    def route_request(
        self,
        identity: ShopperIdentity,
        layer_salt: str,
        plan: QuotaAllocationPlan,
    ) -> HashBucketDecision:
        return route_shopper_with_plan(identity=identity, layer_salt=layer_salt, plan=plan)

    def route_batch(
        self,
        identities: Sequence[ShopperIdentity],
        layer_salt: str,
        plan: QuotaAllocationPlan,
    ) -> list[HashBucketDecision]:
        return [self.route_request(item, layer_salt, plan) for item in identities]

    def evaluate_prior_log_softmax(self, logits: Sequence[float]) -> list[float]:
        return stable_log_softmax(logits)

    def evaluate_observed_log_likelihood(
        self,
        plan: QuotaAllocationPlan,
        observed_counts: dict[str, int],
    ) -> dict[str, Any]:
        probabilities = [alloc.exact_ratio for alloc in plan.allocations]
        counts = [int(observed_counts.get(alloc.bucket_id, 0)) for alloc in plan.allocations]
        total_obs = sum(counts)
        log_lik = stable_log_likelihood(probabilities, counts)
        avg_ll = (log_lik / total_obs) if total_obs > 0 else 0.0
        return {
            "layer_id": plan.layer_id,
            "total_observed": total_obs,
            "log_likelihood": round(log_lik, 6),
            "avg_log_likelihood": round(avg_ll, 6),
            "exact_slot_sum": plan.exact_slot_sum,
            "total_slots": plan.total_slots,
            "conserved": plan.exact_slot_sum == plan.total_slots,
        }

    def verify_slot_conservation(self, plan: QuotaAllocationPlan) -> dict[str, Any]:
        contiguous = True
        expected_cursor = 0
        for alloc in plan.allocations:
            if alloc.slot_start != expected_cursor or alloc.slot_end != expected_cursor + alloc.slot_count:
                contiguous = False
                break
            expected_cursor = alloc.slot_end
        conserved = contiguous and expected_cursor == plan.total_slots and plan.exact_slot_sum == plan.total_slots
        return {
            "layer_id": plan.layer_id,
            "total_slots": plan.total_slots,
            "exact_slot_sum": plan.exact_slot_sum,
            "contiguous": contiguous,
            "conserved": conserved,
            "bucket_count": len(plan.allocations),
        }
