"""M1 分桶配额、请求身份与确定性分流决策数据契约。"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class BucketQuotaSpec:
    """单个实验桶的配额与生效时间声明。"""

    bucket_id: str
    experiment_id: str
    weight: float
    is_baseline: bool = False
    start_ts: int = 0
    end_ts: int = 2147483647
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
    def from_dict(cls, raw: dict[str, Any]) -> "BucketQuotaSpec":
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
class SlotAllocation:
    """单个实验桶在连续哈希槽位空间内的精确映射区间 [slot_start, slot_end)。"""

    bucket_id: str
    experiment_id: str
    slot_start: int
    slot_end: int
    slot_count: int
    target_ratio: float
    exact_ratio: float
    is_baseline: bool
    prior_logit: float

    def contains_slot(self, slot: int) -> bool:
        return self.slot_start <= slot < self.slot_end

    def to_dict(self) -> dict[str, Any]:
        return {
            "bucket_id": self.bucket_id,
            "experiment_id": self.experiment_id,
            "slot_start": self.slot_start,
            "slot_end": self.slot_end,
            "slot_count": self.slot_count,
            "target_ratio": round(self.target_ratio, 8),
            "exact_ratio": round(self.exact_ratio, 8),
            "is_baseline": self.is_baseline,
            "prior_logit": self.prior_logit,
        }


@dataclass(frozen=True)
class QuotaAllocationPlan:
    """某一正交层的完整槽位分摊表与守恒摘要。"""

    layer_id: str
    total_slots: int
    allocations: tuple[SlotAllocation, ...]
    exact_slot_sum: int
    remainder_distributed: int
    prior_entropy: float

    def bucket_ratio_map(self) -> dict[str, float]:
        return {item.bucket_id: item.exact_ratio for item in self.allocations}

    def find_allocation(self, slot: int) -> SlotAllocation:
        for item in self.allocations:
            if item.contains_slot(slot):
                return item
        raise ValueError(f"hash slot {slot} outside [0, {self.total_slots}) in {self.layer_id}")

    def to_dict(self) -> dict[str, Any]:
        return {
            "layer_id": self.layer_id,
            "total_slots": self.total_slots,
            "exact_slot_sum": self.exact_slot_sum,
            "conserved": self.exact_slot_sum == self.total_slots,
            "remainder_distributed": self.remainder_distributed,
            "prior_entropy": round(self.prior_entropy, 8),
            "allocations": [item.to_dict() for item in self.allocations],
        }


@dataclass(frozen=True)
class ShopperIdentity:
    """商超导购首页单次分流请求的会员与设备身份载体。"""

    request_id: str
    shopper_id: str
    device_id: str
    store_id: str
    request_ts: int
    channel: str = "app_home"

    def resolve_routing_key(self) -> tuple[str, str]:
        cleaned_shopper = self.shopper_id.strip()
        if cleaned_shopper:
            return f"shopper:{cleaned_shopper}", "shopper_id"
        cleaned_device = self.device_id.strip()
        if cleaned_device:
            return f"device:{cleaned_device}", "device_id"
        raise ValueError(f"request {self.request_id} missing both shopper_id and device_id")

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "ShopperIdentity":
        return cls(
            request_id=str(raw["request_id"]).strip(),
            shopper_id=str(raw.get("shopper_id", "") or "").strip(),
            device_id=str(raw.get("device_id", "") or "").strip(),
            store_id=str(raw.get("store_id", "store_default")).strip(),
            request_ts=int(raw["request_ts"]),
            channel=str(raw.get("channel", "app_home")).strip(),
        )


@dataclass(frozen=True)
class HashBucketDecision:
    """单层确定性加盐哈希分流裁决明细。"""

    request_id: str
    layer_id: str
    routing_key: str
    key_source: str
    hash_slot: int
    total_slots: int
    bucket_id: str
    experiment_id: str
    is_baseline: bool
    posterior_log_prob: float
    log_likelihood_ratio: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "request_id": self.request_id,
            "layer_id": self.layer_id,
            "routing_key": self.routing_key,
            "key_source": self.key_source,
            "hash_slot": self.hash_slot,
            "total_slots": self.total_slots,
            "bucket_id": self.bucket_id,
            "experiment_id": self.experiment_id,
            "is_baseline": self.is_baseline,
            "posterior_log_prob": round(self.posterior_log_prob, 8),
            "log_likelihood_ratio": round(self.log_likelihood_ratio, 8),
        }
