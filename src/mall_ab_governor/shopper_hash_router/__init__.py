"""M1 会员/设备确定性加盐哈希分桶模块公开门面。"""

from mall_ab_governor.shopper_hash_router.contracts import (
    BucketQuotaSpec,
    HashBucketDecision,
    QuotaAllocationPlan,
    ShopperIdentity,
    SlotAllocation,
)
from mall_ab_governor.shopper_hash_router.service import ShopperHashRouterService

__all__ = [
    "BucketQuotaSpec",
    "HashBucketDecision",
    "QuotaAllocationPlan",
    "ShopperIdentity",
    "SlotAllocation",
    "ShopperHashRouterService",
]
