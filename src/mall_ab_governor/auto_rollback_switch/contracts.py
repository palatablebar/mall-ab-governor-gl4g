"""M6 自动熔断策略、回切凭证与决策结果数据契约。"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class RollbackPolicy:
    """自动熔断回切策略配置。"""

    rollback_on_srm_breach: bool = True
    rollback_on_zero_quota_leakage: bool = True
    rollback_on_guardrail_breach: bool = True
    require_matching_epoch_digest: bool = True
    signing_secret: str = "mall-ab-governor-voucher-hmac-key"

    def to_dict(self) -> dict[str, Any]:
        return {
            "rollback_on_srm_breach": self.rollback_on_srm_breach,
            "rollback_on_zero_quota_leakage": self.rollback_on_zero_quota_leakage,
            "rollback_on_guardrail_breach": self.rollback_on_guardrail_breach,
            "require_matching_epoch_digest": self.require_matching_epoch_digest,
        }


@dataclass(frozen=True)
class RollbackVoucher:
    """带 HMAC-SHA256 签名的流量回切基线凭证。"""

    voucher_id: str
    layer_id: str
    from_epoch: int
    to_epoch: int
    previous_digest: str
    new_digest: str
    baseline_bucket_id: str
    trigger_source: str
    severity: str
    actor: str
    reason: str
    issued_at: int
    signature: str
    evidence: dict[str, Any]

    def to_dict(self) -> dict[str, Any]:
        return {
            "voucher_id": self.voucher_id,
            "layer_id": self.layer_id,
            "from_epoch": self.from_epoch,
            "to_epoch": self.to_epoch,
            "previous_digest": self.previous_digest,
            "new_digest": self.new_digest,
            "baseline_bucket_id": self.baseline_bucket_id,
            "trigger_source": self.trigger_source,
            "severity": self.severity,
            "actor": self.actor,
            "reason": self.reason,
            "issued_at": self.issued_at,
            "signature": self.signature,
            "evidence": self.evidence,
        }


@dataclass(frozen=True)
class CircuitBreakerDecision:
    """单次自动熔断评估的最终执行结果。"""

    layer_id: str
    action: str
    triggered: bool
    trigger_source: str
    severity: str
    from_epoch: int
    to_epoch: int
    cache_evicted_entries: int
    voucher: RollbackVoucher | None
    reason: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "layer_id": self.layer_id,
            "action": self.action,
            "triggered": self.triggered,
            "trigger_source": self.trigger_source,
            "severity": self.severity,
            "from_epoch": self.from_epoch,
            "to_epoch": self.to_epoch,
            "cache_evicted_entries": self.cache_evicted_entries,
            "voucher": self.voucher.to_dict() if self.voucher is not None else None,
            "reason": self.reason,
        }
