"""M6 自动熔断策略、回切凭证、联合诊断单与受控恢复数据契约。"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from mall_ab_governor.traffic_epoch_store.contracts import EpochBucketRule


@dataclass(frozen=True)
class RollbackPolicy:
    """自动熔断回切策略配置（含连续窗口防抖与受控恢复阶梯）。"""

    rollback_on_srm_breach: bool = True
    rollback_on_zero_quota_leakage: bool = True
    rollback_on_guardrail_breach: bool = True
    rollback_on_joint_guardrail_breach: bool = True
    require_matching_epoch_digest: bool = True
    consecutive_breach_windows: int = 2
    immediate_breach_sources: tuple[str, ...] = ("ZERO_QUOTA_LEAKAGE",)
    recovery_ladder: tuple[float, ...] = (0.25, 0.5, 1.0)
    signing_secret: str = "mall-ab-governor-voucher-hmac-key"

    def validate(self) -> None:
        if self.consecutive_breach_windows < 1:
            raise ValueError("consecutive_breach_windows must be >= 1")
        if len(self.recovery_ladder) < 2:
            raise ValueError(
                "recovery_ladder must contain at least 2 steps; "
                "one-shot restore to original weights is forbidden"
            )
        if self.recovery_ladder[-1] != 1.0:
            raise ValueError("recovery_ladder final step must be exactly 1.0")
        previous = 0.0
        for fraction in self.recovery_ladder:
            if fraction <= 0.0 or fraction > 1.0:
                raise ValueError(f"recovery_ladder fraction out of (0, 1]: {fraction}")
            if fraction <= previous:
                raise ValueError("recovery_ladder must be strictly increasing")
            previous = fraction

    def to_dict(self) -> dict[str, Any]:
        return {
            "rollback_on_srm_breach": self.rollback_on_srm_breach,
            "rollback_on_zero_quota_leakage": self.rollback_on_zero_quota_leakage,
            "rollback_on_guardrail_breach": self.rollback_on_guardrail_breach,
            "rollback_on_joint_guardrail_breach": self.rollback_on_joint_guardrail_breach,
            "require_matching_epoch_digest": self.require_matching_epoch_digest,
            "consecutive_breach_windows": self.consecutive_breach_windows,
            "immediate_breach_sources": list(self.immediate_breach_sources),
            "recovery_ladder": list(self.recovery_ladder),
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
    """单次自动熔断评估的最终执行结果（含连续窗口防抖进度）。"""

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
    consecutive_breaches: int = 0
    required_windows: int = 1
    window_marker: str = ""
    confirmed_windows: tuple[str, ...] = ()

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
            "consecutive_breaches": self.consecutive_breaches,
            "required_windows": self.required_windows,
            "window_marker": self.window_marker,
            "confirmed_windows": list(self.confirmed_windows),
        }


@dataclass(frozen=True)
class CircuitDiagnosticTicket:
    """跨层联合下跌诊断单：定位交互组合、连续确认窗口与各层回切结果。"""

    ticket_id: str
    trigger_source: str
    interaction_layer_a: str
    interaction_bucket_a: str
    interaction_layer_b: str
    interaction_bucket_b: str
    joint_aov_delta_ratio: float
    joint_atc_delta_ratio: float
    marginal_a_aov_delta_ratio: float
    marginal_b_aov_delta_ratio: float
    interaction_only: bool
    confirmed_windows: tuple[str, ...]
    rollback_results: tuple[dict[str, Any], ...]
    issued_at: int
    reason: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "ticket_id": self.ticket_id,
            "trigger_source": self.trigger_source,
            "interaction_layer_a": self.interaction_layer_a,
            "interaction_bucket_a": self.interaction_bucket_a,
            "interaction_layer_b": self.interaction_layer_b,
            "interaction_bucket_b": self.interaction_bucket_b,
            "joint_aov_delta_ratio": round(self.joint_aov_delta_ratio, 6),
            "joint_atc_delta_ratio": round(self.joint_atc_delta_ratio, 6),
            "marginal_a_aov_delta_ratio": round(self.marginal_a_aov_delta_ratio, 6),
            "marginal_b_aov_delta_ratio": round(self.marginal_b_aov_delta_ratio, 6),
            "interaction_only": self.interaction_only,
            "confirmed_windows": list(self.confirmed_windows),
            "rollback_results": [dict(item) for item in self.rollback_results],
            "issued_at": self.issued_at,
            "reason": self.reason,
        }


@dataclass(frozen=True)
class JointCircuitDecision:
    """跨层联合熔断编排结果：各涉事层单层决策与联合诊断单。"""

    action: str
    triggered: bool
    trigger_source: str
    interaction: dict[str, Any] | None
    layer_decisions: tuple[CircuitBreakerDecision, ...]
    diagnostic_ticket: CircuitDiagnosticTicket | None
    consecutive_breaches: int
    required_windows: int
    reason: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "action": self.action,
            "triggered": self.triggered,
            "trigger_source": self.trigger_source,
            "interaction": self.interaction,
            "layer_decisions": [item.to_dict() for item in self.layer_decisions],
            "diagnostic_ticket": (
                self.diagnostic_ticket.to_dict() if self.diagnostic_ticket is not None else None
            ),
            "consecutive_breaches": self.consecutive_breaches,
            "required_windows": self.required_windows,
            "reason": self.reason,
        }


@dataclass(frozen=True)
class RecoveryPlan:
    """回切后受控放量恢复计划：阶梯权重逐步恢复，禁止一次性切回原权重。"""

    plan_id: str
    layer_id: str
    status: str
    original_buckets: tuple[EpochBucketRule, ...]
    ladder: tuple[float, ...]
    current_step: int
    created_at: int
    updated_at: int
    actor: str
    reason: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "plan_id": self.plan_id,
            "layer_id": self.layer_id,
            "status": self.status,
            "original_buckets": [item.to_dict() for item in self.original_buckets],
            "ladder": list(self.ladder),
            "current_step": self.current_step,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
            "actor": self.actor,
            "reason": self.reason,
        }


@dataclass(frozen=True)
class RecoveryActionResult:
    """受控恢复单步执行结果。"""

    plan_id: str
    layer_id: str
    action: str
    step_index: int
    total_steps: int
    restore_fraction: float
    from_epoch: int
    to_epoch: int
    layer_status: str
    reason: str
    plan: RecoveryPlan | None = field(default=None)

    def to_dict(self) -> dict[str, Any]:
        return {
            "plan_id": self.plan_id,
            "layer_id": self.layer_id,
            "action": self.action,
            "step_index": self.step_index,
            "total_steps": self.total_steps,
            "restore_fraction": round(self.restore_fraction, 6),
            "from_epoch": self.from_epoch,
            "to_epoch": self.to_epoch,
            "layer_status": self.layer_status,
            "reason": self.reason,
            "plan": self.plan.to_dict() if self.plan is not None else None,
        }
