"""M6 SRM 偏斜或护栏击穿自动触发熔断回切基线与凭证签发公开门面。"""

from mall_ab_governor.auto_rollback_switch.contracts import (
    CircuitBreakerDecision,
    CircuitDiagnosticTicket,
    JointCircuitDecision,
    RecoveryActionResult,
    RecoveryPlan,
    RollbackPolicy,
    RollbackVoucher,
)
from mall_ab_governor.auto_rollback_switch.service import AutoRollbackSwitchService

__all__ = [
    "CircuitBreakerDecision",
    "CircuitDiagnosticTicket",
    "JointCircuitDecision",
    "RecoveryActionResult",
    "RecoveryPlan",
    "RollbackPolicy",
    "RollbackVoucher",
    "AutoRollbackSwitchService",
]
