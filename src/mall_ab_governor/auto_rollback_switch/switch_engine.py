"""M6 熔断触发条件判定与回切凭证 HMAC 签发引擎。"""

from __future__ import annotations

import hashlib
import hmac
import json
from dataclasses import dataclass, replace
from typing import Any, Sequence

from mall_ab_governor.auto_rollback_switch.contracts import (
    RollbackPolicy,
    RollbackVoucher,
)
from mall_ab_governor.gmv_guardrail_watch.contracts import GuardrailWatchReport
from mall_ab_governor.srm_chi_detector.contracts import SrmEvaluationReport
from mall_ab_governor.traffic_epoch_store.contracts import (
    EpochBucketRule,
    TrafficEpochRecord,
)


@dataclass(frozen=True)
class TriggerAssessment:
    """对 SRM 与护栏报告综合研判后的熔断触发结论。"""

    should_rollback: bool
    trigger_source: str
    severity: str
    reason: str
    stale_report_rejected: bool
    evidence: dict[str, Any]


def assess_rollback_triggers(
    active_epoch: TrafficEpochRecord,
    policy: RollbackPolicy,
    srm_report: SrmEvaluationReport | None = None,
    guardrail_report: GuardrailWatchReport | None = None,
) -> TriggerAssessment:
    """结合当前活跃 WAL 版本校验报告新鲜度并判定是否触发熔断回切。"""
    if active_epoch.status == "ROLLED_BACK":
        return TriggerAssessment(
            should_rollback=False,
            trigger_source="NONE",
            severity="NONE",
            reason="layer_already_rolled_back_to_baseline",
            stale_report_rejected=False,
            evidence={"current_status": active_epoch.status, "epoch_version": active_epoch.epoch_version},
        )

    stale_reasons: list[str] = []
    if policy.require_matching_epoch_digest:
        if srm_report is not None and (
            srm_report.epoch_version != active_epoch.epoch_version
            or srm_report.config_digest != active_epoch.config_digest
        ):
            stale_reasons.append(
                f"srm_epoch_mismatch({srm_report.epoch_version}!={active_epoch.epoch_version})"
            )
            srm_report = None
        if guardrail_report is not None and (
            guardrail_report.epoch_version != active_epoch.epoch_version
            or guardrail_report.config_digest != active_epoch.config_digest
        ):
            stale_reasons.append(
                f"guardrail_epoch_mismatch({guardrail_report.epoch_version}!={active_epoch.epoch_version})"
            )
            guardrail_report = None

    srm_triggered = False
    srm_critical = False
    guardrail_triggered = False
    evidence: dict[str, Any] = {
        "layer_id": active_epoch.layer_id,
        "epoch_version": active_epoch.epoch_version,
        "config_digest": active_epoch.config_digest,
    }

    if srm_report is not None:
        evidence["srm"] = {
            "status": srm_report.status,
            "chi2_stat": round(srm_report.chi2_stat, 6),
            "p_value": round(srm_report.p_value, 10),
            "total_observed": srm_report.total_observed,
            "leaked_buckets": list(srm_report.leaked_buckets),
        }
        if srm_report.status == "ZERO_QUOTA_LEAKAGE" and policy.rollback_on_zero_quota_leakage:
            srm_triggered = True
            srm_critical = True
        elif srm_report.breached and policy.rollback_on_srm_breach:
            srm_triggered = True

    if guardrail_report is not None:
        evidence["guardrail"] = {
            "status": guardrail_report.status,
            "breached_buckets": list(guardrail_report.breached_buckets),
            "accepted_events": guardrail_report.accepted_events,
            "future_leakage_rejected": guardrail_report.future_leakage_rejected,
            "pre_exposure_rejected": guardrail_report.pre_exposure_rejected,
        }
        if guardrail_report.breached and policy.rollback_on_guardrail_breach:
            guardrail_triggered = True

    if srm_triggered and guardrail_triggered:
        return TriggerAssessment(
            should_rollback=True,
            trigger_source="SRM_AND_GUARDRAIL_DUAL_BREACH",
            severity="CRITICAL",
            reason="both_srm_and_gmv_guardrail_breached",
            stale_report_rejected=bool(stale_reasons),
            evidence=evidence,
        )
    if srm_triggered:
        return TriggerAssessment(
            should_rollback=True,
            trigger_source="ZERO_QUOTA_LEAKAGE" if srm_critical else "SRM_CHI2_BREACH",
            severity="CRITICAL" if srm_critical else "HIGH",
            reason=srm_report.reason if srm_report is not None else "srm_breach",
            stale_report_rejected=bool(stale_reasons),
            evidence=evidence,
        )
    if guardrail_triggered:
        return TriggerAssessment(
            should_rollback=True,
            trigger_source="GMV_ATC_GUARDRAIL_BREACH",
            severity="HIGH",
            reason=guardrail_report.reason if guardrail_report is not None else "guardrail_breach",
            stale_report_rejected=bool(stale_reasons),
            evidence=evidence,
        )

    if stale_reasons:
        return TriggerAssessment(
            should_rollback=False,
            trigger_source="STALE_REPORT_IGNORED",
            severity="NONE",
            reason=";".join(stale_reasons),
            stale_report_rejected=True,
            evidence=evidence,
        )

    return TriggerAssessment(
        should_rollback=False,
        trigger_source="NONE",
        severity="NONE",
        reason="all_checks_healthy",
        stale_report_rejected=False,
        evidence=evidence,
    )


def sign_rollback_voucher(
    layer_id: str,
    from_epoch: int,
    to_epoch: int,
    previous_digest: str,
    new_digest: str,
    baseline_bucket_id: str,
    trigger_source: str,
    severity: str,
    actor: str,
    reason: str,
    issued_at: int,
    evidence: dict[str, Any],
    signing_secret: str,
) -> RollbackVoucher:
    """使用 HMAC-SHA256 对回切凭证核心字段签发防篡改签名。"""
    signing_payload = {
        "layer_id": layer_id,
        "from_epoch": from_epoch,
        "to_epoch": to_epoch,
        "previous_digest": previous_digest,
        "new_digest": new_digest,
        "baseline_bucket_id": baseline_bucket_id,
        "trigger_source": trigger_source,
        "severity": severity,
        "actor": actor,
        "reason": reason,
        "issued_at": issued_at,
    }
    serialized = json.dumps(
        signing_payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")
    ).encode("utf-8")
    signature = hmac.new(
        signing_secret.encode("utf-8"),
        serialized,
        hashlib.sha256,
    ).hexdigest()
    voucher_id = "vch_" + hashlib.sha256(
        f"{layer_id}:{from_epoch}->{to_epoch}:{issued_at}:{signature[:12]}".encode("utf-8")
    ).hexdigest()[:16]

    return RollbackVoucher(
        voucher_id=voucher_id,
        layer_id=layer_id,
        from_epoch=from_epoch,
        to_epoch=to_epoch,
        previous_digest=previous_digest,
        new_digest=new_digest,
        baseline_bucket_id=baseline_bucket_id,
        trigger_source=trigger_source,
        severity=severity,
        actor=actor,
        reason=reason,
        issued_at=issued_at,
        signature=signature,
        evidence=evidence,
    )


def verify_rollback_voucher_signature(voucher: RollbackVoucher, signing_secret: str) -> bool:
    """核验回切凭证的 HMAC-SHA256 签名完整性。"""
    signing_payload = {
        "layer_id": voucher.layer_id,
        "from_epoch": voucher.from_epoch,
        "to_epoch": voucher.to_epoch,
        "previous_digest": voucher.previous_digest,
        "new_digest": voucher.new_digest,
        "baseline_bucket_id": voucher.baseline_bucket_id,
        "trigger_source": voucher.trigger_source,
        "severity": voucher.severity,
        "actor": voucher.actor,
        "reason": voucher.reason,
        "issued_at": voucher.issued_at,
    }
    serialized = json.dumps(
        signing_payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")
    ).encode("utf-8")
    expected = hmac.new(
        signing_secret.encode("utf-8"),
        serialized,
        hashlib.sha256,
    ).hexdigest()
    return hmac.compare_digest(expected, voucher.signature)


def build_recovery_step_buckets(
    original_buckets: Sequence[EpochBucketRule],
    baseline_bucket_id: str,
    fraction: float,
) -> list[EpochBucketRule]:
    """按恢复阶梯比例缩放处理桶权重，剩余流量守恒回补基线桶。

    ``fraction`` 为原处理桶权重的恢复比例：0 表示全部停留在基线（回切态），
    1.0 表示完整恢复原始权重。处理桶按 ``weight * fraction`` 缩放，差额
    ``Σ(原处理权重) * (1 - fraction)`` 全部回补基线桶，保证总权重严格守恒，
    且任何单步都不会越过阶梯直接跳回原权重。
    """
    if fraction <= 0.0 or fraction > 1.0:
        raise ValueError(f"recovery fraction must be within (0, 1]: {fraction}")
    if not any(b.bucket_id == baseline_bucket_id for b in original_buckets):
        raise ValueError(f"baseline bucket {baseline_bucket_id} missing in recovery source")
    treatment_weight_sum = sum(
        b.weight for b in original_buckets if b.bucket_id != baseline_bucket_id
    )
    baseline_top_up = treatment_weight_sum * (1.0 - fraction)
    stepped: list[EpochBucketRule] = []
    for rule in original_buckets:
        if rule.bucket_id == baseline_bucket_id:
            stepped.append(replace(rule, weight=rule.weight + baseline_top_up))
        else:
            stepped.append(replace(rule, weight=rule.weight * fraction))
    return stepped
