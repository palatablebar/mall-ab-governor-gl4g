"""M6 自动熔断回切基线对外服务门面。"""

from __future__ import annotations

import time
from typing import Any

from mall_ab_governor.auto_rollback_switch.contracts import (
    CircuitBreakerDecision,
    RollbackPolicy,
    RollbackVoucher,
)
from mall_ab_governor.auto_rollback_switch.switch_engine import (
    assess_rollback_triggers,
    sign_rollback_voucher,
    verify_rollback_voucher_signature,
)
from mall_ab_governor.gmv_guardrail_watch.contracts import GuardrailWatchReport
from mall_ab_governor.srm_chi_detector.contracts import SrmEvaluationReport
from mall_ab_governor.traffic_epoch_store.service import TrafficEpochStoreService


class AutoRollbackSwitchService:
    """结合 M4 SRM 检验与 M5 护栏报告，驱动 M3 原子回切基线并签发签名凭证。"""

    def __init__(
        self,
        epoch_store: TrafficEpochStoreService,
        policy: RollbackPolicy | None = None,
    ) -> None:
        self._epoch_store = epoch_store
        self._policy = policy or RollbackPolicy()

    @property
    def policy(self) -> RollbackPolicy:
        return self._policy

    def evaluate_and_act(
        self,
        layer_id: str,
        srm_report: SrmEvaluationReport | None = None,
        guardrail_report: GuardrailWatchReport | None = None,
        actor: str = "auto_rollback_switch",
        now_ts: int | None = None,
    ) -> CircuitBreakerDecision:
        active_epoch = self._epoch_store.get_active_epoch(layer_id)
        assessment = assess_rollback_triggers(
            active_epoch=active_epoch,
            policy=self._policy,
            srm_report=srm_report,
            guardrail_report=guardrail_report,
        )
        if not assessment.should_rollback:
            action = "ALREADY_ROLLED_BACK" if active_epoch.status == "ROLLED_BACK" else (
                "STALE_REPORT_IGNORED" if assessment.stale_report_rejected else "KEEP_ACTIVE"
            )
            return CircuitBreakerDecision(
                layer_id=layer_id,
                action=action,
                triggered=False,
                trigger_source=assessment.trigger_source,
                severity=assessment.severity,
                from_epoch=active_epoch.epoch_version,
                to_epoch=active_epoch.epoch_version,
                cache_evicted_entries=0,
                voucher=None,
                reason=assessment.reason,
            )

        ts = int(time.time()) if now_ts is None else int(now_ts)
        previous, updated, invalidation = self._epoch_store.rollback_layer_to_baseline(
            layer_id=layer_id,
            expected_version=active_epoch.epoch_version,
            actor=actor,
            reason=f"{assessment.trigger_source}:{assessment.reason}",
            now_ts=ts,
        )
        voucher = sign_rollback_voucher(
            layer_id=layer_id,
            from_epoch=previous.epoch_version,
            to_epoch=updated.epoch_version,
            previous_digest=previous.config_digest,
            new_digest=updated.config_digest,
            baseline_bucket_id=updated.baseline_bucket_id,
            trigger_source=assessment.trigger_source,
            severity=assessment.severity,
            actor=actor,
            reason=assessment.reason,
            issued_at=ts,
            evidence=assessment.evidence,
            signing_secret=self._policy.signing_secret,
        )
        return CircuitBreakerDecision(
            layer_id=layer_id,
            action="ROLLED_BACK_TO_BASELINE",
            triggered=True,
            trigger_source=assessment.trigger_source,
            severity=assessment.severity,
            from_epoch=previous.epoch_version,
            to_epoch=updated.epoch_version,
            cache_evicted_entries=invalidation.evicted_entries,
            voucher=voucher,
            reason=assessment.reason,
        )

    def manual_rollback(
        self,
        layer_id: str,
        actor: str,
        reason: str,
        now_ts: int | None = None,
        extra_evidence: dict[str, Any] | None = None,
    ) -> CircuitBreakerDecision:
        active_epoch = self._epoch_store.get_active_epoch(layer_id)
        if active_epoch.status == "ROLLED_BACK":
            return CircuitBreakerDecision(
                layer_id=layer_id,
                action="ALREADY_ROLLED_BACK",
                triggered=False,
                trigger_source="MANUAL_OVERRIDE",
                severity="NONE",
                from_epoch=active_epoch.epoch_version,
                to_epoch=active_epoch.epoch_version,
                cache_evicted_entries=0,
                voucher=None,
                reason="layer_already_at_baseline",
            )
        ts = int(time.time()) if now_ts is None else int(now_ts)
        previous, updated, invalidation = self._epoch_store.rollback_layer_to_baseline(
            layer_id=layer_id,
            expected_version=active_epoch.epoch_version,
            actor=actor,
            reason=f"MANUAL_ROLLBACK:{reason}",
            now_ts=ts,
        )
        evidence = {"manual_reason": reason, **(extra_evidence or {})}
        voucher = sign_rollback_voucher(
            layer_id=layer_id,
            from_epoch=previous.epoch_version,
            to_epoch=updated.epoch_version,
            previous_digest=previous.config_digest,
            new_digest=updated.config_digest,
            baseline_bucket_id=updated.baseline_bucket_id,
            trigger_source="MANUAL_OVERRIDE",
            severity="HIGH",
            actor=actor,
            reason=reason,
            issued_at=ts,
            evidence=evidence,
            signing_secret=self._policy.signing_secret,
        )
        return CircuitBreakerDecision(
            layer_id=layer_id,
            action="ROLLED_BACK_TO_BASELINE",
            triggered=True,
            trigger_source="MANUAL_OVERRIDE",
            severity="HIGH",
            from_epoch=previous.epoch_version,
            to_epoch=updated.epoch_version,
            cache_evicted_entries=invalidation.evicted_entries,
            voucher=voucher,
            reason=reason,
        )

    def verify_voucher(self, voucher: RollbackVoucher) -> bool:
        return verify_rollback_voucher_signature(voucher, self._policy.signing_secret)
