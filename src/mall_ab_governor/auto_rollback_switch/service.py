"""M6 自动熔断回切基线对外服务门面（连续窗口防抖 + 联合诊断 + 受控恢复）。"""

from __future__ import annotations

import hashlib
import time
from typing import Any

from mall_ab_governor.auto_rollback_switch.contracts import (
    CircuitBreakerDecision,
    CircuitDiagnosticTicket,
    JointCircuitDecision,
    RecoveryActionResult,
    RecoveryPlan,
    RollbackPolicy,
    RollbackVoucher,
)
from mall_ab_governor.auto_rollback_switch.state_store import (
    CircuitStateRepository,
)
from mall_ab_governor.auto_rollback_switch.switch_engine import (
    assess_rollback_triggers,
    build_recovery_step_buckets,
    sign_rollback_voucher,
    verify_rollback_voucher_signature,
)
from mall_ab_governor.core.ab_wal_db import AbWalDatabase, compute_sha256_hex
from mall_ab_governor.gmv_guardrail_watch.contracts import (
    GuardrailWatchReport,
    JointGuardrailReport,
)
from mall_ab_governor.srm_chi_detector.contracts import SrmEvaluationReport
from mall_ab_governor.traffic_epoch_store.contracts import TrafficEpochRecord
from mall_ab_governor.traffic_epoch_store.service import TrafficEpochStoreService

TRIGGER_SOURCE_JOINT = "CROSS_LAYER_JOINT_BREACH"


class AutoRollbackSwitchService:
    """结合 M4 SRM 检验与 M5 护栏报告，驱动 M3 原子回切基线并签发签名凭证。

    熔断触发具备连续窗口确认防抖：单次瞬时毛刺仅登记为待确认窗口，
    连续 ``consecutive_breach_windows`` 个窗口击穿才执行回切；结构性
    0 配额泄漏等 ``immediate_breach_sources`` 不受防抖限制立即止损。
    回切后的放量必须经受控恢复阶梯逐步推进，禁止一次性切回原权重。
    """

    def __init__(
        self,
        epoch_store: TrafficEpochStoreService,
        policy: RollbackPolicy | None = None,
        database: AbWalDatabase | None = None,
        state_repo: CircuitStateRepository | None = None,
    ) -> None:
        self._epoch_store = epoch_store
        self._policy = policy or RollbackPolicy()
        self._policy.validate()
        if state_repo is not None:
            self._state_repo = state_repo
        else:
            self._state_repo = CircuitStateRepository(database)

    @property
    def policy(self) -> RollbackPolicy:
        return self._policy

    @property
    def state_repo(self) -> CircuitStateRepository:
        return self._state_repo

    # ------------------------------------------------------------------
    # 单层熔断入口（现熔断入口，验收路径）
    # ------------------------------------------------------------------

    def evaluate_and_act(
        self,
        layer_id: str,
        srm_report: SrmEvaluationReport | None = None,
        guardrail_report: GuardrailWatchReport | None = None,
        actor: str = "auto_rollback_switch",
        now_ts: int | None = None,
        window_marker: str | None = None,
    ) -> CircuitBreakerDecision:
        ts = int(time.time()) if now_ts is None else int(now_ts)
        active_epoch = self._epoch_store.get_active_epoch(layer_id)
        assessment = assess_rollback_triggers(
            active_epoch=active_epoch,
            policy=self._policy,
            srm_report=srm_report,
            guardrail_report=guardrail_report,
        )
        marker = window_marker or self._derive_window_marker(
            srm_report=srm_report,
            guardrail_report=guardrail_report,
            now_ts=ts,
        )

        if not assessment.should_rollback:
            if not assessment.stale_report_rejected and active_epoch.status != "ROLLED_BACK":
                self._record_layer_window(
                    layer_id=layer_id,
                    active_epoch=active_epoch,
                    srm_report=srm_report,
                    guardrail_report=guardrail_report,
                    window_marker=marker,
                    breached=False,
                    now_ts=ts,
                )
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
                required_windows=self._policy.consecutive_breach_windows,
                window_marker=marker,
            )

        # 结构性泄漏等立即触发源不受防抖限制，直接止损
        if assessment.trigger_source in self._policy.immediate_breach_sources:
            return self._execute_layer_rollback(
                layer_id=layer_id,
                active_epoch=active_epoch,
                trigger_source=assessment.trigger_source,
                severity=assessment.severity,
                reason=assessment.reason,
                evidence=assessment.evidence,
                actor=actor,
                now_ts=ts,
                confirmed_windows=(marker,),
            )

        required = self._policy.consecutive_breach_windows
        if required <= 1:
            return self._execute_layer_rollback(
                layer_id=layer_id,
                active_epoch=active_epoch,
                trigger_source=assessment.trigger_source,
                severity=assessment.severity,
                reason=assessment.reason,
                evidence=assessment.evidence,
                actor=actor,
                now_ts=ts,
                confirmed_windows=(marker,),
            )

        streak = self._record_layer_window(
            layer_id=layer_id,
            active_epoch=active_epoch,
            srm_report=srm_report,
            guardrail_report=guardrail_report,
            window_marker=marker,
            breached=True,
            now_ts=ts,
        )
        if streak[0] < required:
            return CircuitBreakerDecision(
                layer_id=layer_id,
                action="PENDING_CONFIRMATION",
                triggered=False,
                trigger_source=assessment.trigger_source,
                severity=assessment.severity,
                from_epoch=active_epoch.epoch_version,
                to_epoch=active_epoch.epoch_version,
                cache_evicted_entries=0,
                voucher=None,
                reason=(
                    f"breach_window_recorded:{streak[0]}/{required};"
                    f"awaiting_consecutive_confirmation"
                ),
                consecutive_breaches=streak[0],
                required_windows=required,
                window_marker=marker,
                confirmed_windows=streak[1],
            )

        self._reset_layer_scopes(layer_id)
        return self._execute_layer_rollback(
            layer_id=layer_id,
            active_epoch=active_epoch,
            trigger_source=assessment.trigger_source,
            severity=assessment.severity,
            reason=assessment.reason,
            evidence={**assessment.evidence, "confirmed_windows": list(streak[1])},
            actor=actor,
            now_ts=ts,
            confirmed_windows=streak[1],
        )

    # ------------------------------------------------------------------
    # 跨层联合熔断编排（诊断单定位交互组合与回切结果）
    # ------------------------------------------------------------------

    def evaluate_joint_and_act(
        self,
        joint_report: JointGuardrailReport,
        actor: str = "auto_rollback_switch",
        now_ts: int | None = None,
        window_marker: str | None = None,
    ) -> JointCircuitDecision:
        """对跨层联合护栏报告执行防抖确认与涉事层精准回切，并签发诊断单。"""
        ts = int(time.time()) if now_ts is None else int(now_ts)
        required = self._policy.consecutive_breach_windows
        marker = window_marker or f"joint:{joint_report.decision_cutoff_ts}"

        primary = self._select_primary_finding(joint_report)
        if not joint_report.breached or primary is None:
            if joint_report.status != "INSUFFICIENT_SAMPLE":
                # 健康窗口重置所有已评估层对的连续击穿计数（防抖清零）
                for layer_a, layer_b in joint_report.layer_pairs:
                    self._state_repo.record_window(
                        state_key=f"JOINT:{layer_a}x{layer_b}",
                        config_digest=joint_report.joint_config_digest(),
                        window_marker=marker,
                        breached=False,
                        now_ts=ts,
                    )
            return JointCircuitDecision(
                action="KEEP_ACTIVE",
                triggered=False,
                trigger_source="NONE",
                interaction=None,
                layer_decisions=(),
                diagnostic_ticket=None,
                consecutive_breaches=0,
                required_windows=required,
                reason=joint_report.reason,
            )
        if not self._policy.rollback_on_joint_guardrail_breach:
            return JointCircuitDecision(
                action="KEEP_ACTIVE",
                triggered=False,
                trigger_source="NONE",
                interaction=primary.to_dict(),
                layer_decisions=(),
                diagnostic_ticket=None,
                consecutive_breaches=0,
                required_windows=required,
                reason="joint_guardrail_rollback_disabled_by_policy",
            )

        involved_layers = sorted({primary.layer_a, primary.layer_b})
        stale = self._joint_stale_reasons(joint_report, involved_layers)
        if stale:
            return JointCircuitDecision(
                action="STALE_REPORT_IGNORED",
                triggered=False,
                trigger_source="STALE_REPORT_IGNORED",
                interaction=primary.to_dict(),
                layer_decisions=(),
                diagnostic_ticket=None,
                consecutive_breaches=0,
                required_windows=required,
                reason=";".join(stale),
            )

        scope_key = f"JOINT:{primary.layer_a}x{primary.layer_b}"
        joint_digest = joint_report.joint_config_digest()
        state = self._state_repo.record_window(
            state_key=scope_key,
            config_digest=joint_digest,
            window_marker=marker,
            breached=True,
            now_ts=ts,
            details={"interaction": primary.to_dict()},
        )
        if state.consecutive_breaches < required:
            return JointCircuitDecision(
                action="PENDING_CONFIRMATION",
                triggered=False,
                trigger_source=TRIGGER_SOURCE_JOINT,
                interaction=primary.to_dict(),
                layer_decisions=(),
                diagnostic_ticket=None,
                consecutive_breaches=state.consecutive_breaches,
                required_windows=required,
                reason=(
                    f"joint_breach_window_recorded:{state.consecutive_breaches}/{required};"
                    f"awaiting_consecutive_confirmation"
                ),
            )

        self._state_repo.reset_window_state(scope_key, now_ts=ts)
        evidence = {
            "joint_interaction": primary.to_dict(),
            "joint_report_status": joint_report.status,
            "confirmed_windows": list(state.confirmed_windows),
            "epoch_versions": dict(joint_report.epoch_versions),
        }
        layer_decisions: list[CircuitBreakerDecision] = []
        for layer_id in involved_layers:
            active_epoch = self._epoch_store.get_active_epoch(layer_id)
            if active_epoch.status == "ROLLED_BACK":
                layer_decisions.append(
                    CircuitBreakerDecision(
                        layer_id=layer_id,
                        action="ALREADY_ROLLED_BACK",
                        triggered=False,
                        trigger_source=TRIGGER_SOURCE_JOINT,
                        severity="NONE",
                        from_epoch=active_epoch.epoch_version,
                        to_epoch=active_epoch.epoch_version,
                        cache_evicted_entries=0,
                        voucher=None,
                        reason="layer_already_rolled_back_to_baseline",
                        required_windows=required,
                        window_marker=marker,
                    )
                )
                continue
            layer_decisions.append(
                self._execute_layer_rollback(
                    layer_id=layer_id,
                    active_epoch=active_epoch,
                    trigger_source=TRIGGER_SOURCE_JOINT,
                    severity="CRITICAL",
                    reason=joint_report.reason,
                    evidence=evidence,
                    actor=actor,
                    now_ts=ts,
                    confirmed_windows=state.confirmed_windows,
                )
            )

        ticket = self._issue_diagnostic_ticket(
            primary=primary,
            confirmed_windows=state.confirmed_windows,
            layer_decisions=layer_decisions,
            reason=joint_report.reason,
            now_ts=ts,
        )
        return JointCircuitDecision(
            action="JOINT_ROLLED_BACK",
            triggered=True,
            trigger_source=TRIGGER_SOURCE_JOINT,
            interaction=primary.to_dict(),
            layer_decisions=tuple(layer_decisions),
            diagnostic_ticket=ticket,
            consecutive_breaches=state.consecutive_breaches,
            required_windows=required,
            reason=joint_report.reason,
        )

    # ------------------------------------------------------------------
    # 回切后受控放量恢复（禁止越权一次性切回原权重）
    # ------------------------------------------------------------------

    def start_recovery(
        self,
        layer_id: str,
        actor: str,
        reason: str = "controlled_recovery_start",
        now_ts: int | None = None,
    ) -> RecoveryActionResult:
        """自回切态启动阶梯式受控恢复：第一级阶梯放量，状态置 RECOVERING。"""
        ts = int(time.time()) if now_ts is None else int(now_ts)
        ladder = self._policy.recovery_ladder
        active_epoch = self._epoch_store.get_active_epoch(layer_id)
        if active_epoch.status != "ROLLED_BACK":
            raise ValueError(
                f"layer {layer_id} status {active_epoch.status} is not ROLLED_BACK; "
                "controlled recovery only applies after circuit-breaker rollback"
            )
        if self._state_repo.get_active_recovery_plan(layer_id) is not None:
            raise ValueError(f"layer {layer_id} already has an in-flight recovery plan")

        original = self._find_last_active_buckets(layer_id)
        plan_id = "rcp_" + hashlib.sha256(
            f"{layer_id}:{active_epoch.epoch_version}:{ts}:{actor}".encode("utf-8")
        ).hexdigest()[:16]

        first_fraction = ladder[0]
        stepped = build_recovery_step_buckets(
            original_buckets=original,
            baseline_bucket_id=active_epoch.baseline_bucket_id,
            fraction=first_fraction,
        )
        updated, _ = self._epoch_store.advance_layer_epoch(
            layer_id=layer_id,
            expected_version=active_epoch.epoch_version,
            new_buckets=stepped,
            actor=actor,
            reason=f"CONTROLLED_RECOVERY_STEP_1/{len(ladder)}:{reason}",
            status="RECOVERING",
            now_ts=ts,
        )
        plan = RecoveryPlan(
            plan_id=plan_id,
            layer_id=layer_id,
            status="RECOVERING",
            original_buckets=tuple(original),
            ladder=tuple(ladder),
            current_step=0,
            created_at=ts,
            updated_at=ts,
            actor=actor,
            reason=reason,
        )
        self._state_repo.save_recovery_plan(plan)
        return RecoveryActionResult(
            plan_id=plan_id,
            layer_id=layer_id,
            action="RECOVERY_STARTED",
            step_index=0,
            total_steps=len(ladder),
            restore_fraction=first_fraction,
            from_epoch=active_epoch.epoch_version,
            to_epoch=updated.epoch_version,
            layer_status=updated.status,
            reason=reason,
            plan=plan,
        )

    def advance_recovery(
        self,
        layer_id: str,
        srm_report: SrmEvaluationReport | None = None,
        guardrail_report: GuardrailWatchReport | None = None,
        actor: str = "auto_rollback_switch",
        now_ts: int | None = None,
    ) -> RecoveryActionResult:
        """凭新鲜健康证据推进一个恢复阶梯；证据缺失/陈旧/击穿均不得放量。

        每次调用仅推进一级阶梯，机制上不存在越权一次性切回原权重的路径。
        """
        ts = int(time.time()) if now_ts is None else int(now_ts)
        plan = self._state_repo.get_active_recovery_plan(layer_id)
        if plan is None:
            raise ValueError(f"layer {layer_id} has no in-flight recovery plan")
        active_epoch = self._epoch_store.get_active_epoch(layer_id)
        if active_epoch.status != "RECOVERING":
            raise ValueError(
                f"layer {layer_id} status {active_epoch.status} is not RECOVERING"
            )
        if srm_report is None and guardrail_report is None:
            return RecoveryActionResult(
                plan_id=plan.plan_id,
                layer_id=layer_id,
                action="REJECTED",
                step_index=plan.current_step,
                total_steps=len(plan.ladder),
                restore_fraction=plan.ladder[plan.current_step],
                from_epoch=active_epoch.epoch_version,
                to_epoch=active_epoch.epoch_version,
                layer_status=active_epoch.status,
                reason="no_fresh_health_evidence_provided",
                plan=plan,
            )

        stale_reasons: list[str] = []
        for name, report in (("srm", srm_report), ("guardrail", guardrail_report)):
            if report is not None and (
                report.epoch_version != active_epoch.epoch_version
                or report.config_digest != active_epoch.config_digest
            ):
                stale_reasons.append(
                    f"{name}_epoch_mismatch({report.epoch_version}!={active_epoch.epoch_version})"
                )
        if stale_reasons:
            return RecoveryActionResult(
                plan_id=plan.plan_id,
                layer_id=layer_id,
                action="STALE_REPORT_IGNORED",
                step_index=plan.current_step,
                total_steps=len(plan.ladder),
                restore_fraction=plan.ladder[plan.current_step],
                from_epoch=active_epoch.epoch_version,
                to_epoch=active_epoch.epoch_version,
                layer_status=active_epoch.status,
                reason=";".join(stale_reasons),
                plan=plan,
            )

        breached = (srm_report is not None and srm_report.breached) or (
            guardrail_report is not None and guardrail_report.breached
        )
        if breached:
            previous, updated, _ = self._epoch_store.rollback_layer_to_baseline(
                layer_id=layer_id,
                expected_version=active_epoch.epoch_version,
                actor=actor,
                reason="RECOVERY_ABORTED:breach_detected_during_controlled_ramp",
                now_ts=ts,
            )
            aborted = RecoveryPlan(
                plan_id=plan.plan_id,
                layer_id=plan.layer_id,
                status="ABORTED",
                original_buckets=plan.original_buckets,
                ladder=plan.ladder,
                current_step=plan.current_step,
                created_at=plan.created_at,
                updated_at=ts,
                actor=plan.actor,
                reason=plan.reason,
            )
            self._state_repo.save_recovery_plan(aborted)
            return RecoveryActionResult(
                plan_id=plan.plan_id,
                layer_id=layer_id,
                action="RECOVERY_ABORTED",
                step_index=plan.current_step,
                total_steps=len(plan.ladder),
                restore_fraction=0.0,
                from_epoch=previous.epoch_version,
                to_epoch=updated.epoch_version,
                layer_status=updated.status,
                reason="breach_detected_during_controlled_ramp;rolled_back_to_baseline",
                plan=aborted,
            )

        next_step = plan.current_step + 1
        fraction = plan.ladder[next_step]
        is_final = next_step == len(plan.ladder) - 1
        stepped = build_recovery_step_buckets(
            original_buckets=plan.original_buckets,
            baseline_bucket_id=active_epoch.baseline_bucket_id,
            fraction=fraction,
        )
        next_status = "ACTIVE" if is_final else "RECOVERING"
        updated, _ = self._epoch_store.advance_layer_epoch(
            layer_id=layer_id,
            expected_version=active_epoch.epoch_version,
            new_buckets=stepped,
            actor=actor,
            reason=(
                f"CONTROLLED_RECOVERY_STEP_{next_step + 1}/{len(plan.ladder)}"
                f":restore_fraction={fraction}"
            ),
            status=next_status,
            now_ts=ts,
        )
        advanced = RecoveryPlan(
            plan_id=plan.plan_id,
            layer_id=plan.layer_id,
            status="COMPLETED" if is_final else "RECOVERING",
            original_buckets=plan.original_buckets,
            ladder=plan.ladder,
            current_step=next_step,
            created_at=plan.created_at,
            updated_at=ts,
            actor=plan.actor,
            reason=plan.reason,
        )
        self._state_repo.save_recovery_plan(advanced)
        return RecoveryActionResult(
            plan_id=plan.plan_id,
            layer_id=layer_id,
            action="RECOVERY_COMPLETED" if is_final else "RECOVERY_STEP_ADVANCED",
            step_index=next_step,
            total_steps=len(plan.ladder),
            restore_fraction=fraction,
            from_epoch=active_epoch.epoch_version,
            to_epoch=updated.epoch_version,
            layer_status=updated.status,
            reason=(
                "controlled_recovery_completed;original_weights_restored"
                if is_final
                else f"controlled_recovery_step_{next_step + 1}_applied"
            ),
            plan=advanced,
        )

    def get_recovery_plan(self, layer_id: str) -> RecoveryPlan | None:
        return self._state_repo.get_active_recovery_plan(layer_id)

    # ------------------------------------------------------------------
    # 手动熔断与凭证验签
    # ------------------------------------------------------------------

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
        evidence = {"manual_reason": reason, **(extra_evidence or {})}
        decision = self._execute_layer_rollback(
            layer_id=layer_id,
            active_epoch=active_epoch,
            trigger_source="MANUAL_OVERRIDE",
            severity="HIGH",
            reason=reason,
            evidence=evidence,
            actor=actor,
            now_ts=ts,
            confirmed_windows=(),
        )
        self._reset_layer_scopes(layer_id)
        return decision

    def verify_voucher(self, voucher: RollbackVoucher) -> bool:
        return verify_rollback_voucher_signature(voucher, self._policy.signing_secret)

    # ------------------------------------------------------------------
    # 内部辅助
    # ------------------------------------------------------------------

    def _execute_layer_rollback(
        self,
        layer_id: str,
        active_epoch: TrafficEpochRecord,
        trigger_source: str,
        severity: str,
        reason: str,
        evidence: dict[str, Any],
        actor: str,
        now_ts: int,
        confirmed_windows: tuple[str, ...],
    ) -> CircuitBreakerDecision:
        previous, updated, invalidation = self._epoch_store.rollback_layer_to_baseline(
            layer_id=layer_id,
            expected_version=active_epoch.epoch_version,
            actor=actor,
            reason=f"{trigger_source}:{reason}",
            now_ts=now_ts,
        )
        voucher = sign_rollback_voucher(
            layer_id=layer_id,
            from_epoch=previous.epoch_version,
            to_epoch=updated.epoch_version,
            previous_digest=previous.config_digest,
            new_digest=updated.config_digest,
            baseline_bucket_id=updated.baseline_bucket_id,
            trigger_source=trigger_source,
            severity=severity,
            actor=actor,
            reason=reason,
            issued_at=now_ts,
            evidence=evidence,
            signing_secret=self._policy.signing_secret,
        )
        return CircuitBreakerDecision(
            layer_id=layer_id,
            action="ROLLED_BACK_TO_BASELINE",
            triggered=True,
            trigger_source=trigger_source,
            severity=severity,
            from_epoch=previous.epoch_version,
            to_epoch=updated.epoch_version,
            cache_evicted_entries=invalidation.evicted_entries,
            voucher=voucher,
            reason=reason,
            consecutive_breaches=len(confirmed_windows),
            required_windows=self._policy.consecutive_breach_windows,
            window_marker=confirmed_windows[-1] if confirmed_windows else "",
            confirmed_windows=confirmed_windows,
        )

    def _record_layer_window(
        self,
        layer_id: str,
        active_epoch: TrafficEpochRecord,
        srm_report: SrmEvaluationReport | None,
        guardrail_report: GuardrailWatchReport | None,
        window_marker: str,
        breached: bool,
        now_ts: int,
    ) -> tuple[int, tuple[str, ...]]:
        """按报告类别记录窗口结果，返回最大连续击穿计数与确认窗口序列。"""
        max_streak = 0
        confirmed: tuple[str, ...] = ()
        scopes: list[str] = []
        if srm_report is not None:
            scopes.append("SRM")
        if guardrail_report is not None:
            scopes.append("GUARDRAIL")
        if not scopes:
            scopes.append("GENERIC")
        for scope in scopes:
            state = self._state_repo.record_window(
                state_key=f"{scope}:{layer_id}",
                config_digest=active_epoch.config_digest,
                window_marker=window_marker,
                breached=breached,
                now_ts=now_ts,
            )
            if state.consecutive_breaches > max_streak:
                max_streak = state.consecutive_breaches
                confirmed = state.confirmed_windows
        return max_streak, confirmed

    def _reset_layer_scopes(self, layer_id: str) -> None:
        for scope in ("SRM", "GUARDRAIL", "GENERIC"):
            self._state_repo.reset_window_state(f"{scope}:{layer_id}")

    @staticmethod
    def _derive_window_marker(
        srm_report: SrmEvaluationReport | None,
        guardrail_report: GuardrailWatchReport | None,
        now_ts: int,
    ) -> str:
        if guardrail_report is not None:
            return f"guardrail:{guardrail_report.decision_cutoff_ts}"
        if srm_report is not None:
            return (
                f"srm:{srm_report.epoch_version}:{srm_report.total_observed}:"
                f"{round(srm_report.chi2_stat, 4)}"
            )
        return f"eval:{now_ts}"

    @staticmethod
    def _select_primary_finding(joint_report: JointGuardrailReport):
        interaction_only = [f for f in joint_report.findings if f.interaction_only]
        if interaction_only:
            return interaction_only[0]
        return joint_report.findings[0] if joint_report.findings else None

    def _joint_stale_reasons(
        self,
        joint_report: JointGuardrailReport,
        involved_layers: list[str],
    ) -> list[str]:
        stale: list[str] = []
        if not self._policy.require_matching_epoch_digest:
            return stale
        for layer_id in involved_layers:
            active = self._epoch_store.get_active_epoch(layer_id)
            expected_version = joint_report.epoch_versions.get(layer_id)
            expected_digest = joint_report.config_digests.get(layer_id)
            if expected_version != active.epoch_version or expected_digest != active.config_digest:
                stale.append(
                    f"joint_epoch_mismatch({layer_id}:"
                    f"{expected_version}!={active.epoch_version})"
                )
        return stale

    def _issue_diagnostic_ticket(
        self,
        primary: Any,
        confirmed_windows: tuple[str, ...],
        layer_decisions: list[CircuitBreakerDecision],
        reason: str,
        now_ts: int,
    ) -> CircuitDiagnosticTicket:
        rollback_results = tuple(
            {
                "layer_id": d.layer_id,
                "action": d.action,
                "from_epoch": d.from_epoch,
                "to_epoch": d.to_epoch,
                "voucher_id": d.voucher.voucher_id if d.voucher is not None else None,
            }
            for d in layer_decisions
        )
        ticket_seed = {
            "interaction": primary.to_dict(),
            "confirmed_windows": list(confirmed_windows),
            "rollback_results": list(rollback_results),
            "issued_at": now_ts,
        }
        ticket_id = "cdt_" + compute_sha256_hex(ticket_seed)[:16]
        return CircuitDiagnosticTicket(
            ticket_id=ticket_id,
            trigger_source=TRIGGER_SOURCE_JOINT,
            interaction_layer_a=primary.layer_a,
            interaction_bucket_a=primary.bucket_a,
            interaction_layer_b=primary.layer_b,
            interaction_bucket_b=primary.bucket_b,
            joint_aov_delta_ratio=primary.joint_aov_delta_ratio,
            joint_atc_delta_ratio=primary.joint_atc_delta_ratio,
            marginal_a_aov_delta_ratio=primary.marginal_a_aov_delta_ratio,
            marginal_b_aov_delta_ratio=primary.marginal_b_aov_delta_ratio,
            interaction_only=primary.interaction_only,
            confirmed_windows=confirmed_windows,
            rollback_results=rollback_results,
            issued_at=now_ts,
            reason=reason,
        )

    def _find_last_active_buckets(self, layer_id: str) -> list:
        history = self._epoch_store.list_epoch_history(layer_id)
        for entry in reversed(history):
            if entry.status == "ACTIVE":
                return list(entry.buckets)
        raise ValueError(
            f"layer {layer_id} has no historical ACTIVE config to recover to"
        )
