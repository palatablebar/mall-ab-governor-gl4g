"""M7 实验分流裁决审计台账对外服务门面。"""

from __future__ import annotations

from pathlib import Path
from typing import Sequence

from mall_ab_governor.auto_rollback_switch.contracts import (
    CircuitDiagnosticTicket,
    RollbackVoucher,
)
from mall_ab_governor.core.ab_wal_db import AbWalDatabase
from mall_ab_governor.experiment_verdict_db.contracts import (
    AuditLedgerExport,
    StoredDiagnosticTicket,
    StoredInspectionRecord,
    StoredVerdictRecord,
    StoredVoucherRecord,
    TrafficConservationAudit,
)
from mall_ab_governor.experiment_verdict_db.ledger_engine import (
    VerdictLedgerRepository,
    audit_verdict_conservation,
    export_ledger_report_atomic,
    record_guardrail_report,
    record_joint_guardrail_report,
    record_srm_report,
)
from mall_ab_governor.gmv_guardrail_watch.contracts import (
    GuardrailWatchReport,
    JointGuardrailReport,
)
from mall_ab_governor.ortho_layer_matrix.contracts import MultiLayerAssignmentVerdict
from mall_ab_governor.srm_chi_detector.contracts import SrmEvaluationReport
from mall_ab_governor.traffic_epoch_store.contracts import TrafficEpochRecord


class ExperimentVerdictDbService:
    """编排分流裁决单、巡检记录与回切凭证的持久化台账、流量守恒核验和原子导出。"""

    def __init__(self, database: AbWalDatabase) -> None:
        self._repo = VerdictLedgerRepository(database)

    def record_verdict(
        self,
        verdict: MultiLayerAssignmentVerdict,
        recorded_at: int | None = None,
    ) -> StoredVerdictRecord:
        return self._repo.save_verdict(verdict=verdict, recorded_at=recorded_at)

    def record_verdicts(
        self,
        verdicts: Sequence[MultiLayerAssignmentVerdict],
        recorded_at: int | None = None,
    ) -> list[StoredVerdictRecord]:
        return [self.record_verdict(item, recorded_at=recorded_at) for item in verdicts]

    def record_voucher(self, voucher: RollbackVoucher) -> StoredVoucherRecord:
        return self._repo.save_voucher(voucher)

    def record_srm_inspection(
        self,
        report: SrmEvaluationReport,
        recorded_at: int | None = None,
    ) -> StoredInspectionRecord:
        return record_srm_report(self._repo, report=report, recorded_at=recorded_at)

    def record_guardrail_inspection(
        self,
        report: GuardrailWatchReport,
        recorded_at: int | None = None,
    ) -> StoredInspectionRecord:
        return record_guardrail_report(self._repo, report=report, recorded_at=recorded_at)

    def record_joint_guardrail_inspection(
        self,
        report: JointGuardrailReport,
        recorded_at: int | None = None,
    ) -> StoredInspectionRecord:
        return record_joint_guardrail_report(self._repo, report=report, recorded_at=recorded_at)

    def record_diagnostic_ticket(self, ticket: CircuitDiagnosticTicket) -> StoredDiagnosticTicket:
        return self._repo.save_diagnostic_ticket(ticket)

    def list_diagnostic_tickets(self, limit: int = 100) -> list[StoredDiagnosticTicket]:
        return self._repo.list_diagnostic_tickets(limit=limit)

    def list_verdicts(self, limit: int = 200) -> list[StoredVerdictRecord]:
        return self._repo.list_verdicts(limit=limit)

    def list_vouchers(self, layer_id: str | None = None) -> list[StoredVoucherRecord]:
        return self._repo.list_vouchers(layer_id=layer_id)

    def list_inspections(self, kind: str | None = None, limit: int = 200) -> list[StoredInspectionRecord]:
        return self._repo.list_inspections(kind=kind, limit=limit)

    def verify_traffic_conservation(
        self,
        epochs: Sequence[TrafficEpochRecord],
        limit: int = 500,
    ) -> TrafficConservationAudit:
        verdicts = self._repo.list_verdicts(limit=limit)
        return audit_verdict_conservation(verdicts=verdicts, epochs=epochs)

    def export_audit_report(
        self,
        epochs: Sequence[TrafficEpochRecord],
        output_path: str | Path,
        exported_at: int | None = None,
    ) -> tuple[AuditLedgerExport, Path]:
        return export_ledger_report_atomic(
            repo=self._repo,
            epochs=epochs,
            output_path=output_path,
            exported_at=exported_at,
        )
