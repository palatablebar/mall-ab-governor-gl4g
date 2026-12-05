"""M7 实验分流裁决台账 SQLite WAL 仓储、流量守恒核验与原子 JSON 导出引擎。"""

from __future__ import annotations

import hashlib
import json
import time
from pathlib import Path
from typing import Sequence

from mall_ab_governor.auto_rollback_switch.contracts import (
    CircuitDiagnosticTicket,
    RollbackVoucher,
)
from mall_ab_governor.core.ab_wal_db import (
    AbWalDatabase,
    compute_sha256_hex,
    write_json_atomic,
)
from mall_ab_governor.experiment_verdict_db.contracts import (
    AuditLedgerExport,
    StoredDiagnosticTicket,
    StoredInspectionRecord,
    StoredVerdictRecord,
    StoredVoucherRecord,
    TrafficConservationAudit,
)
from mall_ab_governor.gmv_guardrail_watch.contracts import (
    GuardrailWatchReport,
    JointGuardrailReport,
)
from mall_ab_governor.ortho_layer_matrix.contracts import MultiLayerAssignmentVerdict
from mall_ab_governor.srm_chi_detector.contracts import SrmEvaluationReport
from mall_ab_governor.traffic_epoch_store.contracts import TrafficEpochRecord


class VerdictLedgerRepository:
    """负责分流裁决单、SRM/护栏巡检及熔断回切凭证的 WAL 持久化读写。"""

    def __init__(self, database: AbWalDatabase) -> None:
        self._db = database

    @property
    def database(self) -> AbWalDatabase:
        return self._db

    def save_verdict(
        self,
        verdict: MultiLayerAssignmentVerdict,
        recorded_at: int | None = None,
    ) -> StoredVerdictRecord:
        ts = int(time.time()) if recorded_at is None else int(recorded_at)
        assignments = [entry.to_dict() for entry in verdict.layer_decisions]
        assignments_json = json.dumps(assignments, ensure_ascii=False, sort_keys=True)
        with self._db.write_transaction() as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO verdict_records (
                    verdict_id, request_id, shopper_key, store_id, request_ts,
                    layer_snapshot_digest, assignments_json, orthogonality_ok, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?);
                """,
                (
                    verdict.verdict_id,
                    verdict.request_id,
                    verdict.routing_key,
                    verdict.store_id,
                    verdict.request_ts,
                    verdict.layer_snapshot_digest,
                    assignments_json,
                    1 if verdict.orthogonality_ok else 0,
                    ts,
                ),
            )
        return StoredVerdictRecord(
            verdict_id=verdict.verdict_id,
            request_id=verdict.request_id,
            shopper_key=verdict.routing_key,
            store_id=verdict.store_id,
            request_ts=verdict.request_ts,
            layer_snapshot_digest=verdict.layer_snapshot_digest,
            assignments=assignments,
            orthogonality_ok=verdict.orthogonality_ok,
            created_at=ts,
        )

    def save_voucher(self, voucher: RollbackVoucher) -> StoredVoucherRecord:
        evidence_json = json.dumps(voucher.evidence, ensure_ascii=False, sort_keys=True)
        with self._db.write_transaction() as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO rollback_vouchers (
                    voucher_id, layer_id, from_epoch, to_epoch, baseline_bucket_id,
                    trigger_source, severity, signature, evidence_json, issued_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
                """,
                (
                    voucher.voucher_id,
                    voucher.layer_id,
                    voucher.from_epoch,
                    voucher.to_epoch,
                    voucher.baseline_bucket_id,
                    voucher.trigger_source,
                    voucher.severity,
                    voucher.signature,
                    evidence_json,
                    voucher.issued_at,
                ),
            )
        return StoredVoucherRecord(
            voucher_id=voucher.voucher_id,
            layer_id=voucher.layer_id,
            from_epoch=voucher.from_epoch,
            to_epoch=voucher.to_epoch,
            baseline_bucket_id=voucher.baseline_bucket_id,
            trigger_source=voucher.trigger_source,
            severity=voucher.severity,
            signature=voucher.signature,
            evidence=voucher.evidence,
            issued_at=voucher.issued_at,
        )

    def save_inspection(
        self,
        layer_id: str,
        epoch_version: int,
        config_digest: str,
        kind: str,
        breached: bool,
        payload: dict[str, object],
        recorded_at: int | None = None,
    ) -> StoredInspectionRecord:
        ts = int(time.time()) if recorded_at is None else int(recorded_at)
        payload_json = json.dumps(payload, ensure_ascii=False, sort_keys=True)
        digest_seed = f"{kind}|{layer_id}|{epoch_version}|{config_digest}|{ts}|{payload_json}"
        inspection_id = "ins_" + hashlib.sha256(digest_seed.encode("utf-8")).hexdigest()[:16]
        with self._db.write_transaction() as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO inspection_records (
                    inspection_id, layer_id, epoch_version, config_digest,
                    kind, breached, payload_json, recorded_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?);
                """,
                (
                    inspection_id,
                    layer_id,
                    epoch_version,
                    config_digest,
                    kind,
                    1 if breached else 0,
                    payload_json,
                    ts,
                ),
            )
        return StoredInspectionRecord(
            inspection_id=inspection_id,
            layer_id=layer_id,
            epoch_version=epoch_version,
            config_digest=config_digest,
            kind=kind,
            breached=breached,
            payload=dict(payload),
            recorded_at=ts,
        )

    def list_verdicts(self, limit: int = 200) -> list[StoredVerdictRecord]:
        with self._db.read_connection() as conn:
            rows = conn.execute(
                "SELECT * FROM verdict_records ORDER BY created_at DESC, verdict_id ASC LIMIT ?;",
                (limit,),
            ).fetchall()
            return [
                StoredVerdictRecord(
                    verdict_id=str(row["verdict_id"]),
                    request_id=str(row["request_id"]),
                    shopper_key=str(row["shopper_key"]),
                    store_id=str(row["store_id"]),
                    request_ts=int(row["request_ts"]),
                    layer_snapshot_digest=str(row["layer_snapshot_digest"]),
                    assignments=json.loads(row["assignments_json"]),
                    orthogonality_ok=bool(row["orthogonality_ok"]),
                    created_at=int(row["created_at"]),
                )
                for row in rows
            ]

    def list_vouchers(self, layer_id: str | None = None) -> list[StoredVoucherRecord]:
        with self._db.read_connection() as conn:
            if layer_id is None:
                rows = conn.execute(
                    "SELECT * FROM rollback_vouchers ORDER BY issued_at DESC, voucher_id ASC;"
                ).fetchall()
            else:
                rows = conn.execute(
                    """
                    SELECT * FROM rollback_vouchers
                     WHERE layer_id = ?
                     ORDER BY issued_at DESC, voucher_id ASC;
                    """,
                    (layer_id,),
                ).fetchall()
            return [
                StoredVoucherRecord(
                    voucher_id=str(row["voucher_id"]),
                    layer_id=str(row["layer_id"]),
                    from_epoch=int(row["from_epoch"]),
                    to_epoch=int(row["to_epoch"]),
                    baseline_bucket_id=str(row["baseline_bucket_id"]),
                    trigger_source=str(row["trigger_source"]),
                    severity=str(row["severity"]),
                    signature=str(row["signature"]),
                    evidence=json.loads(row["evidence_json"]),
                    issued_at=int(row["issued_at"]),
                )
                for row in rows
            ]

    def list_inspections(self, kind: str | None = None, limit: int = 200) -> list[StoredInspectionRecord]:
        with self._db.read_connection() as conn:
            if kind is None:
                rows = conn.execute(
                    "SELECT * FROM inspection_records ORDER BY recorded_at DESC, inspection_id ASC LIMIT ?;",
                    (limit,),
                ).fetchall()
            else:
                rows = conn.execute(
                    """
                    SELECT * FROM inspection_records
                     WHERE kind = ?
                     ORDER BY recorded_at DESC, inspection_id ASC
                     LIMIT ?;
                    """,
                    (kind, limit),
                ).fetchall()
            return [
                StoredInspectionRecord(
                    inspection_id=str(row["inspection_id"]),
                    layer_id=str(row["layer_id"]),
                    epoch_version=int(row["epoch_version"]),
                    config_digest=str(row["config_digest"]),
                    kind=str(row["kind"]),
                    breached=bool(row["breached"]),
                    payload=json.loads(row["payload_json"]),
                    recorded_at=int(row["recorded_at"]),
                )
                for row in rows
            ]

    def save_diagnostic_ticket(self, ticket: CircuitDiagnosticTicket) -> StoredDiagnosticTicket:
        layer_ids = sorted({ticket.interaction_layer_a, ticket.interaction_layer_b})
        interaction_payload = {
            "layer_a": ticket.interaction_layer_a,
            "bucket_a": ticket.interaction_bucket_a,
            "layer_b": ticket.interaction_layer_b,
            "bucket_b": ticket.interaction_bucket_b,
            "joint_aov_delta_ratio": ticket.joint_aov_delta_ratio,
            "joint_atc_delta_ratio": ticket.joint_atc_delta_ratio,
            "marginal_a_aov_delta_ratio": ticket.marginal_a_aov_delta_ratio,
            "marginal_b_aov_delta_ratio": ticket.marginal_b_aov_delta_ratio,
            "interaction_only": ticket.interaction_only,
        }
        with self._db.write_transaction() as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO diagnostic_tickets (
                    ticket_id, trigger_source, layer_ids_json, interaction_json,
                    confirmed_windows_json, rollback_results_json, issued_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?);
                """,
                (
                    ticket.ticket_id,
                    ticket.trigger_source,
                    json.dumps(layer_ids, ensure_ascii=False),
                    json.dumps(interaction_payload, ensure_ascii=False, sort_keys=True),
                    json.dumps(list(ticket.confirmed_windows), ensure_ascii=False),
                    json.dumps(
                        [dict(item) for item in ticket.rollback_results],
                        ensure_ascii=False,
                        sort_keys=True,
                    ),
                    ticket.issued_at,
                ),
            )
        return StoredDiagnosticTicket(
            ticket_id=ticket.ticket_id,
            trigger_source=ticket.trigger_source,
            layer_ids=layer_ids,
            interaction=interaction_payload,
            confirmed_windows=list(ticket.confirmed_windows),
            rollback_results=[dict(item) for item in ticket.rollback_results],
            issued_at=ticket.issued_at,
        )

    def list_diagnostic_tickets(self, limit: int = 100) -> list[StoredDiagnosticTicket]:
        with self._db.read_connection() as conn:
            rows = conn.execute(
                """
                SELECT * FROM diagnostic_tickets
                 ORDER BY issued_at DESC, ticket_id ASC
                 LIMIT ?;
                """,
                (limit,),
            ).fetchall()
            return [
                StoredDiagnosticTicket(
                    ticket_id=str(row["ticket_id"]),
                    trigger_source=str(row["trigger_source"]),
                    layer_ids=list(json.loads(row["layer_ids_json"])),
                    interaction=dict(json.loads(row["interaction_json"])),
                    confirmed_windows=list(json.loads(row["confirmed_windows_json"])),
                    rollback_results=list(json.loads(row["rollback_results_json"])),
                    issued_at=int(row["issued_at"]),
                )
                for row in rows
            ]


def audit_verdict_conservation(
    verdicts: Sequence[StoredVerdictRecord],
    epochs: Sequence[TrafficEpochRecord],
) -> TrafficConservationAudit:
    """核验持久化分流台账的流量守恒性：每层分流总数严格等于裁决单总数，且回切层仅命中基线桶。"""
    expected_layers = sorted(ep.layer_id for ep in epochs)
    baseline_by_layer = {ep.layer_id: ep.baseline_bucket_id for ep in epochs}

    layer_totals: dict[str, int] = {lid: 0 for lid in expected_layers}
    layer_breakdown: dict[str, dict[str, int]] = {lid: {} for lid in expected_layers}
    incomplete_ids: list[str] = []
    rollback_violations: list[str] = []

    for rec in verdicts:
        seen_layers: set[str] = set()
        for item in rec.assignments:
            lid = str(item.get("layer_id", ""))
            bid = str(item.get("bucket_id", ""))
            status = str(item.get("layer_status", "ACTIVE"))
            if lid in seen_layers:
                incomplete_ids.append(rec.verdict_id)
                continue
            seen_layers.add(lid)
            layer_totals[lid] = layer_totals.get(lid, 0) + 1
            buckets_map = layer_breakdown.setdefault(lid, {})
            buckets_map[bid] = buckets_map.get(bid, 0) + 1
            if status == "ROLLED_BACK":
                expected_base = baseline_by_layer.get(lid)
                if expected_base and bid != expected_base:
                    rollback_violations.append(f"{rec.verdict_id}:{lid}:{bid}!={expected_base}")

        if expected_layers and not set(expected_layers).issubset(seen_layers):
            incomplete_ids.append(rec.verdict_id)

    total_verdicts = len(verdicts)
    totals_match = all(layer_totals.get(lid, 0) == total_verdicts for lid in expected_layers)
    conserved = totals_match and (not incomplete_ids) and (not rollback_violations)

    return TrafficConservationAudit(
        conserved=conserved,
        total_verdicts=total_verdicts,
        layer_assignment_totals=layer_totals,
        layer_bucket_breakdown=layer_breakdown,
        incomplete_verdict_ids=tuple(sorted(set(incomplete_ids))),
        rollback_baseline_violations=tuple(sorted(rollback_violations)),
    )


def export_ledger_report_atomic(
    repo: VerdictLedgerRepository,
    epochs: Sequence[TrafficEpochRecord],
    output_path: str | Path,
    exported_at: int | None = None,
) -> tuple[AuditLedgerExport, Path]:
    """生成完整审计快照并以原子方式写出 JSON 报告文件。"""
    ts = int(time.time()) if exported_at is None else int(exported_at)
    verdicts = repo.list_verdicts(limit=500)
    vouchers = repo.list_vouchers()
    inspections = repo.list_inspections(limit=200)
    tickets = repo.list_diagnostic_tickets(limit=100)
    conservation = audit_verdict_conservation(verdicts=verdicts, epochs=epochs)
    counts = repo.database.table_counts()
    journal_mode = repo.database.journal_mode()

    digest_material = {
        "table_counts": counts,
        "conservation": conservation.to_dict(),
        "voucher_ids": [v.voucher_id for v in vouchers],
        "verdict_ids": [v.verdict_id for v in verdicts],
        "diagnostic_ticket_ids": [t.ticket_id for t in tickets],
    }
    ledger_digest = compute_sha256_hex(digest_material)

    export_obj = AuditLedgerExport(
        exported_at=ts,
        journal_mode=journal_mode,
        ledger_digest=ledger_digest,
        table_counts=counts,
        conservation=conservation,
        vouchers=tuple(vouchers),
        recent_verdicts=tuple(verdicts),
        recent_inspections=tuple(inspections),
        diagnostic_tickets=tuple(tickets),
    )
    written_path = write_json_atomic(output_path, export_obj.to_dict())
    return export_obj, written_path


def record_srm_report(
    repo: VerdictLedgerRepository,
    report: SrmEvaluationReport,
    recorded_at: int | None = None,
) -> StoredInspectionRecord:
    return repo.save_inspection(
        layer_id=report.layer_id,
        epoch_version=report.epoch_version,
        config_digest=report.config_digest,
        kind="SRM",
        breached=report.breached,
        payload=report.to_dict(),
        recorded_at=recorded_at,
    )


def record_guardrail_report(
    repo: VerdictLedgerRepository,
    report: GuardrailWatchReport,
    recorded_at: int | None = None,
) -> StoredInspectionRecord:
    return repo.save_inspection(
        layer_id=report.layer_id,
        epoch_version=report.epoch_version,
        config_digest=report.config_digest,
        kind="GUARDRAIL",
        breached=report.breached,
        payload=report.to_dict(),
        recorded_at=recorded_at,
    )


def record_joint_guardrail_report(
    repo: VerdictLedgerRepository,
    report: JointGuardrailReport,
    recorded_at: int | None = None,
) -> StoredInspectionRecord:
    """联合护栏巡检落账：跨层报告以联合层标识与联合配置指纹登记。"""
    joint_layer_id = "joint:" + "+".join(
        sorted(report.epoch_versions.keys())
    )
    joint_epoch = max(report.epoch_versions.values()) if report.epoch_versions else 0
    return repo.save_inspection(
        layer_id=joint_layer_id,
        epoch_version=joint_epoch,
        config_digest=report.joint_config_digest(),
        kind="JOINT_GUARDRAIL",
        breached=report.breached,
        payload=report.to_dict(),
        recorded_at=recorded_at,
    )
