"""M7 审计台账记录、流量守恒核验与原子导出报告数据契约。"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class StoredVerdictRecord:
    """持久化于 SQLite WAL 的分流裁决台账条目。"""

    verdict_id: str
    request_id: str
    shopper_key: str
    store_id: str
    request_ts: int
    layer_snapshot_digest: str
    assignments: list[dict[str, Any]]
    orthogonality_ok: bool
    created_at: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "verdict_id": self.verdict_id,
            "request_id": self.request_id,
            "shopper_key": self.shopper_key,
            "store_id": self.store_id,
            "request_ts": self.request_ts,
            "layer_snapshot_digest": self.layer_snapshot_digest,
            "assignments": self.assignments,
            "orthogonality_ok": self.orthogonality_ok,
            "created_at": self.created_at,
        }


@dataclass(frozen=True)
class StoredVoucherRecord:
    """持久化于 SQLite WAL 的熔断回切基线凭证条目。"""

    voucher_id: str
    layer_id: str
    from_epoch: int
    to_epoch: int
    baseline_bucket_id: str
    trigger_source: str
    severity: str
    signature: str
    evidence: dict[str, Any]
    issued_at: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "voucher_id": self.voucher_id,
            "layer_id": self.layer_id,
            "from_epoch": self.from_epoch,
            "to_epoch": self.to_epoch,
            "baseline_bucket_id": self.baseline_bucket_id,
            "trigger_source": self.trigger_source,
            "severity": self.severity,
            "signature": self.signature,
            "evidence": self.evidence,
            "issued_at": self.issued_at,
        }


@dataclass(frozen=True)
class StoredInspectionRecord:
    """持久化于 SQLite WAL 的 SRM 或护栏巡检台账条目。"""

    inspection_id: str
    layer_id: str
    epoch_version: int
    config_digest: str
    kind: str
    breached: bool
    payload: dict[str, Any]
    recorded_at: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "inspection_id": self.inspection_id,
            "layer_id": self.layer_id,
            "epoch_version": self.epoch_version,
            "config_digest": self.config_digest,
            "kind": self.kind,
            "breached": self.breached,
            "payload": self.payload,
            "recorded_at": self.recorded_at,
        }


@dataclass(frozen=True)
class StoredDiagnosticTicket:
    """持久化于 SQLite WAL 的跨层联合下跌诊断单条目。"""

    ticket_id: str
    trigger_source: str
    layer_ids: list[str]
    interaction: dict[str, Any]
    confirmed_windows: list[str]
    rollback_results: list[dict[str, Any]]
    issued_at: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "ticket_id": self.ticket_id,
            "trigger_source": self.trigger_source,
            "layer_ids": list(self.layer_ids),
            "interaction": dict(self.interaction),
            "confirmed_windows": list(self.confirmed_windows),
            "rollback_results": [dict(item) for item in self.rollback_results],
            "issued_at": self.issued_at,
        }


@dataclass(frozen=True)
class TrafficConservationAudit:
    """分流台账流量守恒核验结论：确认无丢流量、无重复分配且回切层严格命中基线。"""

    conserved: bool
    total_verdicts: int
    layer_assignment_totals: dict[str, int]
    layer_bucket_breakdown: dict[str, dict[str, int]]
    incomplete_verdict_ids: tuple[str, ...]
    rollback_baseline_violations: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "conserved": self.conserved,
            "total_verdicts": self.total_verdicts,
            "layer_assignment_totals": self.layer_assignment_totals,
            "layer_bucket_breakdown": self.layer_bucket_breakdown,
            "incomplete_verdict_ids": list(self.incomplete_verdict_ids),
            "rollback_baseline_violations": list(self.rollback_baseline_violations),
        }


@dataclass(frozen=True)
class AuditLedgerExport:
    """原子落盘的实验分流与熔断审计台账导出载体。"""

    exported_at: int
    journal_mode: str
    ledger_digest: str
    table_counts: dict[str, int]
    conservation: TrafficConservationAudit
    vouchers: tuple[StoredVoucherRecord, ...]
    recent_verdicts: tuple[StoredVerdictRecord, ...]
    recent_inspections: tuple[StoredInspectionRecord, ...]
    diagnostic_tickets: tuple[StoredDiagnosticTicket, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "exported_at": self.exported_at,
            "journal_mode": self.journal_mode,
            "ledger_digest": self.ledger_digest,
            "table_counts": self.table_counts,
            "conservation": self.conservation.to_dict(),
            "vouchers": [item.to_dict() for item in self.vouchers],
            "recent_verdicts": [item.to_dict() for item in self.recent_verdicts],
            "recent_inspections": [item.to_dict() for item in self.recent_inspections],
            "diagnostic_tickets": [item.to_dict() for item in self.diagnostic_tickets],
        }
