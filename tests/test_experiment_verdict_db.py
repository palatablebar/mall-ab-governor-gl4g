"""M7 experiment_verdict_db 单元测试（台账持久化、流量守恒核验与原子导出）。"""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from mall_ab_governor.auto_rollback_switch.contracts import (
    CircuitDiagnosticTicket,
    RollbackVoucher,
)
from mall_ab_governor.core.ab_wal_db import AbWalDatabase
from mall_ab_governor.experiment_verdict_db.service import ExperimentVerdictDbService
from mall_ab_governor.ortho_layer_matrix.contracts import (
    LayerAssignmentEntry,
    MultiLayerAssignmentVerdict,
)
from mall_ab_governor.srm_chi_detector.contracts import SrmEvaluationReport
from mall_ab_governor.traffic_epoch_store.contracts import EpochBucketRule
from mall_ab_governor.traffic_epoch_store.service import TrafficEpochStoreService


class TestExperimentVerdictDb(unittest.TestCase):
    """验证分流裁决单持久化、流量守恒核验、回切基线一致性及原子 JSON 导出。"""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp_dir = Path(self._tmp.name)
        self.db = AbWalDatabase(self.tmp_dir / "ledger.db")
        self.epoch_store = TrafficEpochStoreService(self.db)
        self.ledger = ExperimentVerdictDbService(self.db)

        self.epoch_store.bootstrap_layer_spec(
            layer_id="layer_recall",
            layer_name="召回层",
            layer_salt="salt_r",
            total_slots=10000,
            baseline_bucket_id="r_ctrl",
            buckets=[
                EpochBucketRule("r_ctrl", "exp_r", 0.5, True, 0, 99999),
                EpochBucketRule("r_treat", "exp_r", 0.5, False, 0, 99999),
            ],
        )
        self.epoch_store.bootstrap_layer_spec(
            layer_id="layer_rank",
            layer_name="精排层",
            layer_salt="salt_k",
            total_slots=10000,
            baseline_bucket_id="k_ctrl",
            buckets=[
                EpochBucketRule("k_ctrl", "exp_k", 0.5, True, 0, 99999),
                EpochBucketRule("k_treat", "exp_k", 0.5, False, 0, 99999),
            ],
        )

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _build_verdict(
        self,
        vid: str,
        recall_bucket: str = "r_ctrl",
        rank_bucket: str = "k_treat",
        recall_status: str = "ACTIVE",
        include_rank: bool = True,
    ) -> MultiLayerAssignmentVerdict:
        entries = [
            LayerAssignmentEntry(
                layer_id="layer_recall",
                epoch_version=1,
                config_digest="dg_r",
                layer_status=recall_status,
                bucket_id=recall_bucket,
                experiment_id="exp_r",
                hash_slot=120,
                total_slots=10000,
                is_baseline=(recall_bucket == "r_ctrl"),
                cache_hit=True,
                active_at_request_ts=True,
                posterior_log_prob=-0.6931,
                log_likelihood_ratio=0.0,
            )
        ]
        if include_rank:
            entries.append(
                LayerAssignmentEntry(
                    layer_id="layer_rank",
                    epoch_version=1,
                    config_digest="dg_k",
                    layer_status="ACTIVE",
                    bucket_id=rank_bucket,
                    experiment_id="exp_k",
                    hash_slot=6100,
                    total_slots=10000,
                    is_baseline=(rank_bucket == "k_ctrl"),
                    cache_hit=True,
                    active_at_request_ts=True,
                    posterior_log_prob=-0.6931,
                    log_likelihood_ratio=0.0,
                )
            )
        return MultiLayerAssignmentVerdict(
            verdict_id=vid,
            request_id=f"req_{vid}",
            routing_key=f"shopper:{vid}",
            key_source="shopper_id",
            store_id="store_01",
            request_ts=2000,
            layer_snapshot_digest="snap_1",
            orthogonality_ok=True,
            layer_decisions=tuple(entries),
        )

    def test_record_and_query_verdicts_with_conservation_pass(self) -> None:
        """完整的多层分流裁决单写入 WAL 后，流量守恒核验应通过且分桶计数精确。"""
        self.ledger.record_verdicts(
            [
                self._build_verdict("v1", "r_ctrl", "k_treat"),
                self._build_verdict("v2", "r_treat", "k_ctrl"),
                self._build_verdict("v3", "r_ctrl", "k_treat"),
            ],
            recorded_at=2000,
        )
        epochs = self.epoch_store.list_active_epochs()
        audit = self.ledger.verify_traffic_conservation(epochs)
        self.assertTrue(audit.conserved)
        self.assertEqual(audit.total_verdicts, 3)
        self.assertEqual(audit.layer_assignment_totals["layer_recall"], 3)
        self.assertEqual(audit.layer_assignment_totals["layer_rank"], 3)
        self.assertEqual(audit.layer_bucket_breakdown["layer_recall"]["r_ctrl"], 2)

    def test_conservation_detects_missing_layer_assignment(self) -> None:
        """当某条裁决单缺失正交层分配时，守恒核验必须标记 conserved=False 并列出缺陷 ID。"""
        self.ledger.record_verdict(self._build_verdict("v_missing", include_rank=False), recorded_at=2000)
        audit = self.ledger.verify_traffic_conservation(self.epoch_store.list_active_epochs())
        self.assertFalse(audit.conserved)
        self.assertIn("v_missing", audit.incomplete_verdict_ids)

    def test_conservation_detects_rolled_back_layer_non_baseline_violation(self) -> None:
        """处于 ROLLED_BACK 状态的实验层若分配了非基线桶，守恒核验必须检出违规。"""
        self.ledger.record_verdict(
            self._build_verdict("v_bad_rb", recall_bucket="r_treat", recall_status="ROLLED_BACK"),
            recorded_at=2000,
        )
        audit = self.ledger.verify_traffic_conservation(self.epoch_store.list_active_epochs())
        self.assertFalse(audit.conserved)
        self.assertEqual(len(audit.rollback_baseline_violations), 1)

    def test_record_voucher_and_filter_by_layer(self) -> None:
        """熔断回切凭证应正确写入并支持按实验层过滤查询。"""
        voucher = RollbackVoucher(
            voucher_id="vch_001",
            layer_id="layer_recall",
            from_epoch=1,
            to_epoch=2,
            previous_digest="d1",
            new_digest="d2",
            baseline_bucket_id="r_ctrl",
            trigger_source="SRM_CHI2_BREACH",
            severity="HIGH",
            actor="auto",
            reason="srm_skew",
            issued_at=3000,
            signature="sig_abc",
            evidence={"chi2": 99.5},
        )
        self.ledger.record_voucher(voucher)
        found = self.ledger.list_vouchers(layer_id="layer_recall")
        self.assertEqual(len(found), 1)
        self.assertEqual(found[0].voucher_id, "vch_001")
        self.assertEqual(self.ledger.list_vouchers(layer_id="layer_rank"), [])

    def test_record_srm_inspection_persists_and_filters_by_kind(self) -> None:
        """SRM 巡检报告落库后可按 kind='SRM' 查询完整载荷。"""
        rep = SrmEvaluationReport(
            layer_id="layer_recall",
            epoch_version=1,
            config_digest="dg_1",
            total_observed=500,
            degrees_of_freedom=1,
            chi2_stat=1.2,
            p_value=0.27,
            alpha=0.001,
            status="OK",
            breached=False,
            leaked_buckets=(),
            bucket_details=(),
            latency_dispersions=(),
            reason="ok",
        )
        saved = self.ledger.record_srm_inspection(rep, recorded_at=3100)
        listed = self.ledger.list_inspections(kind="SRM")
        self.assertEqual(len(listed), 1)
        self.assertEqual(listed[0].inspection_id, saved.inspection_id)

    def test_atomic_json_report_export_produces_valid_file_and_digest(self) -> None:
        """原子导出 JSON 报告不留临时文件且包含完整台账摘要与守恒结论。"""
        self.ledger.record_verdict(self._build_verdict("v_exp_1"), recorded_at=2100)
        export_file = self.tmp_dir / "reports" / "audit_snapshot.json"
        export_obj, written_path = self.ledger.export_audit_report(
            epochs=self.epoch_store.list_active_epochs(),
            output_path=export_file,
            exported_at=3200,
        )
        self.assertEqual(written_path, export_file)
        self.assertTrue(export_file.is_file())
        parsed = json.loads(export_file.read_text(encoding="utf-8"))
        self.assertEqual(parsed["ledger_digest"], export_obj.ledger_digest)
        self.assertEqual(parsed["journal_mode"], "wal")
        self.assertTrue(parsed["conservation"]["conserved"])
        tmp_leftovers = list(export_file.parent.glob("*.tmp"))
        self.assertEqual(tmp_leftovers, [])

    def test_record_diagnostic_ticket_and_export_includes_it(self) -> None:
        """跨层联合下跌诊断单落账后可查询，并随原子导出报告一并输出。"""
        ticket = CircuitDiagnosticTicket(
            ticket_id="cdt_test_001",
            trigger_source="CROSS_LAYER_JOINT_BREACH",
            interaction_layer_a="layer_recall",
            interaction_bucket_a="r_treat",
            interaction_layer_b="layer_rank",
            interaction_bucket_b="k_treat",
            joint_aov_delta_ratio=-0.12,
            joint_atc_delta_ratio=-0.06,
            marginal_a_aov_delta_ratio=-0.03,
            marginal_b_aov_delta_ratio=-0.02,
            interaction_only=True,
            confirmed_windows=("w1", "w2"),
            rollback_results=(
                {
                    "layer_id": "layer_recall",
                    "action": "ROLLED_BACK_TO_BASELINE",
                    "from_epoch": 1,
                    "to_epoch": 2,
                    "voucher_id": "vch_001",
                },
                {
                    "layer_id": "layer_rank",
                    "action": "ROLLED_BACK_TO_BASELINE",
                    "from_epoch": 1,
                    "to_epoch": 2,
                    "voucher_id": "vch_002",
                },
            ),
            issued_at=3300,
            reason="joint_breach",
        )
        saved = self.ledger.record_diagnostic_ticket(ticket)
        self.assertEqual(saved.ticket_id, "cdt_test_001")
        self.assertEqual(saved.layer_ids, ["layer_rank", "layer_recall"])

        listed = self.ledger.list_diagnostic_tickets()
        self.assertEqual(len(listed), 1)
        self.assertEqual(listed[0].interaction["bucket_a"], "r_treat")
        self.assertEqual(listed[0].confirmed_windows, ["w1", "w2"])
        self.assertEqual(len(listed[0].rollback_results), 2)

        export_file = self.tmp_dir / "audit_with_ticket.json"
        export_obj, _ = self.ledger.export_audit_report(
            epochs=self.epoch_store.list_active_epochs(),
            output_path=export_file,
            exported_at=3400,
        )
        self.assertEqual(len(export_obj.diagnostic_tickets), 1)
        parsed = json.loads(export_file.read_text(encoding="utf-8"))
        self.assertEqual(parsed["diagnostic_tickets"][0]["ticket_id"], "cdt_test_001")


if __name__ == "__main__":
    unittest.main()
