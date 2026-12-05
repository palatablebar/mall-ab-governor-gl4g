"""M2 多层正交实验矩阵对外服务门面。"""

from __future__ import annotations

import hashlib
from typing import Sequence

from mall_ab_governor.ortho_layer_matrix.contracts import (
    CrossLayerContaminationError,
    LayerAssignmentEntry,
    MultiLayerAssignmentVerdict,
    OrthogonalityAuditReport,
    WindowOverlapConflictError,
)
from mall_ab_governor.ortho_layer_matrix.matrix_engine import (
    build_epoch_quota_specs,
    detect_duplicate_layer_salts,
    detect_layer_window_overlaps,
    evaluate_matrix_orthogonality,
    filter_active_rules_at_timestamp,
)
from mall_ab_governor.shopper_hash_router.contracts import QuotaAllocationPlan, ShopperIdentity
from mall_ab_governor.shopper_hash_router.service import ShopperHashRouterService
from mall_ab_governor.traffic_epoch_store.contracts import TrafficEpochRecord
from mall_ab_governor.traffic_epoch_store.service import TrafficEpochStoreService


class OrthoLayerMatrixService:
    """结合 M3 WAL 活跃版本与 M1 确定性哈希路由，签发跨层无污染分流裁决单。"""

    def __init__(
        self,
        epoch_store: TrafficEpochStoreService,
        hash_router: ShopperHashRouterService,
        cramers_v_limit: float = 0.25,
    ) -> None:
        self._epoch_store = epoch_store
        self._hash_router = hash_router
        self._cramers_v_limit = cramers_v_limit

    def audit_orthogonality(
        self,
        sample_identities: Sequence[ShopperIdentity] | None = None,
        strict: bool = False,
    ) -> OrthogonalityAuditReport:
        epochs = self._epoch_store.list_active_epochs()
        sampled_maps: list[dict[str, str]] = []
        if sample_identities:
            for identity in sample_identities:
                verdict = self.assign_request(identity, enforce_guards=False)
                sampled_maps.append(verdict.bucket_by_layer())
        report = evaluate_matrix_orthogonality(
            epochs=epochs,
            layer_assignments_by_request=sampled_maps or None,
            cramers_v_limit=self._cramers_v_limit,
        )
        if strict:
            if report.duplicate_salts:
                raise CrossLayerContaminationError(
                    f"duplicate layer salts detected: {report.duplicate_salts}"
                )
            if report.window_conflicts:
                first = report.window_conflicts[0]
                raise WindowOverlapConflictError(
                    f"window overlap in {first.layer_id}: {first.bucket_a} vs {first.bucket_b}"
                )
        return report

    def validate_candidate_epochs(self, epochs: Sequence[TrafficEpochRecord]) -> OrthogonalityAuditReport:
        """对候选多层配置执行前置拦截（校验盐值污染与时间窗冲突）。"""
        duplicate_salts = detect_duplicate_layer_salts(epochs)
        if duplicate_salts:
            raise CrossLayerContaminationError(
                f"cross-layer salt collision rejected: {duplicate_salts}"
            )
        conflicts = detect_layer_window_overlaps(epochs)
        if conflicts:
            first = conflicts[0]
            raise WindowOverlapConflictError(
                f"overlapping active window in {first.layer_id}: "
                f"{first.experiment_a}/{first.bucket_a} vs {first.experiment_b}/{first.bucket_b} "
                f"[{first.overlap_start}, {first.overlap_end})"
            )
        return evaluate_matrix_orthogonality(epochs=epochs, cramers_v_limit=self._cramers_v_limit)

    def _get_layer_plan(self, epoch: TrafficEpochRecord) -> tuple[QuotaAllocationPlan, bool]:
        def _build(rec: TrafficEpochRecord) -> QuotaAllocationPlan:
            specs = build_epoch_quota_specs(rec)
            return self._hash_router.build_quota_plan(
                layer_id=rec.layer_id,
                specs=specs,
                total_slots=rec.total_slots,
            )

        return self._epoch_store.get_cached_artifact(epoch, _build)

    def assign_request(
        self,
        identity: ShopperIdentity,
        enforce_guards: bool = True,
    ) -> MultiLayerAssignmentVerdict:
        """将单个商超导购首页请求确定性路由至所有正交实验层。"""
        epochs = self._epoch_store.list_active_epochs()
        if not epochs:
            raise ValueError("no active traffic layers available in epoch store")

        audit = evaluate_matrix_orthogonality(epochs=epochs, cramers_v_limit=self._cramers_v_limit)
        if enforce_guards:
            if audit.duplicate_salts:
                raise CrossLayerContaminationError(
                    f"refusing assignment due to duplicate layer salts: {audit.duplicate_salts}"
                )
            if audit.window_conflicts:
                first = audit.window_conflicts[0]
                raise WindowOverlapConflictError(
                    f"refusing assignment due to overlapping windows in {first.layer_id}: "
                    f"{first.bucket_a} vs {first.bucket_b}"
                )

        routing_key, key_source = identity.resolve_routing_key()
        snapshot_digest = self._epoch_store.compute_cluster_snapshot_digest()
        entries: list[LayerAssignmentEntry] = []

        for epoch in epochs:
            active_specs, in_window = filter_active_rules_at_timestamp(epoch, identity.request_ts)
            if in_window and len(active_specs) == len([b for b in epoch.buckets if b.weight > 0.0]):
                plan, cache_hit = self._get_layer_plan(epoch)
            else:
                plan = self._hash_router.build_quota_plan(
                    layer_id=epoch.layer_id,
                    specs=active_specs,
                    total_slots=epoch.total_slots,
                )
                cache_hit = False

            decision = self._hash_router.route_request(
                identity=identity,
                layer_salt=epoch.layer_salt,
                plan=plan,
            )
            entries.append(
                LayerAssignmentEntry(
                    layer_id=epoch.layer_id,
                    epoch_version=epoch.epoch_version,
                    config_digest=epoch.config_digest,
                    layer_status=epoch.status,
                    bucket_id=decision.bucket_id,
                    experiment_id=decision.experiment_id,
                    hash_slot=decision.hash_slot,
                    total_slots=decision.total_slots,
                    is_baseline=decision.is_baseline,
                    cache_hit=cache_hit,
                    active_at_request_ts=in_window,
                    posterior_log_prob=decision.posterior_log_prob,
                    log_likelihood_ratio=decision.log_likelihood_ratio,
                )
            )

        verdict_material = f"{identity.request_id}|{routing_key}|{snapshot_digest}|{identity.request_ts}"
        verdict_id = "vrd_" + hashlib.sha256(verdict_material.encode("utf-8")).hexdigest()[:16]

        return MultiLayerAssignmentVerdict(
            verdict_id=verdict_id,
            request_id=identity.request_id,
            routing_key=routing_key,
            key_source=key_source,
            store_id=identity.store_id,
            request_ts=identity.request_ts,
            layer_snapshot_digest=snapshot_digest,
            orthogonality_ok=audit.orthogonality_ok,
            layer_decisions=tuple(entries),
        )

    def assign_batch(
        self,
        identities: Sequence[ShopperIdentity],
        enforce_guards: bool = True,
    ) -> list[MultiLayerAssignmentVerdict]:
        return [self.assign_request(item, enforce_guards=enforce_guards) for item in identities]
