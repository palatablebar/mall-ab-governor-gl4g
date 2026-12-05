"""M5 客单价与加购率护栏指标及防未来事件穿越审计契约。"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class GuardrailMetricEvent:
    """商超首页推荐曝光后的加购与成交明细事件。"""

    event_id: str
    layer_id: str
    bucket_id: str
    shopper_id: str
    exposure_ts: int
    event_ts: int
    order_amount_cents: int
    added_to_cart: bool
    ordered: bool

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "GuardrailMetricEvent":
        return cls(
            event_id=str(raw["event_id"]).strip(),
            layer_id=str(raw["layer_id"]).strip(),
            bucket_id=str(raw["bucket_id"]).strip(),
            shopper_id=str(raw.get("shopper_id", "")).strip(),
            exposure_ts=int(raw["exposure_ts"]),
            event_ts=int(raw["event_ts"]),
            order_amount_cents=int(raw.get("order_amount_cents", 0)),
            added_to_cart=bool(raw.get("added_to_cart", False)),
            ordered=bool(raw.get("ordered", False)),
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "event_id": self.event_id,
            "layer_id": self.layer_id,
            "bucket_id": self.bucket_id,
            "shopper_id": self.shopper_id,
            "exposure_ts": self.exposure_ts,
            "event_ts": self.event_ts,
            "order_amount_cents": self.order_amount_cents,
            "added_to_cart": self.added_to_cart,
            "ordered": self.ordered,
        }


@dataclass(frozen=True)
class GuardrailThresholdConfig:
    """客单价与加购率护栏回撤阈值。"""

    max_aov_drop_ratio: float = -0.05
    max_atc_drop_ratio: float = -0.03
    min_bucket_exposures: int = 3

    def validate(self) -> None:
        if self.max_aov_drop_ratio >= 0.0:
            raise ValueError("max_aov_drop_ratio must be negative (e.g. -0.05)")
        if self.max_atc_drop_ratio >= 0.0:
            raise ValueError("max_atc_drop_ratio must be negative (e.g. -0.03)")
        if self.min_bucket_exposures < 1:
            raise ValueError("min_bucket_exposures must be >= 1")


@dataclass(frozen=True)
class BucketGuardrailMetrics:
    """单桶客单价（AOV）与加购率（ATC）聚合结果及相对基线变化。"""

    bucket_id: str
    is_baseline: bool
    exposures: int
    cart_adds: int
    orders: int
    total_gmv_cents: int
    aov_cents: float
    add_to_cart_rate: float
    aov_delta_ratio: float
    atc_delta_ratio: float
    aov_breached: bool
    atc_breached: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "bucket_id": self.bucket_id,
            "is_baseline": self.is_baseline,
            "exposures": self.exposures,
            "cart_adds": self.cart_adds,
            "orders": self.orders,
            "total_gmv_cents": self.total_gmv_cents,
            "aov_cents": round(self.aov_cents, 4),
            "add_to_cart_rate": round(self.add_to_cart_rate, 6),
            "aov_delta_ratio": round(self.aov_delta_ratio, 6),
            "atc_delta_ratio": round(self.atc_delta_ratio, 6),
            "aov_breached": self.aov_breached,
            "atc_breached": self.atc_breached,
        }


@dataclass(frozen=True)
class GuardrailWatchReport:
    """单层客单价与加购率护栏裁决报告（附时序穿越拦截统计）。"""

    layer_id: str
    epoch_version: int
    config_digest: str
    baseline_bucket_id: str
    decision_cutoff_ts: int
    accepted_events: int
    future_leakage_rejected: int
    pre_exposure_rejected: int
    duplicate_event_rejected: int
    breached: bool
    breached_buckets: tuple[str, ...]
    bucket_metrics: tuple[BucketGuardrailMetrics, ...]
    status: str
    reason: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "layer_id": self.layer_id,
            "epoch_version": self.epoch_version,
            "config_digest": self.config_digest,
            "baseline_bucket_id": self.baseline_bucket_id,
            "decision_cutoff_ts": self.decision_cutoff_ts,
            "accepted_events": self.accepted_events,
            "future_leakage_rejected": self.future_leakage_rejected,
            "pre_exposure_rejected": self.pre_exposure_rejected,
            "duplicate_event_rejected": self.duplicate_event_rejected,
            "breached": self.breached,
            "breached_buckets": list(self.breached_buckets),
            "bucket_metrics": [item.to_dict() for item in self.bucket_metrics],
            "status": self.status,
            "reason": self.reason,
        }


@dataclass(frozen=True)
class CrossLayerMetricEvent:
    """携带跨正交层分桶结果的加购与成交明细事件（用于联合护栏诊断）。"""

    event_id: str
    assignments: dict[str, str]
    shopper_id: str
    exposure_ts: int
    event_ts: int
    order_amount_cents: int
    added_to_cart: bool
    ordered: bool

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "CrossLayerMetricEvent":
        assignments_raw = raw.get("assignments", {})
        if not isinstance(assignments_raw, dict) or not assignments_raw:
            raise ValueError("cross-layer event requires non-empty assignments map")
        assignments = {str(k).strip(): str(v).strip() for k, v in assignments_raw.items()}
        return cls(
            event_id=str(raw["event_id"]).strip(),
            assignments=assignments,
            shopper_id=str(raw.get("shopper_id", "")).strip(),
            exposure_ts=int(raw["exposure_ts"]),
            event_ts=int(raw["event_ts"]),
            order_amount_cents=int(raw.get("order_amount_cents", 0)),
            added_to_cart=bool(raw.get("added_to_cart", False)),
            ordered=bool(raw.get("ordered", False)),
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "event_id": self.event_id,
            "assignments": dict(self.assignments),
            "shopper_id": self.shopper_id,
            "exposure_ts": self.exposure_ts,
            "event_ts": self.event_ts,
            "order_amount_cents": self.order_amount_cents,
            "added_to_cart": self.added_to_cart,
            "ordered": self.ordered,
        }


@dataclass(frozen=True)
class InteractionFinding:
    """跨层交互组合诊断定位：联合 cell 击穿而各层边际（孤立评估）是否健康。"""

    layer_a: str
    bucket_a: str
    layer_b: str
    bucket_b: str
    cell_exposures: int
    cell_orders: int
    joint_aov_delta_ratio: float
    joint_atc_delta_ratio: float
    marginal_a_aov_delta_ratio: float
    marginal_b_aov_delta_ratio: float
    marginal_a_atc_delta_ratio: float
    marginal_b_atc_delta_ratio: float
    aov_breached: bool
    atc_breached: bool
    interaction_only: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "layer_a": self.layer_a,
            "bucket_a": self.bucket_a,
            "layer_b": self.layer_b,
            "bucket_b": self.bucket_b,
            "cell_exposures": self.cell_exposures,
            "cell_orders": self.cell_orders,
            "joint_aov_delta_ratio": round(self.joint_aov_delta_ratio, 6),
            "joint_atc_delta_ratio": round(self.joint_atc_delta_ratio, 6),
            "marginal_a_aov_delta_ratio": round(self.marginal_a_aov_delta_ratio, 6),
            "marginal_b_aov_delta_ratio": round(self.marginal_b_aov_delta_ratio, 6),
            "marginal_a_atc_delta_ratio": round(self.marginal_a_atc_delta_ratio, 6),
            "marginal_b_atc_delta_ratio": round(self.marginal_b_atc_delta_ratio, 6),
            "aov_breached": self.aov_breached,
            "atc_breached": self.atc_breached,
            "interaction_only": self.interaction_only,
        }


@dataclass(frozen=True)
class JointGuardrailReport:
    """跨正交层联合护栏诊断报告：定位孤立评估漏检的策略叠加下跌组合。"""

    layer_pairs: tuple[tuple[str, str], ...]
    epoch_versions: dict[str, int]
    config_digests: dict[str, str]
    decision_cutoff_ts: int
    accepted_events: int
    future_leakage_rejected: int
    pre_exposure_rejected: int
    duplicate_event_rejected: int
    findings: tuple[InteractionFinding, ...]
    breached: bool
    status: str
    reason: str

    def joint_config_digest(self) -> str:
        """对涉及层版本与摘要计算联合指纹，用于熔断侧新鲜度与防抖状态绑定。"""
        from mall_ab_governor.core.ab_wal_db import compute_sha256_hex

        return compute_sha256_hex(
            {
                "layer_pairs": [list(pair) for pair in self.layer_pairs],
                "epoch_versions": self.epoch_versions,
                "config_digests": self.config_digests,
            }
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "layer_pairs": [list(pair) for pair in self.layer_pairs],
            "epoch_versions": dict(self.epoch_versions),
            "config_digests": dict(self.config_digests),
            "decision_cutoff_ts": self.decision_cutoff_ts,
            "accepted_events": self.accepted_events,
            "future_leakage_rejected": self.future_leakage_rejected,
            "pre_exposure_rejected": self.pre_exposure_rejected,
            "duplicate_event_rejected": self.duplicate_event_rejected,
            "findings": [item.to_dict() for item in self.findings],
            "breached": self.breached,
            "status": self.status,
            "reason": self.reason,
        }
