"""M5 客单价与加购率护栏监测对外服务门面。"""

from __future__ import annotations

from typing import Any, Sequence

from mall_ab_governor.gmv_guardrail_watch.contracts import (
    CrossLayerMetricEvent,
    GuardrailMetricEvent,
    GuardrailThresholdConfig,
    GuardrailWatchReport,
    JointGuardrailReport,
)
from mall_ab_governor.gmv_guardrail_watch.guardrail_engine import (
    evaluate_cross_layer_guardrails,
    evaluate_layer_guardrails,
    filter_causal_events,
    filter_cross_layer_causal_events,
)
from mall_ab_governor.traffic_epoch_store.contracts import TrafficEpochRecord


class GmvGuardrailWatchService:
    """编排商超首页客单价/加购率护栏监测与防未来事件穿越校验。"""

    def __init__(self, thresholds: GuardrailThresholdConfig | None = None) -> None:
        self._thresholds = thresholds or GuardrailThresholdConfig()
        self._thresholds.validate()

    @property
    def thresholds(self) -> GuardrailThresholdConfig:
        return self._thresholds

    def evaluate_layer(
        self,
        epoch: TrafficEpochRecord,
        events: Sequence[GuardrailMetricEvent],
        decision_cutoff_ts: int,
        thresholds: GuardrailThresholdConfig | None = None,
    ) -> GuardrailWatchReport:
        active_thresholds = self._thresholds if thresholds is None else thresholds
        return evaluate_layer_guardrails(
            epoch=epoch,
            events=events,
            decision_cutoff_ts=decision_cutoff_ts,
            thresholds=active_thresholds,
        )

    def evaluate_layer_from_dicts(
        self,
        epoch: TrafficEpochRecord,
        raw_events: Sequence[dict[str, Any]],
        decision_cutoff_ts: int,
        thresholds: GuardrailThresholdConfig | None = None,
    ) -> GuardrailWatchReport:
        parsed = [GuardrailMetricEvent.from_dict(item) for item in raw_events]
        return self.evaluate_layer(
            epoch=epoch,
            events=parsed,
            decision_cutoff_ts=decision_cutoff_ts,
            thresholds=thresholds,
        )

    def evaluate_layers(
        self,
        epochs: Sequence[TrafficEpochRecord],
        events: Sequence[GuardrailMetricEvent],
        decision_cutoff_ts: int,
    ) -> list[GuardrailWatchReport]:
        return [
            self.evaluate_layer(epoch=ep, events=events, decision_cutoff_ts=decision_cutoff_ts)
            for ep in epochs
        ]

    def audit_temporal_leakage(
        self,
        layer_id: str,
        events: Sequence[GuardrailMetricEvent],
        decision_cutoff_ts: int,
    ) -> dict[str, int]:
        result = filter_causal_events(
            events=events,
            layer_id=layer_id,
            decision_cutoff_ts=decision_cutoff_ts,
        )
        return {
            "accepted_events": len(result.valid_events),
            "future_leakage_rejected": result.future_leakage_rejected,
            "pre_exposure_rejected": result.pre_exposure_rejected,
            "duplicate_event_rejected": result.duplicate_event_rejected,
        }

    def evaluate_cross_layer(
        self,
        epochs: Sequence[TrafficEpochRecord],
        events: Sequence[CrossLayerMetricEvent],
        decision_cutoff_ts: int,
        layer_pairs: Sequence[tuple[str, str]] | None = None,
        thresholds: GuardrailThresholdConfig | None = None,
    ) -> JointGuardrailReport:
        """跨层联合护栏诊断：检出单层孤立评估无法发现的策略叠加下跌。"""
        active_thresholds = self._thresholds if thresholds is None else thresholds
        return evaluate_cross_layer_guardrails(
            epochs=epochs,
            events=events,
            decision_cutoff_ts=decision_cutoff_ts,
            thresholds=active_thresholds,
            layer_pairs=layer_pairs,
        )

    def evaluate_cross_layer_from_dicts(
        self,
        epochs: Sequence[TrafficEpochRecord],
        raw_events: Sequence[dict[str, Any]],
        decision_cutoff_ts: int,
        layer_pairs: Sequence[tuple[str, str]] | None = None,
        thresholds: GuardrailThresholdConfig | None = None,
    ) -> JointGuardrailReport:
        parsed = [CrossLayerMetricEvent.from_dict(item) for item in raw_events]
        return self.evaluate_cross_layer(
            epochs=epochs,
            events=parsed,
            decision_cutoff_ts=decision_cutoff_ts,
            layer_pairs=layer_pairs,
            thresholds=thresholds,
        )

    def audit_cross_layer_temporal_leakage(
        self,
        events: Sequence[CrossLayerMetricEvent],
        decision_cutoff_ts: int,
    ) -> dict[str, int]:
        result = filter_cross_layer_causal_events(
            events=events,
            decision_cutoff_ts=decision_cutoff_ts,
        )
        return {
            "accepted_events": len(result.valid_events),
            "future_leakage_rejected": result.future_leakage_rejected,
            "pre_exposure_rejected": result.pre_exposure_rejected,
            "duplicate_event_rejected": result.duplicate_event_rejected,
        }
