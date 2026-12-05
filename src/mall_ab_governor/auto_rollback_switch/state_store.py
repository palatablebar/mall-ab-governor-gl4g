"""M6 熔断防抖窗口状态与受控恢复计划的持久化仓储（SQLite WAL 或内存）。"""

from __future__ import annotations

import json
import time
from dataclasses import dataclass
from typing import Any

from mall_ab_governor.auto_rollback_switch.contracts import RecoveryPlan
from mall_ab_governor.core.ab_wal_db import AbWalDatabase
from mall_ab_governor.traffic_epoch_store.contracts import EpochBucketRule


@dataclass(frozen=True)
class BreakerWindowState:
    """单一熔断防抖作用域的连续击穿窗口计数状态。"""

    state_key: str
    config_digest: str
    consecutive_breaches: int
    confirmed_windows: tuple[str, ...]
    last_window_marker: str
    updated_at: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "state_key": self.state_key,
            "config_digest": self.config_digest,
            "consecutive_breaches": self.consecutive_breaches,
            "confirmed_windows": list(self.confirmed_windows),
            "last_window_marker": self.last_window_marker,
            "updated_at": self.updated_at,
        }


def update_breach_streak(
    state: BreakerWindowState | None,
    state_key: str,
    config_digest: str,
    window_marker: str,
    breached: bool,
    now_ts: int,
) -> BreakerWindowState:
    """连续窗口确认防抖状态机（纯函数）。

    - 配置摘要漂移（回切/推进/恢复）后旧计数自动作废，从零重新计数；
    - 同一窗口标记重复评估幂等，不重复计数；
    - 健康窗口立即清零连续击穿计数，单次瞬时毛刺无法累积。
    """
    if state is None or state.config_digest != config_digest:
        state = BreakerWindowState(
            state_key=state_key,
            config_digest=config_digest,
            consecutive_breaches=0,
            confirmed_windows=(),
            last_window_marker="",
            updated_at=now_ts,
        )
    if not breached:
        return BreakerWindowState(
            state_key=state_key,
            config_digest=config_digest,
            consecutive_breaches=0,
            confirmed_windows=(),
            last_window_marker="",
            updated_at=now_ts,
        )
    if state.consecutive_breaches > 0 and window_marker == state.last_window_marker:
        return state
    return BreakerWindowState(
        state_key=state_key,
        config_digest=config_digest,
        consecutive_breaches=state.consecutive_breaches + 1,
        confirmed_windows=state.confirmed_windows + (window_marker,),
        last_window_marker=window_marker,
        updated_at=now_ts,
    )


class CircuitStateRepository:
    """熔断防抖状态与恢复计划仓储；缺省内存运行，注入 AbWalDatabase 时落 WAL。"""

    def __init__(self, database: AbWalDatabase | None = None) -> None:
        self._db = database
        self._mem_states: dict[str, BreakerWindowState] = {}
        self._mem_plans: dict[str, RecoveryPlan] = {}

    # ---- 熔断防抖窗口状态 ----

    def get_window_state(self, state_key: str) -> BreakerWindowState | None:
        if self._db is None:
            return self._mem_states.get(state_key)
        with self._db.read_connection() as conn:
            row = conn.execute(
                "SELECT * FROM circuit_breaker_state WHERE state_key = ?;",
                (state_key,),
            ).fetchone()
        if row is None:
            return None
        return BreakerWindowState(
            state_key=str(row["state_key"]),
            config_digest=str(row["config_digest"]),
            consecutive_breaches=int(row["consecutive_breaches"]),
            confirmed_windows=tuple(json.loads(row["confirmed_windows_json"])),
            last_window_marker=str(row["last_window_marker"]),
            updated_at=int(row["updated_at"]),
        )

    def record_window(
        self,
        state_key: str,
        config_digest: str,
        window_marker: str,
        breached: bool,
        now_ts: int | None = None,
        details: dict[str, Any] | None = None,
    ) -> BreakerWindowState:
        """记录一个评估窗口的击穿/健康结果并返回更新后的防抖状态。"""
        ts = int(time.time()) if now_ts is None else int(now_ts)
        current = self.get_window_state(state_key)
        updated = update_breach_streak(
            state=current,
            state_key=state_key,
            config_digest=config_digest,
            window_marker=window_marker,
            breached=breached,
            now_ts=ts,
        )
        self._save_window_state(updated, details or {})
        return updated

    def reset_window_state(self, state_key: str, now_ts: int | None = None) -> None:
        ts = int(time.time()) if now_ts is None else int(now_ts)
        current = self.get_window_state(state_key)
        if current is None:
            return
        cleared = BreakerWindowState(
            state_key=state_key,
            config_digest=current.config_digest,
            consecutive_breaches=0,
            confirmed_windows=(),
            last_window_marker="",
            updated_at=ts,
        )
        self._save_window_state(cleared, {"reset": True})

    def _save_window_state(self, state: BreakerWindowState, details: dict[str, Any]) -> None:
        if self._db is None:
            self._mem_states[state.state_key] = state
            return
        with self._db.write_transaction() as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO circuit_breaker_state (
                    state_key, config_digest, consecutive_breaches,
                    confirmed_windows_json, last_window_marker, updated_at, details_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?);
                """,
                (
                    state.state_key,
                    state.config_digest,
                    state.consecutive_breaches,
                    json.dumps(list(state.confirmed_windows), ensure_ascii=False),
                    state.last_window_marker,
                    state.updated_at,
                    json.dumps(details, ensure_ascii=False, sort_keys=True),
                ),
            )

    # ---- 受控恢复计划 ----

    def save_recovery_plan(self, plan: RecoveryPlan) -> None:
        if self._db is None:
            self._mem_plans[plan.plan_id] = plan
            return
        with self._db.write_transaction() as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO recovery_plans (
                    plan_id, layer_id, status, original_buckets_json, ladder_json,
                    current_step, created_at, updated_at, actor, reason
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
                """,
                (
                    plan.plan_id,
                    plan.layer_id,
                    plan.status,
                    json.dumps(
                        [item.to_dict() for item in plan.original_buckets],
                        ensure_ascii=False,
                        sort_keys=True,
                    ),
                    json.dumps(list(plan.ladder)),
                    plan.current_step,
                    plan.created_at,
                    plan.updated_at,
                    plan.actor,
                    plan.reason,
                ),
            )

    def get_recovery_plan(self, plan_id: str) -> RecoveryPlan | None:
        if self._db is None:
            return self._mem_plans.get(plan_id)
        with self._db.read_connection() as conn:
            row = conn.execute(
                "SELECT * FROM recovery_plans WHERE plan_id = ?;",
                (plan_id,),
            ).fetchone()
        return self._row_to_plan(row) if row is not None else None

    def get_active_recovery_plan(self, layer_id: str) -> RecoveryPlan | None:
        if self._db is None:
            for plan in self._mem_plans.values():
                if plan.layer_id == layer_id and plan.status == "RECOVERING":
                    return plan
            return None
        with self._db.read_connection() as conn:
            row = conn.execute(
                """
                SELECT * FROM recovery_plans
                 WHERE layer_id = ? AND status = 'RECOVERING'
                 ORDER BY created_at DESC, plan_id ASC
                 LIMIT 1;
                """,
                (layer_id,),
            ).fetchone()
        return self._row_to_plan(row) if row is not None else None

    def list_recovery_plans(self, layer_id: str | None = None) -> list[RecoveryPlan]:
        if self._db is None:
            plans = list(self._mem_plans.values())
            if layer_id is not None:
                plans = [p for p in plans if p.layer_id == layer_id]
            return sorted(plans, key=lambda p: (p.created_at, p.plan_id))
        with self._db.read_connection() as conn:
            if layer_id is None:
                rows = conn.execute(
                    "SELECT * FROM recovery_plans ORDER BY created_at ASC, plan_id ASC;"
                ).fetchall()
            else:
                rows = conn.execute(
                    """
                    SELECT * FROM recovery_plans
                     WHERE layer_id = ?
                     ORDER BY created_at ASC, plan_id ASC;
                    """,
                    (layer_id,),
                ).fetchall()
        return [self._row_to_plan(row) for row in rows]

    @staticmethod
    def _row_to_plan(row: Any) -> RecoveryPlan:
        return RecoveryPlan(
            plan_id=str(row["plan_id"]),
            layer_id=str(row["layer_id"]),
            status=str(row["status"]),
            original_buckets=tuple(
                EpochBucketRule.from_dict(item)
                for item in json.loads(row["original_buckets_json"])
            ),
            ladder=tuple(float(x) for x in json.loads(row["ladder_json"])),
            current_step=int(row["current_step"]),
            created_at=int(row["created_at"]),
            updated_at=int(row["updated_at"]),
            actor=str(row["actor"]),
            reason=str(row["reason"]),
        )
