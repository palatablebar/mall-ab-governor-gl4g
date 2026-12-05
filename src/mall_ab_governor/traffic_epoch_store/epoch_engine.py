"""M3 SQLite WAL 乐观锁版本推进引擎与配置摘要驱动缓存失效实现。"""

from __future__ import annotations

import json
import threading
import time
from typing import Any, Sequence

from mall_ab_governor.core.ab_wal_db import AbWalDatabase, compute_sha256_hex
from mall_ab_governor.traffic_epoch_store.contracts import (
    CacheInvalidationEvent,
    EpochBucketRule,
    EpochHistoryEntry,
    StaleEpochConflictError,
    TrafficEpochRecord,
)


def compute_epoch_digest(
    layer_id: str,
    layer_salt: str,
    total_slots: int,
    baseline_bucket_id: str,
    buckets: Sequence[EpochBucketRule],
    status: str,
) -> str:
    """对流量层分桶配置计算稳定 SHA-256 摘要，用于缓存一致性校验。"""
    canonical_payload = {
        "layer_id": layer_id,
        "layer_salt": layer_salt,
        "total_slots": total_slots,
        "baseline_bucket_id": baseline_bucket_id,
        "status": status,
        "buckets": [item.to_dict() for item in buckets],
    }
    return compute_sha256_hex(canonical_payload)


def _row_to_epoch(row: Any) -> TrafficEpochRecord:
    raw_buckets = json.loads(row["buckets_json"])
    buckets = tuple(EpochBucketRule.from_dict(item) for item in raw_buckets)
    return TrafficEpochRecord(
        layer_id=str(row["layer_id"]),
        layer_name=str(row["layer_name"]),
        layer_salt=str(row["layer_salt"]),
        total_slots=int(row["total_slots"]),
        baseline_bucket_id=str(row["baseline_bucket_id"]),
        epoch_version=int(row["epoch_version"]),
        status=str(row["status"]),
        config_digest=str(row["config_digest"]),
        buckets=buckets,
        updated_at=int(row["updated_at"]),
        updated_by=str(row["updated_by"]),
        reason=str(row["reason"]),
    )


class EpochWalRepository:
    """基于 SQLite WAL 与 CAS 乐观锁的流量分桶版本仓储。"""

    def __init__(self, database: AbWalDatabase) -> None:
        self._db = database

    def bootstrap_layer(
        self,
        layer_id: str,
        layer_name: str,
        layer_salt: str,
        total_slots: int,
        baseline_bucket_id: str,
        buckets: Sequence[EpochBucketRule],
        actor: str = "bootstrap",
        reason: str = "initial_load",
        now_ts: int | None = None,
    ) -> TrafficEpochRecord:
        if not buckets:
            raise ValueError(f"layer {layer_id} requires non-empty bucket rules")
        if not any(b.bucket_id == baseline_bucket_id for b in buckets):
            raise ValueError(f"baseline_bucket_id {baseline_bucket_id} missing in layer {layer_id}")
        ts = int(time.time()) if now_ts is None else int(now_ts)
        status = "ACTIVE"
        digest = compute_epoch_digest(
            layer_id=layer_id,
            layer_salt=layer_salt,
            total_slots=total_slots,
            baseline_bucket_id=baseline_bucket_id,
            buckets=buckets,
            status=status,
        )
        buckets_json = json.dumps([b.to_dict() for b in buckets], ensure_ascii=False, sort_keys=True)
        with self._db.write_transaction() as conn:
            existing = conn.execute(
                "SELECT * FROM traffic_epochs WHERE layer_id = ?;",
                (layer_id,),
            ).fetchone()
            if existing is not None:
                return _row_to_epoch(existing)
            conn.execute(
                """
                INSERT INTO traffic_epochs (
                    layer_id, layer_name, layer_salt, total_slots, baseline_bucket_id,
                    epoch_version, status, config_digest, buckets_json,
                    updated_at, updated_by, reason
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
                """,
                (
                    layer_id,
                    layer_name,
                    layer_salt,
                    total_slots,
                    baseline_bucket_id,
                    1,
                    status,
                    digest,
                    buckets_json,
                    ts,
                    actor,
                    reason,
                ),
            )
            conn.execute(
                """
                INSERT INTO epoch_history (
                    layer_id, epoch_version, status, config_digest, buckets_json,
                    changed_at, actor, reason
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?);
                """,
                (layer_id, 1, status, digest, buckets_json, ts, actor, reason),
            )
            row = conn.execute(
                "SELECT * FROM traffic_epochs WHERE layer_id = ?;",
                (layer_id,),
            ).fetchone()
            return _row_to_epoch(row)

    def advance_epoch_optimistic(
        self,
        layer_id: str,
        expected_version: int,
        new_buckets: Sequence[EpochBucketRule],
        status: str,
        actor: str,
        reason: str,
        now_ts: int | None = None,
        new_salt: str | None = None,
    ) -> tuple[TrafficEpochRecord, TrafficEpochRecord]:
        """乐观锁 CAS 版本推进：若 WAL 当前版本与 expected_version 不一致则拒绝写入。"""
        if not new_buckets:
            raise ValueError("new_buckets must not be empty")
        if sum(b.weight for b in new_buckets) <= 0.0:
            raise ValueError("total bucket weight must be positive")
        ts = int(time.time()) if now_ts is None else int(now_ts)
        with self._db.write_transaction() as conn:
            row = conn.execute(
                "SELECT * FROM traffic_epochs WHERE layer_id = ?;",
                (layer_id,),
            ).fetchone()
            if row is None:
                raise KeyError(f"unknown traffic layer: {layer_id}")
            previous = _row_to_epoch(row)
            if previous.epoch_version != expected_version:
                raise StaleEpochConflictError(
                    layer_id=layer_id,
                    expected_version=expected_version,
                    actual_version=previous.epoch_version,
                )
            if not any(b.bucket_id == previous.baseline_bucket_id for b in new_buckets):
                raise ValueError(
                    f"baseline bucket {previous.baseline_bucket_id} must remain declared in {layer_id}"
                )
            active_salt = previous.layer_salt if new_salt is None else new_salt.strip()
            next_version = previous.epoch_version + 1
            new_digest = compute_epoch_digest(
                layer_id=layer_id,
                layer_salt=active_salt,
                total_slots=previous.total_slots,
                baseline_bucket_id=previous.baseline_bucket_id,
                buckets=new_buckets,
                status=status,
            )
            buckets_json = json.dumps(
                [b.to_dict() for b in new_buckets], ensure_ascii=False, sort_keys=True
            )
            cursor = conn.execute(
                """
                UPDATE traffic_epochs
                   SET layer_salt = ?,
                       epoch_version = ?,
                       status = ?,
                       config_digest = ?,
                       buckets_json = ?,
                       updated_at = ?,
                       updated_by = ?,
                       reason = ?
                 WHERE layer_id = ? AND epoch_version = ?;
                """,
                (
                    active_salt,
                    next_version,
                    status,
                    new_digest,
                    buckets_json,
                    ts,
                    actor,
                    reason,
                    layer_id,
                    expected_version,
                ),
            )
            if cursor.rowcount != 1:
                raise StaleEpochConflictError(
                    layer_id=layer_id,
                    expected_version=expected_version,
                    actual_version=previous.epoch_version,
                )
            conn.execute(
                """
                INSERT INTO epoch_history (
                    layer_id, epoch_version, status, config_digest, buckets_json,
                    changed_at, actor, reason
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?);
                """,
                (layer_id, next_version, status, new_digest, buckets_json, ts, actor, reason),
            )
            updated_row = conn.execute(
                "SELECT * FROM traffic_epochs WHERE layer_id = ?;",
                (layer_id,),
            ).fetchone()
            return previous, _row_to_epoch(updated_row)

    def get_epoch(self, layer_id: str) -> TrafficEpochRecord:
        with self._db.read_connection() as conn:
            row = conn.execute(
                "SELECT * FROM traffic_epochs WHERE layer_id = ?;",
                (layer_id,),
            ).fetchone()
            if row is None:
                raise KeyError(f"unknown traffic layer: {layer_id}")
            return _row_to_epoch(row)

    def list_epochs(self) -> list[TrafficEpochRecord]:
        with self._db.read_connection() as conn:
            rows = conn.execute(
                "SELECT * FROM traffic_epochs ORDER BY layer_id ASC;"
            ).fetchall()
            return [_row_to_epoch(row) for row in rows]

    def list_history(self, layer_id: str) -> list[EpochHistoryEntry]:
        with self._db.read_connection() as conn:
            rows = conn.execute(
                """
                SELECT * FROM epoch_history
                 WHERE layer_id = ?
                 ORDER BY epoch_version ASC;
                """,
                (layer_id,),
            ).fetchall()
            entries: list[EpochHistoryEntry] = []
            for row in rows:
                raw_buckets = json.loads(row["buckets_json"])
                entries.append(
                    EpochHistoryEntry(
                        layer_id=str(row["layer_id"]),
                        epoch_version=int(row["epoch_version"]),
                        status=str(row["status"]),
                        config_digest=str(row["config_digest"]),
                        buckets=tuple(EpochBucketRule.from_dict(item) for item in raw_buckets),
                        changed_at=int(row["changed_at"]),
                        actor=str(row["actor"]),
                        reason=str(row["reason"]),
                    )
                )
            return entries


class ConfigDigestCache:
    """按 (layer_id, epoch_version, config_digest) 严格校验新鲜度的派生缓存。"""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._store: dict[str, tuple[int, str, Any]] = {}
        self._hits = 0
        self._misses = 0
        self._stale_evictions = 0
        self._events: list[CacheInvalidationEvent] = []

    def get_if_fresh(self, layer_id: str, epoch_version: int, config_digest: str) -> tuple[bool, Any]:
        """仅当缓存版本与配置摘要完全匹配时命中，否则立即驱逐陈旧表项。"""
        with self._lock:
            entry = self._store.get(layer_id)
            if entry is None:
                self._misses += 1
                return False, None
            cached_version, cached_digest, value = entry
            if cached_version == epoch_version and cached_digest == config_digest:
                self._hits += 1
                return True, value
            self._store.pop(layer_id, None)
            self._stale_evictions += 1
            self._misses += 1
            self._events.append(
                CacheInvalidationEvent(
                    layer_id=layer_id,
                    previous_version=cached_version,
                    new_version=epoch_version,
                    previous_digest=cached_digest,
                    new_digest=config_digest,
                    evicted_entries=1,
                )
            )
            return False, None

    def put(self, layer_id: str, epoch_version: int, config_digest: str, value: Any) -> None:
        with self._lock:
            self._store[layer_id] = (epoch_version, config_digest, value)

    def invalidate_on_commit(
        self,
        layer_id: str,
        previous_version: int,
        previous_digest: str,
        new_version: int,
        new_digest: str,
    ) -> CacheInvalidationEvent:
        """在 WAL 提交新版本后主动清空该层陈旧缓存并登记失效事件。"""
        with self._lock:
            existed = 1 if self._store.pop(layer_id, None) is not None else 0
            if existed:
                self._stale_evictions += existed
            event = CacheInvalidationEvent(
                layer_id=layer_id,
                previous_version=previous_version,
                new_version=new_version,
                previous_digest=previous_digest,
                new_digest=new_digest,
                evicted_entries=existed,
            )
            self._events.append(event)
            return event

    def stats(self) -> dict[str, Any]:
        with self._lock:
            return {
                "hits": self._hits,
                "misses": self._misses,
                "stale_evictions": self._stale_evictions,
                "cached_layers": sorted(self._store.keys()),
                "invalidation_events": len(self._events),
            }

    def events(self) -> list[CacheInvalidationEvent]:
        with self._lock:
            return list(self._events)
