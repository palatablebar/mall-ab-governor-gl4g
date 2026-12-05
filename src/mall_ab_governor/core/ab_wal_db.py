"""SQLite WAL 事务存储与原子 JSON 落盘基础组件。"""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import tempfile
import threading
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator

SCHEMA_STATEMENTS: tuple[str, ...] = (
    """
    CREATE TABLE IF NOT EXISTS traffic_epochs (
        layer_id TEXT PRIMARY KEY,
        layer_name TEXT NOT NULL,
        layer_salt TEXT NOT NULL,
        total_slots INTEGER NOT NULL,
        baseline_bucket_id TEXT NOT NULL,
        epoch_version INTEGER NOT NULL,
        status TEXT NOT NULL,
        config_digest TEXT NOT NULL,
        buckets_json TEXT NOT NULL,
        updated_at INTEGER NOT NULL,
        updated_by TEXT NOT NULL,
        reason TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS epoch_history (
        history_id INTEGER PRIMARY KEY AUTOINCREMENT,
        layer_id TEXT NOT NULL,
        epoch_version INTEGER NOT NULL,
        status TEXT NOT NULL,
        config_digest TEXT NOT NULL,
        buckets_json TEXT NOT NULL,
        changed_at INTEGER NOT NULL,
        actor TEXT NOT NULL,
        reason TEXT NOT NULL,
        UNIQUE(layer_id, epoch_version)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS verdict_records (
        verdict_id TEXT PRIMARY KEY,
        request_id TEXT NOT NULL,
        shopper_key TEXT NOT NULL,
        store_id TEXT NOT NULL,
        request_ts INTEGER NOT NULL,
        layer_snapshot_digest TEXT NOT NULL,
        assignments_json TEXT NOT NULL,
        orthogonality_ok INTEGER NOT NULL,
        created_at INTEGER NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS rollback_vouchers (
        voucher_id TEXT PRIMARY KEY,
        layer_id TEXT NOT NULL,
        from_epoch INTEGER NOT NULL,
        to_epoch INTEGER NOT NULL,
        baseline_bucket_id TEXT NOT NULL,
        trigger_source TEXT NOT NULL,
        severity TEXT NOT NULL,
        signature TEXT NOT NULL,
        evidence_json TEXT NOT NULL,
        issued_at INTEGER NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS inspection_records (
        inspection_id TEXT PRIMARY KEY,
        layer_id TEXT NOT NULL,
        epoch_version INTEGER NOT NULL,
        config_digest TEXT NOT NULL,
        kind TEXT NOT NULL,
        breached INTEGER NOT NULL,
        payload_json TEXT NOT NULL,
        recorded_at INTEGER NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS circuit_breaker_state (
        state_key TEXT PRIMARY KEY,
        config_digest TEXT NOT NULL,
        consecutive_breaches INTEGER NOT NULL,
        confirmed_windows_json TEXT NOT NULL,
        last_window_marker TEXT NOT NULL,
        updated_at INTEGER NOT NULL,
        details_json TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS recovery_plans (
        plan_id TEXT PRIMARY KEY,
        layer_id TEXT NOT NULL,
        status TEXT NOT NULL,
        original_buckets_json TEXT NOT NULL,
        ladder_json TEXT NOT NULL,
        current_step INTEGER NOT NULL,
        created_at INTEGER NOT NULL,
        updated_at INTEGER NOT NULL,
        actor TEXT NOT NULL,
        reason TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS diagnostic_tickets (
        ticket_id TEXT PRIMARY KEY,
        trigger_source TEXT NOT NULL,
        layer_ids_json TEXT NOT NULL,
        interaction_json TEXT NOT NULL,
        confirmed_windows_json TEXT NOT NULL,
        rollback_results_json TEXT NOT NULL,
        issued_at INTEGER NOT NULL
    )
    """,
)


def canonical_json_bytes(payload: Any) -> bytes:
    """将任意 JSON 兼容对象编码为键排序稳定且无多余空白的字节串。"""
    encoded = json.dumps(
        payload,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    )
    return encoded.encode("utf-8")


def compute_sha256_hex(payload: Any) -> str:
    """对规范化 JSON 载荷计算 SHA-256 十六进制摘要。"""
    return hashlib.sha256(canonical_json_bytes(payload)).hexdigest()


def write_json_atomic(target_path: str | Path, payload: Any) -> Path:
    """使用同目录临时文件 + fsync + os.replace 原子写出 JSON 文件。"""
    destination = Path(target_path)
    destination.parent.mkdir(parents=True, exist_ok=True)
    rendered = json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n"
    fd, tmp_name = tempfile.mkstemp(
        prefix=f".{destination.name}.",
        suffix=".tmp",
        dir=str(destination.parent),
    )
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(rendered)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_path, destination)
    except Exception:
        if tmp_path.exists():
            tmp_path.unlink(missing_ok=True)
        raise
    return destination


class AbWalDatabase:
    """管理 SQLite WAL 模式连接、表结构初始化与串行写锁。"""

    def __init__(self, db_path: str | Path) -> None:
        self._db_path = Path(db_path)
        if str(self._db_path) != ":memory:":
            self._db_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._init_schema()

    @property
    def db_path(self) -> Path:
        return self._db_path

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(
            str(self._db_path),
            timeout=10.0,
            isolation_level=None,
            check_same_thread=False,
        )
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        conn.execute("PRAGMA foreign_keys=ON;")
        conn.execute("PRAGMA busy_timeout=5000;")
        return conn

    def _init_schema(self) -> None:
        with self.write_transaction() as conn:
            for ddl in SCHEMA_STATEMENTS:
                conn.execute(ddl)

    @contextmanager
    def read_connection(self) -> Iterator[sqlite3.Connection]:
        conn = self._connect()
        try:
            yield conn
        finally:
            conn.close()

    @contextmanager
    def write_transaction(self) -> Iterator[sqlite3.Connection]:
        with self._lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE;")
                yield conn
                conn.execute("COMMIT;")
            except Exception:
                try:
                    conn.execute("ROLLBACK;")
                except sqlite3.Error:
                    pass
                raise
            finally:
                conn.close()

    def journal_mode(self) -> str:
        with self.read_connection() as conn:
            row = conn.execute("PRAGMA journal_mode;").fetchone()
            return str(row[0]).lower() if row else ""

    def table_counts(self) -> dict[str, int]:
        tables = (
            "traffic_epochs",
            "epoch_history",
            "verdict_records",
            "rollback_vouchers",
            "inspection_records",
            "circuit_breaker_state",
            "recovery_plans",
            "diagnostic_tickets",
        )
        counts: dict[str, int] = {}
        with self.read_connection() as conn:
            for tbl in tables:
                row = conn.execute(f"SELECT COUNT(*) AS cnt FROM {tbl};").fetchone()
                counts[tbl] = int(row["cnt"]) if row else 0
        return counts
