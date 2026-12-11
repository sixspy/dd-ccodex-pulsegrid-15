"""本地文件库。表：duty_ops、apdu_inbox、telemetry_ledger、quarantine_lane、
link_counters、type_catalog、lane_audit。

并发模型（PG-REJ-15 高频刷新压测底线）：调度台是 FastAPI 同步路由，跑在
多线程池里。这里使用**一条共享连接 + 一把可重入锁**串行化所有访问：

* 绝不把同一连接交给并发线程裸用（会触发 sqlite3 递归游标/跨线程错误）；
* 也不采用“每线程一条连接”的读扩展——在部分 Python/SQLite 构建上，同进程
  多线程并发使用多条连接会出现超线性争用；单连接 + 锁对本调度台的读量
  （每视图数百行、数秒一次刷新）足够且确定性最好；
* 事务上下文整段持锁，清廊/归位的“检查→裁决→写入”在同一临界区内，
  并发的两路清零检查读到的永远是同一份已提交事实；
* WAL + busy_timeout 保证与外部播种脚本（独立进程）共存时不被锁死；
* 旧库通过 ``_migrate_columns`` 平滑加列。
"""

from __future__ import annotations

import json
import sqlite3
import threading
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

from pulsegrid.security.pin_seal import seal_pin

SCHEMA = """
CREATE TABLE IF NOT EXISTS duty_ops (
    badge TEXT PRIMARY KEY,
    display TEXT NOT NULL,
    pin_hash TEXT NOT NULL,
    shift_name TEXT NOT NULL,
    bay_scope TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS apdu_inbox (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    batch_no TEXT NOT NULL,
    hex_body TEXT NOT NULL,
    note TEXT NOT NULL DEFAULT '',
    received_at TEXT NOT NULL,
    frame_count INTEGER NOT NULL,
    operator_badge TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS telemetry_ledger (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    inbox_id INTEGER NOT NULL,
    batch_no TEXT NOT NULL,
    frame_index INTEGER NOT NULL,
    type_id INTEGER NOT NULL,
    type_name TEXT NOT NULL,
    cot INTEGER NOT NULL,
    cot_name TEXT NOT NULL,
    common_addr INTEGER NOT NULL,
    ioa INTEGER NOT NULL,
    value_text TEXT NOT NULL,
    quality TEXT NOT NULL,
    time_tag TEXT NOT NULL,
    ns INTEGER NOT NULL,
    nr INTEGER NOT NULL,
    bay_code TEXT NOT NULL,
    recorded_at TEXT NOT NULL,
    source_quarantine_id INTEGER,
    FOREIGN KEY (inbox_id) REFERENCES apdu_inbox(id)
);
CREATE TABLE IF NOT EXISTS quarantine_lane (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    inbox_id INTEGER NOT NULL,
    batch_no TEXT NOT NULL,
    frame_index INTEGER NOT NULL,
    reason_code TEXT NOT NULL,
    reason_text TEXT NOT NULL,
    hex_slice TEXT NOT NULL,
    type_id INTEGER,
    common_addr INTEGER,
    ioa INTEGER,
    recorded_at TEXT NOT NULL,
    classification TEXT NOT NULL DEFAULT '',
    classify_detail TEXT NOT NULL DEFAULT '',
    lane_status TEXT NOT NULL DEFAULT 'active',
    resolved_at TEXT,
    resolved_by TEXT,
    FOREIGN KEY (inbox_id) REFERENCES apdu_inbox(id)
);
CREATE TABLE IF NOT EXISTS link_counters (
    common_addr INTEGER PRIMARY KEY,
    peer_name TEXT NOT NULL,
    expected_ns INTEGER NOT NULL,
    unacked INTEGER NOT NULL,
    last_nr INTEGER NOT NULL,
    phase TEXT NOT NULL,
    k_max INTEGER NOT NULL,
    w_max INTEGER NOT NULL,
    u_startdt INTEGER NOT NULL,
    u_stopdt INTEGER NOT NULL,
    u_testfr INTEGER NOT NULL,
    s_frames INTEGER NOT NULL,
    i_frames INTEGER NOT NULL,
    holder_badge TEXT NOT NULL,
    last_seen TEXT NOT NULL,
    window_state TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS type_catalog (
    type_id INTEGER PRIMARY KEY,
    mnemonic TEXT NOT NULL,
    title_zh TEXT NOT NULL,
    group_name TEXT NOT NULL,
    info_width INTEGER NOT NULL,
    has_time INTEGER NOT NULL,
    direction TEXT NOT NULL,
    formal INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS lane_audit (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    action TEXT NOT NULL,
    badge TEXT NOT NULL DEFAULT '',
    detail_json TEXT NOT NULL DEFAULT '{}',
    mixed_count INTEGER NOT NULL DEFAULT 0,
    cleared_count INTEGER NOT NULL DEFAULT 0,
    restored_count INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_inbox_batch ON apdu_inbox(batch_no);
CREATE INDEX IF NOT EXISTS idx_tel_bay ON telemetry_ledger(bay_code, common_addr);
CREATE INDEX IF NOT EXISTS idx_quar_reason ON quarantine_lane(reason_code);
CREATE INDEX IF NOT EXISTS idx_audit_action ON lane_audit(action, created_at);
"""

# PG-REJ-15：旧库平滑升级用的列。新增列全部带默认值，不影响既有读取。
_QUARANTINE_EXTRA_COLUMNS = {
    "classification": "TEXT NOT NULL DEFAULT ''",
    "classify_detail": "TEXT NOT NULL DEFAULT ''",
    "lane_status": "TEXT NOT NULL DEFAULT 'active'",
    "resolved_at": "TEXT",
    "resolved_by": "TEXT",
}
_TELEMETRY_EXTRA_COLUMNS = {
    "source_quarantine_id": "INTEGER",
}
_ALLOWED_TABLES = {
    "duty_ops",
    "apdu_inbox",
    "telemetry_ledger",
    "quarantine_lane",
    "link_counters",
    "type_catalog",
    "lane_audit",
}


def utc_stamp() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


class SqliteStore:
    def __init__(self, path: Path):
        self.path = Path(path)
        self._conn: sqlite3.Connection | None = None
        # RLock：事务上下文持锁期间，内部调用的各 store 方法可重入。
        self._lock = threading.RLock()

    def connect(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(self.path, check_same_thread=False, timeout=10.0)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute("PRAGMA busy_timeout = 5000")
        try:
            conn.execute("PRAGMA journal_mode = WAL")
            conn.execute("PRAGMA synchronous = NORMAL")
        except sqlite3.DatabaseError:
            # 个别受限文件系统不支持 WAL，退回默认回滚日志仍可正确运行。
            pass
        self._conn = conn

    def close(self) -> None:
        with self._lock:
            if self._conn is not None:
                self._conn.close()
                self._conn = None

    @property
    def conn(self) -> sqlite3.Connection:
        if self._conn is None:
            raise RuntimeError("文件库尚未连接")
        return self._conn

    def ensure_schema(self) -> None:
        with self._lock:
            self.conn.executescript(SCHEMA)
            self._migrate_columns()
            self.conn.commit()

    def _migrate_columns(self) -> None:
        def existing(table: str) -> set[str]:
            return {str(row["name"]) for row in self.conn.execute(f"PRAGMA table_info({table})").fetchall()}

        quar_cols = existing("quarantine_lane")
        for column, ddl in _QUARANTINE_EXTRA_COLUMNS.items():
            if column not in quar_cols:
                self.conn.execute(f"ALTER TABLE quarantine_lane ADD COLUMN {column} {ddl}")
        tel_cols = existing("telemetry_ledger")
        for column, ddl in _TELEMETRY_EXTRA_COLUMNS.items():
            if column not in tel_cols:
                self.conn.execute(f"ALTER TABLE telemetry_ledger ADD COLUMN {column} {ddl}")
        # 依赖新列的索引放在迁移之后创建，兼容旧库。
        self.conn.execute("CREATE INDEX IF NOT EXISTS idx_quar_class ON quarantine_lane(classification)")
        self.conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_tel_source ON telemetry_ledger(source_quarantine_id)"
        )

    def _count(self, table: str) -> int:
        if table not in _ALLOWED_TABLES:
            raise ValueError("未知表")
        with self._lock:
            row = self.conn.execute(f"SELECT COUNT(*) AS n FROM {table}").fetchone()
            return int(row["n"])

    def count_inbox(self) -> int:
        return self._count("apdu_inbox")

    def count_telemetry(self) -> int:
        return self._count("telemetry_ledger")

    def count_quarantine(self) -> int:
        return self._count("quarantine_lane")

    def seed_reference(self, duties: list[dict], type_rows: list[dict], peers: list[dict]) -> None:
        with self._lock:
            if self._count("type_catalog") == 0:
                self.conn.executemany(
                    """
                    INSERT INTO type_catalog (
                        type_id, mnemonic, title_zh, group_name, info_width, has_time, direction, formal
                    ) VALUES (
                        :type_id, :mnemonic, :title_zh, :group_name, :info_width, :has_time, :direction, :formal
                    )
                    """,
                    type_rows,
                )
            if self._count("duty_ops") == 0:
                for item in duties:
                    self.conn.execute(
                        """
                        INSERT INTO duty_ops (badge, display, pin_hash, shift_name, bay_scope)
                        VALUES (?, ?, ?, ?, ?)
                        """,
                        (
                            item["badge"],
                            item["display"],
                            seal_pin(item["badge"], item["pin"]),
                            item["shift_name"],
                            item["bay_scope"],
                        ),
                    )
            if self._count("link_counters") == 0:
                stamp = utc_stamp()
                for peer in peers:
                    self.save_link(
                        {
                            "common_addr": peer["common_addr"],
                            "peer_name": peer["peer_name"],
                            "expected_ns": 0,
                            "unacked": 0,
                            "last_nr": 0,
                            "phase": peer["phase"],
                            "k_max": peer["k_max"],
                            "w_max": peer["w_max"],
                            "u_startdt": 0,
                            "u_stopdt": 0,
                            "u_testfr": 0,
                            "s_frames": 0,
                            "i_frames": 0,
                            "holder_badge": "",
                            "last_seen": stamp,
                            "window_state": peer["phase"],
                        }
                    )
            self.conn.commit()

    def duty_by_badge(self, badge: str) -> dict | None:
        with self._lock:
            row = self.conn.execute("SELECT * FROM duty_ops WHERE badge = ?", (badge,)).fetchone()
            return dict(row) if row else None

    def list_types(self) -> list[dict]:
        with self._lock:
            return [dict(row) for row in self.conn.execute("SELECT * FROM type_catalog ORDER BY type_id")]

    def list_link_board(self) -> list[dict]:
        with self._lock:
            return [dict(row) for row in self.conn.execute("SELECT * FROM link_counters ORDER BY common_addr")]

    def list_inbox(self, limit: int = 40) -> list[dict]:
        with self._lock:
            rows = self.conn.execute(
                """
                SELECT id, batch_no, hex_body, note, received_at, frame_count, operator_badge
                FROM apdu_inbox ORDER BY id DESC LIMIT ?
                """,
                (limit,),
            ).fetchall()
            return [dict(row) for row in rows]

    def list_telemetry(self, limit: int = 200, bay: str = "") -> list[dict]:
        with self._lock:
            if bay:
                rows = self.conn.execute(
                    "SELECT * FROM telemetry_ledger WHERE bay_code = ? ORDER BY id DESC LIMIT ?",
                    (bay, limit),
                ).fetchall()
            else:
                rows = self.conn.execute(
                    "SELECT * FROM telemetry_ledger ORDER BY id DESC LIMIT ?",
                    (limit,),
                ).fetchall()
            return [dict(row) for row in rows]

    def list_quarantine(self, limit: int = 200) -> list[dict]:
        with self._lock:
            rows = self.conn.execute(
                "SELECT * FROM quarantine_lane ORDER BY id DESC LIMIT ?",
                (limit,),
            ).fetchall()
            return [dict(row) for row in rows]

    def get_quarantine(self, row_id: int) -> dict | None:
        with self._lock:
            row = self.conn.execute("SELECT * FROM quarantine_lane WHERE id = ?", (row_id,)).fetchone()
            return dict(row) if row else None

    def list_quarantine_ids(self, ids: list[int]) -> list[dict]:
        if not ids:
            return []
        placeholders = ",".join("?" for _ in ids)
        with self._lock:
            rows = self.conn.execute(
                f"SELECT * FROM quarantine_lane WHERE id IN ({placeholders})", list(ids)
            ).fetchall()
            return [dict(row) for row in rows]

    def delete_quarantine_ids(self, ids: list[int]) -> int:
        if not ids:
            return 0
        placeholders = ",".join("?" for _ in ids)
        with self._lock:
            cur = self.conn.execute(
                f"DELETE FROM quarantine_lane WHERE id IN ({placeholders})", list(ids)
            )
            return int(cur.rowcount)

    def delete_quarantine_by_batch_prefix(self, prefix: str) -> int:
        with self._lock:
            cur = self.conn.execute("DELETE FROM quarantine_lane WHERE batch_no LIKE ?", (f"{prefix}%",))
            return int(cur.rowcount)

    def delete_inbox_by_batch_prefix(self, prefix: str) -> int:
        with self._lock:
            cur = self.conn.execute("DELETE FROM apdu_inbox WHERE batch_no LIKE ?", (f"{prefix}%",))
            return int(cur.rowcount)

    def delete_telemetry_by_batch_prefix(self, prefix: str) -> int:
        with self._lock:
            cur = self.conn.execute("DELETE FROM telemetry_ledger WHERE batch_no LIKE ?", (f"{prefix}%",))
            return int(cur.rowcount)

    def telemetry_by_source_quarantine(self, quarantine_id: int) -> dict | None:
        with self._lock:
            row = self.conn.execute(
                "SELECT * FROM telemetry_ledger WHERE source_quarantine_id = ? LIMIT 1",
                (quarantine_id,),
            ).fetchone()
            return dict(row) if row else None

    def insert_lane_audit(self, action: str, badge: str, detail: dict, counts: dict) -> int:
        with self._lock:
            cur = self.conn.execute(
                """
                INSERT INTO lane_audit (action, badge, detail_json, mixed_count, cleared_count, restored_count, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    action,
                    badge or "",
                    json.dumps(detail or {}, ensure_ascii=False, sort_keys=True),
                    int(counts.get("mixed", 0)),
                    int(counts.get("cleared", 0)),
                    int(counts.get("restored", 0)),
                    utc_stamp(),
                ),
            )
            return int(cur.lastrowid)

    def list_lane_audit(self, limit: int = 50) -> list[dict]:
        with self._lock:
            rows = self.conn.execute(
                "SELECT * FROM lane_audit ORDER BY id DESC LIMIT ?", (limit,)
            ).fetchall()
            return [dict(row) for row in rows]

    def insert_inbox(self, batch_no: str, hex_body: str, note: str, frame_count: int, badge: str) -> int:
        with self._lock:
            cur = self.conn.execute(
                """
                INSERT INTO apdu_inbox (batch_no, hex_body, note, received_at, frame_count, operator_badge)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (batch_no, hex_body, note, utc_stamp(), frame_count, badge),
            )
            return int(cur.lastrowid)

    def insert_telemetry(self, row: dict) -> int:
        with self._lock:
            cur = self.conn.execute(
                """
                INSERT INTO telemetry_ledger (
                    inbox_id, batch_no, frame_index, type_id, type_name, cot, cot_name,
                    common_addr, ioa, value_text, quality, time_tag, ns, nr, bay_code, recorded_at,
                    source_quarantine_id
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    row["inbox_id"],
                    row["batch_no"],
                    row["frame_index"],
                    row["type_id"],
                    row["type_name"],
                    row["cot"],
                    row["cot_name"],
                    row["common_addr"],
                    row["ioa"],
                    row["value_text"],
                    row["quality"],
                    row["time_tag"],
                    row["ns"],
                    row["nr"],
                    row["bay_code"],
                    utc_stamp(),
                    row.get("source_quarantine_id"),
                ),
            )
            return int(cur.lastrowid)

    def insert_quarantine(self, row: dict) -> int:
        with self._lock:
            cur = self.conn.execute(
                """
                INSERT INTO quarantine_lane (
                    inbox_id, batch_no, frame_index, reason_code, reason_text, hex_slice,
                    type_id, common_addr, ioa, recorded_at, classification, classify_detail, lane_status
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    row["inbox_id"],
                    row["batch_no"],
                    row["frame_index"],
                    row["reason_code"],
                    row["reason_text"],
                    row["hex_slice"],
                    row.get("type_id"),
                    row.get("common_addr"),
                    row.get("ioa"),
                    utc_stamp(),
                    row.get("classification", ""),
                    row.get("classify_detail", ""),
                    row.get("lane_status", "active"),
                ),
            )
            return int(cur.lastrowid)

    def save_link(self, row: dict) -> None:
        with self._lock:
            self.conn.execute(
                """
                INSERT INTO link_counters (
                    common_addr, peer_name, expected_ns, unacked, last_nr, phase,
                    k_max, w_max, u_startdt, u_stopdt, u_testfr, s_frames, i_frames,
                    holder_badge, last_seen, window_state
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(common_addr) DO UPDATE SET
                    peer_name = excluded.peer_name,
                    expected_ns = excluded.expected_ns,
                    unacked = excluded.unacked,
                    last_nr = excluded.last_nr,
                    phase = excluded.phase,
                    k_max = excluded.k_max,
                    w_max = excluded.w_max,
                    u_startdt = excluded.u_startdt,
                    u_stopdt = excluded.u_stopdt,
                    u_testfr = excluded.u_testfr,
                    s_frames = excluded.s_frames,
                    i_frames = excluded.i_frames,
                    holder_badge = excluded.holder_badge,
                    last_seen = excluded.last_seen,
                    window_state = excluded.window_state
                """,
                (
                    row["common_addr"],
                    row["peer_name"],
                    row["expected_ns"],
                    row["unacked"],
                    row["last_nr"],
                    row["phase"],
                    row["k_max"],
                    row["w_max"],
                    row["u_startdt"],
                    row["u_stopdt"],
                    row["u_testfr"],
                    row["s_frames"],
                    row["i_frames"],
                    row["holder_badge"],
                    row["last_seen"],
                    row["window_state"],
                ),
            )

    @contextmanager
    def transaction(self):
        # 整段事务持有可重入写锁：并发的清廊/归位/入册在同一条连接上串行化，
        # “检查→裁决→写入”之间不会被另一路视图插入操作。
        self._lock.acquire()
        try:
            yield
            self.conn.commit()
        except Exception:
            self.conn.rollback()
            raise
        finally:
            self._lock.release()
