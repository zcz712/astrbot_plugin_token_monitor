"""存储层：SQLite（WAL）requests + events 两表。

零 astrbot 依赖（纯 sqlite3），便于独立单测。
写入路径为毫秒级同步操作，钩子里直接调用即可。
"""

from __future__ import annotations

import json
import sqlite3
import threading
from datetime import datetime, timedelta
from typing import Any

_SCHEMA = """
CREATE TABLE IF NOT EXISTS requests (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts TEXT NOT NULL,
    umo TEXT NOT NULL DEFAULT '',
    group_id TEXT DEFAULT '',
    user_id TEXT DEFAULT '',
    provider_id TEXT DEFAULT '',
    model TEXT DEFAULT '',
    in_cached INTEGER NOT NULL DEFAULT 0,
    in_other INTEGER NOT NULL DEFAULT 0,
    out INTEGER NOT NULL DEFAULT 0,
    history_msgs INTEGER,
    attribution TEXT,
    ctx_hash TEXT,
    request_id TEXT
);
CREATE INDEX IF NOT EXISTS idx_requests_ts ON requests(ts);
CREATE INDEX IF NOT EXISTS idx_requests_umo ON requests(umo);
CREATE TABLE IF NOT EXISTS events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts TEXT NOT NULL,
    umo TEXT NOT NULL DEFAULT '',
    type TEXT NOT NULL,
    detail TEXT DEFAULT ''
);
CREATE INDEX IF NOT EXISTS idx_events_ts ON events(ts);
"""


def _now() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


class Store:
    def __init__(self, db_path: str):
        self.db_path = db_path
        self._lock = threading.Lock()
        self._con = sqlite3.connect(db_path, check_same_thread=False)
        self._con.row_factory = sqlite3.Row
        with self._lock:
            self._con.executescript(_SCHEMA)
            self._con.execute("PRAGMA journal_mode=WAL")
            self._con.commit()

    def close(self):
        with self._lock:
            self._con.close()

    # ==================== 写入 ====================

    def save_request(self, rec: dict[str, Any]) -> None:
        with self._lock:
            self._con.execute(
                """INSERT INTO requests
                   (ts, umo, group_id, user_id, provider_id, model,
                    in_cached, in_other, out, history_msgs, attribution, ctx_hash, request_id)
                   VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    rec.get("ts") or _now(),
                    rec.get("umo", "") or "",
                    rec.get("group_id", "") or "",
                    rec.get("user_id", "") or "",
                    rec.get("provider_id", "") or "",
                    rec.get("model", "") or "",
                    int(rec.get("in_cached") or 0),
                    int(rec.get("in_other") or 0),
                    int(rec.get("out") or 0),
                    rec.get("history_msgs"),
                    json.dumps(rec["attribution"], ensure_ascii=False) if rec.get("attribution") else None,
                    rec.get("ctx_hash"),
                    rec.get("request_id"),
                ),
            )
            self._con.commit()

    def save_event(self, umo: str, etype: str, detail: str = "") -> None:
        with self._lock:
            self._con.execute(
                "INSERT INTO events (ts, umo, type, detail) VALUES (?,?,?,?)",
                (_now(), umo or "", etype, detail),
            )
            self._con.commit()

    def cleanup(self, retain_days: int) -> int:
        """删除超过保留期的数据，返回删除行数。"""
        cutoff = (datetime.now() - timedelta(days=retain_days)).strftime("%Y-%m-%d %H:%M:%S")
        with self._lock:
            cur = self._con.execute("DELETE FROM requests WHERE ts < ?", (cutoff,))
            n1 = cur.rowcount
            cur = self._con.execute("DELETE FROM events WHERE ts < ?", (cutoff,))
            n2 = cur.rowcount
            self._con.commit()
        return n1 + n2

    # ==================== 查询 ====================

    @staticmethod
    def _range(days: int | None = None, date: str | None = None, end_date: str | None = None) -> tuple[str, str]:
        """返回 [start, end] 的 ts 字符串区间（闭区间用前缀匹配实现）。"""
        if date:
            return f"{date} 00:00:00", f"{date} 23:59:59"
        end = datetime.now()
        start = end - timedelta(days=days - 1)
        s = start.strftime("%Y-%m-%d 00:00:00")
        e = (end_date or end.strftime("%Y-%m-%d")) + " 23:59:59"
        return s, e

    def summary(self, days: int | None = None, date: str | None = None, umo_like: str | None = None) -> dict[str, Any]:
        start, end = self._range(days, date)
        sql = "SELECT COUNT(*) n, SUM(in_cached) c, SUM(in_other) o, SUM(out) ot FROM requests WHERE ts BETWEEN ? AND ?"
        args: list[Any] = [start, end]
        if umo_like:
            sql += " AND (umo = ? OR umo LIKE ?)"
            args += [umo_like, f"%{umo_like}"]
        r = self._con.execute(sql, args).fetchone()
        n, c, o, ot = r["n"] or 0, r["c"] or 0, r["o"] or 0, r["ot"] or 0
        total_in = c + o
        return {
            "requests": n,
            "in_cached": c,
            "in_other": o,
            "in_total": total_in,
            "out": ot,
            "hit_rate": (c / total_in) if total_in else None,
            "avg_in": (total_in / n) if n else 0,
        }

    def top_umo(self, days: int | None = None, date: str | None = None, limit: int = 5) -> list[dict[str, Any]]:
        start, end = self._range(days, date)
        rows = self._con.execute(
            """SELECT umo, COUNT(*) n, SUM(in_cached+in_other) tin, SUM(out) tout
               FROM requests WHERE ts BETWEEN ? AND ?
               GROUP BY umo ORDER BY tin DESC LIMIT ?""",
            (start, end, limit),
        ).fetchall()
        return [dict(r) for r in rows]

    def daily_trend(self, days: int = 7) -> list[dict[str, Any]]:
        start, end = self._range(days)
        rows = self._con.execute(
            """SELECT substr(ts,1,10) d, COUNT(*) n, SUM(in_cached) c, SUM(in_other) o, SUM(out) ot
               FROM requests WHERE ts BETWEEN ? AND ?
               GROUP BY d ORDER BY d""",
            (start, end),
        ).fetchall()
        return [dict(r) for r in rows]

    def recent_events(self, days: int = 7, limit: int = 20) -> list[dict[str, Any]]:
        start, end = self._range(days)
        rows = self._con.execute(
            "SELECT ts, umo, type, detail FROM events WHERE ts BETWEEN ? AND ? ORDER BY id DESC LIMIT ?",
            (start, end, limit),
        ).fetchall()
        return [dict(r) for r in rows]

    def by_model(self, days: int = 7) -> list[dict[str, Any]]:
        start, end = self._range(days)
        rows = self._con.execute(
            """SELECT model, COUNT(*) n, SUM(in_cached+in_other) tin, SUM(out) tot
               FROM requests WHERE ts BETWEEN ? AND ?
               GROUP BY model ORDER BY tin DESC""",
            (start, end),
        ).fetchall()
        return [dict(r) for r in rows]

    def event_counts(self, days: int = 7) -> dict[str, int]:
        start, end = self._range(days)
        rows = self._con.execute(
            "SELECT type, COUNT(*) n FROM events WHERE ts BETWEEN ? AND ? GROUP BY type",
            (start, end),
        ).fetchall()
        return {r["type"]: r["n"] for r in rows}

    def records(self, days: int = 1, limit: int = 100, umo_like: str | None = None) -> list[dict[str, Any]]:
        start, end = self._range(days)
        sql = """SELECT ts, umo, group_id, user_id, provider_id, model,
                        in_cached, in_other, out, history_msgs
                 FROM requests WHERE ts BETWEEN ? AND ?"""
        args: list[Any] = [start, end]
        if umo_like:
            sql += " AND (umo = ? OR umo LIKE ?)"
            args += [umo_like, f"%{umo_like}%"]
        sql += " ORDER BY id DESC LIMIT ?"
        args.append(limit)
        rows = self._con.execute(sql, args).fetchall()
        return [dict(r) for r in rows]

    def stats(self) -> dict[str, Any]:
        import os
        n_req = self._con.execute("SELECT COUNT(*) c FROM requests").fetchone()["c"]
        n_ev = self._con.execute("SELECT COUNT(*) c FROM events").fetchone()["c"]
        size = 0
        try:
            size = os.path.getsize(self.db_path)
        except OSError:
            pass
        return {"requests": n_req, "events": n_ev, "db_bytes": size}

    def attribution_avg(self, days: int = 7) -> dict[str, float] | None:
        start, end = self._range(days)
        rows = self._con.execute(
            "SELECT attribution FROM requests WHERE ts BETWEEN ? AND ? AND attribution IS NOT NULL",
            (start, end),
        ).fetchall()
        if not rows:
            return None
        keys = ("system", "tools", "history", "user", "extra", "total")
        sums = dict.fromkeys(keys, 0)
        n = 0
        for r in rows:
            try:
                d = json.loads(r["attribution"])
                for k in keys:
                    sums[k] += d.get(k, 0) or 0
                n += 1
            except Exception:
                continue
        if not n:
            return None
        return {k: v / n for k, v in sums.items()}
