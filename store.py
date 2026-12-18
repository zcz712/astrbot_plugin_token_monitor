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
    _PC_DDL = """
    CREATE TABLE IF NOT EXISTS provider_calls (
        core_id INTEGER PRIMARY KEY,
        ts_local TEXT NOT NULL,
        provider_id TEXT DEFAULT '',
        model TEXT DEFAULT '',
        umo TEXT DEFAULT '',
        plugin_id TEXT DEFAULT '',
        status TEXT DEFAULT 'completed',
        in_cached INT NOT NULL DEFAULT 0,
        in_other INT NOT NULL DEFAULT 0,
        out INT NOT NULL DEFAULT 0,
        duration REAL,
        scope TEXT NOT NULL DEFAULT 'background'
    );
    CREATE INDEX IF NOT EXISTS idx_pc_ts ON provider_calls(ts_local);
    """

    def __init__(self, db_path: str):
        self.db_path = db_path
        self._lock = threading.Lock()
        self._con = sqlite3.connect(db_path, check_same_thread=False)
        self._con.row_factory = sqlite3.Row
        with self._lock:
            self._con.executescript(_SCHEMA)
            self._con.executescript(self._PC_DDL)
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
    def _range(days: int | None = None, date: str | None = None, end_date: str | None = None,
               shift: int = 0) -> tuple[str, str]:
        """返回 [start, end] 的 ts 字符串区间（闭区间用前缀匹配实现）。

        shift=窗口整体前移天数（0=截至今天；1=截至昨天），用于"上一同等范围"环比。
        """
        if date:
            if shift:
                d0 = datetime.strptime(date, "%Y-%m-%d") - timedelta(days=shift)
                date = d0.strftime("%Y-%m-%d")
            return f"{date} 00:00:00", f"{date} 23:59:59"
        end = datetime.now() - timedelta(days=shift)
        start = end - timedelta(days=days - 1)
        s = start.strftime("%Y-%m-%d 00:00:00")
        e = (end_date or end.strftime("%Y-%m-%d")) + " 23:59:59"
        return s, e

    def summary(self, days: int | None = None, date: str | None = None, umo_like: str | None = None,
                shift: int = 0) -> dict[str, Any]:
        start, end = self._range(days, date, shift=shift)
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

    def top_umo(self, days: int | None = None, date: str | None = None, limit: int = 5,
                shift: int = 0) -> list[dict[str, Any]]:
        start, end = self._range(days, date, shift=shift)
        rows = self._con.execute(
            """SELECT umo, COUNT(*) n, SUM(in_cached+in_other) tin, SUM(out) tout
               FROM requests WHERE ts BETWEEN ? AND ?
               GROUP BY umo ORDER BY tin DESC LIMIT ?""",
            (start, end, limit),
        ).fetchall()
        return [dict(r) for r in rows]

    def daily_trend(self, days: int = 7, shift: int = 0, hourly: bool = False) -> list[dict[str, Any]]:
        """按时段趋势；days=1 时可 hourly=True 切小时粒度（d 形如 "2026-12-18 14"）。"""
        start, end = self._range(days, shift=shift)
        key = "substr(ts,1,13)" if hourly else "substr(ts,1,10)"
        rows = self._con.execute(
            f"""SELECT {key} d, COUNT(*) n, SUM(in_cached) c, SUM(in_other) o, SUM(out) ot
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

    def attribution_avg(self, days: int = 7, shift: int = 0) -> dict[str, float] | None:
        start, end = self._range(days, shift=shift)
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

    # ==================== 全口径（provider 层镜像） ====================

    _PC_SCHEMA = """
    CREATE TABLE IF NOT EXISTS provider_calls (
        core_id INTEGER PRIMARY KEY,
        ts_local TEXT NOT NULL,
        provider_id TEXT DEFAULT '',
        model TEXT DEFAULT '',
        umo TEXT DEFAULT '',
        plugin_id TEXT DEFAULT '',
        status TEXT DEFAULT 'completed',
        in_cached INT NOT NULL DEFAULT 0,
        in_other INT NOT NULL DEFAULT 0,
        out INT NOT NULL DEFAULT 0,
        duration REAL,
        scope TEXT NOT NULL DEFAULT 'background'
    );
    CREATE INDEX IF NOT EXISTS idx_pc_ts ON provider_calls(ts_local);
    """

    def ensure_provider_calls(self):
        with self._lock:
            self._con.executescript(self._PC_SCHEMA)
            self._con.commit()

    def pc_max_core_id(self) -> int:
        return self._con.execute("SELECT COALESCE(MAX(core_id), 0) FROM provider_calls").fetchone()[0]

    def save_provider_calls(self, rows: list[tuple]) -> int:
        if not rows:
            return 0
        with self._lock:
            before = self._con.total_changes
            self._con.executemany(
                """INSERT OR IGNORE INTO provider_calls
                   (core_id, ts_local, provider_id, model, umo, plugin_id, status,
                    in_cached, in_other, out, duration, scope)
                   VALUES (?,?,?,?,?,?,?,?,?,?,?,?)""",
                rows,
            )
            self._con.commit()
        return self._con.total_changes - before

    def chat_pairs_for_match(self) -> dict[str, list[tuple]]:
        """umo -> [(ts, in_cached, in_other, out)]（供 scope 匹配）。"""
        idx: dict[str, list[tuple]] = {}
        for r in self._con.execute("SELECT ts, umo, in_cached, in_other, out FROM requests"):
            idx.setdefault(r["umo"] or "", []).append(
                (r["ts"], r["in_cached"] or 0, r["in_other"] or 0, r["out"] or 0))
        return idx

    def pc_summary(self, days: int = 7, date: str | None = None, shift: int = 0) -> dict[str, dict]:
        start, end = self._range(days, date, shift=shift)
        res: dict[str, dict] = {}
        for scope in ("all", "chat", "background"):
            if scope == "all":
                w = " WHERE ts_local BETWEEN ? AND ?"
                args = (start, end)
            else:
                w = " WHERE scope=? AND ts_local BETWEEN ? AND ?"
                args = (scope, start, end)
            r = self._con.execute(
                "SELECT COUNT(*) n, COALESCE(SUM(in_cached),0) c, COALESCE(SUM(in_other),0) o,"
                " COALESCE(SUM(out),0) ot, COALESCE(SUM(CASE WHEN status='error' THEN 1 ELSE 0 END),0) err"
                f" FROM provider_calls{w}", args).fetchone()
            res[scope] = {
                "n": r["n"], "in_cached": r["c"], "in_other": r["o"], "out": r["ot"],
                "err": r["err"], "tok": (r["c"] or 0) + (r["o"] or 0) + (r["ot"] or 0),
            }
        all_tok = res["all"]["tok"]
        res["bg_share"] = (res["background"]["tok"] / all_tok) if all_tok else None
        return res

    def pc_daily(self, days: int = 7, shift: int = 0, hourly: bool = False) -> list[dict[str, Any]]:
        """全口径按时段趋势；days=1 时可 hourly=True 切小时粒度（d 形如 "2026-12-18 14"）。"""
        start, end = self._range(days, shift=shift)
        key = "substr(ts_local,1,13)" if hourly else "substr(ts_local,1,10)"
        byday: dict[str, dict[str, Any]] = {}
        for r in self._con.execute(
            f"""SELECT {key} d, scope, COUNT(*) n,
               COALESCE(SUM(in_cached),0) c, COALESCE(SUM(in_other),0) o, COALESCE(SUM(out),0) ot,
               COALESCE(SUM(CASE WHEN status='error' THEN 1 ELSE 0 END),0) err
               FROM provider_calls WHERE ts_local BETWEEN ? AND ? GROUP BY d, scope ORDER BY d""",
            (start, end)):
            d = byday.setdefault(r["d"], {"d": r["d"], "chat_n": 0, "bg_n": 0, "chat_tok": 0, "bg_tok": 0, "err": 0, "req": 0})
            tok = (r["c"] or 0) + (r["o"] or 0)
            if r["scope"] == "chat":
                d["chat_n"] += r["n"]; d["chat_tok"] += tok; d["out"] = d.get("out", 0) + (r["ot"] or 0); d["req"] += r["n"]
            else:
                d["bg_n"] += r["n"]; d["bg_tok"] += tok
            d["err"] += r["err"]
        return sorted(byday.values(), key=lambda x: x["d"])

    def pc_bg_by_plugin(self, days: int = 7, limit: int = 10, shift: int = 0) -> list[dict[str, Any]]:
        start, end = self._range(days, shift=shift)
        rows = self._con.execute(
            """SELECT COALESCE(NULLIF(plugin_id,''),'(无归属)') p, COUNT(*) n,
               COALESCE(SUM(in_cached+in_other+out),0) tok
               FROM provider_calls WHERE ts_local BETWEEN ? AND ? AND scope='background'
               GROUP BY p ORDER BY tok DESC LIMIT ?""", (start, end, limit)).fetchall()
        return [dict(r) for r in rows]

    def pc_records(self, days: int = 1, limit: int = 100, shift: int = 0) -> list[dict[str, Any]]:
        start, end = self._range(days, shift=shift)
        rows = self._con.execute(
            """SELECT ts_local, umo, plugin_id, model, status, scope, in_cached, in_other, out, duration
               FROM provider_calls WHERE ts_local BETWEEN ? AND ? ORDER BY core_id DESC LIMIT ?""",
            (start, end, limit)).fetchall()
        return [dict(r) for r in rows]

    def pc_err_count(self, days: int = 7) -> int:
        start, end = self._range(days)
        return self._con.execute(
            "SELECT COUNT(*) FROM provider_calls WHERE ts_local BETWEEN ? AND ? AND status='error'",
            (start, end)).fetchone()[0]

    def sync_provider_calls(self, core_db_path: str) -> dict[str, int]:
        """增量同步核心 chat_request_stats → provider_calls（幂等，core_id 为游标与主键）。

        scope 判定（尽力而为）：status=error → background；
        completed 与 requests 表 (umo 相同 + token 三元组相等 + |Δt|≤180s) 匹配 → chat；
        未匹配 → background。
        """
        core = sqlite3.connect(f"file:{core_db_path}?mode=ro", uri=True, timeout=15)
        core.row_factory = sqlite3.Row
        try:
            cursor = self._con.execute("SELECT COALESCE(MAX(core_id), 0) FROM provider_calls").fetchone()[0]
            rows = core.execute(
                """SELECT id, created_at, provider_id, provider_model, umo, plugin_id, status,
                   token_input_cached, token_input_other, token_output, duration
                   FROM chat_request_stats WHERE id > ? ORDER BY id""", (cursor,)).fetchall()
            self._backfill_plugin_id(core)
            if not rows:
                return {"imported": 0, "chat": 0, "background": 0}

            chat_idx: dict[str, list[tuple]] = {}
            for r in self._con.execute("SELECT ts, umo, in_cached, in_other, out FROM requests"):
                chat_idx.setdefault(r["umo"] or "", []).append(
                    (r["ts"], r["in_cached"] or 0, r["in_other"] or 0, r["out"] or 0))

            def to_local(s: str) -> str:
                s = s.strip()
                try:
                    if "." in s:
                        dt = datetime.strptime(s, "%Y-%m-%d %H:%M:%S.%f")
                    else:
                        dt = datetime.strptime(s, "%Y-%m-%d %H:%M:%S")
                except ValueError:
                    return s
                return (dt + timedelta(hours=8)).strftime("%Y-%m-%d %H:%M:%S")

            ins: list[tuple] = []
            n_chat = n_bg = 0
            for r in rows:
                ts_l = to_local(r["created_at"])
                status = (r["status"] or "completed").strip().lower()
                ic = r["token_input_cached"] or 0
                io = r["token_input_other"] or 0
                ot = r["token_output"] or 0
                scope = "background"
                if status == "completed":
                    cands = chat_idx.get(r["umo"] or "", [])
                    for (ts2, c2, o2, t2) in cands:
                        if (c2, o2, t2) != (ic, io, ot):
                            continue
                        try:
                            d1 = datetime.strptime(ts2, "%Y-%m-%d %H:%M:%S")
                            d2 = datetime.strptime(ts_l, "%Y-%m-%d %H:%M:%S")
                        except ValueError:
                            continue
                        if abs((d1 - d2).total_seconds()) <= 180:
                            scope = "chat"
                            break
                ins.append((r["id"], ts_l, r["provider_id"] or "", r["provider_model"] or "",
                            r["umo"] or "", r["plugin_id"] or "", status, ic, io, ot, r["duration"], scope))
            with self._lock:
                self._con.executemany(
                    """INSERT OR IGNORE INTO provider_calls
                       (core_id, ts_local, provider_id, model, umo, plugin_id, status,
                        in_cached, in_other, out, duration, scope) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)""",
                    ins)
                self._con.commit()
            n_chat = sum(1 for x in ins if x[11] == "chat")
            return {"imported": len(ins), "chat": n_chat, "background": len(ins) - n_chat}
        finally:
            core.close()

    def _backfill_plugin_id(self, core) -> int:
        """回填历史镜像行的 plugin_id（幂等，随每次增量同步收敛）。

        2026-12-18 修复：此前 INSERT 元组在 plugin_id 位置硬编码 ""，导致全部
        provider_calls 行归属为空（后台排行只剩"(无归属)"）。本方法只处理仍为空的行，
        按核心库主键分批查询后回填；核心库本身 plugin_id 为空的行（约数百条）保持为空，
        收敛后每次同步只剩一次小规模主键 IN 查询。
        """
        empties = [r[0] for r in self._con.execute(
            "SELECT core_id FROM provider_calls WHERE plugin_id=''")]
        if not empties:
            return 0
        fixed = 0
        step = 500
        for i in range(0, len(empties), step):
            chunk = empties[i : i + step]
            ph = ",".join("?" * len(chunk))
            rows = core.execute(
                f"SELECT id, plugin_id FROM chat_request_stats"
                f" WHERE id IN ({ph}) AND IFNULL(plugin_id,'') != ''", chunk).fetchall()
            if not rows:
                continue
            with self._lock:
                self._con.executemany(
                    "UPDATE provider_calls SET plugin_id=? WHERE core_id=? AND plugin_id=''",
                    [(r[1], r[0]) for r in rows])
                self._con.commit()
            fixed += len(rows)
        return fixed
