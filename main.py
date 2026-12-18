"""astrbot_plugin_token_monitor

以 token 为唯一计量口径的轻量用量监控插件。
M1：请求级采集（缓存命中/直连/输出 + 注入归因）+ SQLite 存储 + /token 命令查询。
M2（规划中）：Web 面板；M3（规划中）：日报 + 预算 + 上下文规模告警。

token 估算口径与 astrbot_plugin_cost_control 一致（见 estimator.py），
保证新旧数据可比。
"""

from __future__ import annotations

import base64
import copy
import inspect
import json
import re
import time
import urllib.parse
import uuid
import zlib
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from astrbot.api import logger
from astrbot.api.event import AstrMessageEvent, filter
from astrbot.api.provider import ProviderRequest
from astrbot.api.star import Context, Star
from astrbot.core.utils.astrbot_path import get_astrbot_plugin_data_path

from .estimator import ESTIMATION_NOTE, estimate_tokens, str_tokens, tool_tokens
from .scheduler import DEFAULT_TARGETS, Scheduler
from .store import Store

PLUGIN_NAME = "astrbot_plugin_token_monitor"

CONFIG_DEFAULTS = {
    "enabled": True,
    "retain_days": 90,
    # 事件判定：历史条数骤降（较上一轮下降比例超阈值且绝对降幅达标）
    "history_drop_ratio": 0.5,
    "history_drop_min_msgs": 20,
    # M3 日报
    "enable_daily_report": True,
    "daily_report_time": "09:00",
    "daily_report_targets": list(DEFAULT_TARGETS),
    # M3 token 预算（0 = 关闭；动作 notify=仅提醒放行 / stop=拦截本次请求）
    "budget_global_daily": 0,
    "budget_per_session_daily": 0,
    "budget_action": "notify",
    "budget_cooldown_seconds": 3600,
    # M3 上下文规模告警（0 = 关闭）
    "ctx_alert_enabled": True,
    "ctx_alert_threshold": 50000,
    "ctx_alert_cooldown_seconds": 3600,
}

TOP_LIMIT = 5


def _num(v: Any) -> int | None:
    try:
        if v is None:
            return None
        return int(v)
    except (TypeError, ValueError):
        return None


def _dig_dict(obj: Any, *keys: str) -> Any:
    """沿 attr/dict 混合结构取嵌套值。"""
    cur = obj
    for k in keys:
        if cur is None:
            return None
        if isinstance(cur, dict):
            cur = cur.get(k)
        else:
            cur = getattr(cur, k, None)
    return cur


def extract_usage(resp: Any) -> tuple[int, int, int]:
    """从 LLMResponse 解析 (in_cached, in_other, out)。

    优先 AstrBot 的 TokenUsage（resp.usage），缺失时回退 raw_completion
    的 OpenAI / DeepSeek / Anthropic / Gemini 风格字段。
    """
    usage = getattr(resp, "usage", None)
    raw = getattr(resp, "raw_completion", None)

    in_other = _num(getattr(usage, "input_other", None)) or 0
    in_cached = _num(getattr(usage, "input_cached", None)) or 0
    out = _num(getattr(usage, "output", None)) or 0

    raw_usage = _dig_dict(raw, "usage")
    if in_cached == 0:
        for path in (
            ("prompt_tokens_details", "cached_tokens"),
            ("input_tokens_details", "cached_tokens"),
        ):
            v = _num(_dig_dict(raw_usage, *path))
            if v:
                in_cached = v
                break
        if in_cached == 0:
            v = _num(_dig_dict(raw_usage, "prompt_cache_hit_tokens"))  # DeepSeek
            if v:
                in_cached = v
        if in_cached == 0:
            v = _num(_dig_dict(raw_usage, "cache_read_input_tokens"))  # Anthropic
            if v:
                in_cached = v
        if in_cached == 0:
            v = _num(_dig_dict(raw_usage, "usage_metadata", "cached_content_token_count"))  # Gemini
            if v:
                in_cached = v

    if in_other == 0:
        prompt = _num(_dig_dict(raw_usage, "prompt_tokens")) or 0
        if prompt > 0:
            in_other = max(0, prompt - in_cached)
    if out == 0:
        out = _num(_dig_dict(raw_usage, "completion_tokens")) or 0

    return in_cached, in_other, out


def fmt_wan(n: int | float) -> str:
    n = int(n)
    if n >= 100_000_000:
        return f"{n / 100_000_000:.2f}亿"
    if n >= 10_000:
        return f"{n / 10_000:.1f}万"
    return str(n)


def fmt_wan(n: int | float) -> str:
    n = int(n)
    if n >= 100_000_000:
        return f"{n / 100_000_000:.2f}亿"
    if n >= 10_000:
        return f"{n / 10_000:.1f}万"
    return str(n)


def _norm_rng(rng: str) -> tuple[int, int]:
    """把范围键归一化为 (days, shift)。

    支持：today(今日)/yesterday(昨日)/7d、30d（或纯数字 N=最近 N 天）。
    """
    r = str(rng).strip().lower()
    if r == "today":
        return 1, 0
    if r == "yesterday":
        return 1, 1
    m = re.match(r"^(\d+)d$", r)
    if m:
        return max(1, min(90, int(m.group(1)))), 0
    if r.isdigit():
        return max(1, min(90, int(r))), 0
    return 7, 0


def _range_labels(rng: str, days: int, shift: int) -> tuple[str, str]:
    """返回 (当前范围文案, 上一同等范围文案)。"""
    r = str(rng).strip().lower()
    if r == "today":
        return "今日", "昨日"
    if r == "yesterday":
        return "昨日", "前日"
    return f"近 {days} 天", f"前 {days} 天"


def fmt_summary(title: str, s: dict[str, Any], top: list[dict[str, Any]] | None = None) -> str:
    lines = [f"📊 {title}"]
    if not s.get("requests"):
        lines.append("暂无数据")
        return "\n".join(lines)
    hit = s.get("hit_rate")
    hit_str = f"{hit * 100:.0f}%" if hit is not None else "—"
    lines.append(
        f"请求 {s['requests']} 次 | 输入 {fmt(s['in_total'])}"
        f"（缓存 {fmt(s['in_cached'])} {hit_str} + 直连 {fmt(s['in_other'])}）"
        f" | 输出 {fmt(s['out'])}"
    )
    lines.append(f"平均每请求输入 {fmt(s['avg_in'])}")
    if top:
        lines.append("Top 会话：")
        for i, r in enumerate(top, 1):
            lines.append(f"{i}. {r['umo']} — {fmt(r['tin'])} ({r['n']}次)")
    return "\n".join(lines)


def _full_line(full: dict[str, Any]) -> str:
    """全口径行（附加到汇总文本末尾）。"""
    a = full.get("all") or {}
    if not a.get("tok"):
        return ""
    bg = full.get("background") or {}
    chat = full.get("chat") or {}
    share = f"{bg['tok']/a['tok']*100:.0f}%" if a["tok"] else "—"
    return f"\n🌐 全口径 {fmt(a['tok'])} = 对话 {fmt(chat['tok'])} + 后台 {fmt(bg['tok'])}（{share}）"


class TokenMonitorPlugin(Star):
    def __init__(self, context: Context, config: Any = None):
        super().__init__(context)
        self.context = context
        self.cfg = dict(CONFIG_DEFAULTS)
        self.store: Store | None = None
        self.scheduler = Scheduler(self)
        self._snapshots: dict[int, dict[str, Any]] = {}
        self._last_sig: dict[str, tuple[int | None, str | None]] = {}
        self._last_pc_sync: float = 0.0

    # ==================== 配置 ====================

    def _data_dir(self) -> Path:
        return Path(get_astrbot_plugin_data_path()) / PLUGIN_NAME

    def _load_own_config(self) -> None:
        try:
            path = self._data_dir() / "config.json"
            if path.exists():
                # utf-8-sig：兼容带/不带 BOM 的文件（手工编辑工具常写入 BOM）
                with open(path, encoding="utf-8-sig") as f:
                    user = json.load(f)
                if isinstance(user, dict):
                    self.cfg.update({k: v for k, v in user.items() if k in CONFIG_DEFAULTS})
        except Exception as e:
            logger.warning(f"[token_monitor] 读取自有配置失败，使用默认值: {e}")

    def _save_own_config(self) -> None:
        try:
            path = self._data_dir() / "config.json"
            path.parent.mkdir(parents=True, exist_ok=True)
            with open(path, "w", encoding="utf-8") as f:
                json.dump(self.cfg, f, ensure_ascii=False, indent=2)
        except Exception as e:
            logger.warning(f"[token_monitor] 配置保存失败: {e}")

    def _enabled(self, event: AstrMessageEvent) -> bool:
        return bool(self.cfg.get("enabled", True))

    # ==================== 生命周期 ====================

    async def initialize(self):
        self._load_own_config()
        try:
            db_path = self._data_dir() / "token_monitor.db"
            db_path.parent.mkdir(parents=True, exist_ok=True)
            self.store = Store(str(db_path))
            n = self.store.cleanup(int(self.cfg.get("retain_days", 90)))
            if n:
                logger.info(f"[token_monitor] 已清理 {n} 条过期记录")
        except Exception as e:
            logger.warning(f"[token_monitor] 存储初始化失败: {e}")
        self._save_own_config()
        try:
            self.register_routes()
        except Exception as e:
            logger.warning(f"[token_monitor] Web API 注册失败: {e}")
        await self.scheduler.register_cron()
        self._run_pc_sync("startup")

    def _core_db_path(self) -> str:
        from astrbot.core.utils.astrbot_path import get_astrbot_data_path
        return str(Path(get_astrbot_data_path()) / "data_v4.db")

    def _run_pc_sync(self, reason: str = "lazy") -> None:
        """增量同步核心 chat_request_stats → provider_calls（全口径镜像）。"""
        if not self.store:
            return
        try:
            r = self.store.sync_provider_calls(self._core_db_path())
            if r["imported"]:
                logger.info(f"[token_monitor] 全口径同步({reason}): 导入 {r['imported']} 条（chat {r['chat']} / bg {r['background']}）")
        except Exception as e:
            logger.warning(f"[token_monitor] 全口径同步失败({reason}): {e}")

    def _maybe_pc_sync(self) -> None:
        now = time.time()
        if now - self._last_pc_sync < 60:
            return
        self._last_pc_sync = now
        self._run_pc_sync("lazy")

    # ==================== Web API（M2 面板数据源） ====================

    @staticmethod
    def _ok(data: Any) -> dict[str, Any]:
        return {"status": "ok", "data": data}

    @staticmethod
    def _err(msg: str) -> dict[str, Any]:
        return {"status": "error", "message": msg}

    def register_routes(self) -> None:
        """注册面板数据接口（路由带插件名前缀；参数走路径，POST 用 URL 编码 JSON 载荷）。"""
        prefix = f"/{PLUGIN_NAME}"
        routes = [
            (f"{prefix}/overview", self.api_overview, ["GET"], "总览（今日/昨日/近7天，兼容）"),
            (f"{prefix}/overview/<rng>", self.api_overview_rng, ["GET"], "总览（范围环比：today/yesterday/7d/30d）"),
            (f"{prefix}/trend/<rng>", self.api_trend, ["GET"], "按天趋势（范围）"),
            (f"{prefix}/top/<days>/<limit>", self.api_top, ["GET"], "会话排行"),
            (f"{prefix}/top/<days>/<limit>/<shift>", self.api_top, ["GET"], "会话排行（shift 前移天数，随范围联动）"),
            (f"{prefix}/records/<days>/<limit>", self.api_records, ["GET"], "明细记录"),
            (f"{prefix}/records/<days>/<limit>/<path:umo_filter>", self.api_records, ["GET"], "明细记录（按会话过滤）"),
            (f"{prefix}/events/<days>", self.api_events, ["GET"], "事件流"),
            (f"{prefix}/attribution/<days>", self.api_attribution, ["GET"], "归因均值"),
            (f"{prefix}/attribution/<days>/<shift>", self.api_attribution, ["GET"], "归因均值（shift 前移天数，随范围联动）"),
            (f"{prefix}/settings", self.api_settings, ["GET"], "查询设置与状态"),
            (f"{prefix}/settings/save/<path:payload>", self.api_settings_save, ["POST"], "保存设置（URL 编码 JSON）"),
            (f"{prefix}/actions/cleanup", self.api_action_cleanup, ["POST"], "立即清理过期数据"),
            (f"{prefix}/actions/report", self.api_action_report, ["POST"], "立即推送日报"),
            (f"{prefix}/export/<days>", self.api_export, ["GET"], "导出近 N 天紧凑 JSON 摘要"),
            (f"{prefix}/overview_full/<rng>", self.api_overview_full, ["GET"], "全口径总览（范围环比）"),
            (f"{prefix}/bg/<rng>/<limit>", self.api_bg, ["GET"], "后台归属排行"),
            (f"{prefix}/records_full/<days>/<limit>", self.api_records_full, ["GET"], "全口径明细"),
            (f"{prefix}/records_full/<days>/<limit>/<shift>", self.api_records_full, ["GET"], "全口径明细（shift 前移天数，随范围联动）"),
        ]
        for route, handler, methods, desc in routes:
            self.context.register_web_api(route, handler, methods, desc)

    async def api_overview(self, **kwargs: Any) -> dict[str, Any]:
        try:
            today = datetime.now().strftime("%Y-%m-%d")
            yesterday = (datetime.now() - timedelta(days=1)).strftime("%Y-%m-%d")
            return self._ok({
                "today": self.store.summary(date=today),
                "yesterday": self.store.summary(date=yesterday),
                "week": self.store.summary(days=7),
            })
        except Exception as e:
            return self._err(str(e))

    async def api_overview_rng(self, rng: str = "7d", **kwargs: Any) -> dict[str, Any]:
        """GET /overview/<rng>：总览（当前窗口 + 上一同等范围，环比用）。"""
        try:
            days, shift = _norm_rng(rng)
            label, plabel = _range_labels(rng, days, shift)
            cur = self.store.summary(days=days, shift=shift)
            prev = self.store.summary(days=days, shift=shift + days)
            return self._ok({"range": rng, "label": label, "plabel": plabel, "cur": cur, "prev": prev})
        except Exception as e:
            return self._err(str(e))

    async def api_trend(self, rng: str = "7d", **kwargs: Any) -> dict[str, Any]:
        try:
            days, shift = _norm_rng(rng)
            # 今日/昨日切小时粒度（面板柱状图 24~48 根）
            hourly = days == 1
            return self._ok({"days": days, "shift": shift, "hourly": hourly,
                             "trend": self.store.daily_trend(days, shift=shift, hourly=hourly)})
        except Exception as e:
            return self._err(str(e))

    async def api_top(self, days: str = "7", limit: str = "10", shift: str = "0", **kwargs: Any) -> dict[str, Any]:
        try:
            return self._ok({
                "days": max(1, min(90, int(days))),
                "top": self.store.top_umo(max(1, min(90, int(days))), limit=max(1, min(50, int(limit))),
                                          shift=max(0, min(89, int(shift)))),
            })
        except Exception as e:
            return self._err(str(e))

    async def api_records(self, days: str = "1", limit: str = "100", umo_filter: str = "", **kwargs: Any) -> dict[str, Any]:
        try:
            umo = umo_filter or (kwargs.get("umo_filter") or "")
            if "%" in umo:  # 防御：路径中的 percent 编码未被宿主解码时补一次解码
                umo = urllib.parse.unquote(umo)
            return self._ok({
                "records": self.store.records(
                    max(1, min(30, int(days))), max(1, min(500, int(limit))), umo_like=umo or None,
                ),
            })
        except Exception as e:
            return self._err(str(e))

    def _all_settings(self) -> dict[str, Any]:
        return {
            "enabled": bool(self.cfg.get("enabled", True)),
            "retain_days": int(self.cfg.get("retain_days", 90)),
            "history_drop_ratio": float(self.cfg.get("history_drop_ratio", 0.5)),
            "history_drop_min_msgs": int(self.cfg.get("history_drop_min_msgs", 20)),
            "enable_daily_report": bool(self.cfg.get("enable_daily_report", True)),
            "daily_report_time": str(self.cfg.get("daily_report_time", "09:00")),
            "daily_report_targets": list(self.cfg.get("daily_report_targets") or []),
            "budget_global_daily": int(self.cfg.get("budget_global_daily", 0)),
            "budget_per_session_daily": int(self.cfg.get("budget_per_session_daily", 0)),
            "budget_action": str(self.cfg.get("budget_action", "notify")),
            "budget_cooldown_seconds": int(self.cfg.get("budget_cooldown_seconds", 3600)),
            "ctx_alert_enabled": bool(self.cfg.get("ctx_alert_enabled", True)),
            "ctx_alert_threshold": int(self.cfg.get("ctx_alert_threshold", 50000)),
            "ctx_alert_cooldown_seconds": int(self.cfg.get("ctx_alert_cooldown_seconds", 3600)),
        }

    async def api_settings(self, **kwargs: Any) -> dict[str, Any]:
        try:
            return self._ok({
                "settings": self._all_settings(),
                "stats": self.store.stats(),
                "note": ESTIMATION_NOTE,
            })
        except Exception as e:
            return self._err(str(e))

    async def api_settings_save(self, payload: str = "", **kwargs: Any) -> dict[str, Any]:
        """保存设置：payload 为 Base64-URL 编码的 JSON（路径参数机制）。

        用 Base64-URL 而非 percent 编码：字符集不含 % 与保留字符，任何中间层的
        编码/解码层数都不会破坏内容。兼容旧的裸 JSON 形式。
        保存后立即写回 config.json 并热生效（enabled / 事件阈值 / 预算即时生效；
        retain_days 于下次启动或手动清理时生效；日报开关/时刻变化会重注册 CronJob）。
        """
        try:
            raw = payload or ""
            if raw.startswith("%7B") or raw.startswith("%7b"):
                raw = urllib.parse.unquote(raw)  # 防御：未解码的 percent 编码
            if not raw.startswith("{"):
                padded = raw + "=" * (-len(raw) % 4)
                raw = base64.urlsafe_b64decode(padded.encode()).decode("utf-8")
            data = json.loads(raw)
            if not isinstance(data, dict):
                return self._err("载荷必须是 JSON 对象")
            errors = []
            if "enabled" in data:
                self.cfg["enabled"] = bool(data["enabled"])
            if "retain_days" in data:
                try:
                    self.cfg["retain_days"] = max(1, min(3650, int(data["retain_days"])))
                except (TypeError, ValueError):
                    errors.append("retain_days 必须是整数")
            if "history_drop_ratio" in data:
                try:
                    self.cfg["history_drop_ratio"] = max(0.05, min(0.95, float(data["history_drop_ratio"])))
                except (TypeError, ValueError):
                    errors.append("history_drop_ratio 必须是 0.05~0.95 的数字")
            if "history_drop_min_msgs" in data:
                try:
                    self.cfg["history_drop_min_msgs"] = max(1, min(1000, int(data["history_drop_min_msgs"])))
                except (TypeError, ValueError):
                    errors.append("history_drop_min_msgs 必须是整数")
            if "enable_daily_report" in data:
                self.cfg["enable_daily_report"] = bool(data["enable_daily_report"])
            cron_changed = False
            if "daily_report_time" in data:
                t = str(data["daily_report_time"]).strip()
                try:
                    parts = t.split(":")
                    assert 0 <= int(parts[0]) <= 23 and 0 <= int(parts[1]) <= 59
                    self.cfg["daily_report_time"] = f"{int(parts[0]):02d}:{int(parts[1]):02d}"
                    cron_changed = True
                except Exception:
                    errors.append("daily_report_time 需为 HH:MM 24小时制")
            if "daily_report_targets" in data:
                raw = data["daily_report_targets"]
                if isinstance(raw, str):
                    raw = [x.strip() for x in re.split(r"[,;，；\s]+", raw) if x.strip()]
                if isinstance(raw, list):
                    self.cfg["daily_report_targets"] = [str(x).strip() for x in raw if str(x).strip()]
                else:
                    errors.append("daily_report_targets 必须是列表或逗号分隔字符串")
            if "budget_global_daily" in data:
                try:
                    self.cfg["budget_global_daily"] = max(0, min(10**12, int(data["budget_global_daily"])))
                except (TypeError, ValueError):
                    errors.append("budget_global_daily 必须是非负整数")
            if "budget_per_session_daily" in data:
                try:
                    self.cfg["budget_per_session_daily"] = max(0, min(10**12, int(data["budget_per_session_daily"])))
                except (TypeError, ValueError):
                    errors.append("budget_per_session_daily 必须是非负整数")
            if "budget_action" in data:
                v = str(data["budget_action"]).strip().lower()
                if v in ("notify", "stop"):
                    self.cfg["budget_action"] = v
                else:
                    errors.append("budget_action 只能是 notify 或 stop")
            if "budget_cooldown_seconds" in data:
                try:
                    self.cfg["budget_cooldown_seconds"] = max(30, min(86400, int(data["budget_cooldown_seconds"])))
                except (TypeError, ValueError):
                    errors.append("budget_cooldown_seconds 必须是整数（≥30）")
            if "ctx_alert_enabled" in data:
                self.cfg["ctx_alert_enabled"] = bool(data["ctx_alert_enabled"])
            if "ctx_alert_threshold" in data:
                try:
                    self.cfg["ctx_alert_threshold"] = max(0, min(10**7, int(data["ctx_alert_threshold"])))
                except (TypeError, ValueError):
                    errors.append("ctx_alert_threshold 必须是非负整数")
            if "ctx_alert_cooldown_seconds" in data:
                try:
                    self.cfg["ctx_alert_cooldown_seconds"] = max(60, min(86400, int(data["ctx_alert_cooldown_seconds"])))
                except (TypeError, ValueError):
                    errors.append("ctx_alert_cooldown_seconds 必须是整数（≥60）")
            if errors:
                return self._err("；".join(errors))
            self._save_own_config()
            if cron_changed:
                await self.scheduler.register_cron()
            return self._ok({"settings": self._all_settings()})
        except json.JSONDecodeError as e:
            return self._err(f"JSON 解析失败: {e}")
        except Exception as e:
            return self._err(str(e))

    async def api_action_report(self, **kwargs: Any) -> dict[str, Any]:
        """立即构建并推送日报到配置目标。"""
        try:
            r = await self.scheduler.daily_report()
            return self._ok({"sent": r["sent"], "targets": r["targets"], "text": r["text"]})
        except Exception as e:
            return self._err(str(e))

    # ==================== 全口径 API ====================

    def _maybe_pc_sync(self) -> None:
        now = time.time()
        if now - self._last_pc_sync < 60:
            return
        self._last_pc_sync = now
        self._run_pc_sync("lazy")

    async def api_overview_full(self, rng: str = "7d", **kwargs: Any) -> dict[str, Any]:
        """GET /overview_full/<rng>：全口径总览（当前窗口 + 上一同等范围环比 + 按天序列）。"""
        try:
            self._maybe_pc_sync()
            days, shift = _norm_rng(rng)
            label, plabel = _range_labels(rng, days, shift)
            return self._ok({
                "range": rng, "label": label, "plabel": plabel,
                "days_n": days, "shift": shift, "hourly": days == 1,
                "summary": self.store.pc_summary(days=days, shift=shift),
                "prev_summary": self.store.pc_summary(days=days, shift=shift + days),
                "daily": self.store.pc_daily(days, shift=shift, hourly=days == 1),
            })
        except Exception as e:
            return self._err(str(e))

    async def api_bg(self, rng: str = "7d", limit: str = "10", **kwargs: Any) -> dict[str, Any]:
        """GET /bg/<rng>/<limit>：后台归属排行。"""
        try:
            self._maybe_pc_sync()
            days, shift = _norm_rng(rng)
            return self._ok({"days": days, "shift": shift,
                             "bg": self.store.pc_bg_by_plugin(days, max(1, min(50, int(limit))), shift=shift)})
        except Exception as e:
            return self._err(str(e))

    async def api_records_full(self, days: str = "1", limit: str = "100", shift: str = "0", **kwargs: Any) -> dict[str, Any]:
        """GET /records_full/<days>/<limit>[/<shift>]：全口径明细。"""
        try:
            self._maybe_pc_sync()
            return self._ok({"records": self.store.pc_records(max(1, min(30, int(days))), max(1, min(500, int(limit))),
                                                              shift=max(0, min(29, int(shift))))})
        except Exception as e:
            return self._err(str(e))

    # ==================== ZCode 协作接口（导出摘要） ====================

    def build_export(self, days: int) -> str:
        """生成近 N 天紧凑 JSON 摘要（供 ZCode 会话直接粘贴分析）。"""
        days = max(1, min(90, days))
        total = self.store.summary(days=days)
        trend = self.store.daily_trend(days)
        top = self.store.top_umo(days, limit=10)
        attr = self.store.attribution_avg(days)
        models = self.store.by_model(days)
        events = self.store.event_counts(days)
        from datetime import timedelta

        start_d = (datetime.now() - timedelta(days=days - 1)).strftime("%m-%d")
        end_d = datetime.now().strftime("%m-%d")
        p0 = {}
        try:
            agent = (self.context.get_config().get("agent") or {}).get("config", {})
            comp = (agent.get("compression") or {})
            p0 = {"max_turns": comp.get("max_turns"), "fallback_max_tokens": comp.get("fallback_max_tokens")}
        except Exception:
            pass
        data = {
            "range": f"{start_d}~{end_d}({days}d)",
            "total": {
                "req": total["requests"], "in_cached": total["in_cached"], "in_other": total["in_other"],
                "out": total["out"], "hit": round(total["hit_rate"], 3) if total["hit_rate"] is not None else None,
            },
            "days": [{"d": r["d"][5:], "req": r["n"], "in_cached": r["c"] or 0, "in_other": r["o"] or 0, "out": r["ot"] or 0} for r in trend],
            "top_sessions": [{"kind": ("G" if "Group" in r["umo"] else ("F" if "Friend" in r["umo"] else "?")),
                              "id": r["umo"].split(":")[-1], "in_total": r["tin"], "req": r["n"]} for r in top],
            "attribution_avg": {k: round(v) for k, v in (attr or {}).items()},
            "models": {m["model"] or "?": {"req": m["n"], "in_total": m["tin"] or 0} for m in models},
            "events": events,
            "settings_snapshot": {
                "enabled": self.cfg.get("enabled"),
                "budget_global_daily": self.cfg.get("budget_global_daily"),
                "budget_action": self.cfg.get("budget_action"),
                "ctx_alert_threshold": self.cfg.get("ctx_alert_threshold"),
                "astrbot_compression": p0,
            },
        }
        return json.dumps(data, ensure_ascii=False, separators=(",", ":"))

    @staticmethod
    def _chunk(text: str, maxlen: int = 2800) -> list[str]:
        if len(text) <= maxlen:
            return [text]
        return [text[i : i + maxlen] for i in range(0, len(text), maxlen)]

    async def api_export(self, days: str = "7", **kwargs: Any) -> dict[str, Any]:
        try:
            return self._ok(json.loads(self.build_export(max(1, min(90, int(days))))))
        except Exception as e:
            return self._err(str(e))

    async def api_action_cleanup(self, **kwargs: Any) -> dict[str, Any]:
        """立即按 retain_days 清理过期数据。"""
        try:
            n = self.store.cleanup(int(self.cfg.get("retain_days", 90)))
            return self._ok({"deleted": n, "stats": self.store.stats()})
        except Exception as e:
            return self._err(str(e))

    async def api_events(self, days: str = "7", **kwargs: Any) -> dict[str, Any]:
        try:
            return self._ok({"events": self.store.recent_events(max(1, min(90, int(days))), limit=50)})
        except Exception as e:
            return self._err(str(e))

    async def api_attribution(self, days: str = "7", shift: str = "0", **kwargs: Any) -> dict[str, Any]:
        try:
            return self._ok({"attribution": self.store.attribution_avg(max(1, min(90, int(days))),
                                                                       shift=max(0, min(89, int(shift))))})
        except Exception as e:
            return self._err(str(e))

    async def terminate(self):
        await self.scheduler.unregister_cron()
        if self.store:
            try:
                self.store.close()
            except Exception:
                pass
            self.store = None

    # ==================== 快照与事件 ====================

    def _snapshot(self, req: ProviderRequest) -> dict[str, Any]:
        system_prompt = getattr(req, "system_prompt", None) or ""
        contexts = list(getattr(req, "contexts", None) or [])
        prompt = getattr(req, "prompt", None)
        system_t = str_tokens(system_prompt)
        tools_t = tool_tokens(getattr(req, "func_tool", None))
        history_t = estimate_tokens(contexts)
        user_t = str_tokens(str(prompt)) if prompt else 0
        return {
            "system": system_t,
            "tools": tools_t,
            "history": history_t,
            "user": user_t,
            "total": system_t + tools_t + history_t + user_t,
            "history_msgs": len(contexts),
            "ctx_hash": f"{zlib.crc32(system_prompt.encode('utf-8', 'ignore')):08x}" if system_prompt else "",
        }

    def _check_events(self, event: AstrMessageEvent, snap: dict[str, Any]) -> None:
        if not self.store:
            return
        umo = str(getattr(event, "unified_msg_origin", "") or "")
        if not umo:
            return
        last = self._last_sig.get(umo)
        msgs = snap["history_msgs"]
        h = snap["ctx_hash"]
        if last is not None:
            prev_msgs, prev_hash = last
            try:
                if (
                    prev_msgs
                    and msgs is not None
                    and msgs < prev_msgs * float(self.cfg.get("history_drop_ratio", 0.5))
                    and (prev_msgs - msgs) >= int(self.cfg.get("history_drop_min_msgs", 20))
                ):
                    self.store.save_event(umo, "context_reset", f"历史 {prev_msgs} → {msgs} 条")
                if prev_hash and h and prev_hash != h:
                    self.store.save_event(umo, "system_change", f"system hash {prev_hash} → {h}")
            except Exception as e:
                logger.debug(f"[token_monitor] 事件判定失败: {e}")
        if len(self._last_sig) > 1000:
            self._last_sig.pop(next(iter(self._last_sig)))
        self._last_sig[umo] = (msgs, h)

    # ==================== 钩子 ====================

    @filter.on_llm_request(priority=100000)
    async def on_llm_request_head(self, event: AstrMessageEvent, req: ProviderRequest) -> None:
        if not self._enabled(event):
            return
        try:
            umo = str(getattr(event, "unified_msg_origin", "") or "")
            if await self.scheduler.check_budget(event, umo):
                try:
                    event._token_monitor_blocked = True
                except Exception:
                    pass
                return
        except Exception as e:
            logger.warning(f"[token_monitor] 预算判定失败: {e}")
        try:
            snap = self._snapshot(req)
            self._snapshots[id(req)] = snap
            try:
                event._token_monitor_snap = copy.deepcopy(snap)
                event._token_monitor_rid = uuid.uuid4().hex[:12]
            except Exception:
                pass
            self._check_events(event, snap)
        except Exception as e:
            logger.warning(f"[token_monitor] head 快照失败: {e}")

    @filter.on_llm_request(priority=-100000)
    async def on_llm_request_tail(self, event: AstrMessageEvent, req: ProviderRequest) -> None:
        if not self._enabled(event):
            return
        if getattr(event, "_token_monitor_blocked", False):
            return
        try:
            umo = str(getattr(event, "unified_msg_origin", "") or "")
            snap = self._snapshot(req)
            await self.scheduler.check_context_size(event, umo, snap["history"])
            head = self._snapshots.pop(id(req), None)
            if head is None:
                head = getattr(event, "_token_monitor_snap", None)
            injected = max(0, snap["total"] - head["total"]) if head else 0
            attr = {
                "system": snap["system"],
                "tools": snap["tools"],
                "history": snap["history"],
                "user": snap["user"],
                "extra": injected,
                "total": snap["total"],
            }
            provider_id = ""
            try:
                prov = self.context.get_using_provider()
                if inspect.isawaitable(prov):
                    prov = await prov
                provider_id = str(getattr(prov, "provider_id", "") or "")
            except Exception:
                pass
            model = str(getattr(req, "model", None) or "")
            try:
                event._token_monitor_collect = {
                    "attribution": attr,
                    "history_msgs": snap["history_msgs"],
                    "ctx_hash": snap["ctx_hash"],
                    "provider_id": provider_id,
                    "model": model,
                    "request_id": getattr(event, "_token_monitor_rid", None),
                }
            except Exception:
                pass
        except Exception as e:
            logger.warning(f"[token_monitor] tail 快照失败: {e}")

    @filter.on_llm_response()
    async def on_llm_response(self, event: AstrMessageEvent, resp: Any) -> None:
        if not self._enabled(event) or not self.store:
            return
        if getattr(event, "_token_monitor_blocked", False):
            return
        try:
            in_cached, in_other, out = extract_usage(resp)
            collect = getattr(event, "_token_monitor_collect", None) or {}
            rec = {
                "umo": str(getattr(event, "unified_msg_origin", "") or ""),
                "group_id": str(event.get_group_id() or ""),
                "user_id": str(event.get_sender_id() or ""),
                "provider_id": collect.get("provider_id", ""),
                "model": collect.get("model", "") or str(_dig_dict(getattr(resp, "raw_completion", None), "model") or ""),
                "in_cached": in_cached,
                "in_other": in_other,
                "out": out,
                "history_msgs": collect.get("history_msgs"),
                "attribution": collect.get("attribution"),
                "ctx_hash": collect.get("ctx_hash"),
                "request_id": collect.get("request_id"),
            }
            self.store.save_request(rec)
        except Exception as e:
            logger.warning(f"[token_monitor] 响应采集失败: {e}")

    # ==================== /token 命令（管理员） ====================

    @filter.command("token")
    @filter.permission_type(filter.PermissionType.ADMIN)
    async def token_cmd(self, event: AstrMessageEvent):
        if not self.store:
            yield event.plain_result("[token_monitor] 存储未初始化")
            return
        text = (event.message_str or "").strip()
        parts = text.split()
        # 去掉命令词本身
        if parts and parts[0].lower() == "token":
            parts = parts[1:]
        sub = parts[0].lower() if parts else "today"

        today = datetime.now().strftime("%Y-%m-%d")
        yesterday = (datetime.now() - timedelta(days=1)).strftime("%Y-%m-%d")

        try:
            if sub in ("today", "今日", ""):
                s = self.store.summary(date=today)
                full = self.store.pc_summary(date=today)
                top = self.store.top_umo(date=today)
                yield event.plain_result(fmt_summary(f"Token 汇总（今日 {today}）", s, top) + _full_line(full))
            elif sub in ("yesterday", "昨日", "昨天"):
                s = self.store.summary(date=yesterday)
                full = self.store.pc_summary(date=yesterday)
                top = self.store.top_umo(date=yesterday)
                yield event.plain_result(fmt_summary(f"Token 汇总（昨日 {yesterday}）", s, top) + _full_line(full))
            elif sub in ("week", "周", "近7天"):
                s = self.store.summary(days=7)
                full = self.store.pc_summary(days=7)
                top = self.store.top_umo(days=7)
                attr = self.store.attribution_avg(7)
                msg = fmt_summary("Token 汇总（近 7 天）", s, top)
                if attr and attr.get("total"):
                    msg += (
                        f"\n归因均值：history {attr['history']:.0f} / system {attr['system']:.0f}"
                        f" / tools {attr['tools']:.0f} / user {attr['user']:.0f}"
                        f" / 注入 {attr['extra']:.0f}（{ESTIMATION_NOTE}）"
                    )
                yield event.plain_result(msg + _full_line(full))
            elif sub in ("session", "会话"):
                if len(parts) < 2:
                    yield event.plain_result("用法：/token session <群号或umo> [天数，默认7]")
                    return
                key = parts[1]
                days = int(parts[2]) if len(parts) > 2 and parts[2].isdigit() else 7
                s = self.store.summary(days=days, umo_like=key)
                title = f"Token 汇总（{key} 近 {days} 天）"
                yield event.plain_result(fmt_summary(title, s))
            elif sub in ("events", "事件"):
                days = int(parts[1]) if len(parts) > 1 and parts[1].isdigit() else 7
                evs = self.store.recent_events(days=days, limit=20)
                if not evs:
                    yield event.plain_result(f"近 {days} 天无事件")
                    return
                lines = [f"📋 近 {days} 天事件（最多 20 条）"]
                for e in evs:
                    lines.append(f"[{e['ts'][:16]}] {e['type']} {e['umo']} — {e['detail']}")
                yield event.plain_result("\n".join(lines))
            elif sub in ("report", "日报"):
                r = await self.scheduler.daily_report()
                yield event.plain_result(f"✅ 日报已推送 {r['sent']}/{r['targets']} 个会话\n\n{r['text']}")
            elif sub in ("export", "导出"):
                days = int(parts[1]) if len(parts) > 1 and parts[1].isdigit() else 7
                text = self.build_export(max(1, min(90, days)))
                chunks = self._chunk(text, 2800)
                for i, chunk in enumerate(chunks):
                    head = f"[ZCode 协作摘要 {i + 1}/{len(chunks)}]\n" if len(chunks) > 1 else ""
                    yield event.plain_result(head + chunk)
            else:
                yield event.plain_result(
                    "用法：/token [today|yesterday|week|session <群号> [天数]|events [天数]|report|export [天数]]"
                )
        except Exception as e:
            logger.error(f"[token_monitor] 命令执行失败: {e}")
            yield event.plain_result(f"[token_monitor] 查询失败：{e}")
