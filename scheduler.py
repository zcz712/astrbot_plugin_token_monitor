"""调度与日报（M3）：CronJob 注册、日报构建/推送、token 预算判定。

Cron 注册策略与 astrbot_plugin_cost_control 相同（已核对 astrbot/core/cron/manager.py）：
add_basic_job 的 python 回调存于内存字典、重启即失，故每次 initialize 幂等重注册
（先按 name 删旧），persistent=False，由插件生命周期自管理。
"""

from __future__ import annotations

import time
from typing import Any

from astrbot.api import logger

REPORT_JOB_NAME = "token_monitor_daily_report"
DEFAULT_TARGETS = ["default:GroupMessage:375863164"]


def hhmm_to_cron(hhmm: str) -> str:
    """把 "HH:MM" 转成 5 字段 cron；解析失败回退 "0 9 * * *" 并留痕。"""
    try:
        parts = str(hhmm).strip().split(":")
        hh, mm = int(parts[0]), int(parts[1])
        if not (0 <= hh <= 23 and 0 <= mm <= 59):
            raise ValueError(f"越界时刻 {hh:02d}:{mm:02d}")
        return f"{mm} {hh} * * *"
    except (ValueError, IndexError):
        logger.warning("[token_monitor] 日报时刻 %r 非法（需 HH:MM），回退 09:00", hhmm)
        return "0 9 * * *"


def resolve_tz(context: Any) -> str:
    """从宿主配置取时区，回退 Asia/Shanghai。"""
    try:
        tz = context.get_config().get("timezone", "")
        if isinstance(tz, str) and tz.strip():
            return tz.strip()
    except Exception:
        pass
    return "Asia/Shanghai"


def build_report_text(
    today: dict[str, Any],
    before: dict[str, Any],
    event_counts: dict[str, int],
    top: list[dict[str, Any]],
    date_str: str,
) -> str:
    """构建一屏直读的日报文本（纯函数，可单测）。today/before 为 store.summary 结果。"""
    def pct_delta(cur: int, prev: int) -> str:
        if not prev:
            return ""
        p = (cur - prev) / prev * 100
        return f"（昨 {prev:,} {'▲' if p >= 0 else '▼'}{abs(p):.0f}%）"

    hit = today.get("hit_rate")
    hit_str = f"{hit * 100:.0f}%" if hit is not None else "—"

    def wan(n: int) -> str:
        n = int(n or 0)
        if n >= 100_000_000:
            return f"{n / 100_000_000:.2f}亿"
        if n >= 10_000:
            return f"{n / 10_000:.1f}万"
        return str(n)

    lines = [f"📊 天依 Token 日报 {date_str}"]
    lines.append(
        f"请求 {today.get('requests', 0)} 次{pct_delta(today.get('requests', 0), before.get('requests', 0))}"
    )
    total_in = today.get("in_total", 0)
    cached = today.get("in_cached", 0)
    other = today.get("in_other", 0)
    cache_pct = f"{cached / total_in * 100:.0f}%" if total_in else "—"
    lines.append(
        f"输入 {wan(total_in)} = 缓存 {wan(cached)}（{cache_pct}）+ 直连 {wan(other)}"
        f" | 输出 {wan(today.get('out', 0))} | 命中率 {hit_str}"
    )
    lines.append(f"平均每请求输入 {wan(today.get('avg_in', 0))}{pct_delta(round(today.get('avg_in', 0)), round(before.get('avg_in', 0)))}")

    if top:
        total_top_in = sum(r["tin"] for r in top) or 1
        parts = []
        for r in top[:3]:
            m = __import__("re").match(r"^[^:]+:([^:]+):([^:]+)$", r["umo"] or "")
            name = (("群 " if "Group" in (m.group(1) if m else "") else "好友 ") + m.group(2)) if m else (r["umo"] or "?")
            parts.append(f"{name} {r['tin'] / total_top_in * 100:.0f}%")
        lines.append("消耗 Top：" + " · ".join(parts))

    ev_parts = []
    for t, label in (("context_reset", "上下文重置"), ("system_change", "system 变更"), ("context_large", "上下文超阈")):
        n = event_counts.get(t, 0)
        if n:
            ev_parts.append(f"{label} {n} 次")
    lines.append("⚠️ 事件：" + ("、".join(ev_parts) if ev_parts else "无"))
    return "\n".join(lines)


class Scheduler:
    """持有 cron 生命周期与通知冷却状态（由插件宿主组合）。"""

    def __init__(self, plugin: Any):
        self.p = plugin
        self._cron_job_ids: set[str] = set()
        self._cron_closed = False
        self._budget_notify_ts: dict[str, float] = {}
        self._ctx_alert_ts: dict[str, float] = {}

    async def register_cron(self) -> None:
        self._cron_closed = False
        try:
            cm = self.p.context.cron_manager
            existing = await cm.list_jobs(job_type="basic")
            for j in existing or []:
                if getattr(j, "name", "") == REPORT_JOB_NAME:
                    try:
                        await cm.delete_job(j.job_id)
                    except Exception as e:
                        logger.warning("[token_monitor] 删除旧 CronJob 失败: %s", e)
            if not bool(self.p.cfg.get("enable_daily_report", True)):
                logger.info("[token_monitor] CronJob 注册完成 (daily_report=False)")
                return
            job = await cm.add_basic_job(
                name=REPORT_JOB_NAME,
                cron_expression=hhmm_to_cron(str(self.p.cfg.get("daily_report_time", "09:00"))),
                handler=self.daily_report,
                description="token_monitor 每日 Token 日报",
                timezone=resolve_tz(self.p.context),
                enabled=True,
                persistent=False,
            )
            jid = getattr(job, "job_id", None)
            if jid:
                self._cron_job_ids.add(str(jid))
            logger.info("[token_monitor] CronJob 注册完成 (daily_report=True)")
        except Exception as e:
            logger.warning(f"[token_monitor] CronJob 注册失败: {e}")

    async def unregister_cron(self) -> None:
        self._cron_closed = True
        for jid in tuple(self._cron_job_ids):
            try:
                await self.p.context.cron_manager.delete_job(jid)
                self._cron_job_ids.discard(jid)
            except Exception as e:
                logger.warning("[token_monitor] 卸载 CronJob 失败 id=%s: %s", jid, e)

    async def push_to_session(self, umo: str, message: str) -> bool:
        if not umo:
            return False
        try:
            from astrbot.api.event import MessageChain

            chain = MessageChain().message(message)
            return bool(await self.p.context.send_message(str(umo), chain))
        except Exception as e:
            logger.warning(f"[token_monitor] 推送到 {umo} 失败: {e}")
            return False

    async def daily_report(self) -> str:
        """构建昨日日报并推送配置目标；返回报告文本（命令手动触发时可直接回显）。"""
        p = self.p
        if not p.store:
            raise RuntimeError("存储未初始化")
        from datetime import datetime, timedelta

        yesterday = (datetime.now() - timedelta(days=1)).strftime("%Y-%m-%d")
        before = (datetime.now() - timedelta(days=2)).strftime("%Y-%m-%d")
        today_s = p.store.summary(date=yesterday)
        before_s = p.store.summary(date=before)
        ev = p.store.recent_events(days=2, limit=500)
        counts: dict[str, int] = {}
        for e in ev:
            if e["ts"].startswith(yesterday):
                counts[e["type"]] = counts.get(e["type"], 0) + 1
        text = build_report_text(today_s, before_s, counts, p.store.top_umo(date=yesterday, limit=3), yesterday)
        # 全口径段（对话 + 后台）
        try:
            full = p.store.pc_summary(date=yesterday)
            if full["all"]["tok"]:
                bg_tok = full["background"]["tok"]
                bg_share = f"{bg_tok / full['all']['tok'] * 100:.0f}%" if full["all"]["tok"] else "—"
                text += f"\n🌐 全口径 {full['all']['tok']:,} = 对话 {full['chat']['tok']:,} + 后台 {bg_tok:,}（{bg_share}）"
        except Exception:
            pass
        targets = list(self.p.cfg.get("daily_report_targets") or DEFAULT_TARGETS)
        sent = 0
        for umo in targets:
            if await self.push_to_session(str(umo).strip(), text):
                sent += 1
        logger.info(f"[token_monitor] 日报已推送 {sent}/{len(targets)} 个会话")
        return {"text": text, "sent": sent, "targets": len(targets)}

    # ==================== 预算与告警 ====================

    def _cooldown_ok(self, bucket: dict[str, float], key: str, seconds: float) -> bool:
        now = time.time()
        last = bucket.get(key, 0)
        if now - last < seconds:
            return False
        bucket[key] = now
        if len(bucket) > 500:
            bucket.pop(next(iter(bucket)))
        return True

    async def check_budget(self, event: Any, umo: str) -> bool:
        """token 预算判定（head 钩子调用）。超限时按动作处理，返回 True 表示已拦截本次请求。"""
        p = self.p
        g_limit = int(p.cfg.get("budget_global_daily", 0) or 0)
        s_limit = int(p.cfg.get("budget_per_session_daily", 0) or 0)
        if not p.store or (g_limit <= 0 and s_limit <= 0):
            return False
        day = p.store.summary(date=__import__("datetime").datetime.now().strftime("%Y-%m-%d"))
        used_g = day["in_total"] + day["out"]
        used_s = None
        if s_limit > 0 and umo:
            sd = p.store.summary(date=__import__("datetime").datetime.now().strftime("%Y-%m-%d"), umo_like=umo)
            used_s = sd["in_total"] + sd["out"]
        over = None
        if g_limit > 0 and used_g >= g_limit:
            over = ("全局", used_g, g_limit)
        elif used_s is not None and s_limit > 0 and used_s >= s_limit:
            over = ("本会话", used_s, s_limit)
        if over is None:
            return False

        scope, used, limit = over
        action = str(p.cfg.get("budget_action", "notify"))
        cooldown = float(p.cfg.get("budget_cooldown_seconds", 3600))
        msg = f"⚠️ Token 预算提醒：今日{scope}用量 {used:,} 已达预算 {limit:,} token"
        if action == "stop":
            stop_msg = msg + "，本次回复已拦截（预算动作=stop）"
            try:
                from astrbot.api.event import MessageChain

                await event.send(MessageChain().message(stop_msg))
            except Exception:
                pass
            logger.warning(f"[token_monitor] {stop_msg} umo={umo}")
            return True
        # notify：放行但按冷却提醒
        key = f"{scope}:{umo or '__global__'}"
        if self._cooldown_ok(self._budget_notify_ts, key, cooldown):
            try:
                from astrbot.api.event import MessageChain

                await event.send(MessageChain().message(msg + "（预算动作=notify，仅提醒）"))
            except Exception:
                pass
        return False

    async def check_context_size(self, event: Any, umo: str, history_tokens: int) -> None:
        """上下文规模告警（tail 钩子调用）：超阈值记录事件，并按冷却推送日报目标群（标注引发会话）。

        2026-12-18 依用户要求改道：告警不再发进触发会话本身（活跃群刷屏，曾被手动关闭），
        改为推送到 daily_report_targets（日报推送群），文本标注是哪个会话引发。
        """
        p = self.p
        if not p.cfg.get("ctx_alert_enabled", True) or not p.store:
            return
        threshold = int(p.cfg.get("ctx_alert_threshold", 50000) or 0)
        if threshold <= 0 or history_tokens < threshold:
            return
        cooldown = float(p.cfg.get("ctx_alert_cooldown_seconds", 3600))
        key = umo or "__global__"
        first = self._cooldown_ok(self._ctx_alert_ts, key, cooldown)
        detail = f"会话历史约 {history_tokens:,} token，超阈值 {threshold:,}"
        try:
            p.store.save_event(umo, "context_large", detail)
        except Exception:
            pass
        if first:
            parts = (umo or "").split(":")
            if len(parts) == 3:
                kind = "群" if "Group" in parts[1] else ("好友" if "Friend" in parts[1] else parts[1])
                short = f"{kind} {parts[2]}"
            else:
                short = umo or "__global__"
            text = f"⚠️ 上下文规模告警：{short} 的会话历史约 {history_tokens:,} token，超阈值 {threshold:,}（token_monitor）"
            targets = [str(t).strip() for t in (p.cfg.get("daily_report_targets") or []) if str(t).strip()]
            if not targets:
                logger.warning(f"[token_monitor] 上下文告警未推送：daily_report_targets 为空。{short} {detail}")
                return
            for t in targets:
                await self.push_to_session(t, text)
