# astrbot_plugin_token_monitor

以 **token 为唯一计量**的轻量 AstrBot 用量监控插件。设计目标是把"用了多少 token、花在哪里、缓存健康吗"讲到一眼看懂——不做成本核算（金额体系整体移除）。

> 设计动机：自 astrbot_plugin_cost_control（Leafiber）重写而来，价格部分对本项目无参考价值，故以 token 为主重建；token 估算口径与原插件一致（CJK ≈ 0.6/字、ASCII ≈ 0.25/字），新旧数据可比。

## 功能

### 当前版本（v0.5.0）
- **请求级采集**：每次 LLM 调用记录 输入（缓存命中 / 直连）/ 输出 token、模型、会话、用户
- **注入归因**：请求前后快照差分，拆解 system / tools / history / user / 插件注入 占比
- **事件诊断**：上下文重置（历史骤降）、system prompt 变化、上下文规模超阈 三类事件
- **管理员命令**：
  - `/token` — 今日汇总
  - `/token yesterday` — 昨日
  - `/token week` — 近 7 天（含归因均值）
  - `/token session <群号> [天数]` — 指定会话
  - `/token events [天数]` — 最近事件
  - `/token report` — 立即构建并推送日报
  - `/token export [天数]` — 生成 ZCode 协作 JSON 摘要（超长自动分块）
- **每日日报**：Cron 定时推送一屏直读的 token 日报（时刻/目标可配，面板可立即推送），含全口径行
- **token 预算**：全局 / 单会话每日上限，超限动作 notify（提醒放行）或 stop（拦截）
- **上下文规模告警**：会话历史估算 token 超阈值时记录事件并按冷却提醒
- **Web 面板**：Tab 卡片布局——总览（环比卡/趋势图悬停数字/归因/排行）、明细（过滤）、事件流、设置（热生效）、ZCode 协作导出

## 全口径消耗（v0.5.0 新增）

面板设置页含**口径切换器**——支持在"对话口径"与"全口径"之间切换：

- **对话口径**：洛天依回复用户的消耗（requests 表，钩子采集）
- **全口径**：所有模型 API 调用（`provider_calls` 表，核心 chat_request_stats 镜像）——含 livingmemory 记忆反思/摘要、图片描述、B4 压缩等后台消耗
- **后台消耗** = 全口径 − 对话口径，是配额消耗的隐形大头

全口径数据存于 SQLite 表 `provider_calls`（含 status=error 的失败调用计数），与核心层 `chat_request_stats` 按自增 id 增量同步（幂等）。

## 数据

SQLite（WAL）存储于插件数据目录 `token_monitor.db`，两张表：

- `requests`：ts, umo, group_id, user_id, provider_id, model, in_cached, in_other, out, history_msgs, attribution, ctx_hash, request_id
- `events`：ts, umo, type(context_reset / system_change), detail

默认保留 90 天（`config.json` 的 `retain_days` 可调）。

## 安装

AstrBot WebUI「插件管理」通过仓库地址安装：

```
https://github.com/zcz712/astrbot_plugin_token_monitor
```

## 致谢

采集与归因的钩子机制、token 估算口径参考了 [astrbot_plugin_cost_control](https://github.com/leafliber/astrbot_plugin_cost_control)（Leafiber, MIT）的设计。

## License

MIT
