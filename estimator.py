"""token 估算纯函数（无 astrbot 依赖，可单测）。

估算口径与 astrbot_plugin_cost_control 保持完全一致，确保新旧数据可比：
CJK ≈ 0.6 token/字、ASCII ≈ 0.25 token/字（≈4 char/token）；
图片 ≈ 85、音频 ≈ 200。仅用于归因对比与展示，非精确计费。
"""

from __future__ import annotations

import json
from typing import Any

IMAGE_TOKEN_EST = 85
AUDIO_TOKEN_EST = 200

ESTIMATION_NOTE = "token 估算（CJK ≈ 0.6/字、ASCII ≈ 0.25/字；图片 ≈ 85、音频 ≈ 200），仅供组件占比参考。"


def str_tokens(s: str) -> int:
    """混合启发式估算字符串 token 数。"""
    if not s:
        return 0
    cjk = 0
    for c in s:
        if "一" <= c <= "鿿" or "　" <= c <= "〿":
            cjk += 1
    other = len(s) - cjk
    return max(1, int(cjk * 0.6 + other * 0.25))


def content_tokens(content: Any) -> int:
    """估算一条 message 的 content token（str 或多模态 list[dict]）。"""
    if content is None:
        return 0
    if isinstance(content, str):
        return str_tokens(content)
    if isinstance(content, list):
        total = 0
        for part in content:
            if not isinstance(part, dict):
                total += str_tokens(str(part))
                continue
            ptype = part.get("type")
            if ptype == "text":
                total += str_tokens(str(part.get("text", "")))
            elif ptype == "think":
                total += str_tokens(str(part.get("think", "")))
            elif ptype == "image_url":
                total += IMAGE_TOKEN_EST
            elif ptype in ("input_audio", "audio_url"):
                total += AUDIO_TOKEN_EST
            else:
                total += str_tokens(str(part))
        return total
    return str_tokens(str(content))


def estimate_tokens(messages: list[dict[str, Any]]) -> int:
    """估算 OpenAI messages 列表的总 token。"""
    total = 0
    for m in messages or []:
        if isinstance(m, dict):
            total += content_tokens(m.get("content"))
            if m.get("tool_calls"):
                total += str_tokens(json.dumps(m["tool_calls"], ensure_ascii=False, default=str))
    return total


def tool_tokens(func_tool: Any) -> int:
    """估算 ToolSet 的 token（duck-typing，失败回退 repr 粗估）。"""
    if func_tool is None:
        return 0
    try:
        schema = getattr(func_tool, "openai_schema", None)
        if callable(schema):
            tools_schema = schema()
            return str_tokens(json.dumps(tools_schema, ensure_ascii=False)) if tools_schema else 0
        tools = getattr(func_tool, "tools", None)
        if tools:
            buf: list[str] = []
            for t in tools:
                name = getattr(t, "name", "") or ""
                desc = getattr(t, "description", "") or ""
                params = getattr(t, "parameters", {})
                buf.append(f"{name}: {desc} {json.dumps(params, ensure_ascii=False)}")
            return str_tokens("\n".join(buf))
    except Exception:
        pass
    return str_tokens(str(func_tool)[:2000])
