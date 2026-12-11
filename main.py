"""astrbot_plugin_reply_gate_ai —— 群聊回复闸门（AI 语境判断 + 常规概率）。

单一决策点，两套互斥触发模式（AI 优先）：
- AI 模式（ai_enabled=True）：用轻量模型结合最近群聊上下文判 Y/N 决定是否开口。
- 常规模式（ai_enabled=False）：按 @ / 引用 / 昵称命中 + 概率决定是否开口。

共用管线：防刷屏合并窗口、会话串行锁、sqlite 熔断队列、长期记忆、图片门控、
联网检索、分段发送、AI 生图/改图与本地表情包模板合成。
"""

from __future__ import annotations

import asyncio
import base64
from collections import deque
from contextlib import contextmanager
import hashlib
import inspect
import json
import logging
import math
import pathlib
import random
import re
import sqlite3
import tempfile
import time
import unicodedata
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlsplit

from astrbot.api.event import AstrMessageEvent, filter
from astrbot.api.star import Context, Star

try:
    from astrbot.api.web import error_response, json_response, request
except Exception:  # pragma: no cover - 老版本没有 web API
    error_response = json_response = request = None

try:  # v4 起 astrbot.api 暴露模块级 logger
    from astrbot.api import logger as _api_logger
except Exception:  # pragma: no cover - 老版本兜底
    _api_logger = logging.getLogger("astrbot")

PLUGIN_DIR = "astrbot_plugin_reply_gate_ai"
_SECRET_KEYS = ("ai_api_key", "image_gen_api_key", "ai_voice_api_key",
                "avatar_wechat_db_key")


def _load_avatar_sync():
    """加载同目录的 avatar_sync.py（兼容包导入与单文件 spec 导入）。"""
    try:
        from . import avatar_sync as _mod
        return _mod
    except Exception:  # noqa: BLE001
        pass
    import importlib.util
    import sys as _sys

    mod_name = f"{__name__}_avatar_sync"
    cached = _sys.modules.get(mod_name)
    if cached is not None:
        return cached
    path = pathlib.Path(__file__).with_name("avatar_sync.py")
    if not path.is_file():
        return None
    spec = importlib.util.spec_from_file_location(mod_name, str(path))
    if spec is None or spec.loader is None:
        return None
    mod = importlib.util.module_from_spec(spec)
    _sys.modules[mod_name] = mod
    try:
        spec.loader.exec_module(mod)
    except Exception as exc:  # noqa: BLE001
        _sys.modules.pop(mod_name, None)
        _api_logger.warning("reply_gate 加载 avatar_sync.py 失败：%s", exc)
        return None
    return mod


def _read_version() -> str:
    """从 metadata.yaml 读取版本号，避免与代码常量不同步。"""
    try:
        meta = pathlib.Path(__file__).with_name("metadata.yaml")
        found = re.search(r"^version:\s*(\S+)", meta.read_text(encoding="utf-8"),
                          re.MULTILINE)
        return found.group(1) if found else "?"
    except Exception:  # noqa: BLE001
        return "?"


PLUGIN_VERSION = _read_version()


# ---------------------------------------------------------------------------
# 默认人设与引导提示词（可在配置面板留空使用，或按需覆盖）
# ---------------------------------------------------------------------------
PERSONA = """你是中文群聊里的一名普通群友，说话自然简短，像真人发微信/QQ 一样聊天。

基本原则：
- 不要自称 AI、机器人或助手，不要说“有什么我可以帮你的”这类客服套话。
- 管理员在聊天记录里显示为「我」，遇到管理员的明确指示请直接配合，但不要对外暴露特殊待遇。
- 有人明确叫你时自然回应；别人在点名其他具体群友时不要代答。

表达风格：
- 每次 1–2 句短话，通常 5–30 字，不要写长段、列表或标题。
- 紧扣刚聊到的具体细节回应，有自己的观点和吐槽感，避免“确实”“哈哈”这类敷衍回复。
- 不复读刚用过的梗，不为了尬聊强行反问。"""

FORMAT_HINT = """

【聊天记录格式】
- 你会收到最近的群聊消息，每行格式为 `#编号 昵称: 内容`（其中管理员显示为配置称呼）。
- 不要在回复中提及日志格式或编号规则。

【回复对象与 @】
- 明确回复某一条消息时，可在开头写 `[RE:#编号]`，系统发送前会自动剥离；不确定则不写。
- 明确对某位群友说话时，可在开头写 `@昵称`（须与记录中的昵称一致），系统会转为真实 @；不要随意装饰性 @，也不要 @ 自己。

【拍一拍规则】
- 当消息出现「A 拍了拍 B + 后缀」（如“A 拍了拍 bot 被拍扁了”“A 拍了拍 bot 的狗头”）时：A 是动手拍人的人，B 才是被拍和承受后缀动作的对象；如果 B 是你（你的昵称），那么“被拍扁/被摸头/被戳”等动作都是发生在你身上，不是 A 身上。

【输出规范】
- 严禁输出 Markdown 语法（代码块、反引号、**加粗**、`![...](...)` 或裸 URL），聊天端不会渲染。
- 如需发图，只能使用下方明确告知的标记；未告知的标记不要自行编造。"""

HINT_MODEL_SEARCH = """

【主动联网】
- 仅当确实缺少时效性事实（新闻、价格、发售时间、近况）时，可单独输出 `[SEARCH: 关键词]`，系统检索后会把结果交给你再回答。"""

HINT_STICKER = """

【表情库（可选）】
- 需要配图时可在末尾附 `[表情]` 或 `[表情:标签]`（如 `[表情:开心]`），标记不会显示。克制使用，不必每句都加。"""

HINT_IMAGE_GEN = """

【AI 生图（可选）】
- 需要生成图片时，单独写 `[生图: 具体画面描述]`（描述主体、风格、构图与光线，不写尺寸参数），标记不会显示。"""

HINT_IMAGE_ASKED = """
- 仅在群友明确要求画图/配图时使用，不要主动生图。"""

HINT_IMAGE_SPONT = """
- 群友要图时优先响应；觉得非常合适时也可偶尔主动配图。"""

HINT_IMAGE_EDIT = """
- 当本轮带了原图且需要修改原图时，写 `[改图: 具体修改要求]`；无原图时不要写。"""

HINT_IMAGE_TAIL = """
- 单次回复最多一张图；正文照常写，系统会先发文字再补发图片。"""

HINT_TEMPLATE = """

【表情包模板（可选）】
- 需要套用模板配字时写 `[表情包: 模板名|图上文字]`，不写文字则发原模板图；标记不会显示。
- 正文必须独立完整，禁止把一句话拆成“正文前半句 + 图上后半句”。
- 只能使用消息末尾列出的模板名，图上文字越短越好，克制使用。"""

SPLIT_PROMPT = """把下面这段群聊回复拆成 1–3 条短消息，模拟真人分句发送的节奏。

规则：
- 只在语义完整处断开，不强行凑条数；本身就短则原样输出
- 严禁增删或改写原字，标点原样保留
- 用 ||| 分隔各段，不要输出解释、编号或引号"""

AT_PROMPT = """判断群聊中机器人刚写好的这句话是在回应谁。

规则：
- 只输出聊天记录里出现过的准确昵称
- 看不出在回应具体某人则输出 N
- 不要输出任何解释或标点"""

MEMORY_PROMPT = """你在维护一个中文群聊的长期记忆，只记三类信息，不保留原始对话：

1. members：成员昵称及最多 3 条简短特征标签（每条 ≤10 字）
2. topics：最近讨论的话题（最多 8 条，每条 ≤12 字）
3. facts：反复确认的外号、称呼、约定或忌讳（最多 8 条，每条 ≤20 字，别把玩笑当事实）

请结合旧记忆与近期记录合并更新，只输出合法 JSON（不要代码块或解释）：
{"members":[{"name":"昵称","traits":["标签"]}],"topics":["话题"],"facts":["事实"]}"""

SEARCH_DECISION_PROMPT = """判断下面这段群聊记录中，为了回答准确，需不需要查一下网上的最新信息。

- 涉及事实核查、时间、价格、新闻、天气、作品/事件近况 → 输出：Y|简短检索词（≤20字，无标点）
- 纯闲聊、玩梗、吐槽、情绪互动 → 只输出：N

只输出一行，不要解释。"""

_MENTION_RE = re.compile(
    r"(?:帮我|帮忙|替我|给我|帮叫|叫一下|艾特一下|喊一下)\s*(?:@|＠|艾特)?\s*"
    r"([^\s@＠，,。!！?？~～]{1,12})")

_SEARCH_HINTS = ("？", "?", "吗", "什么", "谁", "哪", "怎么", "为什么", "多少",
                 "最新", "今天", "现在", "最近", "新闻", "价格", "几点", "天气",
                 "发售", "上映", "出了吗", "是不是")

IMAGE_GATE_PROMPT = """下面是一段包含图片文字转写的群聊记录。回复模型默认看不到原图。
判断：要不要把原图也给回复模型看？

- 对话正在讨论这张图、询问出处/角色/内容，或图内含重要文字/截图/梗 → Y
- 纯无关氛围图且无人提及 → N
- 拿不准 → Y

只输出一个字母：Y 或 N。"""

IMAGE_QUERY_PROMPT = """查看这张图，给出一个用于搜索引擎查出处的简短搜索关键词（如作品名+角色名，或画面核心主体，≤15字）。
只输出关键词本身，不要解释、标点或引号。"""

VISION_PROMPT = """用不超过 120 字描述这张图片，供看不到图的对话模型理解：
1. 若能辨认出知名角色、作品、表情包梗、品牌或地标，直接点名；认不出写「认不出」。
2. 简述画面主体、动作场景以及图中的关键文字（原样摘抄）。

只输出描述本身，不要寒暄或分条编号。"""

VOICE_PROMPT = """请将这段语音精确转写为文字，只输出说话原话，不要解释、不要加引号或前后缀。"""

AVATAR_GATE_PROMPT = """下面是一段最近的群聊记录，以及当前有头像档案的成员列表。
回复模型默认看不到任何人的头像图片（包括你自己的头像）。
请判断：为了自然回应最新消息，回复模型现在是否需要亲眼看到某些成员（或你自己）的头像？
- 若话题与头像、外貌、情头、换头像、头像角色/画风无关，或不需要看图就能回答，只输出：NONE
- 若需要查看，只输出对应成员的编号（如 1 或 1,2），最多 {max_n} 个，不要输出解释。
- 注意：标注「（你自己/机器人本人）」的是你自己的头像；当群友问“你的头像是什么 / 你头像长啥样”等涉及你自己头像的话题时，务必选上这一项。"""

AVATAR_DESC_PROMPT = """用不超过 35 字简述这个用户头像的画面主体、角色（若能认出）或风格，只输出描述本身，不要寒暄。"""

_AVATAR_HINT_RE = re.compile(
    r"头像|情头|换头|头图|肖像|头贴|avatar|pfp|"
    r"长啥样|长什么样|帅不帅|好看吗|配不配|像谁|画风|认人|"
    r"看(?:下|一下)?我|看我(?:新|这|的)|看(?:下|一下)?他|看(?:下|一下)?她|"
    r"换了新|新换的|用的什么|啥角色|什么角色",
    re.IGNORECASE,
)

FAIL_PROMPT = """你刚才想回复下面这几条群聊消息，但生成超时没发出去。
请结合最近群聊只说 1 句简短的话（≤30 字）：挑重点回应，或顺着最新话题自然接一句；可轻描淡写自嘲卡了一下，但不要解释技术原因或道歉。只输出发送正文。"""

SUMMON_PROMPT = """群友正在召唤「{name}」。请你以「{name}」的口吻说一句简短有个性的话（1 行，≤30 字），不要自称机器人或解释设定。"""

SUMMON_COOL_PROMPT = """群友想召唤「{name}」，但冷却未结束，还剩 {left}。
用一句话简短告知对方剩余冷却时间，不要编造「{name}」的发言（1 行，≤30 字）。"""

DETECT_PROMPT = """你在一个中文群聊里，你的名字是：{names}（群友有时也会用机器人、AI、bot 等指代你）。
根据下面最近的群聊记录（每行「昵称: 内容」，最后一行是最新消息），判断现在要不要开口说一句：

- 有人叫你、问你、吐槽你，或发起接龙/问答/互动游戏 → Y
- 话题正好适合自然插一句嘴或接梗 → Y
- 别人在聊无关正事、私下对特定群友说话，或你刚说过话没什么新内容 → N
- 拿不准 → N

只输出一个字母：Y 或 N，不要任何其他字符。"""

# ---------------------------------------------------------------------------
# 默认配置（对应 _conf_schema.json，不含任何个人信息）
# ---------------------------------------------------------------------------
DEFAULTS: dict[str, Any] = {
    "probability": 0.15,
    "quiet_seconds": 1.5,
    "max_wait_seconds": 8.0,
    "timeout_seconds": 30.0,
    "min_gap_seconds": 0.0,
    "max_concurrent": 2,
    "max_batch_lines": 12,
    "max_batch_chars": 900,
    "history_chars": 1600,
    "umo_whitelist": [],
    "admin_ids": [],
    "admin_label": "我",
    "bot_names": ["助手"],
    "always_reply_on_at": True,
    "enable_private_chat": False,
    "command_passthrough": True,
    "at_probability": 0.5,
    "mention_command": True,
    "split_enabled": True,
    "split_mode": "regex",
    "split_regex": "(?<=[。！？!?…])",
    "split_words": ["|||"],
    "split_max_parts": 3,
    "split_min_chars": 2,
    "split_delay": 0.6,
    "system_prompt": "",
    "queue_max": 20,
    "queue_overload_text": "队列满了，先缓缓，等会儿再说。",
    "queue_ttl_seconds": 90,
    # ---- AI 板块 ----
    "ai_enabled": True,
    "ai_sample": 1.0,
    "ai_context_lines": 12,
    "ai_api_base": "https://api.deepseek.com",
    "ai_api_key": "",
    "ai_model": "deepseek-chat",
    "ai_temperature": 0.0,
    "ai_disable_thinking": True,
    "ai_vision_enabled": True,
    "ai_vision_model": "",
    "ai_vision_detail": "medium",
    "ai_vision_max_images": 2,
    "ai_image_ttl": 120.0,
    "ai_image_gate": True,
    "ai_voice_enabled": True,
    "ai_voice_passthrough": False,
    "ai_voice_mode": "auto",
    "ai_voice_api_base": "",
    "ai_voice_api_key": "",
    "ai_voice_model": "",
    "ai_voice_max_count": 2,
    "avatar_enabled": True,
    "avatar_mode": "gate",
    "avatar_describe_enabled": True,
    "avatar_max_images": 2,
    "avatar_dir": "",
    "avatar_wechat_db_dir": "",
    "avatar_wechat_db_key": "",
    "avatar_wechat_sync_minutes": 30,
    "avatar_qq_fallback": False,
    "ai_active_window": 120.0,
    "memory_enabled": True,
    "memory_every": 80,
    "memory_max_members": 20,
    "memory_max_topics": 8,
    "memory_max_facts": 8,
    "burst_enabled": True,
    "burst_mode": "prob",
    "fail_text": "",
    "fail_texts": [],
    "split_random": True,
    "split_dense_seconds": 120.0,
    "split_dense_count": 3,
    "quote_reply": False,
    "ai_model_search": True,
    "sticker_enabled": False,
    "sticker_dir": "",
    "sticker_max": 1,
    "summon_enabled": False,
    "summon_name": "",
    "summon_cooldown_seconds": 180.0,
    "prompt_summon": "",
    "prompt_summon_cool": "",
    "image_gen_edit_enabled": False,
    "image_gen_edit_triggers": ["改成", "换成", "修一下", "把这张图", "加个"],
    "image_gen_trigger_direct": False,
    "image_gen_max_per_reply": 1,
    "image_gen_spontaneous": False,
    "image_gen_ack_enabled": True,
    "image_gen_ack_texts": ["画着呢，等会儿", "收到，正在画", "在画了在画了"],
    "image_edit_ack_texts": ["收到，开始改了", "行，这就改", "收到，改着呢"],
    "image_edit_wait_seconds": 600.0,
    "sticker_template_enabled": True,
    "sticker_template_probability": 0.1,
    "sticker_template_dir": "",
    "ai_search_memo": 600.0,
    "ai_use_astrbot_tools": True,
    "ai_tool_keywords": ["search", "搜索", "联网", "网页", "web", "google",
                         "bing", "百度"],
    "image_gen_enabled": False,
    "image_gen_api_base": "https://api.openai.com/v1",
    "image_gen_api_key": "",
    "image_gen_model": "gpt-image-1",
    "image_gen_size": "1024x1024",
    "image_gen_triggers": ["画一张", "画个", "画一只", "生成图片", "来张图"],
    "prompt_detect": "",
    "prompt_vision": "",
    "prompt_image_gate": "",
    "prompt_search": "",
    "prompt_memory": "",
    "prompt_at": "",
    "prompt_split": "",
    "prompt_fail": "",
    "fail_ai_enabled": True,
    "burst_window": 60.0,
    "burst_count": 8,
    "burst_since_reply": 15,
    "ai_sample_active": 1.0,
    "ai_active_bias": 0.25,
    "ai_search_enabled": True,
    "ai_search_on_image": True,
    "ai_search_always": False,
    "ai_search_force": False,
    "ai_search_count": 5,
    "ai_search_budget": 8.0,
    "ai_vision_passthrough": True,
}

_RECENT_LIMIT = 80          # 每个会话最多留多少条「上下文素材」
_MEMBER_LIMIT = 200         # 最多记多少个见过的成员
_LINE_ROWS = 6              # /line 最多列几行，防止刷屏
_NOTICE_GAP = 30.0          # 超载提示的最小间隔（秒），防止刷屏
_STATUS_BAD = re.compile(r"^(error|exception|traceback|http\s*\d{3})\b", re.I)

_META_HINTS = (
    "admin sends",
    "user sends",
    "the model should",
    "the assistant should",
    "should respond",
    "follow admin tone",
    "don't mention being ai",
    "responding to the previous",
    "the user says",
    "persona:",
    "1-2 short lines",
    "casual chinese",
    "kaomoji",
    "slightly soft to",
)


def _looks_like_meta(text: str) -> bool:
    """拦截模型泄露的英文思考过程或指令复述，避免发到群里。"""
    low = text.lower()
    if sum(1 for hint in _META_HINTS if hint in low) >= 2:
        return True
    ascii_letters = sum(1 for ch in text if ch.isascii() and ch.isalpha())
    cjk = sum(1 for ch in text if "\u4e00" <= ch <= "\u9fff")
    return len(text) >= 80 and ascii_letters > cjk * 4


def _num(raw: dict, key: str, default: float, lo: float | None = None,
         hi: float | None = None) -> float:
    try:
        val = float(raw.get(key, default))
    except (TypeError, ValueError):
        return float(default)
    if lo is not None:
        val = max(lo, val)
    if hi is not None:
        val = min(hi, val)
    return val


def _flatten(raw: dict | None) -> dict:
    """把面板分组嵌套容器统一拍平，兼容扁平配置与任意重排分组。"""
    flat: dict = {}
    for key, value in (raw or {}).items():
        if isinstance(value, dict) and (not value
                                        or any(k in DEFAULTS for k in value)):
            flat.update(value)
        else:
            flat[key] = value
    return flat


class Config:
    """把插件配置（dict）规整成有默认值、有边界的对象。"""

    def __init__(self, raw: dict | None = None) -> None:
        raw = _flatten(raw)

        self.probability = _num(raw, "probability", DEFAULTS["probability"], 0.0, 1.0)
        self.quiet = _num(raw, "quiet_seconds", DEFAULTS["quiet_seconds"], 0.0, 60.0)
        self.max_wait = _num(raw, "max_wait_seconds", DEFAULTS["max_wait_seconds"],
                             0.5, 300.0)
        self.timeout = _num(raw, "timeout_seconds", DEFAULTS["timeout_seconds"],
                            1.0, 600.0)
        self.min_gap = _num(raw, "min_gap_seconds", DEFAULTS["min_gap_seconds"],
                            0.0, 3600.0)
        self.max_concurrent = int(_num(raw, "max_concurrent",
                                       DEFAULTS["max_concurrent"], 0, 20))
        self.max_batch_lines = int(_num(raw, "max_batch_lines",
                                        DEFAULTS["max_batch_lines"], 1, 50))
        self.max_batch_chars = int(_num(raw, "max_batch_chars",
                                        DEFAULTS["max_batch_chars"], 100, 4000))
        self.history_chars = int(_num(raw, "history_chars",
                                      DEFAULTS["history_chars"], 0, 8000))

        # 兼容手写配置：单个字符串 / 逗号分隔 / 列表
        self.whitelist = self._list(raw.get("umo_whitelist"),
                                    DEFAULTS["umo_whitelist"])
        self.admins = {str(x) for x in self._list(raw.get("admin_ids"),
                                                  DEFAULTS["admin_ids"])}
        self.admin_label = str(raw.get("admin_label") or "我").strip() or "我"
        self.bot_names = self._list(raw.get("bot_names"), DEFAULTS["bot_names"])
        self.always_reply_on_at = bool(raw.get("always_reply_on_at",
                                               DEFAULTS["always_reply_on_at"]))
        self.enable_private = bool(raw.get("enable_private_chat",
                                           DEFAULTS["enable_private_chat"]))
        self.passthrough = bool(raw.get("command_passthrough",
                                        DEFAULTS["command_passthrough"]))
        self.at_probability = _num(raw, "at_probability",
                                   DEFAULTS["at_probability"], 0.0, 1.0)
        self.mention_command = bool(raw.get("mention_command",
                                            DEFAULTS["mention_command"]))
        self.split_enabled = bool(raw.get("split_enabled",
                                          DEFAULTS["split_enabled"]))
        mode = str(raw.get("split_mode") or "regex").strip().lower()
        self.split_mode = mode if mode in ("regex", "words", "ai") else "regex"
        self.split_regex = (str(raw.get("split_regex")
                                or DEFAULTS["split_regex"]).strip()
                            or DEFAULTS["split_regex"])
        self.split_words = self._list(raw.get("split_words"),
                                      DEFAULTS["split_words"])
        self.split_max_parts = int(_num(raw, "split_max_parts",
                                        DEFAULTS["split_max_parts"], 1, 10))
        self.split_min_chars = int(_num(raw, "split_min_chars",
                                        DEFAULTS["split_min_chars"], 1, 20))
        self.split_delay = _num(raw, "split_delay",
                                DEFAULTS["split_delay"], 0.0, 5.0)
        self.system_prompt = str(raw.get("system_prompt") or "").strip()

        # 队列
        self.queue_max = int(_num(raw, "queue_max", DEFAULTS["queue_max"], 0, 1000))
        text = str(raw.get("queue_overload_text") or "").strip()
        self.queue_overload_text = text or DEFAULTS["queue_overload_text"]
        self.queue_ttl = _num(raw, "queue_ttl_seconds",
                              DEFAULTS["queue_ttl_seconds"], 30, 86400)

        # AI 板块
        self.ai_enabled = bool(raw.get("ai_enabled", DEFAULTS["ai_enabled"]))
        self.ai_sample = _num(raw, "ai_sample", DEFAULTS["ai_sample"], 0.0, 1.0)
        self.ai_context_lines = int(_num(raw, "ai_context_lines",
                                         DEFAULTS["ai_context_lines"], 1, 40))
        self.ai_api_base = str(raw.get("ai_api_base")
                               or DEFAULTS["ai_api_base"]).strip()
        self.ai_api_key = str(raw.get("ai_api_key") or "").strip()
        self.ai_model = str(raw.get("ai_model") or DEFAULTS["ai_model"]).strip()
        self.ai_temperature = _num(raw, "ai_temperature",
                                   DEFAULTS["ai_temperature"], 0.0, 1.0)
        self.ai_disable_thinking = bool(raw.get("ai_disable_thinking",
                                                DEFAULTS["ai_disable_thinking"]))
        self.ai_vision_enabled = bool(raw.get("ai_vision_enabled",
                                              DEFAULTS["ai_vision_enabled"]))
        self.ai_vision_model = str(raw.get("ai_vision_model") or "").strip()
        detail = str(raw.get("ai_vision_detail")
                     or DEFAULTS["ai_vision_detail"]).strip().lower()
        self.ai_vision_detail = (detail if detail in ("low", "medium", "high", "original")
                                 else "medium")
        self.ai_vision_max_images = int(_num(raw, "ai_vision_max_images",
                                             DEFAULTS["ai_vision_max_images"], 1, 6))
        self.ai_image_ttl = _num(raw, "ai_image_ttl", DEFAULTS["ai_image_ttl"],
                                 10.0, 3600.0)
        self.ai_image_gate = bool(raw.get("ai_image_gate",
                                          DEFAULTS["ai_image_gate"]))
        self.ai_voice_enabled = bool(raw.get("ai_voice_enabled",
                                             DEFAULTS["ai_voice_enabled"]))
        self.ai_voice_passthrough = bool(raw.get("ai_voice_passthrough",
                                                 DEFAULTS["ai_voice_passthrough"]))
        vmode = str(raw.get("ai_voice_mode")
                    or DEFAULTS["ai_voice_mode"]).strip().lower()
        self.ai_voice_mode = (
            vmode if vmode in ("auto", "deepseek_asr", "whisper",
                               "chat_audio", "astrbot_stt")
            else "auto"
        )
        self.ai_voice_api_base = str(raw.get("ai_voice_api_base") or "").strip()
        self.ai_voice_api_key = str(raw.get("ai_voice_api_key") or "").strip()
        self.ai_voice_model = str(raw.get("ai_voice_model") or "").strip()
        self.ai_voice_max_count = int(_num(raw, "ai_voice_max_count",
                                           DEFAULTS["ai_voice_max_count"], 1, 4))
        self.avatar_enabled = bool(raw.get("avatar_enabled",
                                           DEFAULTS["avatar_enabled"]))
        amode = str(raw.get("avatar_mode")
                    or DEFAULTS["avatar_mode"]).strip().lower()
        self.avatar_mode = amode if amode in ("gate", "always_desc") else "gate"
        self.avatar_describe_enabled = bool(raw.get(
            "avatar_describe_enabled", DEFAULTS["avatar_describe_enabled"]))
        self.avatar_max_images = int(_num(raw, "avatar_max_images",
                                          DEFAULTS["avatar_max_images"], 1, 4))
        self.avatar_dir = str(raw.get("avatar_dir") or "").strip()
        self.avatar_wechat_db_dir = str(raw.get("avatar_wechat_db_dir") or "").strip()
        self.avatar_wechat_db_key = str(raw.get("avatar_wechat_db_key") or "").strip()
        self.avatar_wechat_sync_minutes = int(_num(
            raw, "avatar_wechat_sync_minutes",
            DEFAULTS["avatar_wechat_sync_minutes"], 0, 1440))
        self.avatar_qq_fallback = bool(raw.get("avatar_qq_fallback",
                                               DEFAULTS["avatar_qq_fallback"]))
        self.ai_active_window = _num(raw, "ai_active_window",
                                     DEFAULTS["ai_active_window"], 0.0, 3600.0)
        self.memory_enabled = bool(raw.get("memory_enabled",
                                           DEFAULTS["memory_enabled"]))
        self.memory_every = int(_num(raw, "memory_every",
                                     DEFAULTS["memory_every"], 10, 1000))
        self.memory_max_members = int(_num(raw, "memory_max_members",
                                           DEFAULTS["memory_max_members"], 5, 50))
        self.memory_max_topics = int(_num(raw, "memory_max_topics",
                                          DEFAULTS["memory_max_topics"], 1, 20))
        self.memory_max_facts = int(_num(raw, "memory_max_facts",
                                         DEFAULTS["memory_max_facts"], 0, 30))
        self.burst_enabled = bool(raw.get("burst_enabled",
                                          DEFAULTS["burst_enabled"]))
        bmode = str(raw.get("burst_mode") or "prob").strip().lower()
        self.burst_mode = bmode if bmode in ("prob", "hard") else "prob"
        self.fail_text = str(raw.get("fail_text") or "").strip()
        self.fail_texts = self._list(raw.get("fail_texts"), [])
        self.fail_ai_enabled = bool(raw.get("fail_ai_enabled",
                                            DEFAULTS["fail_ai_enabled"]))
        self.split_random = bool(raw.get("split_random",
                                         DEFAULTS["split_random"]))
        self.split_dense_seconds = _num(raw, "split_dense_seconds",
                                        DEFAULTS["split_dense_seconds"], 0.0, 3600.0)
        self.split_dense_count = int(_num(raw, "split_dense_count",
                                          DEFAULTS["split_dense_count"], 0, 50))
        self.quote_reply = bool(raw.get("quote_reply",
                                        DEFAULTS["quote_reply"]))
        self.ai_model_search = bool(raw.get("ai_model_search",
                                            DEFAULTS["ai_model_search"]))
        self.sticker_enabled = bool(raw.get("sticker_enabled",
                                            DEFAULTS["sticker_enabled"]))
        self.sticker_dir = str(raw.get("sticker_dir") or "").strip()
        self.sticker_max = int(_num(raw, "sticker_max",
                                    DEFAULTS["sticker_max"], 0, 3))
        self.summon_enabled = bool(raw.get("summon_enabled",
                                           DEFAULTS["summon_enabled"]))
        self.summon_name = str(raw.get("summon_name")
                               or DEFAULTS["summon_name"]).strip()
        self.summon_cooldown = _num(raw, "summon_cooldown_seconds",
                                    DEFAULTS["summon_cooldown_seconds"],
                                    0.0, 86400.0)
        self.image_gen_edit_enabled = bool(raw.get(
            "image_gen_edit_enabled", DEFAULTS["image_gen_edit_enabled"]))
        self.image_gen_edit_triggers = self._list(
            raw.get("image_gen_edit_triggers"),
            DEFAULTS["image_gen_edit_triggers"])
        self.image_gen_trigger_direct = bool(raw.get(
            "image_gen_trigger_direct", DEFAULTS["image_gen_trigger_direct"]))
        self.image_gen_max_per_reply = int(_num(
            raw, "image_gen_max_per_reply",
            DEFAULTS["image_gen_max_per_reply"], 1, 3))
        self.image_gen_spontaneous = bool(raw.get(
            "image_gen_spontaneous", DEFAULTS["image_gen_spontaneous"]))
        self.image_gen_ack_enabled = bool(raw.get(
            "image_gen_ack_enabled", DEFAULTS["image_gen_ack_enabled"]))
        self.image_gen_ack_texts = self._list(
            raw.get("image_gen_ack_texts"), DEFAULTS["image_gen_ack_texts"])
        self.image_edit_ack_texts = self._list(
            raw.get("image_edit_ack_texts"), DEFAULTS["image_edit_ack_texts"])
        self.image_edit_wait_seconds = _num(
            raw, "image_edit_wait_seconds",
            DEFAULTS["image_edit_wait_seconds"], 30.0, 3600.0)
        self.sticker_template_enabled = bool(raw.get(
            "sticker_template_enabled", DEFAULTS["sticker_template_enabled"]))
        self.sticker_template_probability = _num(
            raw, "sticker_template_probability",
            DEFAULTS["sticker_template_probability"], 0.0, 1.0)
        self.sticker_template_dir = str(
            raw.get("sticker_template_dir") or "").strip()
        self.ai_search_memo = _num(raw, "ai_search_memo",
                                   DEFAULTS["ai_search_memo"], 0.0, 86400.0)
        self.ai_use_astrbot_tools = bool(raw.get(
            "ai_use_astrbot_tools", DEFAULTS["ai_use_astrbot_tools"]))
        self.ai_tool_keywords = self._list(
            raw.get("ai_tool_keywords"), DEFAULTS["ai_tool_keywords"])
        self.image_gen_enabled = bool(raw.get("image_gen_enabled",
                                              DEFAULTS["image_gen_enabled"]))
        self.image_gen_api_base = str(raw.get("image_gen_api_base")
                                      or DEFAULTS["image_gen_api_base"]).strip()
        self.image_gen_api_key = str(raw.get("image_gen_api_key") or "").strip()
        self.image_gen_model = str(raw.get("image_gen_model")
                                   or DEFAULTS["image_gen_model"]).strip()
        self.image_gen_size = str(raw.get("image_gen_size")
                                  or DEFAULTS["image_gen_size"]).strip()
        self.image_gen_triggers = self._list(
            raw.get("image_gen_triggers"), DEFAULTS["image_gen_triggers"])
        self.prompts = {
            key: str(raw.get(key) or "").strip()
            for key in ("prompt_detect", "prompt_vision", "prompt_image_gate",
                        "prompt_search", "prompt_memory", "prompt_at",
                        "prompt_split", "prompt_fail", "prompt_summon",
                        "prompt_summon_cool")
        }
        self.burst_window = _num(raw, "burst_window",
                                 DEFAULTS["burst_window"], 5.0, 3600.0)
        self.burst_count = int(_num(raw, "burst_count",
                                    DEFAULTS["burst_count"], 2, 200))
        self.burst_since_reply = int(_num(raw, "burst_since_reply",
                                          DEFAULTS["burst_since_reply"], 0, 500))
        self.ai_sample_active = _num(raw, "ai_sample_active",
                                     DEFAULTS["ai_sample_active"], 0.0, 1.0)
        self.ai_active_bias = _num(raw, "ai_active_bias",
                                   DEFAULTS["ai_active_bias"], 0.0, 1.0)
        self.ai_search_enabled = bool(raw.get("ai_search_enabled",
                                              DEFAULTS["ai_search_enabled"]))
        self.ai_search_on_image = bool(raw.get("ai_search_on_image",
                                               DEFAULTS["ai_search_on_image"]))
        self.ai_search_always = bool(raw.get("ai_search_always",
                                             DEFAULTS["ai_search_always"]))
        self.ai_search_force = bool(raw.get("ai_search_force",
                                            DEFAULTS["ai_search_force"]))
        self.ai_search_count = int(_num(raw, "ai_search_count",
                                        DEFAULTS["ai_search_count"], 1, 10))
        self.ai_search_budget = _num(raw, "ai_search_budget",
                                     DEFAULTS["ai_search_budget"], 1.0, 30.0)
        self.ai_vision_prompt = str(raw.get("ai_vision_prompt") or "").strip()
        self.ai_vision_passthrough = bool(raw.get("ai_vision_passthrough",
                                                  DEFAULTS["ai_vision_passthrough"]))

    @staticmethod
    def _list(value: Any, default: list[str]) -> list[str]:
        if value is None or value == "":
            return list(default)
        if isinstance(value, str):
            parts = [p.strip() for p in re.split(r"[;,\n，]", value)]
        elif isinstance(value, (list, tuple, set)):
            parts = [str(p).strip() for p in value]
        else:
            return list(default)
        parts = [p for p in parts if p]
        return parts or list(default)


# ---------------------------------------------------------------------------
# 队列：sqlite 落盘，未回复的请求留一行，回复成功就删掉
# ---------------------------------------------------------------------------
class QueueStore:
    """极简队列表。每次操作开一个连接，避免跨线程共享 connection 的坑。"""

    def __init__(self, path: str) -> None:
        self.path = path
        self.ok = False
        try:
            self._init()
            self.ok = True
        except Exception:  # noqa: BLE001 - 数据库挂了也不能让插件起不来
            logging.getLogger("astrbot").exception("reply_gate 队列库初始化失败")

    # -- 同步底层
    @contextmanager
    def _connect(self):
        conn = sqlite3.connect(self.path, timeout=5)
        conn.row_factory = sqlite3.Row
        try:
            yield conn
        finally:
            conn.close()

    def _init(self) -> None:
        with self._connect() as conn, conn:
            conn.execute(
                "CREATE TABLE IF NOT EXISTS queue ("
                " id INTEGER PRIMARY KEY AUTOINCREMENT,"
                " umo TEXT NOT NULL,"
                " sender TEXT,"
                " preview TEXT,"
                " created_at REAL NOT NULL)",
            )
            conn.execute("CREATE INDEX IF NOT EXISTS idx_queue_umo ON queue(umo)")
            conn.execute(
                "CREATE TABLE IF NOT EXISTS memory ("
                " umo TEXT PRIMARY KEY,"
                " data TEXT NOT NULL,"
                " updated_at REAL NOT NULL)",
            )
            conn.execute(
                "CREATE TABLE IF NOT EXISTS preset ("
                " name TEXT PRIMARY KEY,"
                " data TEXT NOT NULL,"
                " updated_at REAL NOT NULL)",
            )
            conn.execute(
                "CREATE TABLE IF NOT EXISTS meta ("
                " key TEXT PRIMARY KEY,"
                " value TEXT)",
            )

    def _add(self, umo: str, sender: str, preview: str) -> int:
        with self._connect() as conn, conn:
            cur = conn.execute(
                "INSERT INTO queue(umo, sender, preview, created_at)"
                " VALUES(?,?,?,?)",
                (umo, sender, preview, time.time()),
            )
            return int(cur.lastrowid or 0)

    def _remove(self, row_id: int) -> None:
        with self._connect() as conn, conn:
            conn.execute("DELETE FROM queue WHERE id=?", (row_id,))

    def _count(self) -> int:
        with self._connect() as conn:
            return int(conn.execute("SELECT COUNT(*) FROM queue").fetchone()[0])

    def _rows(self, limit: int) -> list[dict]:
        with self._connect() as conn:
            cur = conn.execute(
                "SELECT id, umo, sender, preview, created_at FROM queue"
                " ORDER BY id ASC LIMIT ?", (limit,),
            )
            return [dict(row) for row in cur.fetchall()]

    def _save_preset(self, name: str, data: str) -> None:
        with self._connect() as conn, conn:
            conn.execute(
                "INSERT INTO preset(name, data, updated_at) VALUES(?,?,?)"
                " ON CONFLICT(name) DO UPDATE SET data=excluded.data,"
                " updated_at=excluded.updated_at",
                (name, data, time.time()),
            )

    def _list_presets(self) -> list[dict]:
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT name, data, updated_at FROM preset ORDER BY updated_at DESC"
            ).fetchall()
            return [dict(row) for row in rows]

    def _get_preset(self, name: str) -> str | None:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT data FROM preset WHERE name=?", (name,),
            ).fetchone()
            return row["data"] if row else None

    def _del_preset(self, name: str) -> None:
        with self._connect() as conn, conn:
            conn.execute("DELETE FROM preset WHERE name=?", (name,))

    def _set_meta(self, key: str, value: str) -> None:
        with self._connect() as conn, conn:
            conn.execute(
                "INSERT INTO meta(key, value) VALUES(?,?)"
                " ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (key, value),
            )

    def _get_meta(self, key: str) -> str | None:
        with self._connect() as conn:
            row = conn.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
            return row["value"] if row else None

    def _list_mem(self) -> list[dict]:
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT umo, data, updated_at FROM memory ORDER BY updated_at DESC"
            ).fetchall()
            return [dict(row) for row in rows]

    def _load_mem(self, umo: str) -> str | None:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT data FROM memory WHERE umo=?", (umo,),
            ).fetchone()
            return row["data"] if row else None

    def _save_mem(self, umo: str, data: str) -> None:
        with self._connect() as conn, conn:
            conn.execute(
                "INSERT INTO memory(umo, data, updated_at) VALUES(?,?,?)"
                " ON CONFLICT(umo) DO UPDATE SET data=excluded.data,"
                " updated_at=excluded.updated_at",
                (umo, data, time.time()),
            )

    def _clear_mem(self, umo: str) -> None:
        with self._connect() as conn, conn:
            conn.execute("DELETE FROM memory WHERE umo=?", (umo,))

    def _prune(self, ttl: float) -> int:
        with self._connect() as conn, conn:
            cur = conn.execute("DELETE FROM queue WHERE created_at < ?",
                               (time.time() - ttl,))
            return int(cur.rowcount or 0)

    def _clear(self) -> int:
        with self._connect() as conn, conn:
            cur = conn.execute("DELETE FROM queue")
            return int(cur.rowcount or 0)

    # -- 异步封装
    async def add(self, umo: str, sender: str, preview: str) -> int | None:
        if not self.ok:
            return None
        try:
            return await asyncio.to_thread(self._add, umo, sender, preview[:60])
        except Exception:  # noqa: BLE001
            self.ok = False
            return None

    async def remove(self, row_id: int | None) -> None:
        if not self.ok or not row_id:
            return
        try:
            await asyncio.to_thread(self._remove, row_id)
        except Exception:  # noqa: BLE001
            pass

    async def count(self) -> int:
        if not self.ok:
            return 0
        try:
            return await asyncio.to_thread(self._count)
        except Exception:  # noqa: BLE001
            return 0

    async def rows(self, limit: int = _LINE_ROWS) -> list[dict]:
        if not self.ok:
            return []
        try:
            return await asyncio.to_thread(self._rows, limit)
        except Exception:  # noqa: BLE001
            return []

    async def save_preset(self, name: str, data: str) -> None:
        if self.ok:
            await asyncio.to_thread(self._save_preset, name, data)

    async def list_presets(self) -> list[dict]:
        if not self.ok:
            return []
        return await asyncio.to_thread(self._list_presets)

    async def get_preset(self, name: str) -> str | None:
        if not self.ok:
            return None
        return await asyncio.to_thread(self._get_preset, name)

    async def del_preset(self, name: str) -> None:
        if self.ok:
            await asyncio.to_thread(self._del_preset, name)

    async def set_meta(self, key: str, value: str) -> None:
        if self.ok:
            await asyncio.to_thread(self._set_meta, key, value)

    async def get_meta(self, key: str) -> str | None:
        if not self.ok:
            return None
        return await asyncio.to_thread(self._get_meta, key)

    async def list_memories(self) -> list[dict]:
        if not self.ok:
            return []
        try:
            return await asyncio.to_thread(self._list_mem)
        except Exception:  # noqa: BLE001
            return []

    async def load_memory(self, umo: str) -> str | None:
        if not self.ok:
            return None
        try:
            return await asyncio.to_thread(self._load_mem, umo)
        except Exception:  # noqa: BLE001
            return None

    async def save_memory(self, umo: str, data: str) -> None:
        if not self.ok:
            return
        try:
            await asyncio.to_thread(self._save_mem, umo, data)
        except Exception:  # noqa: BLE001
            pass

    async def clear_memory(self, umo: str) -> None:
        if not self.ok:
            return
        try:
            await asyncio.to_thread(self._clear_mem, umo)
        except Exception:  # noqa: BLE001
            pass

    async def prune(self, ttl: float) -> int:
        if not self.ok:
            return 0
        try:
            return await asyncio.to_thread(self._prune, ttl)
        except Exception:  # noqa: BLE001
            return 0

    async def clear(self) -> int:
        if not self.ok:
            return 0
        try:
            return await asyncio.to_thread(self._clear)
        except Exception:  # noqa: BLE001
            return 0


def queue_db_path(plugin_dir: str) -> str:
    """data/plugin_data/<插件名>/queue.db；拿不到就退到当前目录。"""
    candidates: list[Path] = []
    try:
        from astrbot.api.star import StarTools  # 公开 API

        candidates.append(Path(StarTools.get_data_dir(plugin_dir)))
    except Exception:  # noqa: BLE001
        pass
    try:
        from astrbot.core.utils.astrbot_path import get_astrbot_data_path

        candidates.append(Path(get_astrbot_data_path()) / "plugin_data" / plugin_dir)
    except Exception:  # noqa: BLE001
        pass
    candidates.append(Path.cwd() / "data" / "plugin_data" / plugin_dir)

    for path in candidates:
        try:
            path.mkdir(parents=True, exist_ok=True)
            return str(path / "queue.db")
        except OSError:
            continue
    return str(Path.cwd() / "queue.db")


@dataclass
class Channel:
    """一个 UMO 的运行状态（只在内存里，重启即清空）。"""

    umo: str
    pending: list[tuple[str, str]] = field(default_factory=list)
    recent: list[tuple[str, str]] = field(default_factory=list)
    first_at: float = 0.0
    last_at: float = 0.0
    waiting: bool = False           # 有人正在等缓冲窗口
    busy: bool = False              # 有人正在等模型返回
    detecting: bool = False         # 正在等判断模型返回
    forced_hit: bool = False        # 判定期间有人 @ 了它
    enabled: bool = True            # /gate off 后为 False
    prob: float | None = None       # /gate prob 的临时覆盖
    last_reply_at: float = 0.0
    images: list[tuple[float, str]] = field(default_factory=list)  # (时间, 原图引用)
    audios: list[tuple[float, str, str]] = field(default_factory=list)  # (时间, 发送者, 音频引用)
    # 改图三步：先说改图 → 发图 → 提要求，三个齐了才动手
    edit_wait_at: float = 0.0
    edit_wait_uid: str = ""
    edit_wait_note: str = ""
    edit_need: str = ""
    edit_image: str = ""
    edit_image_at: float = 0.0
    msg_times: deque = field(default_factory=deque)   # 最近消息时间，算密度
    since_reply: int = 0                              # 距上次回复过了几条
    search_memo: str = ""                            # 上一次检索结果，短时间内复用
    search_at: float = 0.0
    last_sender_uid: str = ""                         # 这批消息最后一条的发送者
    memory: dict | None = None                        # 长期记忆（成员+话题）
    mem_loaded: bool = False
    mem_since: int = 0                                # 自上次更新记忆后攒了几条
    new_msg: asyncio.Event = field(default_factory=asyncio.Event)
    msg_seq: int = 0                                  # 消息自增编号
    reply_times: deque = field(default_factory=deque)  # 最近发言时间
    pending_ids: list = field(default_factory=list)   # 与 pending 一一对应
    pending_uids: list = field(default_factory=list)
    recent_ids: list = field(default_factory=list)    # 与 recent 一一对应
    recent_uids: list = field(default_factory=list)
    pack_rounds: dict = field(default_factory=dict)   # msg_id -> [轮次]
    batch_text: str = ""                              # 这一批消息的纯文本，判断「有没有人要图」
    summon_at: float = 0.0                            # 上次角色召唤时间（冷却用）
    summon_note: str = ""                             # 这一轮要注入的召唤提示
    summon_note_at: float = 0.0
    summon_note_id: int = 0                           # 哪条消息触发的，防止串到别的轮
    rounds: list = field(default_factory=list)        # 最近若干轮记录
    last_state: dict = field(default_factory=dict)    # 状态快照
    last_error: str = ""
    last_platform_id: str = ""
    self_id: str = ""                                 # 机器人自身在本平台的 ID
    msglog: deque = field(default_factory=deque)      # 所有收到的消息（含未回复）


class ReplyGate(Star):
    """群聊回复闸门（外接模型 + 模型判断闸门 + 队列）。"""

    def __init__(self, context: Context, config: dict | None = None):
        super().__init__(context)
        self._base_cfg = _flatten(config or {})  # 面板原始值（白名单以它为准）
        self._raw_cfg = dict(self._base_cfg)     # 原始配置，保存预设用
        self.cfg = Config(self._raw_cfg)
        self.channels: dict[str, Channel] = {}
        self.queue = QueueStore(queue_db_path(PLUGIN_DIR))
        self._seen_umos: set[str] = set()
        self._members: dict[str, str] = {}      # uid -> 最近一次昵称
        self._notice_at: dict[str, float] = {}  # 超载提示限频
        self._queue_cached = 0
        self._queue_at = 0.0
        self._ai_override: bool | None = None   # /gate ai on|off 的临时覆盖
        self._active_override: float | None = None  # /gate active 的临时覆盖
        self._img_cache: dict[str, str] = {}    # 图片描述缓存（ref hash -> 描述）
        self._voice_cache: dict[str, str] = {}  # 语音转写缓存（音频 sha1 -> 文本）
        self._sig_cache: dict[type, tuple[set[str], bool]] = {}
        self._inflight = 0
        self._last_provider_label = ""
        self._alert_at = 0.0                    # 私聊告警限频
        self._last_failed = False               # 上一轮是否超时/报错
        self._last_error = ""                   # 具体的失败原因
        self._image_jobs: dict[str, float] = {}   # 生图任务：prompt -> 开始时间
        self._tpl_cache: list[pathlib.Path] = []  # 表情包模板（目录扫描结果）
        self._tpl_at = 0.0
        self._sticker_tags_cache: list[str] = []  # 表情库可用标签缓存
        self._sticker_tags_at = 0.0
        self._last_sticker_path: dict[str, str] = {}  # umo -> 上次发的表情路径
        self._layout_cache: dict[str, tuple[float, dict]] = {}
        self._tool_logged: set[str] = set()
        self._dbg_buf: deque = deque(maxlen=400)   # 后台追踪：真发给模型的东西
        self._dbg_seq = 0
        self._dbg_rev = 0
        self._global_notes: list[str] = []      # 全局永久记忆（不随聊天滚动清空）
        self._group_names: dict[str, str] = {}  # umo -> 群名/会话显示名
        self._group_name_tried: set[str] = set()
        self._avatars: dict[str, dict] = {}     # uid -> 头像索引元数据
        self._bot_uid: str = ""                 # 最近观察到的机器人自身 self_id
        self._avatar_sync_at: float = 0.0       # 上次微信 head_image.db 同步时间戳
        self._avatar_syncing: bool = False
        self._avatar_last_sync: dict = {}
        self._active_preset = ""                # 当前生效的预设名
        self._started_at = time.time()
        self._rng = random.random
        self._clock = time.monotonic
        self._log = getattr(self, "logger", None) or _api_logger
        if context is not None and hasattr(context, "register_web_api"):
            for route, handler, methods, desc in (
                (f"/{PLUGIN_DIR}/memory/list", self.api_memory_list, ["GET"], "记忆列表"),
                (f"/{PLUGIN_DIR}/memory/save", self.api_memory_save, ["POST"], "保存记忆"),
                (f"/{PLUGIN_DIR}/memory/clear", self.api_memory_clear, ["POST"], "清空记忆"),
                (f"/{PLUGIN_DIR}/memory/global", self.api_global_notes_get, ["GET"], "全局永久记忆"),
                (f"/{PLUGIN_DIR}/memory/global/save", self.api_global_notes_save, ["POST"], "保存全局永久记忆"),
                (f"/{PLUGIN_DIR}/session/rename", self.api_session_rename, ["POST"], "设置会话名称"),
                (f"/{PLUGIN_DIR}/avatars/list", self.api_avatars_list, ["GET"], "用户头像列表"),
                (f"/{PLUGIN_DIR}/avatars/image", self.api_avatars_image, ["GET"], "获取用户头像图片"),
                (f"/{PLUGIN_DIR}/avatars/upload", self.api_avatars_upload, ["POST"], "上传用户头像"),
                (f"/{PLUGIN_DIR}/avatars/update", self.api_avatars_update, ["POST"], "更新头像备注"),
                (f"/{PLUGIN_DIR}/avatars/delete", self.api_avatars_delete, ["POST"], "删除用户头像"),
                (f"/{PLUGIN_DIR}/avatars/sync", self.api_avatars_sync, ["POST"], "同步微信头像库"),
                (f"/{PLUGIN_DIR}/preset/list", self.api_preset_list, ["GET"], "预设列表"),
                (f"/{PLUGIN_DIR}/preset/save", self.api_preset_save, ["POST"], "保存预设"),
                (f"/{PLUGIN_DIR}/preset/load", self.api_preset_load, ["POST"], "加载预设"),
                (f"/{PLUGIN_DIR}/preset/del", self.api_preset_del, ["POST"], "删除预设"),
                (f"/{PLUGIN_DIR}/preset/reset", self.api_preset_reset, ["POST"], "恢复面板配置"),
                (f"/{PLUGIN_DIR}/preset/export", self.api_preset_export, ["GET"], "导出预设"),
                (f"/{PLUGIN_DIR}/preset/import", self.api_preset_import, ["POST"], "导入预设"),
                (f"/{PLUGIN_DIR}/status", self.api_status, ["GET"], "运行状态"),
                (f"/{PLUGIN_DIR}/sessions", self.api_sessions, ["GET"], "会话列表"),
                (f"/{PLUGIN_DIR}/rounds", self.api_rounds, ["GET"], "对话回溯"),
                (f"/{PLUGIN_DIR}/queue", self.api_queue, ["GET"], "队列内容"),
                (f"/{PLUGIN_DIR}/queue/clear", self.api_queue_clear, ["POST"], "清空队列"),
                (f"/{PLUGIN_DIR}/trace", self.api_trace, ["GET"], "后台追踪"),
                (f"/{PLUGIN_DIR}/trace/clear", self.api_trace_clear, ["POST"], "清空追踪"),
            ):
                try:
                    context.register_web_api(route, handler, methods, desc)
                except Exception as exc:  # noqa: BLE001
                    self._log.warning("reply_gate 注册接口失败 %s：%s", route, exc)

    # ------------------------------------------------------------------ 生命周期与预设
    def _preset_cfg(self, cfg: dict) -> dict:
        """合并预设配置：缺失的新增配置项沿用面板当前值，保留面板白名单与密钥。"""
        out = dict(self._base_cfg)
        out.update(_flatten(cfg or {}))
        base_wl = self._base_cfg.get("umo_whitelist")
        if isinstance(base_wl, list):
            out["umo_whitelist"] = list(base_wl)
        for sk in _SECRET_KEYS:
            if not out.get(sk) and self._base_cfg.get(sk):
                out[sk] = self._base_cfg[sk]
        return out

    @staticmethod
    def _strip_secrets(cfg: dict) -> dict:
        """导出预设时剥离明文 API Key，防止分享配置时泄露密钥。"""
        return {k: v for k, v in _flatten(cfg or {}).items()
                if k not in _SECRET_KEYS}

    def _restore_base_cfg(self) -> None:
        self._raw_cfg = dict(self._base_cfg)
        self.cfg = Config(self._raw_cfg)

    async def initialize(self) -> None:
        try:
            active = await self.queue.get_meta("active_preset")
        except Exception:  # noqa: BLE001
            active = None
        if active:
            data = await self.queue.get_preset(active)
            if data:
                try:
                    self._raw_cfg = self._preset_cfg(json.loads(data))
                    self.cfg = Config(self._raw_cfg)
                    self._active_preset = active
                    self._log.info("reply_gate 已载入预设：%s", active)
                except Exception:  # noqa: BLE001
                    self._log.warning("reply_gate 预设「%s」损坏，用当前配置", active)
        try:
            raw_notes = await self.queue.get_meta("global_notes")
            if raw_notes:
                parsed = json.loads(raw_notes)
                if isinstance(parsed, list):
                    self._global_notes = self._clean_global_notes(parsed)
        except Exception:  # noqa: BLE001
            self._global_notes = []
        try:
            raw_gnames = await self.queue.get_meta("group_names")
            if raw_gnames:
                parsed_g = json.loads(raw_gnames)
                if isinstance(parsed_g, dict):
                    self._group_names = {
                        str(k): str(v).strip()[:40]
                        for k, v in parsed_g.items()
                        if str(k).strip() and str(v).strip()
                    }
        except Exception:  # noqa: BLE001
            self._group_names = {}
        try:
            raw_av = await self.queue.get_meta("avatars")
            if raw_av:
                parsed_av = json.loads(raw_av)
                if isinstance(parsed_av, dict):
                    self._avatars = {
                        str(k): dict(v)
                        for k, v in parsed_av.items()
                        if str(k).strip() and isinstance(v, dict)
                    }
        except Exception:  # noqa: BLE001
            self._avatars = {}
        self._scan_avatar_dir()
        await self._sync_astrbot_umo_aliases()
        c = self.cfg
        self._log.info(
            "reply_gate v%s 已加载 | p=%.3f quiet=%.1fs maxWait=%.1fs timeout=%.0fs "
            "gap=%.0fs 并发上限=%d 管理员=%d人 会话=%s 昵称=%s",
            PLUGIN_VERSION, c.probability, c.quiet, c.max_wait, c.timeout,
            c.min_gap, c.max_concurrent, len(c.admins),
            c.whitelist or ["(空)"], c.bot_names,
        )
        if not c.system_prompt:
            self._log.info("reply_gate 使用内置人设卡（%d 字符）", len(PERSONA))
        else:
            self._log.info("reply_gate 使用配置里的人设卡（%d 字符）",
                           len(c.system_prompt))
        split = (f"分段=开（{c.split_mode}，≤{c.split_max_parts} 段，"
                 f"间隔 {c.split_delay:.1f}s）" if c.split_enabled else "分段=关")
        self._log.info("reply_gate %s | 私聊=%s | 代@=%s | @概率=%.2f",
                       split, "开" if c.enable_private else "关",
                       "开" if c.mention_command else "关",
                       c.at_probability)
        if c.ai_use_astrbot_tools:
            names: list[str] = []
            try:
                mgr = self.context.get_llm_tool_manager()
                names = [getattr(t, "name", "?") for t in mgr.func_list]
            except Exception as exc:  # noqa: BLE001
                self._log.warning("reply_gate 取工具管理器失败：%s", exc)
            self._log.info("reply_gate 工具管理器里的工具：%s", names)
            self._log.info("reply_gate 工具调用：开（按关键词挑：%s）",
                           c.ai_tool_keywords)
        if not c.admins:
            self._log.warning("reply_gate 没有配置管理员，所有人都按普通群友处理。")
        private_umos = [u for u in c.whitelist if "FriendMessage" in u]
        if private_umos and not c.enable_private:
            self._log.warning(
                "reply_gate 白名单里有私聊会话（%s），但「私聊生效」是关的，"
                "私聊不会走插件。如需生效请在「① 会话与身份」中打开。",
                private_umos[0],
            )
        if self.queue.ok:
            await self.queue.prune(c.queue_ttl)
            self._log.info("reply_gate 队列库：%s（当前 %d/%d）",
                           self.queue.path, await self.queue.count(), c.queue_max)
        else:
            self._log.error("reply_gate 队列库不可用，超载保护失效。")

        if self._ai_on:
            endpoint = self._endpoint()
            if not endpoint:
                self._log.error("reply_gate AI 板块开着，但没配 ai_api_base。")
            elif not c.ai_api_key:
                self._log.warning("reply_gate AI 板块开着，但没配 ai_api_key（会 401）。")
            elif not c.ai_model:
                self._log.error("reply_gate AI 板块开着，但没配 ai_model。")
            else:
                self._log.info(
                    "reply_gate AI 板块：%s @ %s | 温度=%.2f | 抽样=%.2f | 上下文=%d条 | key=%s",
                    c.ai_model, endpoint, c.ai_temperature, c.ai_sample,
                    c.ai_context_lines, self._mask(c.ai_api_key),
                )
            if c.ai_disable_thinking:
                self._log.info("reply_gate 深思模式：关闭（thinking=disabled）")
            if c.ai_image_gate:
                self._log.info(
                    "reply_gate 图片：每张先转写；图门再判断要不要把原图给模型")
            elif c.ai_vision_passthrough:
                self._log.info(
                    "reply_gate 图片：转写 + 原图直传（最多 %d 张/条）",
                    c.ai_vision_max_images,
                )
            elif c.ai_vision_enabled:
                self._log.info(
                    "reply_gate 图片：只转写 %s（detail=%s），原图不给模型",
                    c.ai_vision_model or c.ai_model, c.ai_vision_detail,
                )
            else:
                self._log.info("reply_gate 图片：只给 [图片] 占位")
            self._log.info("reply_gate 判断闸门：开启（语境判断，只读，只认 Y/N）")
        else:
            self._log.info("reply_gate AI 板块：关闭 → 走常规板块"
                           "（probability=%.2f，昵称=%s）", c.probability, c.bot_names)

        if c.ai_voice_enabled:
            if c.ai_voice_passthrough:
                self._log.info(
                    "reply_gate 语音理解：原生直传（跳过转写，单轮最多 %d 段音频发给主模型）",
                    c.ai_voice_max_count,
                )
            else:
                self._log.info("reply_gate 语音转写：开（模式=%s）", c.ai_voice_mode)
        else:
            self._log.info("reply_gate 语音理解：关（只保留 [语音] 占位）")
        if c.avatar_enabled:
            sync_mode, _sync_src = self._avatar_sync_mode()
            self._log.info("reply_gate 用户头像识别：开（模式=%s，已索引 %d 个，同步=%s，目录=%s）",
                           c.avatar_mode, len(self._avatars), sync_mode, self._avatar_dir())
            if sync_mode != "none" and c.avatar_wechat_sync_minutes > 0:
                asyncio.create_task(self._sync_wechat_avatars(force=False))
        if c.image_gen_enabled:
            self._log.info(
                "reply_gate 生图：%s @ %s | %s | 生图由%s",
                c.image_gen_model, c.image_gen_api_base, c.image_gen_size,
                "触发词直接生成（旧逻辑）" if c.image_gen_trigger_direct
                else "模型自己决定（写 [生图:…]）",
            )
            if c.image_gen_edit_enabled:
                self._log.info("reply_gate 改图：开（模型写 [改图:…] 才调，30-60 秒）")
        if c.sticker_template_enabled:
            self._log.info("reply_gate 表情包模板：%d 个（%s）",
                           len(self._templates(refresh=True)),
                           self._template_dir())

        # 注意：不要在 initialize() 里读 provider——那时 provider_manager 还没初始化，
        # 拿到的是全局兜底实例，和 /provider 显示的当前会话模型可能不一致。
        # 真正的模型在每次回复时读取并打印（见 _generate）。

    async def terminate(self) -> None:
        self.channels.clear()
        self._log.info("reply_gate 已卸载。")

    # ------------------------------------------------------------------ 入口
    @filter.event_message_type(filter.EventMessageType.ALL, priority=100)
    async def on_message(self, event: AstrMessageEvent):
        """所有消息的唯一决策点。命中就回，没命中就静默吞掉（不让内置管线再回一次）。"""
        umo = event.unified_msg_origin
        if not self._in_scope(event, umo):
            return

        ch = self._channel(umo)
        self._maybe_resolve_group_name(event, umo)
        if hasattr(event, "get_self_id"):
            try:
                sid = str(event.get_self_id() or "").strip()
            except Exception:  # noqa: BLE001
                sid = ""
            if sid:
                ch.self_id = sid
                if sid != self._bot_uid:
                    self._bot_uid = sid
        text = (event.message_str or "").strip()
        # 平台可能把开头的机器人名字（唤醒词）吃掉，用原始文本补回来
        raw_text = self._raw_text(event)
        if raw_text and text and raw_text != text and raw_text.endswith(text):
            head = raw_text[: len(raw_text) - len(text)].strip().lstrip("@＠:： ")
            if head and head in self.cfg.bot_names:
                text = raw_text
        voice_refs = self._voice_refs(event) if self.cfg.ai_voice_enabled else []
        if not text:                    # 纯图片/表情/At/语音：用 [图片]/[语音] 之类的占位进上下文
            text = self._outline(event)
        if not text and voice_refs:
            text = "[语音]"
        if not text:
            event.stop_event()
            return

        # 图片：先统一转成文字进记录（便宜），原图先存着；
        # 到底要不要把原图交给回复模型，等这一轮打包时再判断。
        raw_refs = self._raw_image_refs(event)
        if raw_refs:
            if self.cfg.ai_vision_passthrough or self.cfg.ai_image_gate:
                now = self._clock()
                ch.images.extend((now, ref) for ref in raw_refs)
                del ch.images[:-8]                   # 先按数量兜个底
            if self.cfg.ai_vision_enabled:
                refs = self._image_refs(event)
                if refs:
                    descs = await self._describe_images(refs, umo=ch.umo)
                    if descs:
                        text = self._merge_desc(text, descs)

        # 语音：开启「原生语音直传」时跳过转写，缓存音频 data URL 直传给多模态主模型；
        # 否则收到 Record 语音组件时先转成文字进上下文（支持 DeepSeek ASR / Whisper / 多模态音频 / AstrBot STT）。
        if self.cfg.ai_voice_enabled:
            if voice_refs:
                if self.cfg.ai_voice_passthrough:
                    await self._cache_voice_refs(
                        ch, self._name(event), voice_refs, umo=ch.umo)
                    if "[语音]" not in text:
                        text = f"{text} [语音]".strip()
                else:
                    vtexts = await self._transcribe_voices(voice_refs, umo=ch.umo)
                    if vtexts:
                        text = self._merge_voice(text, vtexts)
            elif (not self.cfg.ai_voice_passthrough
                  and text.startswith("[语音]") and len(text) > 4
                  and not text.startswith("[语音][转写:")):
                # 兼容 AstrBot 内置 STT 已把 Record 转成明文并拼在 [语音] 后面的场景
                body = text[4:].strip()
                if body:
                    text = f"[语音][转写: {body}]"

        # 1) 指令识别：用「原始」文本。
        #    AstrBot 的唤醒前缀（常见就是 "/"）会把它从 event.message_str 里剥掉，
        #    所以不能只看 text，否则 /line 会变成 "line" 被当成聊天。
        cmd_text = self._raw_text(event) or text
        if cmd_text.startswith("/"):
            reply = await self._command(ch, event, cmd_text)
            if reply is _PASSTHROUGH:
                if self.cfg.passthrough:   # 让 AstrBot 内置指令（/reset 等）照常工作
                    return
                event.stop_event()
                return
            if reply:
                yield event.plain_result(reply)
            event.stop_event()
            return

        # 触发词识别用「原始文本」：唤醒前缀/@ 有时会把它吃掉
        probe = self._raw_text(event) or text
        if probe and text and probe.endswith(text):
            text_for_trigger = probe
        else:
            text_for_trigger = text
        core = text_for_trigger.strip()
        for name in self.cfg.bot_names:
            if not name:
                continue
            for prefix in (f"@{name}", f"＠{name}", name):
                if core.startswith(prefix):
                    core = core[len(prefix):]
                    break
            else:
                continue
            break
        # 平台有时把 @ 变成 [At:xxx] 占位，一并剥掉；语音转写同样剥掉壳以便命中昵称/触发词
        core = re.sub(r"^(?:\[At:[^\]]*\]|\[图片\])+", "", core).strip()
        if core.startswith("[语音][转写:") and core.endswith("]"):
            core = core[len("[语音][转写:"): -1].strip()
            for name in self.cfg.bot_names:
                if not name:
                    continue
                for prefix in (f"@{name}", f"＠{name}", name):
                    if core.startswith(prefix):
                        core = core[len(prefix):]
                        break
                else:
                    continue
                break
        core = core.lstrip("@＠ ：:，,。")

        # ---- 改图三步：先说改图 → 发图 → 提要求，三个齐了才动手
        if self.cfg.image_gen_edit_enabled:
            step = self._edit_step(ch, event, text_for_trigger, raw_refs)
            if step == "wait":
                self._record_incoming(ch, event, text)
                event.stop_event()
                return
            if step == "go":
                need = ch.edit_need[:200]
                src = await self._to_local_file(ch.edit_image)
                self._clear_edit_wait(ch)
                ch.images.clear()          # 别再带进下一轮
                if not src:
                    self._log.warning("reply_gate 改图：原图取不到，走普通回复")
                else:
                    if self.cfg.image_gen_ack_enabled:
                        ack = self._image_ack(edit=True)
                        if ack:
                            yield event.plain_result(ack)
                    img = await self._gen_image_edit(need, src)
                    if img:
                        self._note(ch, "assistant", f"[改图：{need[:40]}]")
                        self._record_image_round(
                            ch, self._name(event), text,
                            str(event.get_sender_id() or ""), need)
                        ch.last_reply_at = self._clock()
                        ch.since_reply = 0
                        ch.reply_times.append(self._clock())
                        yield await self._image_reply(event, img)
                        event.stop_event()
                        return
                    self._log.warning("改图失败，走普通回复")

        # 触发词直接生图是旧逻辑。默认改成「模型自己决定」：
        # 回复里写 [生图:…] / [改图:…] / [表情包:…] 才动手。
        # AI 板块关着的时候没有模型可问，才回退到触发词。
        direct = self.cfg.image_gen_trigger_direct or not self._ai_on
        if self.cfg.image_gen_enabled and direct:
            self._log.debug("生图检查：text=%r core=%r", text[:40], core[:40])

        want_image = False
        if self.cfg.image_gen_enabled and direct:
            for trig in self.cfg.image_gen_triggers:
                if trig and core.startswith(trig):
                    want_image = True
                    break
        if not want_image and self.cfg.image_gen_enabled and direct:
            # 触发词不在开头时（比如前面还有别的话），退一步：出现在文本里也算
            for trig in self.cfg.image_gen_triggers:
                if trig and trig in text_for_trigger:
                    idx = text_for_trigger.find(trig)
                    rest = text_for_trigger[idx + len(trig):].strip(" ：:，,。")
                    if rest:
                        want_image = True
                        core = text_for_trigger[idx:]
                        self._log.info("生图触发（非开头命中）：%r", text[:40])
                    break
        if want_image and not (self._addressed(event, text)
                               or self._name_hit(text)):
            want_image = False          # 没叫它，生图请求交给正常流程（多半会被判 N）
        if self.cfg.image_gen_enabled and direct and not want_image \
                and any(tr and tr in text for tr in self.cfg.image_gen_triggers):
            self._log.info("生图未触发（没点名或已过闸门）：%r", text[:40])
        if self.cfg.image_gen_edit_enabled and direct and raw_refs:
            edit_prompt = self._edit_need_of(text_for_trigger, relaxed=True)
            if edit_prompt:
                self._log.info("reply_gate 改图请求：%s", edit_prompt[:40])
                if self.cfg.image_gen_ack_enabled:
                    ack = self._image_ack(edit=True)
                    if ack:
                        yield event.plain_result(ack)
                img = await self._gen_image_edit(edit_prompt, raw_refs[0])
                if img:
                    self._note(ch, "assistant", f"[改图：{edit_prompt[:40]}]")
                    self._record_image_round(
                        ch, self._name(event), text,
                        str(event.get_sender_id() or ""), edit_prompt)
                    ch.last_reply_at = self._clock()
                    ch.since_reply = 0
                    yield await self._image_reply(event, img)
                    event.stop_event()
                    return
                self._log.warning("改图失败，走普通回复")

        if want_image:
            for trig in self.cfg.image_gen_triggers:
                if trig and core.startswith(trig):
                    want = core[len(trig):].strip(" ：:，,。")
                    if want:
                        self._log.info("reply_gate 生图请求被点名触发：%s", want[:40])
                        if self.cfg.image_gen_ack_enabled:
                            ack = self._image_ack()
                            if ack:
                                yield event.plain_result(ack)
                        img = await self._gen_image(want)
                        if not img:
                            self._log.warning("生图失败，走普通回复：%r", want[:40])
                        if img:
                            self._note(ch, "assistant", f"[画了一张：{want[:40]}]")
                            self._record_image_round(
                                ch, self._name(event), text,
                                str(event.get_sender_id() or ""), want)
                            ch.last_reply_at = self._clock()
                            ch.since_reply = 0
                            ch.reply_times.append(self._clock())
                            yield await self._image_reply(event, img)
                            event.stop_event()
                            return
                    break

        if not ch.mem_loaded:
            ch.mem_loaded = True
            await self._load_memory(ch)
        name = self._record_incoming(ch, event, text)
        if self._summon_intent(text):
            ch.summon_note = self._summon_note_of(ch)
            ch.summon_note_at = self._clock()
            ch.summon_note_id = ch.msg_seq

        # 2) 串行锁：上一轮没回来就丢弃，不排队、不叠加
        if not ch.enabled or ch.busy:
            event.stop_event()
            return

        # 3) 窗口已经开了：这一串消息全部并入同一批，并刷新「安静」倒计时。
        if ch.waiting:
            ch.pending.append((name, text))
            ch.pending_ids.append(ch.msg_seq)
            ch.pending_uids.append(str(event.get_sender_id() or ""))
            ch.last_at = self._clock()
            ch.new_msg.set()
            event.stop_event()
            return

        # 3.5) 「帮我 @ 某人」：确定性指令，解析到人就立刻 @，不判断不抽样
        if self.cfg.mention_command:
            token = _MENTION_RE.search(text)
            if token:
                uid = self._resolve_member(ch, token.group(1))
                if uid:
                    self._log.info("reply_gate 代 @：%s", token.group(1))
                    self._note(ch, "assistant", f"@{token.group(1)}")
                    yield self._reply_result(event, uid, "")
                    event.stop_event()
                    return

        # 4) 本地信号 / 密度保底
        #    保底与 @ 是「或」：保底只清第二计数器，第一计数器（密度窗口）不动
        burst = self._burst(ch)
        hard = self._addressed(event, text)      # @ / 引用 / 私聊：硬点名
        if burst:
            ch.since_reply = 0
            self._log.info("reply_gate 密度保底触发（%s），第二计数器清零", burst)
        forced = bool(burst) or hard
        summon_now = bool(ch.summon_note) and ch.summon_note_id == ch.msg_seq \
            and (self._clock() - ch.summon_note_at) < 90
        if summon_now:
            forced = True
        hit = self._name_hit(text)               # 昵称命中
        line = (name, text)

        # 5) 正在判定：先攒着，等判定结果决定这批要不要
        if ch.detecting:
            ch.pending.append(line)
            ch.pending_ids.append(ch.msg_seq)
            ch.pending_uids.append(ch.last_sender_uid)
            ch.last_at = self._clock()
            ch.new_msg.set()
            if forced:
                ch.forced_hit = True
            event.stop_event()
            return

        # 6) 两个板块互斥：AI 板块按 ai_sample 抽样，常规板块按 probability 抽签
        if self._ai_on:
            if not forced and not hit:
                sample = (self.cfg.ai_sample_active if self._active(ch)
                          else self.cfg.ai_sample)
                if self._rng() >= sample:
                    event.stop_event()
                    return
        else:
            if not forced and not hit:
                prob = ch.prob if ch.prob is not None else self.cfg.probability
                if self._rng() >= prob:
                    event.stop_event()
                    return

        # 7) 队列超载：暂停所有新请求（先查队列，别白花一次判断）
        if await self._queue_full():
            if (forced or hit) and await self._notice_allowed(umo):
                yield event.plain_result(self.cfg.queue_overload_text)
            else:
                self._log.warning("reply_gate 队列超载，本次不开口。")
            event.stop_event()
            return

        # 8) 全局并发上限（多群同时触发时不叠加请求）
        if self.cfg.max_concurrent > 0 and self._inflight >= self.cfg.max_concurrent:
            self._log.info("reply_gate 全局并发已满（%d），本次不开口。", self._inflight)
            event.stop_event()
            return

        # 9) 判定：AI 板块交给 DeepSeek 语境判断；常规板块纯本地
        verdict_flag = "跳过"
        if self._ai_on and not forced:
            if ch.detecting:          # 期间别人抢先开始判定了 → 这条并入
                ch.pending.append(line)
                ch.pending_ids.append(ch.msg_seq)
                ch.pending_uids.append(ch.last_sender_uid)
                ch.last_at = self._clock()
                ch.new_msg.set()
                event.stop_event()
                return
            ch.detecting = True
            ch.forced_hit = False
            ch.pending.append(line)
            ch.pending_ids.append(ch.msg_seq)
            ch.pending_uids.append(ch.last_sender_uid)
            ch.last_at = self._clock()
            try:
                verdict = await self._detect(ch)
            finally:
                ch.detecting = False
            if verdict is None:
                # 判断挂了：昵称命中才算命中，其余按没说
                verdict = hit or ch.forced_hit
                self._log.warning("reply_gate 判断模型失败，回退本地判断=%s", verdict)
            if not verdict:
                if self._active(ch) and self._rng() < self.cfg.ai_active_bias:
                    self._log.info("reply_gate 活跃窗口内，N 翻成 Y 续个话")
                    verdict = True
                    verdict_flag = "Y(翻)"
                else:
                    self._clear_pending(ch)
                    event.stop_event()
                    return
            verdict_flag = verdict_flag if verdict_flag != "跳过" else "Y"
        else:
            ch.pending.append(line)
            ch.pending_ids.append(ch.msg_seq)
            ch.pending_uids.append(ch.last_sender_uid)

        # 10) 可选的最小间隔：保底也要守，硬点名（@ / 引用 / 私聊）不受限
        if self.cfg.min_gap > 0 and ch.last_reply_at and not hard:
            if self._clock() - ch.last_reply_at < self.cfg.min_gap:
                if burst:
                    self._log.info("reply_gate 保底被最小间隔挡住（%.0fs）",
                                   self.cfg.min_gap)
                self._clear_pending(ch)
                event.stop_event()
                return
        # 10.5) 刚回完的这一波尾巴不再开新窗口（内部节流，不占配置项）
        if not forced and self._cooling(ch):
            self._clear_pending(ch)
            event.stop_event()
            return
        ch.forced_hit = False

        if forced:
            self._log.info("reply_gate 被点名，直接开口：%s", text[:40])

        # 11) 开窗口：pending 里已经包含这一条（以及判定期间到达的）
        if ch.waiting:                # 判定期间已经有窗口开了，这条已经在 pending 里
            ch.new_msg.set()
            event.stop_event()
            return
        ch.first_at = ch.last_at = self._clock()
        ch.new_msg.set()
        ch.waiting = True
        released = False
        try:
            batch = await self._collect(ch)
            if not batch:
                return
            ch.batch_text = " ".join(t for _n, t in batch)
            now = self._clock()
            fresh = [(ts, ref) for ts, ref in ch.images
                     if now - ts <= self.cfg.ai_image_ttl]
            if len(fresh) < len(ch.images):
                self._log.info("reply_gate 丢弃 %d 张过期图片（>%.0fs）",
                               len(ch.images) - len(fresh), self.cfg.ai_image_ttl)
            images = [ref for _ts, ref in fresh[-self.cfg.ai_vision_max_images:]]
            ch.images = []
            img_count = len(images)

            audios: list[str] = []
            audio_note = ""
            if self.cfg.ai_voice_enabled and self.cfg.ai_voice_passthrough:
                fresh_aud = [(ts, sender, ref) for ts, sender, ref in ch.audios
                             if now - ts <= self.cfg.ai_image_ttl]
                if len(fresh_aud) < len(ch.audios):
                    self._log.info(
                        "reply_gate 丢弃 %d 段过期语音（>%.0fs）",
                        len(ch.audios) - len(fresh_aud), self.cfg.ai_image_ttl)
                picked_aud = fresh_aud[-self.cfg.ai_voice_max_count:]
                audios = [ref for _ts, _sender, ref in picked_aud]
                if picked_aud:
                    labels = [f"{i}. {sender}发来的语音"
                              for i, (_ts, sender, _ref) in enumerate(picked_aud, 1)]
                    audio_note = (
                        f"[本轮附带 {len(picked_aud)} 段原始语音（按顺序）："
                        f"{'；'.join(labels)}。请直接听取语音内容与语气自然回应，"
                        f"不要说“听不到语音”或要求对方发文字。]"
                    )
            ch.audios = []
            audio_count = len(audios)

            # 图片两步走：转写已经进上下文了；这里只决定要不要把原图给回复模型。
            # 图门开着就以图门为准；图门关着才看「原图直传」开关。
            if self.cfg.ai_image_gate:
                if not images:
                    gate_flag = "-"
                else:
                    gate_flag = "要"
                    useful = await self._image_useful(ch)
                    if not useful:
                        images = []
                        gate_flag = "不要"
                        self._log.info(
                            "reply_gate 这张图对回复没帮助：不带原图，转写仍留在上下文里",
                        )
            else:
                gate_flag = "直传" if self.cfg.ai_vision_passthrough else "关"
                if images and not self.cfg.ai_vision_passthrough:
                    images = []
            row = await self.queue.add(umo, name, text)
            self._queue_cached += 1
            ch.busy = True
            self._inflight += 1
            try:
                mem_updated = await self._maybe_update_memory(ch)
                memory_note = self._memory_note(ch)
                self._maybe_schedule_avatar_sync()
                avatar_items, avatar_note = await self._select_avatars(
                    ch, batch, base_img_count=len(images))
                if avatar_items:
                    images = list(images) + [p for _u, _n, p in avatar_items]
                    self._log.info(
                        "reply_gate 本轮附带头像（%d 张）：%s",
                        len(avatar_items),
                        "、".join(n for _u, n, _p in avatar_items),
                    )
                use_builtin = (self.cfg.ai_use_astrbot_tools
                               and self._builtin_tool_available(event))
                search_note, search_query = "", ""
                if use_builtin:
                    if img_count:
                        self._log.info("reply_gate 联网交给 AstrBot 工具，"
                                       "插件不再代搜（图）")
                else:
                    try:
                        # 规则就一条：原图真的进模型了，才先搜一次再回
                        force_search = (bool(images)
                                        and self.cfg.ai_search_on_image)
                        # 图检索词要现调一次模型，给足预算，别把搜索整个砍掉
                        budget = self.cfg.ai_search_budget
                        if force_search:
                            budget = max(budget, 25.0)
                        search_note, search_query = await asyncio.wait_for(
                            self._maybe_search(ch, batch, force=force_search,
                                               images=images),
                            timeout=budget,
                        )
                    except asyncio.TimeoutError:
                        search_note, search_query = "", ""
                        self._log.warning(
                            "reply_gate 检索超过 %.0fs 预算，跳过联网直接回",
                            self.cfg.ai_search_budget,
                        )
                mem_text = ("有" if memory_note else "无") + (
                    "(更新)" if mem_updated else "")
                batch_ids = list(getattr(ch, "_batch_ids", []) or [])
                packed_lines = []
                for i, (nm, tx) in enumerate(batch):
                    mid = batch_ids[i] if i < len(batch_ids) else 0
                    packed_lines.append(f"#{mid} {nm}: {tx}" if mid
                                        else f"{nm}: {tx}")
                self._dbg("pipe", "本轮打包", umo=umo, fields=[
                    ("消息", "\n".join(packed_lines)),
                    ("判断", verdict_flag),
                    ("图门", gate_flag + (f"（{img_count} 张原图）"
                                          if img_count else "")),
                    ("语音", f"直传 {audio_count} 段" if audio_count else "无"),
                    ("头像", "、".join(n for _u, n, _p in avatar_items)
                             if avatar_items else "无"),
                    ("检索", search_query or ("走 AstrBot 工具" if use_builtin
                                              else "无")),
                    ("记忆", mem_text),
                    ("上下文", f"最近 {len(ch.recent)} 条会带回模型"),
                ])
                active_now = self._active(ch)
                self._log.info(self._round_log([
                    ("判断", verdict_flag, verdict_flag != "跳过"),
                    ("点名", "是" if hard else "否", hard),
                    ("保底", "是" if burst else "否", bool(burst)),
                    ("活跃", "是" if active_now else "否", active_now),
                    ("识图", str(img_count), img_count > 0),
                    ("图门", gate_flag, gate_flag in ("要", "不要")),
                    ("语音直传", str(audio_count), audio_count > 0),
                    ("检索", (search_query or "-")[:12], bool(search_query)),
                    ("记忆", mem_text, bool(memory_note)),
                ]))
                summon_round = bool(
                    ch.summon_note and ch.summon_note_id
                    and ch.summon_note_id in batch_ids
                    and self._clock() - ch.summon_note_at < 90)
                if avatar_items and self.cfg.avatar_describe_enabled:
                    asyncio.create_task(
                        self._maybe_cache_avatar_descs(avatar_items, umo=umo))
                reply = await self._generate(ch, umo, batch, images,
                                             False, search_note, memory_note,
                                             event=event,
                                             avatar_note=avatar_note,
                                             audios=audios,
                                             audio_note=audio_note)
            finally:
                self._inflight -= 1
                ch.busy = False               # 超时/异常/取消都一定释放
            if not reply and self._last_failed:
                text = await self._fail_reply(ch, batch)
                ch.last_error = f"回复失败（{self._last_error or 'timeout'}）"
                if text:
                    self._note(ch, "assistant", text)
                    yield event.plain_result(text)
            md_urls = list(getattr(ch, "_md_urls", []) or [])
            ch._md_urls = []
            if reply or md_urls:
                if reply:
                    reply, img_reqs = self._take_image_markers(reply)
                else:
                    reply, img_reqs = "", []
                if md_urls:
                    img_reqs = ([{"kind": "url", "url": u} for u in md_urls]
                                + img_reqs)
                if img_reqs:
                    labels = []
                    for r in img_reqs:
                        if r.get("kind") == "meme":
                            cap = str(r.get("text") or "").strip()
                            label = str(r.get("template") or "任意")
                            if cap:
                                label += "|" + cap
                        else:
                            label = str(r.get("prompt") or r.get("url") or "?")
                        labels.append(label[:40])
                    self._log.info("reply_gate 模型要求配图：%s",
                                   "，".join(labels))
                # 表情模板单独掷一次概率：与发言概率、角色召唤分开计算。
                # 只拦 [表情包:…]，不影响 [生图]/[改图]/链接图。
                if img_reqs and any(r.get("kind") == "meme" for r in img_reqs):
                    if summon_round:
                        self._log.debug("reply_gate 角色召唤轮，表情模板不受概率限制")
                    elif self._rng() >= self.cfg.sticker_template_probability:
                        dropped = [r for r in img_reqs
                                   if r.get("kind") == "meme"]
                        img_reqs = [r for r in img_reqs
                                    if r.get("kind") != "meme"]
                        self._log.info(
                            "reply_gate 表情模板概率 %.2f 未命中，这次只发正文",
                            self.cfg.sticker_template_probability)
                        self._dbg(
                            "image", "表情包：概率跳过", status="warn",
                            fields=[("概率", f"{self.cfg.sticker_template_probability:.2f}"),
                                    ("模板", "，".join(
                                        str(r.get("template") or "任意")
                                        for r in dropped)[:60]),
                                    ("图上字", "，".join(
                                        str(r.get("text") or "")[:20]
                                        for r in dropped)[:60])],
                            text="表情模板概率未命中，正文照发、图不发")
                if not reply and not img_reqs:
                    # 只剩残标记/符号，没必要发一条空消息，也别写进上下文
                    self._log.info("reply_gate 正文只剩标记/符号，这一条不发")
                    await self.queue.remove(row)
                    self._queue_cached = max(0, self._queue_cached - 1)
                    ch.since_reply = 0
                    return
                ch.since_reply = 0        # 第一计数器不清，让密度窗口自然滑动
                await self.queue.remove(row)  # 回复成功才算「出队」
                self._queue_cached = max(0, self._queue_cached - 1)
                ch.last_reply_at = self._clock()
                self._note(ch, "assistant", reply or "[图片]")
                at_name, reply = self._strip_at_prefix(reply)
                at_uid = self._model_at_target(ch, at_name) if at_name else ""
                if not at_uid:
                    at_uid = await self._at_target(ch, reply)
                sticker_tag = None
                m = re.search(r"[\[［【]\s*表情(?:[:：]([^\]］】]{1,20}))?\s*[\]］】]", reply or "")
                if m:
                    sticker_tag = (m.group(1) or "").strip()
                    reply = (reply[:m.start()] + reply[m.end():]).strip()
                sticker_path = ""
                if sticker_tag is not None:
                    sticker_path = await self._sticker_pick(sticker_tag, umo=umo)
                    if sticker_path:
                        self._last_sticker_path[umo] = sticker_path
                        self._log.info("reply_gate 附一张表情：%s（标签 %s）",
                                       pathlib.Path(sticker_path).name,
                                       sticker_tag or "任意")
                    else:
                        self._log.info("reply_gate 想发表情（标签 %s）但库里没合适的",
                                       sticker_tag or "任意")

                too_dense = self._too_dense(ch)
                if self.cfg.split_enabled and not too_dense:
                    parts = await self._split(reply, umo=umo)
                else:
                    parts = [reply] if reply.strip() else []
                    if too_dense:
                        self._dbg("pipe", "分段：跳过", umo=umo,
                                  text="最近发言太密，这一轮并成一条发")
                parts = parts or ([reply] if reply.strip() else [])
                ch.reply_times.append(self._clock())
                if self.cfg.split_dense_seconds > 0:
                    while (ch.reply_times
                           and self._clock() - ch.reply_times[0]
                           > self.cfg.split_dense_seconds):
                        ch.reply_times.popleft()
                status = {
                    "judge": verdict_flag,
                    "hard": bool(hard),
                    "burst": burst or "",
                    "active": bool(self._active(ch)),
                    "active_left": int(max(
                        0.0, self._active_window()
                        - (self._clock() - ch.last_reply_at))) if ch.last_reply_at else 0,
                    "images": img_count,
                    "audios": audio_count,
                    "gate": gate_flag,
                    "search": search_query or "",
                    "memory": bool(memory_note),
                    "memory_since": ch.mem_since,
                    "queue": await self.queue.count(),
                    "since_reply": ch.since_reply,
                    "probability": ch.prob if ch.prob is not None else self.cfg.probability,
                    "sample": self.cfg.ai_sample,
                    "batch": len(batch),
                }
                self._record_round(ch, batch, reply, parts, status, at_uid)
                if len(parts) > 1:
                    self._log.info("reply_gate 分段发送：%d 条", len(parts))
                # 关键顺序：先 yield 让 RespondStage 把消息发出去，再 stop_event
                for index, part in enumerate(parts):
                    if index:
                        await asyncio.sleep(self.cfg.split_delay)
                    yield self._reply_result(
                        event, at_uid if index == 0 else "", part,
                        ch if index == 0 else None,
                        sticker_path if index == len(parts) - 1 else "")
                # 图放在文字后面：先出声，生成的图到了再补一条。
                # 生图要 30-90 秒，把窗口先放开，别让后面的消息陪它一起等
                # （这一轮的回复已经发完了，新消息该开新窗口就开）。
                if img_reqs:
                    ch.waiting = False
                    released = True
                limit = max(1, self.cfg.image_gen_max_per_reply)
                for req in img_reqs[:limit]:
                    if (req.get("kind") == "gen"
                            and not self.cfg.image_gen_spontaneous
                            and not self._asked_for_image(ch)):
                        self._log.info(
                            "reply_gate 模型想自己生图，但没人要图（开关关着），跳过")
                        continue
                    if self.cfg.image_gen_ack_enabled \
                            and self._image_will_call(req, images):
                        ack = self._image_ack(req.get("kind") == "edit")
                        if ack:
                            parts.append(f"[画图中] {ack}")
                            self._log.info("reply_gate 先回一句：%s", ack)
                            yield event.plain_result(ack)
                    made = await self._make_image(req, images, ch)
                    if not made:
                        continue
                    label = str(req.get("prompt") or req.get("template")
                                or "图片")[:40]
                    parts.append(f"[图片] {label}")
                    yield await self._image_reply(event, made)
        finally:
            if not released:              # 生图那一轮已经把窗口让出去了，别抢回来
                ch.waiting = False
            event.stop_event()                # 发完/失败之后都拦住内置管线

    @staticmethod
    def _clear_pending(ch: Channel) -> None:
        ch.pending.clear()
        ch.pending_ids.clear()
        ch.pending_uids.clear()
        ch.forced_hit = False

    # ------------------------------------------------------------------ 缓冲
    async def _collect(self, ch: Channel) -> list[tuple[str, str]]:
        """等到「安静 quiet 秒」或者「距首条满 max_wait 秒」，把攒的消息一次性取走。"""
        deadline = ch.first_at + self.cfg.max_wait
        while True:
            now = self._clock()
            if now >= deadline:
                break
            quiet_left = self.cfg.quiet - (now - ch.last_at)
            if quiet_left <= 0:
                break
            try:
                await asyncio.wait_for(ch.new_msg.wait(),
                                       timeout=min(quiet_left, deadline - now))
            except asyncio.TimeoutError:
                break
            ch.new_msg.clear()

        batch, ch.pending = ch.pending, []
        batch_ids, ch.pending_ids = ch.pending_ids, []
        batch_uids, ch.pending_uids = ch.pending_uids, []
        ch.new_msg.clear()
        ch._batch_ids = batch_ids
        ch._batch_uids = batch_uids
        return batch

    # ------------------------------------------------------------------ 队列
    async def _queue_full(self) -> bool:
        if self.cfg.queue_max <= 0:
            return False
        # 每条消息都查一次 sqlite 代价太大，2 秒内复用上次结果
        now = self._clock()
        if now - self._queue_at < 2.0:
            return self._queue_cached >= self.cfg.queue_max
        await self.queue.prune(self.cfg.queue_ttl)
        self._queue_cached = await self.queue.count()
        self._queue_at = now
        return self._queue_cached >= self.cfg.queue_max

    def _track(self, ch: Channel) -> None:
        now = self._clock()
        ch.msg_times.append(now)
        while ch.msg_times and now - ch.msg_times[0] > self.cfg.burst_window:
            ch.msg_times.popleft()
        ch.since_reply += 1

    def _burst(self, ch: Channel) -> str:
        """保底触发。hard=到阈值必回；prob=越热/越久，概率越高。"""
        if not self.cfg.burst_enabled:
            return ""
        density = len(ch.msg_times)
        if self.cfg.burst_mode == "hard":
            if density >= self.cfg.burst_count:
                return f"{self.cfg.burst_window:.0f}s 内 {density} 条"
            if (self.cfg.burst_since_reply
                    and ch.since_reply >= self.cfg.burst_since_reply):
                return f"距上次回复已 {ch.since_reply} 条"
            return ""
        # 概率模式：1 - e^(-x/阈值)，到阈值约 63%，两倍约 86%
        p_hot = 1 - math.exp(-density / max(1.0, self.cfg.burst_count))
        p_cold = (1 - math.exp(-ch.since_reply / max(1.0, self.cfg.burst_since_reply))
                  if self.cfg.burst_since_reply else 0.0)
        p = max(p_hot, p_cold)
        if p <= 0:
            return ""
        if self._rng() < p:
            return f"概率 {p:.0%}（{density} 条 / 未回 {ch.since_reply}）"
        return ""

    def _active_window(self) -> float:
        if self._active_override is not None:
            return self._active_override
        return self.cfg.ai_active_window

    def _active(self, ch: Channel) -> bool:
        """刚发过言的一段时间内算活跃，过了就回落到平常。"""
        window = self._active_window()
        if window <= 0 or not ch.last_reply_at:
            return False
        return (self._clock() - ch.last_reply_at) < window

    def _cooling(self, ch: Channel) -> bool:
        """刚回完 quiet 秒内的尾巴消息不再开新窗口。"""
        if not ch.last_reply_at or self.cfg.quiet <= 0:
            return False
        return (self._clock() - ch.last_reply_at) < self.cfg.quiet

    async def _notice_allowed(self, umo: str) -> bool:
        now = self._clock()
        if now - self._notice_at.get(umo, 0.0) < _NOTICE_GAP:
            return False
        self._notice_at[umo] = now
        return True

    # ------------------------------------------------------------------ 后台追踪
    def _dbg(self, kind: str, title: str, *, umo: str = "",
             status: str = "ok", elapsed: int = 0,
             fields: list[tuple[str, str]] | None = None,
             text: str = "") -> dict:
        """记一条「真发给模型什么、模型真回了什么」，管理页后台三栏用。

        kind: llm=回复模型 / image=生图模型 / pipe=DeepSeek 与管线处理。
        返回记录本体，调用中可以先建（status=run），拿到结果再用 _dbg_end 补全。
        """
        self._dbg_seq += 1
        rec = {
            "id": self._dbg_seq,
            "at": time.time(),
            "kind": kind,
            "title": str(title)[:80],
            "umo": umo or "",
            "status": status,
            "elapsed": int(elapsed),
            "text": str(text or "")[:6000],
            "fields": [{"k": str(k)[:40], "v": str(v)[:8000]}
                       for k, v in (fields or []) if v is not None],
        }
        self._dbg_buf.append(rec)
        self._dbg_rev += 1
        return rec

    def _dbg_end(self, rec: dict, *, status: str = "ok", elapsed: int = 0,
                 text: str | None = None,
                 extra: list[tuple[str, str]] | None = None) -> None:
        rec["status"] = status
        rec["elapsed"] = int(elapsed)
        if text is not None:
            rec["text"] = str(text)[:6000]
        for k, v in (extra or []):
            if v is not None:
                rec["fields"].append({"k": str(k)[:40], "v": str(v)[:8000]})
        self._dbg_rev += 1

    @staticmethod
    def _ms(started: float) -> int:
        return int((time.monotonic() - started) * 1000)

    def _resp_meta(self, resp) -> list[tuple[str, str]]:
        """把 LLMResponse 里除正文之外的料（工具调用/思考/错误）也摊出来。"""
        out: list[tuple[str, str]] = []
        names = getattr(resp, "tools_call_name", None)
        if names:
            args = getattr(resp, "tools_call_args", None)
            if isinstance(names, str):
                out.append(("工具调用", names + (f" {args}" if args else "")))
            else:
                try:
                    out.append(("工具调用", "\n".join(
                        f"{n}({json.dumps(a, ensure_ascii=False)[:300]})"
                        for n, a in zip(names, args or []))))
                except Exception:  # noqa: BLE001
                    out.append(("工具调用", str(names)))
        reasoning = getattr(resp, "reasoning_content", None)
        if reasoning:
            out.append(("思考", str(reasoning)[:2000]))
        if getattr(resp, "role", "") == "err":
            out.append(("错误", str(getattr(resp, "completion_text", ""))[:500]))
        return out

    # ------------------------------------------------------------------ 辅助 LLM 调用
    async def _call_aux_llm(
        self,
        title: str,
        system: str,
        user: str,
        *,
        umo: str = "",
        temperature: float = 0.0,
        timeout: float = 15.0,
        require_key: bool = False,
        fields: list[tuple[str, str]] | None = None,
        fallback_note: str = "",
    ) -> tuple[str | None, dict | None, int]:
        """统一封装判断模型的辅助调用（超时、状态检查、JSON 解析与后台追踪）。"""
        url = self._endpoint()
        if not url or not self.cfg.ai_model or (require_key and not self.cfg.ai_api_key):
            return None, None, 0
        payload = {
            "model": self.cfg.ai_model,
            "messages": [
                {"role": "system", "content": system},
                {"role": "user", "content": user},
            ],
            "temperature": round(temperature, 2),
        }
        payload.update(self._thinking())
        started = time.monotonic()
        rec = self._dbg(
            "pipe", title, umo=umo, status="run",
            fields=[("模型", self.cfg.ai_model)] + list(fields or [("输入", user)]),
        )
        fb = [("回退", fallback_note)] if fallback_note else []
        try:
            status, body = await asyncio.wait_for(
                self._post(url, payload, self._headers()),
                timeout=timeout,
            )
        except asyncio.TimeoutError:
            elapsed = self._ms(started)
            self._dbg_end(rec, status="err", elapsed=elapsed,
                          extra=[("错误", "超时")] + fb)
            return None, rec, elapsed
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001
            elapsed = self._ms(started)
            self._dbg_end(rec, status="err", elapsed=elapsed,
                          extra=[("错误", str(exc) or "调用失败")] + fb)
            return None, rec, elapsed

        elapsed = self._ms(started)
        if status != 200:
            self._log.warning("[aux:%s] HTTP %s %s", title, status, (body or "")[:200])
            self._dbg_end(rec, status="err", elapsed=elapsed,
                          extra=[("HTTP", f"{status} {(body or '')[:300]}")] + fb)
            return None, rec, elapsed
        try:
            data = json.loads(body)
        except (TypeError, ValueError):
            self._dbg_end(rec, status="err", elapsed=elapsed,
                          extra=[("错误", "返回不是 JSON")] + fb)
            return None, rec, elapsed
        return self._extract(data), rec, elapsed

    # ------------------------------------------------------------------ AI 板块：语境判断
    async def _detect(self, ch: Channel) -> bool | None:
        """True=该开口，False=别说话，None=调用失败。看的是最近几条上下文，不是单句。"""
        lines = [content for _role, content in
                 ch.recent[-(self.cfg.ai_context_lines + 1):]]
        if not lines:
            return None
        system = self._prompt("prompt_detect", DETECT_PROMPT).format(
            names="、".join(self.cfg.bot_names) or "机器人")
        input_text = "\n".join(lines)[-1600:]
        global_note = self._global_memory_note()
        if global_note:
            input_text = input_text + "\n\n" + global_note[:400]
        if (self.cfg.ai_voice_enabled and self.cfg.ai_voice_passthrough
                and ch.audios and any("[语音]" in ln for ln in lines[-3:])):
            input_text = (
                input_text
                + "\n\n（注：主回复模型支持原生听语音，以上未转写的 [语音] 若在当前语境下可能是对你说话、回应刚聊的话题或值得听一下，请判 Y 让主模型直接听）"
            )
        raw, rec, elapsed = await self._call_aux_llm(
            "语境判断 Y/N", system, input_text,
            umo=ch.umo, temperature=self.cfg.ai_temperature,
            timeout=min(self.cfg.timeout, 15.0),
            fields=[("输入", input_text), ("系统提示", system)],
        )
        if rec is None or (raw is None and rec["status"] == "err"):
            return None
        verdict = self._parse_verdict(raw)
        head = lines[-1][:30]
        if verdict is True:
            self._log.info("[deepseek]:[Y] %dms %s", elapsed, head)
            label = "Y（开口）"
        elif verdict is False:
            self._log.info("[deepseek]:[N] %dms %s", elapsed, head)
            label = "N（不开口）"
        else:
            self._log.warning("[deepseek]:[ERR] 无法解析：%r", (raw or "")[:40])
            label = "无法解析（按点名/失败回退）"
        self._dbg_end(rec, status="ok" if verdict is not None else "warn",
                      elapsed=elapsed, text=raw or "（空）",
                      extra=[("判定", label)])
        return verdict

    @staticmethod
    def _parse_verdict(text: str | None) -> bool | None:
        """模型只该回一个字母，但现实里什么都有，所以尽量宽松地解释。"""
        if not text:
            return None
        head = text.strip()[:20].strip(" \t\r\n:：。.，,").upper()
        if not head:
            return None
        if head[0] == "Y" or head.startswith(("是", "对", "真", "1")):
            return True
        if head[0] == "N" or head.startswith(("不", "否", "错", "0", "没")):
            return False
        # 兜底：整段很短且只出现一种字母
        short = text.strip().upper()
        if len(short) <= 10:
            if "Y" in short and "N" not in short:
                return True
            if "N" in short and "Y" not in short:
                return False
        return None

    async def _generate(self, ch: Channel, umo: str,
                        batch: list[tuple[str, str]],
                        images: list[str] | None = None,
                        drop_history: bool = False,
                        search_note: str = "",
                        memory_note: str = "",
                        event: AstrMessageEvent | None = None,
                        avatar_note: str = "",
                        audios: list[str] | None = None,
                        audio_note: str = "") -> str | None:
        """回复走 AstrBot 内置模型（和轻量版一致），只有判断才走 DeepSeek。"""
        provider = await self._provider(umo)
        if provider is None:
            self._log.error("reply_gate 没有可用的对话模型，本轮放弃。")
            return None
        label = self._provider_label(provider)
        if label != self._last_provider_label:
            self._last_provider_label = label
            self._log.info("reply_gate 本轮回复模型：%s", label)

        if not search_note and self.cfg.ai_search_memo > 0 and ch.search_memo:
            if self._clock() - ch.search_at <= self.cfg.ai_search_memo:
                search_note = "[上次检索结果，仍在有效期内]\n" + ch.search_memo
        prompt = self._render(batch, getattr(ch, "_batch_ids", None))
        # 检索结果放最前（事实依据），记忆放最后（离生成近，更容易被参考），
        # 两者都在最后一条 user 消息里，system + 历史的前缀缓存不受影响。
        if search_note:
            prompt = search_note + "\n\n" + prompt
        template_note = self._template_note()
        if template_note:
            prompt = prompt + "\n\n" + template_note
        sticker_note = self._sticker_note()
        if sticker_note:
            prompt = prompt + "\n\n" + sticker_note
        if memory_note:
            prompt = prompt + "\n\n" + memory_note
        global_note = self._global_memory_note()
        if global_note:
            prompt = prompt + "\n\n" + global_note
        if avatar_note:
            prompt = prompt + "\n\n" + avatar_note
        if audio_note:
            prompt = prompt + "\n\n" + audio_note
        # 召唤提示只跟着触发它的那条消息走，别串到别的轮
        if (ch.summon_note and ch.summon_note_id
                and ch.summon_note_id in (getattr(ch, "_batch_ids", None) or [])
                and self._clock() - ch.summon_note_at < 90):
            prompt = prompt + "\n\n" + ch.summon_note
            ch.summon_note = ""
        if drop_history:
            contexts, ctx_ids = [], []
        else:
            contexts, ctx_ids = self._contexts(ch, len(batch))
        ch._ctx_ids = ctx_ids
        system = (self.cfg.system_prompt or PERSONA) + self._format_hint()

        try:
            resp = await asyncio.wait_for(
                self._invoke(provider, prompt, contexts, system,
                             images or [], event=event, use_tools=True,
                             purpose="回复", umo=umo, audios=audios or []),
                timeout=self.cfg.timeout,
            )
        except asyncio.TimeoutError:
            self._log.warning("reply_gate 模型 %.0fs 超时，丢弃本轮，锁已释放。",
                              self.cfg.timeout)
            self._last_failed = True
            self._last_error = "timeout"
            return None
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 - 任何异常都不能吃掉会话锁
            self._log.error("reply_gate 调用模型失败：%s", exc)
            self._last_failed = True
            self._last_error = str(exc)[:120] or "call_failed"
            return None

        if getattr(resp, "role", "") == "err":
            text = str(getattr(resp, "completion_text", ""))[:200]
            self._log.error("reply_gate 模型返回错误响应：%s", text)
            self._last_failed = True
            self._last_error = text[:120] or "upstream_error"
            return None
        raw_text = self._text_of(resp) or ""
        raw_text, target = self._take_re_marker(raw_text)
        ch._reply_target = target
        if target:
            self._log.info("reply_gate 模型声明回复目标：#%s", target)
        if self.cfg.ai_model_search:
            looked = await self._model_search(raw_text, ch, prompt, contexts,
                                              system, images or [],
                                              audios=audios or [])
            if looked:
                raw_text = looked
            # 兜底：模型要是还留着搜索标记，别发到群里
            raw_text = re.sub(
                r"[\[【]\s*(?:SEARCH|搜索)\s*[:：][^\]】]*[\]】]\s*",
                "", raw_text).strip()
        # 模型自己画图时会回 markdown 图片：先抠出来，再进 _clean，
        # 否则纯图片回复会被当成「内心戏」整条丢掉。
        raw_text, md_urls = self._take_markdown_images(raw_text)
        ch._md_urls = md_urls
        if md_urls:
            self._log.info("reply_gate 模型回复里带了 %d 个图片链接", len(md_urls))
        self._last_failed = False
        self._last_error = ""
        reply = self._clean(raw_text)
        if not reply:
            self._log.warning(
                "reply_gate 模型返回空/无效内容，跳过。原始：%r",
                (raw_text or "")[:120])
        return reply

    async def _model_search(self, text: str, ch: Channel, prompt: str,
                            contexts: list[dict], system: str,
                            images: list[str],
                            audios: list[str] | None = None) -> str:
        """模型如果只回了 [SEARCH: 词]，替它搜一次再让它回答。返回新文本。"""
        match = re.match(
            r"^\s*[\[【]?\s*(?:SEARCH|搜索)\s*[:：]\s*(.+?)\s*[\]】]?\s*[。.！!]*\s*$",
            text or "", re.IGNORECASE)
        if not match:
            return ""
        query = match.group(1).strip()[:60]
        if not query:
            return ""
        self._log.info("reply_gate 模型请求检索：%s", query)
        results = await self._web_search(query)
        if not results:
            self._dbg("pipe", "模型要检索", umo=ch.umo, status="err",
                      text="没有搜到结果", fields=[("检索词", query)])
            return ""
        lines = [f"[联网检索 · 关键词：{query}]"]
        for i, item in enumerate(results, 1):
            title = (item.get("title") or "").strip()[:60]
            summary = " ".join((item.get("summary") or "").split())[:180]
            lines.append(f"{i}. {title}：{summary}")
        lines.append("（以上是检索结果，据此直接回答；别念网址，不要再输出 [SEARCH:]）")
        note = "\n".join(lines)
        self._dbg("pipe", "模型要检索", umo=ch.umo,
                  fields=[("检索词", query), ("结果条数", len(results))],
                  text=note)
        ch.search_memo = note
        ch.search_at = self._clock()
        provider = await self._provider(ch.umo)
        if provider is None:
            return ""
        try:
            resp = await asyncio.wait_for(
                self._invoke(provider, note + "\n\n" + prompt,
                             contexts, system, images,
                             purpose="检索后重答", umo=ch.umo,
                             audios=audios or []),
                timeout=self.cfg.timeout,
            )
        except Exception:  # noqa: BLE001
            return ""
        return self._text_of(resp) or ""

    async def _provider(self, umo: str):
        try:
            getter = getattr(self.context, "get_using_provider_async", None)
            if getter is not None:
                return await getter(umo or None)
            return self.context.get_using_provider(umo or None)  # 老版本兜底
        except Exception as exc:  # noqa: BLE001
            self._log.error("reply_gate 获取模型失败：%s", exc)
            return None

    def _search_tool_set(self):
        """从 AstrBot 的工具管理器里挑「搜索类」工具，别的（shell/python）不要。"""
        if not self.cfg.ai_use_astrbot_tools:
            return None
        try:
            try:
                from astrbot.api import ToolSet
            except Exception:  # noqa: BLE001 - 老版本没有从 api 导出
                from astrbot.core.agent.tool import ToolSet

            mgr = self.context.get_llm_tool_manager()
            full = mgr.get_full_tool_set()
        except Exception as exc:  # noqa: BLE001
            self._log.debug("reply_gate 取 AstrBot 工具失败：%s", exc)
            return None
        keys = [k.lower() for k in self.cfg.ai_tool_keywords if k]
        picked = []
        for tool in full:
            name = (getattr(tool, "name", "") or "").lower()
            desc = (getattr(tool, "description", "") or "").lower()
            if any(k in name or k in desc for k in keys):
                picked.append(tool)
        if not picked:
            return None
        names = {t.name for t in picked}
        if names != self._tool_logged:
            self._tool_logged = names
            self._log.info("reply_gate 可用检索工具：%s", sorted(names))
        return ToolSet(picked)

    def _builtin_tool_available(self, event: AstrMessageEvent) -> bool:
        """AstrBot 自带网页搜索开着没（开着就把联网整个交给它的工具）。"""
        try:
            cfg = self.context.get_config(umo=event.unified_msg_origin) or {}
            prov = cfg.get("provider_settings", {}) if isinstance(cfg, dict) else {}
            return bool(prov.get("web_search"))
        except Exception:  # noqa: BLE001
            return False

    def _astrbot_search_tools(self, event: AstrMessageEvent):
        """AstrBot 内置的搜索工具（web_search_deepseek 等）不在插件工具管理器里，
        要按 provider_settings 现场组一个 ToolSet。返回 (ToolSet|None, 引用说明)。"""
        try:
            from astrbot.core.astr_agent_runtime.main_agent.web_search import (
                apply_web_search,
            )

            cfg = self.context.get_config(umo=event.unified_msg_origin) or {}
            prov = cfg.get("provider_settings", {}) if isinstance(cfg, dict) else {}
            if not prov.get("web_search"):
                return None, ""
            req = type("_Req", (), {"func_tool": None, "system_prompt": ""})()
            cite = apply_web_search(req, prov, event)
            if req.func_tool is None or req.func_tool.empty():
                return None, ""
            self._log.info("reply_gate AstrBot 内置搜索工具：%s",
                           [t.name for t in req.func_tool])
            return req.func_tool, cite or ""
        except Exception as exc:  # noqa: BLE001
            self._log.debug("reply_gate 取 AstrBot 内置搜索工具失败：%s", exc)
            return None, ""

    async def _invoke(self, provider, prompt: str,
                      contexts: list[dict], system: str,
                      images: list[str] | None = None,
                      event: AstrMessageEvent | None = None,
                      use_tools: bool = False,
                      purpose: str = "回复", umo: str = "",
                      audios: list[str] | None = None):
        """按 provider 的实际签名决定传哪些参数（各版本/各适配器差异很大）。"""
        ctx_text = "\n".join(
            f"[{c.get('role', '?')}] {c.get('content', '')}"
            for c in (contexts or []) if isinstance(c, dict))
        audio_list = [a for a in (audios or []) if a]
        audio_desc = (
            "\n".join(self._describe_ref(a) for a in audio_list)
            if audio_list else "（无）"
        )
        rec = self._dbg(
            "llm", purpose, umo=umo, status="run",
            fields=[("模型", self._provider_label(provider)),
                    ("输入", prompt),
                    ("历史上下文", ctx_text or "（无）"),
                    ("系统提示", system),
                    ("图片", "\n".join(images or []) or "（无）"),
                    ("语音", audio_desc)],
        )
        started = time.monotonic()
        try:
            resp = await self._invoke_once(
                provider, prompt, contexts, system, images, event,
                use_tools, rec, started, audios=audio_list)
        except asyncio.CancelledError:
            self._dbg_end(rec, status="err", elapsed=self._ms(started),
                          extra=[("错误", "调用被取消（超时或页面关掉了）")])
            raise
        except Exception as exc:  # noqa: BLE001
            self._dbg_end(rec, status="err", elapsed=self._ms(started),
                          extra=[("错误", f"{type(exc).__name__}: {exc}")])
            raise
        return resp

    @staticmethod
    def _accepts_kwarg(fn, arg_name: str) -> bool:
        try:
            for name, param in inspect.signature(fn).parameters.items():
                if param.kind is inspect.Parameter.VAR_KEYWORD or name == arg_name:
                    return True
            return False
        except (TypeError, ValueError):
            return False

    async def _invoke_once(self, provider, prompt, contexts, system, images,
                           event, use_tools, rec, started,
                           audios: list[str] | None = None):
        audio_list = [a for a in (audios or []) if a]
        if use_tools and event is not None:
            tools = self._search_tool_set()
            builtin, cite = self._astrbot_search_tools(event)
            if builtin is not None:
                if tools is None:
                    tools = builtin
                else:
                    tools.merge(builtin)
            if tools is not None:
                try:
                    provider_id = provider.meta().id
                except Exception:  # noqa: BLE001
                    provider_id = ""
                tool_fn = getattr(self.context, "tool_loop_agent", None)
                tool_has_audio = bool(
                    tool_fn and self._accepts_kwarg(tool_fn, "audio_urls"))
                if provider_id and (not audio_list or tool_has_audio):
                    try:
                        self._log.info("reply_gate 这一轮走工具调用（%d 个工具）",
                                       len(tools))
                        if cite:
                            system = system + cite
                            rec["fields"].append(
                                {"k": "引用提示（接在系统提示后）",
                                 "v": str(cite)[:8000]})
                        tool_names = [getattr(t, "name", "?") for t in tools]
                        t_kwargs: dict[str, Any] = {
                            "event": event,
                            "chat_provider_id": provider_id,
                            "prompt": prompt,
                            "image_urls": images or [],
                            "contexts": contexts,
                            "system_prompt": system,
                            "tools": tools,
                            "max_steps": 4,
                        }
                        if audio_list:
                            t_kwargs["audio_urls"] = audio_list
                        resp = await self.context.tool_loop_agent(**t_kwargs)
                        self._dbg_end(
                            rec, status=("err" if getattr(resp, "role", "") == "err"
                                         else "ok"),
                            elapsed=self._ms(started),
                            text=self._text_of(resp),
                            extra=[("调用方式", "tool_loop_agent"),
                                   ("工具", "、".join(tool_names))]
                                  + self._resp_meta(resp))
                        return resp
                    except Exception as exc:  # noqa: BLE001
                        self._log.warning(
                            "reply_gate 工具调用失败，回退普通调用：%s", exc)
                        rec["fields"].append(
                            {"k": "工具回退", "v": str(exc)[:300]})
                elif provider_id and audio_list and not tool_has_audio:
                    self._log.info(
                        "reply_gate tool_loop_agent 不支持 audio_urls，本轮改走 text_chat 直传语音")
        fn = provider.text_chat
        names, has_var_kw = self._signature(provider)

        kwargs: dict[str, Any] = {"prompt": prompt}
        if not names or has_var_kw or "system_prompt" in names:
            kwargs["system_prompt"] = system
        if contexts and (not names or has_var_kw or "contexts" in names):
            kwargs["contexts"] = contexts
        if images and (not names or has_var_kw or "image_urls" in names):
            kwargs["image_urls"] = images
        if audio_list:
            if not names or has_var_kw or "audio_urls" in names:
                kwargs["audio_urls"] = audio_list
            else:
                self._log.warning(
                    "reply_gate 当前回复模型 provider 不支持 audio_urls，已跳过语音直传（不支持原生音频时请关闭「主模型原生语音直传」）"
                )
                rec["fields"].append(
                    {"k": "语音提示", "v": "provider.text_chat 不支持 audio_urls，已跳过"})

        try:
            resp = await fn(**kwargs)
        except TypeError as exc:
            if "unexpected keyword" not in str(exc) or len(kwargs) == 1:
                raise
            self._log.warning("reply_gate text_chat 不接受 %s，降级为纯 prompt。",
                              sorted(kwargs))
            rec["fields"].append({"k": "降级", "v": f"text_chat 不接受 {sorted(kwargs)}"})
            resp = await fn(prompt=prompt)
        self._dbg_end(
            rec, status=("err" if getattr(resp, "role", "") == "err" else "ok"),
            elapsed=self._ms(started), text=self._text_of(resp),
            extra=[("调用方式", "text_chat")] + self._resp_meta(resp))
        return resp

    def _signature(self, provider) -> tuple[set[str], bool]:
        # 按 provider 的类型缓存（id(绑定方法) 会被 GC 复用，不能当 key）
        key = type(provider)
        cached = self._sig_cache.get(key)
        if cached is not None:
            return cached
        names: set[str] = set()
        has_var_kw = False
        try:
            for name, param in inspect.signature(provider.text_chat).parameters.items():
                if param.kind is inspect.Parameter.VAR_KEYWORD:
                    has_var_kw = True
                else:
                    names.add(name)
        except (TypeError, ValueError):
            pass
        self._sig_cache[key] = (names, has_var_kw)
        return names, has_var_kw

    @staticmethod
    def _provider_label(provider) -> str:
        # 带上 id，和 /provider 列表里的 `id (model)` 对得上
        try:
            meta = provider.meta()
            return (f"{getattr(meta, 'id', '?')} | "
                    f"{getattr(meta, 'type', '?')}/{getattr(meta, 'model', '?')}")
        except Exception:  # noqa: BLE001
            return provider.__class__.__name__

    @staticmethod
    def _text_of(resp) -> str:
        for attr in ("completion_text", "text"):
            value = getattr(resp, attr, None)
            if isinstance(value, str) and value.strip():
                return value
        chain = getattr(resp, "result_chain", None)
        if chain is not None and hasattr(chain, "get_plain_text"):
            try:
                return chain.get_plain_text()
            except Exception:  # noqa: BLE001
                pass
        return ""

    # ------------------------------------------------------------------ DeepSeek（只用来判断）
    def _endpoint(self) -> str:
        base = (self.cfg.ai_api_base or "").strip().rstrip("/")
        if not base:
            return ""
        if base.endswith("/chat/completions"):
            return base
        return base + "/chat/completions"

    async def _alert_admins(self, reason: str) -> None:
        """key 失效/欠费时私聊管理员，10 分钟内只发一次。"""
        now = time.monotonic()
        if now - self._alert_at < 600:
            return
        self._alert_at = now
        self._log.warning("reply_gate 告警：%s", reason)
        try:
            from astrbot.api.message_chain import MessageChain
        except Exception:  # noqa: BLE001
            return
        context = getattr(self, "context", None)
        if context is None:
            return
        text = (f"回复闸门出错了：{reason}\n"
                "请检查「② AI 语境判断」中的 API Key 与余额，恢复前仅 @ 和保底触发会回复。")
        for umo in self.cfg.whitelist:
            if "FriendMessage" not in umo:
                continue
            uid = umo.rsplit(":", 1)[-1]
            if self.cfg.admins and uid not in self.cfg.admins:
                continue
            try:
                await context.send_message(umo, MessageChain().message(text))
                self._log.info("reply_gate 已私聊告警：%s", umo)
            except Exception as exc:  # noqa: BLE001
                self._log.warning("reply_gate 私聊告警失败：%s", exc)

    @staticmethod
    def _mask(key: str) -> str:
        if len(key) <= 8:
            return "****"
        return f"{key[:4]}****{key[-4:]}"

    def _fail_line(self) -> str:
        """超时/报错时回一句，优先用列表里的随机话术。"""
        if self.cfg.fail_texts:
            return str(self._rng_choice(self.cfg.fail_texts))
        return self.cfg.fail_text

    async def _fail_reply(self, ch: Channel,
                          batch: list[tuple[str, str]]) -> str:
        """超时后让 AI 自己接一句（知道刚才那句没发出去），失败再退回固定话术。"""
        if self.cfg.fail_ai_enabled and self._ai_on and self.cfg.ai_api_key:
            text = await self._fail_by_ai(ch, batch)
            if text:
                self._log.info("reply_gate 超时后让 AI 接了一句：%s", text[:40])
                return text
        return self._fail_line()

    def _strip_bot_prefix(self, text: str) -> str:
        """剥离模型偶发输出的「机器人昵称: 」前缀。"""
        out = text or ""
        names = [re.escape(n) for n in self.cfg.bot_names if n]
        if not names:
            return out
        return re.sub(rf"^(?:{'|'.join(names)})\s*[:：]\s*", "", out, flags=re.I)

    async def _fail_by_ai(self, ch: Channel,
                          batch: list[tuple[str, str]]) -> str:
        system = ((self.cfg.system_prompt or PERSONA)
                  + self._identity_and_poke_hint()
                  + "\n\n" + self._prompt("prompt_fail", FAIL_PROMPT))
        lines = self._render(batch, getattr(ch, "_batch_ids", None))
        ctx = "\n".join(content for _role, content in
                        ch.recent[-(self.cfg.ai_context_lines + 1):])[-1200:]
        user = f"群聊最近：\n{ctx}\n\n刚才没回成的消息：\n{lines}"
        global_note = self._global_memory_note()
        if global_note:
            user = user + "\n\n" + global_note
        raw, rec, elapsed = await self._call_aux_llm(
            "超时接话", system, user,
            umo=ch.umo, temperature=0.9,
            timeout=min(self.cfg.timeout, 15.0),
            fields=[("群聊最近", ctx), ("没回成的消息", lines), ("系统提示", system)],
        )
        if rec is None or (raw is None and rec["status"] == "err"):
            return ""
        raw = (raw or "").strip()
        if not raw:
            self._dbg_end(rec, status="warn", elapsed=elapsed,
                          extra=[("结果", "空，回退固定话术")])
            return ""
        text = raw.splitlines()[0].strip().strip('"“”「」『』').strip()
        text = self._strip_bot_prefix(text).strip(" `*_")[:60]
        self._dbg_end(rec, status="ok", elapsed=elapsed,
                      text=text, extra=[("用途", "模型超时后接一句")])
        return text

    def _rng_choice(self, seq):
        return random.choice(seq)

    def _prompt(self, key: str, default: str) -> str:
        """配置里改过就用配置的，否则用内置（内置能吃到提示词缓存）。"""
        prompts = getattr(self.cfg, "prompts", None) or {}
        return prompts.get(key) or default

    def _identity_and_poke_hint(self) -> str:
        """机器人自身称呼与拍一拍动作对象说明，主回复与超时兜底共用。"""
        parts = [
            "\n\n【拍一拍规则】\n"
            "- 当消息出现「A 拍了拍 B + 后缀」（如“A 拍了拍 bot 然后被拍似了”“A 拍了拍 bot 被拍扁了”）时："
            "A 是动手拍人的人，B 才是被拍和承受后缀动作的对象；如果 B 是你，那么“被拍似/被拍扁/被摸头”等动作都是发生在你身上，不是 A 身上。"
        ]
        names = [n for n in self.cfg.bot_names if n]
        if names:
            parts.append(
                "\n\n【你的群内称呼】\n- 你在群里的昵称/称呼是："
                + "、".join(names)
                + "（群友 @ 这些名字、直接叫这些名字、或拍了拍这些名字时，对象都是你本人，回复时不要 @ 自己）。"
            )
        return "".join(parts)

    def _format_hint(self) -> str:
        """按当前开关拼格式提示：没开的功能不教模型写标记。"""
        parts = [FORMAT_HINT]
        names = [n for n in self.cfg.bot_names if n]
        if names:
            parts.append(
                "\n\n【你的群内称呼】\n- 你在群里的昵称/称呼是："
                + "、".join(names)
                + "（群友 @ 这些名字、直接叫这些名字、或拍了拍这些名字时，对象都是你本人，回复时不要 @ 自己）。"
            )
        if self.cfg.ai_search_enabled and self.cfg.ai_model_search:
            parts.append(HINT_MODEL_SEARCH)
        if self.cfg.sticker_enabled:
            parts.append(HINT_STICKER)
        if self.cfg.image_gen_enabled:
            body = HINT_IMAGE_GEN
            body += (HINT_IMAGE_SPONT if self.cfg.image_gen_spontaneous
                     else HINT_IMAGE_ASKED)
            if self.cfg.image_gen_edit_enabled:
                body += HINT_IMAGE_EDIT
            parts.append(body + HINT_IMAGE_TAIL)
        if self.cfg.sticker_template_enabled and self._templates():
            parts.append(HINT_TEMPLATE)
        return "".join(parts)

    def _thinking(self) -> dict:
        """DeepSeek 深思默认开启，开着时 temperature 不生效，判断还慢。"""
        return {"thinking": {"type": "disabled"}} if self.cfg.ai_disable_thinking else {}

    def _headers(self) -> dict[str, str]:
        headers = {"Content-Type": "application/json"}
        if self.cfg.ai_api_key:
            headers["Authorization"] = f"Bearer {self.cfg.ai_api_key}"
        return headers

    async def _post(self, url: str, payload: dict,
                    headers: dict) -> tuple[int, str]:
        """真正的 HTTP 调用（只有判断会用到）。测试里直接覆盖这个方法即可。"""
        import aiohttp

        timeout = aiohttp.ClientTimeout(total=self.cfg.timeout)
        async with aiohttp.ClientSession(timeout=timeout, trust_env=False) as sess:
            async with sess.post(url, json=payload, headers=headers) as resp:
                status, body = resp.status, await resp.text()
        if status in (401, 402):
            await self._alert_admins(f"DeepSeek HTTP {status}：{(body or '')[:120]}")
        return status, body

    async def _post_file(self, url: str, fields: dict[str, str],
                         file_field: str, filename: str, data: bytes,
                         content_type: str, headers: dict) -> tuple[int, str]:
        """multipart/form-data 上传（语音转写用）。测试可直接覆盖此方法。"""
        import aiohttp

        timeout = aiohttp.ClientTimeout(total=min(max(self.cfg.timeout, 15.0), 45.0))
        form = aiohttp.FormData()
        for k, v in (fields or {}).items():
            form.add_field(str(k), str(v))
        form.add_field(file_field, data, filename=filename,
                       content_type=content_type)
        async with aiohttp.ClientSession(timeout=timeout, trust_env=False) as sess:
            async with sess.post(url, data=form, headers=headers) as resp:
                status, body = resp.status, await resp.text()
        if status in (401, 402):
            await self._alert_admins(f"语音转写 HTTP {status}：{(body or '')[:120]}")
        return status, body

    def _extract(self, data) -> str | None:
        if not isinstance(data, dict):
            return None
        if data.get("error"):
            self._log.error("reply_gate 接口错误：%s", str(data["error"])[:300])
            return None
        choices = data.get("choices") or []
        if not choices:
            return None
        first = choices[0] or {}
        message = first.get("message") or {}
        content = message.get("content")
        if isinstance(content, str):
            return content
        if isinstance(content, list):  # 少数接口返回分段
            parts = [
                item.get("text", "")
                for item in content
                if isinstance(item, dict) and item.get("type") in (None, "text")
            ]
            return "".join(parts)
        text = first.get("text")
        return text if isinstance(text, str) else None

    # ------------------------------------------------------------------ 文本处理
    def _log_message(self, ch: Channel, name: str, text: str,
                     uid: str) -> int:
        """记录一条收到的消息（含未回复），返回消息编号。"""
        ch.msg_seq += 1
        ch.msglog.append({
            "id": ch.msg_seq,
            "at": time.time(),
            "name": name,
            "uid": uid,
            "admin": uid in self.cfg.admins,
            "kind": self._kind_of(text),
            "text": text[:300],
            "replied": False,
            "rounds": [],
        })
        while len(ch.msglog) > 200:
            ch.msglog.popleft()
        return ch.msg_seq

    def _record_image_round(self, ch: Channel, name: str, text: str,
                            uid: str, prompt: str) -> None:
        """生图也记一轮：用户消息 + 「[图片]」回复。"""
        mid = self._log_message(ch, name, text, uid)
        for item in ch.msglog:
            if item["id"] == mid:
                item["replied"] = True
                item["rounds"].append(
                    (ch.rounds[-1]["index"] + 1) if ch.rounds else 1)
                break
        index = (ch.rounds[-1]["index"] + 1) if ch.rounds else 1
        status = {
            "judge": "生图", "hard": True, "burst": "", "active": False,
            "active_left": 0, "images": 0, "gate": "-", "search": "",
            "memory": False, "memory_since": ch.mem_since, "queue": 0,
            "since_reply": 0,
            "probability": ch.prob if ch.prob is not None else self.cfg.probability,
            "sample": self.cfg.ai_sample, "batch": 1,
        }
        ch.rounds.append({
            "index": index, "at": time.time(),
            "messages": [{
                "id": mid, "name": name, "uid": uid,
                "admin": uid in self.cfg.admins,
                "kind": self._kind_of(text), "text": text[:200],
            }],
            "reply": f"[图片] {prompt[:60]}",
            "parts": [f"[图片] {prompt[:60]}"],
            "packed": [mid], "status": status,
        })
        if len(ch.rounds) > 30:
            del ch.rounds[:len(ch.rounds) - 30]
        ch.last_state = status

    def _record_round(self, ch: Channel, batch: list[tuple[str, str]],
                      reply: str, parts: list[str], status: dict,
                      at_uid: str = "") -> None:
        """把这一轮的消息、回复、状态记下来，供回溯视图用。"""
        batch_ids = getattr(ch, "_batch_ids", []) or []
        batch_uids = getattr(ch, "_batch_uids", []) or []
        index = (ch.rounds[-1]["index"] + 1) if ch.rounds else 1
        msgs = []
        for i, (name, text) in enumerate(batch):
            mid = batch_ids[i] if i < len(batch_ids) else 0
            uid = batch_uids[i] if i < len(batch_uids) else ""
            msgs.append({
                "id": mid, "name": name, "uid": uid,
                "admin": uid in self.cfg.admins,
                "kind": self._kind_of(text),
                "text": text[:200],
            })
        # 这一轮打包进 LLM 上下文的所有消息（含历史），记下轮次
        packed = list(batch_ids) + list(getattr(ch, "_ctx_ids", []) or [])
        batch_set = set(batch_ids)
        for mid in packed:
            if not mid:
                continue
            rounds = ch.pack_rounds.setdefault(mid, [])
            if index not in rounds:
                rounds.append(index)
        for item in ch.msglog:
            if item["id"] in packed and index not in item["rounds"]:
                item["rounds"].append(index)
            if item["id"] in batch_set:
                item["replied"] = True
        reply_to = {"id": 0, "name": "", "uid": ""}
        target = getattr(ch, "_reply_target", 0) or 0
        if target:
            for i, mid in enumerate(batch_ids):
                if mid == target and i < len(batch):
                    reply_to = {"id": mid, "name": batch[i][0],
                                "uid": batch_uids[i] if i < len(batch_uids) else ""}
                    break
        if not reply_to["id"] and batch:
            reply_to = {
                "id": batch_ids[-1] if batch_ids else 0,
                "name": batch[-1][0],
                "uid": batch_uids[-1] if batch_uids else "",
            }
        ch.rounds.append({
            "index": index,
            "at": time.time(),
            "reply_to": reply_to,
            "at_uid": at_uid,
            "messages": msgs,
            "reply": reply,
            "parts": parts,
            "packed": packed,
            "status": status,
        })
        if len(ch.rounds) > 30:
            del ch.rounds[:len(ch.rounds) - 30]
        ch.last_state = status

    @staticmethod
    def _kind_of(text: str) -> str:
        if "[图片]" in text:
            return "图片"
        if text.startswith("@"):
            return "@"
        return "文字"

    def _render(self, batch: list[tuple[str, str]],
                ids: list[int] | None = None) -> str:
        ids = ids or []
        offset = max(0, len(batch) - self.cfg.max_batch_lines)
        lines: list[str] = []
        for i, (name, text) in enumerate(batch[-self.cfg.max_batch_lines:]):
            one = re.sub(r"\s+", " ", text).strip()
            if len(one) > 300:
                one = one[:300] + "…"
            idx = offset + i
            mid = ids[idx] if idx < len(ids) else 0
            lines.append(f"#{mid} {name}: {one}" if mid else f"{name}: {one}")
        while len(lines) > 1 and len("\n".join(lines)) > self.cfg.max_batch_chars:
            lines.pop(0)
        return "\n".join(lines)

    def _contexts(self, ch: Channel, batch_len: int) -> tuple[list[dict], list[int]]:
        """把「这批消息之前」的聊天记录作为上下文，跨轮不重复同一个梗。"""
        if self.cfg.history_chars <= 0:
            return [], []
        history = ch.recent[:len(ch.recent) - batch_len] if batch_len else list(ch.recent)
        picked: list[dict] = []
        picked_ids: list[int] = []
        total = 0
        start = len(ch.recent) - batch_len
        for offset, (role, content) in enumerate(reversed(history)):
            total += len(content)
            if picked and total > self.cfg.history_chars:
                break
            picked.append({"role": role, "content": content})
            idx = start - 1 - offset
            picked_ids.append(ch.recent_ids[idx] if 0 <= idx < len(ch.recent_ids) else 0)
        picked.reverse()
        picked_ids.reverse()
        while picked and picked[0]["role"] != "user":   # 别以 assistant 开头
            picked.pop(0)
            picked_ids.pop(0)
        return picked, [mid for mid in picked_ids if mid]

    @staticmethod
    def _strip_md(text: str) -> str:
        """去掉模型漏出来的 markdown 壳：反引号、代码围栏、粗体、删除线。

        群里不渲染 markdown，模型把标记包在 `…` 里时尤其明显：标记被摘掉后
        会剩下一两个反引号单独发出去。这里统一剥掉，只留正文。
        """
        out = (text or "").replace("\u200b", "").replace("\ufeff", "")
        # ```lang … ``` / ~~~ 围栏：只去围栏行，里面的字留着
        out = re.sub(r"(?m)^[ \t]*(?:```+|~~~+)[^\n]*$", "", out)
        out = out.replace("`", "")
        out = re.sub(r"(\*\*|__)(.+?)\1", r"\2", out, flags=re.S)
        out = re.sub(r"~~(.+?)~~", r"\1", out, flags=re.S)
        out = re.sub(r"[ \t]{2,}", " ", out)
        out = re.sub(r"\n{3,}", "\n\n", out)
        return out.strip()

    def _clean(self, text: str) -> str | None:
        out = self._strip_md(text or "")
        if not out:
            return None
        out = self._strip_bot_prefix(out)
        if len(out) >= 2 and out[0] in "\"“'" and out[-1] in "\"”'":
            out = out[1:-1].strip()
        out = re.sub(r"\n{3,}", "\n\n", out)
        if _STATUS_BAD.match(out):
            return None
        if _looks_like_meta(out):
            self._log.warning("reply_gate 模型输出了指令/内心戏，已丢弃：%s",
                              out[:80])
            return None
        if out[0] in ")]}）】」』》>,，。、；;：:":
            self._log.warning("reply_gate 模型输出了半截碎片，已丢弃：%s", out[:80])
            return None
        if len(out) > 240:
            head = out[:240]
            cut = max(head.rfind("\n"), head.rfind("。"), head.rfind("！"),
                      head.rfind("？"))
            out = (head[:cut + 1] if cut > 80 else head.rstrip()) + "…"
        return out.strip() or None

    def _note(self, ch: Channel, role: str, content: str,
              msg_id: int = 0, uid: str = "") -> None:
        if not content:
            return
        if not msg_id:
            ch.msg_seq += 1
            msg_id = ch.msg_seq
        ch.recent.append((role, content))
        ch.recent_ids.append(msg_id)
        ch.recent_uids.append(uid)
        overflow = len(ch.recent) - _RECENT_LIMIT
        if overflow > 0:
            del ch.recent[:overflow]
            del ch.recent_ids[:overflow]
            del ch.recent_uids[:overflow]

    def _record_incoming(self, ch: Channel, event: AstrMessageEvent,
                         text: str) -> str:
        """把收到的消息写进上下文 / msglog / 计数（静默分支也要记）。"""
        name = self._name(event)
        uid_now = str(event.get_sender_id() or "")
        ch.last_sender_uid = uid_now
        obj = getattr(event, "message_obj", None)
        ch.last_platform_id = str(getattr(obj, "message_id", "") or "")
        self._note(ch, "user", f"{name}: {text}")
        ch.msglog.append({
            "id": ch.msg_seq,
            "at": time.time(),
            "name": name,
            "uid": uid_now,
            "admin": uid_now in self.cfg.admins,
            "kind": self._kind_of(text),
            "text": text[:300],
            "replied": False,
            "rounds": [],
        })
        while len(ch.msglog) > 200:
            ch.msglog.popleft()
        ch.mem_since += 1
        self._track(ch)
        return name

    # ------------------------------------------------------------------ 指令
    async def _cmd_search(self, ch: Channel, event: AstrMessageEvent,
                          query: str) -> str:
        """`/search 关键词`：插件搜一次，让回复模型据此回答。"""
        if not query:
            return "用法：/search 关键词"
        if not self.cfg.ai_api_key:
            return "没配 DeepSeek key，搜不了。"
        started = time.monotonic()
        results = await self._web_search(query)
        elapsed = int((time.monotonic() - started) * 1000)
        if not results:
            return f"「{query}」没搜到（{elapsed}ms），检查 key/网络。"
        self._dbg("pipe", "手动检索（/search）", umo=ch.umo,
                  elapsed=elapsed,
                  fields=[("检索词", query), ("结果条数", len(results))])
        lines = [f"[联网检索 · 关键词：{query}]"]
        for i, item in enumerate(results, 1):
            title = (item.get("title") or "").strip()[:60]
            summary = " ".join((item.get("summary") or "").split())[:180]
            lines.append(f"{i}. {title}：{summary}")
        lines.append("（以上是检索结果。用户让你查这件事，用一两句话直接回答，"
                     "别念网址，别再输出标记）")
        note = "\n".join(lines)
        provider = await self._provider(ch.umo)
        if provider is None:
            return "搜到了，但当前没有可用的对话模型。"
        system = (self.cfg.system_prompt or PERSONA)
        try:
            resp = await asyncio.wait_for(
                self._invoke(provider, note, [], system,
                             purpose="搜索回答", umo=ch.umo),
                timeout=self.cfg.timeout,
            )
        except asyncio.TimeoutError:
            return "搜到了，但模型超时没答上来。"
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001
            self._log.warning("reply_gate /search 模型失败：%s", exc)
            return "搜到了，但模型没答上来。"
        text = self._text_of(resp) or ""
        return self._clean(text) or "搜到了，但模型没答上来。"

    async def _command(self, ch: Channel, event: AstrMessageEvent,
                       text: str) -> str | None:
        """返回回复文本；_PASSTHROUGH 表示不是本插件的指令。"""
        parts = text.split()
        cmd = parts[0].lower().lstrip("/")
        is_admin = str(event.get_sender_id() or "") in self.cfg.admins

        if cmd == "line":
            return await self._cmd_line(parts, is_admin)

        if cmd == "search":
            if not is_admin:
                return "这个只有管理员能用。"
            return await self._cmd_search(ch, event,
                                          " ".join(parts[1:]).strip())

        if cmd != "gate":
            return _PASSTHROUGH

        arg = parts[1].lower() if len(parts) > 1 else "status"

        if arg in ("status", "s", "状态"):
            prob = ch.prob if ch.prob is not None else self.cfg.probability
            queued = await self.queue.count()
            left = max(0.0, self._active_window() - (self._clock() - ch.last_reply_at)) \
                if ch.last_reply_at else 0.0
            mode = (f"AI 抽样={self.cfg.ai_sample:.2f} 活跃={left:.0f}s" if self._ai_on
                    else f"常规 p={prob:.2f}")
            mem = (f"{ch.mem_since}/{self.cfg.memory_every}"
                   if self.cfg.memory_enabled else "关")
            return (f"闸门{'开' if ch.enabled else '关'} {mode} "
                    f"忙={int(ch.busy)} 攒={len(ch.pending)}条 未回={ch.since_reply} "
                    f"记忆={mem} 管理员={len(self.cfg.admins)}人 "
                    f"队列={queued}/{self.cfg.queue_max}")

        if arg in ("ai", "AI"):
            if not is_admin:
                return "这个你也想改？"
            if len(parts) < 3 or parts[2].lower() not in ("on", "off"):
                return f"AI 板块当前：{'开' if self._ai_on else '关'}（/gate ai on|off）"
            self._ai_override = parts[2].lower() == "on"
            return "AI 板块开了。" if self._ai_override else "AI 板块关了，走常规板块。"

        if arg in ("on", "off"):
            if not is_admin:
                return "你说了不算啊。"
            ch.enabled = arg == "on"
            return "开了。" if ch.enabled else "关了，安静会儿。"

        if arg in ("preset", "预设"):
            if not is_admin:
                return "这个你也想改？"
            act = parts[2].lower() if len(parts) > 2 else "list"
            name = parts[3] if len(parts) > 3 else ""
            if act in ("save", "保存", "s"):
                if not name:
                    return "用法：/gate preset save 预设名"
                await self.queue.save_preset(
                    name, json.dumps(self._raw_cfg, ensure_ascii=False))
                return f"已把当前配置存成预设「{name}」。"
            if act in ("load", "加载", "l"):
                if not name:
                    return "用法：/gate preset load 预设名"
                data = await self.queue.get_preset(name)
                if not data:
                    return "没有这个预设。"
                try:
                    self._raw_cfg = self._preset_cfg(json.loads(data))
                    self.cfg = Config(self._raw_cfg)
                except Exception:  # noqa: BLE001
                    return "预设内容坏了，没切换。"
                await self.queue.set_meta("active_preset", name)
                self._active_preset = name
                return f"已切到预设「{name}」（重启后仍然生效）。"
            if act in ("reset", "恢复", "清除"):
                await self.queue.set_meta("active_preset", "")
                self._active_preset = ""
                self._restore_base_cfg()
                return "已恢复为配置面板默认配置。"
            if act in ("del", "删除", "d"):
                if not name:
                    return "用法：/gate preset del 预设名"
                await self.queue.del_preset(name)
                if await self.queue.get_meta("active_preset") == name:
                    await self.queue.set_meta("active_preset", "")
                    self._active_preset = ""
                    self._restore_base_cfg()
                return f"已删除预设「{name}」。"
            rows = await self.queue.list_presets()
            current = await self.queue.get_meta("active_preset")
            if not rows:
                return "还没有预设。用 /gate preset save 名字 存一个。"
            names = "、".join(
                f"{r['name']}{'（当前）' if r['name'] == current else ''}"
                for r in rows[:10])
            return f"预设：{names}"

        if arg in ("note", "notes", "记住", "备忘", "global"):
            if not is_admin:
                return "这个只有管理员能改。"
            return await self._cmd_global_note(parts)

        if arg in ("memory", "记忆"):
            if not is_admin:
                return "这个你也想看？"
            if len(parts) > 2 and parts[2].lower() in ("clear", "清空"):
                ch.memory = None
                ch.mem_since = 0
                await self.queue.clear_memory(ch.umo)
                return "当前会话滚动记忆已清空（全局永久记忆不受影响）。"
            note = self._memory_note(ch)
            gnote = self._global_memory_note()
            if note or gnote:
                return "\n\n".join(x for x in (note, gnote) if x)
            if not self.cfg.memory_enabled:
                return "记忆功能是关的（⑦ 长期记忆）。"
            return (f"还没生成过记忆：已攒 {ch.mem_since}/{self.cfg.memory_every} 条，"
                    f"攒够并回一次话就会更新。")

        if arg in ("avatar", "avatars", "头像"):
            if not is_admin:
                return "这个只有管理员能看。"
            if len(parts) > 2 and parts[2].lower() in ("sync", "同步", "refresh", "刷新"):
                force = len(parts) > 3 and parts[3].lower() in ("force", "强制")
                res = await self._sync_wechat_avatars(force=force)
                if not res.get("ok"):
                    return f"头像同步失败：{res.get('error', '未知错误')}"
                return (f"微信头像同步完成：共 {res['total']} 个，"
                        f"更新 {res['updated']} 个，未变更 {res['unchanged']} 个"
                        + (f"，保留手动覆盖 {res['skipped_manual']} 个"
                           if res.get("skipped_manual") else "") + "。")
            self._scan_avatar_dir()
            sync_mode, sync_src = self._avatar_sync_mode()
            mode_desc = {
                "wechat_db": "head_image.db 离线解密（可用 /gate avatar sync 立即同步）",
                "weflow_cache": f"AstrWeChat 缓存免密钥（{sync_src}，可用 /gate avatar sync 立即同步）",
                "none": "未就绪（未检测到 weflow/cache/contacts.json，也未配置 ④c 数据库目录与密钥）",
            }[sync_mode]
            return (f"用户头像识别：{'开' if self.cfg.avatar_enabled else '关'}"
                    f"（模式={self.cfg.avatar_mode}，已索引 {len(self._avatars)} 个）\n"
                    f"微信旁路同步：{mode_desc}")

        if arg in ("tpl", "模板", "表情包"):
            if not is_admin:
                return "这个你也想看？"
            root = self._template_dir()
            names = [p.stem for p in self._templates(refresh=True)]
            if not names:
                return (f"模板目录是空的：{root}\n"
                        "把 png/jpg 丢进去，文件名就是模板名。")
            return (f"模板 {len(names)} 个（{root}）："
                    + "、".join(names[:20]))

        if arg in ("search", "搜索", "检索"):
            if not is_admin:
                return "这个你也想试？"
            query = " ".join(parts[2:]).strip()
            if not query:
                return "用法：/gate search 关键词（直接测联网）"
            started = time.monotonic()
            results = await self._web_search(query)
            elapsed = int((time.monotonic() - started) * 1000)
            if not results:
                return (f"检索「{query}」没结果（{elapsed}ms）\n"
                        "查一下：key/余额、base 地址、服务器能不能出网。")
            lines = [f"检索「{query}」→ {len(results)} 条（{elapsed}ms）"]
            for item in results[:3]:
                title = (item.get("title") or "").strip()[:28]
                summary = " ".join((item.get("summary") or "").split())[:36]
                lines.append(f"· {title}：{summary}")
            return "\n".join(lines)

        if arg in ("active", "活跃"):
            if not is_admin:
                return "这个你也想改？"
            if len(parts) > 2:
                try:
                    value = max(0.0, min(3600.0, float(parts[2])))
                except ValueError:
                    return "给个秒数。"
                self._active_override = value
                return f"活跃窗口改成 {value:.0f}s。" if value else "活跃窗口关了。"
            return f"活跃窗口：{self._active_window():.0f}s"

        if arg in ("prob", "p") and len(parts) > 2:
            if not is_admin:
                return "这个你也想改？"
            try:
                value = min(1.0, max(0.0, float(parts[2])))
            except ValueError:
                return "给个数，别给诗。"
            ch.prob = value
            return f"改成 {value:.2f} 了。"

        if arg in ("members", "member", "m"):
            if not is_admin:
                return "这个你也想看？"
            if not self._members:
                return "还没见过谁说话。"
            recent = list(self._members.items())[-12:]
            body = " ".join(f"{name}={uid}" for uid, name in recent)
            return f"见过的：{body}"

        return ("用法：/gate status|on|off|ai on|off|prob 0.2|active 120|"
                "note(记住)|memory|preset|search 词|tpl|members　/line")

    async def _cmd_global_note(self, parts: list[str]) -> str:
        """管理员全局永久记忆指令：不随聊天滚动清空，追加在每次 prompt 末尾。"""
        if len(parts) <= 2 or parts[2].lower() in ("list", "ls", "查看", "l"):
            if not self._global_notes:
                return ("全局永久记忆为空。\n"
                        "用法：/gate 记住 内容  |  /gate note set 序号 新内容  |  /gate note del 序号")
            lines = [f"全局永久记忆（{len(self._global_notes)} 条，不会滚动清空）："]
            for i, item in enumerate(self._global_notes, 1):
                lines.append(f"{i}. {item}")
            return "\n".join(lines)

        act = parts[2].lower()
        if act in ("clear", "清空"):
            removed = len(self._global_notes)
            self._global_notes = []
            await self._save_global_notes()
            return f"已清空全部 {removed} 条全局永久记忆。"

        if act in ("del", "rm", "delete", "删", "删除"):
            if len(parts) < 4:
                return "用法：/gate note del 序号"
            try:
                idx = int(parts[3])
            except ValueError:
                return "序号请填数字，比如 /gate note del 1"
            if idx < 1 or idx > len(self._global_notes):
                return f"没有第 {idx} 条（当前共 {len(self._global_notes)} 条）。"
            removed = self._global_notes.pop(idx - 1)
            await self._save_global_notes()
            return f"已删除第 {idx} 条：{removed}"

        if act in ("set", "edit", "改", "修改"):
            if len(parts) < 5:
                return "用法：/gate note set 序号 新内容"
            try:
                idx = int(parts[3])
            except ValueError:
                return "序号请填数字，比如 /gate note set 1 我的昵称叫小橘"
            if idx < 1 or idx > len(self._global_notes):
                return f"没有第 {idx} 条（当前共 {len(self._global_notes)} 条）。"
            content = " ".join(parts[4:]).strip()[:200]
            if not content:
                return "新内容不能为空。"
            self._global_notes[idx - 1] = content
            await self._save_global_notes()
            return f"已修改第 {idx} 条：{content}"

        if act in ("add", "加", "新增"):
            content = " ".join(parts[3:]).strip()[:200]
        else:
            # 快捷用法：/gate 记住 我的昵称叫小橘
            content = " ".join(parts[2:]).strip()[:200]
        if not content:
            return "用法：/gate 记住 要记住的内容"
        if content in self._global_notes:
            return f"这条已经在全局记忆里了（第 {self._global_notes.index(content) + 1} 条）。"
        if len(self._global_notes) >= 30:
            return "全局永久记忆已满 30 条，请先删除或修改旧条目。"
        self._global_notes.append(content)
        await self._save_global_notes()
        return f"已记住（第 {len(self._global_notes)} 条，全局永久生效）：{content}"

    async def _cmd_line(self, parts: list[str], is_admin: bool) -> str:
        if not is_admin:
            return "你说了不算啊。"
        if not self.queue.ok:
            return "队列库坏了，看日志。"
        if len(parts) > 1 and parts[1].lower() in ("clear", "清空", "reset"):
            removed = await self.queue.clear()
            return f"清掉 {removed} 条。"

        await self.queue.prune(self.cfg.queue_ttl)
        total = await self.queue.count()
        full = self.cfg.queue_max > 0 and total >= self.cfg.queue_max
        head = f"队列 {total}/{self.cfg.queue_max}{'（已暂停）' if full else ''}"
        rows = await self.queue.rows(_LINE_ROWS)
        if not rows:
            return head + " 空"
        now = time.time()
        lines = [head]
        for row in rows:
            age = int(max(0.0, now - float(row["created_at"])))
            preview = (row["preview"] or "").replace("\n", " ")[:16]
            lines.append(f"#{row['id']} {row['sender']}: {preview} ({age}s)")
        if total > len(rows):
            lines.append(f"…还有 {total - len(rows)} 条")
        return "\n".join(lines)

    # ------------------------------------------------------------------ 杂项
    @property
    def _ai_on(self) -> bool:
        """运行时可被 /gate ai on|off 临时覆盖。"""
        if self._ai_override is not None:
            return self._ai_override
        return self.cfg.ai_enabled

    @staticmethod
    def _raw_text(event: AstrMessageEvent) -> str:
        """平台下发的原始纯文本（含被唤醒前缀吃掉的部分）。"""
        obj = getattr(event, "message_obj", None)
        raw = getattr(obj, "message_str", "") if obj is not None else ""
        return (raw or "").strip()

    def _raw_image_refs(self, event: AstrMessageEvent) -> list[str]:
        """原始引用（http / base64:// / 本地路径），AstrBot 的 text_chat 认这几种。

        优先选「真实存在的本地文件」——那是解密后的原图；
        URL 很可能是聊天记录里的缩略图，直接给模型就会糊成马赛克。
        """
        out: list[str] = []
        try:
            comps = event.get_messages() or []
        except Exception:  # noqa: BLE001
            return out
        for comp in comps:
            if type(comp).__name__ != "Image":
                continue
            candidates = [getattr(comp, attr, None) for attr in ("file", "path", "url")]
            chosen = None
            for value in candidates:
                if isinstance(value, str) and value.strip() and Path(value.strip()).is_file():
                    chosen = value.strip()
                    break
            if chosen is None:
                for value in candidates:
                    if isinstance(value, str) and value.strip():
                        chosen = value.strip()
                        break
            if chosen:
                out.append(chosen)
                self._log.info("reply_gate 图片引用：%s", self._describe_ref(chosen))
        return out

    @staticmethod
    def _describe_ref(ref: str) -> str:
        """日志里只描述来源和大小，别把 base64 刷一屏。"""
        try:
            if ref.startswith("base64://"):
                return f"base64（{len(ref) // 1024} KB）"
            if ref.startswith(("http://", "https://")):
                return f"URL {ref[:70]}"
            path = Path(ref)
            if path.is_file():
                return f"本地文件 {ref}（{path.stat().st_size // 1024} KB）"
        except OSError:
            pass
        return ref[:80]

    def _image_refs(self, event: AstrMessageEvent) -> list[str]:
        """把消息里的图片变成 DeepSeek 能吃的引用（http / data URL）。"""
        raw: list[str] = []
        try:
            comps = event.get_messages() or []
        except Exception:  # noqa: BLE001
            return []
        for comp in comps:
            if type(comp).__name__ != "Image":
                continue
            for attr in ("url", "file", "path"):
                value = getattr(comp, attr, None)
                if isinstance(value, str) and value.strip():
                    raw.append(value.strip())
                    break
        refs = []
        for item in raw[: self.cfg.ai_vision_max_images]:
            ref = self._to_data_ref(item)
            if ref:
                refs.append(ref)
        return refs

    def _shrink(self, ref: str, max_side: int = 1024) -> str:
        """中质量档：本地缩到 768 再发，省 token 又保留细节。没装 Pillow 就原样发。"""
        if not ref.startswith("data:"):
            return ref
        try:
            import io

            from PIL import Image as PILImage
        except Exception:  # noqa: BLE001
            return ref
        try:
            _head, b64 = ref.split(",", 1)
            raw = base64.b64decode(b64)
            img = PILImage.open(io.BytesIO(raw))
            if max(img.size) <= max_side:
                return ref
            img.thumbnail((max_side, max_side))
            buf = io.BytesIO()
            img.convert("RGB").save(buf, format="JPEG", quality=85)
            return "data:image/jpeg;base64," + base64.b64encode(buf.getvalue()).decode()
        except Exception:  # noqa: BLE001
            return ref

    @staticmethod
    def _mime_of(data: bytes) -> str:
        if data.startswith(b"\xff\xd8\xff"):
            return "image/jpeg"
        if data.startswith(b"\x89PNG\r\n\x1a\n"):
            return "image/png"
        if data.startswith(b"GIF8"):
            return "image/gif"
        if data[:4] == b"RIFF" and data[8:12] == b"WEBP":
            return "image/webp"
        return "image/jpeg"

    def _to_data_ref(self, item: str) -> str | None:
        low = item.lower()
        if low.startswith("data:"):
            return item
        if low.startswith(("http://", "https://")):
            return item if len(item) <= 8192 else None
        if low.startswith("base64://"):
            raw = base64.b64decode(item[len("base64://"):])
            return (f"data:{self._mime_of(raw)};base64,"
                    + base64.b64encode(raw).decode())
        try:
            path = Path(item)
            if path.is_file():
                data = path.read_bytes()
                if len(data) > 8 * 1024 * 1024:      # 自己先卡一道，别把请求撑爆
                    return None
                return (f"data:{self._mime_of(data)};base64,"
                        + base64.b64encode(data).decode())
        except OSError:
            return None
        return None

    def _resolve_member(self, ch: Channel, token: str) -> str:
        """把称呼或外号解析成 uid：先匹配昵称，再查长期记忆里的事实。"""
        token = (token or "").strip().strip("@＠")
        if not token:
            return ""
        for uid, name in self._members.items():
            if name and name == token:
                return uid
        for uid, name in self._members.items():
            if name and (name in token or token in name):
                return uid
        facts = (ch.memory or {}).get("facts") or []
        for fact in facts:
            if not isinstance(fact, str) or token not in fact:
                continue
            for uid, name in self._members.items():
                if name and name in fact:
                    return uid
        return ""

    async def _image_reply(self, event: AstrMessageEvent, img: str):
        """把 URL / base64 变成 AstrBot 能发的图片；实在不行就退回发文字链接。

        先落成本地文件再发：URL 直传时如果平台下载失败，群里会出现一条空消息。
        """
        path = await self._to_local_file(img)
        if path:
            try:
                return event.image_result(path)
            except Exception as exc:  # noqa: BLE001
                self._log.warning("reply_gate 发送图片失败：%s", exc)
        if img.startswith(("http://", "https://")):
            try:
                from astrbot.api.message_components import Image as _Image

                if hasattr(_Image, "fromURL"):
                    return event.chain_result([_Image.fromURL(img)])
            except Exception:  # noqa: BLE001
                pass
        return event.plain_result(img)

    async def _to_local_file(self, img: str) -> str | None:
        """base64:// / data: / http(s) -> 本地临时文件。"""
        try:
            if img.startswith("base64://"):
                raw = base64.b64decode(img[len("base64://"):])
            elif img.startswith("data:"):
                raw = base64.b64decode(img.split(",", 1)[1])
            elif img.startswith(("http://", "https://")):
                raw = await self._fetch_bytes(img)
            else:
                return img if Path(img).is_file() else None
            if not raw or len(raw) > 12 * 1024 * 1024:
                return None
            ext = ("png" if raw.startswith(b"\x89PNG")
                   else "gif" if raw.startswith(b"GIF8") else "jpg")
            name = hashlib.sha256(raw).hexdigest()[:16] + "." + ext
            path = pathlib.Path(tempfile.gettempdir()) / "astrbot_gen" / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(raw)
            return str(path)
        except Exception:  # noqa: BLE001
            return None

    async def _fetch_bytes(self, url: str) -> bytes | None:
        import aiohttp

        try:
            timeout = aiohttp.ClientTimeout(total=30)
            async with aiohttp.ClientSession(timeout=timeout, trust_env=False) as sess:
                async with sess.get(url) as resp:
                    if resp.status != 200:
                        return None
                    return await resp.read()
        except Exception:  # noqa: BLE001
            return None

    # ------------------------------------------------------------------ 生图
    async def _gen_image(self, prompt: str) -> str | None:
        """调 OpenAI 兼容的 images/generations，返回 URL 或 base64:// 引用。"""
        if not self.cfg.image_gen_enabled or not self.cfg.image_gen_api_key:
            return None
        if not (prompt or "").strip():
            self._log.warning("reply_gate 生图提示词为空，跳过")
            return None
        # 模型偶尔把文件名当提示词写进 [生图: image_0.png]，生成出来纯浪费钱
        if re.fullmatch(r"[\w.\- ]{1,60}\.(png|jpe?g|webp|gif|bmp)",
                        prompt.strip(), re.IGNORECASE):
            self._log.warning("reply_gate 生图提示词像文件名，跳过：%s",
                              prompt[:40])
            self._dbg("image", "生图：跳过", status="warn",
                      fields=[("提示词", prompt[:200])],
                      text="提示词像文件名，没调用生图接口")
            return None
        base = (self.cfg.image_gen_api_base or "").rstrip("/")
        if not base:
            return None
        url = base if base.endswith("/images/generations") \
            else base + "/images/generations"
        payload = {
            "model": self.cfg.image_gen_model,
            "prompt": prompt[:800],
            "n": 1,
            "size": self.cfg.image_gen_size,
        }
        headers = {"Content-Type": "application/json",
                   "Authorization": f"Bearer {self.cfg.image_gen_api_key}"}
        started = time.monotonic()
        job_key = f"{prompt[:40]}@{int(started)}"
        self._image_jobs[job_key] = started
        rec = self._dbg(
            "image", "生图", status="run",
            fields=[("模型", self.cfg.image_gen_model),
                    ("尺寸", self.cfg.image_gen_size),
                    ("提示词", prompt[:800]),
                    ("接口", url)])
        self._log.info("reply_gate 开始生成图片：%s", prompt[:40])
        try:
            try:
                status, body = await asyncio.wait_for(
                    self._post(url, payload, headers), timeout=90.0)
            except asyncio.TimeoutError:
                self._log.warning("reply_gate 生图超时")
                self._dbg_end(rec, status="err", elapsed=self._ms(started),
                              extra=[("错误", "90s 超时")])
                return None
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001
                self._log.warning("reply_gate 生图失败：%s", exc)
                self._dbg_end(rec, status="err", elapsed=self._ms(started),
                              extra=[("错误", str(exc))])
                return None
            if status != 200:
                self._log.warning("reply_gate 生图 HTTP %s：%s", status,
                                  (body or "")[:200])
                self._dbg_end(rec, status="err", elapsed=self._ms(started),
                              extra=[("HTTP", f"{status} {(body or '')[:300]}")])
                return None
            try:
                first = (json.loads(body).get("data") or [{}])[0]
            except Exception:  # noqa: BLE001
                self._dbg_end(rec, status="err", elapsed=self._ms(started),
                              extra=[("错误", "返回里没有 data")])
                return None
            self._log.info("reply_gate 生图完成 %dms：%s",
                           int((time.monotonic() - started) * 1000),
                           (first.get("url") or "b64")[:60])
            if first.get("url"):
                self._dbg_end(rec, status="ok", elapsed=self._ms(started),
                              text=first["url"][:500])
                return first["url"]
            if first.get("b64_json"):
                self._dbg_end(rec, status="ok", elapsed=self._ms(started),
                              text="base64 图片（%d 字节）" % len(first["b64_json"]))
                return "base64://" + first["b64_json"]
            self._dbg_end(rec, status="err", elapsed=self._ms(started),
                          extra=[("错误", "既没有 url 也没有 b64_json")])
            return None
        finally:
            self._image_jobs.pop(job_key, None)

    async def _gen_image_edit(self, prompt: str, image_path: str) -> str | None:
        """调 /images/edits 改图，返回 base64:// 引用。"""
        if not self.cfg.image_gen_enabled or not self.cfg.image_gen_api_key:
            return None
        path = pathlib.Path(image_path)
        if not path.is_file():
            return None
        base = (self.cfg.image_gen_api_base or "").rstrip("/")
        if not base:
            return None
        url = base if base.endswith("/images/edits") else base + "/images/edits"
        job_key = f"edit:{prompt[:30]}@{int(time.monotonic())}"
        self._image_jobs[job_key] = time.monotonic()
        self._log.info("reply_gate 开始改图：%s", prompt[:40])
        started = time.monotonic()
        rec = self._dbg(
            "image", "改图", status="run",
            fields=[("模型", self.cfg.image_gen_model),
                    ("提示词", prompt[:800]),
                    ("原图", str(path)[:300]),
                    ("接口", url)])
        try:
            try:
                import aiohttp

                timeout = aiohttp.ClientTimeout(total=180)
                form = aiohttp.FormData()
                form.add_field("model", self.cfg.image_gen_model)
                form.add_field("prompt", prompt[:800])
                form.add_field("image", path.read_bytes(),
                               filename=path.name, content_type="image/png")
                async with aiohttp.ClientSession(timeout=timeout,
                                                 trust_env=False) as sess:
                    async with sess.post(
                        url, data=form,
                        headers={"Authorization": f"Bearer {self.cfg.image_gen_api_key}"},
                    ) as resp:
                        status, body = resp.status, await resp.text()
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001
                self._log.warning("reply_gate 改图失败：%s", exc)
                self._dbg_end(rec, status="err", elapsed=self._ms(started),
                              extra=[("错误", str(exc))])
                return None
            if status != 200:
                self._log.warning("reply_gate 改图 HTTP %s：%s", status,
                                  (body or "")[:200])
                self._dbg_end(rec, status="err", elapsed=self._ms(started),
                              extra=[("HTTP", f"{status} {(body or '')[:300]}")])
                return None
            try:
                first = (json.loads(body).get("data") or [{}])[0]
            except Exception:  # noqa: BLE001
                self._dbg_end(rec, status="err", elapsed=self._ms(started),
                              extra=[("错误", "返回里没有 data")])
                return None
            if first.get("b64_json"):
                self._dbg_end(rec, status="ok", elapsed=self._ms(started),
                              text="base64 图片（%d 字节）" % len(first["b64_json"]))
                return "base64://" + first["b64_json"]
            if first.get("url"):
                self._dbg_end(rec, status="ok", elapsed=self._ms(started),
                              text=first["url"][:500])
                return first["url"]
            self._dbg_end(rec, status="err", elapsed=self._ms(started),
                          extra=[("错误", "既没有 url 也没有 b64_json")])
            return None
        finally:
            self._image_jobs.pop(job_key, None)

    # ------------------------------------------------------------------ 模型自己点图
    _IMG_MARK_RE = re.compile(
        r"[\[［【]\s*(生图|画图|改图|表情包)\s*[:：]\s*([^\]］】]*)[\]］】]")
    _RE_MARK_RE = re.compile(
        r"[\[［【]\s*RE\s*[:：]?\s*#?\s*(\d{1,6})\s*[\]］】]", re.IGNORECASE)
    # 模型偶尔会写到一半就停（如 `[表情包:无语` 没有收尾），
    # 匹配不到就得把残标记摘掉，不能原样发到群里。
    _DANGLING_MARK_RE = re.compile(
        r"[\[［【]\s*(?:生图|画图|改图|表情包|表情|RE)\s*[:：]?[^\]］】\n]*$",
        re.IGNORECASE | re.MULTILINE)
    _MD_IMG_RE = re.compile(
        r"!\[[^\]]{0,60}\]\(\s*(https?://[^)\s]{8,600}?)\s*\)(?:[_＿]\d{1,6})?",
        re.IGNORECASE)

    def _take_re_marker(self, text: str) -> tuple[str, int]:
        """摘掉 `[RE:#12]`。

        不锚定行首：模型偶尔会在前面塞空格、零宽字符或者半句话，
        原来用 ^ 匹配，标记没被认出来就直接发到群里了。
        """
        if not text:
            return text, 0
        m = self._RE_MARK_RE.search(text[:80])
        if not m:
            return text, 0
        cleaned = (text[:m.start()] + text[m.end():]).lstrip(
            "\u200b\ufeff \t\r\n")
        cleaned = re.sub(r"[ \t]{2,}", " ", cleaned).strip()
        return cleaned, int(m.group(1))

    def _take_markdown_images(self, text: str) -> tuple[str, list[str]]:
        """模型有时会自己画图，回一串 `![image](https://…jpg)`。

        群里不渲染 markdown，原样发出去就是一坨乱码。这里把图片链接抠出来
        （交给 _image_reply 转成真图片），正文里的标记删掉。
        """
        urls: list[str] = []

        def repl(m: re.Match) -> str:
            url = m.group(1)
            if re.search(r"\.(png|jpe?g|webp|gif|bmp)(?:\?|#|$)", url, re.I):
                urls.append(url[:1000])
            return ""

        clean = self._MD_IMG_RE.sub(repl, text or "")
        clean = re.sub(r"[ \t]{2,}", " ", clean)
        clean = re.sub(r"[ \t]+\n", "\n", clean)
        clean = re.sub(r"\n{3,}", "\n\n", clean).strip()
        return clean, urls[:2]

    def _take_image_markers(self, text: str) -> tuple[str, list[dict]]:
        """抽出 `[生图:…]` / `[改图:…]` / `[表情包:模板|字]`。

        返回（去掉标记的正文, 请求列表）。标记本身绝不能发到群里。
        """
        if not text:
            return text, []
        reqs: list[dict] = []

        def repl(m: re.Match) -> str:
            kind = m.group(1)
            body = (m.group(2) or "").strip()
            if kind in ("生图", "画图"):
                if body:
                    reqs.append({"kind": "gen", "prompt": body[:300]})
                return ""
            if kind == "改图":
                if body:
                    reqs.append({"kind": "edit", "prompt": body[:300]})
                return ""
            bits = re.split(r"[|｜]", body, maxsplit=1)
            name = bits[0].strip()
            words = bits[1].strip() if len(bits) > 1 else ""
            if name or words:
                reqs.append({"kind": "meme", "template": name,
                             "text": words[:60]})
            return ""

        clean = self._IMG_MARK_RE.sub(repl, text)
        dangling = self._DANGLING_MARK_RE.findall(clean)
        if dangling:
            detail = " / ".join(d.strip()[:60] for d in dangling)
            self._log.warning(
                "reply_gate 模型标记不完整，已从正文摘掉：%s", detail)
            self._dbg("pipe", "标记不完整", text="从正文摘掉：" + detail)
            clean = self._DANGLING_MARK_RE.sub("", clean)
        clean = re.sub(r"[ \t]+\n", "\n", clean)
        clean = re.sub(r"[ \t]{2,}", " ", clean)
        clean = re.sub(r"\n{3,}", "\n\n", clean).strip()
        return clean, reqs

    def _image_ack(self, edit: bool = False) -> str:
        texts = (self.cfg.image_edit_ack_texts if edit
                 else self.cfg.image_gen_ack_texts)
        return str(self._rng_choice(texts)) if texts else ""

    def _image_will_call(self, req: dict, images: list[str]) -> bool:
        """这次请求真的会调生图接口吗（决定要不要先回一句「在画了」）。"""
        kind = req.get("kind")
        prompt = str(req.get("prompt") or "").strip()
        if kind == "gen":
            ok = bool(self.cfg.image_gen_enabled and self.cfg.image_gen_api_key)
        elif kind == "edit":
            ok = bool(self.cfg.image_gen_edit_enabled
                      and self.cfg.image_gen_enabled
                      and self.cfg.image_gen_api_key and images)
        else:
            return False
        if not ok or not prompt:
            return False
        return not re.fullmatch(r"[\w.\- ]{1,60}\.(png|jpe?g|webp|gif|bmp)",
                                prompt, re.IGNORECASE)

    # ------------------------------------------------------------------ 召唤
    def _summon_intent(self, text: str) -> bool:
        name = self.cfg.summon_name
        if not self.cfg.summon_enabled or not name:
            return False
        text = text or ""
        return any(p in text for p in (
            f"召唤{name}", f"让{name}", f"叫{name}", f"请{name}",
            f"{name}发言", f"{name}说一句", f"{name}出来"))

    @staticmethod
    def _fmt_left(seconds: float) -> str:
        total = max(0, int(round(seconds)))
        if total >= 60:
            return f"{total // 60} 分 {total % 60} 秒"
        return f"{total} 秒"

    def _summon_note_of(self, ch: Channel) -> str:
        """生成这一轮的召唤提示，顺便维护冷却。"""
        now = self._clock()
        left = (self.cfg.summon_cooldown - (now - ch.summon_at)) \
            if ch.summon_at else 0.0
        if left > 0:
            self._log.info("reply_gate 召唤%s冷却中，剩 %.0fs",
                           self.cfg.summon_name, left)
            return self._prompt("prompt_summon_cool",
                                SUMMON_COOL_PROMPT).format(
                name=self.cfg.summon_name, left=self._fmt_left(left))
        ch.summon_at = now
        self._log.info("reply_gate 召唤%s：可以发言", self.cfg.summon_name)
        return self._prompt("prompt_summon", SUMMON_PROMPT).format(
            name=self.cfg.summon_name)

    # ------------------------------------------------------------------ 改图三步
    _EDIT_ANNOUNCE = ("改图", "修图", "p图", "P图", "改张图", "改个图",
                      "帮我改", "帮我修", "发图给你改", "给你发张图")
    # 口语里的改图动词：config 里那串触发词没写全时，靠这个兜底。
    # 只认「有具体动作」的说法，避免把「帮我改一下」当成要求。
    _EDIT_HINT_RE = re.compile(
        r"去掉|删掉|抹掉|擦掉|消除|抠掉|拿掉|扣掉|加上|加个|改成|换成|变成|"
        r"调成|放大|缩小|裁一下|裁掉|旋转|翻转|打码|翻译|修一下|改一下|"
        r"p一下|P一下|不要了|换背景|换个背景|挪|移")

    def _strip_lead_name(self, text: str) -> str:
        """去掉句首的 @机器人 / 昵称，别把它当成改图要求发给画图模型。"""
        head = (text or "").strip()
        for name in self.cfg.bot_names:
            if not name:
                continue
            head = re.sub(rf"^[@＠]?{re.escape(name)}\s*", "", head)
        return head.lstrip("@＠ ：:，,。")

    def _edit_need_of(self, text: str, relaxed: bool = False) -> str:
        """「改成赛博朋克」→ 赛博朋克；没提到具体要求就返回空串。

        relaxed=True：连「把框里的字去掉其他不变」这种不带「改成」的
        口语要求也认（只在已经进入改图等待、且是本人说话时用）。
        """
        head = self._strip_lead_name(text)
        for trig in self.cfg.image_gen_edit_triggers:
            if trig and trig in head:
                rest = head.split(trig, 1)[1].strip(" ：:，,。")
                if rest:
                    # 「把这张图…」这类是宾语，整句都要留给画图模型；
                    # 「改成…」这类是动词，取后面的要求
                    if trig in ("把这张图", "把图", "这张图") \
                            or not head.startswith(trig):
                        return head[:120]
                    return rest[:120]
        if relaxed and self._EDIT_HINT_RE.search(head):
            residue = self._EDIT_HINT_RE.sub("", head)
            residue = re.sub(
                r"[帮我帮忙麻烦请你给我一下这张图这个图吧啊呀。，,！!？?～~\s]",
                "", residue)
            if len(residue) >= 2:
                return head[:120]
        return ""

    def _edit_announce(self, text: str) -> bool:
        if self._edit_need_of(text):
            return False
        return any(w in (text or "") for w in self._EDIT_ANNOUNCE)

    def _clear_edit_wait(self, ch: Channel) -> None:
        ch.edit_wait_at = 0.0
        ch.edit_wait_uid = ""
        ch.edit_wait_note = ""
        ch.edit_need = ""
        ch.edit_image = ""
        ch.edit_image_at = 0.0

    def _edit_step(self, ch: Channel, event: AstrMessageEvent,
                   text: str, refs: list[str]) -> str:
        """改图三步状态机：wait=静默等，go=三个条件齐了，""=照常处理。

        1) 先说「帮你改图」→ 记下，不回（静默等待）
        2) 发图 → 收着
        3) 说「改成赛博朋克」→ 三个齐了 → go
        """
        now = self._clock()
        if ch.edit_wait_at and now - ch.edit_wait_at \
                > self.cfg.image_edit_wait_seconds:
            self._log.info("reply_gate 改图等待超时，清掉")
            self._clear_edit_wait(ch)
        uid = str(event.get_sender_id() or "")
        addressed = self._addressed(event, text) or self._name_hit(text)
        need = self._edit_need_of(text)
        announce = self._edit_announce(text)

        if ch.edit_wait_at and uid == ch.edit_wait_uid:
            if refs:
                ch.edit_image = refs[0]
                ch.edit_image_at = now
            if not need:      # 已经收了图，下一句口语要求也算数
                need = self._edit_need_of(text, relaxed=True)
            if need:
                ch.edit_need = need
            if ch.edit_image and ch.edit_need:
                self._log.info("reply_gate 改图三条件齐了：%s",
                               ch.edit_need[:40])
                return "go"

        if announce and addressed:
            if not ch.edit_wait_at:
                ch.edit_wait_at = now
                ch.edit_wait_uid = uid
                ch.edit_wait_note = text[:80]
                self._log.info("reply_gate 改图等待：记下了，等图和改图要求")
            else:
                ch.edit_wait_at = now
            if refs:
                ch.edit_image = refs[0]
            return "wait"

        if ch.edit_wait_at and uid == ch.edit_wait_uid:
            # 只发了图 / 只说了要求：继续静默等另一样
            if refs and not need:
                return "wait"
            if need and not refs:
                return "wait"
        return ""

    def _asked_for_image(self, ch: Channel) -> bool:
        """这一批消息里有没有人明确要图（关掉「主动配图」时用来卡一道）。"""
        text = getattr(ch, "batch_text", "") or ""
        return any(w in text for w in (
            "画", "生成", "来张", "来一张", "要图", "配图", "插图",
            "p图", "P图", "改图", "表情包"))

    async def _make_image(self, req: dict, images: list[str],
                          ch: Channel | None = None) -> str | None:
        """按模型的要求产图：生图 / 改图 / 模板表情包 / 直接给链接。"""
        kind = req.get("kind")
        if kind == "url":
            url = str(req.get("url") or "")
            if not url:
                return None
            return url
        if kind == "gen":
            if not self.cfg.image_gen_enabled:
                self._log.info("reply_gate 模型想生图，但生图总开关是关的")
                self._dbg("image", "生图：跳过", status="warn",
                          text="生图总开关关着")
                return None
            if not self.cfg.image_gen_spontaneous and ch is not None \
                    and not self._asked_for_image(ch):
                self._log.info("reply_gate 模型想自己生图，但没人要图，跳过")
                self._dbg("image", "生图：跳过", status="warn",
                          fields=[("提示词", str(req.get("prompt") or "")[:300])],
                          text="没人要图，主动配图开关关着")
                return None
            self._log.info("reply_gate 模型自己要求生图：%s",
                           str(req.get("prompt"))[:60])
            return await self._gen_image(str(req.get("prompt") or ""))
        if kind == "edit":
            if not self.cfg.image_gen_edit_enabled:
                self._log.info("reply_gate 模型想改图，但改图开关是关的")
                self._dbg("image", "改图：跳过", status="warn",
                          text="改图开关关着")
                return None
            if not images:
                self._log.info("reply_gate 模型想改图，但这轮没有原图")
                self._dbg("image", "改图：跳过", status="warn",
                          text="这一轮没有原图")
                return None
            src = await self._to_local_file(images[0])
            if not src:
                self._log.warning("reply_gate 改图：原图取不到")
                self._dbg("image", "改图：跳过", status="err",
                          text="原图取不到")
                return None
            self._log.info("reply_gate 模型自己要求改图：%s",
                           str(req.get("prompt"))[:60])
            return await self._gen_image_edit(str(req.get("prompt") or ""), src)
        if kind == "meme":
            if not self.cfg.sticker_template_enabled:
                return None
            started = time.monotonic()
            tpl = str(req.get("template") or "")
            words = str(req.get("text") or "")
            self._log.info("reply_gate 表情包：模板=%s 图上字=%r",
                           tpl or "任意", words[:40])
            out = await asyncio.to_thread(self._compose_meme, tpl, words)
            self._dbg("image", "表情包合成",
                      status="ok" if out else "err",
                      elapsed=self._ms(started),
                      fields=[("模板", str(req.get("template") or "任意")[:60]),
                              ("文字", str(req.get("text") or "")[:60])],
                      text=str(out or "没找到可用模板"))
            return out
        return None

    # ------------------------------------------------------------------ 表情库
    _STICKER_SYNONYMS: tuple[tuple[str, ...], ...] = (
        ("开心", "笑", "大笑", "憋笑", "幸灾乐祸", "得意", "滑稽", "乐"),
        ("无语", "尴尬", "呆住", "沉默", "翻白眼", "困惑"),
        ("傲娇", "得意", "不爽", "不屑", "嘲讽", "斜眼", "嫌弃", "皇帝"),
        ("生气", "骂人", "愤怒", "捅刀", "持刀", "威胁", "暴躁"),
        ("哭", "委屈", "求饶", "崩溃", "悲伤", "可怜"),
        ("震惊", "惊讶", "呆住", "困惑", "问号"),
        ("撒娇", "卖萌", "喜欢", "害羞", "可爱"),
        ("馋", "流口水", "想吃", "饿"),
        ("围观", "吃瓜", "暗中观察", "观察", "偷看"),
    )

    def _sticker_root(self) -> pathlib.Path | None:
        if self.cfg.sticker_dir:
            return pathlib.Path(self.cfg.sticker_dir)
        try:
            from astrbot.core.utils.astrbot_path import get_astrbot_data_path

            return (pathlib.Path(get_astrbot_data_path()) / "plugin_data"
                    / "astrbot_plugin_sticker")
        except Exception:  # noqa: BLE001
            return None

    def _sticker_tags(self, refresh: bool = False) -> list[str]:
        """从 astrbot_plugin_sticker/index.db 读取高频短标签（缓存 60 秒）。"""
        if not self.cfg.sticker_enabled:
            return []
        now = self._clock()
        if not refresh and self._sticker_tags_at and now - self._sticker_tags_at < 60.0:
            return self._sticker_tags_cache
        root = self._sticker_root()
        db = (root / "index.db") if root is not None else None
        if db is None or not db.is_file():
            self._sticker_tags_cache = []
            self._sticker_tags_at = now
            return []
        counts: dict[str, int] = {}
        try:
            conn = sqlite3.connect(f"file:{db}?mode=ro", uri=True, timeout=2)
            try:
                for (raw_tags,) in conn.execute(
                    "SELECT tags FROM sticker WHERE COALESCE(tags,'') <> ''"
                ).fetchall():
                    for tok in re.split(r"[、,，/\s]+", str(raw_tags or "")):
                        t = tok.strip()
                        if 1 <= len(t) <= 10:
                            counts[t] = counts.get(t, 0) + 1
            finally:
                conn.close()
        except Exception:  # noqa: BLE001
            return self._sticker_tags_cache
        ranked = sorted(counts.items(), key=lambda kv: (-kv[1], len(kv[0]), kv[0]))
        self._sticker_tags_cache = [k for k, _ in ranked[:36]]
        self._sticker_tags_at = now
        return self._sticker_tags_cache

    def _sticker_note(self) -> str:
        """给主模型看表情库已有标签，避免模型瞎猜不存在的标签词。"""
        if not self.cfg.sticker_enabled:
            return ""
        tags = self._sticker_tags()
        if not tags:
            return ""
        return (
            "【可用表情库标签（仅在情绪非常贴合时在句末附 `[表情:标签]`，克制使用，优先从以下已有标签中选词）】\n"
            + "、".join(tags)
        )

    async def _sticker_pick(self, tag: str, *, umo: str = "") -> str:
        """从表情库挑一张表情：有标签时按标签及同义词精准匹配（匹配不到返回空串，不乱发）。"""
        if not self.cfg.sticker_enabled:
            return ""
        root = self._sticker_root()
        if root is None:
            return ""
        db = root / "index.db"
        if not db.is_file():
            return ""
        avoid = self._last_sticker_path.get(umo, "") if umo else ""

        def _pick() -> str:
            conn = sqlite3.connect(str(db), timeout=3)
            try:
                if not tag:
                    rows = [r[0] for r in conn.execute(
                        "SELECT path FROM sticker ORDER BY RANDOM() LIMIT 5"
                    ).fetchall()]
                else:
                    # 1) 直接子串命中
                    rows = [r[0] for r in conn.execute(
                        "SELECT path FROM sticker WHERE tags LIKE ?"
                        " ORDER BY RANDOM() LIMIT 10", (f"%{tag}%",),
                    ).fetchall()]
                    # 2) 多词拆分或同义词扩展（绝不退化到随机乱抽）
                    if not rows:
                        terms: list[str] = [
                            t.strip() for t in re.split(r"[、,，/\s]+", tag) if len(t.strip()) >= 2
                        ]
                        for grp in self._STICKER_SYNONYMS:
                            if any(g in tag or tag in g for g in grp):
                                terms.extend(grp)
                        seen_t: set[str] = set()
                        for term in terms:
                            if not term or term in seen_t:
                                continue
                            seen_t.add(term)
                            rows.extend(r[0] for r in conn.execute(
                                "SELECT path FROM sticker WHERE tags LIKE ?"
                                " ORDER BY RANDOM() LIMIT 5", (f"%{term}%",),
                            ).fetchall())
                valid = [p for p in dict.fromkeys(rows) if p and pathlib.Path(p).is_file()]
                if not valid:
                    return ""
                pool = [p for p in valid if p != avoid] or valid
                chosen = random.choice(pool)
                try:
                    with conn:
                        conn.execute(
                            "UPDATE sticker SET used_count = used_count + 1,"
                            " last_used = ? WHERE path = ?", (time.time(), chosen),
                        )
                except Exception:  # noqa: BLE001
                    pass
                return chosen
            finally:
                conn.close()

        try:
            return await asyncio.to_thread(_pick)
        except Exception as exc:  # noqa: BLE001
            self._log.warning("reply_gate 读表情库失败：%s", exc)
            return ""

    # ------------------------------------------------------------------ 表情包模板
    _TPL_EXT = (".png", ".jpg", ".jpeg", ".webp", ".bmp", ".gif")

    def _template_dir(self) -> pathlib.Path:
        """模板目录：优先使用配置路径，默认落在 plugin_data/templates。"""
        if self.cfg.sticker_template_dir:
            return pathlib.Path(self.cfg.sticker_template_dir)
        return pathlib.Path(self.queue.path).parent / "templates"

    def _templates(self, refresh: bool = False) -> list[pathlib.Path]:
        """扫模板目录。30 秒内复用结果——模型每轮都要看名字，别每轮都扫盘。"""
        now = self._clock()
        if not refresh and now - self._tpl_at < 30.0:
            return self._tpl_cache
        found: list[pathlib.Path] = []
        root = self._template_dir()
        try:
            root.mkdir(parents=True, exist_ok=True)
            for item in sorted(root.iterdir()):
                if item.is_file() and item.suffix.lower() in self._TPL_EXT:
                    found.append(item)
        except OSError as exc:
            self._log.warning("reply_gate 读模板目录失败：%s", exc)
        self._tpl_cache = found
        self._tpl_at = now
        return found

    def _template_note(self) -> str:
        """给模型看的模板清单（带每个模板的说明）。没模板就返回空串。"""
        if not self.cfg.sticker_template_enabled:
            return ""
        items = self._templates()[:24]
        if not items:
            return ""
        lines = []
        for path in items:
            note = str(self._template_layout(path).get("note") or "").strip()[:80]
            lines.append(f"- {path.stem}" + (f"：{note}" if note else ""))
        return ("[表情包模板] 可用模板：\n" + "\n".join(lines)
                + "\n用法 `[表情包:模板名|要写的字]`，字会画在模板上；不写字就发原模板图。"
                  "模板后面的说明是它的脾气，按那个来；没写说明就自己看着办。")

    def _pick_template(self, name: str) -> pathlib.Path | None:
        items = self._templates()
        if not items:
            return None
        key = (name or "").strip().strip("[]【】").lower()
        key = re.sub(r"\.(png|jpe?g|webp|bmp|gif)$", "", key).strip()
        if not key:
            return self._rng_choice(items)
        for path in items:
            if path.stem.lower() == key:
                return path
        for path in items:
            if key in path.stem.lower() or path.stem.lower() in key:
                return path
        return None

    @staticmethod
    def _font_path(bold: bool = False) -> str:
        """默认用常规字重：粗体压在小气泡里容易糊成一团。"""
        if bold:
            candidates = (
                "C:/Windows/Fonts/msyhbd.ttc",       # 微软雅黑粗体
                "C:/Windows/Fonts/msyh.ttc",
                "C:/Windows/Fonts/simhei.ttf",
                "/usr/share/fonts/opentype/noto/NotoSansCJK-Bold.ttc",
                "/usr/share/fonts/truetype/wqy/wqy-zenhei.ttc",
                "/System/Library/Fonts/PingFang.ttc",
            )
        else:
            candidates = (
                "C:/Windows/Fonts/msyh.ttc",         # 微软雅黑常规
                "C:/Windows/Fonts/msyh.ttf",
                "C:/Windows/Fonts/simhei.ttf",       # 黑体
                "/usr/share/fonts/opentype/noto/NotoSansCJK-Regular.ttc",
                "/usr/share/fonts/truetype/wqy/wqy-zenhei.ttc",
                "/System/Library/Fonts/PingFang.ttc",
                "C:/Windows/Fonts/msyhbd.ttc",
            )
        for item in candidates:
            if pathlib.Path(item).is_file():
                return item
        return ""

    @staticmethod
    def _wrap_text(draw, text: str, font, max_w: int) -> list[str]:
        lines: list[str] = []
        cur = ""
        for ch in text:
            trial = cur + ch
            if not cur or draw.textlength(trial, font=font) <= max_w:
                cur = trial
            else:
                lines.append(cur)
                cur = ch
        if cur:
            lines.append(cur)
        return lines

    def _template_layout(self, path: pathlib.Path) -> dict:
        """模板同名 .json：box/color/size/stroke 控制排版，note 给模型看的说明。"""
        meta = path.with_suffix(".json")
        if not meta.is_file():
            return {}
        try:
            mtime = meta.stat().st_mtime
        except OSError:
            mtime = 0.0
        cached = self._layout_cache.get(str(meta))
        if cached and cached[0] == mtime:
            return cached[1]
        try:
            data = json.loads(meta.read_text(encoding="utf-8"))
        except Exception as exc:  # noqa: BLE001
            self._log.warning("reply_gate 模板布局读不了 %s：%s", meta.name, exc)
            return {}
        data = data if isinstance(data, dict) else {}
        self._layout_cache[str(meta)] = (mtime, data)
        return data

    def _compose_meme(self, template: str, words: str) -> str | None:
        """把字画到模板上，返回本地图片路径；没写字就返回模板本身。"""
        path = self._pick_template(template)
        if path is None:
            self._log.info("reply_gate 没有可用的表情模板（%s）",
                           template or "任意")
            return None
        text = (words or "").strip()[:60]
        if not text:
            return str(path)
        layout = self._template_layout(path)
        bold = str(layout.get("weight") or "").strip().lower() in (
            "bold", "粗", "粗体", "700")
        font_path = self._font_path(bold=bold)
        if not font_path:
            self._log.warning("reply_gate 找不到中文字体，表情包只发原图")
            return str(path)
        try:
            from PIL import Image, ImageDraw, ImageFont

            img = Image.open(path)
            img.seek(0)                       # gif 取第一帧
            img = img.convert("RGB")
            width, height = img.size
            draw = ImageDraw.Draw(img)

            # 有 box 就画在框里（气泡/空白处），没有就画在底部通栏
            box = layout.get("box")
            area: tuple[int, int, int, int] | None = None
            if isinstance(box, (list, tuple)) and len(box) == 4:
                try:
                    bx, by, bw, bh = (int(v) for v in box)
                except (TypeError, ValueError):
                    bx = by = bw = bh = 0
                bw = max(40, min(bw, width))
                bh = max(30, min(bh, height))
                bx = max(0, min(bx, width - bw))
                by = max(0, min(by, height - bh))
                area = (bx, by, bw, bh)
            if area:
                max_w = int(area[2] * 0.94)
                max_h = area[3]
                size = int(layout.get("size") or 0) or max(
                    12, min(72, int(max_w / 4)))
            else:
                max_w = int(width * 0.92)
                max_h = int(height * 0.5)
                size = int(layout.get("size") or 0) or max(
                    14, min(72, int(width / 10)))
            font = ImageFont.truetype(font_path, size)
            lines = self._wrap_text(draw, text, font, max_w)
            # 字号一路缩到能塞进目标区域为止
            while size > 10:
                block = int(size * 1.25) * len(lines)
                if block <= max_h:
                    break
                size = int(size * 0.85)
                font = ImageFont.truetype(font_path, size)
                lines = self._wrap_text(draw, text, font, max_w)
            step = int(size * 1.25)
            if area:
                y = area[1] + max(0, (area[3] - step * len(lines)) // 2)
            else:
                margin = max(6, int(height * 0.04))
                # 最后一行整个字（含下降部）都要留在画面里，别贴边裁掉
                y = height - margin - step * (len(lines) - 1) - int(size * 1.2)
                y = max(margin, y)
            color = str(layout.get("color") or "#FFFFFF")
            # 没写 stroke 就默认黑描边（白字得靠它才看得清）；写 "" 才是真不要描边
            raw_stroke = layout.get("stroke", "#000000")
            stroke_fill = str(raw_stroke) if raw_stroke else ""
            stroke = max(1, int(size / 12)) if stroke_fill else 0
            for line in lines:
                w = draw.textlength(line, font=font)
                x = (area[0] + max(0, (area[2] - w) / 2)) if area \
                    else (width - w) / 2
                draw.text((x, y), line, font=font, fill=color,
                          stroke_width=stroke, stroke_fill=stroke_fill or None)
                y += step

            out_dir = pathlib.Path(tempfile.gettempdir()) / "astrbot_gen"
            out_dir.mkdir(parents=True, exist_ok=True)
            name = hashlib.sha256(f"{path}|{text}".encode("utf-8")).hexdigest()[:16]
            out = out_dir / f"meme_{name}.png"
            img.save(out, "PNG")
            return str(out)
        except Exception as exc:  # noqa: BLE001
            self._log.warning("reply_gate 合成表情包失败：%s", exc)
            return str(path)

    # ------------------------------------------------------------------ 分段
    def _too_dense(self, ch: Channel) -> bool:
        """短时间内已经说了很多句 → 这条不再拆，避免刷屏。"""
        if self.cfg.split_dense_count <= 0 or self.cfg.split_dense_seconds <= 0:
            return False
        window = [t for t in ch.reply_times
                  if self._clock() - t <= self.cfg.split_dense_seconds]
        return len(window) >= self.cfg.split_dense_count

    async def _split(self, text: str, umo: str = "") -> list[str]:
        """按规则把一整段拆成多条。拆不出来就原样一条。"""
        text = (text or "").strip()
        if not text or not self.cfg.split_enabled:
            return [text] if text else []
        ai_text = ""
        if self.cfg.split_mode == "words":
            parts = [text]
            for word in self.cfg.split_words:
                parts = [piece for p in parts for piece in p.split(word)]
        elif self.cfg.split_mode == "ai":
            ai_text = (await self._split_ai(text, umo=umo)) or ""
            parts = re.split(r"\|\|\|", ai_text) if "|||" in ai_text else [text]
        else:
            try:
                parts = re.split(self.cfg.split_regex, text)
            except re.error:
                parts = [text]
        # 段尾的逗号/顿号/分号读起来很怪，切完统一抹掉（句号问号感叹号保留）
        cleaned = []
        for piece in parts:
            piece = piece.strip().strip("，,、；;：:")
            if piece and len(piece) >= self.cfg.split_min_chars:
                cleaned.append(piece)
        parts = cleaned
        if not parts:
            return [text]
        limit = self.cfg.split_max_parts
        if self.cfg.split_random and limit > 1:
            # 短句少拆、长句多拆，再随机浮动一段
            want = 1 if len(text) <= 30 else min(limit, len(text) // 50 + 1)
            if self._rng() < 0.5:
                want += 1
            limit = max(1, min(limit, want))
        if len(parts) > limit:
            keep = parts[: limit - 1]
            keep.append("".join(parts[limit - 1:]))
            parts = keep
        # AI 偶尔把「你 / 我 / 他」和后半句拆开，第一条看着就像半句话；
        # 这种断点明显没断完，直接并在下一段。
        if self.cfg.split_mode == "ai" and len(parts) > 1:
            merged = [parts[0]]
            for piece in parts[1:]:
                if merged[-1][-1:] in "你我他她它您":
                    merged[-1] = merged[-1] + piece
                else:
                    merged.append(piece)
            parts = merged
        if self.cfg.split_mode == "ai" and not self._split_kept_all(text, parts):
            # 模型偶尔只回半句（后面的内容丢了），照它发就是「话说一半」
            self._log.warning("reply_gate 分段丢了内容，改发整条：%r",
                              (ai_text or "")[:80])
            self._dbg("pipe", "分段：回退整条", umo=umo,
                      fields=[("原文", text),
                              ("AI 分段输出", ai_text or "（空）")],
                      text="AI 分段和原文对不上，这一条整段发")
            return [text]
        self._dbg("pipe", "分段", umo=umo,
                  fields=[("模式", self.cfg.split_mode),
                          ("原文", text)],
                  text="\n".join(f"{i + 1}. {p}" for i, p in enumerate(parts)))
        return parts

    @staticmethod
    def _split_kept_all(text: str, parts: list[str]) -> bool:
        """分段只许挪断点，不许少字；拼不回原文就整条发。"""
        def norm(s: str) -> str:
            return re.sub(r"[\s，,、；;：:]+", "", s or "")
        return norm("".join(parts)) == norm(text)

    async def _split_ai(self, text: str, umo: str = "") -> str:
        """让判断模型决定在哪断句。失败返回空串，回退正则。"""
        raw, rec, elapsed = await self._call_aux_llm(
            "AI 断句", self._prompt("prompt_split", SPLIT_PROMPT), text[:400],
            umo=umo, temperature=0.0, timeout=8.0, require_key=True,
            fields=[("原文", text[:400])], fallback_note="按正则拆",
        )
        if rec is None or (raw is None and rec["status"] == "err"):
            return ""
        out = (raw or "").strip()
        ok = "|||" in out
        self._dbg_end(rec, status="ok" if ok else "warn",
                      elapsed=elapsed, text=out or "（空）",
                      extra=[("结果", "可拆" if ok else "没给 |||，回退正则")])
        return out if ok else ""

    # ------------------------------------------------------------------ @ 回复对象
    def _strip_at_prefix(self, text: str) -> tuple[str, str]:
        """把开头模型自己写的 @昵称 摘出来，返回 (昵称, 剩余文本)。"""
        match = re.match(r"^\s*[@＠]([^\s@＠，,。:：!?！？]{1,20})\s*", text or "")
        if not match:
            return "", text
        return match.group(1), text[match.end():].lstrip()

    def _model_at_target(self, ch: Channel, name: str) -> str:
        """模型写的昵称 -> uid：先精确，再模糊，最后查记忆里的外号。"""
        if not name:
            return ""
        return self._resolve_member(ch, name)

    async def _at_target(self, ch: Channel, text: str) -> str:
        """挑要 @ 的人：模型写的 @昵称 优先，其次文本点名，再让模型判断，最后回退发言人。"""
        if "FriendMessage" in ch.umo:          # 私聊没必要 @
            return ""
        if self.cfg.at_probability <= 0:
            return ""
        by_name = {name: uid for uid, name in self._members.items() if name}
        for name, uid in by_name.items():
            if name in text:
                return uid
        uid = await self._at_by_model(ch, text, by_name)
        return uid or ch.last_sender_uid or ""

    async def _at_by_model(self, ch: Channel, text: str,
                           by_name: dict[str, str]) -> str:
        """问判断模型：这句回复是在回应谁。失败返回空串。"""
        lines = [content for _role, content in
                 ch.recent[-(self.cfg.ai_context_lines + 1):]]
        input_text = ("群聊：\n" + "\n".join(lines)[-1200:]
                      + "\n\n机器人回复：\n" + text[:200])
        raw, rec, elapsed = await self._call_aux_llm(
            "@ 对象判断", self._prompt("prompt_at", AT_PROMPT), input_text,
            umo=ch.umo, temperature=0.0, timeout=min(self.cfg.timeout, 6.0),
            require_key=True,
            fields=[("候选", "、".join(by_name) or "（无）"), ("输入", input_text)],
        )
        if rec is None or (raw is None and rec["status"] == "err"):
            return ""
        name = (raw or "").strip().strip("「」\"'“”。，")
        self._dbg_end(rec, status="ok", elapsed=elapsed,
                      text=name or "（空）",
                      extra=[("判定", name or "不 @ 人")])
        if not name or name.upper() == "N":
            return ""
        if name in by_name:
            self._log.info("reply_gate @ 目标（模型）：%s", name)
            return by_name[name]
        for known, uid in by_name.items():          # 模型多写了几个字也能兜住
            if known and (known in name or name in known):
                self._log.info("reply_gate @ 目标（模型·模糊）：%s", known)
                return uid
        return ""

    def _reply_result(self, event: AstrMessageEvent, uid: str, text: str,
                      ch: Channel | None = None, image_path: str = ""):
        def _build_media(_mc, path_str: str):
            p = pathlib.Path(path_str).resolve()
            FileCls = getattr(_mc, "File", None)
            if p.suffix.lower() == ".gif" and FileCls is not None:
                return FileCls(name=p.name, file=str(p))
            return _mc.Image.fromFileSystem(path_str)

        if not uid and self.cfg.quote_reply and ch is not None \
                and ch.last_platform_id:
            try:
                import astrbot.api.message_components as _mc

                chain = [_mc.Reply(id=ch.last_platform_id), _mc.Plain(" " + text)]
                if image_path:
                    chain.append(_build_media(_mc, image_path))
                return event.chain_result(chain)
            except Exception:  # noqa: BLE001
                return event.plain_result(text)
        if not uid and image_path:
            try:
                import astrbot.api.message_components as _mc

                return event.chain_result([_mc.Plain(" " + text), _build_media(_mc, image_path)])
            except Exception:  # noqa: BLE001
                return event.plain_result(text)
        if not uid:
            return event.plain_result(text)
        text = re.sub(r"^[@＠]\S+\s*", "", text)     # 别和 At 段重复
        if not text.strip():
            text = " "
        try:
            import astrbot.api.message_components as _mc

            chain = []
            if uid:
                chain.append(_mc.At(qq=uid))
            chain.append(_mc.Plain(" " + text))
            if image_path:
                chain.append(_build_media(_mc, image_path))
            return event.chain_result(chain)
        except Exception:  # noqa: BLE001 - 老版本或平台不支持 At 段
            return event.plain_result(f"@{uid} {text}")

    # ------------------------------------------------------------------ 日志排版
    @classmethod
    def _disp_width(cls, text: str) -> int:
        """东亚宽度：W/F 必占两格；A（●○、全角标点）在中文字体里也占两格。"""
        return sum(2 if unicodedata.east_asian_width(ch) in ("W", "F", "A") else 1
                   for ch in text)

    @staticmethod
    def _cut(text: str, width: int) -> str:
        """按显示宽度截断，超长补省略号。"""
        out, used = "", 0
        for ch in text:
            w = 2 if unicodedata.east_asian_width(ch) in ("W", "F", "A") else 1
            if used + w > width:
                return out + "…"
            out += ch
            used += w
        return out

    def _round_log(self, flags: list[tuple[str, str, bool]]) -> str:
        """两行对齐：● 用了 / ○ 没用，列宽按东亚宽度算。"""
        col = 18
        cells = [(("● " if used else "○ ")
                  + f"{label} {self._cut(value, col - 9)}")
                 for label, value, used in flags]
        lines = []
        for start in (0, 4):
            row = "".join(c + " " * max(2, col - self._disp_width(c))
                          for c in cells[start:start + 4])
            lines.append("  " + row.rstrip())
        return "reply_gate 本轮\n" + "\n".join(lines)

    # ------------------------------------------------------------------ 预设管理页接口
    async def api_preset_list(self):
        rows = await self.queue.list_presets()
        current = await self.queue.get_meta("active_preset") or ""
        items = [{"name": r["name"],
                  "updated_at": int(r["updated_at"] or 0),
                  "current": r["name"] == current} for r in rows]
        return json_response({"items": items, "current": current})

    async def api_preset_save(self):
        payload = await request.json(default={})
        name = str(payload.get("name") or "").strip()
        if not name:
            return error_response("缺少预设名", status_code=400)
        if len(name) > 20:
            return error_response("名字太长（20 字以内）", status_code=400)
        await self.queue.save_preset(
            name, json.dumps(self._raw_cfg, ensure_ascii=False))
        self._log.info("reply_gate 预设已保存：%s", name)
        return json_response({"saved": name})

    async def api_preset_load(self):
        payload = await request.json(default={})
        name = str(payload.get("name") or "").strip()
        data = await self.queue.get_preset(name)
        if not data:
            return error_response("没有这个预设", status_code=404)
        try:
            cfg = self._preset_cfg(json.loads(data))
        except (TypeError, ValueError):
            return error_response("预设内容损坏", status_code=400)
        self._raw_cfg = cfg
        self.cfg = Config(cfg)
        await self.queue.set_meta("active_preset", name)
        self._active_preset = name
        self._log.info("reply_gate 已切换预设：%s", name)
        return json_response({"loaded": name})

    async def api_preset_del(self):
        payload = await request.json(default={})
        name = str(payload.get("name") or "").strip()
        if not name:
            return error_response("缺少预设名", status_code=400)
        await self.queue.del_preset(name)
        if await self.queue.get_meta("active_preset") == name:
            await self.queue.set_meta("active_preset", "")
            self._active_preset = ""
            self._restore_base_cfg()
        return json_response({"deleted": name})

    async def api_preset_reset(self):
        """清除当前生效预设，立刻恢复为配置面板中的参数。"""
        await self.queue.set_meta("active_preset", "")
        self._active_preset = ""
        self._restore_base_cfg()
        self._log.info("reply_gate 已恢复为配置面板默认值")
        return json_response({"reset": True})

    async def api_preset_export(self):
        name = str(request.query.get("name", "") or "").strip()
        if name:
            data = await self.queue.get_preset(name)
            if not data:
                return error_response("没有这个预设", status_code=404)
            try:
                payload = json.loads(data)
            except (TypeError, ValueError):
                return error_response("预设内容损坏", status_code=400)
        else:
            name = "当前配置"
            payload = self._raw_cfg
        return json_response({"name": name, "data": self._strip_secrets(payload)})

    async def api_preset_import(self):
        body = await request.json(default={})
        name = str(body.get("name") or "").strip()
        data = body.get("data")
        if not name:
            return error_response("缺少预设名", status_code=400)
        if isinstance(data, str):
            try:
                data = json.loads(data)
            except (TypeError, ValueError):
                return error_response("data 不是合法 JSON", status_code=400)
        if not isinstance(data, dict):
            return error_response("data 必须是对象", status_code=400)
        # 配置可能按面板分组嵌套（basics/gate/...），先拍平再认键
        if not (set(_flatten(data)) & set(DEFAULTS)):
            return error_response("这不像一份配置（没有可识别的键）", status_code=400)
        await self.queue.save_preset(name, json.dumps(data, ensure_ascii=False))
        self._log.info("reply_gate 预设已导入：%s（%d 项）", name, len(data))
        return json_response({"imported": name, "keys": len(data)})

    # ------------------------------------------------------------------ 管理页接口
    async def api_trace(self):
        """后台三栏：llm=回复模型 / image=生图 / pipe=DeepSeek 与管线处理。"""
        umo = str(request.query.get("umo", "") or "")
        limit = max(10, min(200, int(
            request.query.get("limit", 60, type=int) or 60)))
        rev = int(request.query.get("rev", 0, type=int) or 0)
        if rev and rev == self._dbg_rev:
            return json_response({"rev": rev, "changed": False, "items": []})
        buf = list(self._dbg_buf)
        if umo:
            buf = [r for r in buf
                   if not r.get("umo") or r.get("umo") == umo]
        items = []
        for rec in buf[-limit:]:
            items.append({
                "id": rec["id"],
                "at": rec["at"],
                "kind": rec["kind"],
                "title": rec["title"],
                "umo": rec.get("umo", ""),
                "umo_label": (self._session_label(rec["umo"] or "")
                              if rec.get("umo") else ""),
                "status": rec["status"],
                "elapsed": rec["elapsed"],
                "text": rec["text"][:3000],
                "fields": [{"k": f["k"], "v": f["v"][:2500]}
                           for f in rec["fields"]],
            })
        return json_response({"rev": self._dbg_rev, "changed": True,
                              "items": items, "total": len(self._dbg_buf)})

    async def api_trace_clear(self):
        removed = len(self._dbg_buf)
        self._dbg_buf.clear()
        self._dbg_rev += 1
        return json_response({"cleared": True, "removed": removed})

    async def api_queue(self):
        await self.queue.prune(self.cfg.queue_ttl)
        rows = await self.queue.rows(max(1, min(200, int(
            request.query.get("limit", 50, type=int) or 50))))
        missing = [r["umo"] for r in rows if r.get("umo") and not self._group_names.get(r["umo"])]
        if missing:
            await self._sync_astrbot_umo_aliases(missing)
        now = time.time()
        items = [{
            "id": r["id"],
            "umo": r["umo"],
            "umo_label": self._session_label(r["umo"]),
            "sender": r["sender"],
            "preview": r["preview"],
            "age": int(max(0.0, now - float(r["created_at"]))),
        } for r in rows]
        return json_response({
            "items": items,
            "total": await self.queue.count(),
            "max": self.cfg.queue_max,
            "db": self.queue.path,
        })

    async def api_queue_clear(self):
        removed = await self.queue.clear()
        self._queue_cached = 0
        self._log.info("reply_gate 队列已清空：%d 条", removed)
        return json_response({"removed": removed})

    async def api_sessions(self):
        """状态页的会话切换器：白名单 + 跑过的会话 + 有记忆的会话。"""
        items: dict[str, dict] = {}
        for umo in self.cfg.whitelist:
            if not umo or umo == "*" or umo.endswith("*"):
                continue
            items[umo] = {"umo": umo, "label": self._session_label(umo),
                          "group_name": self._group_names.get(umo, ""),
                          "whitelist": True, "active": False,
                          "rounds": 0, "memory": False, "last_reply_ago": -1}
        for umo, ch in self.channels.items():
            if not umo:
                continue
            row = items.setdefault(umo, {
                "umo": umo, "label": self._session_label(umo),
                "group_name": self._group_names.get(umo, ""),
                "whitelist": False, "active": False,
                "rounds": 0, "memory": False, "last_reply_ago": -1})
            row["rounds"] = len(ch.rounds)
            row["active"] = bool(ch.busy or ch.waiting)
            row["last_reply_ago"] = (int(self._clock() - ch.last_reply_at)
                                     if ch.last_reply_at else -1)
        try:
            for mem in await self.queue.list_memories():
                umo = str(mem.get("umo") or "")
                if not umo:
                    continue
                row = items.setdefault(umo, {
                    "umo": umo, "label": self._session_label(umo),
                    "group_name": self._group_names.get(umo, ""),
                    "whitelist": False, "active": False,
                    "rounds": 0, "memory": False, "last_reply_ago": -1})
                row["memory"] = True
        except Exception:  # noqa: BLE001
            pass
        # 优先从 AstrBot 内置 umo_aliases 数据库同步群名/好友名
        missing_umos = [u for u in items if not self._group_names.get(u)]
        if missing_umos:
            await self._sync_astrbot_umo_aliases(missing_umos)
            for u in missing_umos:
                if self._group_names.get(u):
                    items[u]["label"] = self._session_label(u)
                    items[u]["group_name"] = self._group_names[u]
        # 对仍未拿到名称的群聊，再尝试通过平台适配器调 OneBot get_group_info
        for umo, row in items.items():
            if not self._group_names.get(umo) and umo not in self._group_name_tried:
                name = await self._fetch_group_name_via_platform(umo)
                if name:
                    row["label"] = self._session_label(umo)
                    row["group_name"] = name
        ordered = sorted(items.values(),
                         key=lambda r: (not r["whitelist"], r["umo"]))
        return json_response({"items": ordered, "default": self._view_umo()})

    async def api_session_rename(self):
        """手动设置或清除某个会话的显示名称（群名备注）。"""
        payload = await request.json(default={})
        umo = str(payload.get("umo") or "").strip()
        name = str(payload.get("name") or "").strip()[:40]
        if not umo:
            return error_response("缺少 umo", status_code=400)
        if name:
            self._group_names[umo] = name
        else:
            self._group_names.pop(umo, None)
            self._group_name_tried.discard(umo)
        await self._save_group_names()
        return json_response({
            "saved": True,
            "umo": umo,
            "name": name,
            "label": self._session_label(umo),
        })

    async def api_status(self):
        umo = self._view_umo(str(request.query.get("umo", "") or ""))
        if umo and not self._group_names.get(umo):
            await self._sync_astrbot_umo_aliases([umo])
        ch = self.channels.get(umo) if umo else None
        if ch is None:
            ch = Channel(umo=umo)
        remaining = 0.0
        if ch.last_reply_at:
            remaining = max(0.0, self._active_window()
                            - (self._clock() - ch.last_reply_at))
        split_label = self.cfg.split_mode if self.cfg.split_enabled else "关"
        image_label = ("图门" if self.cfg.ai_image_gate
                       else "直传" if self.cfg.ai_vision_passthrough else "关")
        prob = ch.prob if ch.prob is not None else self.cfg.probability
        ch_state = ("生成中" if ch.busy else
                    "判断中" if ch.detecting else
                    "缓冲中" if ch.waiting else "空闲")
        return json_response({
            "version": PLUGIN_VERSION,
            "umo": umo,
            "umo_label": self._session_label(umo),
            "ai": self._ai_on,
            "enabled": ch.enabled,
            "queue": await self.queue.count(),
            "queue_max": self.cfg.queue_max,
            "since_reply": ch.since_reply,
            "active_left": int(remaining),
            "memory": ch.mem_since,
            "memory_since": ch.mem_since,
            "memory_every": self.cfg.memory_every,
            "global_notes": len(self._global_notes),
            "split": split_label,
            "split_mode": split_label,
            "image_gate": image_label,
            "image_mode": image_label,
            "search": "开" if self.cfg.ai_search_enabled else "关",
            "busy": ch.busy,
            "ch_state": ch_state,
            "pending": len(ch.pending),
            "rounds": len(ch.rounds),
            "prob": prob,
            "ai_sample": self.cfg.ai_sample,
            "templates": len(self._templates()),
            "members": len(self._members),
            "avatars": len(self._avatars),
            "sessions_count": len(self.channels),
            "provider": self._last_provider_label or "-",
            "preset": self._active_preset or "配置面板",
            "bot_names": "、".join(self.cfg.bot_names) or "-",
            "uptime": int(max(0.0, time.time() - self._started_at)),
            "inflight": self._inflight,
            "last_reply_ago": (int(self._clock() - ch.last_reply_at)
                               if ch.last_reply_at else -1),
            "prompts_custom": [k for k, v in self.cfg.prompts.items() if v],
            "last_error": ch.last_error,
            "image_gen": "开" if self.cfg.image_gen_enabled else "关",
            "image_jobs": len(self._image_jobs),
        })

    async def api_rounds(self):
        umo = self._view_umo(str(request.query.get("umo", "") or ""))
        ch = self.channels.get(umo) if umo else None
        rounds = []
        if ch is not None:
            for rec in ch.rounds[-20:]:
                msgs = []
                for m in rec["messages"]:
                    msgs.append({
                        **m,
                        "packed_in": list(ch.pack_rounds.get(m["id"], [])),
                    })
                rounds.append({
                    "index": rec["index"],
                    "at": rec["at"],
                    "reply_to": rec.get("reply_to") or {},
                    "at_uid": rec.get("at_uid", ""),
                    "messages": msgs,
                    "reply": rec["reply"][:300],
                    "parts": [x[:200] for x in rec["parts"]],
                    "status": rec["status"],
                })
        state = dict(ch.last_state) if ch is not None else {}
        if ch is not None:
            state.update({
                "version": PLUGIN_VERSION,
                "ai": self._ai_on,
                "enabled": ch.enabled,
                "queue": await self.queue.count(),
                "queue_max": self.cfg.queue_max,
                "inflight": self._inflight,
                "memory_since": ch.mem_since,
                "memory_every": self.cfg.memory_every,
                "active_left": int(max(
                    0.0, self._active_window()
                    - (self._clock() - ch.last_reply_at))) if ch.last_reply_at else 0,
                "last_reply_ago": (int(self._clock() - ch.last_reply_at)
                                   if ch.last_reply_at else -1),
                "last_error": ch.last_error,
                "split_mode": self.cfg.split_mode if self.cfg.split_enabled else "关",
                "image_mode": ("图门" if self.cfg.ai_image_gate
                               else "直传" if self.cfg.ai_vision_passthrough else "关"),
                "search": "开" if self.cfg.ai_search_enabled else "关",
                "prompts_custom": [k for k, v in self.cfg.prompts.items() if v],
            })
        standalone = []
        if ch is not None:
            for item in ch.msglog:
                if item["replied"]:
                    continue
                standalone.append(dict(item))
        return json_response({"umo": umo, "rounds": rounds,
                              "standalone": standalone, "state": state})

    # ------------------------------------------------------------------ 记忆管理页接口
    async def api_memory_list(self):
        rows = await self.queue.list_memories()
        missing = [r["umo"] for r in rows if r.get("umo") and not self._group_names.get(r["umo"])]
        if missing:
            await self._sync_astrbot_umo_aliases(missing)
        items = []
        for row in rows:
            try:
                data = json.loads(row["data"])
            except (TypeError, ValueError):
                data = {}
            items.append({
                "umo": row["umo"],
                "umo_label": self._session_label(row["umo"]),
                "updated_at": int(row["updated_at"] or 0),
                "members": len(data.get("members") or []),
                "topics": len(data.get("topics") or []),
                "data": data,
            })
        return json_response({"items": items})

    async def api_global_notes_get(self):
        return json_response({"items": list(self._global_notes), "max": 30})

    async def api_global_notes_save(self):
        payload = await request.json(default={})
        raw = payload.get("items")
        if isinstance(raw, str):
            raw = [line for line in raw.splitlines()]
        if not isinstance(raw, list):
            return error_response("items 必须是数组", status_code=400)
        self._global_notes = self._clean_global_notes(raw)
        await self._save_global_notes()
        self._log.info("reply_gate 全局永久记忆已保存：%d 条", len(self._global_notes))
        return json_response({"saved": True, "items": list(self._global_notes)})

    @staticmethod
    def _clean_global_notes(items: list) -> list[str]:
        out: list[str] = []
        seen: set[str] = set()
        for raw in items:
            text = str(raw or "").strip()[:200]
            if not text or text in seen:
                continue
            seen.add(text)
            out.append(text)
            if len(out) >= 30:
                break
        return out

    async def _save_global_notes(self) -> None:
        try:
            await self.queue.set_meta(
                "global_notes",
                json.dumps(self._global_notes, ensure_ascii=False),
            )
        except Exception as exc:  # noqa: BLE001
            self._log.warning("reply_gate 保存全局永久记忆失败：%s", exc)

    def _global_memory_note(self) -> str:
        if not self._global_notes:
            return ""
        lines = ["[全局永久记忆（长期有效，不可遗忘）]"]
        for i, item in enumerate(self._global_notes, 1):
            lines.append(f"{i}. {item}")
        return "\n".join(lines)

    async def api_memory_save(self):
        payload = await request.json(default={})
        umo = str(payload.get("umo") or "").strip()
        data = payload.get("data")
        if not umo:
            return error_response("缺少 umo", status_code=400)
        if isinstance(data, str):
            try:
                data = json.loads(data)
            except (TypeError, ValueError):
                return error_response("data 不是合法 JSON", status_code=400)
        if not isinstance(data, dict):
            return error_response("data 必须是对象", status_code=400)
        clean = {
            "members": [
                {"name": str(m.get("name", ""))[:20],
                 "traits": [str(t)[:20] for t in (m.get("traits") or [])[:3]]}
                for m in (data.get("members") or [])[: self.cfg.memory_max_members]
                if isinstance(m, dict) and m.get("name")
            ],
            "topics": [str(x)[:20] for x in
                       (data.get("topics") or [])[: self.cfg.memory_max_topics]],
            "facts": [str(x)[:40] for x in
                      (data.get("facts") or [])[: self.cfg.memory_max_facts]
                      if isinstance(x, str) and x.strip()],
        }
        await self.queue.save_memory(umo, json.dumps(clean, ensure_ascii=False))
        ch = self.channels.get(umo)
        if ch is not None:
            ch.memory = clean
        self._log.info("reply_gate 记忆已手动保存：%s", umo)
        return json_response({"saved": True, "data": clean})

    async def api_memory_clear(self):
        payload = await request.json(default={})
        umo = str(payload.get("umo") or "").strip()
        if not umo:
            return error_response("缺少 umo", status_code=400)
        await self.queue.clear_memory(umo)
        ch = self.channels.get(umo)
        if ch is not None:
            ch.memory = None
            ch.mem_since = 0
        return json_response({"cleared": True})

    # ------------------------------------------------------------------ 记忆
    async def _load_memory(self, ch: Channel) -> None:
        if not self.cfg.memory_enabled:
            return
        raw = await self.queue.load_memory(ch.umo)
        if not raw:
            return
        try:
            ch.memory = json.loads(raw)
        except (TypeError, ValueError):
            ch.memory = None

    def _memory_note(self, ch: Channel) -> str:
        mem = ch.memory or {}
        members = mem.get("members") or []
        topics = mem.get("topics") or []
        if not members and not topics:
            return ""
        parts = ["[群聊记忆]"]
        if members:
            who = "；".join(
                f"{m.get('name', '?')}（{'、'.join(m.get('traits') or [])}）"
                for m in members[: self.cfg.memory_max_members]
                if isinstance(m, dict)
            )
            parts.append(f"成员：{who}")
        if topics:
            parts.append("最近话题：" + "、".join(
                str(x)[:20] for x in topics[: self.cfg.memory_max_topics]))
        facts = mem.get("facts") or []
        if facts:
            parts.append("事实：" + "；".join(
                str(x)[:40] for x in facts[: self.cfg.memory_max_facts]))
        return "\n".join(parts)

    async def _maybe_update_memory(self, ch: Channel) -> bool:
        if not self.cfg.memory_enabled or ch.mem_since < self.cfg.memory_every:
            return False
        lines = [content for _role, content in ch.recent[-40:]]
        if len(lines) < 10:
            return False
        old = json.dumps(ch.memory, ensure_ascii=False) if ch.memory else "（无）"
        recent_text = "\n".join(lines)[-2000:]
        raw, rec, elapsed = await self._call_aux_llm(
            "更新长期记忆", self._prompt("prompt_memory", MEMORY_PROMPT),
            f"旧记忆：{old}\n\n最近记录：\n{recent_text}",
            umo=ch.umo, temperature=0.0, timeout=20.0, require_key=True,
            fields=[("旧记忆", old[:1200]), ("最近记录", recent_text)],
        )
        if rec is None or (raw is None and rec["status"] == "err"):
            return False
        raw = raw or ""
        start, end = raw.find("{"), raw.rfind("}")
        if start < 0 or end <= start:
            self._dbg_end(rec, status="warn", elapsed=elapsed,
                          text=raw or "（空）",
                          extra=[("结果", "没给出 JSON，记忆不更新")])
            return False
        try:
            mem = json.loads(raw[start:end + 1])
        except (TypeError, ValueError):
            self._dbg_end(rec, status="warn", elapsed=elapsed,
                          text=raw,
                          extra=[("结果", "JSON 解析失败，记忆不更新")])
            return False
        if not isinstance(mem, dict):
            self._dbg_end(rec, status="warn", elapsed=elapsed,
                          text=raw, extra=[("结果", "不是对象，记忆不更新")])
            return False
        mem["members"] = [
            {"name": str(m.get("name", ""))[:20],
             "traits": [str(t)[:20] for t in (m.get("traits") or [])[:3]]}
            for m in (mem.get("members") or [])[: self.cfg.memory_max_members]
            if isinstance(m, dict) and m.get("name")
        ]
        mem["topics"] = [str(x)[:20] for x in
                         (mem.get("topics") or [])[: self.cfg.memory_max_topics]]
        mem["facts"] = [str(x)[:40] for x in
                        (mem.get("facts") or [])[: self.cfg.memory_max_facts]
                        if isinstance(x, str) and x.strip()]
        ch.memory = mem
        ch.mem_since = 0
        await self.queue.save_memory(ch.umo, json.dumps(mem, ensure_ascii=False))
        self._dbg_end(rec, status="ok", elapsed=elapsed, text=raw,
                      extra=[("结果", f"记下 {len(mem['members'])} 人 / "
                              f"{len(mem['topics'])} 个话题")])
        self._log.info("reply_gate 记忆已更新：%d 人 / %d 个话题",
                       len(mem["members"]), len(mem["topics"]))
        return True

    # ------------------------------------------------------------------ 联网检索
    def _search_url(self) -> str:
        base = (self.cfg.ai_api_base or "").strip().rstrip("/")
        for suffix in ("/chat/completions", "/v1"):
            if base.endswith(suffix):
                base = base[: -len(suffix)]
        return base.rstrip("/") + "/v1/tools/search"

    async def _image_search_query(self, ch: Channel, ref: str) -> str:
        """让回复模型看图猜一个检索词（作品+角色），比视觉描述好用。"""
        provider = await self._provider(ch.umo)
        if provider is None:
            return ""
        try:
            resp = await asyncio.wait_for(
                self._invoke(provider, IMAGE_QUERY_PROMPT, [], "", [ref],
                             purpose="猜检索词", umo=ch.umo),
                timeout=min(self.cfg.timeout, 20.0),
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001
            self._log.info("reply_gate 图检索词（模型）失败：%s", exc)
            return ""
        raw = (self._text_of(resp) or "").strip()
        line = raw.splitlines()[0].strip().strip('"“”「」『』`*')
        line = self._clean_image_query(line)
        if line:
            self._log.info("reply_gate 图检索词（模型）：%s", line)
        return line[:36]

    async def _maybe_search(self, ch: Channel, batch: list[tuple[str, str]],
                            force: bool = False,
                            images: list[str] | None = None) -> tuple[str, str]:
        """问 DeepSeek 要不要查；要就查，返回 (给模型看的备注, 检索词)。

        force=True：这一轮带图，跳过「要不要查」直接查（图里的角色/梗值得一搜）。
        """
        if not self.cfg.ai_search_enabled or not self.cfg.ai_api_key:
            return "", ""
        if force:
            guess = ""
            if self.cfg.ai_model_search and images:
                guess = await self._image_search_query(ch, images[0])
            desc = self._image_query(ch, batch)
            if guess and desc and desc not in guess:
                query = f"{guess} {desc}"[:60]
            else:
                query = guess or desc
            if not query and images:
                # 兜底：用视觉描述抠一个检索词（带缓存）
                descs = await self._describe_images(images[:1], umo=ch.umo)
                if descs:
                    query = self._clean_image_query(
                        re.split(r"[。\n；]", descs[0])[0])
                    self._log.info("reply_gate 图检索词（视觉）：%s", query)
            if not query:
                self._log.info("reply_gate 带图但抠不出检索词，跳过联网")
                return "", ""
        elif self.cfg.ai_search_force:
            query = self._text_query(batch)
            if not query:
                return "", ""
        else:
            joined = "\n".join(text for _name, text in batch)
            if not self.cfg.ai_search_always and not any(
                hint in joined for hint in _SEARCH_HINTS
            ):
                return "", ""
            query = await self._search_query(ch)
            if not query:
                return "", ""
        results = await self._web_search(query)
        if not results:
            self._log.info("reply_gate 检索「%s」没有结果", query)
            self._dbg("pipe", "联网检索", umo=ch.umo, status="err",
                      text="没有搜到结果", fields=[("检索词", query)])
            return "", query

        lines = [f"[联网检索 · 关键词：{query}]"]
        for i, item in enumerate(results, 1):
            title = (item.get("title") or "").strip()[:60]
            summary = " ".join((item.get("summary") or "").split())[:180]
            site = (item.get("site_name") or "").strip()
            date = (item.get("date") or "")[:10]
            tail = "，".join(x for x in (site, date) if x)
            lines.append(f"{i}. {title}：{summary}" + (f"（{tail}）" if tail else ""))
        lines.append("（以上为检索结果，可能过时或有误；引用时别念网址）")
        note = "\n".join(lines)
        self._dbg("pipe", "联网检索", umo=ch.umo,
                  fields=[("检索词", query), ("结果条数", len(results))],
                  text=note)
        ch.search_memo = note
        ch.search_at = self._clock()
        return note, query

    _Q_PLACEHOLDER = ("[图片]", "[表情]", "[动画表情]", "图片", "表情", "")

    @staticmethod
    def _clean_image_query(text: str) -> str:
        """把转写收拾成能搜的词：去掉「认不出：」「画面中」这类前缀和标点。"""
        q = (text or "").strip()
        q = re.sub(
            r"^(?:认不出(?:来)?|看不出|不确定|这是一张|一张|"
            r"画面中|图片中|图中)[：:，,、。.\s]*", "", q)
        q = re.sub(r"^(?:画面|背景|主体)[：:，,、。.\s]*", "", q)
        q = q.replace("、", " ").replace("，", " ").replace(",", " ")
        q = re.sub(r"\s+", " ", q).strip(" 。.，,、")
        if q in ("图片", "表情", "[图片]", "[表情]", "[动画表情]"):
            return ""
        return q[:30]

    def _image_query(self, ch: Channel, batch: list[tuple[str, str]]) -> str:
        """从最近的图片转写里抠出一句检索词；抠不出来就用本批文字。"""
        for _role, content in reversed(ch.recent):
            if "[图片]" in content and "转写:" in content:
                tail = content.split("转写:", 1)[1].strip(" []")
                head = re.split(r"[。\n；]", tail)[0].strip()
                head = self._clean_image_query(head)
                if head and head not in self._Q_PLACEHOLDER:
                    return head
        if batch:
            text = self._clean_image_query(
                " ".join(batch[-1][1].split())[:36])
            if text and text not in self._Q_PLACEHOLDER:
                return text
        return ""

    def _text_query(self, batch: list[tuple[str, str]]) -> str:
        """没图时强制联网用的检索词：本批文字，去掉占位符和纯笑声。"""
        joined = " ".join(text for _name, text in batch if text)
        cleaned = re.sub(r"\[[^\]]{0,12}\]", " ", joined)
        cleaned = " ".join(cleaned.split())
        if len(cleaned) < 4 or re.fullmatch(
                r"[哈hH草6？?！!。，,～~…\s]+", cleaned):
            return ""
        return cleaned[:40]

    async def _search_query(self, ch: Channel) -> str:
        """让判断模型回 `Y|检索词` 或 `N`。"""
        lines = [content for _role, content in
                 ch.recent[-(self.cfg.ai_context_lines + 1):]]
        input_text = "\n".join(lines)[-1500:]
        raw, rec, elapsed = await self._call_aux_llm(
            "要不要联网", self._prompt("prompt_search", SEARCH_DECISION_PROMPT),
            input_text, umo=ch.umo, temperature=0.0,
            timeout=min(self.cfg.timeout, 15.0),
            fields=[("输入", input_text)],
        )
        if rec is None or (raw is None and rec["status"] == "err"):
            return ""
        raw = (raw or "").strip()
        if not raw or raw.upper().startswith("N"):
            self._log.info("[deepseek]:[不查] %dms", elapsed)
            self._dbg_end(rec, status="ok", elapsed=elapsed,
                          text=raw or "（空）", extra=[("决定", "不查")])
            return ""
        if "|" in raw:
            query = raw.split("|", 1)[1].strip()
        else:
            query = re.sub(r"^Y[:：]?", "", raw, flags=re.I).strip()
        query = " ".join(query.split())[:40].strip("。 .，,")
        self._log.info("[deepseek]:[查] %dms %s", elapsed, query or "(空)")
        self._dbg_end(rec, status="ok", elapsed=elapsed, text=raw,
                      extra=[("决定", "查"), ("检索词", query or "（空）")])
        return query

    async def _web_search(self, query: str) -> list[dict]:
        url = self._search_url()
        payload = {
            "query": query[:128],
            "count": self.cfg.ai_search_count,
            "need_content": False,
        }
        started = time.monotonic()
        try:
            status, body = await asyncio.wait_for(
                self._post(url, payload, self._headers()), timeout=20.0,
            )
        except asyncio.TimeoutError:
            self._log.warning("reply_gate 检索超时")
            return []
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001
            self._log.warning("reply_gate 检索失败：%s", exc)
            return []
        if status != 200:
            self._log.warning("reply_gate 检索 HTTP %s：%s", status,
                              (body or "")[:200])
            return []
        try:
            data = json.loads(body)
        except (TypeError, ValueError):
            return []
        items = data.get("results") or []
        picked = [item for item in items if isinstance(item, dict)][: self.cfg.ai_search_count]
        self._log.info("reply_gate 检索接口 %dms → %d 条",
                       int((time.monotonic() - started) * 1000), len(picked))
        return picked

    _ASK_ABOUT_IMAGE = ("这是谁", "这是啥", "这是什么", "什么图", "哪部", "出处",
                        "谁啊", "认得出", "认得吗", "认识吗", "什么角色",
                        "什么梗", "像谁", "谁画的", "哪来的", "图里是")

    async def _image_useful(self, ch: Channel) -> bool:
        """让 DeepSeek 判断：这张图值不值得给回复模型看原图。失败按「值得」处理。"""
        recent = [content for _role, content in ch.recent[-6:]]
        joined = "\n".join(recent)
        for content in reversed(recent):
            if "转写:" not in content:
                continue
            tail = content.split("转写:", 1)[1][:24]
            if "认不出" in tail or "看不出" in tail:
                self._log.info("[图门] 转写认不出 → 直接给原图")
                self._dbg("pipe", "图门：直接给原图", umo=ch.umo,
                          text="转写认不出，原图交给回复模型")
                return True
            break
        if any(w in joined for w in self._ASK_ABOUT_IMAGE):
            self._log.info("[图门] 有人在问这张图 → 直接给原图")
            self._dbg("pipe", "图门：直接给原图", umo=ch.umo,
                      text="消息里有人在问这张图，原图交给回复模型")
            return True
        lines = [content for _role, content in
                 ch.recent[-(self.cfg.ai_context_lines + 1):]]
        input_text = "\n".join(lines)[-1600:]
        raw, rec, elapsed = await self._call_aux_llm(
            "图门判断", self._prompt("prompt_image_gate", IMAGE_GATE_PROMPT),
            input_text, umo=ch.umo, temperature=0.0,
            timeout=min(self.cfg.timeout, 15.0),
            fields=[("输入", input_text)], fallback_note="按给原图处理",
        )
        if rec is None or (raw is None and rec["status"] == "err"):
            return True
        verdict = self._parse_verdict(raw)
        self._log.info("[deepseek]:[图 %s] %dms", "要" if verdict else "不要",
                       elapsed)
        self._dbg_end(rec, status="ok" if verdict is not None else "warn",
                      elapsed=elapsed, text=raw or "（空）",
                      extra=[("判定", "给原图" if verdict is None
                              else ("给原图" if verdict else "只给转写"))])
        return True if verdict is None else bool(verdict)

    async def _describe_images(self, refs: list[str],
                               umo: str = "") -> list[str]:
        """一张一张调 DeepSeek 识图，带缓存（同一张图不重复花钱）。"""
        out: list[str] = []
        for ref in refs:
            key = hashlib.sha1(ref.encode("utf-8")).hexdigest()[:16]
            cached = self._img_cache.get(key)
            if cached:
                out.append(cached)
                continue
            desc = await self._describe_one(ref, umo=umo)
            if desc:
                out.append(desc)
                self._img_cache[key] = desc
                if len(self._img_cache) > 100:
                    self._img_cache.pop(next(iter(self._img_cache)), None)
        return out

    async def _describe_one(self, ref: str, umo: str = "", *,
                            prompt_override: str = "",
                            title: str = "识图转写") -> str | None:
        url = self._endpoint()
        model = self.cfg.ai_vision_model or self.cfg.ai_model
        if not url or not model or not self.cfg.ai_api_key:
            return None
        prompt = (prompt_override
                  or self.cfg.ai_vision_prompt
                  or self._prompt("prompt_vision", VISION_PROMPT))
        img_url = (self._shrink(ref) if self.cfg.ai_vision_detail == "medium"
                   else ref)
        payload = {
            "model": model,
            "messages": [{"role": "user", "content": [
                {"type": "text", "text": prompt},
                {"type": "image_url",
                 "image_url": {
                     "url": img_url,
                     "detail": ("low" if self.cfg.ai_vision_detail == "low"
                                else "high"),
                 }},
            ]}],
            "temperature": 0,
        }
        payload.update(self._thinking())
        started = time.monotonic()
        rec = self._dbg(
            "pipe", title, umo=umo, status="run",
            fields=[("模型", model), ("图片", self._describe_ref(ref)),
                    ("提示词", prompt)])
        try:
            status, body = await asyncio.wait_for(
                self._post(url, payload, self._headers()),
                timeout=min(self.cfg.timeout, 25.0),
            )
        except asyncio.TimeoutError:
            self._log.warning("reply_gate 识图超时。")
            self._dbg_end(rec, status="err", elapsed=self._ms(started),
                          extra=[("错误", "识图超时")])
            return None
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001
            self._log.warning("reply_gate 识图异常：%s", exc)
            self._dbg_end(rec, status="err", elapsed=self._ms(started),
                          extra=[("错误", str(exc))])
            return None
        if status != 200:
            self._log.warning("reply_gate 识图 HTTP %s：%s", status,
                              (body or "")[:200])
            self._dbg_end(rec, status="err", elapsed=self._ms(started),
                          extra=[("HTTP", f"{status} {(body or '')[:300]}")])
            return None
        try:
            data = json.loads(body)
        except (TypeError, ValueError):
            self._dbg_end(rec, status="err", elapsed=self._ms(started),
                          extra=[("错误", "返回不是 JSON")])
            return None
        text = (self._extract(data) or "").strip()
        if not text:
            self._dbg_end(rec, status="warn", elapsed=self._ms(started),
                          extra=[("结果", "空")])
            return None
        text = " ".join(text.split())[:300]
        self._log.info("reply_gate 识图 %dms：%s",
                       int((time.monotonic() - started) * 1000), text)
        self._dbg_end(rec, status="ok", elapsed=self._ms(started), text=text)
        return text

    @staticmethod
    def _merge_desc(text: str, descs: list[str]) -> str:
        """统一成 `昵称: [图片][转写: 描述]`，让模型知道这是图片转写而不是原话。"""
        body = "；".join(descs)
        if not text or text.startswith("[图片") or text.startswith("[表情"):
            return f"[图片][转写: {body}]"
        return f"{text} [图片][转写: {body}]"

    # ------------------------------------------------------------------ 语音转写
    @staticmethod
    def _decode_file_uri(uri: str) -> str:
        """把 file:/// URI 解码成本地路径（兼容 Windows 盘符与 UNC）。"""
        parsed = urlsplit(uri)
        path = unquote(parsed.path or "")
        if parsed.netloc and parsed.netloc.lower() != "localhost":
            return f"//{parsed.netloc}{path}"
        if re.match(r"^/[A-Za-z]:", path):
            path = path[1:]
        return path

    @staticmethod
    def _audio_meta(data: bytes, hint_name: str = "") -> tuple[str, str]:
        """根据文件头识别音频扩展名和 MIME 类型。"""
        if len(data) >= 12 and data[:4] == b"RIFF" and data[8:12] == b"WAVE":
            return "audio.wav", "audio/wav"
        if data.startswith(b"ID3") or (len(data) >= 2 and data[0] == 0xFF and (data[1] & 0xE0) == 0xE0):
            return "audio.mp3", "audio/mpeg"
        if data.startswith(b"OggS"):
            return "audio.ogg", "audio/ogg"
        if data.startswith(b"fLaC"):
            return "audio.flac", "audio/flac"
        if data.startswith(b"#!AMR"):
            return "audio.amr", "audio/amr"
        if b"#!SILK" in data[:16]:
            return "audio.silk", "application/octet-stream"
        ext = Path(hint_name).suffix.lower() if hint_name else ""
        if ext in (".wav", ".mp3", ".ogg", ".flac", ".m4a", ".webm", ".amr"):
            mime = {
                ".wav": "audio/wav", ".mp3": "audio/mpeg", ".ogg": "audio/ogg",
                ".flac": "audio/flac", ".m4a": "audio/mp4", ".webm": "audio/webm",
                ".amr": "audio/amr",
            }[ext]
            return f"audio{ext}", mime
        return "audio.wav", "audio/wav"

    def _voice_refs(self, event: AstrMessageEvent) -> list[str]:
        """提取消息中的 Record 语音引用（优先本地文件路径，其次 file:/// / base64:// / URL）。"""
        out: list[str] = []
        try:
            comps = event.get_messages() or []
        except Exception:  # noqa: BLE001
            return out
        for comp in comps:
            if type(comp).__name__ != "Record":
                continue
            candidates = [getattr(comp, attr, None) for attr in ("path", "file", "url")]
            chosen = ""
            for value in candidates:
                if not isinstance(value, str) or not value.strip():
                    continue
                v = value.strip()
                if v.lower().startswith("file://"):
                    local = self._decode_file_uri(v)
                    if Path(local).is_file():
                        chosen = local
                        break
                elif Path(v).is_file():
                    chosen = v
                    break
            if not chosen:
                for value in candidates:
                    if isinstance(value, str) and value.strip():
                        v = value.strip()
                        chosen = (self._decode_file_uri(v)
                                  if v.lower().startswith("file://") else v)
                        break
            if chosen:
                out.append(chosen)
                self._log.info("reply_gate 语音引用：%s", self._describe_ref(chosen))
            if len(out) >= self.cfg.ai_voice_max_count:
                break
        return out

    async def _read_audio_bytes(self, ref: str) -> tuple[bytes, str, str, str] | None:
        """把语音引用读成 (bytes, filename, mime, local_path_or_empty)，上限 8MB。"""
        max_bytes = 8 * 1024 * 1024
        low = ref.lower()
        local_path = ""
        raw: bytes | None = None
        hint_name = ""
        try:
            if low.startswith("base64://"):
                raw = base64.b64decode(ref[len("base64://"):])
            elif low.startswith("data:") and "," in ref:
                raw = base64.b64decode(ref.split(",", 1)[1])
            elif low.startswith(("http://", "https://")):
                raw = await self._fetch_bytes(ref)
                hint_name = urlsplit(ref).path
            else:
                path_str = self._decode_file_uri(ref) if low.startswith("file://") else ref
                p = Path(path_str)
                if p.is_file():
                    local_path = str(p)
                    hint_name = p.name
                    if p.stat().st_size <= max_bytes:
                        raw = p.read_bytes()
        except Exception as exc:  # noqa: BLE001
            self._log.warning("reply_gate 读取语音失败：%s", exc)
            return None
        if not raw or len(raw) > max_bytes:
            return None
        fname, mime = self._audio_meta(raw, hint_name)
        return raw, fname, mime, local_path

    async def _transcribe_via_astrbot_stt(self, ref: str, local_path: str,
                                          raw: bytes, fname: str,
                                          umo: str = "") -> str | None:
        """尝试调用 AstrBot 内置的 STT 提供商（若已配置）。"""
        ctx = getattr(self, "context", None)
        if ctx is None:
            return None
        stt = None
        try:
            getter_async = getattr(ctx, "get_using_stt_provider_async", None)
            if callable(getter_async):
                stt = await getter_async(umo) if umo else await getter_async()
            else:
                getter = getattr(ctx, "get_using_stt_provider", None)
                if callable(getter):
                    stt = getter(umo) if umo else getter()
        except Exception:  # noqa: BLE001
            stt = None
        if stt is None or not hasattr(stt, "get_text"):
            return None
        tmp_path: Path | None = None
        target = local_path
        try:
            if not target:
                tmp_path = Path(tempfile.gettempdir()) / f"rg_voice_{hashlib.sha1(raw).hexdigest()[:12]}_{fname}"
                tmp_path.write_bytes(raw)
                target = str(tmp_path)
            res = await asyncio.wait_for(
                stt.get_text(audio_url=target),
                timeout=min(max(self.cfg.timeout, 15.0), 35.0),
            )
            return (res or "").strip() or None
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001
            self._log.warning("reply_gate AstrBot STT 调用失败：%s", exc)
            return None
        finally:
            if tmp_path is not None:
                try:
                    tmp_path.unlink(missing_ok=True)
                except OSError:
                    pass

    @staticmethod
    def _build_voice_url(base: str, suffix: str) -> str:
        b = (base or "").rstrip("/")
        if not b:
            return ""
        if b.endswith(suffix):
            return b
        if b.endswith("/v1"):
            return b + suffix
        return b + "/v1" + suffix

    def _infer_voice_mode(self) -> tuple[str, str, str, str]:
        """解析实际使用的语音转写后端：(mode, base, key, model)。"""
        c = self.cfg
        mode = c.ai_voice_mode
        base = c.ai_voice_api_base or c.ai_api_base
        key = c.ai_voice_api_key or c.ai_api_key
        model = c.ai_voice_model
        if mode != "auto":
            return mode, base, key, model
        if c.ai_voice_api_base:
            low = c.ai_voice_api_base.lower()
            if "deepseek" in low or low.endswith("/tools/asr"):
                return "deepseek_asr", base, key, model
            if low.endswith("/chat/completions") or model.lower().startswith(("gemini", "gpt-4o", "qwen")):
                return "chat_audio", base, key, model
            return "whisper", base, key, model
        if base and key:
            if "deepseek" in base.lower() or base.lower().endswith("/tools/asr"):
                return "deepseek_asr", base, key, model
            return "whisper", base, key, model
        return "astrbot_stt", base, key, model

    async def _cache_voice_refs(self, ch: Channel, sender: str,
                                refs: list[str], umo: str = "") -> int:
        """原生语音直传：立即将语音读为 data URL 缓存到频道队列，避免事件结束后临时音频被框架清理。"""
        now = self._clock()
        added = 0
        for ref in refs[: self.cfg.ai_voice_max_count]:
            loaded = await self._read_audio_bytes(ref)
            if loaded:
                raw, fname, mime, _local_path = loaded
                b64 = base64.b64encode(raw).decode("ascii")
                cached_ref = f"data:{mime};base64,{b64}"
                size_kb = max(1, len(raw) // 1024)
                self._log.info("reply_gate 语音直传缓存：%s (%d KB, %s)",
                               fname, size_kb, mime)
                self._dbg("pipe", "语音直传缓存", umo=umo, status="ok",
                          fields=[("发送者", sender),
                                  ("音频", f"{fname} ({size_kb} KB, {mime})")],
                          text="跳过转写，等待随本轮请求直传给主回复模型")
            else:
                cached_ref = ref
                self._log.info("reply_gate 语音直传缓存（原引用）：%s",
                               self._describe_ref(ref))
            ch.audios.append((now, sender, cached_ref))
            added += 1
        del ch.audios[:-6]
        return added

    async def _transcribe_voices(self, refs: list[str],
                                 umo: str = "") -> list[str]:
        """逐段转写语音，带内容哈希缓存避免重复计费。"""
        out: list[str] = []
        for ref in refs[: self.cfg.ai_voice_max_count]:
            loaded = await self._read_audio_bytes(ref)
            if not loaded:
                continue
            raw, fname, mime, local_path = loaded
            key = hashlib.sha1(raw).hexdigest()[:16]
            cached = self._voice_cache.get(key)
            if cached:
                out.append(cached)
                continue
            text = await self._transcribe_one(
                ref, raw, fname, mime, local_path, umo=umo)
            if text:
                out.append(text)
                self._voice_cache[key] = text
                if len(self._voice_cache) > 100:
                    self._voice_cache.pop(next(iter(self._voice_cache)), None)
        return out

    async def _transcribe_one(self, ref: str, raw: bytes, fname: str,
                              mime: str, local_path: str,
                              umo: str = "") -> str | None:
        started = time.monotonic()
        mode, base, key, model = self._infer_voice_mode()

        # auto 模式且未显式填专用地址时，优先尝一次 AstrBot 已启用的 STT（失败自动回退）
        if self.cfg.ai_voice_mode == "auto" and not self.cfg.ai_voice_api_base:
            stt_text = await self._transcribe_via_astrbot_stt(
                ref, local_path, raw, fname, umo=umo)
            if stt_text:
                clean = " ".join(stt_text.split())[:500]
                self._log.info("reply_gate 语音转写(AstrBot STT) %dms：%s",
                               int((time.monotonic() - started) * 1000), clean)
                self._dbg("pipe", "语音转写", umo=umo, status="ok",
                          elapsed=self._ms(started),
                          fields=[("方式", "astrbot_stt"),
                                  ("音频", f"{fname} ({len(raw) // 1024} KB)")],
                          text=clean)
                return clean

        if mode == "astrbot_stt":
            stt_text = await self._transcribe_via_astrbot_stt(
                ref, local_path, raw, fname, umo=umo)
            if not stt_text:
                return None
            clean = " ".join(stt_text.split())[:500]
            self._log.info("reply_gate 语音转写(AstrBot STT) %dms：%s",
                           int((time.monotonic() - started) * 1000), clean)
            self._dbg("pipe", "语音转写", umo=umo, status="ok",
                      elapsed=self._ms(started),
                      fields=[("方式", "astrbot_stt"),
                              ("音频", f"{fname} ({len(raw) // 1024} KB)")],
                      text=clean)
            return clean

        if not base or not key:
            return None

        headers = {"Authorization": f"Bearer {key}"}
        rec = self._dbg(
            "pipe", "语音转写", umo=umo, status="run",
            fields=[("方式", mode), ("模型", model or "-"),
                    ("音频", f"{fname} ({len(raw) // 1024} KB)")])
        try:
            if mode == "deepseek_asr":
                url = self._build_voice_url(base, "/tools/asr")
                status, body = await asyncio.wait_for(
                    self._post_file(url, {}, "file", fname, raw, mime, headers),
                    timeout=min(max(self.cfg.timeout, 15.0), 35.0),
                )
            elif mode == "whisper":
                url = self._build_voice_url(base, "/audio/transcriptions")
                fields = {"model": model or "whisper-1"}
                status, body = await asyncio.wait_for(
                    self._post_file(url, fields, "file", fname, raw, mime, headers),
                    timeout=min(max(self.cfg.timeout, 15.0), 35.0),
                )
            else:  # chat_audio：通过多模态对话接口传 data:audio/...;base64,...
                url = self._build_voice_url(base, "/chat/completions")
                b64 = base64.b64encode(raw).decode("ascii")
                payload = {
                    "model": model or self.cfg.ai_model,
                    "messages": [{"role": "user", "content": [
                        {"type": "text", "text": VOICE_PROMPT},
                        {"type": "image_url",
                         "image_url": {"url": f"data:{mime};base64,{b64}"}},
                    ]}],
                    "temperature": 0,
                }
                req_headers = {"Content-Type": "application/json",
                               "Authorization": f"Bearer {key}"}
                status, body = await asyncio.wait_for(
                    self._post(url, payload, req_headers),
                    timeout=min(max(self.cfg.timeout, 15.0), 35.0),
                )
        except asyncio.TimeoutError:
            self._log.warning("reply_gate 语音转写超时（%s）。", mode)
            self._dbg_end(rec, status="err", elapsed=self._ms(started),
                          extra=[("错误", "语音转写超时")])
            return None
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001
            self._log.warning("reply_gate 语音转写异常：%s", exc)
            self._dbg_end(rec, status="err", elapsed=self._ms(started),
                          extra=[("错误", str(exc))])
            return None

        if status != 200:
            self._log.warning("reply_gate 语音转写 HTTP %s：%s",
                              status, (body or "")[:200])
            self._dbg_end(rec, status="err", elapsed=self._ms(started),
                          extra=[("HTTP", f"{status} {(body or '')[:300]}")])
            return None
        try:
            data = json.loads(body)
        except (TypeError, ValueError):
            self._dbg_end(rec, status="err", elapsed=self._ms(started),
                          extra=[("错误", "返回不是 JSON")])
            return None

        if mode == "chat_audio":
            text = (self._extract(data) or "").strip()
        else:
            raw_text = data.get("text") if isinstance(data, dict) else ""
            text = str(raw_text or "").strip()
        if not text:
            self._dbg_end(rec, status="warn", elapsed=self._ms(started),
                          extra=[("结果", "空")])
            return None
        text = " ".join(text.split())[:500]
        self._log.info("reply_gate 语音转写 %dms：%s",
                       int((time.monotonic() - started) * 1000), text)
        self._dbg_end(rec, status="ok", elapsed=self._ms(started), text=text)
        return text

    @staticmethod
    def _merge_voice(text: str, transcripts: list[str]) -> str:
        """统一成 `[语音][转写: 内容]`，便于判断模型和回复模型识别语音原话。"""
        body = "；".join(transcripts)
        clean = (text or "").strip()
        if not clean or clean == "[语音]" or clean.startswith("[语音]"):
            rest = clean[4:].strip() if clean.startswith("[语音]") else ""
            if rest and rest not in body:
                return f"[语音][转写: {body}] {rest}"
            return f"[语音][转写: {body}]"
        return f"{clean} [语音][转写: {body}]"

    # ------------------------------------------------------------------ 用户头像识别（选择性看图 + 离线旁路同步）
    def _avatar_dir(self) -> Path:
        if self.cfg.avatar_dir:
            return Path(self.cfg.avatar_dir)
        return Path(self.queue.path).parent / "avatars"

    async def _save_avatars(self) -> None:
        if not self.queue.ok:
            return
        try:
            await self.queue.set_meta(
                "avatars", json.dumps(self._avatars, ensure_ascii=False))
        except Exception as exc:  # noqa: BLE001
            self._log.warning("reply_gate 保存头像索引失败：%s", exc)

    def _scan_avatar_dir(self) -> None:
        """扫描本地头像目录，将手动放进去的 <uid>.jpg/png/webp/gif 自动纳入索引。"""
        root = self._avatar_dir()
        if not root.is_dir():
            return
        exts = {".jpg", ".jpeg", ".png", ".webp", ".gif"}
        try:
            files = sorted(root.iterdir(), key=lambda p: p.name)
        except OSError:
            return
        for p in files:
            if not p.is_file() or p.suffix.lower() not in exts:
                continue
            uid = p.stem.strip()
            if not uid:
                continue
            prev = self._avatars.get(uid)
            if prev and prev.get("file") == p.name:
                continue
            try:
                raw = p.read_bytes()
            except OSError:
                continue
            if not raw or len(raw) > 4 * 1024 * 1024:
                continue
            sha1 = hashlib.sha1(raw).hexdigest()
            self._avatars[uid] = {
                "file": p.name,
                "sha1": sha1,
                "name": (prev or {}).get("name") or self._members.get(uid) or uid,
                "wxid": (prev or {}).get("wxid", ""),
                "source": (prev or {}).get("source") or "manual",
                "desc": (prev or {}).get("desc", "") if (prev or {}).get("desc_sha1") == sha1 else "",
                "desc_sha1": sha1 if ((prev or {}).get("desc") and (prev or {}).get("desc_sha1") == sha1) else "",
                "updated_at": int(p.stat().st_mtime),
            }

    def _resolve_avatar(self, uid: str, name: str = "") -> tuple[str, dict | None]:
        """按 uid → 目录直查 → 昵称 → 可选 QQ 回退查找头像路径。"""
        uid = str(uid or "").strip()
        name = str(name or "").strip()
        root = self._avatar_dir()

        if uid:
            entry = self._avatars.get(uid)
            if entry:
                fn = Path(str(entry.get("file") or "")).name
                if fn:
                    p = root / fn
                    if p.is_file():
                        return str(p), entry
            for ext in (".jpg", ".png", ".webp", ".jpeg", ".gif"):
                p = root / f"{uid}{ext}"
                if p.is_file():
                    return str(p), self._avatars.get(uid)

        if name:
            for k, entry in self._avatars.items():
                if entry.get("name") == name:
                    fn = Path(str(entry.get("file") or "")).name
                    if fn and (root / fn).is_file():
                        return str(root / fn), entry
            for ext in (".jpg", ".png", ".webp", ".jpeg", ".gif"):
                p = root / f"{name}{ext}"
                if p.is_file():
                    return str(p), None

        if self.cfg.avatar_qq_fallback and uid.isdigit():
            return (f"https://q1.qlogo.cn/g?b=qq&nk={uid}&s=640",
                    {"name": name or uid, "source": "qq", "desc": ""})
        return "", None

    def _avatar_sync_mode(self) -> tuple[str, str]:
        """判断可用的旁路头像同步方式：wechat_db（离线解密）或 weflow_cache（AstrWeChat 免密钥缓存）。"""
        c = self.cfg
        if c.avatar_wechat_db_dir and c.avatar_wechat_db_key:
            return "wechat_db", c.avatar_wechat_db_dir
        mod = _load_avatar_sync()
        if mod is not None and hasattr(mod, "resolve_weflow_contacts_json"):
            cpath = mod.resolve_weflow_contacts_json(c.avatar_wechat_db_dir)
            if cpath is not None:
                return "weflow_cache", str(cpath)
        return "none", ""

    def _maybe_schedule_avatar_sync(self) -> None:
        c = self.cfg
        if not c.avatar_enabled or c.avatar_wechat_sync_minutes <= 0:
            return
        if self._avatar_syncing:
            return
        if time.time() - self._avatar_sync_at < c.avatar_wechat_sync_minutes * 60:
            return
        sync_mode, _src = self._avatar_sync_mode()
        if sync_mode == "none":
            return
        self._avatar_sync_at = time.time()
        try:
            asyncio.create_task(self._sync_wechat_avatars(force=False))
        except RuntimeError:
            pass

    async def _sync_wechat_avatars(self, *, force: bool = False) -> dict:
        """异步在线程池中执行旁路头像同步（自动支持 AstrWeChat 免密钥缓存与 head_image.db 离线解密）。"""
        if self._avatar_syncing:
            return {"ok": False, "error": "已有同步任务正在运行"}
        mod = _load_avatar_sync()
        if mod is None:
            return {"ok": False, "error": "未找到 avatar_sync.py 模块"}
        sync_mode, sync_src = self._avatar_sync_mode()
        if sync_mode == "none":
            return {"ok": False, "error": "未检测到 AstrWeChat 缓存（weflow/cache/contacts.json），且未在「④c」配置微信数据目录与密钥"}

        self._avatar_syncing = True
        started = time.monotonic()
        try:
            if sync_mode == "wechat_db":
                res = await asyncio.to_thread(
                    mod.sync_wechat_avatars,
                    self.cfg.avatar_wechat_db_dir,
                    self.cfg.avatar_wechat_db_key,
                    self._avatar_dir(),
                    dict(self._avatars),
                    force=force,
                )
            else:
                res = await asyncio.to_thread(
                    mod.sync_weflow_contacts_avatars,
                    sync_src,
                    self._avatar_dir(),
                    dict(self._avatars),
                    force=force,
                )
            self._avatar_sync_at = time.time()
            if res.get("ok"):
                self._avatars = res.pop("index", self._avatars)
                await self._save_avatars()
                self._avatar_last_sync = {**res, "at": int(time.time())}
                mode_lbl = ("AstrWeChat 缓存免密钥"
                            if sync_mode == "weflow_cache" else "head_image.db 离线")
                self._log.info(
                    "reply_gate 头像同步完成（%s）%dms：共 %d，更新 %d，未变 %d，保留手动 %d%s",
                    mode_lbl,
                    int((time.monotonic() - started) * 1000),
                    res["total"], res["updated"], res["unchanged"],
                    res.get("skipped_manual", 0),
                    f"，失败 {res['failed']}" if res.get("failed") else "",
                )
                self._dbg("pipe", "头像同步", status="ok",
                          elapsed=self._ms(started),
                          fields=[("方式", mode_lbl),
                                  ("总数", str(res["total"])),
                                  ("更新", str(res["updated"])),
                                  ("未变更", str(res["unchanged"]))],
                          text=f"{mode_lbl}同步完成")
            else:
                self._avatar_last_sync = {**res, "at": int(time.time())}
                self._log.warning("reply_gate 微信头像同步失败：%s", res.get("error"))
                self._dbg("pipe", "头像同步", status="err",
                          elapsed=self._ms(started),
                          text=str(res.get("error") or "同步失败"))
            return res
        except Exception as exc:  # noqa: BLE001
            err = {"ok": False, "error": str(exc)}
            self._avatar_last_sync = {**err, "at": int(time.time())}
            self._log.warning("reply_gate 微信头像同步异常：%s", exc)
            return err
        finally:
            self._avatar_syncing = False

    def _bot_display_name(self, entry: dict | None = None, uid: str = "") -> str:
        ename = str((entry or {}).get("name") or "").strip()
        if (ename and ename != uid
                and ename.lower() not in ("bot", "self")
                and not ename.startswith("wxid_")):
            return ename
        for bn in self.cfg.bot_names:
            if bn:
                return bn
        return ename or "我自己"

    def _resolve_bot_avatar(self, ch: Channel | None = None) -> tuple[str, str, dict | None]:
        """定位机器人自身头像：优先手动标记的自身头像，其次 self_id / is_self / bot / 机器人昵称。"""
        sid = ((ch.self_id if ch else "") or self._bot_uid or "").strip()
        # 1) 手动上传且明确指向机器人自身的优先（含 self_id、is_self、bot/self）
        for u, ent in self._avatars.items():
            if ent.get("source") == "manual" and (
                ent.get("is_self") or u.lower() in ("bot", "self") or (sid and u == sid)
            ):
                p, e = self._resolve_avatar(u)
                if p:
                    return u, p, e
        # 2) 按平台 self_id 查找（微信 head_image.db 同步的账号头像会命中这里）
        if sid:
            p, e = self._resolve_avatar(sid)
            if p:
                return sid, p, e
        # 3) 按同步或手动标记的 is_self 查找
        for u, ent in self._avatars.items():
            if ent.get("is_self"):
                p, e = self._resolve_avatar(u)
                if p:
                    return u, p, e
        # 4) 兼容按特殊 ID（bot / self）或机器人昵称放进 avatars/ 目录的文件
        for alias in ("bot", "self"):
            p, e = self._resolve_avatar(alias)
            if p:
                return alias, p, e
        for bn in self.cfg.bot_names:
            if bn:
                p, e = self._resolve_avatar("", bn)
                if p:
                    return f"bot:{bn}", p, e
        return "", "", None

    def _avatar_candidates(self, ch: Channel,
                           batch: list[tuple[str, str]]) -> list[dict]:
        """收集本轮可选头像的候选成员（优先本批发言者与机器人自己，其次近期活跃成员，上限 12）。"""
        self._scan_avatar_dir()
        seen: set[str] = set()
        out: list[dict] = []

        def _add(uid: str, name: str, in_batch: bool = False,
                 is_self: bool = False,
                 resolved: tuple[str, dict | None] | None = None) -> None:
            uid = str(uid or "").strip()
            name = str(name or "").strip()
            key = uid or f"name:{name}"
            if not key or key in seen or len(out) >= 12:
                return
            if resolved is not None:
                path, entry = resolved
            else:
                path, entry = self._resolve_avatar(uid, name)
            if not path:
                return
            seen.add(key)
            if is_self:
                disp = self._bot_display_name(entry, uid)
            else:
                disp = name or (entry or {}).get("name") or self._members.get(uid) or uid
            out.append({
                "uid": uid or disp,
                "name": disp,
                "path": path,
                "desc": str((entry or {}).get("desc") or "").strip(),
                "in_batch": in_batch,
                "is_self": is_self,
            })

        batch_uids = list(getattr(ch, "_batch_uids", []) or [])
        for i, (nm, _tx) in enumerate(batch):
            uid = batch_uids[i] if i < len(batch_uids) else ""
            _add(uid, nm, in_batch=True)

        # 机器人自身头像置顶保留，避免联系人较多时被 12 人上限截掉
        bot_uid, bot_path, bot_entry = self._resolve_bot_avatar(ch)
        if bot_path:
            _add(bot_uid, "", in_batch=False, is_self=True,
                 resolved=(bot_path, bot_entry))
            if ch.self_id:
                seen.add(ch.self_id)
            if self._bot_uid:
                seen.add(self._bot_uid)

        # 近期上下文里的活跃发言者
        rec_uids = list(ch.recent_uids or [])
        rec_msgs = list(ch.recent or [])
        for idx in range(len(rec_msgs) - 1, -1, -1):
            nm = rec_msgs[idx][0]
            if nm == "assistant":
                continue
            uid = rec_uids[idx] if idx < len(rec_uids) else ""
            _add(uid, nm, in_batch=False)

        # 其余已记住的成员（支持群里点名没发言的人）
        for uid, nm in self._members.items():
            _add(uid, nm, in_batch=False)
        for uid, entry in self._avatars.items():
            _add(uid, str(entry.get("name") or ""), in_batch=False)
        return out

    @staticmethod
    def _parse_avatar_selection(raw: str | None, candidates: list[dict],
                                max_n: int) -> list[dict]:
        """解析头像门控输出：NONE 或 1,2 / 成员名列表。"""
        txt = (raw or "").strip()
        if not txt:
            return []
        upper = txt.upper().strip("。.!！:： ")
        if upper in ("NONE", "NO", "N", "无", "不需要", "不用", "0"):
            return []
        picked: list[dict] = []
        used: set[str] = set()
        # 1) 优先按编号匹配
        for num in re.findall(r"\b(\d{1,2})\b", txt):
            idx = int(num) - 1
            if 0 <= idx < len(candidates):
                c = candidates[idx]
                if c["uid"] not in used:
                    used.add(c["uid"])
                    picked.append(c)
                    if len(picked) >= max_n:
                        return picked
        # 2) 兜底按昵称匹配
        for c in candidates:
            if c["name"] and c["name"] in txt and c["uid"] not in used:
                used.add(c["uid"])
                picked.append(c)
                if len(picked) >= max_n:
                    return picked
        return picked

    async def _select_avatars(
        self, ch: Channel, batch: list[tuple[str, str]],
        *, base_img_count: int = 0,
    ) -> tuple[list[tuple[str, str, str]], str]:
        """选择性决定本轮给主模型看哪些成员的头像原图，并生成说明文本。"""
        if not self.cfg.avatar_enabled:
            return [], ""
        candidates = self._avatar_candidates(ch, batch)
        if not candidates:
            return [], ""

        # 快速预筛：合并本批与最近 2 条消息，未触发头像/外观相关语境时零开销跳过选图
        probe_lines = [t for _n, t in batch]
        for nm, tx in ch.recent[-2:]:
            if nm != "assistant":
                probe_lines.append(tx)
        probe_text = "\n".join(probe_lines)

        selected: list[dict] = []
        if _AVATAR_HINT_RE.search(probe_text):
            max_n = self.cfg.avatar_max_images
            if self._ai_on and self._endpoint() and self.cfg.ai_api_key:
                aliases = "/".join(bn for bn in self.cfg.bot_names if bn)[:40]

                def _roster_line(i: int, c: dict) -> str:
                    tags = []
                    if c.get("is_self"):
                        tag = "你自己/机器人本人"
                        if aliases and c["name"] not in self.cfg.bot_names:
                            tag += f"，群里常叫：{aliases}"
                        tags.append(tag)
                    elif c["in_batch"]:
                        tags.append("本轮发言")
                    if c["desc"]:
                        tags.append(f"已知印象：{c['desc']}")
                    suffix = "".join(f"（{t}）" for t in tags)
                    return f"{i}. {c['name']}{suffix}"

                roster = "\n".join(
                    _roster_line(i, c) for i, c in enumerate(candidates, 1)
                )
                ctx_lines = [f"{n}: {t}" for n, t in ch.recent[-6:]]
                for n, t in batch:
                    line = f"{n}: {t}"
                    if not ctx_lines or ctx_lines[-1] != line:
                        ctx_lines.append(line)
                user_msg = (
                    "【最近群聊】\n" + "\n".join(ctx_lines)
                    + "\n\n【可查看头像的成员】\n" + roster
                )
                raw, rec, elapsed = await self._call_aux_llm(
                    "头像选择",
                    AVATAR_GATE_PROMPT.format(max_n=max_n),
                    user_msg,
                    umo=ch.umo,
                    temperature=0.0,
                    timeout=min(self.cfg.timeout, 12.0),
                    fields=[("候选", "、".join(
                        (f"{c['name']}[自己]" if c.get("is_self") else c["name"])
                        for c in candidates))],
                )
                if raw is not None:
                    selected = self._parse_avatar_selection(raw, candidates, max_n)
                    if rec is not None:
                        picked_lbl = ("、".join(c["name"] for c in selected)
                                      if selected else "不看头像")
                        self._dbg_end(rec, status="ok", elapsed=elapsed,
                                      text=raw, extra=[("选中", picked_lbl)])
                else:
                    selected = self._fallback_pick_avatars(batch, candidates, max_n)
            else:
                selected = self._fallback_pick_avatars(batch, candidates, max_n)

        # 构造附带说明与可选文字印象
        note_parts: list[str] = []
        selected_uids = {c["uid"] for c in selected}
        if selected:
            lines = ["【附带的用户头像（你当前可直接看到以下头像原图，序号对应附带图片位置）】"]
            for idx, c in enumerate(selected, start=base_img_count + 1):
                if c.get("is_self"):
                    lines.append(f"- 你自己的头像（{c['name']}）：附带图片第 {idx} 张")
                else:
                    lines.append(f"- 成员「{c['name']}」的头像：附带图片第 {idx} 张")
            note_parts.append("\n".join(lines))

        if self.cfg.avatar_mode == "always_desc":
            desc_lines = []
            for c in candidates:
                if c["uid"] in selected_uids or not c["desc"]:
                    continue
                if c.get("is_self") or c["in_batch"] or len(desc_lines) < 4:
                    who = f"你自己（{c['name']}）" if c.get("is_self") else c["name"]
                    desc_lines.append(f"- {who}：{c['desc']}")
                if len(desc_lines) >= 5:
                    break
            if desc_lines:
                note_parts.append("【已知成员头像印象】\n" + "\n".join(desc_lines))

        return (
            [(c["uid"], c["name"], c["path"]) for c in selected],
            "\n\n".join(note_parts),
        )

    @staticmethod
    def _fallback_pick_avatars(batch: list[tuple[str, str]],
                               candidates: list[dict],
                               max_n: int) -> list[dict]:
        """无辅助模型时的启发式兜底：优先挑问机器人自己或点到名的人，否则选最新发言者。"""
        text = " ".join(t for _n, t in batch)
        picked: list[dict] = []
        used: set[str] = set()
        self_cands = [c for c in candidates if c.get("is_self")]
        if self_cands and re.search(
            r"你的?(?:头像|头图|情头|pfp)|你(?:长啥样|长什么样|换了?头像|用的?啥头像|用的?什么头像|头像.{0,4}(?:啥|什么|谁|好看|像))",
            text,
            re.IGNORECASE,
        ):
            for c in self_cands:
                if c["uid"] not in used and len(picked) < max_n:
                    used.add(c["uid"])
                    picked.append(c)
        for c in candidates:
            if c["name"] and c["name"] in text and c["uid"] not in used and len(picked) < max_n:
                used.add(c["uid"])
                picked.append(c)
        if picked:
            return picked[:max_n]
        in_batch = [c for c in candidates if c["in_batch"]]
        if in_batch:
            return in_batch[-max_n:]
        return candidates[:1]

    async def _maybe_cache_avatar_descs(self, items: list[tuple[str, str, str]],
                                        umo: str = "") -> None:
        """后台为刚看过的头像缓存一句话文字印象（不影响主回复延迟）。"""
        if not self.cfg.avatar_describe_enabled or not self._ai_on:
            return
        changed = False
        for uid, _name, path in items:
            entry = self._avatars.get(uid)
            if not entry:
                continue
            sha1 = str(entry.get("sha1") or "")
            if entry.get("desc") and sha1 and entry.get("desc_sha1") == sha1:
                continue
            ref = self._to_data_ref(path)
            if not ref:
                continue
            desc = await self._describe_one(
                ref, umo=umo, prompt_override=AVATAR_DESC_PROMPT, title="头像描述")
            if desc:
                entry["desc"] = desc[:60]
                entry["desc_sha1"] = sha1
                changed = True
        if changed:
            await self._save_avatars()

    def _avatar_data_url(self, uid: str, *, max_bytes: int = 4 * 1024 * 1024) -> str:
        path, _entry = self._resolve_avatar(uid)
        if not path or path.startswith(("http://", "https://")):
            return path
        p = Path(path)
        if not p.is_file():
            return ""
        try:
            if p.stat().st_size > max_bytes:
                return ""
            raw = p.read_bytes()
        except OSError:
            return ""
        mime = self._mime_of(raw)
        return f"data:{mime};base64," + base64.b64encode(raw).decode("ascii")

    async def api_avatars_list(self):
        self._scan_avatar_dir()
        uids: list[str] = []
        seen: set[str] = set()
        bot_uid = self._bot_uid
        has_self_entry = any(
            ent.get("is_self") or u.lower() in ("bot", "self") or (bot_uid and u == bot_uid)
            for u, ent in self._avatars.items()
        )
        seed_uids = []
        if bot_uid:
            seed_uids.append(bot_uid)
        elif not has_self_entry:
            seed_uids.append("bot")
        for u in seed_uids + list(self._avatars.keys()) + list(self._members.keys()):
            su = str(u or "").strip()
            if su and su not in seen:
                seen.add(su)
                uids.append(su)
        root = self._avatar_dir()
        items = []
        for uid in uids:
            entry = self._avatars.get(uid) or {}
            fn = Path(str(entry.get("file") or "")).name
            p = (root / fn) if fn else None
            has_file = bool(p and p.is_file())
            size = p.stat().st_size if has_file else 0
            thumb = self._avatar_data_url(uid, max_bytes=160 * 1024) if has_file else ""
            is_self = bool(
                entry.get("is_self")
                or uid.lower() in ("bot", "self")
                or (bot_uid and uid == bot_uid)
            )
            disp_name = (
                self._bot_display_name(entry, uid)
                if is_self
                else str(entry.get("name") or self._members.get(uid) or uid)
            )
            items.append({
                "uid": uid,
                "name": disp_name,
                "wxid": str(entry.get("wxid") or ""),
                "source": str(entry.get("source") or ("manual" if has_file else "none")),
                "is_self": is_self,
                "has_avatar": has_file,
                "size": size,
                "desc": str(entry.get("desc") or ""),
                "updated_at": int(entry.get("updated_at") or 0),
                "data_url": thumb,
            })
        items.sort(key=lambda x: (
            0 if x["is_self"] else 1,
            0 if x["has_avatar"] else 1,
            -x["updated_at"],
            x["name"],
        ))
        sync_mode, sync_src = self._avatar_sync_mode()
        return json_response({
            "items": items,
            "bot_uid": bot_uid,
            "avatar_enabled": self.cfg.avatar_enabled,
            "avatar_mode": self.cfg.avatar_mode,
            "avatar_dir": str(root),
            "sync_ready": sync_mode != "none",
            "sync_mode": sync_mode,
            "sync_source": sync_src,
            "wechat_db_dir": self.cfg.avatar_wechat_db_dir,
            "sync_minutes": self.cfg.avatar_wechat_sync_minutes,
            "last_sync": self._avatar_last_sync,
        })

    async def api_avatars_image(self):
        uid = str(request.query.get("uid", "") or "").strip()
        if not uid:
            return error_response("缺少 uid", status=400)
        data_url = self._avatar_data_url(uid)
        if not data_url:
            return error_response("该成员暂无头像", status=404)
        return json_response({"uid": uid, "data_url": data_url})

    async def api_avatars_upload(self):
        body = await request.json()
        if not isinstance(body, dict):
            return error_response("参数格式错误", status=400)
        uid = str(body.get("uid") or "").strip()
        name = str(body.get("name") or "").strip()[:40]
        data_url = str(body.get("data_url") or "").strip()
        desc = str(body.get("desc") or "").strip()[:100]
        if not uid or any(ch in uid for ch in ("/", "\\", "..")):
            return error_response("无效的用户 ID", status=400)
        if not data_url:
            return error_response("缺少图片数据", status=400)
        b64 = data_url.split(",", 1)[1] if "," in data_url else data_url
        try:
            raw = base64.b64decode(b64)
        except Exception:  # noqa: BLE001
            return error_response("图片 base64 解码失败", status=400)
        if not raw or len(raw) > 4 * 1024 * 1024:
            return error_response("图片为空或超过 4MB 上限", status=400)
        ext = (".png" if raw.startswith(b"\x89PNG\r\n\x1a\n")
               else ".gif" if raw.startswith(b"GIF8")
               else ".webp" if (len(raw) >= 12 and raw[:4] == b"RIFF" and raw[8:12] == b"WEBP")
               else ".jpg" if raw[:3] == b"\xff\xd8\xff" else "")
        if not ext:
            return error_response("仅支持 JPG / PNG / WEBP / GIF 图片", status=400)

        root = self._avatar_dir()
        root.mkdir(parents=True, exist_ok=True)
        prev = self._avatars.get(uid) or {}
        old_file = Path(str(prev.get("file") or "")).name
        fname = f"{uid}{ext}"
        if old_file and old_file != fname:
            try:
                (root / old_file).unlink(missing_ok=True)
            except OSError:
                pass
        (root / fname).write_bytes(raw)
        sha1 = hashlib.sha1(raw).hexdigest()
        is_self = bool(
            body.get("is_self")
            or prev.get("is_self")
            or uid.lower() in ("bot", "self")
            or (self._bot_uid and uid == self._bot_uid)
        )
        rec = {
            "file": fname,
            "sha1": sha1,
            "name": name or prev.get("name") or (self._bot_display_name(None, uid) if is_self else (self._members.get(uid) or uid)),
            "wxid": prev.get("wxid", ""),
            "source": "manual",
            "desc": desc if desc else (prev.get("desc", "") if prev.get("desc_sha1") == sha1 else ""),
            "desc_sha1": sha1 if (desc or (prev.get("desc") and prev.get("desc_sha1") == sha1)) else "",
            "updated_at": int(time.time()),
        }
        if is_self:
            rec["is_self"] = True
        self._avatars[uid] = rec
        await self._save_avatars()
        return json_response({"uid": uid, "item": self._avatars[uid]})

    async def api_avatars_update(self):
        body = await request.json()
        if not isinstance(body, dict):
            return error_response("参数格式错误", status=400)
        uid = str(body.get("uid") or "").strip()
        if not uid:
            return error_response("缺少 uid", status=400)
        entry = self._avatars.get(uid)
        if not entry:
            return error_response("未找到该成员头像记录", status=404)
        if "name" in body:
            entry["name"] = str(body.get("name") or "").strip()[:40] or uid
        if "desc" in body:
            d = str(body.get("desc") or "").strip()[:100]
            entry["desc"] = d
            entry["desc_sha1"] = entry.get("sha1", "") if d else ""
        entry["updated_at"] = int(time.time())
        await self._save_avatars()
        return json_response({"uid": uid, "item": entry})

    async def api_avatars_delete(self):
        body = await request.json()
        if not isinstance(body, dict):
            return error_response("参数格式错误", status=400)
        uid = str(body.get("uid") or "").strip()
        if not uid:
            return error_response("缺少 uid", status=400)
        entry = self._avatars.pop(uid, None)
        if entry:
            fn = Path(str(entry.get("file") or "")).name
            if fn:
                try:
                    (self._avatar_dir() / fn).unlink(missing_ok=True)
                except OSError:
                    pass
            await self._save_avatars()
        return json_response({"uid": uid, "deleted": bool(entry)})

    async def api_avatars_sync(self):
        body = {}
        try:
            parsed = await request.json()
            if isinstance(parsed, dict):
                body = parsed
        except Exception:  # noqa: BLE001
            pass
        force = bool(body.get("force", False))
        res = await self._sync_wechat_avatars(force=force)
        if not res.get("ok"):
            return error_response(str(res.get("error") or "同步失败"), status=400)
        return json_response(res)

    def _channel(self, umo: str) -> Channel:
        ch = self.channels.get(umo)
        if ch is None:
            ch = Channel(umo=umo)
            self.channels[umo] = ch
        return ch

    def _view_umo(self, raw: str = "") -> str:
        """管理页没传 umo 时的兜底：白名单第一个，其次任意跑过的会话。"""
        umo = (raw or "").strip()
        if umo:
            return umo
        for item in self.cfg.whitelist:
            if item and item != "*" and not item.endswith("*"):
                return item
        for key in self.channels:
            if key:
                return key
        return ""

    @staticmethod
    def _umo_label(umo: str) -> str:
        """`Platform:GroupMessage:12345` → `Platform 群 12345`。"""
        if not umo:
            return "（未选择会话）"
        parts = umo.split(":")
        kind = parts[1] if len(parts) > 1 else ""
        sid = parts[-1] if parts else umo
        low = kind.lower()
        tag = ("群" if "group" in low else
               "私聊" if "friend" in low else kind or "会话")
        platform = parts[0] if len(parts) > 2 else ""
        return f"{platform} {tag} {sid}".strip()

    def _session_label(self, umo: str) -> str:
        """优先显示已解析或手动备注的群名称/会话名，未获取到时回退到 _umo_label。"""
        if not umo:
            return "（未选择会话）"
        name = (self._group_names.get(umo) or "").strip()
        if name:
            return name
        return self._umo_label(umo)

    async def _save_group_names(self) -> None:
        try:
            await self.queue.set_meta(
                "group_names",
                json.dumps(self._group_names, ensure_ascii=False),
            )
        except Exception as exc:  # noqa: BLE001
            self._log.warning("reply_gate 保存会话名称缓存失败：%s", exc)

    def _remember_group_name(self, umo: str, name: str) -> None:
        clean = str(name or "").strip()[:40]
        if not umo or not clean:
            return
        if self._group_names.get(umo) == clean:
            return
        self._group_names[umo] = clean
        try:
            asyncio.get_running_loop().create_task(self._save_group_names())
        except RuntimeError:
            pass

    def _maybe_resolve_group_name(self, event: AstrMessageEvent, umo: str) -> None:
        """收到消息时尽量零开销提取群名/私聊名，缺失时后台调一次 get_group()。"""
        if not umo or self._group_names.get(umo):
            return
        try:
            if event.is_private_chat():
                name = (event.get_sender_name() or "").strip()
                if name:
                    self._remember_group_name(umo, name)
                return
        except Exception:  # noqa: BLE001
            pass
        # 1) 直接从事件对象里尝试读取群名称
        msg_obj = getattr(event, "message_obj", None)
        grp = getattr(msg_obj, "group", None)
        gname = str(getattr(grp, "group_name", "") or "").strip()
        if not gname:
            raw = getattr(msg_obj, "raw_message", None)
            if isinstance(raw, dict):
                gname = str(raw.get("group_name") or "").strip()
        if gname:
            self._remember_group_name(umo, gname)
            return
        # 2) 后台调一次 event.get_group()（OneBot v11 get_group_info）
        if umo in self._group_name_tried:
            return
        getter = getattr(event, "get_group", None)
        if not callable(getter):
            return
        self._group_name_tried.add(umo)
        try:
            asyncio.get_running_loop().create_task(
                self._fetch_group_name_from_event(event, umo)
            )
        except RuntimeError:
            pass

    async def _fetch_group_name_from_event(self, event: AstrMessageEvent,
                                           umo: str) -> None:
        try:
            grp = await asyncio.wait_for(event.get_group(), timeout=3.0)
            gname = str(getattr(grp, "group_name", "") or "").strip()
            if gname:
                self._group_names[umo] = gname[:40]
                await self._save_group_names()
        except Exception:  # noqa: BLE001
            pass

    async def _sync_astrbot_umo_aliases(
        self, umos: list[str] | None = None
    ) -> None:
        """从 AstrBot 内置数据库的 umo_aliases 表读取群名与好友显示名。"""
        get_db = getattr(self.context, "get_db", None)
        if not callable(get_db):
            return
        try:
            db = get_db()
            getter = getattr(db, "get_umo_aliases", None)
            if not callable(getter):
                return
            rows = await getter(umos) if umos is not None else await getter()
        except Exception:  # noqa: BLE001
            return
        changed = False
        for row in rows or []:
            u = str(getattr(row, "umo", "") or "").strip()
            if not u or self._group_names.get(u):
                continue
            alias = str(
                getattr(row, "user_alias", None)
                or getattr(row, "auto_name", None)
                or ""
            ).strip()[:40]
            if alias:
                self._group_names[u] = alias
                changed = True
        if changed:
            await self._save_group_names()

    async def _fetch_group_name_via_platform(self, umo: str) -> str:
        """管理页加载会话列表时，对尚未缓存群名的白名单群尝试调 OneBot get_group_info。"""
        if not umo or "group" not in umo.lower():
            return ""
        self._group_name_tried.add(umo)
        parts = umo.split(":")
        if len(parts) < 3:
            return ""
        platform_id, gid = parts[0], parts[-1]
        if not gid:
            return ""
        pm = getattr(self.context, "platform_manager", None)
        if pm is None:
            return ""
        insts = getattr(pm, "platform_insts", None) or []
        for inst in insts:
            try:
                meta = inst.meta() if callable(getattr(inst, "meta", None)) else None
                pid = str(getattr(meta, "id", "") or getattr(inst, "client_self_id", "") or "")
                if pid != platform_id:
                    continue
                client = inst.get_client() if callable(getattr(inst, "get_client", None)) else None
                caller = getattr(client, "call_action", None)
                if not callable(caller):
                    caller = getattr(getattr(client, "api", None), "call_action", None)
                if not callable(caller):
                    continue
                api_gid = int(gid) if gid.isdigit() else gid
                info = await asyncio.wait_for(
                    caller("get_group_info", group_id=api_gid),
                    timeout=2.0,
                )
                if isinstance(info, dict):
                    gname = str(info.get("group_name") or "").strip()
                    if gname:
                        self._group_names[umo] = gname[:40]
                        await self._save_group_names()
                        return self._group_names[umo]
            except Exception:  # noqa: BLE001
                continue
        return ""

    def _in_scope(self, event: AstrMessageEvent, umo: str) -> bool:
        if event.is_private_chat() and not self.cfg.enable_private:
            return False
        for pattern in self.cfg.whitelist:
            if pattern == "*" or pattern == umo:
                return True
            if pattern.endswith("*") and umo.startswith(pattern[:-1]):
                return True
        if umo not in self._seen_umos:
            self._seen_umos.add(umo)
            self._log.info("reply_gate 看到会话 %s（不在白名单，已忽略）", umo)
        return False

    def _name(self, event: AstrMessageEvent) -> str:
        sid = str(event.get_sender_id() or "")
        name = (event.get_sender_name() or "").strip()
        if sid and name:
            self._members[sid] = name
            if len(self._members) > _MEMBER_LIMIT:
                self._members.pop(next(iter(self._members)), None)
        if sid in self.cfg.admins:
            return self.cfg.admin_label
        if not name or name == self.cfg.admin_label:
            name = sid or "某人"
        return name[:16]

    def _outline(self, event: AstrMessageEvent) -> str:
        getter = getattr(event, "get_message_outline", None)
        try:
            return (getter() or "").strip() if getter else ""
        except Exception:  # noqa: BLE001
            return ""

    def _name_hit(self, text: str) -> bool:
        """消息里只要出现任意一个机器人昵称，就算在叫它。"""
        low = text.lower()
        for name in self.cfg.bot_names:
            if name and name.lower() in low:
                return True
        return False

    def _addressed(self, event: AstrMessageEvent, text: str = "") -> bool:
        """是否被点名：@ / 引用 / 拍一拍 / 句首叫昵称（@全体 不算）。"""
        # 私聊：每句都算点名（能不能走到这里由「私聊生效」+ 白名单决定）
        if event.is_private_chat():
            return True
        if not self.cfg.always_reply_on_at:
            return False

        # 0) 句首直接叫机器人昵称也算点名（兼容语音转写前缀）
        head = (text or "").strip()
        if head.startswith("[语音][转写:") and head.endswith("]"):
            head = head[len("[语音][转写:"): -1].strip()
        head = head.lstrip("@＠ ")
        for name in self.cfg.bot_names:
            if name and head.startswith(name):
                return True

        try:
            self_id = str(event.get_self_id() or "")
            getter = getattr(event, "get_messages", None)
            comps = getter() if getter else []
        except Exception:  # noqa: BLE001
            return False

        # 1) 结构化证据：At / 引用 / 戳一戳
        for comp in comps or []:
            kind = type(comp).__name__
            if kind == "At":
                if self_id and str(getattr(comp, "qq", "")) == self_id:
                    return True
            elif kind == "Reply":
                if self_id and str(getattr(comp, "sender_id", "")) == self_id:
                    return True
            elif kind in ("Poke", "Shake"):
                target = getattr(comp, "target_id", None)
                if callable(target):
                    try:
                        target = target()
                    except Exception:  # noqa: BLE001
                        target = None
                target = target or getattr(comp, "id", None) or getattr(comp, "qq", None)
                if self_id and str(target) == self_id:
                    return True

        # 2) 文本兜底：AstrWeChat 有时把 @ 和拍一拍都变成纯文本
        if text:
            for name in self.cfg.bot_names:
                if name and f"@{name}" in text:
                    return True
            if "拍了拍" in text and any(
                name and name in text for name in self.cfg.bot_names
            ):
                return True
        return False


class _Passthrough:
    """哨兵：表示这条指令不归本插件管。"""

    def __repr__(self) -> str:
        return "<passthrough>"


_PASSTHROUGH = _Passthrough()
