# 灵犀群聊 · AI 拟人插话（`astrbot_plugin_reply_gate_ai` v2.3.0）

面向 [AstrBot](https://github.com/AstrBotDevs/AstrBot)（`>=4.0,<5`）的智能群聊回复控制插件：**轻量 AI 判断要不要开口，AstrBot 主对话模型负责怎么说**。

> [!IMPORTANT]
> **前置依赖**：本插件**仅支持 OneBot v11 协议**，且需配合 [AstrWeChat](https://github.com/CMKH1337/Astrwechat) 使用；脱离 AstrWeChat 或非 OneBot v11 协议无法正常使用。

---

## 核心功能

- **双模式触发（AI 优先、互斥）**：默认由轻量 OpenAI 兼容模型读取上下文输出 `Y / N` 决定是否插话；关闭 `ai_enabled` 可切回 `@ / 引用 / 昵称 + 随机概率` 常规模式。
- **防刷屏与节奏控制**：合并缓冲窗口（`quiet_seconds` / `max_wait_seconds`）、保底触发与活跃窗口、串行锁与 sqlite 队列熔断；支持正则 / 分隔词 / AI 分段发送。
- **图片门控与多媒体**：群图先转写进上下文，再由判断模型决定是否传原图给主模型；支持 OneBot `Record` 语音理解——多模态主模型（如 Gemini）可一键开启**原生语音直传**跳过转写直接听原声，不支持音频的模型则自动转文字（DeepSeek ASR / Whisper 兼容 / 多模态音频 / AstrBot STT）；支持**用户头像选择性识别**（平时零开销，聊到头像/情头时按需将目标成员或机器人自身头像原图传给主模型，支持 AstrWeChat 缓存免密钥自动同步、微信 4.x `head_image.db` 离线解密同步与 WebUI 手动上传）、OpenAI 兼容生图 / 三步改图，以及 Pillow 本地表情包模板配字。
- **联网检索与双层记忆**：优先复用 AstrBot 搜索工具，按需检索注入上下文；支持**全局永久记忆**（不随聊天滚动清空，追加在 prompt 末尾）与按群隔离的**会话滚动记忆**，均存入 `queue.db`。
- **Web 管理页（「闸门管理」）**：自动显示群名称（支持手动改名）、27 项自定义状态卡片、对话时间线、三栏模型追踪、队列、全局与会话记忆编辑与预设导入导出（导出自动剥离 API Key）。

---

## 安装与最小配置

### 1. 安装
- **方式一（推荐）**：AstrBot WebUI → 插件管理 → **从 GitHub 安装**，填入：
  ```text
  https://github.com/quartercup/astrbot_plugin_reply_gate_ai
  ```
- **方式二**：前往 [Releases](https://github.com/quartercup/astrbot_plugin_reply_gate_ai/releases) 下载 `astrbot_plugin_reply_gate_ai.zip`，解压至 `data/plugins/astrbot_plugin_reply_gate_ai`（或在 WebUI 上传 zip）后重载插件。
- **可选依赖**（本地缩图与表情包模板配字）：`pip install Pillow`

### 2. 最小配置
打开插件配置面板，填写前两组即可运行：
1. **① 会话与身份**：`umo_whitelist`（生效群聊/私聊 UMO，支持 `*` 通配；若 AstrBot 开启了自身白名单需同步放行）、`admin_ids`（管理员 ID）、`bot_names`（机器人昵称）、`system_prompt`（人设，留空用内置通用群友卡）。
2. **② AI 语境判断**：填写 `ai_api_base`、`ai_api_key`、`ai_model`；不用 AI 判断则关闭 `ai_enabled`。

---

## 常用指令

| 指令 | 权限 | 说明 |
| :--- | :--- | :--- |
| `/gate` 或 `/gate status` | 所有人 | 查看当前模式、并发、队列与记忆进度 |
| `/gate on` / `/gate off` | 管理员 | 临时开启或暂停当前会话的回复闸门 |
| `/gate ai on` / `/gate ai off` | 管理员 | 临时切换 AI 判断 / 常规概率模式 |
| `/gate prob 0.2` / `/gate active 120` | 管理员 | 临时调整常规回复概率 / 发言后活跃窗口秒数（`0` 关闭） |
| `/gate note` / `/gate 记住 内容` | 管理员 | 查看或新增全局永久记忆（支持 `set 序号 内容`、`del 序号`、`clear`） |
| `/gate memory` / `/gate memory clear` | 管理员 | 查看记忆 / 清空当前会话滚动记忆（不影响全局永久记忆） |
| `/gate preset list\|save\|load\|del\|reset` | 管理员 | 管理配置预设（`reset` 恢复面板配置） |
| `/gate search 关键词` / `/search 关键词` | 管理员 | 测试联网检索 / 联网搜索并由主模型直接回答 |
| `/gate avatar` / `/gate avatar sync` | 管理员 | 查看头像识别状态 / 触发微信头像同步（优先 AstrWeChat 免密钥缓存） |
| `/gate tpl` / `/gate members` | 管理员 | 查看本地表情包模板 / 最近记录的群成员 |
| `/line` / `/line clear` | 管理员 | 查看或清空未回复请求队列 |

---

## Web 管理页与预设说明

- **入口**：AstrBot WebUI → 插件 → **闸门管理**（`views/memory/`）。
- **预设规则**：加载预设后覆盖行为参数，但 **`umo_whitelist` 始终以配置面板为准**；导出自动移除 `ai_api_key` / `image_gen_api_key` / `ai_voice_api_key` / `avatar_wechat_db_key`；点 **恢复面板配置** 或发 `/gate preset reset` 可一键切回面板参数。
- **表情包模板（可选）**：将图片放入 `data/plugin_data/astrbot_plugin_reply_gate_ai/templates`，文件名即模板名，可附同名 `.json` 配置 `box` / `color` / `size` / `stroke` / `weight` / `note`。

---

## 注意事项

- 请勿与旧版 `reply_gate` / `reply_gate_judge` 同时启用，避免同优先级拦截冲突。
- 白名单会话内的消息统一由本插件接管决策，判定 `N` 时静默拦截；若群里无反应，请先核对 AstrWeChat（OneBot v11）连通状态与 `umo_whitelist`，或在 **闸门管理 → 后台追踪** 查看判定原因。
- 时间线与后台追踪仅存内存，重启清空；队列、长期记忆与预设持久化在插件数据目录的 `queue.db`。

## 配套插件

- [astrbot_plugin_sticker](https://github.com/quartercup/astrbot_plugin_sticker)：表情包库插件（自动收集去重、AI 打标签、按概率附带表情），可直接共存。
