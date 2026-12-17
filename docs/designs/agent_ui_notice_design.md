# Agent UI 通知：来源调研与统一转换设计

**状态：提案，未修改运行时代码。** 范围是 Sheepcote 托管 Agent → Ewe 的单向、面向用户的提示。回复、思考、工具进度、审批和表单各有独立语义，不合并成通知。

**决策**　沿用 `AgentTurnStreamEvent::Notice { severity, title, description? }`。Worker 在聚合正文前识别通知，Ewe 用独立的 `role=notice` 在会话内展示。一个输入最多生成一条通知，不把它再拼入回复。

本次保持 `claude` preset 默认使用 `claude-code-acp`，同时兼容用户配置的 `claude-agent-acp` 输出。只转换当前适配器实际交付的消息，不另启 CLI 或安装 Hook。

## 1. 来源调研

下文的 ACP 示例只展示 `session/update` 的 `params.update`；原生 RPC、SDK 和 Hook 示例保留各自的判别字段，省略无关字段。不能把它们都当作 ACP 输入。

### 1.1 Pi

Pi 1.10.0 在 `--mode rpc` 下用 JSONL。离线扩展调用 `ctx.ui.notify('Notice test', 'warning')` 实测如下（替换了随机 ID）：

```json
{"type":"extension_ui_request","id":"p1","method":"notify","message":"Notice test","notifyType":"warning"}
```

`notifyType` 为 `info | warning | error`，缺省 `info`。虽然有 `id`，`notify` **无需响应**。`select/confirm/input/editor` 要求配对响应；`setStatus/setWidget` 是可更新或清除的状态；`setTitle/set_editor_text` 是 UI 操作。都不能当作一次性通知。

Sheepcote 实际启动的是 ACP 适配器，有两种格式：

```json
{"sessionUpdate":"notice","severity":"warning","title":"Notice test"}
```

```json
{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"Notice test"},"_meta":{"piAcp":{"notify":{"level":"warning"}}}}
```

- `pi-acp@0.0.36` 的 `notify` 和 `extension_error` 都走第二种；不能只看 `sessionUpdate`。
- 本地 `pi --mode rpc --acp` 由 `pi-tachikoma` 扩展提供，不是裸 RPC。其 v2 或已声明通知能力的 v1 走第一种；否则走第二种，`content.text` 还会包成 `\n\n> **pi notice**\n>\n> Notice test\n\n`。`_meta.piAcp.startupInfo` 是另一种启动横幅，不是通知。

依据：[Pi RPC Extension UI](https://github.com/earendil-works/pi/blob/main/packages/coding-agent/docs/rpc-extension-ui.md)、[pi-acp 发布代码](https://unpkg.com/pi-acp@0.0.36/dist/index.js)、相邻仓库 `pi-tachikoma@1c3b7b9` 的 `src/acp/core/{extension-ui,translate/custom-messages}.ts`、`src/acp/adapters/{v1,v2}/wire.ts`。

### 1.2 Claude Code

本地 CLI 为 2.1.341。以下原生消息依据 `@anthropic-ai/claude-agent-sdk@0.3.351` 类型定义，不表示每个 CLI 版本或每次运行都会发送。三种容易混淆的输入：

```json
{"type":"system","subtype":"notification","key":"model","text":"Model changed","priority":"high","timeout_ms":4000,"uuid":"c1","session_id":"s1"}
```

```json
{"type":"system","subtype":"informational","level":"warning","content":"Action blocked by policy"}
```

```json
{"hook_event_name":"Notification","notification_type":"permission_prompt","title":"Claude Code","message":"Claude needs your permission","session_id":"s1"}
```

- SDK `system/notification` 对应文本提醒队列，另有可选 `color`。`priority`（`low/medium/high/immediate`）是展示优先级，不是错误级别；`key` 也不是一次投递的唯一 ID。`system/informational` 则有 `level`，可带 `tool_use_id`。`system/task_notification` 是后台任务结束报告，含 `task_id/status/summary`，不能按名字当弹窗。
- 第三条是 **Hook 接收到的输入**，不是 stdout 上的 `system/notification`，也不是权限请求。`notification_type` 描述触发原因，如 `idle_prompt`、`auth_success`、`auth_storage_failure`、`plugin_notification`。Hook 不能替用户批准操作。
- 仓库 `claude` preset 指向 `claude-code-acp`。核对 `@zed-industries/claude-code-acp@0.16.2`：其 `system` 分支忽略多种系统事件，没有通用 `notice` 转发。另一个命令 `claude-agent-acp`（`@agentclientprotocol/claude-agent-acp@0.118.1`）能把部分 `informational`、MCP 启动异常等转成 ACP `notice`；v1 未协商时部分降级为带 `_meta.claudeCode` 的正文块。该版 v1 对 `system/notification` 仍直接跳过。**开启 ACP 能力位不能恢复适配器已丢弃的消息。**

依据：[SDK 类型](https://unpkg.com/@anthropic-ai/claude-agent-sdk@0.3.351/sdk.d.ts) 中的 `SDKNotificationMessage`、`SDKInformationalMessage`、`SDKTaskNotificationMessage`，[Notification Hook](https://code.claude.com/docs/en/hooks#notification)，[旧适配器](https://unpkg.com/@zed-industries/claude-code-acp@0.16.2/dist/acp-agent.js)，[新适配器 v1](https://unpkg.com/@agentclientprotocol/claude-agent-acp@0.118.1/dist/v1/acp-agent.js)、[v2](https://unpkg.com/@agentclientprotocol/claude-agent-acp@0.118.1/dist/v2/reports.js) 与 [notice 转换](https://unpkg.com/@agentclientprotocol/claude-agent-acp@0.118.1/dist/session-notices.js)。

### 1.3 Google Antigravity CLI（`agy`）

- **ACP**：`agy acp` 使用 stdio JSON-RPC。用隔离的 HOME 分别发送 `initialize(protocolVersion=1)`（含 `clientCapabilities.session.notices={}`）和 `initialize(protocolVersion=2)`，`Antigravity ACP Server 1.5.31` 均返回 `protocolVersion:1`。官方指南描述了正文、工具、权限和会话标题；未确认有独立的厂商通知帧。握手成功不代表会发 `notice`。当前无 `antigravity` 内置 preset，可用通用 ACP profile 启动 `agy acp`，不可套用 `gemini --acp`。
- **原生 headless**：`agy -p --output-format stream-json` 按顶层 `event` 分派，官方列出 `init → step_update* → result`。如下是裁剪示例，不是 Claude 的 `type/subtype`。权限软拒绝提示可能只写 stderr，回合仍成功；终端铃声和桌面通知设置也不是数据帧。

```json
{"event":"step_update","step_update":{"conversation_id":"a1","step_index":3,"state":"ACTIVE","step_type":"agent_response","text_delta":"Hello"}}
```

```json
{"event":"result","result":{"conversation_id":"a1","status":"ERROR","response":"","error":"Invalid model"}}
```

- **Hook**：`PreInvocation` 等可以输出下面的结构，让 `agy` 向用户显示错误。它是 **Hook → agy**，不是 **agy → ACP Client**。`errorMessage` 本身不等于终止指令；`systemMessage` 是给模型的上下文，不是 UI 提示。

```json
{"injectSteps":[{"errorMessage":{"userMessage":"Prompt blocked by policy."}}],"terminationBehavior":"terminate"}
```

依据：[ACP 指南](https://antigravity.google/docs/ide/extensions/acp)、[Headless 事件与状态](https://antigravity.google/docs/cli/headless)、[Hooks](https://antigravity.google/docs/hooks)、[CLI 通知设置](https://antigravity.google/docs/cli/reference)。未发送真实模型请求，未将未观察到的 `agy` 私有字段列入规则。

## 2. 统一下行格式

沿用 [现有协议](../../crates/sheepcote-proto/src/methods/agent.rs) 的 `AgentTurnStreamEnvelope`，由 `agent.turn_attach` 的通道绑定 `session_id` 和 `turn_id`。例如：

```json
{
  "seq": 42,
  "timestamp_ms": 1790000000123,
  "event": {
    "type": "notice",
    "severity": "warning",
    "title": "MCP server failed to start",
    "description": "Its tools are unavailable in this session."
  }
}
```

| 字段 | 约定 |
| --- | --- |
| `seq`, `timestamp_ms` | Worker 现有回合日志分配；按 `seq` 排序，不使用厂商时间戳或请求 ID 排序。 |
| `type` | 固定 `notice`，一次性纯展示，无回包、无操作按钮，不改变回合状态。 |
| `severity` | 生产端固定 `info / warning / error`；保留 wire 上的字符串类型以兼容未来值。 |
| `title` | 必填、非空、可独立显示的单行纯文本。 |
| `description` | 可选多行纯文本，无内容时省略；不重复标题。 |

不新增 `ui_message`、重复的 `message/level`、厂商原始载荷或第二条事件总线。来源用通道关联的 session/profile 标识。首版统一格式有意舍弃颜色、优先级、自动消失时间和跨帧替换键；若以后要支持可更新的进度条，应独立建模，不覆盖历史通知。

## 3. 转换规则

### 3.1 Worker 当前可接入的 ACP 路径

1. **协商**：显式 v1 `initialize` 在 `clientCapabilities` 合并 `{"session":{"notices":{}}}`；v2 无需该能力位。当前 [AcpHarness](../../crates/sheepcote-runtime/src/harness/acp/mod.rs) 先发 v2，显式回退时 v1 能力为空。若对端直接回 v1，不能视作已声明能力；保留现有连接并按未协商路径兼容，不能为拿通知而重放 `session/new` 或 `session/prompt`。依据：ACP SDK `2.15.0` [v1](https://unpkg.com/@agentclientprotocol/sdk@2.15.0/dist/v1/schema/types.gen.d.ts) / [v2](https://unpkg.com/@agentclientprotocol/sdk@2.15.0/dist/v2/schema/types.gen.d.ts) 的 `Notice` 定义。
2. **确定归属**　只处理无 JSON-RPC `id` 的 `session/update`。通知必须带非空的 `params.sessionId`，投递时须与当前绑定的原生会话 ID 一致。Worker 自己生成的提示直接关联所属回合。

#### 通知生命周期

[AcpHarness](../../crates/sheepcote-runtime/src/harness/acp/mod.rs) 随会话操作切换阶段。结构化 `notice` 与带已知通知标记的 `agent_message_chunk` 遵循同一列规则。

| 阶段 | 进入条件 | 通知 | 普通正文 |
| --- | --- | --- | --- |
| `Initializing` | 启动进程、协商协议 | 丢弃 | 丢弃 |
| `BindingNew` | 发起 `session/new`，等待响应 | 按原生会话 ID 暂存 | 丢弃 |
| `Replaying` | 执行 `session/resume` 或 `session/load` | 丢弃 | 丢弃 |
| `Bound` | 绑定成功或复用已绑定的进程，含配置阶段 | 投递 | 丢弃 |
| `Prompting` | 开始发送 `session/prompt` | 投递 | 正常累计 |
| `Finished` | Agent 执行结束，当前回合流仍在收尾 | **继续投递到本轮** | 丢弃，冻结 `final_text` |

- 每次进入 `BindingNew` 使用空缓冲区，包括恢复失败后回退到新建的情况。按 §3.4 规范化后最多暂存 16 条，超出丢最早的。成功时按接收顺序释放匹配 ID 的项，再处理后续实时通知。失败时清空。
- v1 收到 prompt 终态响应、v2 收到本轮 `state_update(idle)` 时进入 `Finished`。v2 仍须等候 prompt 应答。取消或失败收尾时，已绑定的回合也进入该阶段。
- `Finished` 持续到本轮通知处理器解除绑定。Worker 先停止接收，再排空已接收的通知，由 §3.3 处理终态错误，最后写入 `turn_completed` 并关闭回合流。Ewe 收到终帧即可停止消费。解除绑定后不再向旧流追加，也不把空闲期消息挪入下一轮。

#### 分类优先级

[AcpEventMapper](../../crates/sheepcote-runtime/src/harness/acp/mapper.rs) 在正文的 `capturing_turn` 判断之前识别通知，再按上表决定投递、暂存或丢弃。下表从上到下首次命中即停止。命中通知但内容无效也不回退成正文。只解读 `update` 上已知命名空间的元数据，不扫描 `content.text` 猜厂商。

| 输入 | 提取与处理 |
| --- | --- |
| `sessionUpdate=notice`（所有 Agent） | `severity, title, description` 原义映射，优先于所有扩展。 |
| `agent_message_chunk` 且有 Pi `startupInfo` 标记 | 走既有启动横幅过滤，不生成通知。 |
| `agent_message_chunk` 且 `_meta.piAcp.notify` 是对象 | 取 `notify.level` 和 `content.text`。仅对完整匹配 §1.1 包装的内容去掉固定标题、分隔行与每行一层引用；否则保留原文本。 |
| `agent_message_chunk` 且 `_meta.claudeCode.kind=informational` | 取 `level` 和 `content.text`，`warning → warning`，`notice/suggestion → info`，`level=info` 只用于转录，不生成通知，也不写入助手正文。只在此标记下剥离适配器的一层引用和与级别对应的 `**Warning:**` 等前缀。 |
| 同上但 `kind=mcpServerStatus` | 仅 `status=failed → warning`、`needs-auth → info`；取 `content.text` 去掉已知引用包装。其余状态不合成提示。 |
| 无标记的 `agent_message_chunk` / `agent_message` | 保留原正文路径和既有历史、横幅过滤。即使文本包含 `> **pi notice**`、`Warning:` 或 JSON 也不提升。未知 `sessionUpdate` 不展示原始 JSON。 |

`session/request_permission`、表单等反向请求先走原有请求分派，绝不由通知处理器应答。`state_update`、`usage_update`、`compaction_update`、工具和终端继续走专用事件。`state_update(state=idle).error.message` 按 §3.3 交给终态处理，mapper 仍须发 `state_updated`。

### 3.2 原生协议备查（仅当相应适配器真正持有该输入）

不在 ACP 解码器中尝试解析裸 JSONL、Hook 或 stderr。每个来源只选一个入口：有 ACP 时以 ACP 为准；下表不是要求再启动三个 CLI 或在用户机器上安装 Hook。

| 来源和判别条件 | 建议转换 |
| --- | --- |
| Pi `extension_ui_request` + `method=notify` | `message → 文本`，`notifyType → severity`；旧桥兼容 `notify_type`。`extension_error.error → error`，不附带路径或栈。 |
| Claude `system/notification` | `text → 文本`，默认 `info`，不从 `priority/color` 推断严重性。相同 `uuid` 重投只处理一次。 |
| Claude `system/informational` | `content → 文本`，级别同 §3.1；`level=info` 不生成实时通知，同一轮同一 `tool_use_id` 的重复进度不反复弹出。 |
| Claude `Notification` Hook（只有独立接入时） | `title + message`，无标题用 `message`。`auth_storage_failure → error`，`quota_auto_resume_stale`、`quota_auto_resume_disabled → warning`，其余默认 `info`。已由权限卡、表单或结束状态呈现的提醒不重复显示；无可信回合关联则不注入回合流。 |
| Claude `task_notification`、`status`、`api_retry`、`rate_limit_event` | 分别是任务、状态、重试、配额信号，不默认转通知。`result.is_error=true` 走失败路径，不把整个 `result` 当提示。 |
| agy `step_update` | `agent_response.text_delta` 是回复；`tool_info.error` 留在工具步骤，不把每个步骤失败变成全局错误。 |
| agy `result` | `ERROR/INVALID` 走失败路径，取安全的 `error` 或固定失败摘要；`CANCELED/INTERRUPTED` 走取消路径，`SUCCESS` 不弹窗。`WAITING/RUNNING` 是未正常完成的结果，交由生命周期处理，不伪造审批。 |
| agy Hook 的 `injectSteps[].errorMessage.userMessage` | 仅当宿主自己掌握该 Hook 输出且能关联回合时可作为 `error` 文本；同一阻断已由 `result.error` 报告则只显示一次。默认不采集。 |

### 3.3 Worker 警告与终态错误

[AcpHarness](../../crates/sheepcote-runtime/src/harness/acp/mod.rs) 和 [HarnessManager](../../crates/sheepcote-runtime/src/harness/manager.rs) 按用户是否需要了解或处理来迁移现有 `Warning`。

| 来源 | 处理 |
| --- | --- |
| 附件无法发送，用户指定的模型、effort、mode 或配置未生效 | `notice(warning)`，说明影响 |
| resume/load 失败并回退至新会话 | `notice(warning)`，明确告知已切换会话 |
| 无效或过期的审批响应 | 需要用户重新操作时显示安全提示，内部细节仅记脱敏日志 |
| 畸形客户端帧、内部进程或协议诊断 | 仅记脱敏日志 |
| 独立的 Agent 错误通知 | 立即投递，回合可以继续 |
| 回合执行失败 | 由 `HarnessManager` 发送一次 `notice(error)`，再发送失败终帧 |
| 用户取消或被新指令打断 | 保留取消终态，不为取消本身生成错误通知 |

**终态错误只由 `HarnessManager` 生成。** mapper 保留本轮 `idle.error` 的安全摘要，随执行结果或失败信息交给 Manager，不直接发送同源的 `Warning` 或 `Notice`。Manager 依据执行结果决定终态。若同一次失败同时出现在 `idle.error` 和 prompt 错误中，只取一份安全摘要，缺失时用固定文案。若回合成功但有可展示的 `idle.error`，将其作为独立错误提示投递，成功终态不变。按本轮请求和失败分支关联，不按相似文案去重。

旧 `warning` 帧继续可读。先更新消费者和匹配 `Warning` 的测试，再切换生产端，同一提示不双发。

### 3.4 Worker 统一规范化与限额

所有 Agent 和 Worker 通知共用以下处理顺序，在暂存或进入异步转发队列前完成文本规范化。

1. **提取字段。** 只接受字符串，移除 §3.1 明确识别的展示包装。级别优先取来源专用的 `severity`，去首尾空白并转小写，`warn/warning → warning`，`err/error → error`，缺失或其他值 → `info`。不按正文关键词猜测。
2. **清洗并脱敏。** 换行统一为 LF，移除 ANSI/OSC 和不可见控制字符，保留换行、制表符。对标题和描述使用本轮 Worker 已知的秘密值脱敏，覆盖 MCP 环境变量、HTTP 认证头中的凭据、Agent 启动环境中的 API Key、Token 等。脱敏先于拆行和截断。禁止透传 `_meta`、原始错误对象、stderr、命令行或 Hook 环境。无法确认适合展示的诊断只给固定摘要。`WorkerEvent::AgentTurnStateChanged.stop_reason` 同样禁止携带原始错误详情。
3. **整理标题和描述。** 自由文本取首个非空行为标题，剩余行作为描述。标准标题为空时按此规则从描述补位。多行标题的后续行移入描述，保留原描述并去掉重复标题。两者皆空则丢弃。标题超过 256 个 Unicode 字符时改用「Agent 通知」，将原标题全文放到描述开头。
4. **限制大小。** 复用 [event_log.rs](../../crates/sheepcote-runtime/src/harness/event_log.rs) 的 UTF-8 截断逻辑，描述最多 4 KiB，含省略号 `…`。`prepare_events_for_stream` 对 `Notice` 兜底检查，含 JSON 转义和信封字段的整帧不超过 48 KiB。一条通知只占一帧。

**每轮最多投递 128 条普通通知。** Agent 与 Worker 共用计数，独立的 `error` 也计入。仅通过归属和内容校验、准备投递的通知占用额度，暂存项在释放时计一次。进入异步转发队列或直接写日志前检查限额。第 129 条改发一次 `warning`「本轮通知数量过多，后续普通通知已省略」，此后丢弃本轮其余普通通知。汇总提示和终态失败摘要不占额度。正文、审批、工具及生命周期事件不受此限。重放不重新计数，新回合重置。

### 3.5 交付与 Ewe 展示

**顺序与重放。** 通知正常写入有界 `TurnEventLog`，不参与正文合并或 `final_text`。客户端按 `(session_id, turn_id, seq)` 幂等，断线以 `after_seq` 续接。不同 seq 的相同文案分别保留。ACP 通知不承诺永久留存或必达。

**消息角色。** Ewe 的 `ewe-core/src/agent.rs` 中，`spawn_turn_stream_consumer` 将 §2 的示例投影为以下会话消息（省略本地 ID 等字段）。

```json
{
  "role": "notice",
  "level": "warning",
  "content": "MCP server failed to start\nIts tools are unavailable in this session."
}
```

- `role=notice` 仅用于 Ewe 消息模型。`level` 取 `severity`，`content` 由标题、可选换行和描述组成，`turn_id` 取挂载回合。旧 `warning` 和裸 Pi `notify` 经兼容入口转为同一角色。已有 `role=system` 消息保留原角色并继续可读。
- Ewe 同步更新 Rust `MessageRole`、SDK `AgentMessageRole` 及生成声明。`defaults/mods/chatbox/message-row.tsx` 复用现有系统提示样式，保留换行，长文本可换行、可复制。只在会话内展示，不自动消失，不遮挡审批卡，不弹 Toast 或桌面通知。纯文本不解析为 Markdown、HTML、可操作链接、命令或授权。
- 每轮保留一条助手消息。正文和思考的追加或替换、思考耗时、工具步骤的插入或更新、`turn_completed.final_text` 补齐，都按 `turn_id` 和 `role=assistant` 定位，不依赖 `messages.last()`。通知不参与模型上下文、标题推导或 token 估算，级别不改变 `turn_state`。

## 4. 验收用例

| 输入序列 | 预期 |
| --- | --- |
| §1.1 的三种输入分别送对应入口 | 都只得到 `{"type":"notice","severity":"warning","title":"Notice test"}`，无响应、无正文。 |
| `text_delta("A") → 已标记的 Pi 多行提示 → text_delta("B") → turn_completed(final_text="AB")` | 一条 `role=notice` 消息，标题和描述完整；助手正文仅 `AB`。删除标记重测，引用文本保留在正文。 |
| Claude `priority=immediate`；`informational.level=warning`；`permission_prompt` 与真实审批同时到达 | 分别为 `info`、`warning`、仅一张审批卡；不自动授权。 |
| agy 工具失败后 `SUCCESS`；或 `ERROR` 同时有 stderr | 前者只更新工具，后者一次错误提示和一个失败终态，stderr 不上屏。 |
| ACP v1 显式回退、v2 直接协商、v2 请求直接得到 v1 | 仅显式 v1 带 `clientCapabilities.session.notices`，三种都接受结构化通知，均不重复发 prompt。 |
| 绑定前收到两个不同 session 的通知、历史重放、重复 attach、不同 seq 同文案 | 只展示成功绑定的实时项；不串会话、不重复消费，合法重复保留。 |
| 未知级别、空标题有描述、全空、含控制码/已知秘密/超长中文 | 依次降为 `info`、描述补位、丢弃、脱敏并安全截断，序列化后仍为单帧。 |
| `session/new` 响应前收到 17 条、恢复失败回退到新建、缺少 ID | 仅保留本次新建期间最后 16 条候选，按序释放匹配 ID 的项，缺 ID 丢弃。 |
| 复用会话，在 `Bound` 和 `Finished` 各发送结构化通知、带标记的 chunk 和普通正文 | 两阶段均投递两条通知，均不累计正文。尾部通知先于唯一的 `turn_completed`，下一轮无残留。 |
| 同源 `idle.error` 与 prompt 失败、独立错误后成功、主动取消 | 分别为一次错误通知和失败终态、一次错误通知和成功终态、仅取消终态。 |
| 附件降级、畸形客户端帧、错误中含启动环境凭据 | 仅附件问题产生可恢复警告，协议诊断不上屏，通知和状态事件均不含凭据。 |
| 第 128、129、130 条普通通知，随后审批和回合失败 | 前 128 条正常投递，额外一条汇总。审批、终态错误摘要和终帧照常投递。 |
| 思考和工具更新之间插入通知，随后替换正文并完成回合 | 单条助手消息保留思考耗时和最新工具状态，正文不重复，通知不增加 token 估算。 |
| 旧 `system` 快照、旧 `warning` 帧、新 `notice` 多行文本 | 旧快照仍可读，两种流事件都以 `role=notice` 在会话内显示，保留换行，无弹窗。 |

实现时把分类与阶段用例放入 `acp/mapper.rs` 单测，帧预算放入 `event_log.rs` 单测，握手、回放、收尾顺序、限额、失败与 `final_text` 放入 `crates/sheepcote-runtime/tests/agent_harness_acp.rs`。角色兼容、消息更新和幂等放入 Ewe 的流消费与展示测试。无需改 OpenRPC 结构。基线参见 [Agent Harness 与 ACP 设计](agent_harness_acp_design.md)。
