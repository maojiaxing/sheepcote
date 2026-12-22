# ACP Subagent 全链路对齐与改造设计文档（pi-tachikoma → sheepcote → ewe）

**涉及仓库**：
- `pi-tachikoma`（ACP Server）：`src/acp/`、`src/agents/`
- `sheepcote`（ACP Bridge）：`crates/sheepcote-proto/`、`crates/sheepcote-runtime/src/harness/`、`crates/sheepcote-runtime/src/services/`
- `ewe`（Client / Studio）：`crates/ewe-core/src/agent.rs`、`crates/ewe-core/src/bridge.rs`、`crates/ewe-bridges/src/sheepcote/`、`defaults/mods/{navigator,conversation,studio-statusbar}/`

**协议基线**：ACP v2 Subagents 规范（`@agentclientprotocol/sdk@2.15.0` v2 schema）+ ACP v1 兼容模式  
**状态**：Draft (v1.0 — 基于三仓库当前最新代码对账)

---

## 1. 背景与三层职责边界

为了避免协议演进导致各层互相渗透、重复兜底，整条链路明确划分如下职责：

| 层级 | 角色 | 核心职责 | 严禁越界 |
| --- | --- | --- | --- |
| **`pi-tachikoma`** | ACP Server | **完整实现 ACP v2 Subagents 规范，不删减协议标准能力**；v1 仅作为冻结兼容层服务存量客户端 | 不做面向特定 UI 的私有文本拼接，不省略规范字段与子会话路由 |
| **`sheepcote`** | ACP Bridge | **自动协商 ACP 版本（优先 v2，必要时回退 v1）**；将 v2 原生语义与 v1 兼容语义**归一化为 Sheepcote 稳定协议**向上暴露 | 不把 v1/v2 wire 差异泄漏给上层客户端 |
| **`ewe`** | Client / Studio | **只对接 Sheepcote 提供的统一协议能力**，不关心底层是 ACP v1 还是 v2；聚焦多会话编排与 **Studio 场景下 subagent 对话内容展示与交互** | 不直接解析后端特定工具名/输出文本来猜测子代理生命周期 |

---

## 2. 当前全链路盘点与断层分析

### 2.1 三层能力对账矩阵

| 能力项（ACP v2 标准） | `pi-tachikoma`（Server） | `sheepcote`（Bridge） | `ewe`（Client / Studio） |
| --- | --- | --- | --- |
| **v2 优先 / v1 回退协商** | ✅ v1/v2 双适配器共存（`src/acp/adapters/{v1,v2}/`） | ✅ 首发 v2，失败自动销毁并回退 v1（`acp/mod.rs:124-215`）<br>⚠️ `presets.rs:518-553` 优先选旧 `pi-acp` 而非 `pi --mode rpc --acp` | ✅ 无需感知 |
| **`subagent_update` 声明与 patch** | ⚠️ 仅发 `sessionId`/`title`(=`agentId`)/`state`（`subagent-bridge.ts:321,514`）；缺失 `description`/`cwd`/`additionalDirectories`/`capabilities`/`state.error`/`_meta` | ✅ `SubagentRegistry` 完整支持 ownership/防环/嵌套/patch/cwd 继承（`mapper.rs:601-700`）<br>⚠️ 丢弃 `state.error`（`mapper.rs:672`）和 `_meta` patch | ❌ 完全未消费 `subagent_updated`（`ewe-core/src/agent.rs:3912-4450`） |
| **子会话事件路由（`sessionId`）** | ❌ `session.ts:476` 仍以**父 `sessionId`** 发送子消息/工具/状态，靠 `_meta.{parentToolCallId, subagent}` 标注 | ✅ 支持按 child `sessionId` 路由隔离（`mapper.rs:990-1035`）<br>⚠️ 父 `sessionId` + `_meta` 路径未把 `_meta.subagent.sessionId` 归一到 `scope_session_id`（`mapper.rs:1012-1015`） | ❌ 只读 `scope_tool_call_id`，**完全忽略 `scope_session_id`**（`ewe-core/src/agent.rs:3860-3910`） |
| **工具卡引用 `ToolCallContent(type="session")`** | ✅ 已发出（`adapters/v2/wire.ts:200`） | ✅ 解析为 `ToolCall.session_refs`（`mapper.rs:1461-1467`）<br>⚠️ 仅 `scope.is_root()` 绑定 `link_tool_call`，孙会话缺失 | ❌ 未消费 `session_refs`，仍靠 `is_subagent_tool_call` 猜工具名 |
| **会话间消息 `session_message` / `chunk`** | ❌ 未实现（`Agent` 派发 / `SendMessage` / 回传均未映射） | ✅ 支持文本 patch 与流式分片（`mapper.rs:1091-1135`）<br>⚠️ 丢失非文本 `ContentBlock`；turn 期间未镜像 root `SessionMessage` 到 `session_attach` | ❌ 未消费 `session_message` / `session_message_chunk` |
| **子会话 `user_message` / `chunk`** | ⚠️ 重放/消费跳过首条 user（`subagent-bridge.ts:474`） | ❌ `mapper.rs` 未映射 `user_message` / `user_message_chunk`（静默丢弃） | ❌ 仅从父工具入参 JSON 硬拆首条提示词（`parse_subagent_input`） |
| **后台工作快照 `state_update.background`** | ⚠️ 上报 `{ type: "tool_call", toolCallId }` 而非 `{ type: "subagent", sessionId }`；空时省略而非发 `[]`（`subagent-bridge.ts:549`, `agent.ts:104`） | ✅ 解析全部变体，`background` 非空阻止 idle reaper 杀进程（`acp/pool.rs:283`） | ❌ 未消费 `state_updated.background`，靠解析 `ListAgents`/`TaskStop` 输出文本猜后台状态 |
| **Post-idle 后台持续流 & 审批** | ✅ 父 turn 结束后继续 tail 子 JSONL 并上报 | ✅ `agent.session_attach` + `idle_handoff` 原子切换（`acp/mod.rs:1325-1391`）<br>⚠️ `idle_mapper` 未继承原 turn `tool_calls`，收口标题退化为 `tool_call_id` | ❌ **从未调用 `agent.session_attach`**；父 turn 结束后后台子代理对话与审批全部断流 |
| **子会话取消 `capabilities.cancel` → `session/cancel`** | ❌ 未广告 `capabilities.cancel`；`agent.ts:529` `cancel()` 不支持子 `sessionId` | ✅ `CancelSubagent` + 能力门控转发 `session/cancel`（`acp/mod.rs:1440-1473`） | ❌ `TurnControlDecision` 无 `CancelSubagent`；`v1.agent.cancel` 对 B 类子会话无效 |
| **子会话只读 RPC（`session/status`, `session/options`）** | ❌ 对子 `sessionId` 返回 `-32002`（`agent.ts:800-843`） | ❌ 未暴露按 child `sessionId` 查询接口 | ❌ 无对应消费 |
| **多层嵌套（孙子会话）** | ❌ 仅单层扫描 `subagents/<parentPiId>/` | ✅ `SubagentRegistry` 已支持多层嵌套与祖先链继承 | ❌ `embedded_subagent_conversation_id` 与 `studio-sidebar.tsx` 均只支持单层 |
| **冷恢复历史重建** | ✅ `session/resume(replayFrom: {type:"start"})` 支持重放子历史 | ⚠️ `acp/mod.rs:1077` `session/resume` 未传 `replayFrom`，重启后历史子会话不重建 | ❌ 仅靠本地持久化 JSON 展示历史，无法与后端重启后的活子代理重新绑定 |
| **Studio 对话内容展示** | — | — | ⚠️ 侧栏有子代理行、点进可复用 `ConversationMod`；但缺少只读态 UX、父链面包屑、停止按钮、后台实时刷新、会话间消息渲染与多层树 |

### 2.2 四个关键跨层断层

1. **身份键断层（`session_id` vs `tool_call_id`）**：
   标准 ACP v2 以 `child_session_id` 为一等身份；现版 `pi-tachikoma` 仍用父 `sessionId` + `_meta.parentToolCallId`；`sheepcote` 未在兼容路径把 `_meta.subagent.sessionId` 补齐进 `scope_session_id`；`ewe` 则只认 `scope_tool_call_id`。**风险**：若直接先升级 `pi-tachikoma` 改发真实子 `sessionId`，当前 `ewe` 会把所有子会话输出误落到父对话正文中。
2. **后台生命周期断层**：
   `pi-tachikoma` 后台子代理在父 turn `idle` 后继续运行，`sheepcote` 也提供了 `agent.session_attach` 和 reaper 保护，但 `ewe` 只挂 `agent.turn_attach`。父 turn 一结束，Studio 里的后台子会话即刻冻住，既看不到后续对话，也收不到权限请求。
3. **取消链路断层**：
   `sheepcote` 已就绪能力门控的 `CancelSubagent`，但下游 `pi-tachikoma` 没接 `TaskStop`/abort 且没广告 `capabilities.cancel`，上游 `ewe` 也未打通 `CancelSubagent`。
4. **对话内容保真断层**：
   子会话的入站任务/追问（`user_message` / `session_message`）、结果回传、工作目录与角色描述在三层各有丢失，导致 Studio 里只能看到“工具入参硬拆出的首句 + 部分助手输出”。

---

## 3. 分层详细改造方案

### 3.1 `pi-tachikoma`（ACP Server）——完整实现 ACP v2 Subagents

原则：**核心事件模型保留子会话语义，v2 适配器按规范无损直出，v1 适配器自行降级兼容**。

1. **子会话事件直发子 `sessionId`（v2）**
   - 在 `src/acp/core/events.ts` 与 `PiAcpSession.emit`（`src/acp/core/session.ts:466`）中为事件增加目标 `targetSessionId?: string`。
   - **v2 适配器**（`src/acp/adapters/v2/connection.ts`）：当事件属于子会话时，直接以 `{ sessionId: childSessionId, update }` 发送 `session/update`（不再把子消息混在父 `sessionId` 下）；不再需要依赖 `_meta.parentToolCallId` 充当路由键（保留规范内的展示/引用关联）。
   - **v1 适配器**（`src/acp/adapters/v1/`）：检测到 `targetSessionId !== rootSessionId` 时自动降级回父 `sessionId` + `_meta.{parentToolCallId, subagent}`，保持既有 v1 兼容测试全绿。
2. **补全 `subagent_update` 全部标准字段**
   - 从 `agent-*.meta.json` 与子会话 header 读取并填充：
     - `title`：优先 `meta.name` / `meta.definitionName`（而非裸 `agentId`）；
     - `description`：`meta.description`（任务角色/目标说明）；
     - `cwd`：子会话实际工作目录（含 worktree 隔离路径，绝对路径）；
     - `additionalDirectories`：若与父不同则上报，否则省略以按规范继承父级；
     - `capabilities`：`{ cancel: {} }`（当且仅当该子代理处于可被后端中止的受管运行态）；
     - `state`：完整 `StateUpdate` 快照，失败时附带 `stopReason: "error"` 及 `error: { code, message }`，有孙子后台工作时附带 `background`；
     - `_meta`：按需携带可读扩展字段（遵守 top-level key patch 规则）。
   - 保证首次 `subagent_update` 严格先于任何引用该 `childSessionId` 的 live 通知或 `ToolCallContent(type="session")`。
3. **规范化 `state_update.background`**
   - `SubagentBridge.backgroundWork()`（`src/acp/core/subagent-bridge.ts:549`）对已声明的子会话改报 `{ type: "subagent", sessionId }`。
   - 一旦会话报告过后台工作，后续所有 `state_update`（含 `idle` 与后台收口时）均携带 `background` 字段，全部结束时显式发 `background: []`（不再省略）。
4. **实现 `session_message` / `session_message_chunk`**
   - 父调用 `Agent` / `SendMessage` 向子发消息时：在父会话发 outgoing `session_message`（`senderSessionId: parent`, `recipientSessionId: child`），在子会话发 incoming `session_message`（关联 `senderMessageId` / `recipientMessageId`）。
   - 子向父回传结果或触发 parent wake 时：双向镜像对应 `session_message`，确保两端的会话转录均可完整溯源。
5. **补齐子会话 RPC 语义（控制 + 只读 + 受限拒绝）**
   - **`session/cancel`**：在 `PiAcpAgent.cancel`（`src/acp/core/agent.ts:529`）识别已注册的 `childSessionId`；若该子会话广告了 `capabilities.cancel`，通过 `pi-rpc` / 底层 subagent 控制桥触发中止（对应 `TaskStop`/abort），完成后镜像 `state: { state: "idle", stopReason: "cancelled" }`。
   - **只读操作**：`session/status` 与 `session/options`（`agent.ts:800-843`）识别已知 `childSessionId`，返回其真实运行态（`open`/`saved` + `state`）与有效模型/思考配置选项。
   - **受限变更方法**：对已知 `childSessionId` 调用 `session/prompt`、`session/set_config_option`、`session/set_title`、`session/fork`、`session/close`、`session/resume`、`session/delete` 时，按规范显式拒绝（返回明确错误，不泄露为“会话不存在”或误操作）。
6. **嵌套、实时流与覆盖范围扩展**
   - `SubagentBridge` 递归监听 `<sessionDir>/subagents/<childPiId>/`，在对应直接父 `childSessionId` 上发 `subagent_update` 声明孙子会话。
   - 接入 `Workflow` 工具产生的子代理记录（同用 `subagent_update` 声明）。
   - 规划将子会话转发从“JSONL 100ms 轮询”演进为通过 `pi-rpc` 事件流直推（保留 JSONL tail 作为断连/重放兜底），并支持将子会话扩展 UI / 权限请求以 `childSessionId` 上浮为 `session/request_permission`。

---

### 3.2 `sheepcote`（ACP Bridge）——自动协商与统一契约归一化

原则：**对下自动协商（v2 优先，v1 兼容回退），对上输出单一、版本无关的 Sheepcote 协议模型**。

1. **自动协商与 Preset 发现校准**
   - 保持 `AcpHarness::spawn_and_init`（`crates/sheepcote-runtime/src/harness/acp/mod.rs:124-215`）的“先发 v2 → 不兼容/假 v2 自动销毁并回退纯 v1”策略不变。
   - 校准 `crates/sheepcote-runtime/src/harness/acp/presets.rs:518-553`：对 `pi` 预设的发现策略需要明确优先级或提供独立预设/检测（避免宿主机残留旧 `pi-acp` 时静默屏蔽支持 v2 的 `pi --mode rpc --acp`）。
2. **彻底归一化 v1/v2 输出（消除上层分支）**
   - 在 `crates/sheepcote-runtime/src/harness/acp/mapper.rs:985-1035`：
     - 当 `incoming_sid == parent_sid` 但携带 `_meta.subagent.sessionId`（或 `_meta.childSessionId`）时，自动提取并填入 `EventScope.session_id`（不再留 `None`）；
     - 对于只发 v1 `_meta` 而未发原生 `subagent_update` 的旧 Agent，在首次观测到新 `(child_session_id, parent_tool_call_id)` 时由 mapper **自动合成一条等价的 `AgentTurnStreamEvent::SubagentUpdated`**（`can_cancel: false`），确保 `ewe` 无论底层是 v1 还是 v2 都能走同一套消费路径。
3. **补全 ACP v2 协议保真**
   - `SubagentWorkState` 与 `AgentTurnStreamEvent::SubagentUpdated`（`crates/sheepcote-proto/src/methods/agent.rs:816`）增加 `error_message: Option<String>`，不再丢弃 `subagent_update.state.error.message`（`mapper.rs:672`）。
   - `SubagentRegistry` 按规范维护 `_meta` top-level key patch（可选透传到 `SubagentUpdated`）。
   - `mapper.rs` 新增 `user_message` / `user_message_chunk` 映射（新增 `AgentTurnStreamEvent::UserMessage` / `UserMessageChunk` 或统一消息事件），不再静默丢弃子会话的入站消息。
   - `SessionMessage` / `SessionMessageChunk` 扩展非文本块摘要或结构化 `blocks`，避免图片/资源引用丢失。
   - `mapper.rs:1248, 1373` 移除 `link_tool_call` 的 `if scope.is_root()` 限制，使“子调孙”的 `ToolCallContent(type="session")` 同样建立工具卡与孙会话的展示绑定。
   - 视需要增加 `agent.subagent_status`（或复用 `agent.session_get` 扩展）转发只读 `session/status`；`session/resume` 支持可选的 replay 策略，在冷恢复无本地状态时拉回活跃子会话声明。
4. **修复 `session_attach` 镜像与 post-idle 连续性**
   - `acp/mod.rs:975-989` 镜像到 `session_tee` 时补齐：root-scoped `SessionMessage` / `SessionMessageChunk`、以及携带 `session_refs` 的 `ToolCall`。
   - `acp/mod.rs:1329-1340` 创建 `idle_mapper` 时继承原 turn mapper 的 `tool_calls` 与 `child_session_scopes` 摘要，消除后台子代理收口更新父工具卡时标题退化为 `tool_call_id` 的问题。
   - 同步更新 `schema/current/*.json` 并通过 `sheepcote-proto` 的 `schema_guard` 测试。

---

### 3.3 `ewe`（Client / Studio）——统一消费 Sheepcote 能力与子会话对话展示

原则：**只面向 Sheepcote 协议编程，不写任何 ACP v1/v2 分支；统一 B 类内生子会话与 A 类托管子会话在 Studio 中的可读性**。

#### A. 协议消费层（`ewe-core` + `ewe-bridges`）

1. **以 `scope_session_id` + `subagent_updated` 为主身份键**
   - 扩展 `SubagentOrigin::EmbeddedReadOnly`（`crates/ewe-core/src/agent.rs:185`）增加字段：
     - `native_session_id: Option<String>`（后端归属的稳定子会话 ID）
     - `parent_tool_call_id: Option<String>`（改为可选：纯 v2 子会话可能先于工具卡到达，或由孙会话触发）
     - `description: Option<String>`、`cwd: Option<String>`、`can_cancel: bool`、`error_message: Option<String>`
   - 在 `ewe-core/src/agent.rs:3855-3915` 的事件消费循环中：
     - 同时读取 `scope_session_id` 与 `scope_tool_call_id`；路由优先级：**`scope_session_id` → `scope_tool_call_id` → root**；
     - 新增 `subagent_updated` 分支：按 `(root_conv, parent_session_id, session_id)` 建立/更新任意层级的子 `Conversation`（`parent_conversation_id` 指向直接父对话，自然支持孙子嵌套），同步 `title`、`description`、`cwd`、`can_cancel`、运行态与错误；
     - 新增 `tool_call.session_refs` 处理：直接将父工具步的 `child_conversation_id` 关联到对应 `native_session_id` 的子对话；
     - 新增 `session_message` / `session_message_chunk` 与 `user_message` 分支：将父→子指令、追问和子→父回传结构化写入对应对话消息流；
     - 消费 root `state_updated.background` 维护后台子代理运行态，逐步淘汰 `is_background_subagent_output` 与 `sync_embedded_background_subagents_from_tool` 这类解析工具文本的启发式逻辑（仅保留作为极老后端无事件时的最后兜底）。
2. **接入 `agent.session_attach` 持久化会话流（解决后台子代理断流）**
   - 在 `ewe-core/src/agent.rs` 为每个绑定了 `backend_session_id` 的活跃根会话维护一条 `agent.session_attach` 长流（按 `after_seq` 断线重连，与 `agent.turn_attach` 解耦，在 `session_close`/删除时关闭）。
   - 复用同一套事件投影函数消费 `session_attach` 下行帧（按 `seq` 去重），保证：
     - 父 turn `idle` 后，后台运行的 subagent 的思考、工具调用、文本输出、完成态持续实时刷新到对应子 `Conversation`；
     - 后台子代理在 post-idle 发出的 `permission_requested` 直接路由到子 `Conversation`，用户在 Studio 点击 Allow/Deny 时经 `session_attach` 通道回传 `PermissionResponse`。
3. **接入子会话取消 `CancelSubagent`**
   - `crates/ewe-core/src/bridge.rs:41` 的 `TurnControlDecision` 新增 `CancelSubagent { session_id: String, reason: Option<String> }`；
   - `crates/ewe-bridges/src/sheepcote/protocol.rs:33` 映射到 `AgentTurnClientFrame::CancelSubagent`；
   - `v1.agent.cancel`（`ewe-core/src/agent.rs:6609`）：当目标为 `EmbeddedReadOnly` 且 `can_cancel == true` 时，经父会话当前活跃流（优先 `turn_attach`，若已 idle 则走 `session_attach`）发送 `CancelSubagent { session_id: native_session_id }`；若 `can_cancel == false` 则返回明确提示。

#### B. Studio UI 展示层（`defaults/mods/`）

目标：**让用户在 Studio 中能直观发现、切换、持续观察任意层级的 subagent 对话全貌**。

1. **侧栏多层级树与实时状态（`defaults/mods/navigator/studio-sidebar.tsx` + `studio-statusbar/index.tsx`）**
   - `extractSubagentRows` 升级为递归渲染 `childrenByParent`（支持 `root → child → grandchild` 多层缩进与引导线），优先展示 `title`/`role_label` 及状态图标（`working` / `waits on you` / `done` / `failed` / `idle`）。
   - `studio-statusbar` 纳入活跃的 `embedded_readonly` 子代理计数，避免后台子代理在跑而状态栏显示全空闲。
2. **Studio 对话主区子会话专属体验（`defaults/mods/conversation/{index.tsx,store.ts,message-row.tsx}`）**
   - `store.ts` 暴露 `subagentOrigin`、`parentConversationId`、`canCancel`、`subagentDescription`、`subagentCwd`。
   - **顶部上下文栏**：当当前会话为子会话时，在 Studio Header 显示**可点击的父会话面包屑**（`← 返回父会话` / `parent › child`）、工作目录（含 worktree 标识）与角色说明。
   - **完整对话内容呈现**：
     - 渲染子会话的入站任务与多轮追问（来自 `user_message` / `session_message`）、思考流（`thought_delta`）、工具调用卡片（含嵌套点击跳转孙会话）、助手回复（`text_delta`）以及发回父会话的结果消息；
     - 权限卡片（`pendingPermissions`）在子会话内直接操作，并通过父流/`session_attach` 实时提交审批。
   - **只读与控制态区分**：
     - 当 `subagent_origin.kind === "embedded_readonly"` 时，底部**不渲染可提交的 `<Composer>`**，替换为简洁的子会话状态控制条：说明“由父会话托管（只读观测）”，提供“返回父会话”按钮；若运行中且 `can_cancel === true`，提供“停止此子代理”按钮（触发 `v1.agent.cancel` → `CancelSubagent`）；
     - 当 `subagent_origin.kind === "hosted"` 时，保持完整可交互 `<Composer>` 不变。
   - **父会话工具卡联动**：父会话中带 `child_conversation_id`（来自 `session_refs` 或 `subagent_linked`）的工具卡展示子代理实时状态摘要与“查看对话”跳转入口，点击无损切入并随时返回。

---

## 4. 实施顺序与验收标准

### 4.1 推荐落地顺序（防串台、可渐进上线）

1. **阶段 1 — `sheepcote` 归一化 + `ewe` 协议底座先行**（无破坏性，向后兼容现有 `pi-tachikoma`）
   - `sheepcote` 完成 `EventScope.session_id` 归一、`SubagentUpdated` 补全（含 `error_message`）、`user_message` 映射、`session_attach` 镜像修复与 `idle_mapper` 状态继承。
   - `ewe-core` / `ewe-bridges` 完成 `scope_session_id` 优先路由、`subagent_updated` / `session_message` / `session_refs` 消费、`agent.session_attach` 接入与 `CancelSubagent`。
2. **阶段 2 — `ewe` Studio 子会话对话展示升级**
   - 落地 `studio-sidebar` 递归树、`studio-statusbar` 计数、`conversation` 子会话面包屑 / 只读控制条 / 完整对话流展示。
3. **阶段 3 — `pi-tachikoma` 完整 ACP v2 Subagents 升级**
   - 切换 v2 子事件为真实 `childSessionId` 发送，补全 `subagent_update` 全字段、`background: [{ type: "subagent" }]`、`session_message`、`session/cancel`（child）、只读 `session/status` & `session/options`、受限方法拒绝与递归嵌套。
   - 因为阶段 1 已先让 `sheepcote` + `ewe` 支持 `scope_session_id`，阶段 3 切换不会引发父/子对话串台。

### 4.2 端到端验收清单

- [ ] **协商与兼容**：`sheepcote` 连新版 `pi-tachikoma` 自动协商 ACP v2；连旧版纯 v1 适配器自动回退 v1；`ewe` 侧无需任何版本分支，两种后端下 Studio 子会话展示结构一致。
- [ ] **前台子代理**：Studio 发起触发内置子代理的对话 → 侧栏实时出现子代理节点 → 点击进入可实时看到入站指令、思考、工具调用、最终回复，且父会话正文不被污染。
- [ ] **后台子代理（Post-idle）**：子代理在后台运行且父 turn 进入 `idle` → `sheepcote` 不回收进程 → `ewe` 通过 `agent.session_attach` 持续实时更新子会话对话内容、处理子会话审批请求、并在结束后自动收敛状态。
- [ ] **定向取消**：对广告了 `capabilities.cancel` 的运行中子代理，在 Studio 点击停止 → 仅中止该子代理并置为 `cancelled`，父会话不被误杀。
- [ ] **多层嵌套与只读边界**：子调孙时侧栏正确缩进两层且可逐层查看对话；对 `embedded_readonly` 子会话 UI 不允许直接发消息，提供清晰的返回父会话路径；对子 `sessionId` 的受限变更 RPC 被 `pi-tachikoma` 明确拒绝，只读 `session/status`/`session/options` 正常响应。
