# Sheepcote Agent Harness 与 ACP 多后端集成设计文档

**目标仓库**：`maojiaxing/sheepcote`  
**核心受影响模块**：`crates/sheepcote-proto/src/methods/{agent.rs,events.rs,machine.rs,system.rs}`、`crates/sheepcote-proto/src/openrpc.rs`、`crates/sheepcote-core/src/config.rs`、`crates/sheepcote-storage/src/{schema.rs,migrations.rs,actor.rs}`、`crates/sheepcote-runtime/src/{security.rs,hub_relay.rs}`、`crates/sheepcote-runtime/src/services/{agent.rs,router.rs,events.rs,machine.rs}`、新增 `crates/sheepcote-runtime/src/harness/`  
**参考基线**：
- **Zed ACP（Agent Client Protocol）**：标准化 JSON-RPC over stdio 双向协议、实时增量流、会话生命周期与交互式权限回调
- **Myco Harness 架构（`myco-ai/myco`）**：统一 `Harness` 执行抽象、通用 `AcpHarness` + Presets、`launch_key` 连接池复用、无头策略审批及未来原生 `ClaudeHarness` 扩展路径

**第一期标杆目标**：**Pi ACP（`pi-acp`）** 端到端接入与实机验收  
**状态**：Draft (v3.2 — 评审定稿 + `pi-acp@0.0.35` 实机抓包校准 + 代码库对账补全)

---

## 1. 背景与设计目标

### 1.1 现状与核心缺口

当前 `sheepcote` 已经构建了完整的分布式控制面与终端托管基础设施：

1. **逻辑多 Agent 协作面（Hub 权威）**：通过 `agent.*`（`register` / `unregister` / `heartbeat` / `get` / `list`）维护逻辑参与方注册表、零落盘在线感知与 `allow_from` / `allowed_pollers` ACL，通过 `inbox.*` 提供 6 态租约队列、附件 `StoreRef` 隐式读授权与防失控熔断。
2. **无头终端执行面（Worker + Holder）**：通过 `terminal.*`（`libghostty-vt` + `OSC 7501` 状态扫描 + 人机输入冲突避让）与 `machine.exec*` 在受 `WorkerLocalSandbox` 约束的远端节点上运行交互式 PTY 和非交互式命令。
3. **跨机多路复用传输栈**：通过 `HubRelay` 的 9 字节 Framed 协议（SSH / WebSocket / LocalTransport 功能对等，单通道 `256 KiB` 静态预留与逐跳 `Credit` 背压）实现跨机双向流式传输。

但在实际接入 Pi、Claude Code、Codex、Gemini CLI、OpenCode、Cursor Agent、Kiro 等外部 Coding Agent 时，当前系统在 **“逻辑信箱（`inbox.*`）”** 与 **“底层字节流终端（`terminal.*`）”** 之间缺少中间的 **结构化 Agent 执行层**：

- 仅靠 `terminal.*` 驱动 CLI Agent，需要靠屏显解析与 `OSC 7501` 猜测进度，无法稳定获取结构化的文本增量、思考流、工具调用参数/diff、Token/Cost 统计、会话 `sessionId` 以及结构化权限询问。
- 仅靠外部脚本自建循环消费 `inbox.poll`，缺乏标准化的多后端接入方式，每个 Agent 都要重复处理进程生命周期、会话恢复、环境变量隔离、取消收尾和权限策略。

### 1.2 核心设计理念（融合 Zed 与 Myco）

本设计结合 Zed 与 Myco 的各自优势，并贴合 `sheepcote` 的 Hub/Worker 架构：

- **取 Myco 之长（执行底座）**：不把上层绑死在单一协议上，在 Worker 内引入统一 `Harness` Trait；以 **ACP（`AcpHarness` + 内置 Presets）作为首选通用后端**，同时保留按需插入原生适配器（如 `ClaudeHarness` / `CodexHarness`）与模板后端（`TemplateHarness`）的能力；将进程池复用（`launch_key`）、`resume → load → new` 会话恢复、优雅取消与故障不复用完全内聚在 Worker 执行层。
- **取 Zed 之长（交互体验）**：对外提供低延迟实时结构化事件流（文本/思考 delta、工具调用状态、计划、用量、可用模型/模式/配置项元数据）以及双向 `PermissionRequest` / `PermissionResponse` 交互式审批，同时支持无头场景自动策略裁决。
- **贴合 Sheepcote（协议整洁、可重连流与双模复用）**：
  - **外部协议收敛在现有 `agent.*` 命名空间**（保持 8 大正交命名空间，类似 `machine.*` 的 Hub + Worker 混合路由与 `terminal.*` 隐藏 `vt`/`holder` 的风格），`Harness` 作为内部运行期抽象名；
  - **提交与附着解耦（`turn_start` + `turn_attach`）**：`agent.turn_start` 为纯 Ch 0 幂等提交 RPC（支持 `idempotency_key`），`agent.turn_attach` 为 Framed `Ch >= 1` 可重连双向流（基于 Worker 侧有界 `TurnEventLog` 与单调 `seq` 续传，弱网断连不杀 Turn、重连后自动抢占接管）；
  - **一套 `Harness` 底座同时服务两类消费模式**：实时交互式会话（`agent.turn_start` + `agent.turn_attach`）与异步多 Agent 协作（可选 `InboxBridge` 消费 `inbox.poll` 并驱动同一 `Harness`）。

### 1.3 设计目标

- **G1 — 统一 `Harness` 抽象**：定义面向单轮 Turn 与即时 Fork 的 `Harness` Trait 及控制反转接口（`TurnEventSink`、`PermissionBroker`、`HostBridges`），屏蔽 ACP、原生 CLI 与模板 CLI 差异。
- **G2 — 一等公民 `AcpHarness`（第一期以 Pi ACP 为标杆）**：实现标准 ACP（JSON-RPC 2.0 over stdio NDJSON）Client，**第一期以 `pi-acp` 为核心标杆 Agent 跑通完整闭环**，同时支持内置 Preset 与通用自定义 ACP 命令，具备 `launch_key` 进程复用、空闲回收、`session/fork|resume|load|new` 恢复与 `session/cancel` 优雅取消。
- **G3 — 可重连实时流 + 双模权限审批**：基于现有 9 字节 Framed `Ch >= 1` 与 `HubRelay` 提供带 `seq` 续传的结构化实时推流；支持 `Interactive`（客户端实时确认）、`Policy`（无头自动裁决）与 `Hybrid`（默认：沙箱守卫 + 窄只读白名单自动放行 + 其余操作交互确认）三种权限模式。
- **G4 — 零越权安全模型与诚实威胁分层**：严格收紧 `HubPolicyEngine` 对 `agent.*` 的默认权限（防止 `role = "node"` 通过前缀通配越权执行）；清晰区隔 Worker 确定性硬边界、协议层协作守卫、Preset 降权与 OS 级强隔离边界。
- **G5 — 与现有 `agent.*` / `inbox.*` 平滑协同**：保持既有 `agent.register/unregister/heartbeat/get/list` 与 `inbox.*` 100% 向后兼容；支持交互会话独立使用，也支持已注册逻辑 Agent 绑定托管 Profile 自动消费 `inbox`。
- **G6 — 严格隔离 `herdr` 兼容层**：`crates/sheepcote-transport/src/herdr/` 不暴露任何新增 `agent.*` 方法或事件，维持既有的 `herdr-core` Generation 1 协议边界。

### 1.4 非目标（Non-Goals）

- 不在 `sheepcote` 内部实现 LLM 推理引擎、Prompt 编排循环或内置模型 API 客户端（仍由外部 Agent CLI/ACP 进程承担）。
- 不将 `sheepcote` 本身伪装为供 Zed IDE 启动的下游 ACP Agent Server（本设计中 `sheepcote` Worker 是 **ACP Host / Client**）。
- MVP 阶段**不默认向 ACP Agent 宣称 `fs/*` 和 `terminal/*` Host 回调**（先让 Agent 使用自身工具并受 Worker 配置/OS 权限约束，但在 `HostBridges` 中预留 Phase 4 桥接到 `FilesystemService` / `TerminalService` 的扩展口）。
- Phase 1–2 实时交互模式**不引入跨主体 `StoreAttachment` 拉取与大产物自动回写 `store`**（交互文件上传复用 `filesystem.upload_begin`；`StoreAttachment` 在 Phase 3 `InboxBridge` 中复用 `msg_id` 隐式读授权）。
- 不提供 HTTP 同步阻塞式 `agent.turn_run`（避免分钟级 Agent 执行与 HTTP 网关超时冲突）。
- 不在 MVP 阶段强行实现 Claude/Codex 私有原生适配器，先以通用 `AcpHarness` 验证完整闭环，原生 `ClaudeHarness` 作为 Phase 4 可选增强（第 5.2 节给出兼容设计蓝图）。

---

## 2. 整体架构与分层职责

### 2.1 系统拓扑与双模数据流

```mermaid
flowchart TB
    subgraph Clients["调用方"]
        InteractiveUI["交互式客户端 / CLI / UI\n(Ch 0: session_* / turn_start / turn_cancel\nCh >= 1: turn_attach 可重连双向流)"]
        Orchestrator["上层编排器 / 其他 Agent\n(异步任务派发 inbox.send)"]
    end

    subgraph Hub["HubRuntime (权威控制面)"]
        Policy["HubPolicyEngine\n(Principal / Machine / Profile / Session Owner ACL)"]
        AgentSvc["AgentService\n• 逻辑参与方注册表 (agents)\n• 会话元索引 (agent_sessions)\n• 组装内部 agent._worker_* 载荷\n• 内存在线态 & 心跳"]
        InboxSvc["InboxService\n(现有 6 态租约队列)"]
        StoreSvc["StoreService\n(附件 StoreRef)"]
        EventBus["EventBus\n(低频状态摘要事件)"]
        Relay["HubRelay\n(Ch>=1 跨机流中继 + 256KiB 背压)"]
    end

    subgraph Worker["WorkerRuntime (执行面，零入站端口)"]
        Sandbox["WorkerLocalSandbox\n(allowed_roots / strip_env / max_access)"]
        Manager["HarnessManager\n(静态 Profile 表 / 每会话锁 / TurnEventLog 缓冲 / 取消表 / 并发上限)"]
        Bridge["可选 InboxBridge\n(消费 inbox.poll -> run_turn -> inbox.reply)"]
        subgraph Backends["dyn Harness 后端实现"]
            Acp["AcpHarness\n(NDJSON RPC + launch_key 进程池 + Presets)"]
            Native["NativeHarness (Phase 4)\n(如 Claude stream-json)"]
            Tmpl["TemplateHarness (可选)\n(通用 JSONL/stdout CLI)"]
        end
    end

    subgraph Agents["外部 Agent 进程 (本地子进程)"]
        PiAcp["pi-acp (Phase 1 标杆)"]
        Gemini["gemini --acp"]
        OpenCode["opencode acp"]
        CustomAcp["自定义 ACP Agent"]
        ClaudeCli["claude -p --output-format stream-json"]
    end

    InteractiveUI -->|"Ch 0: agent.session_* / turn_start / turn_cancel\nCh >= 1: agent.turn_attach 双向流"| Policy
    Orchestrator -->|"inbox.send + StoreRef"| Policy

    Policy --> AgentSvc
    Policy --> InboxSvc
    Policy --> StoreSvc
    Policy --> Relay

    AgentSvc --> EventBus
    Relay <-->|"SSH / WS Framed 反向隧道\n(内部 agent._worker_*)"| Manager
    InboxSvc -.->|"inbox.poll / hold / reply"| Bridge
    Bridge --> Manager

    Manager --> Sandbox
    Manager --> Acp
    Manager --> Native
    Manager --> Tmpl

    Acp <-->|"stdio JSON-RPC 2.0"| PiAcp
    Acp <-->|"stdio JSON-RPC 2.0"| Gemini
    Acp <-->|"stdio JSON-RPC 2.0"| OpenCode
    Acp <-->|"stdio JSON-RPC 2.0"| CustomAcp
    Native <-->|"stdio stream-json"| ClaudeCli
```

### 2.2 模块职责矩阵

| 组件 | 位置 | 权威状态 | 核心职责 |
| :--- | :--- | :--- | :--- |
| **协议契约与 OpenRPC** | `crates/sheepcote-proto` | 无状态 | 扩展 `methods/agent.rs`、`methods/events.rs`、`methods/system.rs`、`openrpc.rs`，生成与校验 `schema/current.openrpc.json` |
| **静态 Profile 配置** | `crates/sheepcote-core/src/config.rs` | 本地配置文件 | 定义 `[worker.agent_profiles.<id>]`、并发/空闲/缓冲/留存参数、内置 Preset 覆盖参数与校验规则 |
| **持久化元索引** | `crates/sheepcote-storage` | `redb` (`agent_sessions`) | 保存会话归属权（`owner_principal_id`）、绑定机器/Profile、最近一次 `native_session_id` 与元信息，供多用户鉴权与断连恢复 |
| **Hub 路由、鉴权与中继** | `crates/sheepcote-runtime/src/{security.rs,hub_relay.rs,services/router.rs,services/agent.rs}` | 内存 + `redb` | 校验 `Principal` 对方法/机器/Profile/会话归属权限；查库后组装内部 `agent._worker_*` 载荷；通过 `HubRelay` 中继 `agent.turn_attach` 双向流；同步会话状态与发布低频事件 |
| **Worker Harness 引擎** | `crates/sheepcote-runtime/src/harness/` | 纯内存 + 子进程 | `HarnessManager`、`TurnEventLog` 可重连事件环、`AcpHarness`（进程池/协议编解码/事件映射/Presets）、`PermissionBroker`、`HostBridges` |

---

## 3. 协议契约设计：在 `agent` 命名空间内扩展

### 3.1 为什么扩展 `agent.*` 而非新增第 9 个命名空间

1. **架构一致性**：`sheepcote` 设计规范明确对外暴露 8 个正交命名空间。项目已有两个直接先例：
   - `machine.*` 是 **Hub + Worker 混合路由**命名空间（`machine.add/list/remove/register_tunnel` 在 Hub，`machine.exec/exec_stream` 转发给 Worker）；
   - `terminal.*` 对外隐藏内部引擎术语（`holder`、`vt`、`libghostty` 均不作为 RPC 命名空间暴露）。
2. **领域心智统一**：对外用户只面对 `agent` 这一核心领域概念，`Harness` 作为内部执行层抽象；同时把“逻辑参与方（`agent_id`）”与“托管会话（`session_id`）”通过显式动词分组清晰隔离。
3. **风险前置消除**：扩展 `agent.*` 的唯一真实隐患是 `security.rs:256` 中现有 `role = "node"` 使用了 `method.starts_with("agent.")` 放行全命名空间——本设计在第 8.1 节将其显式拆分为细粒度方法集合，并禁止任何外部主体直接调用内部 `agent._worker_*` 方法，彻底消除越权升级风险。

### 3.2 新增 OpenRPC 方法一览

既有 5 个方法（`agent.register` / `unregister` / `heartbeat` / `get` / `list`）保持原样；新增 **9 个公开方法**：

| 公开方法名 | 并发类别 | 传输要求 | 路由归属 | 幂等性 | 说明 |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `agent.profile_list` | `Immediate` | Framed / HTTP | Hub → `agent._worker_profile_list` | 只读 | 查询指定 `machine` 上配置且允许该主体使用的 Agent Profile 与缓存探测能力 |
| `agent.session_open` | `Immediate` | Framed / HTTP | Hub（纯本地校验+落盘，不要求 Worker 在线） | 支持 `idempotency_key` | 创建新的逻辑 Agent 会话记录（`cwd` 可选，缺省由 Worker 首轮回落 `default_cwd()`；`access` 默认 `workspace`；支持指定 `native_session_id` 导入，延迟拉起子进程） |
| `agent.session_fork` | `Immediate` | Framed / HTTP | Hub 预查幂等+校验 → `agent._worker_session_fork` → Hub 落盘 | 支持 `idempotency_key`（Hub 预查 + Worker 去重） | 基于已有会话 `from_session_id` 在 Worker 上立即执行 ACP `session/fork`，校验 `new_sid != old_sid` 后在 Hub 创建独立新会话 |
| `agent.session_get` | `Immediate` | Framed / HTTP | Hub 权威（叠加内存活跃 Turn 摘要） | 只读 | 查询单个会话元数据与最新 `active_turn_id` / `active_turn_state` / `last_turn_id`（含归属校验） |
| `agent.session_list` | `Immediate` | Framed / HTTP | Hub 权威（叠加内存活跃 Turn 摘要） | 只读 | 按 `machine_id`、`profile_id`、`agent_id`、`state` 游标分页列出当前主体可见会话与运行态摘要 |
| `agent.session_close` | `Immediate` | Framed / HTTP | Hub 落盘 → `agent._worker_session_close` | 幂等 | 标记会话关闭，并通知 Worker 取消活跃 Turn、回收该会话关联的常驻 ACP 子进程与缓冲 |
| `agent.turn_start` | `Immediate` | Framed / HTTP | Hub 预查幂等+校验 → `agent._worker_turn_start` → Hub 写幂等键 | 支持 `idempotency_key`（Hub 预查 + Worker 去重） | 提交一轮 Prompt 在 Worker 后台启动执行，立即返回 `{ turn_id, session_id, state }`（不建流、无 HTTP 阻塞超时风险） |
| `agent.turn_attach` | `Immediate`（建流） | **仅 Framed** | Hub 校验 → `HubRelay` → `agent._worker_turn_attach` | 非幂等流式（支持 `after_seq` 续传与抢占接管） | 分配 `Ch >= 1` 双向流，实时接收带单调 `seq` 的结构化 `AgentTurnStreamEnvelope` 并回传审批决策/取消指令 |
| `agent.turn_cancel` | `Immediate` | Framed / HTTP | Hub 校验 → `agent._worker_turn_cancel` | 幂等 | 必带 `session_id` + `turn_id`，通过 Ch 0 触发目标 Turn 的优雅 `session/cancel` |

> **HTTP 边界（OQ-1 定稿）**：`agent.turn_attach` 严格仅限 Framed（SSH / WebSocket / LocalTransport），在 `POST /v1/rpc` 上由 `router.rs:559` 统一返回 `ErrorKind::UnsupportedMode`（需在非 Framed 拦截处显式覆盖公开方法名 `"agent.turn_attach"`）。不提供同步阻塞式 `agent.turn_run`；纯 HTTP 客户端通过 `inbox.send` + `inbox.get` / `events.poll`（SSE）走异步协作，或升级 WebSocket Framed 后调用 `agent.turn_attach`。

### 3.3 Hub → Worker 内部载荷边界与跨机两阶段幂等（P0-1 & R1 定稿）

为兼顾外部 API 极简性与 `HubRelay` §D 不变量（`hub_relay.rs:200` 只改写响应 `result.channel`，绝不修改传给它的 `req.params`），Hub 路由层针对上述 Worker 侧方法采用**专用协调逻辑**（不走泛化 `forward_to_worker`）：

1. **外部客户端只传 `session_id`（以及 `turn_cancel` 必带 `session_id + turn_id`）**：客户端无法在 `turn_start` / `turn_attach` / `session_close` 中伪造 `machine_id`、`profile_id`、`cwd`、`extra_dirs`、`native_session_id` 或 `mcp_servers`。
2. **Hub 查库鉴权、MCP 解析并组装内部 `agent._worker_*` 请求**：
   - Hub 先查 `redb::agent_sessions` 完成 `owner_principal_id`、`machine_id`、`allowed_agent_profiles` 校验；
   - 若目标 Profile 声明了 `mcp_refs`（通过 `agent._worker_profile_list` 缓存获取，缓存未命中时自动刷新），Hub 从现有 `store` 表的受保护命名空间 `system:mcp/<name>` 解析对应的 `McpServerSpec`（任一引用缺失则快速失败返回 `ErrorKind::NotFound`），打包进内部载荷；
   - Hub 构造内部 `RpcRequest`（方法名 `agent._worker_profile_list` / `agent._worker_active_turns` / `agent._worker_session_fork` / `agent._worker_session_close` / `agent._worker_turn_start` / `agent._worker_turn_attach` / `agent._worker_turn_cancel`），将权威会话上下文（`profile_id`、`cwd`、`extra_dirs`、`native_session_id`、会话级 `model`/`access`、`mcp_servers`、Hub 生成的 `turn_id` 及可选 `(principal_id, idempotency_key)` 等）显式打包交给 `HubRelay::forward_rpc(session, &machine_id, worker_req)`；
   - `HubRelay::is_cross_machine_stream_method` 注册 `"agent._worker_turn_attach"`（而 `router.rs:559` 的非 Framed 拦截表显式覆盖 `"agent.turn_attach"`），完整复用 `HubRelay` 既有的 `result.channel` 重写、早期帧暂存与 `256 KiB` 静态预留机制。
3. **跨机两阶段写幂等（`agent.turn_start` & `agent.session_fork`，R1 定稿）**：
   - 现有 `router.rs:576-626` 的 `HUB_IDEMPOTENT_METHODS` 仅对 Hub 本地单事务写生效，**不会**在调用 Worker 前预查 `IDEMPOTENCY_KEYS`；
   - 因此对 `agent.turn_start` 和 `agent.session_fork` 采用两阶段防重机制：
     1. **Hub 转发前预查**：拿到 `in_progress_idem` 内存锁后，先调用 `storage.get_idempotency(principal_id, method, key)`；若已存在未过期记录，参数哈希一致直接重放原响应，参数哈希不一致返回 `ErrorKind::Conflict`，**不转发 Worker**；
     2. **Worker 留存期去重**：内部载荷 `agent._worker_turn_start` / `agent._worker_session_fork` 透传 `(principal_id, idempotency_key)`；Worker 在内存留存期（与 `agent_turn_retention_s` 一致）内按 `(session_id, principal_id, idempotency_key)` 记忆已受理的 `turn_id` / `ForkSessionResult`。即使 Worker 已启动但回包或 Hub 写盘前断连，客户端携同一 `idempotency_key` 重试时，Worker 直接返回原 `turn_id` / `ForkSessionResult` 而非误开第二轮或报 `Busy`；
     3. **Hub 成功提交**：收到 Worker 成功响应后，`turn_start` 通过 `StorageCommand::RecordIdempotencyOnly` 提交幂等记录（并刷新 Hub 内存 `active_turn` 摘要）；`session_fork` 通过 `UpsertAgentSession` 在同事务原子落盘新会话与幂等记录。
4. **安全隔离**：`HubPolicyEngine::check_method_allowed` 在 `if principal.is_admin()` **之前**硬拒绝任何外部主体直接调用以 `agent._worker_` 开头的 RPC 方法；`agent._worker_*` 不纳入公开 OpenRPC 文档，仅在 `WorkerRuntime` 接收（Standalone 本地测试与 `--via` 直连同样复用同一套内部载荷结构）。

### 3.4 核心协议 DTO 定义

```rust
/// 权限级别（受 Worker 本地 profile.max_access 硬截断）
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum AgentAccessLevel {
    ReadOnly,
    Workspace,
    Full,
}

/// 权限审批模式
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ApprovalMode {
    /// 仅按 Worker 本地策略与 access_level 自动裁决（无头 / InboxBridge 固定模式）
    Policy,
    /// 通过 Ch >= 1 实时转发客户端确认，超时自动拒绝（类 Zed）
    Interactive,
    /// 默认：SandboxGuard 兜底 + 窄只读白名单(read/search 且路径合法)自动放行 + 其余转 Interactive
    #[default]
    Hybrid,
}

/// Worker 上报的单个 Agent Profile 信息（绝不泄露凭据或本地敏感环境变量）
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentProfileInfo {
    pub profile_id: String,
    pub kind: String,                         // "acp" | "native" | "template"
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preset: Option<String>,
    pub max_access: AgentAccessLevel,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_model: Option<String>,
    /// 该 Profile 允许从 Hub `store` (`system:mcp/*`) 引用的命名 MCP 列表（仅名称，不含凭据）
    #[serde(default)]
    pub mcp_refs: Vec<String>,
    pub available: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    pub capabilities: AgentHarnessCapabilities,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentProfileListParams {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub machine: Option<String>,              // Standalone 模式缺省为 "local"
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentProfileListResult {
    pub machine_id: String,
    pub items: Vec<AgentProfileInfo>,
}

/// 命名 MCP Server 定义（存于 Hub `store` 命名空间 `system:mcp/<name>` 或 Worker 本地 Profile 静态覆盖）
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "transport", rename_all = "snake_case")]
pub enum McpServerSpec {
    Stdio {
        name: String,
        command: String,
        #[serde(default)]
        args: Vec<String>,
        #[serde(default)]
        env: BTreeMap<String, String>,
    },
    Http {
        name: String,
        url: String,
        #[serde(default)]
        headers: BTreeMap<String, String>,
    },
    Sse {
        name: String,
        url: String,
        #[serde(default)]
        headers: BTreeMap<String, String>,
    },
}

/// 会话与 Turn 生命周期枚举
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum AgentSessionState {
    Active,
    Closed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum AgentTurnState {
    Running,
    WaitingPermission,
    Completed,
    Cancelled,
    Failed,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentHarnessCapabilities {
    pub supports_sessions: bool,
    pub supports_resume: bool,
    pub supports_load: bool,
    pub supports_fork: bool,
    pub supports_http_mcp: bool,
    pub supports_interactive_permission: bool,
    pub supports_streaming_delta: bool,
    pub supports_resource_link: bool,
    pub supports_image_prompt: bool,
}

/// ACP 协商得到的模型/模式/通用配置元数据（随 `session_bound` 透传给前端 UI）
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentModelOption {
    pub model_id: String,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentModelState {
    pub current_model_id: String,
    #[serde(default)]
    pub available_models: Vec<AgentModelOption>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentModeOption {
    pub id: String,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentModeState {
    pub current_mode_id: String,
    #[serde(default)]
    pub available_modes: Vec<AgentModeOption>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentConfigOptionValue {
    pub value: String,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentConfigOption {
    pub id: String,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub category: Option<String>,             // e.g. "model", "thought_level", "mode"
    pub current_value: String,
    #[serde(default)]
    pub options: Vec<AgentConfigOptionValue>,
}

/// Hub 持久化的会话元索引记录（读取时实时叠加 Hub 零落盘内存中的活跃 Turn 摘要）
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentSessionRecord {
    pub session_id: String,                   // "ags_<ulid>"
    pub owner_principal_id: String,
    pub machine_id: String,
    pub profile_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bound_agent_id: Option<String>,       // 可选关联逻辑 agent_id
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub forked_from_session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_session_id: Option<String>,    // 后端真实 sessionId，用于 resume/load/fork
    /// 工作目录（`session_open` 可省略；首轮 `turn_start` 由 Worker 回落 `default_cwd()` 并回写规范路径）
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    #[serde(default)]
    pub extra_dirs: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    pub access: AgentAccessLevel,             // 默认 Workspace，Worker 侧受 profile.max_access 硬截断
    pub state: AgentSessionState,             // Active | Closed
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
    pub created_at_ms: u64,
    pub updated_at_ms: u64,
    /// 以下三字段为 Hub 零落盘内存叠加态（供前端刷新/换端重连发现可 attach 的 turn_id，不写入 redb）
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_turn_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_turn_state: Option<AgentTurnState>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_turn_id: Option<String>,
}

/// `agent.session_open` 请求参数（纯 Hub 校验+落盘，不要求 Worker 在线）
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentSessionOpenParams {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub machine: Option<String>,              // Standalone 模式缺省为 "local"
    pub profile_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,                  // 省略时由 Worker 在首轮 turn_start 回落 default_cwd()
    #[serde(default)]
    pub extra_dirs: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub access: Option<AgentAccessLevel>,     // 省略默认 Workspace
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bound_agent_id: Option<String>,       // 若指定则校验存在且调用方为 owner / admin / allowed_pollers
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_session_id: Option<String>,    // 可选导入已有后端会话 ID
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentSessionGetParams {
    pub session_id: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentSessionListParams {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub machine_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bound_agent_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<AgentSessionState>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentSessionListResult {
    pub items: Vec<AgentSessionRecord>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentSessionCloseParams {
    pub session_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentSessionCloseResult {
    pub closed: bool,
}

/// `agent.session_fork` 请求参数（P0-3 定稿：独立即时 Fork RPC）
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentSessionForkParams {
    pub from_session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub access: Option<AgentAccessLevel>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub labels: Option<BTreeMap<String, String>>,
}

/// Prompt 内容块（P0-4 & OQ-2 定稿）
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum AgentPromptBlock {
    Text { text: String },
    /// 引用目标 Worker 上已落盘于 `machine_allowed_roots` 内的文件（如经 `filesystem.upload_begin` 上传）
    LocalFile {
        path: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        mime_type: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        name: Option<String>,
    },
}

/// `agent.turn_start` 请求参数（Ch 0 幂等提交，不含 `fork`）
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentTurnStartParams {
    pub session_id: String,
    pub prompt: Vec<AgentPromptBlock>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<String>,
    #[serde(default)]
    pub config_overrides: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub access: Option<AgentAccessLevel>,
    #[serde(default)]
    pub approval_mode: ApprovalMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub permission_timeout_ms: Option<u64>,   // Interactive 审批等待超时（默认 120_000ms）
}

/// `agent.turn_start` 响应（可安全通过 `redb::idempotency_keys` 重放）
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentTurnStartResult {
    pub turn_id: String,                      // "agt_<ulid>"，由 Hub 生成
    pub session_id: String,
    pub state: AgentTurnState,                // Running
}

/// `agent.turn_attach` 请求参数（仅 Framed，支持断连重连续传）
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentTurnAttachParams {
    pub session_id: String,
    pub turn_id: String,
    /// 断点续传游标：仅重放 `seq > after_seq` 的事件；省略或 0 表示从缓冲最早事件重放
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after_seq: Option<u64>,
}

/// `agent.turn_attach` 响应（建立 `Ch >= 1` 双向流）
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentTurnAttachResult {
    pub channel: u32,
    pub turn_id: String,
    pub session_id: String,
    pub state: AgentTurnState,
}

/// `agent.turn_cancel` 请求参数（P0-1 定稿：强制同时携带 `session_id` + `turn_id`）
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentTurnCancelParams {
    pub session_id: String,
    pub turn_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}
```

### 3.5 可重连双向流协议（`agent.turn_attach`）与 `HubRelay` 接入

`agent.turn_attach`（转发层方法名 `agent._worker_turn_attach`）加入 `crates/sheepcote-runtime/src/hub_relay.rs:28-36` 的 `is_cross_machine_stream_method`（成为第 5 个跨机流方法），直接复用 `HubRelay` 的 **信道重写、`256 KiB` 静态预留、逐跳 `Credit` 流控与早期帧暂存**机制：

1. **帧编码与 `48 KiB` 安全预算（P0-5 定稿）**：
   - 每帧 `FrameKind::Data` 承载**恰好 1 条完整 JSON 消息**（与 `events.subscribe` 保持一致），受 `MAX_STREAM_FRAME_LEN = 64 KiB`（`frame.rs:19`）硬上限约束；
   - Worker 侧对单条下行事件施加 **`<= 48 KiB` 序列化安全预算**（预留 `16 KiB` 给 JSON 转义与 envelope 开销）：
     - `text_delta` / `thought_delta` 超过 `32 KiB` 时，按 **UTF-8 字符边界拆分为多条连续事件帧**，正文零丢失；
     - `tool_call` 的 `input_summary` / `output_summary` / `diff` 分别限制在 `<= 12 KiB`，超长按 UTF-8 边界截断并附带 `truncated: true` + `original_bytes`；
     - `turn_completed` 的 `final_text` 在 Worker 内存 `TurnOutcome` 保留全文（供 `InboxBridge` 使用），发往 Framed 通道时若超 `32 KiB` 则截断并置 `final_text_truncated: true`（客户端已通过 `text_delta` 收到全文）。
2. **下行帧（Worker → Client，`FrameKind::Data`）**：序列化为带单调序号的 `AgentTurnStreamEnvelope { seq: u64, timestamp_ms: u64, event: AgentTurnStreamEvent }`：
   - `events_truncated { dropped_before_seq }`（仅当 `after_seq` 落后于缓冲最早序号时首帧发出）
   - `phase_changed`（`spawning` / `initializing` / `resuming` / `connecting_tools` / `waiting`）
   - `session_bound`（携带 `native_session_id`、`capabilities`、以及 ACP 协商出的 **`models: Option<AgentModelState>`**、**`modes: Option<AgentModeState>`**、**`config_options: Vec<AgentConfigOption>`** 供前端 UI 渲染模型/思考等级/模式选择器）
   - `text_delta` / `thought_delta`（实时流式增量）
   - `tool_call`（`tool_call_id`、`kind`、`title`、`status`、`locations`、`input_summary`、`output_summary`、`diff`、`truncated`）
   - `plan_updated`（步骤列表）
   - `permission_requested`（`request_id`、`tool_call_id`、`title`、`kind`、`locations`、`options`）
   - `permission_resolved`（`request_id`、`decision`、`decided_by`）
   - `usage_reported`（均为可选：`input_tokens`、`output_tokens`、`cache_read_tokens`、`cache_write_tokens`、`cost_usd`、`context_used`、`context_size`；同时兼容单轮 Token/Cost 与上下文窗口占用如 `pi-acp` 的 `{ used, size }`）
   - `warning`
   - `turn_completed`（终态摘要：`native_session_id`、`stop_reason`、`final_text`、`final_text_truncated`、`usage`、`duration_ms`、`refused_actions`）
3. **上行帧（Client → Worker，`FrameKind::Data`）**：序列化为 `AgentTurnClientFrame`：
   - `permission_response { request_id, option_id?, allow?, remember? }`：
     - **优先级与语义（R5 定稿）**：若携带 `option_id`，严格对照该未决请求下发的 `options` 列表校验并直传 ACP（原生兼容 `pi-acp` Extension UI 的多选 `select`/`confirm`）；若省略 `option_id`，则按 `(allow.unwrap_or(false), remember.unwrap_or(false))` 映射到 ACP 选项类别（`allow_always`→回落 `allow_once`；`reject_always`→回落 `reject_once`）；
     - `remember: true` **仅映射 ACP 原生 `*_always` 选项**，不在 Worker 侧另建会话级记忆规则缓存（避免跨 Agent 语义漂移且确保 `SandboxGuardBroker` 永不被绕过）；
     - 若客户端发送畸形 JSON、未知/已过期 `request_id` 或不在待决列表中的 `option_id`，Worker 写入一条 `warning` 事件并忽略该帧，**绝不中断或杀死当前 Turn**。
   - `cancel { reason?: String }`
4. **可重连、抢占接管与关闭语义（P0-2 方案 B 核心不变量）**：
   - **客户端断连 ≠ 取消 Turn**：当客户端关闭 `Ch >= 1` 或网络断连时，`HubRelay` 向 Worker 发送 `FrameKind::Close`，Worker **仅卸载该 attach 订阅者（detach）**，后台 Turn 继续执行，事件照常追加进 `TurnEventLog`；
   - **单活跃订阅抢占接管（Takeover）**：同一 `(session_id, turn_id)` 收到新的 `agent.turn_attach` 时，新连接立即接管事件流与交互式审批权；若存在旧 attach 通道，Worker 向旧通道发送 `ClosePayload { code: Conflict, reason: "superseded by new attach" }` 并卸载旧通道，确保弱网重连零冲突、同一时刻最多 1 个审批者；
   - **未决权限请求续接**：若重连接管时存在尚未裁决的 `permission_requested`（仍在 `permission_timeout_ms` 内），新连接经 `after_seq` 补发（或当 `after_seq` 已越过该 `permission_requested` 时主动重推未决提示）即可立即回复 `permission_response` 恢复执行；
   - **防失控兜底**：Turn 真正终止的路径包括：（a）正常完成；（b）显式 `agent.turn_cancel` 或上行 `Cancel` 帧；（c）`agent.session_close` / Worker 关停；（d）等待权限超时（无人 attach 或用户未响应超过 `permission_timeout_ms` 则自动拒绝）；（e）超过可配 `agent_max_turn_duration_s`（默认 `1800s`）或 `agent_detach_grace_s`（可选无订阅者兜底超时，默认 `0` 表示仅受 `max_turn_duration_s` 和 `permission_timeout_ms` 约束）；
   - **Worker → Client 关闭**：发送完 `turn_completed`（或终态错误）后发送 `FrameKind::Close`；若 Turn 已结束但在 `agent_turn_retention_s`（默认 `300s`）内收到延迟 `turn_attach`，仍会重放缓冲事件并发送 `FrameKind::Close` 正常收尾。
5. **Hub 侧元数据回写、`--via` 对等同步与活跃 Turn 对账（P1-1 & R4 定稿）**：
   - Worker 统一 `TerminalService` 与 `HarnessManager` 的 `WorkerEvent` 上报回调（`router.rs:1606`）：在 **`session_bound` 阶段**（远早于 `turn_completed`）以及 Turn 状态变更/终态时，发出 `WorkerEvent::AgentSessionUpdated { session_id, native_session_id, resolved_cwd? }` / `WorkerEvent::AgentTurnStateChanged { session_id, turn_id, state, stop_reason? }`（反向隧道/Standalone 走 Ch 0 `events.emit`，同时推向 `local_event_tx` 供 `--via` 桥接）；
   - **`--via` 与反向隧道统一归口**：`machine.rs:141-161` 的 `--via` 事件桥接扩展订阅 `scopes: ["terminal", "agent"]`，与 `events.rs` 的 `handle_emit` 共同调用 Hub 侧统一的 `apply_worker_event(machine_id, event, trace_id)`：
     - 原子更新 `redb::agent_sessions`（严格校验 `record.machine_id == 来源隧道绑定的 machine_id` 且 `record.state == Active`，防止跨节点篡改或复活已关闭会话）；
     - 同步更新 Hub 零落盘内存中的 `active_turn_id` / `active_turn_state` / `last_turn_id` 叠加态，并按归属权发布到 `EventBus`；
   - **Worker 重启与网络闪断区分对账**：在 `machine.register_tunnel` 参数中新增可选字段 `#[serde(default)] active_turn_ids: Vec<String>`（向后兼容 Schema），并在 `--via` `on_connected` 回调中调用内部 `agent._worker_active_turns` 获取 Worker 实况；网络闪断重连时正在运行的 Turn 保持活跃不误清，Worker 进程重启后重连则自动清理 Hub 内存中已失效的 `active_turn` 残留；
   - 为兜底 `events.emit` 异步落盘的极短窗口，Worker 的 `AcpHarness` 连接池也按 `session_id` 记住已加载的 `native_session_id`：若连续下一轮 Hub 下发 `None` 但连接池仍命中同 `session_id` 的健康连接，保持会话连续不误开新会话。

### 3.6 `EventBus` 低频摘要事件

**严禁把高频 `text_delta` / `thought_delta` 写入全局 `EventBus`**（避免撑爆 16,384 条 / 32 MiB 环形缓冲并污染其他订阅者）。

在 `EventPayload`（归属现有 `EventScope::Agent`）仅增量追加 2 个低频生命周期事件，且在 `HubPolicyEngine::is_event_visible`（`security.rs:175`）中新增 `lookup_session_owner` 回调按 `owner_principal_id` 严格过滤可见性：

- `AgentSessionChanged { machine_id, session_id, profile_id, state, native_session_id? }`
- `AgentTurnStateChanged { machine_id, session_id, turn_id, state: Running | WaitingPermission | Completed | Cancelled | Failed, stop_reason? }`

---

## 4. 内部抽象设计：Worker 侧 `Harness` Trait 与 `HarnessManager`

新增内部模块 `crates/sheepcote-runtime/src/harness/`：

```text
crates/sheepcote-runtime/src/harness/
├── mod.rs           # Harness trait、TurnRequest/Outcome/Event、ForkSessionRequest、HarnessError
├── manager.rs       # HarnessManager（白名单、沙箱前置、每会话锁、TurnEventLog、取消表、并发上限、热重载）
├── event_log.rs     # TurnEventLog（单调 seq、有界内存环、Delta 合并、独立 stream_pump 背压解耦）
├── permission.rs    # PermissionBroker（SandboxGuard + Policy + Interactive 三层组合，支持 attach 抢占续接）
├── bridge.rs        # 可选 InboxBridge（把 inbox.poll 接入同一 HarnessManager）
└── acp/
    ├── mod.rs       # AcpHarness 实现（含 run_turn 与 fork_session）
    ├── codec.rs     # NDJSON JSON-RPC 2.0 双向连接 + 非阻塞事件分发 + stderr 尾缓冲
    ├── pool.rs      # launch_key 进程池、空闲回收、retiring 排空、污染销毁
    ├── mapper.rs    # ACP session/update -> AgentTurnStreamEvent 归一化、48KiB 切片/截断与 final_text 聚合
    └── presets.rs   # 内置 ACP Presets（第一期标杆 pi，后续扩展 gemini / opencode / cursor / kiro 等）
```

### 4.1 为什么以 `run_turn` + 可选 `fork_session` 作为 `Harness` Trait 边界

不同 Agent 后端的底层生命周期差异极大：
- **ACP**：常驻子进程 + 双向 JSON-RPC 连接池 + `session/fork|resume|load|new` + `session/prompt`；
- **Claude Code 原生 CLI**：预热双向 `stream-json` 进程（单 Turn 后即毁）或单次 `claude -p --resume` / `--fork-session`；
- **普通 Template CLI**：纯无状态单次命令执行（不支持 fork）。

将核心 Trait 收敛为 **`run_turn(...)`** 加上带默认 `Unsupported` 实现的 **`fork_session(...)`**：
- `AcpHarness` 在内部透明维护 `launch_key` 连接池和已加载会话状态，并原生支持 `agent.session_fork` 的即时校验；
- 未来接入 `ClaudeHarness` / `TemplateHarness` 时无需修改上层 `HarnessManager`、`TurnEventLog`、Framed 推流或 `InboxBridge` 一行代码。

### 4.2 核心 Trait 与协作接口

```rust
/// 标准化单轮执行输入（均已完成 WorkerLocalSandbox 校验与截断）
pub struct TurnRequest {
    pub turn_id: String,
    pub session_id: String,
    pub native_session_id: Option<String>,
    pub prompt: Vec<ResolvedPromptBlock>,      // LocalFile 已通过 validate_path 校验
    pub cwd: PathBuf,
    pub extra_dirs: Vec<PathBuf>,
    pub model: Option<String>,
    pub effort: Option<String>,
    pub mode: Option<String>,
    pub config_overrides: BTreeMap<String, String>,
    pub access: AgentAccessLevel,              // 已做 min(requested, profile.max_access)
    pub env: BTreeMap<String, String>,         // 已过 strip_env_prefixes 与嵌套变量清理
    pub mcp_servers: Vec<McpServerSpec>,       // 凭据仅在内存中参与哈希，禁止写入日志
}

/// 即时 Fork 输入（供 `agent.session_fork` 使用）
pub struct ForkSessionRequest {
    pub new_session_id: String,
    pub from_native_session_id: String,
    pub cwd: PathBuf,
    pub extra_dirs: Vec<PathBuf>,
    pub model: Option<String>,
    pub access: AgentAccessLevel,
    pub env: BTreeMap<String, String>,
    pub mcp_servers: Vec<McpServerSpec>,
}

pub struct ForkSessionResult {
    pub native_session_id: String,
    pub capabilities: AgentHarnessCapabilities,
    pub models: Option<AgentModelState>,
    pub modes: Option<AgentModeState>,
    pub config_options: Vec<AgentConfigOption>,
}

/// 事件下行接口（非阻塞写入 TurnEventLog 或 Inbox 收集器，绝不直接阻塞在网络 I/O 上）
#[async_trait]
pub trait TurnEventSink: Send + Sync {
    async fn emit(&self, event: AgentTurnStreamEvent);
}

/// 权限审批反转接口（处理 ACP `session/request_permission` 等）
#[async_trait]
pub trait PermissionBroker: Send + Sync {
    async fn decide(
        &self,
        prompt: PermissionPrompt,
        cancel: CancellationToken,
    ) -> PermissionDecision;
}

/// 预留 Phase 4 Host 回调桥接（MVP 全部为 None；对应 ACP 的 `fs/*` 与 `terminal/*` 能力）
#[derive(Clone, Default)]
pub struct HostBridges {
    pub filesystem: Option<Arc<dyn HarnessFilesystemBridge>>,
    pub terminal: Option<Arc<dyn HarnessTerminalBridge>>,
}

/// 统一 Agent 执行后端抽象
#[async_trait]
pub trait Harness: Send + Sync {
    fn profile_id(&self) -> &str;
    fn kind(&self) -> HarnessKind;

    /// 轻量可用性与版本探测（带 TTL 缓存，绝不在 `agent.profile_list` 热路径做 ACP initialize 握手）
    async fn probe(&self) -> AgentProfileInfo;

    /// 执行单个 Turn（内部负责进程复用、会话恢复、流式输出、优雅取消）
    async fn run_turn(
        &self,
        req: TurnRequest,
        cancel: CancellationToken,
        sink: Arc<dyn TurnEventSink>,
        permissions: Arc<dyn PermissionBroker>,
        bridges: HostBridges,
    ) -> Result<TurnOutcome, HarnessError>;

    /// 即时分叉会话（对应 `agent.session_fork`，默认返回 Unsupported）
    async fn fork_session(
        &self,
        _req: ForkSessionRequest,
    ) -> Result<ForkSessionResult, HarnessError> {
        Err(HarnessError::Unsupported("session fork not supported by this harness".into()))
    }

    /// 主动释放某个逻辑会话在连接池中的常驻进程（对应 `agent.session_close`）
    async fn close_session(&self, session_id: &str);

    /// 配置热重载或 Worker 停止时标记旧连接 retiring 并优雅回收
    async fn shutdown(&self);
}
```

### 4.3 `HarnessManager`、`TurnEventLog` 与背压解耦治理

所有跨后端共性治理集中在 `HarnessManager` 与 `TurnEventLog`：

1. **静态 Profile 注册表、热重载与进程停机回收（P1-2 定稿）**：
   - 启动时从 `WorkerConfig.agent_profiles` 构建注册表，拒绝任何未在本地声明的 `profile_id`（静态 Profile 作为独立管理员白名单，不要求把 Agent 自身二进制重复写入 `worker.allowed_exec_prefixes`）；
   - `probe()` 仅做可执行文件存在性解析与带 `60s` TTL 缓存的轻量探测（**不依赖 `--version` 参数输出**，例如 `pi-acp --version` 静默退出无输出；真实 `version` 与精确 `capabilities` 在首次 `initialize` 握手的 `agentInfo` / `agentCapabilities` 中自动回填缓存），绝不在 `agent.profile_list`（`Immediate` tier）上拉起子进程握手；
   - `WorkerRuntime::apply_reloaded_config`（`router.rs:1693`）热重载修改 `agent_profiles` / `strip_env_prefixes` / `machine_allowed_roots` 时：活跃中的 Turn 允许跑完但标记为 `retiring`（结束后销毁不放回池），被移除的 `profile_id` 立即拒绝新 Turn 并回收空闲连接；
   - `WorkerLifecycleGuard::shutdown_all`（`router.rs:1489`）关停时必须同步调用 `harness_manager.shutdown()`，确保进程组内所有 ACP 常驻进程（含 `pi-acp` 与 `pi --mode rpc`）在 Worker 退出时一并回收。
2. **沙箱前置校验与 Hub 下发 MCP 硬防线（R6 定稿）**：
   - 使用 `WorkerLocalSandbox::validate_path` 校验 `cwd`（若会话 `cwd` 为 `None` 则自动调用 `sandbox.default_cwd()` 并随 `AgentSessionUpdated` 回写规范路径）、`extra_dirs` 与每个 `AgentPromptBlock::LocalFile.path`（不可越出 `machine_allowed_roots`）；
   - 使用 `WorkerLocalSandbox::build_child_env` 过滤 `strip_env_prefixes` 并清理嵌套变量；
   - 权限硬截断：`effective_access = min(req.access, profile.max_access)`；
   - **MCP 白名单与命令双校验**：Worker 仅接受名称位于本地 `profile.mcp_refs` 内的 Hub 下发项（本地 `[worker.agent_profiles.<id>.mcp_servers]` 静态定义可按同名覆盖/追加）；任何由 Hub 下发的 `McpServerSpec::Stdio` 必须无条件通过 `WorkerLocalSandbox::validate_exec`（`allowed_exec_prefixes`）校验并过滤 `strip_env_prefixes`，彻底堵死被攻陷 Hub 借 MCP 绕过执行白名单的路径。
3. **每会话 Turn 串行锁、幂等去重与全局并发限额**：
   - `session_locks` 保证同一 `session_id` 同一时刻最多执行 1 个 Turn（或 `fork_session`），冲突返回 `ErrorKind::Busy`；
   - Worker 内存维护与 `agent_turn_retention_s` 对齐的 `(session_id, principal_id, idempotency_key) -> { turn_id | ForkSessionResult }` 去重表，兜底两阶段回包/落盘丢失后的客户端重试；
   - `tokio::sync::Semaphore` 约束 `worker.max_concurrent_agent_turns`（默认 `8`），超限返回 `ErrorKind::Busy` + `retry_after_ms`。
4. **独立 `TurnEventLog` + `stream_pump` 背压解耦与全局总缓冲上限（P0-5 & R7 定稿）**：
   - 每个 Turn 拥有一个有界 `TurnEventLog`（默认容量 `agent_turn_event_buffer = "1MiB"` / `2048` 条，分配单调 `seq: 1, 2, ...`）：
     - `AcpConn` stdout 读循环调用 `TurnEventSink::emit` 时**只向 `TurnEventLog` 做纯内存写入并唤醒通知，永不等待网络 credit**，彻底杜绝因慢客户端耗尽 `256 KiB` credit 而饿死 `session/request_permission` 或 `session/prompt` 响应的死锁；
     - 队列接近上限时：优先在尾部**原地合并相邻的 `text_delta` / `thought_delta`**（上限 `32 KiB`）；仍超限时按 FIFO 淘汰最早的非关键增量事件（保留 `session_bound`、`permission_*`、`turn_completed` 等关键控制事件），并推进 `earliest_seq`；
   - 每次 `agent.turn_attach` 为该连接启动独立 `stream_pump` 协程，从 `TurnEventLog` 按 `after_seq` 顺序读取并调用 `session.send_frame_paced`（受 `HubRelay` 逐跳 `Credit` 背压）；
   - 若慢消费导致 `stream_pump` 落后超过 `agent_attach_stall_timeout_s`（默认 `30s`），仅断开该慢 attach 通道（`ClosePayload { code: QuotaExceeded, reason: "slow consumer" }`），不杀死后台 Turn，客户端恢复网络后可再次 `turn_attach` 续传。
   - Turn 结束后，`TurnEventLog` 在 Worker 内存中保留 `agent_turn_retention_s`（默认 `300s`），并受单 Worker 全局总预算 **`agent_total_event_buffer = "32MiB"`** 约束——超限时优先淘汰最早进入留存态的已结束 Turn 日志（不驱逐仍在运行中的 Turn），供延迟或重连的客户端拉取终态结果。

### 4.4 `PermissionBroker` 三层装饰器组合（OQ-3 定稿）

```text
ACP session/request_permission
        │
        ▼
[1. SandboxGuardBroker]  ── 已知 locations 越出 machine_allowed_roots 或 ReadOnly 态非只读 kind？ ──是──► 硬拒 (SandboxDenied)
        │ 否
        ▼
[2. Mode Router]
   ├── Policy 模式 ─────────► [PolicyPermissionBroker] 按 AccessLevel 自动选 allow_once / reject_once
   ├── Interactive 模式 ────► [InteractivePermissionBroker] 写入 permission_requested 到 TurnEventLog -> 等待当前活跃 attach 回复(带超时)
   └── Hybrid 模式 (默认) ──► 仅当 kind ∈ {read, search} 且 locations 非空且全部通过 validate_path 校验时自动 allow_once；
                              其他所有情况（edit/delete/execute/fetch/unknown/空 locations）一律转 Interactive（超时自动拒绝）
```

**关键健壮性约束**：
- `InteractivePermissionBroker` 挂起等待时将 `(request_id, options, oneshot::Sender)` 注册到 Turn 状态对象上，同时 `tokio::select!` 监听 `cancel.cancelled()` 与 `permission_timeout_ms`（默认 `120s`）；
- 若在等待审批期间客户端断连并触发新的 `agent.turn_attach` 抢占接管，挂起中的 `request_id` 仍然有效，新连接收到该未决 `permission_requested` 后回传 `permission_response` 即可直接唤醒 `oneshot` 继续执行；
- `PermissionResponse` 按 `option_id` 优先、`allow`/`remember` 兜底映射 ACP 原生选项；`remember: true` 仅选择 ACP 原生 `allow_always` / `reject_always`，Worker 侧**不额外缓存自动放行规则**，确保每条请求仍经 `SandboxGuardBroker` 兜底；
- 无论最终由哪一层做出决定，都向 `TurnEventLog` 写入 `permission_requested` + `permission_resolved` 事件，保证全过程可审计、可回放。

---

## 5. 核心后端实现设计

### 5.1 `AcpHarness`（通用 ACP Client + 内置 Presets）

#### 5.1.1 通信协议与进程组管理（`acp/codec.rs`）
- **传输与协商**：子进程 `stdin`/`stdout` 上的 NDJSON JSON-RPC 2.0。Worker 首发 ACP v2 `initialize`（`info` / `capabilities`），接受 Agent 直接协商为 v1；若旧适配器拒绝版本或参数、初始化超时或断开，销毁该进程，最多再用纯 v1 `initialize`（`clientInfo` / `clientCapabilities`）启动一次。不会因业务请求报错而换版本重放。
- **v2 会话**：`capabilities.session` 包含基础 `resume`；不调用 `session/load`，默认不请求历史回放。配置从 `configOptions[].configId` 读取，缺失且已声明支持时用 `session/options` 补齐。`session/set_config_option` 在顶层带 `type: "id" | "boolean"`。v2 不声明 `elicitation`，工具审批仍由原有权限代理处理。
- **v2 回合**：`session/prompt` 携带 `turn_id` 作为 `idempotencyKey`。`messageId` 只确认消息插入；须同时收到该回合的 `state_update(state=idle)` 才结束，二者顺序不限。v1 仍以 `session/prompt` 响应为准。
- **下行事件**：`state_updated` 是状态快照，`turn_completed` 仍是回合终点。`text_replaced` / `thought_replaced` 替换本回合已累计的正文 / 思考；`tool_call_content_chunk` 按 `tool_call_id` 追加文本或补丁。`terminal_output_chunk.data` 须逐帧解码 base64，`replace=true` 表示先清空该 `terminal_id` 的输出。`notice`、`compaction_update`、`compaction_summary_chunk` 和 `session_info_updated` 均不计入正文。
- **双向多路复用与无阻塞分发**：单条 `AcpConn` 同时处理三类报文：
  - `method != "" && id.is_some()`：Agent 反向发起的请求（`session/request_permission`、`fs/*`、`terminal/*`），**spawn 独立异步任务**处理并回写响应（绝不在读循环内 `await` 人工审批导致读循环卡死）；
  - `method != "" && id.is_none()`：Agent 通知（核心为 `session/update`），经 `mapper.rs` 归一化、切分/截断后直接写入内存 `TurnEventLog`；
  - `method == "" && id.is_some()`：匹配本地 `pending: HashMap<i64, oneshot::Sender<RpcMsg>>` 响应。
- **噪声与诊断隔离**：stdout 中无法解析为合法 JSON-RPC 对象的杂音日志行静默跳过；stderr 收集到有界环形缓冲（`32 KiB`），仅在启动或协议异常时附带于诊断错误信息中（且经过 MCP 凭据脱敏）。
- **跨平台进程树回收**：Unix 使用 `tokio::process::Command::process_group(0)` 独立进程组（超时强杀先向 `-pgid` 发 `SIGTERM` 等待 `2s`，再发 `SIGKILL`），Windows 使用 Job Object（`JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`），确保取消超时或 Worker 退出时不会遗留孤儿孙进程（如 `pi-acp` 拉起的 `pi --mode rpc`）。

#### 5.1.2 `launch_key` 连接池复用与退休排空（`acp/pool.rs`）
完整吸收 Myco 在生产中验证过的连接池不变量：

1. **复用键 `launch_key`（R3 收窄定稿：仅含进程启动与建连不变量）**：
   ```text
   launch_key = sha256(
       profile_id, resolved_args, canonical_cwd, sorted_effective_env,
       mcp_definitions_and_secrets, binary_canonical_path_size_mtime
   )
   ```
   进程池按 `(launch_key, session_id)` 索引，并记录已加载的 `native_session_id` 及上次下发的运行时选项快照：
   - **热切换零重启**：`model`、`effort`、`mode`、`config_overrides` 与 `PermissionBroker` 权限级别**不进入 `launch_key`**——对于通过 ACP `session/set_config_option` / `session/set_model` / `session/set_mode` 动态切换的后端（如 `pi-acp`、`opencode`），中途切换模型或思考等级直接复用热进程，绝不误触发重启与全量 `session/load` 重放；
   - **CLI 参数型 Preset 自动隔离**：对于把模型/目录/权限降权编入启动参数的 Preset（如 `gemini --acp -m {model} --include-directories {dir}`、`cursor-agent --model {model} acp` 或配置了 `access_args` 的 Profile），这些参数变更会自然体现在 `resolved_args` 中，自动生成新 `launch_key` 并安全重建进程；
   - 不同会话拥有独立进程，**并发 Turn 互不阻塞**；任何环境/目录/MCP/二进制变更产生新 `launch_key`（注：对 `npx` 等 wrapper 场景，二进制指纹为 best-effort，主要依赖 `sorted_effective_env` 与参数变更）。
2. **单 Writer 排空不变量**：
   当同一 `session_id` 的 `launch_key` 发生变化时，必须先优雅停止旧进程并等待其真正退出（`retiring` 集合跟踪），再启动新进程，防止两个进程并发写入底层 CLI 自己的本地会话文件/数据库。
3. **污染即销毁（Never Reuse Tainted）**：
   只要发生协议错误、取消宽限期超时、子进程异常退出或 `session/prompt` 发出后的协议中断，立即标记连接污染并彻底销毁，**绝不放回复用池，绝不自动重放已发出的 `session/prompt`**。
4. **空闲回收**：
   Turn 结束后若连接健康且 `users == 0`，启动空闲定时器（默认 `agent_idle_timeout_s = 120`），超时自动关闭释放内存与文件句柄。

#### 5.1.3 会话初始化、即时 Fork 与渐进式恢复状态机
1. **即时 `fork_session` 流程（对应 `agent.session_fork`）**：
   ```text
   1. 获取/启动目标 new_session_id 的 ACP 进程，完成 `initialize` 协商
   2. 校验 `agentCapabilities.sessionCapabilities.fork == true`（不支持立即返回 Unsupported）
   3. 调用 `session/fork` { sessionId: from_native_session_id, cwd, mcpServers }
   4. 严格校验返回的 `new_sid != from_native_session_id`（防假 fork 污染源会话）
   5. 记录该连接已绑定 `new_sid` 及返回的 `models / modes / configOptions`，返回 ForkSessionResult
   ```
2. **`run_turn` 确定性状态机**：
   ```text
   1. [新进程] 发送 `initialize` { protocolVersion: 1, clientCapabilities: {...}, clientInfo: { name: "sheepcote", version } }
      -> 记录 `agentCapabilities` (loadSession, sessionCapabilities.{resume, fork}, promptCapabilities.{embeddedContext, image}, mcpCapabilities.http)

   2. [会话绑定]
      ├── 若连接已加载同一 native_session_id（或本池记忆了该 session_id 的活跃 native_session_id）:
      │     直接复用，跳过 load/resume
      ├── 若连接未加载但存在 native_session_id:
      │     优先 `session/resume` (若声明支持)
      │       └─ 若返回 -32601 MethodNotFound 且支持 loadSession -> 回退 `session/load`
      │     否则若支持 loadSession -> `session/load`
      │     若认证错误 (-32000) / 连接断开 -> 立即失败并销毁连接
      │     若远端会话已丢失 -> 按配置回退 `session/new`（并发送 Warning 事件告知调用方）
      └── 全新会话:
            调用 `session/new` { cwd, mcpServers }

   3. [提取会话元数据 & 应用可选覆盖]
      -> 从 session/new|load|resume 响应提取初始 `models` / `modes` / `configOptions`
      -> 若本轮指定 `model` / `effort` / `mode` / `config_overrides` 且与该热连接当前已应用值不同：
         按能力依次调用 `session/set_config_option` / `session/set_model` / `session/set_mode`（不支持则发 Warning，不硬失败），并更新当前元数据快照（未变更时跳过冗余 RPC）

   4. 发送 `SessionBound` 事件（含 `native_session_id`、`capabilities`、`models`、`modes`、`config_options`）
      -> 同步通过统一的 `emit_worker_event` 上报 `WorkerEvent::AgentSessionUpdated { session_id, native_session_id, resolved_cwd }` 给 Hub 落盘（反向隧道走 `events.emit`，`--via` 走 `local_event_tx` 订阅桥接）
      -> 注意：**此时仍暂不开启 `agent_message_chunk` 归入 `final_text`**，以同时屏蔽 `session/load` 的历史重放与 `session/new` 后异步推送的启动横幅（如 `pi-acp` 的 `_meta.piAcp.startupInfo`）

   5. [构造 Prompt 块（OQ-2 & R7 定稿）]
      -> Text 块直接映射为 ACP `text` block
      -> LocalFile 块（已通过 validate_path）：
         - 若为图片 MIME 且 `promptCapabilities.image` 且文件大小 `<= worker.agent_max_image_bytes`（默认 `10MiB`）-> 编码为 ACP `image` block；若图片超过 `agent_max_image_bytes`，发送 `warning` 事件并退化为路径提示 `text` block
         - 否则若 `promptCapabilities.embeddedContext` / 支持 `resource_link` -> 发 `resource_link` (`file://...`)
         - 否则退化为明确路径描述的 `text` block，引导 Agent 按需读取

   6. 开启当前 Turn 流式映射（并按需过滤与 `startupInfo` 匹配的残留初始化横幅）后，发送 `session/prompt` { sessionId, prompt }
      ├── 正常完成 -> 聚合 final_text、usage、stopReason -> 写入 `turn_completed` -> 返回 TurnOutcome
      └── 收到 cancel.cancelled():
            -> 发送通知 `session/cancel` { sessionId }
            -> 等待 `agent_cancel_grace_s` (默认 10s) 让 Agent 保存当前轮次
            -> 超时则向进程组发 SIGTERM(2s)->SIGKILL 强杀并销毁污染连接
   ```

#### 5.1.4 ACP 事件映射（`acp/mapper.rs`）
将 ACP `session/update` 实时映射为 `AgentTurnStreamEvent`（同时执行 `48 KiB` 安全预算切片/截断）：

| ACP `sessionUpdate` | 映射后的 `AgentTurnStreamEvent` | 备注 |
| :--- | :--- | :--- |
| `agent_message_chunk` | `text_delta { text }` | `> 32 KiB` 按 UTF-8 边界拆帧，同时在内部缓冲拼接全文供 `TurnOutcome.final_text` |
| `agent_thought_chunk` | `thought_delta { text }` | `> 32 KiB` 按 UTF-8 边界拆帧 |
| `tool_call` / `tool_call_update` | `tool_call { ... }` | 按 `toolCallId` 合并增量字段，`input_summary`/`output_summary`/`diff` 各限 `12 KiB` 超限截断并标记 `truncated` |
| `plan` | `plan_updated { entries }` | 完整转发计划条目 |
| `usage_update` | `usage_reported { ... }` | 同时兼容上下文窗口占用（`used`/`size` -> `context_used`/`context_size`，如 `pi-acp`）与单轮 Token/Cost 字段 |
| `available_commands_update` / `config_option_update` / `current_mode_update` | 更新会话元数据快照（必要时发增量状态事件） | 供前端 UI 同步最新模式/配置状态 |
| `session/prompt` 响应 | `turn_completed { ... }` | 附带 `stopReason`、累计 `usage` 与受 `32 KiB` 上限保护的 `final_text`（`final_text_truncated`） |

#### 5.1.5 内置 ACP Presets（`acp/presets.rs`）
第一期默认内置 **`pi`（基于 `pi-acp`）** 与通用 `acp`，管理员在 `sheepcote.toml` 中只需配置 `preset = "pi"` 即可启用，支持 `binary` / `args` 覆盖及可选 `access_args` 降权映射：

| Preset 名称 | 默认命令构造 | 模型/思考等级指定方式 | 说明 |
| :--- | :--- | :--- | :--- |
| **`pi`（Phase 1 标杆）** | `pi-acp`（支持 `binary`/`args` 覆盖） | ACP `session/set_config_option` / `session/set_model` | **第一期主目标**：通过 `pi-acp` 桥接 `pi`（`--mode rpc`）提供标准 ACP stdio 服务 |
| `acp`（通用） | `<binary> <args...> <sub_args...>` | 可配 | 任意第三方 ACP Agent |
| `gemini`（后续验证） | `gemini --acp [-m {model}] [--include-directories {dir}]` | CLI 参数 | Gemini CLI 官方 ACP 模式 |
| `opencode`（后续验证） | `opencode acp` | ACP config / 默认 | OpenCode ACP 模式 |
| `cursor`（后续验证） | `cursor-agent [--model {model}] acp` | CLI 参数 + 尾置 `sub_args` | 支持选项在前、子命令 `acp` 在后 |
| `kiro`（后续验证） | `kiro-cli acp` | ACP config / 默认 | Kiro CLI ACP 模式 |

#### 5.1.6 第一期标杆：`Pi ACP (pi-acp)` 接入要点与实机抓包基线（`pi-acp@0.0.35` / `pi v1.7.0`）

经当前环境实机抓包（`initialize` + `session/new`）与 `pi-acp@0.0.35` 实现核对，已确认以下一手基线事实：

- **实测 `initialize` 能力矩阵**：
  - `agentInfo`：`{ name: "pi-acp", title: "pi ACP adapter", version: "0.0.35" }`；
  - `loadSession: true`（`session/load` 可用且会重放历史 `user_message_chunk` / `agent_message_chunk` / `toolResult`）；
  - `sessionCapabilities`: 仅声明 `{ list: {}, delete: {} }`，**未声明 `resume` 与 `fork`** → 会话恢复走 `session/load`，`agent.session_fork` 对 `pi-acp@0.0.35` 即时返回 `Unsupported`；
  - `mcpCapabilities`: `{ http: false, sse: false }` → 不向 `pi-acp` 透传 HTTP/SSE MCP；
  - `promptCapabilities`: `{ image: true, audio: false, embeddedContext: false }`（仅设置 `PI_ACP_ENABLE_EMBEDDED_CONTEXT=true` 时开启 `embeddedContext`）→ 图片附件走 ACP `image` block，非图片文件走 OQ-2 路径文本兜底。
- **实测 `session/new` 元数据与推送行为**：
  - 响应完整返回 `configOptions`（`id: "model"` / `category: "model"` 与 `id: "thought_level"` / `category: "thought_level"`）、`models`（`currentModelId` / `availableModels`）和 `modes`（`pi-acp` 将 `modes` 映射为思考等级 `off/minimal/low/medium/high`，`description` 可为 `null`）；
  - `session/new` 返回后的下一事件循环 tick，`pi-acp` 会异步推送一条 `agent_message_chunk`（内容与 `_meta.piAcp.startupInfo` 一致，包含版本与已加载扩展列表）、一条 `usage_update`（格式为 `{ used, size }` 上下文窗口占用）以及 `available_commands_update`；
  - `pi-acp` 内部在 `newSession` / `loadSession` 时调用 `closeAllExcept(sessionId)`（单进程仅维护 1 个活跃会话），与 `acp/pool.rs` 按 `(launch_key, session_id)` 每会话独立进程的池模型完全契合。

对应接入实现要点：

1. **启动与探测**：
   - 默认查找 `PATH` 中的 `pi-acp`（或 Profile 显式指定的 `binary`/`args`，如 `npx -y pi-acp`）；因 `pi-acp --version` 静默退出无输出，`probe()` 仅检查可执行文件存在性，真实版本（`0.0.35`）与精确 `capabilities` 在首次 `initialize` 响应后回填缓存；
   - 子进程工作目录严格设置为通过 `WorkerLocalSandbox::validate_path` 校验后的绝对路径 `cwd`（`pi-acp` 硬性要求 `cwd` 必须为绝对路径）。
2. **环境变量边界**：
   - `strip_env_prefixes` 仅清理 Sheepcote 自身敏感变量（如 `SHEEPCOTE_`），保留 `pi` 正常认证与配置所需的 `PI_CODING_AGENT_DIR`、`PI_CODING_AGENT_SESSION_DIR`、`PI_OFFLINE`、`PI_ACP_*` 及各模型 Provider API Key 环境变量；
   - 整个过滤后的 `sorted_effective_env` 均参与 `launch_key` 哈希（但不写入日志），切换 `PI_*` 或 Provider Key 时自动隔离进程池。
3. **启动横幅过滤与元数据透传**：
   - 将 `session/new|load` 返回的 `models`、`modes`、`configOptions` 归一化后随 `session_bound` 透传给前端 UI；
   - 严格过滤 `session/prompt` 发出之前及与 `_meta.piAcp.startupInfo` 匹配的异步 `agent_message_chunk`，避免版本/扩展横幅污染首轮 `TurnOutcome.final_text`。
4. **流式事件、权限实况与子进程树回收**：
   - 完整承接 `pi-acp` 吐出的 `agent_message_chunk`、`agent_thought_chunk`、`tool_call` / `tool_call_update`、`plan`、`usage_update`（映射 `used`/`size` 到 `context_used`/`context_size`）；
   - 取消 Turn 时先向 `pi-acp` 发 `session/cancel` 等待 `agent_cancel_grace_s`，超时通过独立进程组向 `-pgid` 发送 `SIGTERM` → `SIGKILL`，确保 `pi-acp` 与其派生的 `pi --mode rpc` 一并回收，无孤儿进程残留；
   - **实测权限边界（印证 P0-6）**：`pi-acp@0.0.35` **不会**在内置 `read`/`bash`/`edit`/`write` 工具前发起 `session/request_permission`，仅在 Pi Extension 触发交互式 UI（`select` / `confirm`）时发 `session/request_permission`（`toolCall.kind = "other"`、`locations` 为空）。因此 `pi-acp` 的协作审批实机断言以 Extension UI 回调为准，通用越界路径/`ReadOnly` 硬拒不变量由 Mock ACP 单测严格覆盖。

#### 5.1.7 `fs/*` 与 `terminal/*` Host 回调的演进策略
- **MVP（Phase 1–3）**：`initialize` 中 `clientCapabilities` 不宣称 `fs` 和 `terminal`，收到回调返回 `-32601 MethodNotFound`（同 Myco 策略），最大化跨 Agent 兼容性。
- **二期增强（Phase 4）**：当 Profile 配置 `enable_host_bridges = true` 时，注入 `HostBridges`：
  - `fs/read_text_file`、`fs/write_text_file` → 桥接到 Worker 现有 `FilesystemService`（自动享有 `machine_allowed_roots` 校验与审计）；
  - `terminal/create`、`terminal/output`、`terminal/wait_for_exit`、`terminal/kill` → 桥接到 Worker 现有 `TerminalService`（Agent 执行的命令可被人类通过 `terminal.attach` 实时旁观甚至接管）。

---

### 5.2 可选原生 `ClaudeHarness` 扩展蓝图（Phase 4 预留验证）

为验证本 `Harness` Trait 抽象的完备性，此处列出未来接入原始 Claude Code（参考 Myco `internal/harness/claude/`）的映射关系，证明无需改动上层任何接口：

- **执行通道**：驱动 `claude -p --output-format stream-json --input-format stream-json --verbose --include-partial-messages`，支持 `control_request(initialize)` 预热与 `control_request(interrupt)` 优雅取消；`fork_session` 对应 `--fork-session`。
- **会话与并发**：`--resume <native_session_id>`，复用 `HarnessManager` 的每会话锁，并增加 `~/.claude/projects/*/<id>.jsonl` 活跃度探测（防止与本地人工终端会话冲突）。
- **权限与 Provider 隔离**：将 `AgentAccessLevel` 映射为 `--permission-mode` / `--disallowedTools` / `--allowedTools`；动态 Provider 变量写入 `0600` 临时 `--settings` 文件覆盖 `~/.claude/settings.json`；剔除嵌套 `CLAUDECODE` / `CODEX_THREAD_ID` 环境变量。
- **事件与单轮费用**：将 `stream_event`（`text_delta` / `thinking_delta`）、`assistant`、`user`、`rate_limit_event`、`result` 直接映射为 `AgentTurnStreamEvent`，并读取 transcript 尾部 `cost-state` 做增量费用差值。

---

## 6. 与现有 `agent.*` + `inbox.*` 异步队列的协同（Phase 3）

在 Worker 侧提供可选的 **`InboxBridge`**（完全复用现有 `inbox.*` 协议，无需放宽收紧后的 `role = "node"` 权限）：

1. **绑定声明**：Worker 配置中可为某个 Profile 声明自动注册/接管的逻辑 `agent_id`（含 `labels`、`allow_from`、`allowed_pollers`）。
2. **`thread_id -> native_session_id` 会话映射归属（P1-3 定稿）**：
   - 因 `role = "node"` 已被禁止调用 `agent.session_open`，`InboxBridge` 不在 Hub `redb::agent_sessions` 中创建交互式会话记录，而是直接驱动本地 `HarnessManager`，并将 `thread_id -> native_session_id` 映射保存在 Worker 内存（可选同步写入该节点有权限的 `store` 私有 namespace，如 `node:<machine_id>:inbox_threads`，实现 Worker 重启后同线程续接）。
3. **消费闭环**：
   ```text
   InboxBridge 循环（复用 Worker 的 role="node" 反向隧道）:
     1. agent.register / 周期 agent.heartbeat（保持逻辑在线态）
     2. inbox.poll(agent_id) 获取消息 msg + lease_id
     3. inbox.ack(msg_id, lease_id) 确认接单，后台定时 inbox.hold 续租（防止长 Turn 租约过期）
     4. 若消息含 attachments: Vec<StoreRef>，凭 msg_id 隐式读权限（store.rs:123）从 Hub 拉取至受控 staging 目录，组装为 ResolvedPromptBlock::LocalFile
     5. 按 msg.thread_id 查找或分配本地逻辑 session_id + native_session_id，调用本地 HarnessManager::run_turn
        - 固定使用 ApprovalMode::Policy（无头自动裁决）
        - 监听 EventPayload::InboxCancelRequested(msg_id) -> 触发对应 turn CancellationToken
     6. Turn 完成:
        - 成功 -> 更新 thread_id -> outcome.native_session_id，调 inbox.reply(msg_id, lease_id, { text: outcome.final_text, usage, native_session_id })
        - 失败 -> inbox.fail(msg_id, lease_id, reason)
   ```

---

## 7. 存储 Schema 与持久化设计

### 7.1 `redb` 新增表（#19 `agent_sessions`）

在 `crates/sheepcote-storage/src/schema.rs` 现有 18 张表基础上新增第 19 张表，并将 `CURRENT_SCHEMA_VERSION` 从 `1` 升级为 `2`（通过 `crates/sheepcote-storage/src/migrations.rs` 幂等建表，自动生成 `.pre-v2.bak` 备份，零数据破坏）：

```rust
/// #19 Managed agent conversation sessions (`session_id -> AgentSessionRecord JSON`).
pub const AGENT_SESSIONS: TableDefinition<&str, &[u8]> = TableDefinition::new("agent_sessions");
```

- **Hub 幂等方法增量（`HUB_IDEMPOTENT_METHODS`）**：
  - 新增 `"agent.session_open"`（Hub 本地单事务原子落盘）、`"agent.session_fork"`（Hub 转发前预查 `IDEMPOTENCY_KEYS` + Worker 留存期去重 + 成功原子落盘）、`"agent.turn_start"`（Hub 转发前预查 `IDEMPOTENCY_KEYS` + Worker 留存期去重 + 成功后通过现有 `StorageCommand::RecordIdempotencyOnly` 提交）；
  - `agent.turn_attach` 为流式建连方法，**不加入** `HUB_IDEMPOTENT_METHODS`（改由 `after_seq` + 抢占接管实现幂等重连体验）。
- **Hub 统一 MCP 配置复用现有 `store` 表（R6 定稿）**：
  - 命名 MCP 定义直接存放在现有 `store.*` 的受保护命名空间 **`system:mcp/<name>`**（内容为 `McpServerSpec` JSON），无需新增物理 `redb` 表或额外管理 RPC；默认仅 `admin` 具备 `system:mcp` 读写权限（遵循现有 `allowed_namespaces` ACL 与 `StoreUpdated` 可见性过滤）。
- **StorageActor 命令增量**：
  - `UpsertAgentSession { record, caller_principal_id, caller_is_admin }`（支持 `idempotency_key` 同事务原子落盘）
  - `UpdateAgentSessionMeta { session_id, machine_id, native_session_id, resolved_cwd, updated_at_ms }`（强制校验 `record.machine_id == machine_id` 且 `record.state == Active`，防跨节点篡改与复活已关闭会话）
  - `CloseAgentSession { session_id, caller_principal_id, caller_is_admin, updated_at_ms }`
  - `PurgeExpiredBatch` 扩展 `closed_agent_session_ids: Vec<String>`：在 Hub 既有 `60s` 周期维护任务（`router.rs:443`）中自动清理超过 `hub.agent_closed_session_retention_days`（默认 `30` 天）的 `Closed` 会话记录。
- **Worker 侧无持久化**：Worker 只维护内存进程池、短期去重表与活跃/留存的 `TurnEventLog`；Worker 重启或隧道重连后，客户端对同一 `session_id` 发起新 `agent.turn_start` 时，Hub 将持久化的 `native_session_id` 下发给 Worker，由 `AcpHarness` 自动执行 `session/resume` 或 `session/load` 恢复上下文。

---

## 8. 安全模型与权限边界

### 8.1 `HubPolicyEngine` 鉴权改造（关键安全修复）

针对 `crates/sheepcote-runtime/src/security.rs` 与 `crates/sheepcote-proto/src/methods/system.rs` 做五项明确强化：

1. **拆分 `role = "node"` 的 `agent.*` 默认权限**：
   - **改造前（`security.rs:256`）**：`node` 默认允许 `method.starts_with("agent.")`。
   - **改造后**：`node` 默认仅允许逻辑注册类方法：
     `agent.register`、`agent.unregister`、`agent.heartbeat`、`agent.get`、`agent.list`；
     **默认禁止** `node` 调用 `agent.profile_list`、`agent.session_*`、`agent.turn_*`。
   - `member` 角色默认允许全部公开 `agent.*`（仍需与 `principal.allowed_methods` 取交集，管理员可按主体精细收缩）。
2. **禁止外部调用内部方法（含 `admin`）**：任何外部主体（**包括 `admin`**）通过外部 RPC 通道调用 `agent._worker_*` 一律拒绝（`Forbidden` / `NotFound`），仅由 Hub 内部路由构造发往 Worker。**实现红线**：`security.rs:45` 中 `check_method_allowed` 对 `method.starts_with("agent._worker_")` 的拦截**必须写在 `if principal.is_admin() { return Ok(()); }` 之前**，防止 `admin` 短路绕过。
3. **机器、Profile 与 `system:mcp` 命名空间校验（OQ-4 & R6 定稿）**：
   - `agent.profile_list` / `agent.session_open` / `agent.session_fork` / `agent.turn_start` / `agent.turn_attach` 必须先通过 `check_machine_allowed(principal, machine_id)`；
   - `store` 命名空间 `system:mcp` 用于存放含凭据的集中式 MCP 配置，默认仅 `admin` 可读写（非 `admin` 主体除非显式授予 `allowed_namespaces["system:mcp"]`，否则无法读取或订阅其 `StoreUpdated` 事件）；
   - 在 `PrincipalRecord`（`methods/system.rs:108`）与 `BootstrapPrincipal`（`config.rs:188`）新增可选字段：
     ```rust
     #[serde(default, skip_serializing_if = "Option::is_none")]
     pub allowed_agent_profiles: Option<Vec<String>>,
     ```
     - `admin` 始终放行；
     - 非 `admin` 当字段为 `None`（包含升级前已落盘的旧 `redb::principals` 记录）时，不额外叠加 Profile 级白名单限制（仍受 `allowed_methods` + `allowed_machines` + Worker 本地 `[worker.agent_profiles]` 静态配置三重约束），确保平滑升级；
     - 当字段为 `Some(list)` 时，按 `pattern_list_matches(&list, profile_id)` 严格匹配（`Some(vec![])` 显式禁止使用任何 Profile，`Some(vec!["pi", "gemini"])` 为显式白名单）。
4. **会话归属权校验（对标 `terminal.*`）**：
   - `agent.session_get` / `session_fork` / `session_close` / `turn_start` / `turn_attach` / `turn_cancel` 转发到 Worker 之前，Hub 必须先查 `redb::agent_sessions`，非 `owner_principal_id` 且非 `admin` 一律返回 `ErrorKind::Forbidden`。
   - `agent.session_list` 按 `owner_principal_id` 过滤结果（`admin` 可见全部）。
5. **审计日志**：
   - 所有 `agent.session_*`、`agent.turn_start`、`agent.turn_attach`、`agent.turn_cancel` 与权限审批终态均写入 `AuditLogger`（记录 `principal_id`、`machine_id`、`session_id`、`turn_id`、`profile_id`、`trace_id`、`outcome`，**严禁记录 Prompt 正文、附件内容或 MCP 凭据**）。

### 8.2 Worker 侧威胁模型与四层安全边界（P0-6 定稿）

明确区分不同安全防线的真实能力范围，避免产生虚假安全感：

| 层级 | 强制机制 | 真实防护范围 | 已知局限 |
| :--- | :--- | :--- | :--- |
| **L1：Worker 确定性硬边界** | `WorkerLocalSandbox` + 静态 `[worker.agent_profiles]` | 禁止远程指定任意可执行文件（静态 `agent_profiles` 为独立管理员白名单，不要求重复写入 `allowed_exec_prefixes`）；强校验启动 `cwd` / `extra_dirs` / `LocalFile` 落入 `machine_allowed_roots`；Hub 注入的 MCP 仅接受 `profile.mcp_refs` 声明项，且 `stdio` MCP 必须强过 `allowed_exec_prefixes` 与 `strip_env_prefixes`；剥离 `strip_env_prefixes` 与嵌套变量；进程组强杀防孤儿进程；凭据日志脱敏 | 一旦允许某 Coding Agent 启动并执行其内置 shell 工具，子进程内部系统调用不再经过 Worker 拦截 |
| **L2：协议层协作守卫** | `SandboxGuardBroker` + `ApprovalMode` | 对通过 ACP `session/request_permission` 上报的权限询问，硬拒已知越界 `locations` 与 `ReadOnly` 非只读 kind；`Hybrid` 仅放行 `read`/`search` 且路径合法的请求 | 属于**协作式守卫**：无法拦截不发起 `request_permission` 的 Agent 内置工具，也无法解析 `bash` 命令字符串内部隐含的越界路径 |
| **L3：后端级能力降权** | Profile `access_args` / ACP `session/set_mode` | 对支持只读模式或受限工具集参数的 Preset，在 `ReadOnly` 下透传后端只读参数/模式 | 依赖具体 Agent / Preset 的自身实现 |
| **L4：OS 级强隔离（部署层）** | OS 专用低权限账号 / 容器 / `bwrap` / Seatbelt | 真正防住恶意 Prompt 通过 `bash` 访问宿主机敏感文件或提权 | 由部署环境提供；后续可在 Profile 预留可选 `sandbox_wrapper` 命令前缀 |

### 8.3 `herdr` 兼容边界

- `crates/sheepcote-transport/src/herdr/adapter.rs` 维持严格白名单，新增的 `agent.*` 方法在 `herdr` 通道一律返回 `method_not_found`；新增 `AgentSessionChanged` / `AgentTurnStateChanged` 事件在 `herdr` 事件桥接（`adapter.rs:2084`）中返回 `None` 过滤，确保零污染。

---

## 9. 配置设计（`sheepcote.toml`）

在 `[hub]` 与 `[worker]` 下新增留存、并发、缓冲、图片上限与命名 Profile 配置表：

```toml
[hub]
# 已关闭（Closed）Agent 会话记录在 redb::agent_sessions 中的留存天数（随 60s 周期任务自动清理）
agent_closed_session_retention_days = 30

[worker]
# 单 Worker 同时允许执行的 Agent Turn 上限
max_concurrent_agent_turns = 8
# 默认空闲 ACP 子进程回收时间（秒）
agent_idle_timeout_s = 120
# 取消 Turn 时等待 session/cancel 优雅退出的宽限期（秒）
agent_cancel_grace_s = 10
# 单轮 Turn 最长允许执行时长兜底（秒，防无订阅者孤儿 Turn 失控）
agent_max_turn_duration_s = 1800
# Turn 结束后事件环在 Worker 内存中的留存时间（秒，供延迟/断连重连 attach）
agent_turn_retention_s = 300
# 单个 TurnEventLog 内存预算上限
agent_turn_event_buffer = "1MiB"
# 单 Worker 所有留存 TurnEventLog 的总内存预算上限（超限优先淘汰最早已结束 Turn）
agent_total_event_buffer = "32MiB"
# LocalFile 图片转 ACP image block 的单图大小上限（超限发 warning 并退化路径文本）
agent_max_image_bytes = "10MiB"
# 慢消费 attach 通道连续阻塞断开超时（秒，仅断开 attach 不杀 Turn）
agent_attach_stall_timeout_s = 30

# 方式 A：第一期标杆 —— 使用内置 Pi ACP Preset（默认执行 `pi-acp`）
[worker.agent_profiles.pi]
kind = "acp"
preset = "pi"
# 可选覆盖：例如指定绝对路径或 npx 启动
# binary = "npx"
# args = ["-y", "pi-acp"]
max_access = "workspace"
# default_model = "anthropic/claude-sonnet-4-5"
# 可选：声明允许从 Hub `store` (`system:mcp/<name>`) 统一注入的命名 MCP 列表
# mcp_refs = ["context7", "github"]
# 可选：Profile 级附加环境变量（仍受 strip_env_prefixes 过滤）与降权参数映射
# env = { PI_OFFLINE = "1" }
# [worker.agent_profiles.pi.access_args]
# read_only = ["--read-only"]

# 可选：Worker 本地静态 MCP 定义（同名时覆盖 Hub `system:mcp/<name>`）
# [worker.agent_profiles.pi.mcp_servers.local_fs]
# transport = "stdio"
# command = "mcp-server-filesystem"
# args = ["/home/user/workspace"]

# 其他内置 ACP Preset 示例（后续按需启用）
[worker.agent_profiles.gemini]
kind = "acp"
preset = "gemini"
max_access = "workspace"

# 方式 B：自定义任意 ACP Agent
[worker.agent_profiles.custom_acp]
kind = "acp"
binary = "/usr/local/bin/my-acp-agent"
args = ["--stdio"]
model_strategy = "acp_config_option"
model_config_id = "model"
max_access = "read_only"
idle_timeout_s = 180

# 可选（Phase 3）：将该 Profile 绑定到 Hub 上的逻辑 agent_id，自动消费 inbox.poll
[worker.agent_profiles.pi.inbox_bridge]
enabled = false
agent_id = "worker-dev-pi"
default_cwd = "/home/user/workspace"
allow_from = ["role:admin", "role:member"]
```

> **Hub 统一配置 MCP 示例**：管理员通过既有 `store.put` 写入命名空间 `system:mcp`，key 为 MCP 名称，value 为 `McpServerSpec` JSON（例如 `namespace = "system:mcp"`, `key = "github"`, `value = { "transport": "http", "name": "github", "url": "https://mcp.example.com", "headers": { "Authorization": "Bearer ..." } }`）。Worker Profile 声明 `mcp_refs = ["github"]` 后，Hub 在 `agent._worker_turn_start` / `agent._worker_session_fork` 时自动解析并下发。

---

## 10. 分阶段实施路线图与验收标准（P1-4 优化顺序）

### Phase 1：Worker 执行内核 + `Pi ACP (pi-acp)` 实机打透
- **范围**：
  - `sheepcote-core` 新增 `[worker.agent_profiles.<id>]` 与相关运行参数校验单测；
  - `sheepcote-runtime/src/harness/` 实现 `Harness` Trait、`HarnessManager`、`TurnEventLog`（单调 `seq`、Delta 合并、独立 `stream_pump` 背压解耦、`48 KiB` 切片/截断）、三层 `PermissionBroker`（`SandboxGuard` / `Policy` / `Interactive` / `Hybrid`）与完整 `AcpHarness`（NDJSON RPC、进程池、`fork/resume/load/new`、`session/cancel`、**优先交付 `pi` (`pi-acp`) Preset** 与通用 `acp` 模式）。
- **验收标准**：
  - **Mock ACP 单元测试全覆盖**：
    1. `initialize` 能力协商与 `session_bound` 透传 `models` / `modes` / `config_options`；
    2. 流式 `text_delta`/`thought_delta`/`tool_call`/`plan`/`usage` 归一化、超 `32 KiB` UTF-8 拆帧、超 `12 KiB` 工具输出截断，以及图片超 `agent_max_image_bytes`（`10MiB`）退化路径文本 + `warning`；
    3. 慢消费者背压下 `AcpConn` 读循环不阻塞、`session/request_permission` 与 `session/prompt` 无死锁，以及 `agent_total_event_buffer`（`32MiB`）超限优先淘汰最早已结束 Turn 日志；
    4. `TurnEventLog` 断点续传（`after_seq`）、溢出 `events_truncated`、新 attach 抢占接管、未决权限续接，以及 Worker 留存期 `(session_id, principal_id, idempotency_key)` 去重；
    5. 收窄后的 `launch_key` 进程复用：ACP 运行时切换 `model`/`effort`/`mode` 复用热进程不重启，而 CLI 参数/环境/MCP 变更触发单 Writer 排空；`session/fork` 校验 `new_sid != old_sid`、`session/resume` 失败回退 `session/load`、取消超时进程组强杀与污染不复用；
    6. `SandboxGuardBroker` 硬拒、`Hybrid` 窄白名单、`PermissionResponse` `option_id` 优先 / `(allow, remember)` 映射与畸形/过期帧容错，以及 `mcp_refs` 白名单 + Hub 下发 `stdio` MCP 强校验 `allowed_exec_prefixes`。
  - **Pi ACP (`pi-acp@0.0.35`) 真实进程级集成验收**：
    1. 轻量探测上报 `pi` Profile 可用性（不依赖 `--version`），并在首次会话中通过 `initialize` + `session/new` 回填真实版本 `0.0.35` 及 `capabilities` / `models` / `modes` / `config_options`（含 `model` 与 `thought_level`）；
    2. 连续两轮 Turn 在同一会话复用 `pi-acp` 进程（含中途切换 `thought_level` 仍保持热复用零冷启动），实时输出 `text_delta` / `thought_delta` / `tool_call` 与 `usage_reported(context_used/context_size)`，且 `_meta.piAcp.startupInfo` 横幅不污染首轮 `final_text`；
    3. 清理空闲连接后，凭上一轮 `native_session_id` 通过 `session/load` 恢复对话上下文并屏蔽历史重放噪声；验证对未声明 `sessionCapabilities.fork` 的 `pi-acp@0.0.35` 调用 `fork_session` 时干净返回 `Unsupported`；
    4. 中途触发取消能优雅下发 `session/cancel` 并在超时时连同底层 `pi --mode rpc` 进程组一并回收，无孤儿进程残留；
    5. 验证按 `promptCapabilities`（`image: true`, `embeddedContext: false`）自动路由图片/文本附件，以及对 `pi-acp` Extension UI 发起的 `session/request_permission`（含多选 `option_id`）走 `PermissionBroker` 正确响应。

### Phase 2：OpenRPC 契约、Hub 持久化与 Framed 可重连双向流
- **范围**：
  - `sheepcote-proto` 基于 Phase 1 实机结论定型 `agent.*` 9 个新增公开方法（含 `AgentSessionOpenParams` 等完整 DTO、`AgentSessionRecord` 内存叠加 Turn 字段、`McpServerSpec`）、`AgentTurnStreamEnvelope`、`PrincipalRecord.allowed_agent_profiles`、`MachineRegisterTunnelParams.active_turn_ids` 与 OpenRPC Schema 守卫更新；
  - `sheepcote-storage` 新增 #19 表 `agent_sessions`、`v1 -> v2` 迁移、`UpdateAgentSessionMeta`（含 `machine_id` 与 `Active` 校验）及 `Closed` 会话 `30` 天周期清理；
  - `HubPolicyEngine` 收紧 `node` 角色 `agent.*` 默认集，在 `is_admin()` 之前拒绝外部调用 `agent._worker_*`，补齐 `allowed_agent_profiles`、`lookup_session_owner` 与会话归属校验；
  - `HubRuntime` / `WorkerRuntime` 接入专用 Hub→Worker 内部载荷路由、两阶段跨机幂等（Hub 预查 `IDEMPOTENCY_KEYS` + Worker 去重 + `RecordIdempotencyOnly`）、`store(system:mcp/*)` 按 `profile.mcp_refs` 自动解析注入、Hub 零落盘 `active_turn` 内存追踪与重连对账、`--via`（`machine.rs` 订阅 `["terminal", "agent"]`）与反向隧道统一 `apply_worker_event` 归口、`WorkerLifecycleGuard` 停机回收，以及 `HubRelay` 注册 `agent._worker_turn_attach` 为第 5 个跨机流方法；
  - 跑通 `Interactive` / `Hybrid` 模式下跨机 Framed 双向 `permission_requested` / `permission_response`。
- **验收标准**：
  - SSH Framed、WebSocket Framed、Standalone 与 `--via` 四种链路行为 100% 对等（含 `--via` 机器 `native_session_id` 回写与 `AgentSessionChanged`/`AgentTurnStateChanged` 同步）；
  - `agent.turn_start` / `agent.session_fork` 在网络抖动及「Worker 已受理但回包丢失」场景下通过 `idempotency_key` 安全重放同一 `turn_id` / 新会话，不重复执行也不误报 `Busy`；
  - 客户端刷新后通过 `agent.session_get` / `session_list` 获取 `active_turn_id` / `last_turn_id`，调用 `agent.turn_attach` 带 `after_seq` 零丢失续传且正确抢占旧通道、释放 `HubRelay` 256 KiB 预留；Worker 闪断重连不误清活跃 Turn、Worker 重启重连自动对账清理失效 `active_turn`；
  - `agent.session_open` 在 Worker 离线、省略 `cwd`/`access` 时成功落盘，首轮执行自动回落 `default_cwd()` 并回写；`agent.session_fork` 在不支持 fork 或源会话不存在时即时失败；`Closed` 会话超 `30` 天被 60s 维护任务自动清理；
  - Hub `store.put(system:mcp/<name>)` + Worker `mcp_refs` 端到端注入跑通，未声明引用与非白名单 `stdio` MCP 被 Worker 硬拒，非 `admin` 无法读写 `system:mcp`；
  - 非 owner、未授权 machine/profile、越权 `node` 凭据、任何外部主体（含 `admin`）直接调 `agent._worker_*`、跨节点伪造 `events.emit` 全部被拦截；`POST /v1/rpc` 调 `agent.turn_attach` 返回 `UnsupportedMode`；`herdr_compat` 与 `schema_guard` 测试全绿。

### Phase 3：与现有 `inbox.*` 队列协同（`InboxBridge`）与运维可观测性增强
- **范围**：
  - 实现 `harness/bridge.rs`，复用 Worker `role = "node"` 反向隧道消费 `inbox.poll`、自动 `inbox.hold` 续租、凭 `msg_id` 拉取附件 `StoreRef`、维护 `thread_id -> native_session_id` 映射、监听 `InboxCancelRequested` 取消正在执行的 Turn，并将结果写回 `inbox.reply` / `inbox.fail`；
  - 按需补充 Prometheus `/metrics` 的 Agent 维度指标（活跃 Turn 数、ACP 常驻进程数、留存事件缓冲字节数）及 `agent.profile_list` 的最近协商 `models`/`modes`/`config_options` 缓存回传。
- **验收标准**：
  - 跑通“离线派发 `inbox.send`（带附件）→ Worker 上线拉取 → `AcpHarness` 执行 → `inbox.reply` 回传结果”及“中途 `inbox.cancel` 优雅终止 ACP Turn”的端到端集成测试。

### Phase 4：按需扩展（原生 Adapter 与 Host 工具桥接）
- **范围（按实际业务优先级裁剪）**：
  - 新增 `ClaudeHarness`（原生 `claude -p --input-format stream-json --output-format stream-json` 预热、Provider `--settings` 隔离与单轮费用差值）；
  - 可选开启 `HostBridges`，将 ACP `fs/*` 与 `terminal/*` 桥接到 Worker 的 `FilesystemService` 与 `TerminalService`；
  - 如需在实时交互模式支持 `StoreAttachment`，按内存短生命周期 `turn_attachment_grant` 增量扩展 `StoreService`。

---

## 11. 评审定稿决策记录（ADR 摘要）

| 编号 | 决策主题 | 最终采纳方案 |
| :--- | :--- | :--- |
| **P0-1** | Hub → Worker 载荷边界与 `turn_cancel` 路由键 | 外部契约保持极简；Hub 专用协调层查库校验后组装内部 `agent._worker_*` 载荷转发（外部含 `admin` 均不可直调）；`agent.turn_cancel` 必带 `session_id` + `turn_id` |
| **P0-2** | `turn_start` 幂等性与流式连接生命周期 | 分离 `agent.turn_start`（Ch 0 幂等提交，支持 `idempotency_key`）与 `agent.turn_attach`（Framed `Ch >= 1` 可重连流，带 `seq` 续传与抢占接管，断连不杀 Turn） |
| **P0-3** | `fork` 领域模型归属 | 新增独立即时 RPC `agent.session_fork`，由 Worker 立即调 ACP `session/fork` 校验后再由 Hub 落盘新会话；删除 `turn_start.fork` |
| **P0-4** | `StoreAttachment` 与大产物自动写 `store` | Phase 1–2 实时交互暂不引入 `StoreAttachment`（文件上传走 `filesystem.upload_begin`），也不自动写回 `store`；`StoreAttachment` 在 Phase 3 `InboxBridge` 复用 `msg_id` 隐式授权 |
| **P0-5** | `AcpConn` 背压与 `64 KiB` 单帧上限 | `AcpConn` 读循环非阻塞写入 `TurnEventLog` + 独立 `stream_pump` 协程发送 + Delta 合并退化 + `48 KiB` 安全预算（`text_delta`/`thought_delta` 按 UTF-8 拆帧，工具输出截断标记） |
| **P0-6** | `SandboxGuardBroker` 安全边界与 `pi-acp` 只读验收 | 明确划分 L1 硬边界 / L2 协议协作守卫 / L3 后端降权 / L4 OS 强隔离；Mock 单测覆盖硬拒不变量，`pi-acp` 实机按实际能力验证 |
| **OQ-1** | HTTP `POST /v1/rpc` 支持范围 | `agent.turn_attach` 严格仅限 Framed；不提供同步阻塞 `turn_run`；HTTP 仅支持控制面（含异步 `turn_start` / `turn_cancel` / `inbox.*`） |
| **OQ-2** | 附件传给 ACP Agent 的方式 | 落盘受控目录后按 `promptCapabilities` 优先发 `image` / `resource_link`，否则退化为路径提示 `text` block |
| **OQ-3** | 交互式默认 `ApprovalMode` | 默认 `Hybrid`（仅 `kind ∈ {read, search}` 且 `locations` 非空合法时自动放行，其余转 `Interactive`）；`InboxBridge` 固定 `Policy` |
| **OQ-4** | `PrincipalRecord.allowed_agent_profiles` 兼容性 | 使用 `Option<Vec<String>>`：`None`（含旧记录）不额外叠加限制平滑升级，`Some([])` 显式禁止，`Some([...])` 显式白名单 |
| **UI 扩展** | `session_bound` 协商元数据透传 | `session_bound` 一并透传 ACP 协商得到的 `models` / `modes` / `config_options` 元数据，直接服务客户端 UI 选择器 |
| **R1 (v3.2)** | 跨机两阶段写幂等（`turn_start` / `session_fork`） | Hub 转发前预查 `IDEMPOTENCY_KEYS` + 内部载荷透传 `(principal_id, idempotency_key)` 由 Worker 内存留存期去重 + Hub 成功回写 `redb::idempotency_keys`（含 `RecordIdempotencyOnly`） |
| **R2 (v3.2)** | 断连刷新后 `turn_id` 发现与 `session_open` 契约 | Hub 零落盘内存叠加 `active_turn_id` / `active_turn_state` / `last_turn_id` 到 `session_get`/`session_list`；`session_open` 保持纯 Hub 落盘、`cwd` 可选（首轮回落 `default_cwd()` 回写）、`access` 默认 `workspace` |
| **R3 (v3.2)** | `launch_key` 收窄与 ACP 热切换 | `launch_key` 仅含启动/建连不变量（`profile_id`/binary/`resolved_args`/`canonical_cwd`/`env`/`mcp`），排除运行时 `model`/`effort`/`mode`/`access`，避免 ACP 热切换误杀进程 |
| **R4 (v3.2)** | `--via` 对等同步与 Worker 重连对账 | 统一 Hub 侧 `apply_worker_event`（强校验 `machine_id` 与 `Active` 态），`machine.rs` 订阅 `["terminal", "agent"]`；`machine.register_tunnel` 新增可选 `active_turn_ids`（及 `--via` `agent._worker_active_turns`）区分闪断与重启对账 |
| **R5 (v3.2)** | `PermissionResponse` 优先级与容错 | `option_id` 优先（校验后直传 ACP），省略时按 `(allow, remember)` 映射 ACP 原生 `*_always`/`*_once`（不在 Worker 建规则缓存）；畸形/过期帧发 `warning` 忽略不杀 Turn |
| **R6 (v3.2)** | Hub 统一 MCP 配置与 Profile 白名单边界 | 复用 `store` 的 admin 专属命名空间 `system:mcp/*` 存 `McpServerSpec`；Profile 通过 `mcp_refs` 声明允许引用项，Hub 自动注入、Worker 校验引用白名单并对 `stdio` MCP 强过 `allowed_exec_prefixes`；静态 `agent_profiles` 独立于 `allowed_exec_prefixes` |
| **R7 (v3.2)** | 定量配额与可观测性排期 | 明确默认值 `agent_max_image_bytes = "10MiB"`、`agent_total_event_buffer = "32MiB"`、`hub.agent_closed_session_retention_days = 30`；Prometheus Agent 指标与 `profile_list` 缓存元数据延后至 Phase 3/4 |
