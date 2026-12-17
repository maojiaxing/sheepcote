# Sheepcote Cloud / Worker 与 ewe 集成架构设计

## 1. 设计目标与核心原则

将 `sheepcote` 明确拆分为 **Edge 执行面（Worker）** 与 **云端控制/编排面（Cloud，原 Hub）**，配合 `ewe`（个人壳层）：
- **未连接 Cloud 时**：`ewe` 仅内嵌轻量 `Worker`，零外部服务、零 `redb`、开箱即用本机终端、文件、命令与本地 Agent（含自动扫描）。
- **连接 Cloud 后**：`ewe` 内嵌的 `Worker` 自动向 Cloud 注册为一台受管设备，同时 `ewe` UI 切换为通过 Cloud 进行**多端远程 Session 接管、多机协同、按能力任务分发、全局 Store/Inbox 与统一审计**。

**三条硬边界（防膨胀红线）**：
1. **Worker 只做本机强相关执行**（OS / PTY / FS / PATH / 本地进程 / 沙箱 / 本地事件流），**绝不引入 `redb`、绝不连其他 Worker、绝不实现 `Inbox`/`Store` 服务端**。
2. **Cloud 只做跨端/多机权威控制**（身份与设备归属、远程 Session 纳管与中继、跨机任务调度与 `Inbox`、`Store/Blob`、全局事件与审计），**不假设宿主机存在本地 Worker**。
3. **ewe 做个人工作台编排与展示**（Projects、`@tag` Bots、UI 布局、本地偏好、以及离线时可选的客户端多直连）。

---

## 2. 总体拓扑与职责矩阵

```text
┌──────────────────────── 离线 / 单机模式 ────────────────────────┐
│  ewe (Desktop / Web)                                            │
│   ├─ ewe-core / ewe-shell                                       │
│   ├─ ewe-bridges ──InMemoryTransport──▶ Embedded WorkerRuntime  │
│   │                                      ├─ Agent Auto-Discovery│
│   │                                      ├─ Local Event Ring    │
│   │                                      ├─ Local agent.* facade│
│   │                                      ├─ FS / Exec + Sandbox │
│   │                                      └─ sheepcote-holder*   │
│   └─ (可选) 直连远端 Worker (客户端薄路由, 非 Worker-to-Worker)   │
└─────────────────────────────────────────────────────────────────┘
                                 │
                    配置 --cloud-url + 登录后
                                 ▼
┌──────────────────────── 在线 / Cloud 模式 ──────────────────────┐
│  ewe (设备 A) ──WSS/SSH(Client)──┐                              │
│  Web / 手机   ──WSS/HTTPS──────┼──▶ ┌────────────────────────┐ │
│                                 │    │   Sheepcote Cloud      │ │
│  ewe 内嵌 Worker (设备 A) ──────┼──▶ │  - User/Device Auth    │ │
│  远端 Linux Worker (设备 B) ────┴──▶ │  - Session Adopt/Relay │ │
│  (反向加密隧道 + Capability 上报)     │  - Selector 任务分发   │ │
│                                      │  - Inbox / Store / Bus │ │
│                                      └────────────────────────┘ │
└─────────────────────────────────────────────────────────────────┘
* sheepcote-holder 始终作为独立子进程运行，保证 ewe 关闭/重启时 PTY 不中断
```

| 能力域 | Worker (Edge) | Cloud (原 Hub) | ewe (Shell) |
|---|:---:|:---:|:---:|
| 已安装 Agent 自动扫描 & 能力探测 | **主责** | 汇总展示各设备能力 | 展示并一键启用 |
| 终端 PTY / VT / Holder 保活 | **主责** | 纳管与多端中继 | 渲染与输入 |
| 本机 FS / Exec / 沙箱强制校验 | **主责** | 转发与权限校验 | 调用方 |
| 本地 Agent Harness 与权限审批 | **主责** | 跨机会话归档与远程接管 | 审批交互与对话视图 |
| 事件流（`events.subscribe` / `poll`） | **薄内存环** | 全局持久化/跨机事件总线 | 驱动 `DomainEvent` |
| 反向隧道注册与断线重连对账 | **主责（Uplink）** | 接收注册与在线状态管理 | 登录配对与状态展示 |
| 远程 Session 跨端管理与抢占 | 仅执行与写冲突保护 | **主责** | 切换/接管 UI |
| 跨机任务分发（Selector + Inbox） | 仅作 `InboxBridge` 消费端 | **主责** | 任务面板 |
| 全局 `Store` / Blob / 多租户 ACL | 无 | **主责** | 消费方 |

---

## 3. 命名与 Crate/Feature 重构（`hub` → `cloud`）

### 3.1 术语与标识符映射

| 层级 | 旧命名 | 新命名 | 兼容策略 |
|---|---|---|---|
| CLI 子命令 | `sheepcote hub` | `sheepcote cloud` | `#[command(alias = "hub")]` 过渡一个大版本 |
| 配置文件节 | `[hub]` / `HubConfig` | `[cloud]` / `CloudConfig` | `#[serde(alias = "hub")]` |
| 环境变量 | `SHEEPCOTE_HUB_*` | `SHEEPCOTE_CLOUD_*` | 代码中 fallback 读取旧变量 |
| 运行时核心类型 | `HubRuntime` / `HubRelay` / `HubPolicyEngine` / `HubRole` | `CloudRuntime` / `CloudRelay` / `CloudPolicyEngine`（移除 `HubRole::Standalone` 枚举，CLI 仍可保留 `--with-local-worker` 便利参数） | 内部直接更名 |
| 服务函数前缀 | `hub_machine_*` / `hub_register_tunnel` | `cloud_machine_*` / `cloud_register_tunnel` | 内部直接更名 |
| `ewe` CLI 与宿主方法 | `--hub-url` / `v1.hub.*`（`ewe-core::host_methods`） | `--cloud-url` / `v1.cloud.*`（内部 `Bridge` 屏蔽本地/云端差异） | 保留 `--hub-url` 与 `v1.hub.*` 别名 |
| `ewe` 模块名 | `SheepcoteModule` | 保持（同时支持 `EmbeddedWorker` 与 `CloudClient` 两种后端） | 无破坏 |

### 3.2 Crate / Feature 拆分（按实际依赖边界解耦）

当前依赖分布在多个 crate 中，需协同拆分（避免 `ewe` 拖入服务端依赖）：

1. **`crates/sheepcote-runtime/Cargo.toml`**（默认 `["worker", "cloud"]`）：
   - **`feature = "worker"`**（供 `ewe` 内嵌与 `sheepcote core` 使用）：
     - 包含：`WorkerRuntime`、`TerminalService`（依赖 `libghostty-vt`）、`HarnessManager`、`AgentDiscovery`、`FilesystemService`、`WorkerLocalSandbox`、`LocalEventRing`、`CloudUplink`、`InboxBridge`。
     - **不包含**：`redb`、`sheepcote-storage`、`CloudRuntime`、`CloudRelay`、`HubPolicyEngine`（需将 `security.rs` 中的 `HubPolicyEngine` 按 `cfg(feature = "cloud")` 隔离）、`StoreService`、`InboxService`。
   - **`feature = "cloud"`**（供 `sheepcote cloud` 服务端使用）：
     - 包含：`CloudRuntime`、`CloudRelay`、`CloudPolicyEngine`、`StorageHandle(redb)`、`BlobManager`、`AgentService`、`InboxService`、`StoreService`、`EventBus`、`AuditLogger`。
     - **不包含**：`libghostty-vt`、`TerminalService`、`HarnessManager`、`HolderClient`。
2. **`crates/sheepcote-transport/Cargo.toml`**：
   - 拆出 `client`（WSS/SSH 客户端，供 `ewe` / `Worker` 上云使用）与 `server`（`axum` / `russh` 服务端 / `herdr` 兼容层，供 `sheepcote cloud` 使用），避免 `ewe` 编入无用的 SSH 服务端。
3. **`crates/sheepcote-holder`**（依赖 `portable-pty`）：
   - 保持独立 crate，仅由需要托管本机 PTY 的二进制（`sheepcote` 及内嵌 Worker 的 `ewe`）依赖，`sheepcote cloud` 纯云端构建不依赖。

### 3.3 `ewe` 直接引用 Sheepcote Crate 约定

- **选择 Feature 拆分而非新建 `sheepcote-worker` crate**：`WorkerRuntime` 与 `CloudRuntime` 共享 `session.rs`、`scheduler.rs`、`audit.rs`；按 `feature = "worker"` 裁剪改动最小，待未来需独立发布 Worker crate 时再拆物理包。
- **跨 Workspace 依赖配置**：`ewe`（Edition 2024）可直接通过 `path` / `git` 引用 `sheepcote`（Edition 2021）各 crate，核心依赖版本兼容无冲突：
  ```toml
  # ../ewe/crates/ewe-bridges/Cargo.toml
  sheepcote-proto   = { path = "../../../sheepcote/crates/sheepcote-proto", default-features = false }
  sheepcote-core    = { path = "../../../sheepcote/crates/sheepcote-core" }
  sheepcote-runtime = { path = "../../../sheepcote/crates/sheepcote-runtime", default-features = false, features = ["worker"] }
  # 上云 WSS 客户端按需引入拆出 `client` feature 后的 sheepcote-transport
  ```
  `../ewe/Cargo.toml` 在 `bridge-sheepcote` feature 下同时依赖 `sheepcote-holder`（供 `ewe --internal-holder` 快速路径使用）。
- **构建与日志配套**：
  - `ewe` 启用 `bridge-sheepcote` 后会引入 `libghostty-vt`（需 Zig 工具链），须在 `../ewe/Cargo.toml` 中同步配置：
    ```toml
    [profile.dev.package.libghostty-vt-sys]
    opt-level = 3
    debug = false
    ```
    （不需要内嵌终端的轻量构建可通过 `--no-default-features` 跳过 `bridge-sheepcote`。）
  - `ewe` 使用 `log` + `env_logger`，`sheepcote` 使用 `tracing`；在 `ewe` 中为 `tracing` 启用 `log` feature 即可统一输出日志。

---

## 4. Worker（Edge 执行面）详细设计

### 4.1 嵌入 `ewe` 的方式（含 Holder 保活与稳定设备 ID）
- **进程内通信**：`ewe` 构造 `Arc<WorkerRuntime>`，通过 `InMemoryTransport::pair(TransportKind::Local, ...)` 与 `ewe-bridges` 建连，走**完全标准的 OpenRPC + 帧化二进制流协议**。
- **`sheepcote-holder` 拉起方案（关键）**：现有 `HolderClient::spawn_detached_holder()` 默认执行 `std::env::current_exe() holder --state-dir ...`。当 Worker 内嵌在 `ewe` 中时，`current_exe()` 是 `ewe` 而非 `sheepcote`：
  - **推荐方案（零额外二进制分发）**：在 `ewe` 入口最前面（初始化 NSH/GUI/Web 之前）增加隐藏快速路径子命令 `ewe --internal-holder --state-dir <dir>`，直接调用 `sheepcote_holder::run_holder(...)`；向 `WorkerRuntime::new()` 传入现有的 `custom_holder_spawner` 回调以 detached 方式拉起自身该子命令。
  - 这样既保证 `ewe` 关闭/重启/崩溃时 PTY 不中断，又无需在桌面安装包中额外维护第二个可执行文件。
- **持久化 `machine_id`（防多机冲突）**：
  - 绝不硬编码 `"local"`。`ewe` 首次启动时在 `state_dir/machine_id` 生成并持久化全局唯一 ID（如 `m_<ulid>`），离线与在线全程使用同一个 `machine_id`；UI 层仅将其展示为“本机（设备名）”。

### 4.2 本机 Agent 自动扫描（`AgentDiscovery`）
现有 `HarnessManager::profile_list()` 仅 probe 配置文件中静态声明的 `profiles`，新增只读自动发现层，**直接复用 `harness/acp/presets.rs` 作为唯一预设表**：

1. **扫描策略（只读、零副作用、ACP 优先）**：
   - Phase 2 仅自动发现 `AcpHarness` 可直接运行的 **ACP 兼容 Agent**（如 `pi-acp`、`gemini`、`opencode`、`cursor-agent`、`kiro-cli`、`claude-code-acp`、`codex-acp` 等），不提前引入尚无实现的 `cli` 协议分支。
   - **macOS/Windows GUI `PATH` 补全**：桌面端 `ewe` 从 Finder/Dock 启动时不会继承 shell（`.zshrc`/`.bashrc`）的 `PATH`。`AgentDiscovery` 除扫描当前 `PATH` 外，需显式探测常见目录（`/opt/homebrew/bin`、`/usr/local/bin`、`~/.local/bin`、`~/.cargo/bin`、`~/.nvm/versions/node/*/bin`、npm/pnpm global bin；Windows `%LOCALAPPDATA%`、`%APPDATA%\npm`、`%USERPROFILE%\.cargo\bin`），并记录解析后的绝对 `bin_path` 供 `AcpHarness` 启动。
   - **协议类型复用**：直接扩展现有 `sheepcote-proto::methods::AgentProfileInfo`（新增 `#[serde(default)]` 字段：`display_name`、`source: configured | auto_discovered`、`auth_status: ready | missing_credentials | unknown`），不另起重复结构体。
   - `auth_status` 仅检查环境变量或凭据文件是否存在，**绝不读取/回传密钥内容**；`--version` 探测带短超时（1.5s）。
   - 显式配置（`configured`）优先级高于自动发现（`auto_discovered`），可覆盖参数与权限。
2. **缓存与刷新**：
   - Worker 启动后**异步后台执行首次扫描**（不阻塞 `ewe` 冷启动）。
   - 结果按 TTL（如 60s）缓存在内存；支持 `agent.profile_list { refresh: true }` 显式重扫。
   - 发现结果变化时通过 `LocalEventRing` 发出 `AgentProfilesChanged` 事件；若已连接 Cloud，同时向 Cloud 同步更新能力清单。
3. **安全边界**：
   - 自动扫描出的 Agent 默认仅处于 `discovered`（可被用户在 `ewe` 手动发起交互式会话，默认 `hybrid`/`interactive` 权限模式），**绝不自动开启 `inbox_bridge` 自动无人值守接单**，必须由用户显式启用。

### 4.3 薄 Event 集成（`LocalEventRing`）
`WorkerRuntime` 已有 `epoch_id`、`local_event_seq` 与 `local_event_tx`，在其上加一层极薄的内存环形缓冲（`Mutex<VecDeque<EventEnvelope>>`，默认容量 512~1024 条，无落盘）：
- 每次产出 `WorkerEvent` 时写入内存环并广播给 `local_event_tx`。
- 保留现有 `events.subscribe`（推送给 `ewe` 或 Cloud 隧道）。
- 新增 `events.poll { cursor, scopes }`：按 `(epoch_id, seq)` 从内存环补拉，若游标过期或 `epoch_id` 变化则返回 `ResyncRequired`，与 Cloud 的 `events.poll` 协议完全一致。

### 4.4 本地 Agent 薄门面（无 Cloud 可独立工作）
当前 `WorkerRuntime` 只暴露内部 `agent._worker_*`，导致离线时无法直接走标准 `agent.*`：
- 在 `WorkerRuntime` 上维护一个轻量内存表 `local_sessions: Mutex<HashMap<String, LocalAgentSession>>`（记录 `session_id`、`profile_id`、`cwd`、`access`、`approval_mode`、`native_session_id`、`created_at_ms`），暴露标准 `agent.*` 入口并直接委托给 `HarnessManager`：
  - `agent.profile_list`（合并 `configured` + `auto_discovered`）
  - `agent.session_open` / `agent.session_list` / `agent.session_close` / `agent.session_fork`（返回与 Cloud 相同的 `AgentSessionRecord` 契约；历史对话归档由 `ewe-core` 负责，连上 Cloud 后由 Cloud 持久化）
  - `agent.turn_start` / `agent.turn_attach` / `agent.turn_cancel`
- 当 Worker 接入 Cloud 时，Cloud 仍继续调用 `agent._worker_*` 做权威编排，互不冲突；`local_sessions` 中的存活会话会随 `register_tunnel` 上报给 Cloud 纳管。

### 4.5 可选 Cloud 上行（`CloudUplink`）
- `WorkerRuntime` 支持动态绑定/解绑 Cloud 配置（无需重启 Worker，不中断已存活的 PTY 和本地 Agent）：
  - `worker.connect_cloud(cloud_cfg, dialer)`：启动带抖动指数退避的 `run_reverse_tunnel_loop`（先执行 `reconcile_existing_holder`），通过 WSS/SSH 反向隧道执行 `system.hello` + `machine.register_tunnel`。
  - `worker.disconnect_cloud()`：平滑取消上行任务与 `InboxBridge`，清空 `upstream_session`，本机所有终端和本地会话继续运行。

---

## 5. Cloud（控制面与编排面）详细设计

### 5.1 协议扩展：`machine.register_tunnel` 上线纳管（Adopt & Capability Manifest）
扩展现有的 `MachineRegisterTunnelParams`（向后兼容，新增字段均 `#[serde(default)]`，并同步更新 `schema/current.openrpc.json` 以通过 `schema_guard` 测试）：

```rust
pub struct MachineRegisterTunnelParams {
    pub machine_id: String,
    pub os: String,
    #[serde(default)]
    pub arch: String,
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
    pub capabilities: Vec<FeatureFlag>,
    /// 复用现有 AgentProfileInfo：本机已发现 + 已配置的 Agent 能力清单
    #[serde(default)]
    pub agent_profiles: Vec<AgentProfileInfo>,
    /// 离线期间本机已存活的终端快照（供 Cloud 纳管，而非仅做 prune）
    #[serde(default)]
    pub active_terminals: Vec<TerminalSummary>,
    /// 离线期间本机已存活的 Agent 会话快照（含 profile_id/cwd/access/approval_mode/native_session_id/active_turn_id，
    /// 足以让 Cloud 无损写入 redb::AGENT_SESSIONS）
    #[serde(default)]
    pub active_sessions: Vec<WorkerSessionSummary>,
    // 保留旧字段 active_terminal_ids / active_turn_ids 兼容老 Worker
}
```

**Cloud 收到 `machine.register_tunnel` 后的行为变化**：
1. **双向对账（Adopt + Prune）**：
   - Cloud 记录里有、Worker 上报里没有 → 标记为已结束（原 Prune 逻辑）。
   - Worker 上报里有、Cloud 记录里没有（离线时在 `ewe` 里新开的终端/会话）→ **自动纳管（Adopt）**，写入 `redb` 的 `TERMINALS_ACTIVE` / `AGENT_SESSIONS` 并归属到该设备所属的 `owner_user_id`，立即可被同一用户的其他端 `terminal.list` / `terminal.attach` / `agent.turn_attach`。
2. **刷新能力索引**：更新该设备的 `agent_profiles`、`labels`、`os/arch`，发布 `MachineConnectionChanged { online: true }`。
3. **离线任务投递**：Worker 上线后自动启动的 `InboxBridge` 立即拉取待投递的 `Inbox` 消息（无需 Cloud 侧另建推送机制）。

### 5.2 远程 Session 多端管理与并发模型
- **解耦连接与生命周期**：客户端（Web/手机/远程 `ewe`）断开时只 detach 通道，绝不终止 Worker 上的终端或 Agent Turn。
- **按对象区分并发语义（对齐现有实现，避免过度设计）**：
  - **Agent Turn（`agent.turn_attach`）**：复用 `HarnessManager` 已实现的**单活跃订阅者 Takeover + `TurnEventLog` 断点续传 + Pending Permission 重推**，多端切换时新端自动接管流与审批。
  - **Terminal（`terminal.attach`）**：复用现有 `readonly` 参数与 `FrameKind::Facts { readonly }`（类 `tmux` 共享模式：允许多个观察者与写入者，Agent 自动化写入通过 `terminal.send` 的 `conflict_mode` 避让人工输入）。Stage A 不引入复杂的终端单写锁/抢占状态机，等真实多端冲突痛点出现后再按需扩展。

### 5.3 账号 / 设备模型、多租户隔离与一键配对
在现有 `PrincipalRecord` 上演进为两级模型（保持向后兼容）：
- **User / Tenant 归属字段**：在 `PrincipalRecord`、`ActiveTerminalOwnership`、`AgentSessionRecord`、`StoredAgentRecord`、`StoredMachineRecord`、Store Namespace、Inbox 消息上增加 `owner_user_id: String`（单用户自托管默认 `"default"`）。
- **跨设备同用户鉴权迁移（关键）**：
  - 当设备 A（`principal_id = "dev_a"`, `owner_user_id = "usr_alice"`）将离线终端/会话 Adopt 到 Cloud 后，Alice 的浏览器（`principal_id = "web_1"`, `owner_user_id = "usr_alice"`）需要能够 `terminal.attach` / `agent.turn_attach`。
  - 因此 `CloudPolicyEngine` 的资源归属校验（`check_terminal_owner`、`check_agent_session_owner`、`can_send_to_agent`、`can_poll_agent`、`EventBus::is_visible`）须从仅比对 `principal.id == owner_principal_id` 升级为优先校验 **`resource.owner_user_id == principal.owner_user_id`**（除非 `admin`），彻底消除手配 `allowed_machines` 漏配风险与跨端被拒问题。
- **防跨租户 `machine_id` 劫持（关键）**：
  - `HubRelay` 与 `redb` 当前以 `machine_id` 为全局主键。多用户场景下若 User B 使用与 User A 相同的 `machine_id` 注册隧道会导致覆盖劫持。
  - **解法**：设备配对时由 Cloud 签发（或校验并锁定）全局唯一的 `machine_id`（`m_<ulid>`），写入该设备 `PrincipalRecord.allowed_machines = [machine_id]` 且绑定 `owner_user_id`；`register_tunnel` 时强制校验该 `machine_id` 未被其他 `owner_user_id` 占用。
- **平滑设备配对（Device Flow，复用现有 `ENROLLMENT_TOKENS`）**：
  - 新增 `POST /v1/auth/device/start` & `POST /v1/auth/device/poll`（或登录态下的 `POST /v1/devices/pair`），底层直接复用现有 `redb::ENROLLMENT_TOKENS` 与 `Authenticator::enroll_with_token` 链路，浏览器确认后签发绑定 `(owner_user_id, machine_id)` 的可吊销设备凭据，替代手工拷贝 `token create`。

### 5.4 任务分发：能力选择器（Selector）+ 离线排队
- 在 `agent.session_open`、`terminal.run`、`machine.exec` 中，除显式 `machine: "<id>"` 外，新增可选 `machine_selector`：

```json
{
  "os": "macos",
  "labels": { "env": "dev" },
  "agent_profile": "claude-code-acp",
  "prefer_online": true
}
```

- **同步/交互类调度（薄而确定）**：在当前 `owner_user_id` 有权的在线 Worker 中按条件过滤（多个匹配时优先最近活跃/低负载设备）。
- **异步排队类（`inbox.send`）**：直接扩展现有 `AgentTarget::Selector`（增加 `os`、`agent_profile`、`machine_labels` 过滤条件），复用既有 `Inbox` 持久化队列与 Worker `InboxBridge` 上线自动拉取机制，不另建第二套任务队列。

### 5.5 安全收紧与存储演进
- **Cloud 安全默认**：默认关闭 `--via`、关闭 `LocalTransport` 隐式 `local_admin`、启用外网 WSS 心跳保活（15s）与按用户连接/带宽限流。
- **存储演进（两步走）**：
  - **阶段 A（个人云 / 小团队单实例）**：继续使用单节点 `redb` + 本地 `blobs/` + 反向代理 HTTPS/WSS，无需引入外部数据库。
  - **阶段 B（公有云多副本 HA）**：将 `StorageHandle` 与 `BlobManager` 抽为 trait（Postgres + S3/R2），并在 `CloudRelay` 前增加跨实例隧道路由层。

---

## 6. `ewe` 集成与双模切换设计

### 6.1 `ewe-bridges` 前置清理（消除协议漂移与空桩）
当前 `../ewe/crates/ewe-bridges/src/sheepcote/` 存在两处需在集成前清理的现状：
1. `protocol.rs` 手写了一份精简版协议类型（已与 `sheepcote-proto` 出现漂移，如 `FeatureFlag::ExecStdio` vs `ExecStderrFrame`），应改为直接依赖 `sheepcote-proto` + `sheepcote-core`（复用 `Frame`、`InMemoryTransport`、`SessionTransport`）。
2. `transport.rs` 中的 `WebSocketTransport` / `SshTunnelTransport` 当前为空桩实现，需替换为真实的 `InMemoryTransport` 适配器与 `sheepcote-transport`（`client` feature）WSS 客户端实现。
3. **同步初始化 vs 异步连接**：`ewe` 的 `AppContext::init()` 是同步函数，构造 `WorkerRuntime` 可在 `init()` 中同步完成，但 `reconcile_existing_holder()`、`AgentDiscovery` 首次扫描、`system.hello` 与 `connect_cloud()` 必须在进入 Tokio 运行时后的 `spawn_bridge_projector()` 阶段异步启动。

### 6.2 统一路由与双模状态机
在 `ewe-bridges/src/sheepcote/` 中引入统一路由层，对 `ewe-core` 与 `ewe-shell` 保持单一 `Bridge` trait，显式维护三种连接状态：

```text
  LocalOnly ──(登录并配置 --cloud-url)──▶ CloudConnected
      ▲                                        │  ▲
      │ (用户主动登出)                    (断网) │  │ (重连+对账成功)
      └────────────────────────────────────────▼  │
                                      CloudDegraded (本机回退 Local)
```

1. **`LocalOnly`（默认，未配置 `--cloud-url`）**
   - `ewe` 启动内嵌 `WorkerRuntime`，`ewe-bridges` 通过 `InMemoryTransport` 直连，事件流只订阅本机 `LocalEventRing`。
   - 如用户手动添加了 SSH 远端 Worker，`ewe-bridges` 内部维护极薄的 `HashMap<MachineId, Client>`，按请求 `machine` 字段分发。
2. **`CloudConnected`（配置了 `--cloud-url` 且已登录）**
   - `ewe` 内嵌的 `WorkerRuntime` 调用 `connect_cloud(...)` 建立反向隧道，将本机（含离线期间已开的终端/会话与扫描到的 Agent）注册并 Adopt 到 Cloud。
   - `ewe-bridges` 控制面与事件订阅统一走 Cloud 客户端（**暂停消费本地 `InMemoryTransport` 事件，防止重复投递 `DomainEvent`**），获得全局多机视图、远程 Session 接管与任务分发。
3. **`CloudDegraded`（断网降级 / Graceful Fallback）**
   - Cloud 连接中断时，`ewe` UI 提示“云端离线（已切换至本地模式）”，`ewe-bridges` 自动将本机 `machine_id` 的请求与事件订阅切回本地 `InMemoryTransport`（远端机器请求明确返回离线错误），本机终端和本地 Agent 不中断；
   - Cloud 重连并完成 `register_tunnel` 对账后，重新切回 `CloudConnected` 并以 `events.poll` 同步全局状态。

---

## 7. 分阶段实施路线

| 阶段 | 目标 | 核心改动范围 | 验收标准 |
|---|---|---|---|
| **Phase 1: Feature 拆分与改名（建议拆为两个独立 PR）** | PR-1a 纯机械改名 `hub` → `cloud`（零行为变更）；PR-1b 拆分 `sheepcote-runtime`（`worker`/`cloud`）与 `sheepcote-transport`（`client`/`server`）依赖 | `src/cli/`、`sheepcote-core`、`sheepcote-runtime`、`sheepcote-transport`、`Cargo.toml` | `sheepcote cloud` 可启动（`hub` 别名兼容）；`cargo tree --no-default-features -F worker` 不含 `redb`/`sheepcote-storage` |
| **Phase 2: Worker 完备化（面向 `ewe` 离线可用）** | `AgentDiscovery`（复用 `presets.rs`）+ 内存 `LocalEventRing`/`events.poll` + 本地 `agent.*` 薄门面 + `ewe --internal-holder` | `sheepcote-runtime` (`harness/`, `router.rs`)、`sheepcote-proto`、`../ewe` | 不起 Cloud，`ewe` 内嵌 Worker 可自动扫出本机 ACP Agent、拉起 detached holder 跑终端（关闭 `ewe` 后重连不丢 PTY）、跑本地 Agent 对话与事件补拉 |
| **Phase 3: Cloud 纳管与动态上云** | `Worker` 动态连/断 Cloud；`register_tunnel` 双向 Adopt+Prune 终端与会话并聚合能力清单；更新 OpenRPC schema | `sheepcote-proto`、`schema/current.openrpc.json`、`sheepcote-runtime` (`machine.rs`, `router.rs`) | `schema_guard` 通过；`ewe` 离线开终端/Agent 会话 → 登录 Cloud → 另一端浏览器可直接 `terminal.attach` / `agent.turn_attach` 接管 |
| **Phase 4: Cloud 账号/设备隔离与任务分发** | `owner_user_id` 跨设备归属校验、全局唯一 `machine_id` 防劫持、Device Flow 配对（复用 `ENROLLMENT_TOKENS`）、`machine_selector` 与 `AgentTarget::Selector` 扩展 | `sheepcote-proto`、`sheepcote-storage`、`sheepcote-transport`、`sheepcote-runtime` | 多用户硬隔离 + 同用户跨设备 Adopt 接管 + 同名 `machine_id` 防劫持测试通过；按 `agent_profile` 分发任务，离线设备重连自动接单 |
| **Phase 5: `ewe` 双模无缝切换与断网降级** | `ewe-bridges` 替换 `protocol.rs` 与空桩传输层，实现 `LocalOnly` ↔ `CloudConnected` ↔ `CloudDegraded` 状态机 | `../ewe/crates/ewe-bridges`、`../ewe/crates/ewe-core`、`../ewe/src/bootstrap.rs` | 拔网线/停 Cloud 时 `ewe` 本地终端不断、无重复事件、UI 自动降级，恢复后自动重连对账 |
