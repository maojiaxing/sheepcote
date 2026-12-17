# Sheepcote MCP-on-ACP 跨机工作区（`AbstractFileSystem` + `Bash/Exec` + `Terminal PTY`）详细设计文档

**目标仓库**：`maojiaxing/sheepcote`  
**前置基线**：[`docs/designs/agent_harness_acp_design.md`](./agent_harness_acp_design.md)（Agent Harness、ACP 多后端、`HubRelay` 跨机流与三层 `PermissionBroker` 已落地）  
**实机标杆基线**：`@razorbackdb/pi-acp@0.0.36`（已实机验证 `initialize`：`mcpCapabilities: { http: true, sse: false }`、`sessionCapabilities: { list, delete, resume, close, fork }`，支持 `session/new|load|resume|fork` 透传 `stdio`/`http` `mcpServers`，依赖 `pi >= 1.0.0`）  
**核心受影响模块**：
- `crates/sheepcote-proto/src/{methods/{filesystem.rs,agent.rs,system.rs,machine.rs,terminal.rs},openrpc.rs,frame.rs}`
- 新增 `crates/sheepcote-fs/`（独立 crate：`AbstractFileSystem`、`LocalPathJailFs`、`AbstractExecutor`、`LocalProcessExecutor`、`FsMountTable`、`ClientWorkspaceHandler`、`diff`，避免污染 `sheepcote-holder` 与循环依赖）
- `crates/sheepcote-core/src/{config.rs,local_transport/}`
- `crates/sheepcote-transport/src/lib.rs`（`LocalTransport` Plain→Framed 升级保留 `FeatureFlag`）
- `crates/sheepcote-runtime/src/{security.rs,scheduler.rs,session.rs,services/{system.rs,filesystem.rs,terminal.rs,agent.rs,router.rs},harness/{mod.rs,manager.rs,permission.rs,acp/{codec.rs,mod.rs,pool.rs,mapper.rs},mcp/}}`
- `src/{main.rs,cli/mcp_bridge.rs}`

**状态**：Finalized Draft (v2.2 — v2.1 全量工作区设计 + 补全通用第三方 MCP 跨机透传路径 2A)

---

## 1. 背景、设计目标与非目标

### 1.1 现状与核心缺口

当前 `sheepcote` 已经完成基于 ACP 的托管 Agent 执行层与基础 MCP 静态配置下发（Hub `store` 的 `system:mcp/*` + Worker `profile.mcp_refs` → ACP `session/new|load|resume|fork` 的 `mcpServers`）。但在核心业务场景——**“允许远程 Worker 上的 ACP Agent 安全读写本地客户端（或其他机器）上的文件”**——上存在四个结构性缺口：

1. **ACP 原生 `fs/*` 能力不足且路径语义冲突**：ACP 原生仅定义 `fs/read_text_file` 与 `fs/write_text_file`，缺少 `list`/`glob`、`search`/`grep`、`patch`/`edit`、`stat`；单机路径空间易与远程 Agent 的 `cwd` 冲突；且主流 ACP Agent 默认优先使用自身内置本地工具。
2. **原生 `mcpCapabilities.acp` 生态尚未普及**：包括实机标杆 `@razorbackdb/pi-acp@0.0.36` 在内的大多数 ACP Agent 仍不支持 `type: "acp"`，仅支持标准 `stdio`（及部分 `http`）`mcpServers`。需要统一的 MCP-on-ACP 代理层与零端口 `Stdio ↔ LocalTransport` 降级桥接。
3. **现有 `filesystem.*` 缺少探索与并发保护原语**：[`crates/sheepcote-proto/src/methods/filesystem.rs`](../../crates/sheepcote-proto/src/methods/filesystem.rs) 仅有 `read`/`write`/`edit`/`upload`/`download`，缺少目录列举（`list`）、目标端本地搜索（`search`）、元信息（`stat`）以及防静默覆盖的 `expected_sha256` 乐观锁（CAS）。
4. **本地客户端存在两种部署形态**：用户本机可能运行了常驻 `sheepcote core` Worker（有 `machine_id`），也可能只是临时运行的纯轻量客户端（CLI / IDE 插件 / Desktop App，仅有连向 Hub 的 Framed 会话）。两者必须共享同一套文件系统语义、沙箱实现与上层 Agent 体验。

### 1.2 设计目标

- **G1 — `AbstractFileSystem` 统一抽象（借鉴 Hermes Agent `FileOperations`）**：在独立 crate `sheepcote-fs` 中提炼 `AbstractFileSystem` Trait、结构化结果（行/字节分页、二进制探测、`sha256` CAS、统一 Diff）与 `LocalPathJailFs` 本地沙箱实现，供 Worker `FilesystemService` 与轻量客户端共用，同时保持 `sheepcote-core` / `sheepcote-holder` 极简无膨胀。
- **G2 — MCP-on-ACP 双下沉通道**：在 Worker 内引入 `McpFsServer`（将 `AbstractFileSystem` 暴露为标准 MCP Tools），按 `agentCapabilities.mcpCapabilities.acp` 自动路由至：
  - **路径 A（原生）**：复用 `AcpConn` 反向 RPC `mcp/message`（零子进程、零端口）；
  - **路径 B（兼容降级，Phase 2 标杆）**：当 Agent 不支持 `mcpCapabilities.acp`（如 `@razorbackdb/pi-acp@0.0.36`）时，自动注入极轻量的 `sheepcote mcp-bridge`（`Stdio ↔ LocalTransport` 转发器），零本地监听端口，开箱即用。
- **G3 — 统一支持「本地跑 Worker（`Machine` 挂载）」与「不跑 Worker（`Client` 挂载）」**：对远程 Agent、Worker `McpFsServer` 与审批流完全透明；形态 A 走专用内部 `filesystem._worker_fs_op`（直通目标机 `LocalPathJailFs`，零 DTO 翻译损耗且不扩大普通 `member` 删除权限面），形态 B 走客户端 Ch 0 反向 RPC `client.fs_op`。
- **G4 — 纵深防御与一致性保障**：默认零挂载、会话级显式只读/读写声明、Hub 侧防困惑代理人（Confused Deputy）多维鉴权、目标端以 `jail_root` 为锚点的零信任 `LocalPathJailFs` + 统一大小写不敏感 `deny_globs`、`expected_sha256` CAS 原子防覆盖、`PermissionPrompt` 强类型来源隔离 + 零 RTT 预览 Diff 审批。
- **G5 — OpenRPC 零破坏性演进与 8 大命名空间整洁**：继续保持现有 8 个公开命名空间（`filesystem.*` + `agent.*` 增量扩展），`schema_is_backward_compatible` 与 `herdr` 兼容层 100% 零破坏、无需 `redb` Schema 迁移。
- **G6 — 四链路对等与高可靠传输**：SSH Framed、WebSocket Framed、`--via` 管道与 Standalone 四链路行为完全一致；Ch 0 分层调度防队头阻塞与 45s Keepalive 误杀；超限拦截防 `FrameTooLarge` 断连；`pending_rpcs` RAII 防泄漏。
- **G7 — 高兼容跨机命令执行（`exec_*`）与交互式 PTY 旁观（`term_*`）**：在同一个虚拟 MCP Server（`sheepcote_workspace`）上按挂载策略增量暴露跨平台高兼容 Bash/Shell 执行（`exec_run`/`exec_wait`/`exec_kill`，支持同步优先 + 自动转异步 `job_id` 规避 MCP 60s 超时、头尾截断与进程组强杀）以及形态 A 专属托管 PTY 终端（`term_run`/`term_read`/`term_wait`/`term_send`/`term_interrupt`/`term_kill`，支持人类实时 `terminal.attach` 旁观与 `RespectHuman` 接管避让）。
- **G8 — 通用第三方 MCP 跨机透明中转（Path 2A）**：在不新增 `HubRelay` 反向流通道的前提下，复用全双工 Ch 0（`agent._hub_mcp_message`）与同一个 `McpBridgeHost` 监听端点，按 `server_id` 透传位于本地客户端（`Client`）、其他内网 Worker（`Machine`）或 Hub 托管（`Hub`，凭据永不出 Hub）的任意第三方 MCP Server，并在 Hub 保留工具级白名单/审计与目标端断连自动补握手（Auto-Reinitialize）。

### 1.3 非目标（Non-Goals）

- 不实现 FUSE / NFS / virtio-fs 等内核态虚拟文件系统挂载。
- 不透明劫持远程 Agent 内置 `bash` 子进程的系统调用（远程 Agent 内置 `bash` 仍运行在远程 Worker 本地；操作本地客户端/目标机器项目时，由 Agent 显式调用 `sheepcote_workspace` 暴露的 `fs_*` / `exec_*` / `term_*` 工具）。
- 形态 B（纯轻量客户端，无 `sheepcote-holder`）**不提供完整托管 PTY（`term_*`）**，仅提供轻量的 `fs_*`、`exec_*` 与本地第三方 MCP 透传；交互式 PTY 旁观（`term_*` + `terminal.attach`）专属于形态 A（本地跑 Worker）。
- Phase 1–6 内联单次读写、命令输出与通用 MCP 报文受 **Ch 0 序列化预算 `<= 1.5 MiB`** 约束；超大二进制跨客户端流式搬运与 `Ch >= 1` 透明字节流 MCP 隧道留作 Phase 7 按需扩展。
- Phase 1–6 **`InboxBridge`（`run_turn_direct`）默认不启用跨机 `fs_mounts` 与 `mcp_relays`**（`InboxBridge` 使用 Worker 本地合成 `ags_ib_*` 会话 ID，不在 Hub `redb::agent_sessions` 注册）。
- 通用第三方 MCP 透传**不支持**下游 MCP Server 反向发起需要 LLM 推理的 `sampling/createMessage`（一律返回 `-32601 MethodNotFound`，防递归推理放大攻击）。

---

## 2. 整体架构与双形态统一拓扑

### 2.1 系统架构与数据流

```mermaid
flowchart TB
    subgraph RemoteWorker["远程 Worker (执行 ACP Agent)"]
        Agent["ACP Agent 进程\n(@razorbackdb/pi-acp@0.0.36 / gemini / ...)"]
        subgraph TransportAdapter["MCP-on-ACP 双下沉适配层"]
            NativeAcp["路径 A: 原生 ACP\nAcpConn 常驻 mcp/message"]
            StdioBridge["路径 B: 兼容降级 (标杆)\nsheepcote mcp-bridge\n(Stdio <-> LocalTransport + Token)"]
        end
        McpFs["McpFsServer (SessionFsState)\n(Tools: fs_mounts/stat/list/search\n read/write/patch/delete)"]
        Perm["CompositePermissionBroker\n(强类型 PermissionSource 隔离\n + 零 RTT 预览 Diff)"]
        RemoteBackend["RemoteHubFsBackend\n(动态 HubSessionProvider)\n发 agent._hub_fs_op"]
    end

    subgraph Hub["HubRuntime (权威控制面与跨机路由)"]
        Auth["内部隧道拦截 (dispatch_inner 前置)\n• 校验 session.is_some() & relay.machine_id_for_conn\n• 校验 session Active / turn Active / session.access\n• 按 owner_principal_id 限流与重鉴权"]
        MountRouter["FsMountRouter"]
        ClientReg["ClientMountRegistry\n(内存: session_id -> bound_conn_id + in_flight cancel)"]
        Relay["HubRelay\n(Machine 隧道 & forward_rpc + timeout)"]
        SessReg["SessionRegistry\n(Client Framed 会话 & get(conn_id))"]
    end

    subgraph TargetMachine["形态 A: 本地跑 Worker (Machine 挂载)"]
        WorkerFsOp["内部 filesystem._worker_fs_op\n(jail_root=root_path + allow_delete + deny_globs)"]
        JailA["LocalPathJailFs (sheepcote-fs)"]
    end

    subgraph TargetClient["形态 B: 纯轻量客户端 (Client 挂载, 无 Worker)"]
        ClientRpc["ClientFsMountHandler\n(校验 (session_id, mount_id) 处理 client.fs_op)"]
        JailB["LocalPathJailFs (sheepcote-fs)"]
    end

    Agent <-->|"mcpCapabilities.acp=true"| NativeAcp
    Agent <-->|"fallback (pi-acp@0.0.36)"| StdioBridge
    NativeAcp <--> McpFs
    StdioBridge <--> McpFs
    McpFs --> Perm
    McpFs --> RemoteBackend

    RemoteBackend <-->|"Ch 0 内部 RPC (LongWait, <=1.5MiB 预算)\nagent._hub_fs_op"| Auth
    Auth --> MountRouter

    MountRouter -->|"MountTarget::Machine"| Relay
    Relay <-->|"内部 filesystem._worker_fs_op"| WorkerFsOp
    WorkerFsOp --> JailA

    MountRouter -->|"MountTarget::Client"| ClientReg
    ClientReg --> SessReg
    SessReg <-->|"Ch 0 反向 RPC (LongWait)\nclient.fs_op"| ClientRpc
    ClientRpc --> JailB
```

### 2.2 两种形态的边界收敛对比

| 层次 | 形态 A：本地跑 Worker（`Machine` 挂载） | 形态 B：不跑 Worker 纯客户端（`Client` 挂载） | 是否共用代码 |
| :--- | :--- | :--- | :--- |
| **ACP Agent & MCP Tools** | 看到 `mount://<mount_id>/<rel_path>` | 看到 `mount://<mount_id>/<rel_path>` | **100% 共用** |
| **Worker `McpFsServer` & 审批** | `RemoteHubFsBackend` + `CompositePermissionBroker` | `RemoteHubFsBackend` + `CompositePermissionBroker` | **100% 共用** |
| **Worker → Hub 回源** | `agent._hub_fs_op`（Ch 0 `LongWait`） | `agent._hub_fs_op`（Ch 0 `LongWait`） | **100% 共用** |
| **Hub 路由分支** | 按 `owner` 重鉴权 → `HubRelay::forward_rpc` 调 `filesystem._worker_fs_op` | 查 `ClientMountRegistry` → `SessionRegistry::get` 反向调 `client.fs_op` | 薄分支路由 |
| **本地文件执行与沙箱** | `FilesystemService` → `LocalPathJailFs`（锚定 `jail_root`） | `ClientFsMountHandler` → `LocalPathJailFs`（锚定本地目录） | **100% 共用（`sheepcote-fs`）** |
| **断连与后台语义** | 常驻后台、CAS 自动重连、支持纯 HTTP 控制面发起交互 Turn | 强绑客户端 Framed 连接；断连即解绑，重连调 `agent.mount_bind` 恢复 | 各自最优语义 |

### 2.3 Crate 依赖边界与受影响模块清单

为严格遵守工作区无环依赖（`sheepcote-core → sheepcote-proto`）并保持 `sheepcote-holder` 极简（零 `regex`/`globset`/`sha2` 依赖），采用如下分层：

```text
sheepcote-proto (纯线缆 DTO + OpenRPC Schema，含 FsOpRequest / FsOpResult / AgentFsMountSpec)
       ▲
       ├── sheepcote-core (配置 + 轻量 LocalTransport + 端口 trait，继续供 sheepcote-holder 轻量依赖)
       ├── sheepcote-fs   (新增 crate: AbstractFileSystem + LocalPathJailFs + FsMountTable + diff + ClientFsMountHandler; 依赖 regex/globset/sha2/base64/dunce/tokio)
       └── sheepcote-runtime (依赖 sheepcote-proto + sheepcote-core + sheepcote-fs + subtle)
```

| Crate / 路径 | 新增 / 修改内容 |
| :--- | :--- |
| `Cargo.toml` | 新增工作区成员 `crates/sheepcote-fs`；工作区依赖补充 `regex = "1"`、`globset = "0.4"` |
| `crates/sheepcote-proto/src/methods/filesystem.rs` | `FilesystemReadResult` 追加 `sha256`；`Write`/`Edit` 追加 `expected_sha256`；新增公开 `Filesystem{Stat,List,Search}{Params,Result}`；新增统一线缆 `FsOpRequest`、`FsOpResult`、`FsEntryKind`、`FsListEntry`、`FsSearchMatch` |
| `crates/sheepcote-proto/src/methods/agent.rs` | 新增 `AgentFsAccessMode`、`AgentFsMountTargetKind`、`AgentFsMountSpec`、`AgentMountBindParams/Result`；扩展 `AgentSessionOpenParams`、`AgentSessionForkParams`、`AgentSessionRecord`、`AgentProfileInfo`、`AgentHarnessCapabilities`、`AgentTurnStreamEvent::PermissionRequested.diff` |
| `crates/sheepcote-proto/src/methods/system.rs` | `FeatureFlag` 新增 `ClientFsMount`（同步更新 `json_schema` 描述与 `schema_guard.rs`） |
| `crates/sheepcote-proto/src/openrpc.rs` | 注册 `filesystem.{stat,list,search}` 与 `agent.mount_bind`；更新 `schema/current/` |
| `crates/sheepcote-fs/`（新增 crate） | `lib.rs`（`AbstractFileSystem` Trait）、`mount.rs`（`FsMountTable` / `normalize_rel_path`）、`local_jail.rs`（`LocalPathJailFs` + Windows/Unix 完整沙箱 + 默认 `deny_globs`）、`diff.rs`（有界 Unified Diff）、`client_handler.rs`（`ClientFsMountHandler`） |
| `crates/sheepcote-core/src/{config.rs,local_transport/}` | `HubConfig` 新增 `agent_fs_op_timeout_s`；`WorkerConfig` 新增 `agent_fs_op_timeout_s`、`agent_fs_max_concurrent_ops`、`agent_fs_max_total_in_flight`、`agent_fs_max_inline_bytes`；`AgentProfileConfig` 新增 `allow_fs_mounts`、`allow_client_fs_mounts: Option<bool>`、`allow_policy_client_writes`；`local_transport` 新增跨平台 `bind_endpoint`/`connect_endpoint` |
| `crates/sheepcote-transport/src/lib.rs` | `handle_local_connection` Plain→Framed 升级将 `HelloResult.features` 传入 `FramedStreamTransport::with_initial_features` |
| `crates/sheepcote-runtime/src/{scheduler.rs,session.rs}` | `OutboundScheduler` 拆分小控制帧（Tier 0）与大块 Ch 0 帧（Tier 1）；`classify_method` 将 `filesystem.{list,search}`、`agent._hub_fs_op`、`filesystem._worker_fs_op`、`client.fs_op` 归入 `LongWait`；`SessionHandle::call_rpc` 增加超限拦截与 RAII `pending_rpcs` 清理；新增 `SessionRegistry::get(conn_id)` |
| `crates/sheepcote-runtime/src/{security.rs,services/{system.rs,filesystem.rs,agent.rs,router.rs}}` | `services/system.rs` 支持 `FeatureFlag::ClientFsMount`；`security.rs` 在 `is_admin()` 前硬拒 `agent._hub_*`、`filesystem._worker_*`、`client.*`；`services/filesystem.rs` 委托 `LocalPathJailFs` 并新增 `stat`/`list`/`search` 及内部 `worker_fs_op`；`router.rs` 实现 `FsMountRouter`、`ClientMountRegistry`、前置隧道拦截、预注册 `turn_id`、`local-admin` 特判与动态 `HubSessionProvider` |
| `crates/sheepcote-runtime/src/harness/` | `PermissionPrompt` 新增 `source` 与 `diff`、`decide_interactive` 修复并发翻抖；`AcpConn` 拆分 `persistent_{request,notification}` 与 `turn_{request,notification}` 并支持 `add_redacted_secret`；`PooledAcpEntry` 持有 `McpBridgeHost`；`HarnessManager` 持有 `SessionFsState`；`Harness::fork_session` 透传 `HostBridges` 与 `fs_mounts`；新增 `harness/mcp/` |
| `src/{main.rs,cli/mcp_bridge.rs}` | `src/main.rs` 改为同步 `fn main()` 按子命令构建运行时（`Command::McpBridge` 用 `current_thread` 并加入 `quiet_stdout`）；新增 `src/cli/mcp_bridge.rs` |

---

## 3. 公共抽象层：`AbstractFileSystem` 与 `LocalPathJailFs`（`sheepcote-fs`）

### 3.1 统一线缆操作模型（定义在 `sheepcote-proto/src/methods/filesystem.rs`）

借鉴 Hermes Agent `FileOperations` 的核心实践——**结构化返回值、行/字节分页、二进制自动探测、`sha256` 乐观锁、目标端本地搜索、严格序列化体积预算**：

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum FsEntryKind {
    File,
    Dir,
    Symlink,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct FsListEntry {
    pub rel_path: String,
    pub kind: FsEntryKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mtime_ms: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct FsSearchMatch {
    pub rel_path: String,
    pub line_number: u32,
    pub line_text: String,            // 单行截断 <= 2 KiB
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub before: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub after: Vec<String>,
}

/// 统一跨机文件系统操作枚举（同时用作 `agent._hub_fs_op`、`filesystem._worker_fs_op` 与 `client.fs_op` 载荷）
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum FsOpRequest {
    Stat {
        #[serde(default)]
        path: String,                 // 逻辑相对路径；"" 或 "." 表示挂载根
    },
    List {
        #[serde(default)]
        path: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        glob: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        max_depth: Option<u32>,       // 默认 2，范围 1..=16（0 返 InvalidParams）
        #[serde(default, skip_serializing_if = "Option::is_none")]
        max_entries: Option<u32>,     // 默认 200，上限 1000
        #[serde(default)]
        include_hidden: bool,
    },
    Search {
        #[serde(default)]
        path: String,                 // 限定子目录或单文件
        query: String,                // 非空，否则 InvalidParams
        #[serde(default)]
        is_regex: bool,
        #[serde(default)]
        case_sensitive: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        file_glob: Option<String>,    // 不含 '/' 时自动按 "**/{glob}" 匹配文件名
        #[serde(default, skip_serializing_if = "Option::is_none")]
        max_depth: Option<u32>,       // 默认 16，上限 32
        #[serde(default, skip_serializing_if = "Option::is_none")]
        max_matches: Option<u32>,     // 默认 100，上限 500
        #[serde(default, skip_serializing_if = "Option::is_none")]
        context_lines: Option<u32>,   // 默认 0，上限 5
    },
    Read {
        path: String,                 // 必须非空，拒绝挂载根
        /// 行模式（1-based）：与 `offset_bytes` 互斥，同时提供返回 InvalidParams
        #[serde(default, skip_serializing_if = "Option::is_none")]
        start_line: Option<u32>,      // 1-based，0 返回 InvalidParams
        #[serde(default, skip_serializing_if = "Option::is_none")]
        max_lines: Option<u32>,       // 默认 400，范围 1..=2000
        /// 字节模式：与 `start_line`/`max_lines` 互斥
        #[serde(default, skip_serializing_if = "Option::is_none")]
        offset_bytes: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        max_bytes: Option<u64>,       // 默认 512 KiB，硬上限 1 MiB，同时受序列化 1.5 MiB 预算动态截断
    },
    Write {
        path: String,                 // 必须非空，拒绝挂载根
        /// 必须且仅能提供 content_utf8 与 content_b64 之一（XOR）
        #[serde(default, skip_serializing_if = "Option::is_none")]
        content_utf8: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        content_b64: Option<String>,
        #[serde(default)]
        create_parents: bool,
        /// 乐观锁：匹配当前文件 sha256；`"__absent__"` 表示仅允许原子新建（O_CREAT|O_EXCL）
        #[serde(default, skip_serializing_if = "Option::is_none")]
        expected_sha256: Option<String>,
    },
    Patch {
        path: String,                 // 必须非空，拒绝挂载根
        edits: Vec<TextEdit>,         // 非空，上限 64 条；单条 old_text 不可为空
        #[serde(default, skip_serializing_if = "Option::is_none")]
        expected_sha256: Option<String>,
    },
    Delete {
        path: String,                 // 必须非空，硬拒删除挂载根！
        #[serde(default)]
        recursive: bool,              // 非空目录必须显式 true，否则返回 Conflict
        #[serde(default, skip_serializing_if = "Option::is_none")]
        expected_sha256: Option<String>, // 仅适用于普通文件，对目录指定返回 InvalidParams
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum FsOpResult {
    Stat {
        exists: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        kind: Option<FsEntryKind>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        size_bytes: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        mtime_ms: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        sha256: Option<String>,       // 仅对 <= 16 MiB 普通文件计算
    },
    List {
        entries: Vec<FsListEntry>,    // 按 POSIX rel_path 字典序稳定排序
        truncated: bool,
    },
    Search {
        matches: Vec<FsSearchMatch>,
        truncated: bool,
        files_scanned: u32,
    },
    Read {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        content_utf8: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        content_b64: Option<String>,
        is_binary: bool,
        size_bytes: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        total_lines: Option<u32>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        returned_start_line: Option<u32>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        returned_end_line: Option<u32>,
        truncated: bool,
        /// 文件 <= 16 MiB 时返回整文件 SHA-256；> 16 MiB 时为 None（防大文件读放大）
        #[serde(default, skip_serializing_if = "Option::is_none")]
        sha256: Option<String>,
    },
    Write {
        bytes_written: u64,
        sha256: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        unified_diff: Option<String>, // 限 <= 12 KiB
    },
    Patch {
        edits_applied: u32,
        sha256: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        unified_diff: Option<String>, // 限 <= 12 KiB
    },
    Delete {
        deleted: bool,                // 目标不存在时幂等返回 deleted: false
    },
}
```

在 `crates/sheepcote-fs/src/lib.rs` 中定义核心 Trait：

```rust
#[async_trait]
pub trait AbstractFileSystem: Send + Sync {
    async fn execute(&self, mount_id: &str, op: FsOpRequest) -> Result<FsOpResult, RpcError>;
}
```

### 3.2 虚拟挂载路径规范（`FsMountTable`）

- **标准 URI 格式**：`mount://<mount_id>/<rel_path>`（`Stat`/`List`/`Search` 允许省略尾路径表示为根目录 `mount://<mount_id>`）；
- **`mount_id` 语法**：正则 `^[a-zA-Z0-9_-]{1,64}$`；单会话最多 `16` 个挂载且 `mount_id` 不可重复；
- **纯词法相对路径规范化（`normalize_rel_path`）**：
  1. 拒绝 `\0` 控制字符、Windows 盘符前缀（如 `C:`、`\\?\`）、UNC 路径与任何含 `:` 的 NTFS ADS 组件；
  2. 将 `\` 统一归一化为 `/`；去掉前导与重复 `/`、忽略 `.`；
  3. **任何 `..` 组件一律直接返回 `InvalidParams`**；
  4. 在所有平台上拒绝 Windows 保留设备名组件（`CON`、`PRN`、`AUX`、`NUL`、`COM1..9`、`LPT1..9`）及 8.3 短名逃逸（复用 [`security.rs:777-884`](../../crates/sheepcote-runtime/src/security.rs#L777-L884) 既有单测规则）；
  5. 输出纯 POSIX 相对路径（根目录为 `""`）。

### 3.3 `LocalPathJailFs` 实现、并发与操作语义定稿

`LocalPathJailFs` 由 Worker 的 `FilesystemService` 与轻量客户端的 `ClientFsMountHandler` 共用，强制遵守以下确定性语义：

1. **挂载根不可破坏（Root Protection）**：
   - `Delete` / `Write` / `Patch` / `Read` 收到空 `rel_path`（`""`）时，**硬拒 `ErrorKind::InvalidParams("cannot operate on mount root")`**。
2. **Symlink 越狱拦截与 TOCTOU 防护**：
   - 挂载初始化时对 `root` 执行 `dunce::canonicalize`，所有路径校验在目标端完成（Windows 下采用大小写不敏感 `path_starts_with_platform`）；
   - `Stat` 先查 `tokio::fs::symlink_metadata`：若为普通 symlink 且目标越出 `canonical_root` 或悬空，返回 `ErrorKind::Forbidden`；否则可准确返回 `FsEntryKind::Symlink` 或目标元信息；
   - `List` / `Search` 强制 `follow_symlinks = false`，遇到指向 `canonical_root` 外部的 symlink 直接跳过；
   - Unix 上对文件打开/删除/递归删除优先使用目录描述符相对调用（`openat` / `unlinkat` + `O_NOFOLLOW`）防目录替换 symlink 竞态；
   - 同一物理路径的 `Write` / `Patch` / `Delete` 由进程内按规范路径键控的 `Mutex` 串行化，避免同进程内 CAS 竞态。
3. **统一大小写不敏感 `deny_globs`（ADR-4 定稿：双端默认一致启用）**：
   - 无论 `Machine` 挂载还是 `Client` 挂载，默认均对相对路径做**小写归一化后的 Glob 匹配**，拦截以下高危路径（允许用户在本地挂载配置中显式覆盖/放行）：
     - `.git/hooks/**`、`.git/config`
     - `**/.ssh/**`、`**/.gnupg/**`
     - `**/.env`、`**/.env.*`
     - `**/*.pem`、`**/*.key`、`**/id_rsa*`、`**/id_ed25519*`
     - `**/.aws/credentials`、`**/.kube/config`、`**/.npmrc`、`**/.pypirc`、`**/.docker/config.json`、`**/.netrc`
     - `**/node_token.json`、`**/node_identity.key`
   - `deny_globs` 对全部操作生效：`List` 与 `Search` 静默跳过命中条目，`Stat`/`Read`/`Write`/`Patch`/`Delete` 返回 `ErrorKind::Forbidden`。
4. **原子写与 `expected_sha256` 精确 CAS**：
   - **`expected_sha256 == Some("__absent__")`**：使用 `OpenOptions::new().write(true).create_new(true)`（`O_CREAT | O_EXCL`）原子新建，若文件已存在立即返回 `ErrorKind::Conflict`（彻底杜绝 `rename` 竞态覆写）；
   - **覆写已有文件**：在同路径锁内计算当前 `sha256`，不匹配立即返回 `ErrorKind::Conflict`（`details: { current_sha256 }`）；写入同目录隐藏临时文件 `.sheepcote_tmp_<ulid>` + `sync_data`，通过保留 Windows 重试语义的 `move_file_with_retry` 原子替换（**当 `create_parents == false` 时严禁自动 `create_dir_all`**）；
   - **`Write` 载荷校验**：`content_utf8` 与 `content_b64` 必须严格 XOR（同时提供或都省略返 `InvalidParams`），解码后字节数 `<= max_inline_bytes`（硬上限 `1 MiB`）。
5. **`Read` 模式与序列化预算**：
   - `start_line`/`max_lines`（行模式）与 `offset_bytes`（字节模式）互斥，同时提供返 `InvalidParams`；`start_line == Some(0)`、`max_lines == Some(0)`、`max_bytes == Some(0)` 均返 `InvalidParams`；
   - 通过前 `8 KiB` 是否含 `\0` 或非法 UTF-8 判定 `is_binary`：二进制文件返回 `is_binary: true, content_b64: Some(...)` 且行字段为 `None`；
   - **动态序列化预算防炸帧**：读取文本拼装时实时跟踪 JSON 转义后估算字节数，确保整条 `FsOpResult::Read` JSON 严格 **`<= 1.5 MiB`**，超限按 UTF-8 字符/行边界截断并置 `truncated = true`。
6. **`Patch` 精确替换与 CRLF 兼容（ADR-3 定稿）**：
   - `edits` 不可为空（上限 64 条）、每条 `old_text` 不可为空；目标文件非合法 UTF-8 明确返 `ErrorKind::InvalidParams("cannot patch binary/non-UTF-8 file")`；
   - 顺序全内存原子执行：
     1. 先尝试精确字面匹配 `old_text`，要求匹配次数 **`== 1`**；
     2. 若匹配次数为 `0` 且原文件采用 CRLF（`\r\n`）换行，且 `old_text` 含 `\n`（不含 `\r\n`），自动将 `old_text` 与 `new_text` 中的 `\n` 转为 `\r\n` 再匹配一次（同样要求次数 `== 1`），保持原文件 CRLF 换行风格不变；
     3. 匹配次数为 `0` 或 `> 1` 时原子中止不落盘，返回 `ErrorKind::InvalidParams`（附 `details: { edit_index, match_count }`）。
7. **有界 `List`、`Search` 与可取消 `spawn_blocking`**：
   - `List`：深度 `1..=16`（`1` = 仅直接子项），结果按 POSIX `rel_path` 字典序排序后截取 `max_entries`（并受 `1.5 MiB` 序列化预算二次截断），不提供游标分页（截断后由 Agent 缩小 `path`/`glob`）；
   - `Search`：`regex::RegexBuilder::new(&query).size_limit(1 << 20).dfa_size_limit(1 << 20)` 防 ReDoS；默认跳过 `.git/`、`target/`、`node_modules/`（若 `path` 显式指向其中则仅过滤其子目录）；跳过二进制与 `> 2 MiB` 单文件；**单行截断 `<= 2 KiB`**、总匹配文本 `<= 256 KiB`、**总扫描文件 `<= 5000` 且总扫描字节 `<= 64 MiB`**；
   - 所有磁盘扫描通过 `tokio::task::spawn_blocking` 执行，**必须传入 `Arc<AtomicBool>` 取消标志与 `Instant` 截止时间**——外层 `timeout` 或 Turn 取消触发时立即置位，后台线程在下一个文件/行检查点立即退出，防止僵尸阻塞线程打爆 Tokio 阻塞池。

---

## 4. 协议契约与 OpenRPC 增量设计

保持现有 8 大命名空间、`schema_is_backward_compatible` 全绿、`herdr` 兼容层零暴露、零 `redb` Schema 迁移。

### 4.1 `filesystem.*` 公开与内部契约（ADR-1 选定方案 A）

1. **既有公开 DTO 非破坏性追加**：
   - `FilesystemReadResult` 追加 `#[serde(default, skip_serializing_if = "Option::is_none")] pub sha256: Option<String>`；
   - `FilesystemWriteParams` / `FilesystemEditParams` 追加 `#[serde(default, skip_serializing_if = "Option::is_none")] pub expected_sha256: Option<String>`。
2. **新增 3 个公开只读 OpenRPC 方法**（**不新增公开 `filesystem.delete`**，避免因 `role="member"` 通配 `filesystem.*` 意外扩大普通成员的删除权限面）：
   - `filesystem.stat`（`Immediate`）：`FilesystemStatParams { machine?, path }` → `FsOpResult::Stat` 同构字段；
   - `filesystem.list`（`LongWait`）：`FilesystemListParams { machine?, path?, glob?, max_depth?, max_entries?, include_hidden? }` → `{ entries, truncated }`；
   - `filesystem.search`（`LongWait`）：`FilesystemSearchParams { machine?, path?, query, is_regex?, case_sensitive?, file_glob?, max_depth?, max_matches?, context_lines? }` → `{ matches, truncated, files_scanned }`。
3. **新增 1 个内部 Hub → Worker 挂载执行方法：`filesystem._worker_fs_op`**（不进入公开 OpenRPC，`LongWait`，供形态 A `Machine` 挂载使用）：
   ```rust
   #[derive(Debug, Clone, Serialize, Deserialize)]
   pub struct WorkerFsOpParams {
       /// 挂载锚点物理根路径（目标 Worker 必须校验其位于 `machine_allowed_roots` 内）
       pub root_path: String,
       pub access: AgentFsAccessMode,
       pub allow_delete: bool,
       #[serde(default = "default_true")]
       pub enforce_deny_globs: bool,
       pub op: FsOpRequest,
   }
   ```
   - **优势**：零 DTO 翻译损耗（完整支持行分页、`unified_diff`、二进制探测）、目标 Worker 直接以 `root_path` 为 `jail_root` 构造 `LocalPathJailFs` 彻底堵死 symlink 逃逸、同时避免跨 OS 路径拼接。

### 4.2 `agent.*` 会话挂载、发现与客户端绑定契约

1. **新增挂载声明类型（`crates/sheepcote-proto/src/methods/agent.rs`）**：
   ```rust
   #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
   #[serde(rename_all = "snake_case")]
   pub enum AgentFsAccessMode {
       #[default]
       ReadOnly,
       ReadWrite,
   }

   #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
   #[serde(rename_all = "snake_case")]
   pub enum AgentFsMountTargetKind {
       Machine,
       Client,
   }

   #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
   #[serde(tag = "target", rename_all = "snake_case")]
   pub enum AgentFsMountSpec {
       Machine {
           mount_id: String,
           machine_id: String,
           root_path: String,          // 上限 1024 bytes，非空
           #[serde(default)]
           access: AgentFsAccessMode,
           #[serde(default)]
           allow_delete: bool,         // ReadOnly 时必须为 false
           #[serde(default, skip_serializing_if = "Option::is_none")]
           description: Option<String>, // 上限 256 bytes
       },
       Client {
           mount_id: String,
           #[serde(default)]
           access: AgentFsAccessMode,
           #[serde(default)]
           allow_delete: bool,         // ReadOnly 时必须为 false
           #[serde(default, skip_serializing_if = "Option::is_none")]
           description: Option<String>,
       },
   }
   ```
2. **既有 DTO 扩展**：
   - `AgentSessionOpenParams` 与 `AgentSessionRecord` 追加 `#[serde(default)] pub fs_mounts: Vec<AgentFsMountSpec>`；
   - `AgentSessionForkParams` 追加 `#[serde(default, skip_serializing_if = "Option::is_none")] pub fs_mounts: Option<Vec<AgentFsMountSpec>>`（若省略则按同主体继承；若传入则强校验**严格单调收缩**；跨主体如 `admin` fork `member` 会话时**禁止自动继承源会话挂载**，须显式传 `fs_mounts: Some(vec![])` 或由 `admin` 显式重新声明并过全量校验）；
   - `AgentProfileInfo` 追加 `#[serde(default)] pub allow_fs_mounts: bool` 与 `#[serde(default)] pub allow_client_fs_mounts: bool`（供客户端提前发现与 Hub 前置拦截）；
   - `AgentHarnessCapabilities` 追加 `#[serde(default)] pub supports_acp_mcp: bool` 与 `#[serde(default)] pub supports_sse_mcp: bool`（同时去掉 `NegotiatedAgentInfo` 中重复的 `supports_sse_mcp`）；
   - `AgentTurnStreamEvent::PermissionRequested` 追加 `#[serde(default, skip_serializing_if = "Option::is_none")] pub diff: Option<String>`（限 `<= 12 KiB`）；
   - `FeatureFlag`（`methods/system.rs`）新增 `ClientFsMount`，并在 `services/system.rs:35` `handle_hello` 加入支持列表，同时修复 `transport/src/lib.rs` `LocalTransport` Plain→Framed 升级丢失协商 `features` 的缺陷。
3. **新增 1 个公开方法 `agent.mount_bind`**（**仅 Framed**，`Immediate`，加入 `router.rs:569` 非 Framed 拦截表）：
   ```rust
   #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
   pub struct AgentMountBindParams {
       pub session_id: String,
       #[serde(default)]
       pub unbind: bool,
   }

   #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
   pub struct AgentMountBindResult {
       pub session_id: String,
       pub bound: bool,
       pub client_mount_ids: Vec<String>,
   }
   ```
   - **权限与行为规则**：
     - 会话必须处于 `Active`（`Closed` 返回 `Conflict`）；
     - 绑定时（`unbind == false`）强校验 `ctx.principal.id == sess.owner_principal_id`（与 Step 5B 严格一致，不允许 `admin` 代绑他人的 `Client` 挂载）且当前连接已协商 `FeatureFlag::ClientFsMount`；
     - 解绑时（`unbind == true`）仅当 `bound_conn_id == ctx.conn_id` 或 `ctx.principal.is_admin()` 时执行解绑，防止第二连接误撤活跃客户端的挂载；
     - **零额外 RTT**：在已协商 `FeatureFlag::ClientFsMount` 的 Framed 连接上调用 `agent.session_open`（含 `CommandResult::IdempotentReplay` 重放！）或同主体 `agent.session_fork` 且存在 `Client` 挂载时，Hub 自动绑定当前 `conn_id`；HTTP 或未协商 `ClientFsMount` 的连接允许开会话落盘（处于未绑定态，待 Framed 客户端后续 `agent.mount_bind`）；
     - `agent.mount_bind` 与 `agent.turn_attach` 互相独立：允许客户端 A 挂载本地目录、客户端 B 附着观察与审批；当新连接调用 `agent.mount_bind` 抢占覆盖旧 `conn_id_1` 时，Hub 主动取消旧 `conn_id_1` 上仍在途的 `client.fs_op` 任务，避免干等 30s 超时。

### 4.3 内部双向 RPC（均不进入公开 OpenRPC）

1. **Hub → Worker 载荷扩展（`WorkerTurnStartParams` / `WorkerSessionForkParams`）**：
   ```rust
   #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
   pub struct WorkerFsMountDescriptor {
       pub mount_id: String,
       pub target_kind: AgentFsMountTargetKind, // 仅非敏感类型，供 Worker 本地校验 allow_client_fs_mounts 与 Policy 写策略
       pub access: AgentFsAccessMode,
       pub allow_delete: bool,
       #[serde(default, skip_serializing_if = "Option::is_none")]
       pub description: Option<String>,
   }
   ```
   （**绝不下发目标机器 `machine_id`、`root_path` 或客户端本地路径**。）
2. **Worker → Hub 内部回源 RPC：`agent._hub_fs_op`**（`LongWait`）：
   ```rust
   #[derive(Debug, Clone, Serialize, Deserialize)]
   pub struct HubFsOpParams {
       pub session_id: String,
       pub turn_id: String,
       pub mount_id: String,
       pub op: FsOpRequest,
   }
   ```
3. **Hub → Client 反向 RPC：`client.fs_op`**（`LongWait`）：
   ```rust
   #[derive(Debug, Clone, Serialize, Deserialize)]
   pub struct ClientFsOpParams {
       pub session_id: String,
       pub mount_id: String,
       pub op: FsOpRequest,
   }
   ```

---

## 5. Worker 侧 MCP-on-ACP、`AcpHarness` 与审批集成

### 5.1 `AcpConn` 回调分层与动态脱敏（`acp/codec.rs`）

1. **四槽位分层回调**：
   ```rust
   #[derive(Clone, Default)]
   struct ConnCallbacks {
       /// Conn/Session 级常驻处理器（处理 `mcp/*`、`fs/*`、`terminal/*`，池化存活期内保持有效）
       persistent_request: Option<RequestHandler>,
       persistent_notification: Option<NotificationHandler>,
       /// Turn 级动态处理器（处理 `session/request_permission`、`session/update`，Turn 结束清空）
       turn_request: Option<RequestHandler>,
       turn_notification: Option<NotificationHandler>,
   }
   ```
   - 请求分发：`session/request_permission` 走 `turn_request`；其余反向请求优先走 `persistent_request`；
   - 通知分发：`session/update` 走 `turn_notification`；`mcp/*` 等协议通知走 `persistent_notification`；
   - `AcpConn::terminate_and_wait` 停机时清空**全部四槽位**；
   - 新增 `AcpConn::add_redacted_secret(&self, secret: String)`，允许在 `spawn` 之后追加桥接 Token 到 `StderrRing` 脱敏集合；同时给 `AcpConn` stdout 读循环加单行上限（如 `8 MiB`）防畸形超长行 OOM。

### 5.2 生命周期归属拆分（解决 `AcpPool` 热复用、`fork_session` 与断连重连）

1. **两层状态归属清晰分离**：
   - **`SessionFsState`（归属 `HarnessManager`，按 `session_id` 存储，随 `session_close` 与留存清理释放）**：
     - `fs_mounts: Vec<WorkerFsMountDescriptor>`
     - `last_read_sha256: LruMap<(String, String), String>`（上限 `512` 条；跨 ACP 空闲回收保留，避免 Turn 2 重建进程后丢失 CAS 指纹！）
     - `active_turn: RwLock<Option<ActiveTurnContext>>`（`{ turn_id, effective_access, permissions, cancel }`，Turn 启动安装、结束清空）
     - `op_sem: Arc<Semaphore>`（每会话并发上限，默认 `8`）
   - **`McpBridgeHost`（归属 `PooledAcpEntry`，1:1 绑定该 ACP 进程生命周期）**：
     - 持有 `LocalListener` accept 任务 `AbortHandle`、短路径 socket 文件路径与一次性 256-bit `bridge_token`；
     - **满足 `@razorbackdb/pi-acp@0.0.36` 的 `session/resume` 严格相等校验**：同一 `PooledAcpEntry` 存活期内，endpoint 与 `bridge_token` 固定不变；
     - RAII `Drop` 时自动 `abort` accept 任务并删除 `.sock` 文件（涵盖 `reap_if_idle`、taint、`retire`、`close_session`、`force_kill_all_sync`）。
2. **`Harness::fork_session` 透传 `HostBridges` 与 `fs_mounts`**：
   - `ForkSessionRequest` 追加 `fs_mounts: Vec<WorkerFsMountDescriptor>`，`Harness::fork_session` 新增 `bridges: HostBridges` 参数；
   - 在发出 ACP `session/fork` **之前**完成 `McpBridgeHost` 初始化与 `persistent_request` 安装，确保 Fork 出的热进程在首轮 Turn 直接复用同一连接且具备完整 `sheepcote_fs` 工具。
3. **动态 `HubSessionProvider`（抗 Worker 隧道 / `--via` 闪断重连）**：
   - `WorkerRuntime` 维护 `active_hub_session: Arc<RwLock<Option<SessionHandle>>>`（反向隧道建连/重连与每次 `--via` 入站 `agent._worker_*` 均刷新为最新健康 `SessionHandle`）；
   - `RemoteHubFsBackend` 持有该动态 Provider，绝不在 Turn 1 拍死静态 `SessionHandle` 克隆。

### 5.3 双下沉适配层（ADR-5 定稿：原生 `mcp/message` + `LocalTransport` Stdio Bridge）

- **保留虚拟 Server 名称 `"sheepcote_fs"`**：`validate_and_resolve_context` 拒绝用户在 `mcp_refs`/`mcp_servers` 中声明同名 `"sheepcote_fs"`。
- **路径 A（原生 `mcp-over-acp`，当 `cap_enabled(agentCapabilities.mcpCapabilities.acp)` 为真）**：
  - `initialize` 宣告 `clientCapabilities.mcp.acp = true`；
  - `mcpServers` 注入 `{ "type": "acp", "name": "sheepcote_fs", "serverId": "sheepcote_fs" }`；
  - `AcpConn` 常驻 Handler 拦截 `mcp/message`（若返回 `Ok(None)` 对应通知则回复 `{}`），并向下兼容 `mcp/connect`/`mcp/disconnect`。
- **路径 B（兼容降级：`sheepcote mcp-bridge` over `LocalTransport`，适配 `@razorbackdb/pi-acp@0.0.36` 等主流 Agent）**：
  - **短路径防 `SUN_LEN` 溢出**：监听端点置于 `sheepcote_core::local_transport::resolve_runtime_dir(&state_dir)` 下短文件名（Unix：`m_<12hex>.sock`，`0600` 权限；Windows：`\\.\pipe\sheepcote-m-<12hex>`，仅当前用户 DACL），通过统一 `LocalListener::bind_endpoint` / `LocalStream::connect_endpoint` 创建；路径不含 `$` 与空格（规避 `pi-acp` `pairsToMap` 的 `$` 转义）。
  - **环境变量与脱敏**：使用 **`MCP_BRIDGE_TOKEN`**（避免撞上默认 `strip_env_prefixes = ["SHEEPCOTE_"]`），在 `AcpHarness` 内部合成虚拟 `Stdio` 项（不经过 `validate_and_resolve_context` 的 `validate_exec`/env 过滤），并立即调用 `conn.add_redacted_secret(token)`。
  - **进程与连接安全加固**：
    - `src/main.rs` 改为同步 `fn main()`：`Command::McpBridge` 使用 `Builder::new_current_thread()`，加入 `quiet_stdout` 严禁 stdout 杂音（致命错误仅写 stderr）；
    - `mcp-bridge` 启动后立即读取并 **`std::env::remove_var("MCP_BRIDGE_TOKEN")`**，在 Linux 上调用 `prctl(PR_SET_DUMPABLE, 0)` 降低同 UID 进程窥探 `/proc/<pid>/environ` 风险；
    - 握手协议：`mcp-bridge` 首行发 `{"auth_token":"...","server_id":"sheepcote_fs"}\n` → `McpBridgeHost` 在 `5s` 超时内常量时间校验（`subtle::ConstantTimeEq`）并回写 `{"ok":true}\n`（或 `{"ok":false,"error":"..."}\n` 并断连）→ `mcp-bridge` 收到 `ok:true` 后才开始读 `stdin`；
    - 退出码定稿：`0` 正常 `stdin` EOF、`1` 运行期 I/O 错误、`2` 参数/缺少 Token、`3` 连接或鉴权失败；单行上限 `4 MiB`；
    - **单活跃连接抢占 + 并发请求派发**：`McpBridgeHost` 同一时刻只允许 1 条已认证连接（若 ACP Agent 在 `session/load` 重拉新 `mcp-bridge`，新认证连接抢占关闭旧连接，防止同 UID  rogue 进程并发劫持）；单连接内每条 MCP 请求均 `tokio::spawn` 并发处理并通过有序 writer channel 回写，避免 120s 审批阻塞其他 MCP 请求或 `ping`。
  - **`@razorbackdb/pi-acp@0.0.36` 运行前置说明**：
    - 实测 `pi-acp@0.0.36` 会将 `mcpServers` 写入 `${tmpdir}/pi-acp-mcp-<uuid>.json`（`0600`，退出自动清理），并要求远端已安装 **`pi >= 1.0.0`**（含 `pi.registerMcpServer`）；若未满足，`pi-acp` 返回 `PiRpcSpawnError`，`AcpHarness` 应透传清晰诊断提示。

### 5.4 `McpFsServer` 工具契约、自动 CAS 与审批矩阵（ADR-2 定稿）

1. **MCP 协议细节**：
   - `initialize` 协商兼容 `2025-03-26` / `2024-11-05`，返回 `capabilities: { tools: { listChanged: false } }`（会话内挂载集固定，不推 `list_changed`）；
   - 错误映射：协议错（未知工具、参数缺失、无活跃 Turn）→ JSON-RPC `error`（`-32601`/`-32602`/`-32000`）；业务/权限/CAS 冲突/客户端离线 → MCP `result: { content: [{ type: "text", text: "..." }], isError: true }`；成功 → `result: { content: [{ type: "text", text: "<compact JSON>" }], isError: false }`。
2. **工具暴露与动态裁剪**：
   - `fs_mounts` / `fs_stat` / `fs_list` / `fs_search` / `fs_read`（始终暴露，且在 `tools/list` 的 `description` 中动态注入当前会话的 `mount_id` 列表与读写权限说明）；
   - `fs_write` / `fs_patch`（仅当存在 `ReadWrite` mount 时暴露）；
   - `fs_delete`（仅当存在 `allow_delete == true` mount 时暴露）；
   - 所有文件工具主参数统一接受 `path: "mount://<mount_id>/<rel_path>"`（同时容错接受独立 `mount_id` + `path`）；
   - **每轮动态权限截断**：即便某热会话在 `tools/list` 暴露了 `fs_write`，若本轮 Turn 的 `effective_access == ReadOnly`，`McpFsServer` 在 `tools/call` 入口即硬拒写/改/删。
3. **自动 CAS 确定性状态机**：
   - `fs_read` 成功且 `sha256` 为 `Some(h)` → 更新 `last_read_sha256[(mount_id, rel_path)] = h`；
   - `fs_write` 省略 `expected_sha256` → 命中缓存则自动填入缓存值，未命中则自动填入 `"__absent__"`（新建 1 次成功，盲覆写安全触发 `Conflict` 并提示先 `fs_read`）；
   - `fs_patch` 省略 `expected_sha256` → 命中缓存则填入，未命中直接本地返回 `isError: true`（`"Call fs_read before fs_patch"`）；
   - `fs_write` / `fs_patch` 成功后 → **立即用返回的新 `sha256` 刷新缓存**（防同轮连续修改自冲突）；
   - `fs_delete` 成功后 → 驱逐 `(mount_id, rel_path)` 及（递归删时）`rel_path/` 前缀全部缓存项。
4. **`PermissionBroker` 3×2 审批矩阵（ADR-2 定稿）与零 RTT 差异预览**：

| `ApprovalMode` | 只读操作（`stat`/`list`/`search`/`read`） | 写/改/删操作（`write`/`patch`/`delete`） |
| :--- | :--- | :--- |
| **`Hybrid`（默认）** | 落在已授权 Mount 内 → **自动放行** | **强制交互审批**（展示 `title` + `diff` 预览；超时/拒批不执行） |
| **`Interactive`** | **全部交互审批** | **全部交互审批** |
| **`Policy`（无头）** | 自动放行 | `Machine` 挂载：按 `effective_access`（`Workspace`/`Full`）自动放行；<br/>**`Client` 挂载：默认硬拒**（除非 Profile 显式设置 `allow_policy_client_writes = true`） |

   - **强类型来源防伪造**：`PermissionPrompt` 新增 `source: PermissionSource::AcpAgent | PermissionSource::HostVirtualFs { mount_id, target_kind, access, allow_delete }`。`CompositePermissionBroker::check_sandbox_guard` 与 `hybrid_can_auto_allow` 仅对 `HostVirtualFs` 走 `mount://` 策略校验；来自 `AcpAgent` 的任何 `mount://` 路径一律被本地沙箱拒绝。
   - **零 RTT 差异预览**：
     - `fs_patch`：直接由 `edits` 合成 `-old_text` / `+new_text` 预览块（限 `<= 4 KiB`）填入 `PermissionPrompt.diff`；
     - `fs_write`：展示动作（`create` / `overwrite`）、字节数及前 `2 KiB` UTF-8 摘录（二进制显示 `<binary N bytes>`）；
     - `fs_delete`：展示目标路径与 `recursive` 标志；
     - `title` 保持简短单行（如 `"Patch mount://repo/src/app.rs (2 edits)"`）；`options` 仅提供 `allow_once` 与 `reject_once`（不持久化整会话自动写）。
   - **关键并发与计时修正**：
     - 修复 [`CompositePermissionBroker::decide_interactive`](../../crates/sheepcote-runtime/src/harness/permission.rs#L389)：仅当 `!self.pending.has_pending()` 时才回调 `on_state_change(false)`，杜绝并发多审批时 Turn 态误翻回 `Running`；
     - `McpFsServer` **不**重复写入 `refused_actions`（已由 `CompositePermissionBroker` 统一记录）；
     - **先审批、后占并发槽**：`op_sem`（每会话上限 `8`）与 Worker 全局 FS 并发槽（上限 `12`）必须在 `PermissionBroker::decide()` **返回放行之后**再获取，且 `agent_fs_op_timeout_s`（`30s`）仅包裹审批通过后的 `agent._hub_fs_op` RPC；获取槽位后立即再检一次 `cancel.is_cancelled()` 避免取消后误发写入。
5. **`launch_key` 收窄**：
   - `compute_launch_key` 仅纳入逻辑挂载签名 `Vec<(mount_id, target_kind, access, allow_delete)>`，客户端重连 `agent.mount_bind` 零进程重启。

---

## 6. 传输层健壮性、Hub 路由与 `ClientMountRegistry` 时序

### 6.1 传输与调度层必改防线（防炸帧、防 HoL 断连、防泄漏）

1. **Ch 0 单帧上限防炸连（`session.rs`）**：
   - 在 `SessionHandle::call_rpc` 与入站响应回写（`session.rs:676`）序列化 JSON 后，若 `bytes.len() > MAX_CH0_FRAME_LEN`（`2 MiB`），**直接返回/回写 `ErrorKind::QuotaExceeded` 而不入队 `OutboundScheduler`**，彻底杜绝 `FrameTooLarge` 撕毁整条连接。
2. **`OutboundScheduler` 分级防 HoL 与 Keepalive 保护（`scheduler.rs`）**：
   - 将原单一无界 `control_queue` 拆为两级：
     - **Tier 0（绝对最高优先）**：`Credit`、`Resize`、`Focus`、`Facts` 与小 Ch 0 控制帧（`<= 4 KiB`，覆盖 `system.ping`、`agent.turn_cancel`、`agent.turn_start` 等）；
     - **Tier 1（大块 Ch 0 数据帧，`> 4 KiB`）**：如 `agent._hub_fs_op` / `client.fs_op` 载荷，采用有界容量（如 `8 MiB`）并与 Tier 2（`Ch >= 1` 流帧）**公平轮转交替出队**，确保 `system.ping` 永不饿死、`agent.turn_attach` 审批流永不被大文件读阻塞。
3. **`pending_rpcs` RAII 防泄漏（`session.rs`）**：
   - `SessionHandle::call_rpc` 注册 `pending_rpcs` 时绑定 RAII `DropGuard`：任何 `tokio::select!` 取消或超时丢弃 Future 时自动从 `pending_rpcs` 移除 `id_str`。
4. **并发池分级（`scheduler.rs`）**：
   - `classify_method` 将 `"filesystem.list"`、`"filesystem.search"`、`"agent._hub_fs_op"`、`"filesystem._worker_fs_op"`、`"client.fs_op"` 全部归入 `ConcurrencyTier::LongWait`；
   - Worker 侧设置跨会话总在途 FS 操作上限 `worker.agent_fs_max_total_in_flight = 12`（严格 `< hub.long_wait_concurrency = 16`），防止多会话并发或自挂载打满 Hub `LongWait` 饿死 `inbox.poll` / `terminal.wait`。

### 6.2 Hub 前置拦截、`handle_internal_hub_fs_op` 与 `local-admin` 特判

1. **前置分发与限流归属（`router.rs` `HubRuntime::dispatch_inner`）**：
   - 在 `check_method_allowed` **之前**检查：若 `req.method == "agent._hub_fs_op"` 且 `session.is_some()` 且 `ctx.conn_id != 0` 且 `self.relay.machine_id_for_conn(ctx.conn_id)` 返回 `Some(caller_machine_id)` → 直接路由到 `handle_internal_hub_fs_op(caller_machine_id, ...)`（**天然覆盖反向隧道、`--via` 与 Standalone，且 HTTP/Plain `conn_id == 0` 绝无可能触达**）；
   - 否则继续进入 `check_method_allowed`，在 `if principal.is_admin()` **之前**硬拒绝一切 `agent._hub_*`、`filesystem._worker_*`、`client.*`；
   - 限流计费：`handle_internal_hub_fs_op` 在查出 `sess` 后，将 RPC 限流配额计入 **`sess.owner_principal_id`**（而非共享隧道的 `node` 或 `local-admin` 桶），防止单租户拖垮同节点其他用户；
   - **Turn 预注册消除竞态**：`handle_agent_turn_start` 在 `forward_rpc("agent._worker_turn_start")` **之前**即调用 `agents.record_turn_started(machine_id, session_id, turn_id)`，若 `forward_rpc` 失败再回滚清除。
2. **`handle_internal_hub_fs_op` 6 步严格执行流程**：
   1. 查 `redb::agent_sessions`：断言 `sess.state == Active` 且 `sess.machine_id == caller_machine_id`；
   2. 查 `AgentService::is_turn_active(&session_id, &turn_id)`：断言 Turn 处于 `Running` 或 `WaitingPermission`；
   3. 查找 `mount_id` + 权限裁剪：
      - 若 `sess.access == ReadOnly` 或 `mount.access == ReadOnly`，拒一切 `Write`/`Patch`/`Delete`（`Forbidden`）；
      - 若 `!mount.allow_delete`，拒 `Delete`（`Forbidden`）；
      - 对 `op` 路径再次运行 `normalize_rel_path`；
   4. **Owner 主体实时解析**：
      - 若 `sess.owner_principal_id == "local-admin"`（系统保留 ID，在 `system.principal_upsert` 与节点注册中禁止外部创建）→ 使用 `PrincipalRecord::local_admin()`；
      - 否则查 `redb::principals`，不存在或已吊销即硬拒 `Forbidden`；
   5. **双形态受超时保护分发（统一受 `hub.agent_fs_op_timeout_s = 30s` 约束）**：
      - **分支 A（`AgentFsMountSpec::Machine { machine_id: target_mid, root_path, access, allow_delete, .. }`）**：
        - 用解析出的 **`owner` 主体**校验 `check_machine_allowed(&owner, target_mid)` 及对应 `filesystem.*` 权限（写操作需 `filesystem.write`/`edit`，彻底杜绝 Confused Deputy）；
        - 构造内部 `filesystem._worker_fs_op`（含 `root_path`、裁剪后的 `access`、`allow_delete`、`enforce_deny_globs: true`、`op`），经 `timeout(hub_timeout, relay.forward_rpc(None, target_mid, req))` 转发至目标 Worker；
      - **分支 B（`AgentFsMountSpec::Client { mount_id, .. }`）**：
        - 查 `ClientMountRegistry` 获取 `(bound_conn_id, mount_cancel_token)`（未绑定立即返回 `Unavailable("client mount offline")`）；
        - 经 `SessionRegistry::get(bound_conn_id)` 拿到 `client_sess`，二次断言 `client_sess.principal().id == sess.owner_principal_id` 且 `client_sess.has_feature(&FeatureFlag::ClientFsMount)`；
        - 在 `tokio::select!` 中监听 `mount_cancel_token`（新连接抢占或断连立即中止）、`hub_timeout` 与 `client_sess.call_rpc("client.fs_op", ...)`；
   6. **审计记录**：调用 `AuditLogger::record`（不与 `dispatch_inner` 尾部审计重复），以 `owner.id` 为主体，在 `details: Some(json!({ session_id, turn_id, caller_machine_id, mount_id, op, rel_path, target_kind }))` 中记录元信息（**严禁记录文件内容、diff、patch 文本或搜索词**）。

### 6.3 纯客户端（形态 B）端到端时序图

```mermaid
sequenceDiagram
    participant Client as 本地轻量客户端<br/>(ClientFsMountHandler + LocalPathJailFs)
    participant Hub as HubRuntime<br/>(FsMountRouter + ClientMountRegistry)
    participant Worker as 远程 Worker<br/>(McpFsServer + CompositePermissionBroker)
    participant Agent as 远程 ACP Agent<br/>(@razorbackdb/pi-acp@0.0.36)

    Note over Client,Hub: 1. 建立 Framed 连接并协商 ClientFsMount (含 LocalTransport 升级保留)
    Client->>Hub: system.hello { features: [..., "client_fs_mount"] }
    Hub-->>Client: HelloResult { features: [..., "client_fs_mount"] }

    Note over Client,Hub: 2. 开启会话并自动绑定 Client 挂载 (0 额外 RTT)
    Client->>Hub: agent.session_open { machine: "gpu-box", profile_id: "pi",<br/>fs_mounts: [{ target: "client", mount_id: "repo", access: "read_write" }] }
    Hub->>Hub: 校验 fs_mounts (<=16, 去重, 权限合法) -> 落盘<br/>ClientMountRegistry.bind(session_id, conn_id_1)
    Hub-->>Client: AgentSessionRecord { session_id }

    Note over Client,Agent: 3. 预注册 Turn + 下发非敏感挂载描述
    Client->>Hub: agent.turn_start { session_id, prompt, approval_mode: "hybrid" }
    Hub->>Hub: 预注册 active_turn_id (防早期 fs_op 竞态)
    Hub->>Worker: agent._worker_turn_start { ..., fs_mounts: [{ mount_id: "repo", target_kind: "client", access: "read_write" }] }
    Worker-->>Hub: { turn_id }
    Hub-->>Client: { turn_id }
    Client->>Hub: agent.turn_attach { session_id, turn_id }

    Note over Client,Agent: 4. 远程 Agent 读本地文件 (Hybrid 只读自动放行)
    Agent->>Worker: MCP tools/call fs_read("mount://repo/src/app.rs")
    Worker->>Hub: [Ch 0 LongWait] agent._hub_fs_op { session_id, turn_id, "repo", Read }
    Hub->>Client: [Ch 0 反向 LongWait] client.fs_op { session_id, "repo", Read }
    Client->>Client: 校验 (session_id, "repo") -> LocalPathJailFs 读 + sha256_v1 (<=1.5MiB 预算)
    Client-->>Hub: FsOpResult::Read { content_utf8, sha256: Some(sha256_v1) }
    Hub-->>Worker: FsOpResult::Read
    Worker->>Worker: SessionFsState LRU 写入 last_read_sha256["repo","src/app.rs"] = sha256_v1
    Worker-->>Agent: MCP tool result

    Note over Client,Agent: 5. 远程 Agent 改本地文件 (零 RTT 预览 Diff 审批 + CAS 原子写)
    Agent->>Worker: MCP tools/call fs_patch("mount://repo/src/app.rs", edits)
    Worker->>Client: [Ch >= 1] PermissionRequested { title, diff: <由 edits 合成>, locations: ["mount://repo/src/app.rs"] }
    Client->>Worker: [Ch >= 1] PermissionResponse { option_id: "allow_once" }
    Worker->>Worker: 获取 op_sem + 全局 FS 槽位 + 复核 !cancel
    Worker->>Hub: [Ch 0] agent._hub_fs_op { Patch, expected_sha256: Some(sha256_v1) }
    Hub->>Client: [Ch 0] client.fs_op { Patch, expected_sha256: Some(sha256_v1) }
    Client->>Client: PathJail + deny_globs + 验证 sha256_v1 + CRLF 兼容 + 原子 rename
    Client-->>Hub: FsOpResult::Patch { sha256: sha256_v2, unified_diff }
    Hub-->>Worker: FsOpResult::Patch
    Worker->>Worker: 更新 LRU last_read_sha256 = sha256_v2
    Worker-->>Agent: MCP tool result

    Note over Client,Hub: 6. 客户端断连与重连恢复 (远程 ACP 进程零重启)
    Client--xHub: conn_id_1 断开 -> on_session_closed 清理绑定并触发 mount_cancel_token
    Client->>Hub: 新连接 conn_id_2 -> system.hello(client_fs_mount) -> agent.mount_bind { session_id }
    Hub->>Hub: ClientMountRegistry 抢占更新为 conn_id_2
    Client->>Hub: agent.turn_attach { session_id, turn_id, after_seq }
```

### 6.4 跨机命令执行（`AbstractExecutor`）与交互式 PTY 旁观（`term_*`）详细设计（ADR-9 & ADR-10 定稿）

在 `fs_*` 的同一条虚拟 MCP 通道（保留虚拟 Server 名统一演进为 **`sheepcote_workspace`**，复用于同一个 `McpBridgeHost` 与 `AcpConn` 常驻 Handler，零额外子进程）上，按挂载显式授权动态叠加 **`exec_*`（双形态通用、高兼容 Bash/Shell）** 与 **`term_*`（形态 A 专属、支持人类 `terminal.attach` 实时旁观与接管）** 两套执行能力。

#### 6.4.1 挂载执行策略扩展（默认全关，显式 Opt-in）

在 `AgentFsMountSpec`（`Machine` 与 `Client` 变体）及 `WorkerFsMountDescriptor` 上追加可选字段 `#[serde(default, skip_serializing_if = "Option::is_none")] pub exec: Option<AgentMountExecPolicy>`：

```rust
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ExecShellKind {
    /// 自动探测目标 OS 最佳兼容 Shell：
    /// - Unix: 优先 $SHELL(若为 bash/zsh) 或 /bin/bash，回落 /bin/sh
    /// - Windows: 优先 Git Bash (bash.exe / C:\Program Files\Git\bin\bash.exe)，回落 pwsh / powershell.exe / cmd.exe
    #[default]
    Auto,
    Bash,
    PosixSh,
    PowerShell,
    Cmd,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AgentMountExecPolicy {
    /// 是否允许在该挂载目录内执行命令（默认 false）
    #[serde(default)]
    pub enabled: bool,
    /// 是否允许通过 shell 字符串（如 bash -c "cargo test 2>&1 | tail -n 50"）执行（默认 false；
    /// 为 true 时提供最佳 Bash 兼容性，Hybrid 模式下强制经 PermissionBroker 审批）
    #[serde(default)]
    pub allow_shell: bool,
    /// 可选命令前缀白名单（非空时对 argv 模式做强校验，对 shell 模式仅在完全匹配窄只读白名单时免批）
    #[serde(default)]
    pub allowed_exec_prefixes: Vec<String>,
    /// 单条命令后台最长存活时间兜底（秒，默认 600s，上限 3600s）
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_duration_s: Option<u64>,
    /// 是否允许在该 Machine 挂载上拉起托管 PTY（term_*；仅 target == Machine 合法，Client 挂载设 true 返 InvalidParams）
    #[serde(default)]
    pub allow_terminal: bool,
    /// 会话关闭时是否自动清理该会话拉起的托管 PTY（默认 true）
    #[serde(default = "default_true")]
    pub auto_kill_terminals_on_close: bool,
}
```

- **客户端能力最小权限分离**：在 `FeatureFlag` 新增独立的 **`ClientExec`**（与 `ClientFsMount` 分离），允许轻量客户端只开启只读/读写文件挂载而不暴露本地命令执行能力；仅当客户端在 `system.hello` 显式协商 `ClientExec` 时，Hub 才转发 `client.exec_op`。
- **`session_fork` 单调收缩规则**：`exec.enabled`、`allow_shell`、`allow_terminal` 只允许 `true -> false` 收缩，不可扩展；`allowed_exec_prefixes` 只允许收窄。

#### 6.4.2 高兼容跨平台 Bash / Shell 执行（`AbstractExecutor` + `LocalProcessExecutor`）

1. **线缆操作模型（定义在 `sheepcote-proto`，内部 RPC 为 `agent._hub_exec_op` / `machine._worker_exec_op` / `client.exec_op`，均归入 `ConcurrencyTier::LongWait`）**：
   ```rust
   #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
   #[serde(tag = "op", rename_all = "snake_case")]
   pub enum ExecOpRequest {
       /// 启动命令并等待最多 `wait_ms`（默认 25_000ms，硬上限 45_000ms，严防触发 MCP Client 60s 默认超时）
       Run {
           #[serde(default)]
           rel_cwd: String,                 // 锚定在 mount.root_path 内，经 LocalPathJailFs 校验存在且为目录
           /// command（Shell 兼容模式）与 argv（无 Shell 直执行模式）严格 XOR
           #[serde(default, skip_serializing_if = "Option::is_none")]
           command: Option<String>,
           #[serde(default, skip_serializing_if = "Option::is_none")]
           argv: Option<Vec<String>>,
           #[serde(default)]
           shell: ExecShellKind,
           /// 是否使用 login shell（如 bash -lc 加载 ~/.profile / fnm / rustup PATH；默认 false，优先依赖环境保留）
           #[serde(default)]
           login: bool,
           #[serde(default)]
           env: BTreeMap<String, String>,   // 经 strip_env_prefixes 过滤
           #[serde(default, skip_serializing_if = "Option::is_none")]
           wait_ms: Option<u64>,            // 默认 25_000，范围 1_000..=45_000
           #[serde(default, skip_serializing_if = "Option::is_none")]
           max_output_bytes: Option<u32>,   // 默认 131_072 (128 KiB)，上限 262_144 (256 KiB)
       },
       /// 继续等待仍在运行中的 job_id（再等最多 wait_ms <= 45_000ms），返回增量/最新尾部输出或退出终态
       Wait {
           job_id: String,
           #[serde(default, skip_serializing_if = "Option::is_none")]
           wait_ms: Option<u64>,
       },
       /// 终止指定 job_id 及其整个进程组（Unix -pgid SIGTERM->2s->SIGKILL / Windows Job Object）
       Kill {
           job_id: String,
       },
   }

   #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
   pub struct ExecOpResult {
       pub job_id: String,
       pub status: ExecJobStatus,           // Running | Exited | Killed | TimedOut
       #[serde(default, skip_serializing_if = "Option::is_none")]
       pub exit_code: Option<i32>,
       pub shell_used: String,              // 如 "bash" / "git-bash" / "pwsh" / "direct"
       pub stdout: String,                  // 头尾截断 + 可选剥离 ANSI 码
       pub stderr: String,
       pub truncated: bool,
       pub elapsed_ms: u64,
   }
   ```
2. **Bash 兼容性工程细节（`crates/sheepcote-fs/src/local_exec.rs`）**：
   - **完整 Shell 语法支持**：`command` 模式原生支持管道（`|`）、重定向（`2>&1`）、逻辑串联（`&&`/`||`）、通配符、环境变量展开与子 Shell（如 `cargo test --workspace 2>&1 | tail -n 80`）；
   - **跨平台工具链环境保留**：子进程继承宿主合法用户环境（保留 `HOME`、`USER`、`PATH`、`CARGO_HOME`、`RUSTUP_HOME`、`GOPATH`、`NVM_DIR`、`FNM_MULTISHELL_PATH` 等，仍剔除 `strip_env_prefixes` 如 `SHEEPCOTE_`），避免 `cargo`/`node`/`python` 找不到；
   - **防挂起非交互卫生（Non-Interactive Hygiene）**：默认注入 `TERM=dumb`、`NO_COLOR=1`、`CI=1`、`GIT_PAGER=cat`、`PAGER=cat`、`CARGO_TERM_COLOR=never`、`DEBIAN_FRONTEND=noninteractive`，并将 `stdin` 设为 `Stdio::null()`，彻底避免 `git log` 分页器或交互式确认挂死；
   - **Windows Bash 兼容**：在 Windows 上当 `shell` 为 `Auto` 或 `Bash` 时自动探测 `PATH` 中的 `bash.exe` 及默认安装路径 `C:\Program Files\Git\bin\bash.exe`；`workspace_mounts` 元数据明确回报目标 `target_os` 与 `default_shell`，让远端 LLM 准确生成对应平台命令；
   - **头 + 尾保留截断（Head + Tail）**：`LocalProcessExecutor` 为每个 `job_id` 维护有界头缓冲（前 `16 KiB`）与尾部环形缓冲（后 `112 KiB`），合并输出 `head + "\n...[truncated N bytes]...\n" + tail`，确保 `cargo build` / `cargo test` 最关键的尾部编译报错与摘要永不丢失；
   - **进程树与生命周期回收**：每个 `job_id` 独立进程组（Unix `process_group(0)` / Windows Job Object `KILL_ON_JOB_CLOSE`）并绑定 `(session_id, turn_id)`；当 `agent.turn_cancel`、`agent.session_close` 或客户端断连触发时，自动回收该 Turn/会话下全部在途 `job_id`，绝不残留僵尸 `cargo`/`rustc` 锁死 `target/.cargo-lock`。

#### 6.4.3 交互式托管 PTY 旁观与接管（`term_*`，形态 A `Machine` 挂载专属）

当 `AgentFsMountSpec::Machine` 显式开启 `exec.allow_terminal = true` 时，`sheepcote_workspace` 额外向远程 ACP Agent 暴露 6 个托管 PTY MCP 工具，直接桥接到目标 Worker 现有的 [`TerminalService`](../../crates/sheepcote-runtime/src/services/router.rs#L2678-L2750)（含 `sheepcote-holder`、`libghostty-vt`、`OSC 7501` 与人机冲突避让）：

| MCP Tool | 内部转发目标（经 `agent._hub_term_op`） | 关键参数与返回 | `Hybrid` 审批策略 |
| :--- | :--- | :--- | :--- |
| `term_run` | 目标 Worker `terminal.run` | `mount_id`, `rel_cwd?`, `command` XOR `argv`, `cols?`(默认 120), `rows?`(默认 36) → 返回 `{ terminal_id, machine_id, status, attach_hint }` | **强制审批**（展示目标机器 + cwd + 命令） |
| `term_read` | 目标 Worker `terminal.read` | `terminal_id`, `last_lines?`(默认 100, 上限 500) → `{ text, status, turn }` | 自动放行（只读） |
| `term_wait` | 目标 Worker `terminal.wait` | `terminal_id`, `until: WaitPredicate` (`StatusIn`/`TurnGt`/`OutputContains`/`Exited`), `timeout_ms`(上限 **`45_000ms`** 防 MCP 60s 超时) → `{ matched, status, turn, timed_out }` | 自动放行（只读等待） |
| `term_send` | 目标 Worker `terminal.send` / `terminal.keys` | `terminal_id`, `text?` XOR `keys?`, `conflict_mode?`（**默认强制 `ConflictMode::RespectHuman`**） → `{ accepted }` | **强制审批**（展示发送文本/按键） |
| `term_interrupt` | 目标 Worker `terminal.interrupt` | `terminal_id` → `{ ok }`（发 `SIGINT` / ConPTY `0x03`） | 自动放行（安全中断） |
| `term_kill` | 目标 Worker `terminal.kill` | `terminal_id` → `{ ok }` 并同步清理 `redb::terminals_active` | 自动放行（仅限本会话创建的 PTY） |

**核心协同与安全不变量**：
1. **人类实时 `terminal.attach` 旁观与无缝接管**：
   - Hub 在处理 `agent._hub_term_op(Run)` 时，复用 [`router.rs:1241-1252`](../../crates/sheepcote-runtime/src/services/router.rs#L1241-L1252) 将新终端写入 `redb::terminals_active`，设置：
     - `owner_principal_id = sess.owner_principal_id`（用户拥有完全控制权）；
     - 系统标签：`sheepcote.agent_session_id = session_id`、`sheepcote.mount_id = mount_id`、`sheepcote.managed_by = "agent_mcp"`；
   - `term_run` 返回的 `ToolCall` 结果（以及 `terminal.list`）会立刻向客户端 UI/CLI 暴露 `{ machine_id, terminal_id }`，人类可直接调用现有 **`terminal.attach { machine, terminal_id, readonly?: true/false }`** 实时围观编译/调试输出，或在需要输入密码/人工排错时直接键盘接管；
   - 当人类在 `terminal.attach` 打字接管时，`term_send` 默认携带 **`ConflictMode::RespectHuman`**，远程 Agent 尝试输入会自动收到 `ErrorKind::Blocked`（转换为 MCP `isError: true` 提示 `"Human user is actively interacting with this terminal; wait before sending input"`），绝不和人类抢键盘！
2. **严格会话级终端隔离（严禁越权窥视其他终端）**：
   - 远程 Agent 调用 `term_read`/`term_wait`/`term_send`/`term_interrupt`/`term_kill` 时，Hub 强制校验 `redb::terminals_active` 中该 `terminal_id` 的 `labels["sheepcote.agent_session_id"] == params.session_id` 且 `owner_principal_id == sess.owner_principal_id`——**远程 Agent 绝对无法读写或杀死该机器上用户的其他个人终端**！
3. **沙箱与权限校验**：
   - `term_run` 的 `rel_cwd` 必须先在目标 Worker 通过 `LocalPathJailFs` 验证位于 `mount.root_path` 内；`command` 模式同样要求 `mount.exec.allow_shell == true` 且受目标机 `WorkerLocalSandbox` 约束；
   - Hub 侧按 `owner` 校验 `check_method_allowed(owner, "terminal.run")` 与 `check_machine_allowed(owner, target_machine_id)`；
   - `agent.session_close` 时，若对应挂载 `auto_kill_terminals_on_close == true`，Hub 自动对该会话创建且仍活跃的托管 PTY 发送 `terminal.kill` 完成回收。

#### 6.4.4 `exec_*` / `term_*` 审批与并发隔离补充

- **`PermissionBroker` 策略**：
  - `Hybrid`：`exec_run` / `term_run` / `term_send` 强制走交互审批（`PermissionPrompt.source = PermissionSource::HostVirtualExec { mount_id, target_kind, is_shell }`，`kind = Some("execute")`，`diff` 字段展示完整命令/Shell/工作目录）；仅当 `allow_shell == false` 且命令严格命中用户显式配置的纯只读免批前缀（可选）时允许免批；`exec_wait` / `exec_kill` / `term_read` / `term_wait` / `term_interrupt` / `term_kill` 自动放行；
  - `Interactive`：全部执行与发送均交互审批；
  - `Policy`（无头）：`Machine` 挂载仅当 `effective_access >= Workspace` 且配置显式允许时放行；**`Client` 挂载的 `exec_*` 在 `Policy` 模式下默认硬拒**（须显式 `allow_policy_client_exec = true`）。
- **并发与限流隔离**：
  - 每个挂载/会话限制最大同时运行 `job_id` 数（默认 `4`）与最大托管 PTY 数（默认 `4`）；
  - `agent._hub_exec_op`、`machine._worker_exec_op`、`client.exec_op`、`agent._hub_term_op` 全部归入 `ConcurrencyTier::LongWait`，且受 Hub 侧 `hub.agent_exec_wait_timeout_s = 50s`（略大于 `wait_ms <= 45s`）保护，确保长耗时命令永不阻塞 Ch 0 `Immediate` 与 `system.ping`。

### 6.5 通用第三方 MCP 跨机透明中转（Path 2A：`agent._hub_mcp_message`，ADR-11 定稿）

当用户需要将**任意第三方本地/内网/云端 MCP Server**（例如本机浏览器 Playwright MCP、本地数据库 MCP、IDE 插件 MCP、内网 Jira MCP 或存于 Hub `store` 的受保护 HTTP MCP）暴露给无法直连的远程 ACP Agent 时，复用同一套 Ch 0 全双工通道与 `McpBridgeHost` 实现受控透明中转。

#### 6.5.1 会话级中转声明与最小权限分离

1. **在 `AgentSessionOpenParams` / `AgentSessionRecord` 追加可选字段 `#[serde(default)] pub mcp_relays: Vec<AgentMcpRelaySpec>`**（零 `redb` Schema 迁移；单会话上限 `8` 个，`server_id` 正则 `^[a-zA-Z0-9_-]{1,64}$`，禁止与内置 `"sheepcote_workspace"` 重名且不可重复）：
   ```rust
   #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
   #[serde(rename_all = "snake_case")]
   pub enum AgentMcpRelayTargetKind {
       Client,
       Machine,
       Hub,
   }

   #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
   #[serde(tag = "target", rename_all = "snake_case")]
   pub enum AgentMcpRelaySpec {
       /// 透传到发起方轻量客户端本地托管的第三方 MCP Server（需客户端协商 FeatureFlag::ClientMcpRelay）
       Client {
           server_id: String,
           #[serde(default, skip_serializing_if = "Option::is_none")]
           description: Option<String>,
           #[serde(default)]
           allowed_tools: Vec<String>,   // 空表示不限制（仍受 deny_tools 约束）；支持尾通配 "*"
           #[serde(default)]
           deny_tools: Vec<String>,
       },
       /// 透传到另一台已注册 Worker B 静态配置的本地/内网 MCP Server
       Machine {
           server_id: String,
           machine_id: String,
           /// 必须命中目标 Worker B 本地 `[worker.relay_mcp_servers.<name>]` 白名单（禁止远程注入任意命令）
           remote_server_name: String,
           #[serde(default, skip_serializing_if = "Option::is_none")]
           description: Option<String>,
           #[serde(default)]
           allowed_tools: Vec<String>,
           #[serde(default)]
           deny_tools: Vec<String>,
       },
       /// 由 Hub 直接代理出网访问 `store` (`system:mcp/<store_mcp_ref>`) 中的 HTTP/SSE MCP，凭据永不出 Hub
       Hub {
           server_id: String,
           store_mcp_ref: String,        // 必须命中远程 Worker Profile 的 `mcp_refs` 白名单
           #[serde(default, skip_serializing_if = "Option::is_none")]
           description: Option<String>,
           #[serde(default)]
           allowed_tools: Vec<String>,
           #[serde(default)]
           deny_tools: Vec<String>,
       },
   }
   ```
2. **最小权限标志与 Fork 收缩**：
   - `FeatureFlag` 新增独立的 **`ClientMcpRelay`**（与 `ClientFsMount`、`ClientExec` 隔离）；
   - `WorkerTurnStartParams` / `WorkerSessionForkParams` 追加非敏感描述符 `mcp_relays: Vec<WorkerMcpRelayDescriptor { server_id, target_kind, description }>`（不下发 `machine_id`、`remote_server_name` 或 `store_mcp_ref` / 凭据）；
   - `AgentSessionForkParams` 追加 `mcp_relays: Option<Vec<AgentMcpRelaySpec>>`，遵循与 `fs_mounts` 相同的严格单调收缩规则（跨主体 `admin` fork 不自动继承）。

#### 6.5.2 远程 Worker 多 `server_id` 复用与零额外监听端点

- **复用同一个 `McpBridgeHost` 监听端点**：`McpBridgeHost` 将单活跃连接槽位升级为按 `server_id` 隔离的 **`active_conns: HashMap<String, ConnSlot>`**：
  - `server_id == "sheepcote_workspace"` → 路由给内置 `McpWorkspaceServer`；
  - `server_id == "<relay_id>"` → 路由给 `GenericMcpRelayProxy`；
  - 路径 A（原生 `mcp/message`）：在 `mcpServers` 中为每个 `relay` 注入 `{ "type": "acp", "name": server_id, "serverId": server_id }`，零子进程；
  - 路径 B（`sheepcote mcp-bridge`）：在 `mcpServers` 中为每个 `relay` 注入指向**同一个短路径 `.sock`/Named Pipe** 与同一个 `MCP_BRIDGE_TOKEN` 的 `Stdio` 项（仅 `--server-id <relay_id>` 不同），零额外监听端点；
- **`launch_key` 收窄**：仅将 `Vec<(server_id, target_kind)>` 纳入 `compute_launch_key`；客户端重连 `agent.mount_bind`、Hub 轮转 `system:mcp/*` Token 或调整目标端 MCP 凭据均**不重启远程 ACP 进程**。

#### 6.5.3 Hub 中转协议、工具过滤、双向通知与目标端自动补握手

```mermaid
sequenceDiagram
    participant Agent as 远程 ACP Agent
    participant WorkerA as 远程 Worker A<br/>(GenericMcpRelayProxy + PermissionBroker)
    participant Hub as HubRuntime<br/>(McpRelayRouter + L7 工具过滤/审计)
    participant Target as 目标端<br/>(Client / Worker B / Hub HTTP Gateway)
    participant ThirdParty as 第三方 MCP Server

    Agent->>WorkerA: MCP tools/call { name: "query_db", arguments: {...} }
    WorkerA->>WorkerA: 查缓存 readOnlyHint -> Hybrid 下非只读走 PermissionBroker 审批
    WorkerA->>Hub: [Ch 0 LongWait] agent._hub_mcp_message<br/>{ session_id, turn_id, server_id, message }
    Hub->>Hub: 1. 隧道鉴权 + session/turn 活跃 + owner 限流<br/>2. 校验 method=="tools/call" 且 name 命中 allowed_tools & !deny_tools<br/>3. 审计 { owner, session_id, server_id, method, tool_name }
    Hub->>Target: [Ch 0 LongWait] client.mcp_message / mcp._worker_message / Hub HTTP
    Note over Target,ThirdParty: Auto-Reinitialize: 若本地第三方 MCP 未初始化或刚重启，<br/>目标端自动代发 initialize + notifications/initialized
    Target->>ThirdParty: 透传 MCP JSON-RPC
    ThirdParty-->>Target: MCP JSON-RPC Response (<= 1.5 MiB 预算)
    Target-->>Hub: Response (若为 tools/list 则按 allowed/deny_tools 过滤)
    Hub-->>WorkerA: Response (缓存各工具 annotations.readOnlyHint)
    WorkerA-->>Agent: MCP JSON-RPC Response
```

1. **内部双向 RPC 与通知清单（均禁止外部直调，请求全部归 `ConcurrencyTier::LongWait`）**：
   - 请求-响应（受 `hub.agent_mcp_relay_timeout_s = 45s` 与 `<= 1.5 MiB` 序列化预算保护）：
     - Worker A → Hub：`agent._hub_mcp_message { session_id, turn_id, server_id, message: Value }` → `{ message: Option<Value> }`
     - Hub → Client：`client.mcp_message { session_id, server_id, message: Value }`
     - Hub → Worker B：`mcp._worker_message { session_id, server_name, message: Value }`
     - Hub 本地（`target == Hub`）：`HubHttpMcpGateway` 读取 `store(system:mcp/<ref>)` 附加认证 Header 发 Streamable HTTP 请求（凭据永不下发 Worker）。
   - 对称反向通知（单向 Ch 0 Notification，支持 `notifications/progress` 与 `notifications/tools/list_changed`）：
     - Client / Worker B → Hub：`client.mcp_notify` / `mcp._worker_notify { session_id, server_id, notification }`；
     - Hub 校验来源连接匹配 `ClientMountRegistry` / 目标 `machine_id` 且会话活跃后，发 `agent._worker_mcp_notify { session_id, server_id, notification }` 给 Worker A，由 `McpBridgeHost` 或原生 `AcpConn` 写回 Agent。
2. **目标端自动补握手（Auto-Reinitialize）**：
   - `ClientWorkspaceHandler`（形态 B）与 Worker B `LocalMcpRelayManager`（形态 A）按 `(session_id, server_id)` 管理本地第三方 MCP 连接；
   - 当客户端闪断重连、或本地第三方 MCP 子进程崩溃拉起后收到远端发来的 `tools/call` / `tools/list`，若检测到下游处于未初始化态，**自动补发 `initialize` + `notifications/initialized`** 再执行业务调用；同时把下游 `sampling/createMessage` 反向请求直接拒回 `-32601 MethodNotFound`。
3. **Worker 侧审批与 Hub 侧防绕过双重把关**：
   - **Worker 侧**：`GenericMcpRelayProxy` 在收到 `tools/list` 响应时缓存每个工具的 `annotations.readOnlyHint`（**未声明一律按有副作用写操作处理**）；调用 `tools/call` 时构造 `PermissionPrompt`（`source: PermissionSource::HostMcpRelay { server_id, target_kind, tool_name, read_only_hint }`，`diff` 为截断 `<= 4 KiB` 的参数摘要）走 3×2 审批矩阵（`Hybrid` 仅 `readOnlyHint == Some(true)` 自动放行，`Policy` 下 `Client` 目标非只读工具默认硬拒）；
   - **Hub 侧**：不仅在 `tools/list` 响应中过滤禁用工具，更在每次 `tools/call` 请求中转时强制复核 `params.name`，彻底堵死 Prompt Injection 绕过列表直接盲调禁用工具。

---

## 7. 安全威胁模型与纵深防御矩阵

| 威胁场景 | 攻击面 | 强制防御机制 |
| :--- | :--- | :--- |
| **T1：恶意 Prompt 删/改或外泄本地敏感文件** | 远程 LLM 受 Prompt Injection 控制 | 1) 默认 `fs_mounts = []`；2) 空路径硬拒防删挂载根；3) `ReadOnly` 多层硬截断；4) 双端默认统一大小写不敏感 `deny_globs` 屏蔽 `.ssh`/`.env`/`.git/hooks`/密钥；5) `Hybrid`/`Interactive` 写删强制经 `PermissionBroker` 人类审批；`Policy` 默认禁 `Client` 写 |
| **T2：恶意 ACP Agent 伪造 `mount://` 绕过本地沙箱** | ACP `session/request_permission` 伪造 `locations` | `PermissionPrompt.source` 强类型隔离：仅内部 `HostVirtualFs` 允许 `mount://`，`AcpAgent` 报 `mount://` 一律拒 |
| **T3：被攻陷远程 Worker 越权读写其他机器（Confused Deputy）** | 恶意 `role="node"` 节点发 `agent._hub_fs_op` | Hub 校验 `relay.machine_id_for_conn(conn_id) == session.machine_id`、`turn` 活跃、按 `owner_principal_id` 重新鉴权，且通过 `filesystem._worker_fs_op` 将目标机锚定在 `jail_root = root_path` 防 symlink 逃逸 |
| **T4：外部主体（含 `admin`）直调内部方法** | 外部连接调 `agent._hub_*` / `filesystem._worker_*` / `client.*` | `check_method_allowed` 在 `is_admin()` 之前硬拒；`dispatch_inner` 仅在 `relay.machine_id_for_conn` 命中时放行 `agent._hub_fs_op` |
| **T5：被攻陷 Hub 篡改路径或跨会话串扰客户端** | Hub 发越界或错会话 `client.fs_op` | `ClientFsMountHandler` 按 `(session_id, mount_id)` 双键查表；`LocalPathJailFs` 零信任远端，强做 `normalize_rel_path` + `canonicalize` + `O_NOFOLLOW` + `deny_globs` |
| **T6：TOCTOU 覆写 / `__absent__` 竞态** | 审批或并发窗口内文件被修改/新建 | `expected_sha256` 同路径锁校验；`__absent__` 使用 `O_CREAT \| O_EXCL` 原子新建 |
| **T7：同 UID `bash` 劫持 `mcp-bridge` Socket** | 远程 Agent `bash` 读 `/proc/<pid>/environ` | Unix `0600` / Windows 当前用户 DACL + `PR_SET_DUMPABLE=0` + 启动清空 `MCP_BRIDGE_TOKEN` + `McpBridgeHost` 常量时间鉴权与单活跃连接抢占 |
| **T8：大帧炸隧道 / Ch 0 HoL / 搜索打爆 CPU 与内存** | 1 MiB 文本转义膨胀、恶意正则、海量并发 | 出站 `<= 2 MiB` 防御拦截 + `1.5 MiB` 序列化预算截断 + `OutboundScheduler` Tier 0/1 拆分 + `regex` 内存/DFA 限制 + `spawn_blocking` 可取消标志 + `64 MiB` 扫描上限 + Worker 全局 `12` 并发上限 + `pending_rpcs` RAII 清理 |
| **T9：跨机 Bash / `cargo build` 导致任意代码执行或僵尸进程锁目录** | Prompt Injection 通过 `exec_run`/`term_run` 或修改 `build.rs` 执行恶意命令 | 1) `exec.enabled` / `allow_shell` / `allow_terminal` 全部默认关闭，且 `FeatureFlag::ClientExec` 独立于 `ClientFsMount`；2) `Hybrid`/`Interactive` 下所有 `exec_run`/`term_run`/`term_send` 强制人类审批（展示目标+cwd+完整命令）；3) `Policy` 模式默认硬拒 `Client` 挂载执行；4) 独立进程组（`-pgid` / Job Object）随 Turn 取消、会话关闭或客户端断连自动强杀回收 |
| **T10：远程 Agent 借 `term_*` 窥视或篡改用户个人终端** | Agent 枚举或猜测其他 `terminal_id` 调 `term_read`/`term_send` | Hub 强制校验 `ActiveTerminalOwnership.labels["sheepcote.agent_session_id"] == session_id`；`term_send` 默认强制 `ConflictMode::RespectHuman`，人类 `terminal.attach` 接管时自动阻断 Agent 输入 |
| **T11：借通用第三方 MCP 透传越权盲调高危工具或递归触发 LLM Sampling** | 恶意 Prompt 绕过 `tools/list` 直接 `tools/call` 禁用工具，或恶意 MCP 发 `sampling/createMessage` | 1) `FeatureFlag::ClientMcpRelay` 独立授权；`Machine` 目标必须命中目标机静态白名单；2) Hub 在 `tools/list` 与 `tools/call` 双处强制执行 `allowed_tools`/`deny_tools` 并审计工具名；3) Worker 对未声明 `readOnlyHint=true` 的工具在 `Hybrid` 下强制走 `PermissionBroker` 审批；4) 目标端硬拒 `sampling/createMessage` |

---

## 8. 配置设计（`sheepcote.toml`）与客户端封装

### 8.1 Hub 与 Worker 配置增量（支持 `system.reload` 热重载）

```toml
[hub]
# Hub 转发单次 agent._hub_fs_op（Machine 与 Client 双分支）的超时（秒）
agent_fs_op_timeout_s = 30
# Hub 转发单次 agent._hub_exec_op / agent._hub_term_op 的等待窗口超时（秒，需略大于 wait_ms 上限 45s）
agent_exec_wait_timeout_s = 50
# Hub 转发单次通用第三方 MCP agent._hub_mcp_message 的超时（秒）
agent_mcp_relay_timeout_s = 45

[worker]
# Worker 发起单次 agent._hub_fs_op RPC 的超时（秒，仅计时审批通过后的网络调用）
agent_fs_op_timeout_s = 30
# 单会话同时允许在途的 MCP 文件操作并发上限（审批通过后才占槽）
agent_fs_max_concurrent_ops = 8
# 单 Worker 跨所有会话同时在途的 agent._hub_fs_op 总上限（必须 < hub.long_wait_concurrency）
agent_fs_max_total_in_flight = 12
# 单次内联读写的默认/上限字节数（默认 512KiB，硬上限 1MiB，且受 1.5MiB JSON 序列化预算兜底）
agent_fs_max_inline_bytes = "512KiB"
# 单会话同时允许运行的最大后台 exec job 数与托管 PTY 数
agent_exec_max_concurrent_jobs = 4
agent_term_max_concurrent_ptys = 4

[worker.agent_profiles.pi]
kind = "acp"
preset = "pi"
max_access = "workspace"
# 是否允许该 Profile 启用跨机 fs_mounts（默认 false，需管理员显式开启）
allow_fs_mounts = true
# 是否允许接受纯客户端 Client 类型挂载（Option<bool>，省略时默认跟随 allow_fs_mounts；
# 若 allow_fs_mounts=false 且 allow_client_fs_mounts=true 则配置校验直接报错）
allow_client_fs_mounts = true
# 是否允许在挂载上开启跨机 exec_* / term_* 及通用第三方 MCP 中转（默认 false，需管理员显式开启）
allow_fs_mount_exec = true
allow_fs_mount_terminal = true
allow_mcp_relays = true
# 是否允许在 ApprovalMode::Policy 无头模式下自动放行 Client 挂载的写/删、命令执行或非只读第三方 MCP 工具（默认均为 false）
allow_policy_client_writes = false
allow_policy_client_exec = false
allow_policy_client_mcp_writes = false
```

### 8.2 客户端最小封装（`sheepcote_fs::ClientWorkspaceHandler`）

- 维护按 `(session_id, mount_id)` 隔离的 `LocalPathJailFs` 挂载表、可选 `LocalProcessExecutor`（需 `FeatureFlag::ClientExec`）与可选本地第三方 MCP 代理表 `LocalMcpRelayManager`（需 `FeatureFlag::ClientMcpRelay`，内置断连 Auto-Reinitialize 与退出清理）；
- 注册到客户端 Framed `SessionHandler::handle_request` 中：按已协商能力分别处理 `client.fs_op`、`client.exec_op`、`client.mcp_message`，未命中 `(session_id, mount_id|server_id)` 返回 `ErrorKind::NotFound`；连接关闭时自动回收全部未退出子进程组。

---

## 9. 分阶段实施路线图与验收标准

### Phase 1：`sheepcote-fs` 内核 + `filesystem.{stat,list,search}` + `filesystem._worker_fs_op`
- **范围**：
  - `sheepcote-proto` 新增 `FsOpRequest`/`FsOpResult`、`filesystem.{stat,list,search}`、`sha256`/`expected_sha256`、`WorkerFsOpParams`，更新 `schema/current/`；
  - 新建 `crates/sheepcote-fs` 实现 `AbstractFileSystem`、`FsMountTable`、`LocalPathJailFs`（含 `O_NOFOLLOW` / `create_new` / CRLF Patch / 可取消 `spawn_blocking` / 默认大小写不敏感 `deny_globs` / Windows 路径不变量）与 `diff`；
  - `services/filesystem.rs` 底层迁移复用 `LocalPathJailFs` 并新增 `stat`/`list`/`search` 与内部 `worker_fs_op`；`scheduler.rs` 补全 `LongWait` 分类与 Tier 0/1 拆分；`session.rs` 补齐 Ch 0 超限防炸帧、RAII `pending_rpcs` 清理与 `SessionRegistry::get`。
- **验收标准**：
  - `sheepcote-fs` 单测全覆盖：跨 OS 路径规范化、空路径删根拒绝、symlink 越狱拦截、默认 `deny_globs`（含大小写变体）、`__absent__` 并发新建竞态、`expected_sha256` CAS 冲突与成功、CRLF 自动回退 Patch、二进制探测、`1.5 MiB` 序列化预算截断、`spawn_blocking` 取消与 `64 MiB` 扫描上限、ReDoS 防护；
  - `sheepcote-holder` 依赖树零新增；`runtime_coverage`、`schema_guard`、`herdr_compat` 全绿。

### Phase 2：Worker MCP-on-ACP 引擎 + `sheepcote mcp-bridge` + `@razorbackdb/pi-acp@0.0.36` 实机验收
- **范围**：
  - `AcpConn` 拆分四槽位回调与 `add_redacted_secret`；`PermissionPrompt` 增加 `source` 与 `diff`，修复 `decide_interactive` 并发翻抖；
  - `HostBridges` 新增 `mcp`；`PooledAcpEntry` 持有 `McpBridgeHost`；`HarnessManager` 持有 `SessionFsState`（LRU CAS 缓存）；`Harness::fork_session` 透传 `HostBridges`/`fs_mounts`；
  - 实现 `harness/mcp/{mod.rs,fs_server.rs,bridge_host.rs}`、`local_transport::{bind_endpoint,connect_endpoint}`、同步 `src/main.rs` 拆分与 `src/cli/mcp_bridge.rs`。
- **验收标准**：
  - Mock ACP 测试全覆盖：路径 A（原生 `mcp/message`）与路径 B（`sheepcote mcp-bridge`）、3×2 审批矩阵、`AcpAgent` 伪造 `mount://` 硬拒、`McpBridgeHost` 无效 Token 拒绝与单连接抢占、`Semaphore` 不在审批期间占槽、连续 `fs_patch` CAS 缓存刷新、`session/fork` 热连接复用；
  - `@razorbackdb/pi-acp@0.0.36` 实机集成测试：通过 `session/new.mcpServers` 注入 `sheepcote_fs`，验证 `fs_mounts` → `fs_list` → `fs_search` → `fs_read` → `fs_patch`（含 `PermissionRequested.diff` 审批）、`session/resume` 热复用 `mcpServers` 一致性、`session_close` 与取消超时零 `.sock`/进程残留。

### Phase 3：Hub `FsMountRouter` + `agent._hub_fs_op` + 形态 A（`Machine` 挂载）端到端打通
- **范围**：
  - `agent.*` 扩展 `fs_mounts`、`AgentProfileInfo.allow_fs_mounts/allow_client_fs_mounts`；
  - `HubRuntime` 实现前置隧道拦截 `agent._hub_fs_op`、预注册 `turn_id`、按 `owner` 限流/鉴权/审计、`"local-admin"` 特判、`session_open` 全量校验与 `session_fork` 单调收缩/防 `admin` 提权；
  - `WorkerRuntime` 注入动态 `HubSessionProvider` 与 `RemoteHubFsBackend`。
- **验收标准**：
  - 双 Worker 端到端集成测试（覆盖反向隧道、`--via`、Standalone）：远程 Worker A 的 ACP Agent 经 Hub 读写本地 Worker B 的挂载子目录；
  - 安全与韧性负向测试：symlink 逃出 `mount.root_path` 被目标 Worker B 硬拒；外部（含 `admin`）直调 `agent._hub_fs_op` / `filesystem._worker_fs_op` 被拒；非属主节点伪造被拒；已吊销/无权 owner 被拒；`admin` fork `member` 不继承挂载；Worker 隧道闪断重连后活跃 Turn 继续成功读写；并发大 `fs_read` 不饿死 `system.ping` 与 `turn_attach`。

### Phase 4：形态 B（纯轻量客户端 `Client` 挂载）端到端打通
- **范围**：
  - `FeatureFlag::ClientFsMount`（含 `services/system.rs` 与 `LocalTransport` Plain→Framed 升级修复）、`agent.mount_bind`、`client.fs_op`；
  - Hub 实现 `ClientMountRegistry`（`session_open` 及幂等重放自动绑定、`mount_bind` 抢占重绑并取消旧在途 RPC、`on_session_closed` 与 `session_close` 自动清理）；
  - 实现 `sheepcote_fs::ClientFsMountHandler`。
- **验收标准**：
  - 纯 Framed 客户端（覆盖 SSH / WS / `LocalTransport` 三种传输，无本地 Worker）挂载本地目录，远程 ACP Agent 跑通 `fs_list` → `fs_read` → `fs_patch`（含 Diff 审批与 CAS 冲突重试）；
  - 客户端断连后远程 `fs_read` 立即返回 `client mount offline` 而不悬挂；重连调 `agent.mount_bind` 后恢复读写，且远程 ACP 进程 `pid` 零重启；`Policy` 模式下 `Client` 写操作默认被拒。

### Phase 5：高兼容跨机 Bash/Exec（`exec_*`）与交互式 PTY 旁观（`term_*`）
- **范围**：
  - `sheepcote-proto` 新增 `AgentMountExecPolicy`、`ExecShellKind`、`ExecOpRequest`/`ExecOpResult`、`FeatureFlag::ClientExec`；
  - `sheepcote-fs` 新增 `AbstractExecutor` 与 `LocalProcessExecutor`（Unix/Windows 跨平台 Shell 自动探测、非交互环境卫生、同步等待 `wait_ms <= 45s` + 异步 `job_id` 续等、头尾保留截断、独立进程组强杀）；
  - `sheepcote_workspace` 虚拟 MCP Server 增量注册 `exec_run`/`exec_wait`/`exec_kill` 与（形态 A 专属）`term_run`/`term_read`/`term_wait`/`term_send`/`term_interrupt`/`term_kill`，统一接入 `PermissionBroker`；
  - Hub 实现 `agent._hub_exec_op`（分发至目标机 `machine._worker_exec_op` 或客户端 `client.exec_op`）与 `agent._hub_term_op`（复用目标机 `TerminalService`、写入带 `sheepcote.agent_session_id` 标签的 `redb::terminals_active` 并强制会话级终端隔离、会话关闭自动回收）。
- **验收标准**：
  - **跨机 Bash / `cargo build` 闭环**：远程 ACP Agent（`@razorbackdb/pi-acp@0.0.36`）在本地 `Machine` 与 `Client` 挂载目录中依次完成 `fs_read` → `fs_patch` → `exec_run`（含管道/重定向与超过 `wait_ms` 自动转 `job_id` 再 `exec_wait` 的长耗时编译）→ 验证头尾截断保留尾部报错 → 取消 Turn 时本地进程组被完整回收无锁残留；
  - **交互式 PTY 旁观与接管闭环（形态 A）**：远程 Agent 调 `term_run` 启动构建/命令 → 人类客户端通过 `terminal.list` 发现并调用 `terminal.attach` 实时旁观 → 人类输入接管时 Agent `term_send` 因 `ConflictMode::RespectHuman` 收到 `Blocked` 避让；
  - **安全负向测试**：Agent 无法读写/杀死同机非本会话创建的其他 `terminal_id`；未协商 `ClientExec` 或 `exec.enabled == false` 硬拒；`Client` 挂载设 `allow_terminal = true` 返 `InvalidParams`；`Policy` 模式默认拒 `Client` 执行。

### Phase 6：通用第三方 MCP 跨机透明中转（Path 2A：`agent._hub_mcp_message`）
- **范围**：
  - `sheepcote-proto` 新增 `AgentMcpRelaySpec`（`Client` / `Machine` / `Hub`）、`WorkerMcpRelayDescriptor`、`FeatureFlag::ClientMcpRelay`、`HubMcpMessageParams`；
  - `McpBridgeHost` 升级为按 `server_id` 隔离的单活跃连接映射表，新增 `GenericMcpRelayProxy`（`readOnlyHint` 缓存 + `PermissionBroker` 审批）；
  - Hub 实现 `McpRelayRouter`（`allowed_tools`/`deny_tools` 过滤 + 工具级审计 + `HubHttpMcpGateway` 零凭据下发 + 对称反向 `mcp_notify` 路由）；
  - `sheepcote-fs`（或 `ClientWorkspaceHandler`）与 Worker B 新增 `LocalMcpRelayManager`（支持本地第三方 `stdio`/HTTP MCP 启动、Auto-Reinitialize 补握手与拒 `sampling/createMessage`）。
- **验收标准**：
  - 端到端测试覆盖三种目标（本地客户端第三方 `stdio` MCP、内网 Worker B 静态白名单 MCP、Hub `store` `system:mcp/*` 托管 HTTP MCP）：验证凭据永不出 Hub、客户端断连重连后 Auto-Reinitialize 无感续跑且远程 ACP 进程零重启；
  - 安全负向测试：禁用工具在 `tools/list` 被隐藏且直接盲调 `tools/call` 被 Hub 硬拒；未声明 `readOnlyHint=true` 的工具在 `Hybrid` 下触发审批；`sampling/createMessage` 返回 `-32601`；未协商 `ClientMcpRelay` 拒绝中转。

### Phase 7（可选扩展）：大文件 Staging 搬运与 `Ch >= 1` 流式 MCP 隧道
- 当单文件 `> 1 MiB` 时，通过现有 `Ch >= 1` 流式通道或 Hub `store` 搬运到远程 Worker 受控 staging 目录并返回路径指针；若未来出现频繁 `> 1.5 MiB` 单条第三方 MCP 报文需求，可按需演进 `HubRelay` 反向 `Ch >= 1` NDJSON 字节流中继（Path 2B）。

---

## 10. 评审定稿决策记录（ADR 摘要）

| 编号 | 决策主题 | 最终采纳方案 |
| :--- | :--- | :--- |
| **ADR-1** | 形态 A（`Machine` 挂载）Hub → 目标 Worker 协议 | 公开面新增只读 `filesystem.{stat,list,search}`（不暴露 `filesystem.delete` 给普通 `member`）；Hub 转发 `Machine` 挂载统一走内部 `filesystem._worker_fs_op` 直通目标端 `LocalPathJailFs`，零 DTO 损耗并强制 `jail_root` 沙箱锚定 |
| **ADR-2** | `McpFsServer` 3×2 审批矩阵 | `Hybrid`（默认）：只读自动放行、写删交互审批；`Interactive`：全部审批；`Policy`（无头）：`Machine` 挂载按 `AccessLevel` 自动放行，`Client` 挂载默认硬拒写删（除非 Profile 显式开启 `allow_policy_client_writes`） |
| **ADR-3** | `fs_patch` 跨平台换行符策略 | 先做精确字面匹配（`count == 1`）；若 0 匹配且目标文件为 CRLF，自动将 `old_text`/`new_text` 转为 CRLF 重试一次并保留原文件 CRLF |
| **ADR-4** | 默认敏感文件 `deny_globs` 范围 | `Machine` 与 `Client` 挂载双端默认一致启用大小写不敏感黑名单（`.git/hooks/**`、`.git/config`、`.ssh/**`、`.gnupg/**`、`.env` / `.env.*`、`*.pem`/`*.key`、`.aws/credentials`、`.kube/config`、`.npmrc`、`node_token.json`/`node_identity.key`），允许本地显式覆盖 |
| **ADR-5** | `@razorbackdb/pi-acp@0.0.36` 下沉传输策略 | Phase 2 统一采用 `sheepcote mcp-bridge`（`Stdio ↔ LocalTransport`，零端口暴露）+ 原生 ACP `mcp/message`，不额外暴露本机 HTTP 端口 |
| **ADR-6** | Crate 分层与无环依赖 | 线缆 DTO 归属 `sheepcote-proto`；`AbstractFileSystem`/`LocalPathJailFs`/`AbstractExecutor`/`LocalProcessExecutor`/`ClientWorkspaceHandler` 独立为新 crate `sheepcote-fs`，保持 `sheepcote-core` 与 `sheepcote-holder` 极简无膨胀 |
| **ADR-7** | 传输背压、帧预算与安全隔离 | Ch 0 出站 `<= 2 MiB` 防炸连拦截 + `1.5 MiB` 动态序列化截断 + `OutboundScheduler` Tier 0/1 拆分防 HoL 与 Keepalive 误杀 + `pending_rpcs` RAII 清理；`PermissionPrompt.source` 强类型隔离防 `mount://` 伪造；`PermissionRequested.diff` 零 RTT 预览 |
| **ADR-8** | Hub 鉴权、竞态与 `LocalTransport` 兼容 | `dispatch_inner` 前置隧道拦截 `agent._hub_*` 并按 `owner` 限流；`handle_agent_turn_start` 前置预注册 `turn_id`；特判保留 ID `"local-admin"`；`LocalTransport` Plain→Framed 升级透传 `HelloResult.features` |
| **ADR-9** | 高兼容 Bash/Shell 跨机执行（`exec_*`） | 双形态通用 `AbstractExecutor` + `LocalProcessExecutor`，同时支持 `command`（高兼容 Bash/Shell，自动探测 Unix bash/sh 与 Windows Git Bash/pwsh/cmd、非交互卫生、工具链 PATH 保留）与 `argv`（XOR）；采用同步等待（`wait_ms <= 45s`）+ 自动转异步 `job_id` 规避 MCP 60s 超时；头尾截断（`16+112 KiB`）+ 独立进程组随 Turn/会话回收；`FeatureFlag::ClientExec` 独立授权 |
| **ADR-10** | 交互式 PTY 旁观与接管（`term_*`） | 仅对形态 A（`Machine` 挂载且显式 `allow_terminal = true`）开放 `term_{run,read,wait,send,interrupt,kill}`，直接复用目标 Worker `TerminalService`；Hub 写入 `owner_principal_id` 与 `sheepcote.agent_session_id` 标签，支持人类直接 `terminal.attach` 实时旁观与 `ConflictMode::RespectHuman` 无缝接管，同时严格隔离非本会话创建的终端 |
| **ADR-11** | 通用第三方 MCP 跨机透传（Path 2A） | 复用全双工 Ch 0 `agent._hub_mcp_message` 与单 `McpBridgeHost` 按 `server_id` 分发，统一支持 `Client`（独立 `FeatureFlag::ClientMcpRelay`）、`Machine`（目标机静态白名单）与 `Hub`（`system:mcp/*` 凭据不出 Hub）；Hub 在 `tools/list` 与 `tools/call` 双处强执行 `allowed_tools`/`deny_tools` 与审计，Worker 按 `readOnlyHint` 接入 `PermissionBroker`，目标端内置断连 Auto-Reinitialize 补握手并硬拒 `sampling/createMessage` |
