# `sheepcote-supervisor` 通用嵌入式监管、热更新与热重载库设计

**状态：已按逐项决议定稿（OQ-1~OQ-5、ID-1~ID-9 全部确认），可进入实施。** 本文在 [supervisor_design.md](supervisor_design.md) 已落地的单机监管与更新机制基础上，定义如何将其解耦为独立通用库 `crates/sheepcote-supervisor`，同时支撑：

1. **独立可嵌入库**：无 Sheepcote 业务依赖、无 `Cargo.lock` 之外新增第三方依赖，可被 `sheepcote`、`ewe`（Desktop / Web）及任意第三方 Rust 应用直接嵌入；
2. **双运行模式**：同时支持**模式 A（独立常驻 Supervisor 守护进程，统一托管多服务）**与**模式 B（进程内嵌控制器，零后台常驻）**，并支持平滑切换；
3. **三层热重载与热更新**：**配置热重载**、**签名资源包/插件热替换**、**后端蓝绿零中断交接**；
4. **打通 `ewe` 接入 `worker/cloud` 断层**：修复当前 `HolderClient` 强依赖外部 `supervisor.sock` 导致 `ewe` 无法纯内嵌 `WorkerRuntime` 的衔接问题。

---

## 1. 背景与架构目标

### 1.1 当前实现的耦合与断层

在 [supervisor_design.md](supervisor_design.md) 落地后，当前架构存在两个限制：

1. **Supervisor 与 Sheepcote 业务紧耦合**：
   - `crates/sheepcote-runtime/src/supervisor/` 直接依赖 `sheepcote-core`、`sheepcote-proto`，并硬编码了 `ManagedService::{Cloud, Worker}`、`Holder` 槽位、单一 `sheepcote-runtime` 版本轨道以及 `cloud_schema_version` 预检。
   - 外部应用（如 `ewe-web`、`ewe-desktop` 或其他伴生服务）无法注册托管项，也无法独立复用其 Ed25519 验签更新、退避熔断和进程接管能力。
2. **`ewe` 内嵌 Worker 与 `holder.ensure` 的衔接断层**：
   - [cloud_worker_ewe_architecture_design.md](cloud_worker_ewe_architecture_design.md) 规划 `ewe` 可离线单进程内嵌 `WorkerRuntime`（走 `InMemoryTransport`）并自行保活独立 `Holder` 进程；
   - 但现行 [holder/client.rs](../../crates/sheepcote-runtime/src/holder/client.rs) 已移除 `HolderSpawner`，改为强制向 `supervisor.sock` 发送 `holder.ensure`。无外部 Supervisor 时，内嵌 `WorkerRuntime` 无法按需拉起 PTY Holder。

### 1.2 设计目标与非目标

**目标**：
- 拆分独立 crate `crates/sheepcote-supervisor`（OQ-1），位于 workspace 依赖图最底层，零业务依赖、零 C/Zig 工具链依赖、零 `Cargo.lock` 之外的新增第三方依赖（OQ-4），未来可直接独立发布至 crates.io。
- 完整保留 [supervisor_design.md](supervisor_design.md) 中已验证的安全与可靠性不变量（路径防穿越、OS 进程身份校验、Ed25519 原字节验签、`update.json` 崩溃恢复、非连带终止、熔断退避）。
- 原生支持**多发布轨道（`ReleaseTrack`）**、**声明式/代码式服务注册**、**配置热重载**、**资源包/插件热替换**、**后端蓝绿交接**。
- `sheepcote` 自身退化为 `sheepcote-supervisor` 的标准宿主，所有现有 CLI 行为、OpenRPC 兼容与验收测试保持通过。

**非目标**：
- 不替代集群编排器（Kubernetes / Nomad）；单机仍是核心边界。
- 不支持主进程内基于 `dlopen`/`dlclose` 的原生 Rust 动态库热替换（Rust 无稳定 ABI 且卸载存在内存安全隐患）；插件热替换采用**进程隔离插件**与**宿主回调式 WASM 插件**。
- 不允许系统级部署通过运行期 RPC 注入任意可执行文件路径（防本地提权）。
- 不内置 WASM 运行时、不内置 `hyper`、`zip`、`notify`、`arc-swap`（OQ-4、ID-4）。

---

## 2. Workspace 依赖边界与 Feature 划分

### 2.1 无环依赖拓扑

```text
                ┌──────────────────────────────────────────────┐
                │       crates/sheepcote-supervisor (独立库)    │
                │  零业务依赖，零新增第三方 crate，可独立发布    │
                └──────────────────┬───────────────────────────┘
                                   │
          ┌────────────────────────┼────────────────────────┐
          ▼                        ▼                        ▼
  sheepcote-core           sheepcote-runtime              ewe / 第三方应用
  (复用 ipc / update       (注册 Cloud/Worker/Holder       • 独立嵌入热更/热重载
   通用原语)                Driver 与 UpdateHook)          • 可选接入 Worker/Cloud
          │                        │                        │
          └───────────┬────────────┘                        │
                      ▼                                     │
            sheepcote / sheepcote-runtime ◄───(或直连/内嵌)──┘
            (薄壳 Launcher 仅依赖 launcher feature)
```

`crates/sheepcote-supervisor` **严禁依赖** `sheepcote-core`、`sheepcote-proto`、`sheepcote-storage`、`sheepcote-transport`、`sheepcote-runtime`、`redb`、`libghostty-vt`、`portable-pty`、`russh`、`hyper`。

- 跨平台本地 IPC（`LocalListener` / `LocalStream` / `LocalPeerCred`）从 `sheepcote-core::local_transport` 下沉到 `sheepcote-supervisor::ipc`；`sheepcote-core::local_transport` 保留 `LocalEndpointKind` 枚举并薄包装调用 `sheepcote-supervisor::ipc`，对上层零破坏。
- `sheepcote-supervisor::ipc::rpc` 内置约 80 行的轻量 JSON-RPC 2.0 NDJSON 帧类型，不依赖 `sheepcote-proto`。

### 2.2 Cargo Feature 矩阵

按嵌入场景按需裁剪编译体积（全部依赖均已存在于当前 `Cargo.lock`）：

| Feature | 启用模块 | 核心依赖 | 典型使用方 |
| --- | --- | --- | --- |
| `launcher` | `launcher`（读 `state.json` + 可选 `boot_guard.json` + 路径校验 + `exec`） | 仅 `serde`、`serde_json`（**无 tokio**） | `sheepcote`、`ewe` 极薄 Launcher 入口 |
| `process` | `runtime_record`、独占锁、OS 身份校验、接管、健康退避机 | `tokio`、`nix` / `windows-sys`、`ulid` | 进程监管基座 |
| `ipc` | UDS / Named Pipe、`LocalPeerCred`、NDJSON RPC | `tokio`、`serde_json`、`nix` / `windows-sys` | `sheepcote-core`、客户端 SDK、Daemon 控制面 |
| `update` | `ReleaseTrack`、`VersionStore`、Ed25519 验签、`.tar.gz` 解压、事务与回滚、维护窗口 | `ed25519-dalek`、`sha2`、`hex`、`base64`、`tar`、`flate2` | 独立更新器、嵌入式自更新 |
| `reload` | `ConfigReloader`（内容哈希轮询）、`BundleTrack`（`std::sync::RwLock<Arc<ActiveBundle>>`） | `update` + `toml` | Ewe Web/Desktop 配置与前端资源热重载 |
| `blue-green` | 蓝绿双槽状态机、L4 `ProxyHandover`、Unix `LISTEN_FDS` `FdHandover` | `process` + `tokio` | Ewe Web / HTTP API / 网关后端 |
| `embedded` | `EmbeddedSupervisor` 进程内门面 | `process` + `update` + `reload` | 桌面端单进程嵌入（如 Ewe Desktop） |
| `daemon`（默认） | `SupervisorDaemon` 完整守护进程 + 控制面 RPC | `process` + `ipc` + `update` + `reload` + `blue-green` | Sheepcote / Ewe 服务端守护进程 |

---

## 3. 核心抽象模型

### 3.1 `AppLayout`：可定制的应用目录布局

替代原先硬编码 `sheepcote` 的 `StandardPaths`：

```rust
pub struct AppIdentity {
    pub app_id: String,          // e.g. "sheepcote" / "ewe"
    pub display_name: String,    // e.g. "Sheepcote" / "Ewe" (macOS/Windows 目录名)
    pub launcher_bin: String,    // e.g. "ewe" / "ewe.exe"
    pub runtime_bin: String,     // e.g. "ewe-runtime" / "ewe-runtime.exe"
}

pub enum LayoutMode {
    /// 遵循 OS 标准系统级/用户级路径，并由 Launcher 真实路径严格判定
    Standard(InstallMode),
    /// 嵌入式自定义根目录（适用于 Tauri/Electron app_data_dir、便携包、测试）
    Embedded {
        data_root: PathBuf,
        runtime_dir: PathBuf,
        config_file: PathBuf,
    },
}
```

多轨道目录布局（同时 100% 向后兼容主轨道根 `state.json`）：

```text
<runtime_root>/
├── tracks/
│   ├── <track_id>/                  # 例如 sheepcote-runtime / ewe-web / ewe-ui
│   │   ├── state.json               # { "current": "1.2.0", "previous": "1.1.0" }
│   │   ├── versions/<ver>/          # 不可变版本目录（二进制或资源包）
│   │   └── staging/<op_id>/         # 临时下载与验签区
├── state.json                       # 主入口轨道同步镜像（供极薄 Launcher 直接读取）
├── boot_guard.json                  # 仅在模式 B 手动更新重启期间短暂存在（ID-9）
├── versions/<ver>/                  # 主入口轨道版本目录兼容路径
├── services.d/*.toml                # 可选声明式扩展服务配置（ID-1）
└── supervisor/
    ├── supervisor_state.json        # 审计日志、熔断计数、拒绝制品列表
    └── transactions/<track_id>.json # 每轨道独立的持久更新事务文件
```

### 3.2 通用子进程契约环境变量（OQ-1）

所有由 `sheepcote-supervisor` 启动的子进程统一使用中性前缀 `SUPERVISOR_*`（与具体宿主无关）：

| 环境变量 | 含义 | 适用场景 |
| --- | --- | --- |
| `SUPERVISOR_SERVICE_ID` | 当前服务 ID | 全部受管服务 |
| `SUPERVISOR_GENERATION` | 当前实例唯一代次 ULID | 全部受管服务 |
| `SUPERVISOR_VERSION` | 当前运行的轨道版本号 | 全部受管服务 |
| `SUPERVISOR_RUNTIME_DIR` | 私有运行时目录（锁、记录、UDS） | 全部受管服务 |
| `SUPERVISOR_CONTROL_TOKEN` | 每代次随机生成的 32 字节 hex 控制令牌 | `HttpDriver` 服务 |
| `SUPERVISOR_SLOT` | `blue` 或 `green` | `BlueGreen` 服务 |
| `SUPERVISOR_BIND_ADDR` | 后端槽位建议绑定地址（Unix UDS 路径或 `127.0.0.1:0`） | `BlueGreen(ProxyHandover)` |
| `LISTEN_FDS` / `LISTEN_PID` | 标准 systemd `sd_listen_fds` 继承 FD 协议（从 fd 3 开始） | Unix `BlueGreen(FdHandover)` |

### 3.3 `ServiceSpec` 与 `services.d/*.toml` 规则（ID-1）

用动态 `ServiceId(String)` 替代固定枚举 `ManagedService::{Cloud, Worker}`：

```rust
pub struct ServiceSpec {
    pub id: ServiceId,                     // [a-z0-9][a-z0-9_-]{0,63}
    pub enabled: bool,
    pub lifecycle: ServiceLifecycle,       // Persistent | OnDemand { idle_timeout }
    pub track_id: Option<TrackId>,         // 关联的发布轨道（缺省为主轨道或无轨道外部命令）
    pub driver_kind: String,               // "process" | "http" | "local_rpc" | 宿主自定义名
    pub command: CommandSpec,              // 可执行文件（支持 ${track_bin}）、参数、env、cwd
    pub depends_on: Vec<ServiceId>,        // DAG 启动拓扑（停止时自动逆序）
    pub handover: HandoverStrategy,        // StopThenStart | BlueGreen(BlueGreenSpec)
    pub reload: ReloadStrategy,            // None | SignalSighup | DriverReload | Restart | BlueGreen
    pub update_policy: UpdatePolicy,       // Coupled | DeferUntilIdle | Independent
    pub health: HealthPolicy,              // 探活间隔、启动超时、退避与熔断预算
    pub state_dir: Option<PathBuf>,
}
```

**声明式注册与热加载硬规则（ID-1）**：
1. **来源**：代码注册（`SupervisorBuilder::register_service`）+ 主配置 `[services.<id>]` + `<config_dir>/services.d/*.toml`。
2. **安全权限校验**：System 模式下 `services.d/` 目录及每个 `.toml` 文件必须归属 `root`（或服务账户）且不可组/全局可写（Unix `mode & 0o022 == 0`），否则拒绝加载并写审计事件；System 模式下绝不暴露运行期任意注入可执行路径的 RPC。
3. **重名拒绝**：主配置与 `services.d/*.toml`（或不同 `.toml` 文件之间）若出现重名 `service_id`，**整批报错拒绝加载**，禁止静默覆盖。
4. **DAG 严格校验**：`depends_on` 存在环（如 A→B→A）或引用不存在的 `service_id` 时拒绝加载。
5. **删除自动停服**：从 `services.d/` 删除某服务配置文件并触发 `config.reload` 时，Supervisor 自动对该服务执行优雅排空并停止，随后将其从活动槽位表移除。

### 3.4 `ServiceDriver` Trait 与内置驱动（ID-4）

```rust
#[async_trait]
pub trait ServiceDriver: Send + Sync {
    async fn adopt(&self, ctx: &DriverContext, spec: &ServiceSpec) -> AdoptionOutcome;
    async fn spawn(&self, ctx: &DriverContext, spec: &ServiceSpec, launch: SpawnPlan) -> Result<LiveProcess>;
    async fn probe(&self, ctx: &DriverContext, live: &LiveProcess) -> ProbeOutcome;
    async fn reload(&self, ctx: &DriverContext, live: &LiveProcess, req: ReloadRequest) -> Result<ReloadAck>;
    async fn drain(&self, ctx: &DriverContext, live: &LiveProcess, deadline: Duration) -> Result<DrainAck>;
    async fn resume(&self, ctx: &DriverContext, live: &LiveProcess) -> Result<()>;
    async fn stop(&self, ctx: &DriverContext, live: &LiveProcess, deadline: Duration) -> Result<()>;
}
```

**内置 3 种标准 Driver**：
1. **`ProcessDriver`**：仅依赖 OS 进程锁/身份；支持可选 `SIGHUP` 重载与 `SIGTERM`/Windows 终止回退。
2. **`HttpDriver`（ID-4）**：面向 Web/API 后端（如 `ewe-web`），支持 loopback TCP 或 Unix Domain Socket：
   - **认证**：所有控制请求强制携带 `Authorization: Bearer <SUPERVISOR_CONTROL_TOKEN>`；
   - **端点契约**：
     - 探活：`GET <health_path>`（默认 `/healthz`），期望 `200 OK`，可选 JSON `{ "ready": bool, "version": str, "generation": str, "degraded": bool }`；
     - 控制：`POST /_supervisor/reload`、`POST /_supervisor/drain`、`POST /_supervisor/resume`、`POST /_supervisor/shutdown`；
   - **客户端实现**：在 `sheepcote-supervisor` 内基于 `tokio::net::TcpStream` / `LocalStream` 实现极简 HTTP/1.1 短请求封装（`Connection: close`，支持 `Content-Length` 与固定上限响应读取，约 100 行代码），**不引入 `hyper` 依赖**。
3. **`LocalRpcDriver`**：面向 UDS/Named Pipe NDJSON JSON-RPC 2.0 服务，内置 `LocalPeerCred` 鉴权，支持 `system.{ping,status,reload,drain,resume,shutdown}`。

### 3.5 多轨道 `ReleaseManifest` 与 `UpdateHook`（OQ-4、ID-3）

```rust
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReleaseManifest {
    pub version: String,
    pub key_id: String,
    /// 可选轨道 ID；缺省时映射到宿主的主轨道（兼容既有单轨道 manifest）
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub track_id: Option<String>,
    /// 制品类型：默认 Binary；前端/插件资源包使用 Bundle
    #[serde(default)]
    pub kind: ArtifactKind,
    pub artifacts: Vec<ReleaseArtifact>,
    /// 宿主专有扩展字段（如 Sheepcote 的 min_supervisor_version、holder_protocol_version、
    /// cloud_schema_version、min_rollback_schema_version），100% 向前兼容既有顶层结构
    #[serde(flatten)]
    pub extra: BTreeMap<String, serde_json::Value>,
}
```

- **归档格式（OQ-4）**：统一使用 `.tar.gz`（复用 `tar` + `flate2`，拒绝路径穿越、绝对路径、符号链接逃逸与解压炸弹上限）。
- **验签原则**：对 `manifest.json` 原始字节做 Ed25519 验签（绝不重序列化后再验签），未知 `key_id` 一律拒绝。
- **业务预检钩子**：`UpdateHook::preflight(&PreflightInput)` 接收解析后的 `ReleaseManifest`（含 `extra`）与已校验解压目录，由宿主决定是否放行；`UpdateHook::verify_activated` 在切换生效后做冒烟校验，失败立即回滚。

---

## 4. 双运行模式设计（Mode A & Mode B）

### 4.1 模式 A：独立常驻守护进程（`SupervisorDaemon`）

适用于服务端与开启后台常驻的桌面环境：

```text
用户 / Ewe Desktop / OS 服务管理器
           │
           ▼
    Launcher (sheepcote / ewe) ──state.json──► SupervisorDaemon (supervisor.sock)
                                                  ├── [Track: sheepcote-runtime]
                                                  │     ├── cloud   (LocalRpc, StopThenStart)
                                                  │     ├── worker  (LocalRpc, StopThenStart)
                                                  │     └── holder  (OnDemand, DeferUntilIdle)
                                                  ├── [Track: ewe-web]
                                                  │     └── ewe-web (HttpDriver, BlueGreen)
                                                  ├── [Track: ewe-ui]
                                                  │     └── (BundleTrack -> 通知 ewe-web 原地热重载)
                                                  └── [Track: plugins/*]
                                                        └── 外部插件子进程 / MCP 服务
```

#### 控制面 JSON-RPC 方法全集（ID-2）

在兼容现有 [supervisor_design.md](supervisor_design.md) 全部方法名的前提下平滑扩展：

| 方法 | 参数要点 | 说明 |
| --- | --- | --- |
| `supervisor.status` | `{}` | 返回所有服务槽位（含 `active_slot` / `standby_slot` / `fd_handover_degraded` / `config_digest`）、所有轨道版本、活动事务与 Holder 状态 |
| `supervisor.stop` / `supervisor.restart` | `{ operation_id?, intent? }` | 语义不变 |
| `service.status` / `start` / `stop` / `restart` | `{ service: String, operation_id? }` | `service` 从固定枚举放宽为通用 `String`，兼容 `"cloud"` / `"worker"` 与任意注册服务 |
| `service.reload` | `{ service: String, operation_id? }` | 按该服务配置的 `ReloadStrategy` 执行配置/资源热重载 |
| `service.ensure` | `{ service: String, caller_generation? }` | 触发 `OnDemand` 服务按需拉起与并发合并；**保留 `holder.ensure` 作为兼容别名** |
| `config.reload` | `{ operation_id? }` | 触发主配置与 `services.d/*.toml` 两阶段重载与差异派发 |
| `update.check` / `start` / `status` / `rollback` | `{ track_id?, operation_id?, ... }` | 新增可选 `track_id`（缺省映射到主轨道），保证现有 CLI/测试 100% 兼容 |
| `bundle.status` / `activate` / `rollback` | `{ track_id, version?, operation_id? }` | 查询、签名激活或回滚资源包/插件轨道 |

### 4.2 模式 B：进程内嵌控制器（`EmbeddedSupervisor`）（OQ-2、ID-9）

适用于零后台常驻、单文件桌面应用（如轻量 Ewe Desktop / Tauri 应用）：

```text
Ewe Desktop 主进程（经薄 Launcher 引导）
 ├── EmbeddedSupervisor (进程内 Rust 对象，无常驻 daemon)
 │    ├── ConfigReloader<EweConfig>       ──► watch::Receiver<Arc<EweConfig>> 原地热重载
 │    ├── BundleManager("ewe-ui")         ──► RwLock<Arc<ActiveBundle>> 前端资源原子热替换
 │    ├── BundleManager("plugins/*")      ──► 宿主 WASM/资源插件热替换钩子
 │    ├── UpdateEngine("ewe-desktop")     ──► 默认 NotifyOnly：后台自动检查并提示用户手动更新
 │    │                                       用户手动确认后写 boot_guard.json 重启切换 + 崩溃自回滚
 │    └── OnDemandManager("holder")       ──► 独占锁 + OS 身份接管 + 拉起 detached Holder
 │
 └── Embedded WorkerRuntime (可选，InMemoryTransport)
      └── HolderClient ──(HolderEnsurer::InProcess)──► OnDemandManager("holder")
                                                              │
                                                              ▼
                                                  独立 detached Holder 进程
                                                  (Ewe 重启/更新时 PTY 持续保活!)
```

**桌面端手动更新与 Launcher `boot_guard.json` 自回滚流程（OQ-2 + ID-9）**：
1. **默认静默仅检查（OQ-2）**：`EmbeddedSupervisor` 默认使用 `UpdateMode::NotifyOnly`——后台定期检查更新并向上层发出 `UpdateAvailable { version, notes_url }` 事件，**绝不静默强制重启用户桌面应用**。
2. **用户手动确认更新**：用户点击“更新并重启”后，`EmbeddedSupervisor` 执行下载、Ed25519 验签、解压到 `versions/<new>`、原子写入 `boot_guard.json`：
   ```json
   {
     "target_version": "1.4.0",
     "previous_version": "1.3.2",
     "attempts_remaining": 2,
     "created_at_ms": 1790000000000
   }
   ```
   随后原子更新 `state.json.current = "1.4.0"`（保留 `previous = "1.3.2"`）并重启自身（经 Launcher 入口）。
3. **Launcher 最小自回滚守卫（ID-9）**：
   - **常规启动（无 `boot_guard.json`）**：Launcher **零磁盘写入**、无 tokio，行为与原极简设计完全一致；
   - **存在 `boot_guard.json` 且 `state.json.current == target_version`**：
     - 若 `attempts_remaining > 0`：原子写回 `attempts_remaining - 1` 后拉起 `target_version`；
     - 若 `attempts_remaining == 0`：判定新版本启动即崩溃，Launcher 原子回写 `state.json.current = previous_version`，删除 `boot_guard.json`（并写一条 `last_boot_rollback.json` 供 UI 提示用户），自动拉起 `previous_version` 恢复可用！
4. **健康确认**：新版本正常初始化完成后，宿主调用 `embedded.confirm_boot_health()` 原子删除 `boot_guard.json`，提交完成。

### 4.3 模式 A 与模式 B 的隔离与平滑迁移（OQ-3）

1. **`HolderEnsurer` trait**：在 `crates/sheepcote-runtime/src/holder/client.rs` 引入：
   ```rust
   #[async_trait]
   pub trait HolderEnsurer: Send + Sync {
       async fn ensure_holder(&self, worker_generation: Option<String>) -> Result<HolderEnsureResult>;
   }
   ```
   - 模式 A 默认实现：`SupervisorClient`（通过 `supervisor.sock` 调用 `holder.ensure`）；
   - 模式 B 默认实现：`EmbeddedHolderEnsurer`（通过 `EmbeddedSupervisor::ensure_on_demand("holder")` 拉起/接管独立 `Holder`）。
2. **`runtime_dir` 归属与单 Worker 互斥（OQ-3）**：
   - 模式 B 默认使用宿主私有 `embedded runtime_dir`（位于应用自身数据目录下），与系统/用户级 `sheepcote` 彻底隔离，杜绝两个 Worker 同时争抢同一个 `holder.sock`；
   - `ewe` 支持 `connection_mode = Auto | Embedded | Managed`：
     - `Auto`：启动时探测标准用户级 `supervisor.sock` / `worker.sock`；若活跃则直接以**模式 A 客户端**连接，**绝不启动内嵌 Worker**；若不存在则进入模式 B 使用内嵌 `WorkerRuntime`；
     - 从模式 B 显式迁移到模式 A（用户开启后台常驻服务）时，按顺序先关闭内嵌 `WorkerRuntime`（释放 `holder.sock` 连接但保留 `Holder` 进程存活），再由受管 Worker 接管同一 `runtime_dir` 下的 `Holder` 与全部已有 PTY。

---

## 5. 三大核心热能力详细设计

### 5.1 配置热重载（`reload::config`）（OQ-4、ID-7、ID-8）

1. **变更检测（OQ-4）**：跨平台内容 SHA-256 轮询（可配间隔默认 1s，带 200ms 稳定防抖，零 `notify` 依赖，免疫编辑器原子 rename 丢事件问题）+ 显式 `trigger_reload()` / `config.reload` RPC。
2. **两阶段 Validate → Apply 与原子拒绝（ID-7）**：
   - **Phase 1（Validate）**：完整解析主配置 + `services.d/*.toml`，校验权限、无重名、DAG 无环，并执行宿主 `ConfigValidator::validate(old, new)`。
     - 若本次修改包含任意不可热更字段（如 `install_mode`、`state_dir`、监听地址），**整批原子拒绝生效**，返回 `ReloadOutcome::RestartRequired { immutable_fields }`，禁止半生效漂移；
     - 若语法或语义校验失败，保留旧配置快照，记录审计并**缓存该失败的 `config_digest`**，在文件内容再次变化前不再重复报错刷屏。
   - **Phase 2（Apply）**：
     - 进程内订阅者：按顺序调用注册的 `ConfigReloadHook::on_reload(old, new)`，全部成功后原子发布到 `tokio::sync::watch::Sender<Arc<T>>`；任一钩子失败则逆序执行 `rollback(old)` 恢复；
     - 受管子服务：按各服务配置的 `ReloadStrategy` 分派（`DriverReload` / `SignalSighup` / `BlueGreen` / `Restart`），并对从 `services.d/` 删除的服务执行优雅排空停机。
3. **Sheepcote 自身热重载打通（ID-8）**：Phase 4 在 `crates/sheepcote-proto` 新增 `system.reload` OpenRPC 方法并重新生成 `schema/current/system.json`，让 `Cloud` 与 `Worker` 也能接收 Supervisor 的安全 `LocalPeerCred` 重载指令。

### 5.2 资源包更新与插件热替换（`reload::bundle` & `reload::plugin`）（OQ-4）

#### 5.2.1 不可变签名资源包轨道（`BundleTrack`）

1. **安全交付**：Ed25519 原字节验签 + `.tar.gz` 安全解压到 `tracks/<track_id>/versions/<ver>/`（Unix 目录权限设为只读 `0500`）。
2. **零重启原子切换与引用计数安全 GC**：
   ```rust
   pub struct ActiveBundle {
       pub track_id: TrackId,
       pub version: String,
       pub root_dir: PathBuf,
       pub digest: String,
       _pin: Arc<VersionPin>, // 在途读取未结束前禁止 GC 删除该版本目录
   }
   ```
   - `BundleManager` 内部使用 `std::sync::RwLock<Arc<ActiveBundle>>`（OQ-4，零新依赖，读锁仅克隆 `Arc` 指针，纳秒级开销）；
   - HTTP 静态服务或桌面端自定义协议按请求读取当前 `Arc<ActiveBundle>`，零重启瞬间切流；旧目录在全部 `_pin` 释放且过冷却期（默认 30s）后由 GC 清理。
3. **激活校验与自动回滚**：切换前执行 `UpdateHook::preflight`；切换后调用 `BundleActivationHook::on_activated(old, new)`（如校验 `index.html`、重编译宿主 WASM 模块、广播前端刷新事件），钩子失败立即原子回指 `old` 并恢复 `state.json`。

#### 5.2.2 插件热替换分级策略

| 插件形态 | 推荐度 | 热替换机制 | 失败回滚 |
| --- | --- | --- | --- |
| **进程外插件**（MCP Server、ACP Adapter、独立协议扩展） | **默认推荐** | 注册为 `Persistent` / `OnDemand` `ServiceSpec` + 独立 `ReleaseTrack`；无状态走 `BlueGreen`，有状态走 `StopThenStart` | 观察期失败自动回退 `previous` 版本子进程 |
| **WASM 插件**（宿主进程内沙箱） | **推荐** | 走 `BundleTrack`：由宿主在 `BundleActivationHook` 内预编译并原子替换新模块（库本身不内置 WASM 引擎，OQ-4） | 编译/冒烟失败直接拒绝切换并保留旧 `ActiveBundle` |
| **原生动态库**（`.so`/`.dylib`/`.dll`） | **不推荐** | 禁止在主进程内 `dlclose` 热卸载；若必须使用原生库，封装进独立插件子进程按「进程外插件」方式热替换 | 同进程外插件，隔离崩溃 |

### 5.3 后端蓝绿交接（`blue_green`）（OQ-5、ID-5、ID-6）

#### 5.3.1 适用边界

- **无状态 / 共享存储 / Web / BFF / 网关服务**（如 `ewe-web`）：使用 **`BlueGreen`** 零中断交接；
- **本地单写独占锁服务**（如持有 `redb` 写锁的 `sheepcote-cloud`、持有 `worker_sessions.redb` 与独占 `holder.sock` 的 `sheepcote-worker`）：使用 **`StopThenStart`**（排空 → 停旧 → 启新 → 观察 → 提交/回滚）。
- 同一次混合更新编排中，支持不同服务按各自策略执行。

#### 5.3.2 两种交接模式与精确边界

##### 1. `ProxyHandover` — 内置 L4 TCP/UDS 切流器（默认，全平台零差异）（OQ-5、ID-6）

```text
客户端 ──► [Supervisor L4 Switchboard: 固定对外地址]
                      │
          ┌───────────┴───────────┐
          ▼ (排空中 / 温备)       ▼ (新流量已切换)
      Blue Slot               Green Slot
```

- **后端槽位地址分配（消除端口抢占竞态，ID-6）**：
  - **Unix 默认**：为每个槽位分配私有 UDS `<runtime_dir>/<service>.blue.sock` 与 `.green.sock`（`0700` 隔离，彻底无端口竞态）；通过 `SUPERVISOR_BIND_ADDR` 传入子进程；
  - **Windows / 显式 TCP 模式**：向子进程传 `SUPERVISOR_BIND_ADDR=127.0.0.1:0`，子进程自行 bind 临时端口后，将真实 `listen_addr` 原子写入 `<runtime_dir>/<service>.<slot>.json`；Supervisor 验证锁与 OS 进程身份后读取 `listen_addr` 再探活与切流。
- **温备毫秒级回滚**：观察期（默认 60s）内默认保持 `Blue` 处于温备（`keep_blue_warm = true`）；若 `Green` 观察期探活失败或崩溃，Switchboard 原子翻回 `Blue`（<10ms 恢复）。
- **明确边界（OQ-5）**：`ProxyHandover` 保障**业务服务热更新与热重载零中断**；但执行 `supervisor.restart`（重启监管者自身）会重建 L4 转发任务，导致当前经过 Switchboard 的长连接断开。

##### 2. `FdHandover` — Unix 标准 `LISTEN_FDS` 继承 FD（Unix 可选，零代理开销）（OQ-5、ID-5）

- **协议选型（ID-5）**：**仅实现标准 systemd `LISTEN_FDS` 继承 FD 协议**（Supervisor 持有监听 socket，派生 `Blue`/`Green` 时在 `pre_exec` 清除 `FD_CLOEXEC` 并映射至 fd `3..3+N`，注入 `LISTEN_FDS=N` 与 `LISTEN_PID`），**不实现 `SCM_RIGHTS`**。与 Axum / Hyper / `listenfd` 生态开箱兼容，且在 `supervisor.restart` 原地 `exec` 时客户端直连 `Blue` 的已有长连接零中断。
- **冷崩溃降级边界（ID-5）**：若 Supervisor 发生非 `exec` 的异常冷崩溃并由 OS 重新拉起，原监听 FD 已丢失，此时接管的活跃服务无法继续传递旧 FD——状态标记 `fd_handover_degraded = true`，下一次业务更新自动安全降级为 `StopThenStart`（重新绑定监听端口并恢复 `FdHandover` 能力）。
- **Windows 行为**：Windows 不支持 `LISTEN_FDS`，配置校验阶段直接报错，或当配置显式开启 `fallback_to_proxy = true` 时降级为 `ProxyHandover`。

#### 5.3.3 蓝绿状态机与双槽锁

```text
Preparing ─► StartingGreen ─► VerifyingGreen ─► SwitchingTraffic ─► ObservingGreen ─► DrainingBlue ─► Committing ─► Completed
                                   │                                      │
                                   └─ 失败: 清理Green, Blue零影响          └─ 失败: 温备毫秒切回Blue -> RolledBack
```

- 每个蓝绿服务拥有独立双槽锁与运行记录：`<service>.blue.lock` / `.blue.json` 与 `<service>.green.lock` / `.green.json`，配合原子文件 `<service>.active_slot`；崩溃恢复时同时扫描双槽并按持久化的 `transactions/<track>.json` 继续观察提交或安全回滚。

---

## 6. `sheepcote` 与 `ewe` 集成方案

### 6.1 `sheepcote` 侧重构（零功能退化）

1. **新增 `crates/sheepcote-supervisor`**：迁入 `runtime_record`、`local_transport` OS 原语、`health`、多轨道 `update`、通用 `ServiceSpec`/`ServiceDriver` 引擎、`launcher`、`reload`、`blue_green`、`embedded`。
2. **`crates/sheepcote-core`**：依赖 `sheepcote-supervisor`（`default-features = false, features = ["ipc", "update"]`），`local_transport` 薄包装其 OS 传输层。
3. **`crates/sheepcote-runtime`**：原 `supervisor/` 精简为薄适配层（`CloudDriver`、`WorkerDriver`、`HolderDriver`、`SheepcoteUpdateHook`）；`holder/client.rs` 引入 `HolderEnsurer` trait。
4. **`src/launcher.rs`**：仅依赖 `sheepcote-supervisor`（`default-features = false, features = ["launcher"]`），精简为 ~40 行薄引导。

### 6.2 `ewe` 侧接入示例

```toml
sheepcote-supervisor = { path = "../sheepcote/crates/sheepcote-supervisor", default-features = false, features = ["embedded", "blue-green"] }
sheepcote-runtime    = { path = "../sheepcote/crates/sheepcote-runtime", default-features = false, features = ["worker", "holder"] }
```

- **Ewe Web（模式 A）**：`SupervisorDaemon` 统一托管 `ewe-web`（`HttpDriver` + `BlueGreen`）、`ewe-ui`（`BundleTrack` 前端热更）、`sheepcote-worker`、`sheepcote-cloud`（可选）与 `sheepcote-holder`（`OnDemand`）。
- **Ewe Desktop（模式 B / Auto）**：经薄 `ewe` Launcher 启动；`Auto` 探测到本机活跃 Supervisor 时走模式 A 客户端，否则在进程内运行 `EmbeddedSupervisor`（配置热重载 + `ewe-ui` 资源包热替换 + `NotifyOnly` 更新检查与手动更新 `boot_guard.json` 自回滚 + `EmbeddedHolderEnsurer` 驱动内嵌 `WorkerRuntime` 并跨重启保活 PTY）。

---

## 7. 分阶段实施路线与验收标准

| 阶段 | 核心交付 | 验收门槛 |
| --- | --- | --- |
| **Phase 1：独立 Crate 与基座抽离** | 创建 `crates/sheepcote-supervisor`（`launcher`含 `boot_guard.json`、`process`、`ipc`、`update`多轨道 + `ReleaseManifest` `flatten` 兼容）；`sheepcote-core` 与 `src/launcher.rs` 切换复用 | `sheepcote-supervisor` 零业务依赖、零新外部依赖独立编译；各单 feature check 通过；现有 83 单测 + 全部集成测试 100% 通过 |
| **Phase 2：通用 `ServiceSpec`/`Driver` 与模式 A 重构** | 实现 `ProcessDriver`、`HttpDriver`（极简 HTTP/1.1 + Token）、`LocalRpcDriver`、动态服务表、DAG 拓扑、`services.d/*.toml`（权限/重名/热删）及兼容 RPC；`sheepcote-runtime` 切换为适配层 | 现有 `tests/supervisor_lifecycle.rs` 全部通过；新增自定义 `HttpDriver` 注册、接管、依赖顺序启停、重名拒绝与热删停服集成测试 |
| **Phase 3：模式 B 嵌入式控制器与 `HolderEnsurer` 打通** | 实现 `EmbeddedSupervisor`（默认 `NotifyOnly` 检查、手动更新 `boot_guard.json` 流程、进程内 `OnDemandManager`）与 `HolderEnsurer` trait 接入 `HolderClient` | 集成测试验证：**无外部 Supervisor 守护进程**下，内嵌 `WorkerRuntime` + `EmbeddedSupervisor` 拉起独立 Holder 创建 PTY、重启后无损接管；模拟新版本启动崩溃触发 Launcher 自动回滚 `previous` |
| **Phase 4：配置热重载 & 资源包/插件热替换** | 实现 `ConfigReloader`（内容哈希轮询、不可热更字段原子拒绝、失败摘要防刷屏）、`BundleTrack`（Ed25519 `.tar.gz`、`RwLock<Arc<ActiveBundle>>`、引用计数安全 GC、钩子失败回滚）及 `sheepcote-proto` `system.reload` + schema 更新 | 集成测试验证：非法/混合不可热更配置整批拒绝且不刷屏；合法配置热重载生效；并发读取资源包期间热替换零 `ENOENT`；钩子失败自动回滚；`schema_guard` 全通过 |
| **Phase 5：后端蓝绿交接（`BlueGreen`）** | 实现 `ProxyHandover`（Unix 私有 UDS 槽位 / TCP `127.0.0.1:0` 运行记录回写 + 温备毫秒回滚）、Unix `FdHandover`（标准 `LISTEN_FDS` + 冷崩溃降级标记）及双槽锁崩溃恢复 | 集成测试验证：持续 HTTP 压测下 `ProxyHandover` 升级 **0 失败请求**；`Green` 观察期故障毫秒级切回 `Blue`；旧连接完整排空后释放 `Blue`；Unix `FdHandover` 继承 FD 零断连验证 |

---

## 8. 决议清单（已锁定）

| 编号 | 决议内容 |
| --- | --- |
| **OQ-1** | Crate 名定为 `crates/sheepcote-supervisor`；通用子进程环境变量统一用中性前缀 `SUPERVISOR_*`。 |
| **OQ-2** | 桌面端（模式 B）默认 `UpdateMode::NotifyOnly`，仅后台自动检查并提示用户手动确认更新。 |
| **OQ-3** | 模式 B 使用私有 `embedded runtime_dir`；`Auto` 探测到外部活跃端点则直连模式 A 不启内嵌 Worker；模式迁移需先停内嵌 Worker 再由外部接管同一 `Holder`。 |
| **OQ-4** | 零 `Cargo.lock` 之外的新增第三方依赖：统一 `.tar.gz`、`std::sync::RwLock<Arc<ActiveBundle>>`、内容哈希轮询、WASM 运行时由宿主通过钩子接入。 |
| **OQ-5** | `ProxyHandover` 保障业务更新/重载零中断，`supervisor.restart` 会重建转发连接；Unix 需连监管者重启也零断连时选用 `FdHandover`。 |
| **ID-1** | `services.d/*.toml` 与主配置重名报错拒绝；DAG 环/悬空引用拒绝；删除配置文件重载时自动排空停服。 |
| **ID-2** | 控制面 RPC 保持平滑兼容：`service.*` 放宽为通用 `String`，新增 `service.reload`/`service.ensure`（保留 `holder.ensure` 别名）/`config.reload`/`bundle.*`，`update.*` 增加可选 `track_id`。 |
| **ID-3** | 多轨道 `ReleaseManifest` 用 `#[serde(flatten)] extra` 透传宿主字段，100% 向前兼容既有 Sheepcote manifest。 |
| **ID-4** | `HttpDriver` 使用 `Bearer <SUPERVISOR_CONTROL_TOKEN>` + 固定 `/_supervisor/*` 端点 + 极简内置 HTTP/1.1 客户端（不引入 `hyper`）。 |
| **ID-5** | Unix `FdHandover` 仅实现标准 `LISTEN_FDS` 继承 FD（不做 `SCM_RIGHTS`）；冷崩溃丢失 FD 时降级 `StopThenStart` 并标记 `fd_handover_degraded`。 |
| **ID-6** | `ProxyHandover` 槽位地址：Unix 默认私有 UDS `.blue.sock`/`.green.sock`；TCP 场景子进程自 bind `127.0.0.1:0` 后回写 `<service>.<slot>.json` 的 `listen_addr`。 |
| **ID-7** | `ConfigReloader` 遇不可热更字段整批原子拒绝并返回 `restart_required: true`，缓存失败摘要防刷屏。 |
| **ID-8** | Phase 4 同步在 `crates/sheepcote-proto` 新增 `system.reload` 并更新 `schema/current/system.json`。 |
| **ID-9** | 手动触发桌面更新重启时写入 `boot_guard.json`，Launcher 在新版本启动即崩溃超次数时自动回退 `previous`（常规启动零写入、无 tokio）。 |
