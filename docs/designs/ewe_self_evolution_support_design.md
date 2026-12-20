# Sheepcote 支持 ewe 自进化（P0–P3）上游改动设计方案

**状态：已实施（改动 1–4 均已落地并通过 `cargo test --workspace`）**
**代码基线**：`sheepcote@e8af789`（对接 `ewe@8daa972`）
**关联文档**：
- `../ewe/docs/designs/self_evolution_design.md`
- `../ewe/docs/designs/mod_self_evolution_design.md`
- `cloud_worker_ewe_architecture_design.md`
- `agent_harness_acp_design.md`

---

## 1. 背景与范围

`ewe` 端已完成 P1 DevTools 主干（M1–M6 + 无头 CDP + 按需 `_dev-preview` + `ewe dev mcp`）、`@ewe` 只读协调者、项目信任闸门以及 P2/P3 基础原语。推进 P0–P3 全链路闭环时，有 **4 项最小改动** 需要在上游 `sheepcote` 补齐（其中前 2 项直接解锁 P0 精确对账与 P1 Agent MCP 自动注入，后 2 项补齐只读纵深防御与生命周期语义一致性）。

**已核实无需上游改动的能力**：
- `store.put`（`crates/sheepcote-proto/src/methods/store.rs:70`）已具备 `expected_version: Option<u64>` CAS 条件写，未来 P3 跨端任务租约上云可直接复用；
- `agent.turn_attach` 已支持 `after_seq` 断点续传与单订阅者接管；
- `ServiceState` 已具备 `Draining / Stopping / Backoff / Failed / Stopped`。

**设计原则**：
- 所有协议扩展保持向后兼容（新增字段均使用 `#[serde(default, skip_serializing_if = ...)]`）；
- 不降低现有安全边界（R6 MCP 白名单与 `validate_exec`、`strip_env_prefixes`、本机/Cloud 权限隔离均保持强制执行）；
- 不把 `ewe` 特有业务概念（Mod、布局、草稿）耦合进 `sheepcote`。

---

## 2. 改动 1（P0 · 高优先级）：离线/淘汰 Turn 的权威终态与重启中断标记

### 2.1 问题现状
1. `AgentSessionRecord`（`crates/sheepcote-proto/src/methods/agent.rs:395`）仅有 `active_turn_id`、`active_turn_state` 与 `last_turn_id`，**未持久化 `last_turn_state`、`last_turn_seq` 与中断标记**。
2. `LocalSessionStore::open_with_lock_policy`（`crates/sheepcote-runtime/src/local_sessions.rs:64-68`）在 Worker 重启恢复 `worker_sessions.redb` 时，直接把残留的 `active_turn_id` / `active_turn_state` 清为 `None`。
3. `HarnessManager::turn_attach`（`crates/sheepcote-runtime/src/harness/manager.rs:1039`）在 Turn 因全局内存预算被淘汰或 Worker 重启后仅返回 `NotFound`。

结果：`ewe` 断线重连后，无法区分「Turn 在离线期间已正常完成，只是内存环形缓冲被淘汰」与「Worker 崩溃重启导致 Turn 异常中断、副作用结果未知」。

### 2.2 协议改动（`crates/sheepcote-proto/src/methods/agent.rs`）

1. 扩展 `AgentSessionRecord`（均向后兼容）：
   ```rust
   #[serde(default, skip_serializing_if = "Option::is_none")]
   pub last_turn_state: Option<AgentTurnState>,
   #[serde(default, skip_serializing_if = "Option::is_none")]
   pub last_turn_seq: Option<u64>,
   #[serde(default)]
   pub last_turn_interrupted: bool,
   ```
2. 新增只读查询方法 `agent.turn_get`（同时补充至 `openrpc.rs` 与 `security.rs`）：
   ```rust
   #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
   pub struct AgentTurnGetParams {
       pub session_id: String,
       pub turn_id: String,
   }

   #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
   pub struct AgentTurnGetResult {
       pub session_id: String,
       pub turn_id: String,
       pub state: AgentTurnState,
       pub last_seq: u64,
       /// 当前环形缓冲中保留的最早 seq；`None` 表示缓冲已被淘汰或进程已重启。
       #[serde(default, skip_serializing_if = "Option::is_none")]
       pub earliest_buffered_seq: Option<u64>,
       /// 为 true 表示内存事件流已不可回放。
       pub evicted: bool,
       /// 为 true 表示该 Turn 未正常进入终态（如 Worker 异常重启打断），调用方须按结果未知处理。
       pub interrupted: bool,
       pub has_pending_permission: bool,
   }
   ```

### 2.3 运行时改动（`crates/sheepcote-runtime`）

1. **`src/local_sessions.rs`**：
   - 启动加载 `worker_sessions.redb` 时，若记录存在未结束的 `active_turn_id = Some(tid)`：
     - 清空 `active_turn_id = None`、`active_turn_state = None`；
     - **转记**：`last_turn_id = Some(tid)`、`last_turn_state = Some(AgentTurnState::Failed)`、`last_turn_interrupted = true`，并写回 `redb`。
2. **`src/harness/manager.rs` & `src/harness/event_log.rs`**：
   - Turn 正常进入终态（`Completed` / `Failed` / `Cancelled`）时，将 `last_turn_id`、`last_turn_state`、`last_turn_seq`、`last_turn_interrupted = false` 同步更新到 `LocalSessionStore`（Cloud 模式同步上报给会话存储）。
   - `EventLog` 提供只读元数据方法 `bounds() -> (u64 /* last_seq */, Option<u64> /* earliest_seq */)`。
   - 新增 `HarnessManager::turn_get(&self, session_id, turn_id)`：
     - 优先查内存 `self.inner.turns`：返回实时 `state`、`last_seq`、`earliest_buffered_seq`、`evicted = earliest.is_none()`、`interrupted = false`、`has_pending_permission`；
     - 内存未命中时回退查 `LocalSessionStore`：若 `rec.last_turn_id.as_deref() == Some(turn_id)`，返回持久化的 `last_turn_state`、`last_turn_seq.unwrap_or(0)`、`earliest_buffered_seq = None`、`evicted = true`、`interrupted = rec.last_turn_interrupted`、`has_pending_permission = false`；否则返回 `ErrorKind::NotFound`。
3. **`src/services/router.rs` & `src/security.rs`**：
   - Local Worker 路由与 Cloud Router 均注册 `agent.turn_get`（复用与 `agent.session_get` 一致的会话归属与 `member`/本机鉴权校验）；Cloud 侧通过 `agent._worker_turn_get` 转发至目标 Worker 并兜底读取 Cloud 持久化记录。

### 2.4 验收标准
- 单测 + 集成测试覆盖 4 种情形：
  1. Turn 运行中：`agent.turn_get` 返回 `Running`、`evicted = false`、准确 `earliest_buffered_seq` 与 `has_pending_permission`；
  2. Turn 正常完成且缓冲已淘汰：`turn_attach` 返回 `NotFound`，`agent.turn_get` 返回 `Completed`、`evicted = true`、`interrupted = false`；
  3. Worker 在 Turn 运行中崩溃重启：重开 `LocalSessionStore` 后，`agent.session_list` 与 `agent.turn_get` 均返回 `last_turn_interrupted = true`、`evicted = true`；
  4. 跨用户/非归属会话调用 `agent.turn_get` 返回 `Forbidden` / `NotFound`。

---

## 3. 改动 2（P1 · 高优先级）：允许受信任会话动态传入受限 `mcp_servers`

### 3.1 问题现状
`HarnessManager::resolve_turn_context`（`crates/sheepcote-runtime/src/harness/manager.rs:552-595`）已具备完整的 R6 防御逻辑（强制 `profile.mcp_refs` 白名单 + `Stdio` 走 `sb.validate_exec(&argv)` + `sb.is_env_stripped` 过滤环境变量）。但公开协议 `AgentSessionOpenParams`（`crates/sheepcote-proto/src/methods/agent.rs:410`）未暴露 `mcp_servers`，导致本机 `ewe` 无法在用户授权单个开发会话后自动挂载 `ewe dev mcp`（携带一次性私密句柄 `EWE_DEV_AGENT_HANDLE`）。

### 3.2 协议改动（`crates/sheepcote-proto/src/methods/agent.rs`）

在 `AgentSessionOpenParams` 增加可选字段：
```rust
/// 仅限本机受信任调用方（或已授权 Cloud 控制面）为该会话绑定的额外 MCP Server。
/// Worker 侧严格执行 R6 校验（名称白名单 + validate_exec + env 过滤）。
#[serde(default, skip_serializing_if = "Vec::is_empty")]
pub mcp_servers: Vec<McpServerSpec>,
```

> 说明：不把 `mcp_servers` 持久化到 `AgentSessionRecord`（避免把含会话句柄路径或临时配置的 MCP 定义跨重启泄露到磁盘，也避免 `agent.session_list` 暴露敏感 env）；仅驻留于当前 Worker 内存会话表，会话关闭或 Worker 重启自动销毁。

### 3.3 运行时与安全边界改动（`crates/sheepcote-runtime`）

1. **会话级内存存储（`src/services/router.rs` & `src/harness/manager.rs`）**：
   - 在 Worker 侧维护 `session_mcp_servers: HashMap<String, Vec<McpServerSpec>>`，在 `agent.session_open` 校验通过后写入，在 `agent.session_close` 时清除；
   - `agent.turn_start` / `agent.turn_steer` 解析 `ResolvedTurnContext` 时，将本会话的 `session_mcp_servers` 与现有 `cloud_mcp_servers` 合并传入 `resolve_turn_context`（同 `name` 冲突时拒绝或以显式规则处理，禁止覆盖静态 `profile.mcp_servers`）。
2. **R6 纵深防御校验（绝不放宽沙箱）**：
   - **调用来源限制**：`agent.session_open` 携带非空 `mcp_servers` 时，仅允许本机 `LocalIpc` 客户端或显式拥有 Cloud MCP 注入策略的调用方，拒绝普通远端成员随意注入任意 `Stdio` 命令；
   - **名称白名单**：沿用 `profile.mcp_refs` 校验（或在 `AgentProfileConfig` 中允许配置 `allowed_session_mcp_names`，默认空集；`ewe` 生成的嵌入式默认 `worker.toml` 显式放行 `ewe-devtools`）；
   - **命令与环境校验**：`Stdio` 类型强制通过 `sb.validate_exec(&argv)`（要求 `command` 在 `allowed_exec_prefixes` 内）与 `sb.is_env_stripped` 过滤，且禁止将 MCP `env` 中的值写入日志（已复用 `acp/pool.rs::collect_mcp_secrets` 脱敏）。
3. **ACP 进程池键隔离**：
   - `crates/sheepcote-runtime/src/harness/acp/pool.rs:26` 已将 `mcp_servers` 纳入进程池 key 计算，确保不同 `EWE_DEV_AGENT_HANDLE` 的开发会话不会串用同一个 ACP 子进程。

### 3.4 验收标准
- 本机 `LocalIpc` 调用 `agent.session_open` 传入白名单内的 `McpServerSpec::Stdio`，随后 `turn_start` 成功将 MCP 传给 ACP 会话且不同会话进程隔离；
- 传入未在 `mcp_refs` 中的名称、不在 `allowed_exec_prefixes` 中的可执行文件、或被 strip 的环境变量，均被 Worker 硬拒绝并返回 `Forbidden`；
- 远端普通 `member` 传入 `mcp_servers` 被拒绝；
- `agent.session_close` 后清理对应会话 MCP 绑定。

---

## 4. 改动 3（P1 `@ewe` 安全加固 · 中优先级）：`AgentAccessLevel::ReadOnly` 的 Worker 侧审批硬拦截

### 4.1 问题现状
- 当前 `presets.rs:352` 仅在启动 ACP CLI 时附加各 preset 的 `access_args.read_only` 参数，不同后端实现并不完全一致；
- 当 `ewe` 客户端断连或会话处于 `ApprovalMode::Policy` 时，若底层 ACP 仍发起 `write / edit / delete / execute` 类权限请求，Worker 自身未做强制拒绝，存在只读协调者（如 `@ewe`）在客户端离线窗口越权写入的风险。

### 4.2 协议与运行时改动

1. **`crates/sheepcote-proto/src/methods/agent.rs`**：
   - 在 `AgentHarnessCapabilities`（或 `AgentProfileInfo`）增加只读能力声明：
     ```rust
     #[serde(default)]
     pub read_only_cli_enforced: bool,
     ```
     由 `presets.rs` 根据 `!profile.access_args.read_only.is_empty()` 填充，便于前端明确区分“底层 CLI + Worker 双层只读”与“仅 Worker 审批层拦截”。
2. **`crates/sheepcote-runtime/src/harness/manager.rs` & `permission.rs`**：
   - 在处理 ACP 上报的 `PermissionRequested` 时，若当前 Turn 的 `effective_access == AgentAccessLevel::ReadOnly`：
     - 判定该权限请求的 `kind` / 工具类型是否属于**非只读操作**（默认白名单仅放行明确只读类如 `read` / `search` / `list` / `fetch_readonly`，凡 `edit` / `write` / `delete` / `execute` / `terminal` / `other` 一律视为写/副作用操作）；
     - Worker **直接向 ACP 回复拒绝**，不进入 `pending_permissions`、不等待客户端、不受 `ApprovalMode::Policy` 放行；
     - 同时向 Turn 事件流写入一条 `Warning` 事件（`read_only access policy auto-denied permission request: <title>`），供前端审计展示。

### 4.3 验收标准
- `effective_access == ReadOnly` 且 `ApprovalMode::Policy`（及无客户端 attach）场景下，ACP 发起 `edit` / `execute` 权限请求被 Worker 立即拒绝，事件流产生明确拒绝记录；
- `ReadOnly` 下显式只读工具请求不受误伤；`Workspace` / `Full` 模式行为不变。

---

## 5. 改动 4（P0 / P3 体验一致性 · 中优先级）：排空广播与 `EmbeddedSupervisor` 停机意图持久化

### 5.1 问题现状
1. Worker 收到 `system.drain` 进入计划升级/维护排空时，已连接的业务客户端不会收到主动排空事件，断线后客户端只能靠猜或再查 Supervisor 来区分“计划升级”与“异常崩溃”。
2. Mode A Supervisor 已维护 `desired_running`，但 Mode B `EmbeddedSupervisor`（`crates/sheepcote-supervisor/src/embedded.rs:321`）尚未持久化用户显式停机意图，导致 `ewe` 不得不自行维护 `worker_intent.json`。

### 5.2 具体改动

1. **Worker 排空事件与关闭原因码（`crates/sheepcote-proto` & `crates/sheepcote-runtime`）**：
   - `system.drain` 参数（`crates/sheepcote-proto/src/methods/system.rs:252`）增加可选 `reason: Option<String>`（如 `"upgrade"` / `"shutdown"`）；
   - Worker 进入 draining 时，经本地事件环向业务订阅者发布一条 `SystemDraining { reason, draining: true }`（若触发 `system.resume_accepting` 则发布 `draining: false`）；
   - 排空完成关闭业务连接时，在 `ClosePayload.reason` 中写入稳定原因码（`draining_for_upgrade` / `user_stopped`）。
2. **`EmbeddedSupervisor` 持久化 `desired_running`（`crates/sheepcote-supervisor/src/embedded.rs`）**：
   - 在 `<runtime_dir>/<service_id>.intent.json`（或复用现有服务状态元数据文件，原子替换）记录 `desired_running: bool`（缺省为 `true`）；
   - 新增方法 `stop_service(&self, service_id: &str, timeout: Duration)`：先写入 `desired_running = false`，再优雅停止进程；
   - `ensure_on_demand(&self, service_id: &str)` 在 `desired_running == false` 时不自动拉起，返回明确的 `UserStopped` 状态/错误；
   - 新增 `start_service(&self, service_id: &str)` / `restart_service(&self, service_id: &str, timeout: Duration)`（或 `ensure_on_demand_with_options(..., force_start: true)`）：清除停机意图（设回 `desired_running = true`）并拉起新版进程。

### 5.3 验收标准
- `system.drain { reason: "upgrade" }` 后，已连接客户端立即收到 `SystemDraining` 事件，排空断开时收到 `draining_for_upgrade`；
- `EmbeddedSupervisor::stop_service` 后重建新的 `EmbeddedSupervisor` 实例再调 `ensure_on_demand`，不会重新拉起 Worker；调用 `start_service` / `restart_service` 后恢复拉起。

---

## 6. 实施顺序与与 `ewe` 并行协作约定

建议按以下顺序提交（每批独立可测，向后兼容）：

1. **PR 1（解锁 `ewe` P0）**：改动 1（`AgentSessionRecord` 扩展 + `agent.turn_get` + `local_sessions.rs` 中断标记）+ 改动 4 中的排空事件。
2. **PR 2（解锁 `ewe` P1）**：改动 2（`AgentSessionOpenParams.mcp_servers` + R6 校验）+ 改动 3（`ReadOnly` Worker 侧硬拦截 + `read_only_cli_enforced`）。
3. **PR 3（清理双端重复状态）**：改动 4 中的 `EmbeddedSupervisor` 停机意图持久化（完成后 `ewe` 删除自建 `worker_intent.json`）。

**并行开工接口契约**：
- `ewe` 侧可立即按本文 §2.2、§3.2、§4.2、§5.2 定义的 JSON 字段名与方法名编写对接与降级逻辑（旧 Worker 返回 `MethodNotFound` 或缺失字段时平滑降级）；
- `sheepcote` 侧合并并更新 `ewe/Cargo.lock` 后，两端直接联调回归：
  ```bash
  # sheepcote 侧
  cargo test -p sheepcote-proto -p sheepcote-runtime -p sheepcote-supervisor

  # ewe 侧真实进程联调
  cargo build --manifest-path ../sheepcote/Cargo.toml --locked -p sheepcote --bins
  SHEEPCOTE_TEST_BIN_DIR="$PWD/../sheepcote/target/debug" \
    cargo test --locked -p ewe --test worker_lifecycle -- --include-ignored
  ```
