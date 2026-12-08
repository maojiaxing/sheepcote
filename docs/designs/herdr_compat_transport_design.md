# Sheepcote `herdr-core` 兼容传输层设计文档

**目标仓库**：`maojiaxing/sheepcote`  
**新增模块**：`crates/sheepcote-transport/src/herdr/`  
**上游协议基线**：[`herdrdev/herdr-core` OpenRPC Schema](https://github.com/herdrdev/herdr-core/tree/master/schema)  
**设计方案**：方案 A（宿主机 `sshd` + 本地兼容 Socket + `hc connect` stdio 桥接 + 复用 `HubRuntime`）  
**状态**：Draft (v4 — 源码核查与上游 Schema 校准：连接级协议翻译态、`EventBus` 前缀过滤下沉、复用原生 `store` CAS / `VtTerminal` / `TerminalStaging`)

## 1. 背景与设计目标

`sheepcote` 在协议设计与运行时架构上与 `herdr-core`（Generation 1）高度同构，已原生具备 9 字节多路复用帧格式、基于 `Credit` 的流控机制、带 `OSC 7501` 与首屏快照的终端托管（`terminal.*`）、事件总线（`events.*`）、带原子 `expected_version` CAS 的 KV 存储（`store.*`）、终端 Staging 上传目标（`FilesystemUploadTarget::TerminalStaging`）以及多机中继能力。

本设计旨在 `crates/sheepcote-transport` 中新增独立的 `herdr-core` 兼容传输端点，以真实 upstream `hc` CLI 与桌面/移动端 `herdr-app`（严格对齐 [`herdrdev/herdr-core/schema`](https://github.com/herdrdev/herdr-core/tree/master/schema)）为联调基线，使其能够通过本地 Socket 或远程 `ssh <host> hc connect` 直接接入 `sheepcote hub`。

### 1.1 核心目标与分层约束

- **严格零改动既有传输栈**：不修改 `crates/sheepcote-transport/src/http/` 与 `crates/sheepcote-transport/src/ssh/` 下的任何文件，确保原有 HTTP/WS/SSE 与内嵌 `russh` 子系统（`sheepcote-connect`、`sheepcote-tunnel`、`sheepcote-enroll`）行为完全不受影响。
- **`transport` 层无业务持久态，允许连接级协议翻译态**：`crates/sheepcote-transport/src/herdr/` 不维护任何业务存储、文档数据或全局事件总线；但为满足 JSON-RPC 2.0 响应改写（响应不含 `method`）、`events.subscribe`（Hub `Ch >= 1` 事件流 → `herdr-core` Ch 0 Notification 桥接）及 `terminal.put_*` 上传分片桥接，允许在单连接生命周期内维护轻量**连接级协议翻译状态**（`in-flight RpcId -> RequestKind`、内部事件通道集、上传会话上下文）。
- **最大化复用既有 `runtime` / `storage` 能力，仅做最小增量补齐**：
  - `crates/sheepcote-storage/src/actor.rs` 已原生实现 `store` 原子 `expected_version` CAS，仅需在 `Conflict` 错误中补齐结构化 `details.current_version`；
  - `crates/sheepcote-runtime/src/services/store.rs` 已原生发布 `StoreUpdated` / `StoreDeleted` 事件，仅需在 `EventBus`（`events.rs`）中增量支持按 `(namespace, key_prefixes)` 过滤 `store` 变更事件，供 HTTP/SSE、SSH、LocalIpc 与 Herdr 全栈复用；
  - 直接复用 `crates/sheepcote-proto/src/frame.rs`（9B 帧编解码）、`crates/sheepcote-core/src/local_ipc/`（`PrefixedStream`、`LocalIpcListener::bind_path`、`LocalIpcStream::connect_path`）与 `FilesystemUploadTarget::TerminalStaging`。
- **部署定位与远程 SSH 接入**：`[herdr]` 仅挂载于 `sheepcote hub`（推荐以 `Standalone` / `--with-local-worker` 运行，不带 `machine` 走 `"local"`，带 `machine/target` 或 `on` 参数走多机中继）；远程接入通过宿主机 `sshd` 承接 `ssh <host> hc connect`，经无状态 stdio 桥接转发至本地兼容 Socket，不暴露新的 TCP/SSH 监听端口。

### 1.2 非目标（Non-Goals）

- 不在 `sheepcote` 内嵌 `russh` 的同一监听端口上扩展 `exec_request`。
- 不在 `sheepcote core`（纯 Worker 进程，无 `HubRuntime` / `store`）上挂载 `[herdr]` 端点。
- 不实现旧版 Herdr TUI（Herdr 1，协议 17–22）的 workspace/tab/pane 渲染模型。
- 不绕过 `WorkerLocalSandbox` 本地能力上限；超出当前引擎范围的扩展特性（如 `template.*` 模板引擎、父子终端树自动回报）见第 7 节兼容性矩阵。

## 2. 整体架构与分层职责

### 2.1 系统拓扑与数据流

```mermaid
flowchart LR
    LocalClient["本地客户端 (hc / herdr-app)"] --> HerdrSock["herdr 本地 Socket / Named Pipe"]
    RemoteClient["远程客户端 (ssh host hc connect)"] --> HostSSHD["宿主机 sshd"]
    HostSSHD --> Wrapper["hc wrapper (sheepcote herdr-connect)"]
    Wrapper --> Bridge["herdr/bridge.rs (stdio 双向透传)"]
    Bridge --> HerdrSock

    HerdrSock --> Server["herdr/server.rs (复用 LocalIpcListener::bind_path)"]
    Server --> Handshake["herdr/handshake.rs (Plain NDJSON + PrefixedStream)"]
    Handshake -->|"单次 Plain RPC"| AdapterPlain["herdr/adapter.rs (请求/响应协议转换)"]
    Handshake -->|"hello framed=true 升级"| AdapterFramed["herdr/adapter.rs (HerdrFramedTransport)"]

    AdapterPlain --> Dispatcher["Arc&lt;HubRuntime&gt; (RpcDispatcher)"]
    AdapterFramed -->|"Ch 0 转换 + ping 代答 + 事件 Ch>=1→Ch0 桥接 + 读切片"| Acceptor["Arc&lt;HubRuntime&gt; (SessionAcceptor)"]
    Dispatcher --> RuntimeCore["HubRuntime (store 原生 CAS + EventBus 前缀过滤 + HubRelay)"]
    Acceptor --> RuntimeCore
```

### 2.2 模块职责与复用边界

| 层级 / 组件 | 代码位置 | 策略 | 职责边界 |
| :--- | :--- | :--- | :--- |
| **9 字节帧头与流控** | `crates/sheepcote-proto/src/frame.rs` | **直接复用** | `[channel: u32 LE][kind: u8][len: u32 LE][payload]`，`FrameKind` `0..=6`、`Resize`/`Focus`/`Facts`/`Close` 编码与 `herdr-core` 逐字节对齐，`INITIAL_CHANNEL_CREDIT = 256 KiB`。 |
| **本地 Socket 与无损升级原语** | `crates/sheepcote-core/src/local_ipc/` | **直接复用** | 直接复用 `PrefixedStream<S>`、`LocalIpcListener::bind_path`（含 stale socket 探测与 `0700`/`0600` 权限）及 `LocalIpcStream::connect_path`。 |
| **Herdr 兼容传输与协议适配** | `crates/sheepcote-transport/src/herdr/` | **新增模块** | 监听循环、Plain → Framed 握手升级、读路径超长帧切片、连接级 `id -> RequestKind` 响应改写、`system.ping` 本地代答、内部 `events` 通道 `Ch >= 1 → Ch 0` Notification 转换与 `Credit` 补发、Phase 2 `terminal.put_*` 上传桥接。 |
| **SSH 远程入口** | 宿主机 `sshd` + `herdr/bridge.rs` | **新增桥接** | 复用宿主机系统 `sshd` 与用户 SSH 认证，通过 `sheepcote herdr-connect` 透传 stdin/stdout 到本地兼容 Socket。 |
| **`store` CAS 冲突详情** | `crates/sheepcote-storage/src/actor.rs` | **微小增量** | 保留既有原子 `expected_version` CAS，仅在 `Conflict` 错误上附加 `.with_details(json!({ "current_version": effective }))`。 |
| **`EventBus` 存储前缀过滤** | `crates/sheepcote-proto/src/methods/events.rs`<br>`crates/sheepcote-runtime/src/services/events.rs` | **微小增量** | 为 `EventsSubscribeParams` 增加可选 `store_filter`（`namespace` + `key_prefixes`），在 `EventBus` 内原生过滤 `StoreUpdated`/`StoreDeleted` 事件。 |
| **终端、VT、Staging 与多机中继** | `crates/sheepcote-runtime/src/{vt.rs,hub_relay.rs,services/}` | **直接复用** | 复用 `terminal.*`（含 `OSC 7501`、首屏 ANSI 快照、`>4 MiB` 重绘、Holder 领养）、`filesystem.*`（含 `TerminalStaging`）、`machine.*` 与逐跳 `Credit` 多机中继。 |
| **原有 HTTP / SSH 栈** | `crates/sheepcote-transport/src/http/`、`ssh/` | **完全不动** | 与 `herdr` 模块物理隔离，互不干扰。 |

## 3. 协议对齐与分层设计

### 3.1 9 字节帧格式与长度边界对齐

经对照 [`herdrdev/herdr-core`](https://github.com/herdrdev/herdr-core/tree/master/schema) 核实，`crates/sheepcote-proto/src/frame.rs` 的 9 字节帧头与控制帧 payload 编码与 `herdr-core` Generation 1 **逐字节一致**：

| 字段 / 帧类型 | 线缆编码 | 语义与对齐说明 |
| :--- | :--- | :--- |
| 帧头 | `[channel: u32 LE][kind: u8][len: u32 LE]` | 9 字节小端序，完全一致；`channel == 0` 为控制面，`>= 1` 为数据流 |
| `Data` (`0`) | 任意字节（Ch 0 为单条 JSON-RPC） | 完全一致 |
| `Credit` (`1`) | `u32 LE`（4 字节） | 接收方已消费字节数回充，初始额度 `256 KiB` |
| `Close` (`2`) | 空或 JSON `ClosePayload` | 通道关闭通知与关闭原因 |
| `Resize` (`3`) | `cols: u16 LE`, `rows: u16 LE`（4 字节） | 终端窗口尺寸变更 |
| `Focus` (`4`) | `0u8` (Lost) / `1u8` (Gained)（1 字节） | 焦点状态变更 |
| `Facts` (`5`) | JSON `FactsPayload` | 显示属性（`cols`/`rows`/`color_depth`/`readonly`） |
| `AutomaticInput` (`6`) | 终端自动应答字节 | 不重置人工输入静默窗口 |
| `Stderr` (`7`) | `sheepcote` 扩展帧 | 不向 `herdr-core` 客户端协商 `ExecStderrFrame`，确保不下发 `kind = 7` |

**超长帧切片策略**：
`herdr-core` 协议允许单帧最大 `16 MiB`，而 `sheepcote-proto` 的解码限制为 `MAX_CH0_FRAME_LEN = 2 MiB`、`MAX_STREAM_FRAME_LEN = 64 KiB`（默认出站分片 `16 KiB`）：
- `herdr/codec.rs` 复用 `FrameCodec::with_limits(16 * 1024 * 1024, 16 * 1024 * 1024, DECODE_RESERVE_CAP)` 对客户端入站帧解码；
- `HerdrFrameReader` 在读入方向对 `channel >= 1` 且 `kind` 为 `Data` / `AutomaticInput`、长度超过 `MAX_STREAM_FRAME_LEN`（`64 KiB`）的帧自动切分为多个连续帧后再交给 `HubRuntime`；
- 切片仅拆分 payload，保持 `channel`、`kind` 与总字节数不变，不破坏基于字节数的 `Credit` 流控计数。

### 3.2 Plain → Framed 握手升级时序

```mermaid
sequenceDiagram
    participant C as "herdr-core 客户端"
    participant H as "herdr/handshake.rs"
    participant A as "herdr/adapter.rs"
    participant R as "HubRuntime"

    C->>H: "NDJSON: terminal.list (Plain)"
    H->>A: "请求参数转换 (machine/target, 字段映射)"
    A->>R: "RpcDispatcher::dispatch(terminal.list)"
    R-->>A: "RpcResponse"
    A-->>H: "响应与 data.kind 归一化"
    H-->>C: "返回 NDJSON 响应"

    C->>H: "NDJSON: hello { framed: true }"
    H->>A: "映射调用 system.hello 并构造 herdr-core 兼容响应"
    A-->>H: "JSON-RPC result"
    H-->>C: "写回 hello 响应并 flush"
    Note over H,A: "复用 sheepcote_core::local_ipc::PrefixedStream 保留残留字节"
    H->>R: "SessionAcceptor::accept_session(herdr_principal, HerdrFramedTransport)"
    Note over C,R: "进入 9 字节 Framed 全双工模式 (Ch 0 控制面 + Ch>=1 数据流)"
```

握手升级直接复用 `sheepcote_core::local_ipc::PrefixedStream`（参考 `crates/sheepcote-transport/src/lib.rs` 中 `handle_local_ipc_connection` 的成熟模式），确保客户端在发送 `hello\n` 后立刻流水线写入首个 9 字节帧时不丢失字节。

### 3.3 Ch 0 心跳保活（`system.ping` 本地代答机制）

`crates/sheepcote-runtime/src/session.rs` 中的 `spawn_framed_session` 会每 **15 秒**在 `Ch 0` 主动发送一次 `system.ping` 请求，并在 **45 秒**未收到任意入站帧时驱逐会话。标准 `herdr-core` 客户端不识别 `system.ping`，直接透传会导致连接在 45 秒后被误踢。

**解决方案**：在 `HerdrFramedTransport` 内部维护一条轻量内存回注通道 `(synthetic_rx_tx, synthetic_rx_rx)`（同时复用于 `system.ping` 代答、事件通道 `Credit` 回充及 Phase 2 上传合成帧）：
1. **写方向（`HubRuntime` → 客户端）**：当 `HerdrFrameWriter::write_frame` 收到 `channel == 0 && kind == FrameKind::Data` 且解析为服务端主动发出的 `system.ping` Request 时，**拦截不发往客户端**，直接构造匹配 `id` 的 `{"jsonrpc":"2.0","id":<id>,"result":{"ts_ms":<now_ms>}}` 帧，通过 `synthetic_rx_tx` 投递回读方向。
2. **读方向（客户端 → `HubRuntime`）**：`HerdrFrameReader::next_frame` 使用 `tokio::select!` 同时监听 `synthetic_rx_rx` 与底层 socket 读流，将本地代答帧返回给 `HubRuntime`，自然刷新 `last_rx_instant` 并完成 `pending_rpcs` 匹配。
3. 真实的连接存活性由底层 Unix Socket EOF / 宿主机 `sshd` 的 `ClientAliveInterval` 保障：一旦客户端或 SSH 断开，底层流立即返回 EOF，`HerdrFrameReader` 结束会话并触发 `HubRuntime` RAII 清理。

### 3.4 JSON-RPC 方法与命名空间映射表（对齐上游 OpenRPC Schema）

所有映射均以 [`herdrdev/herdr-core/schema`](https://github.com/herdrdev/herdr-core/tree/master/schema) 为精确契约真值源，并在 `HerdrFramedTransport` 中通过连接级 `pending_rpcs: HashMap<RpcId, RequestKind>` 完成响应侧反向改写：

| `herdr-core` 方法 | `sheepcote-runtime` 目标方法 | 协议适配要点 | 阶段 |
| :--- | :--- | :--- | :--- |
| `hello` | `system.hello` | Plain 阶段由 `handshake.rs` 驱动升级；Framed 阶段映射至 `system.hello` 并裁剪/对齐返回字段（不协商 `ExecStderrFrame`） | Phase 1 |
| `server.status` | `server.status`（已路由至 `system.status`） | 直接透传（`router.rs` 已内置别名），按需补齐兼容字段 | Phase 1 |
| `terminal.*`（含 `terminal.attach`） | `terminal.*` | 拆解 `machine/target` 复合地址与 `on` 参数；对请求字段（如 `id`/`target` → `terminal_id`）及响应结构（如 `items` ↔ `terminals`、`terminal_id` ↔ `id`）按上游 Schema 精确转换 | Phase 1 |
| `machine.add` / `list` / `remove` | `machine.add` / `list` / `remove` | 字段按上游 Schema 对齐透传 | Phase 1 |
| `exec`（无 PTY 单次执行） | `machine.exec` | 参数归一化映射至 `machine.exec`；响应侧将 `stdout_b64` / `stderr_b64` 解码并转换为上游 `exec` 响应结构（注意 `MAX_EXEC_CAPTURE_BYTES = 512 KiB` 截断上限） | Phase 1 |
| `doc.get` / `doc.set` | `store.get` / `store.put` | 映射至独立命名空间 **`namespace = "herdr_doc"`**，`key = name`；详见 3.5 节完整 CAS 与 `null` 语义对齐 | Phase 1 |
| `events.subscribe` / `events.poll` | `events.subscribe` / `events.poll` | 将 `docs: ["name", "prefix*"]` 映射为 `EventBus` 的 `store_filter`；将 Hub 分配的 `Ch >= 1` 事件流在 `HerdrFramedTransport` 中转为 `herdr-core` Ch 0 JSON-RPC Notification 并自动回充 `Credit` | Phase 1 |
| `terminal.put_begin` / `put_chunk` / `put_finish` / `put_abort` | `filesystem.upload_begin` (`TerminalStaging`) + `upload_finish` / `upload_abort` | 仅 Framed 模式（与上游一致）；由 `herdr/upload.rs` 维护上传状态、增量 `Sha256`、`Ch >= 1` 合成帧发送与 `Credit` 节奏控制 | Phase 2 |
| `file.*`（`read` / `write` / `edit`） | `filesystem.*` | 方法名与路径/内容/编码字段映射（受 `WorkerLocalSandbox` `machine_allowed_roots` 约束） | Phase 2 |
| `rpc.discover` | `rpc.discover` | 拦截并输出按 `herdr-core` 兼容方法集映射过滤后的 OpenRPC Schema | Phase 2 |

### 3.5 `store` 映射、CAS 冲突详情与 `EventBus` 前缀过滤设计

代码库核查确认 `crates/sheepcote-storage/src/actor.rs` 与 `crates/sheepcote-runtime/src/services/store.rs` **已原生具备** `version` / `expected_version` 原子 CAS 与 `StoreUpdated`/`StoreDeleted` 事件发布，本方案仅需做两处极小增量补齐，并用独立命名空间精准对齐上游 `doc.*` 语义：

1. **存储层 `Conflict` 错误补齐 `current_version`（`crates/sheepcote-storage/src/actor.rs`）**：
   - 在 `upsert_store_meta_in_tx`（L2501）与 `StoreDelete`（L1883）版本冲突时，为既有 `ErrorKind::Conflict` 附加 `.with_details(serde_json::json!({ "current_version": effective }))`，保持 100% 向后兼容；
   - `herdr/errors.rs` 直接读取该结构化字段输出上游预期的 `conflict` 错误体，无需解析字符串。
2. **`doc.*` ↔ `store.*` 精确语义对齐（独立 `namespace = "herdr_doc"`）**：
   - 上游 `herdr-core` Schema 对 `doc.get` / `doc.set` 有三项关键契约，需在 `herdr/adapter.rs` 中严格对齐：
     - **`doc.get { name, on? }`**：映射为 `store.get { namespace: "herdr_doc", key: name }`。若底层返回 `NotFound`，**不透传错误，而是转换为 `{ "value": null, "version": 0 }`**；若返回记录内容为 JSON `null`，则返回 `{ "value": null, "version": meta.version }`；否则解析 `content_utf8` JSON 并返回 `{ "value": <json>, "version": meta.version }`。
     - **`doc.set { name, value, version, on? }`**：映射为 `store.put { namespace: "herdr_doc", key: name, content_utf8: serde_json::to_string(&value), expected_version: Some(version) }`。
       - **为何写入 `value: null` 时用 `store.put("null")` 而非 `store.delete`**：上游 `doc.set` 约定写入 `null` 仅逻辑清空文档值，但**必须永久保留单调递增版本号**以防旧写者覆写；而 `sheepcote` 的 `store.delete` 会写入带 TTL 的 tombstone 并在 `upsert_store_meta_in_tx` 中对非存活记录将 `effective` 视为 `0`。直接存入 JSON `"null"` 既保留单调版本与 CAS 语义，又自然匹配 `MAX_INLINE_STORE_GET_BYTES = 1 MiB`（与上游 `doc.set` 1 MiB 上限完全一致）。
     - **`on` 参数**：若 `herdr-core` 客户端传入 `on` 指向其他机器，按需校验或转发（单 Hub 模式下文档统一由 Hub 权威 `store` 托管）。
3. **`EventBus` 原生支持 `store` 前缀过滤（`crates/sheepcote-proto/` & `crates/sheepcote-runtime/src/services/events.rs`）**：
   - 在 `EventsSubscribeParams` 新增可选字段（`#[serde(default, skip_serializing_if = "Option::is_none")]`）：
     ```rust
     pub struct StoreEventFilter {
         pub namespace: String,
         #[serde(default)]
         pub key_prefixes: Vec<String>, // 支持精确匹配或 trailing `*` 前缀通配
     }
     ```
   - `EventBus::subscribe` 在匹配 `EventPayload::StoreUpdated` / `StoreDeleted` 时校验 `store_filter`；非 `Store` 事件不受影响。
   - **优势**：过滤直接在 `EventBus` 源头完成，避免在传输层丢弃大量无关事件并额外合成 `Credit`，且 HTTP/SSE、SSH、LocalIpc、Herdr 全栈受益。

### 3.6 传输层协议桥接细节

- **连接级 `events.subscribe` 通道桥接（`Hub Ch >= 1` → `Herdr Ch 0` Notification）**：
  - `sheepcote` 的 `events.subscribe` 会返回一个 `Ch >= 1` 的通道号并在该通道逐帧推送 `EventEnvelope` JSON；而上游 `herdr-core` 的 `events.subscribe` 返回初始快照后，通过 **Ch 0 JSON-RPC Notification** 持续推送事件（其中 `doc` 变更事件仅携带文档名与版本号，不含内容体）。
  - `HerdrFramedTransport` 在收到客户端 `events.subscribe` 请求并记录 `RpcId` 后：
    1. 在写方向截获 Hub 返回的 `{ "channel": internal_ch }`，将 `internal_ch` 注册进连接级 `event_channels` 集合，并向客户端返回符合上游 Schema 的初始订阅响应（如需初始终端快照，由握手/适配层先查询组装）；
    2. 后续写方向收到 `frame.channel` 属于 `event_channels` 的 `FrameKind::Data` 帧时，**不透传 `Ch >= 1` 帧**，而是解析 `EventEnvelope` 转换为 `herdr-core` 的 Ch 0 JSON-RPC Notification 写入客户端，同时通过 `synthetic_rx_tx` 向 `HubRuntime` 回注 `Frame::credit(internal_ch, frame.payload.len() as u32)`，确保 Hub 侧事件通道流控永不枯竭；
    3. 客户端断开或取消订阅时向 `HubRuntime` 回注 `Frame::close(internal_ch, None)` 释放订阅任务。
- **复合地址解析与 Hub 模式路由**：
  - 在 `adapter.rs` 入站预处理中，凡涉及目标参数包含 `<machine>/<target>`（如 `box/t7`）或显式 `on` 字段，统一拆解为 `machine = "box"` 与 `terminal_id = "t7"`，直接触发 `HubRuntime::forward_to_worker` 跨机中继。
  - 未指定 `machine` 时由 `HubRuntime` 路由至 `"local"`（`HubRole::Standalone`）；若用户以纯 `HubRole::Hub`（未传 `--with-local-worker`）启用 `[herdr]`，启动时输出明确 `WARN` 日志提示本地终端调用将不可用，仅可通过 `machine/target` 访问已连接远端节点。
- **`terminal.put_*` 上传流桥接（Phase 2，`herdr/upload.rs`）**：
  - 与上游 `herdr-core` Schema 一致，`terminal.put_*` **仅支持 Framed 模式**（Plain 模式返回 `invalid_state`）。
  - `terminal.put_begin` 直接映射为 `filesystem.upload_begin`（`target = FilesystemUploadTarget::TerminalStaging { terminal_id, filename }`），复用 Worker 既有 per-terminal / per-node 配额与终端退出自动清理，**无需 `terminal.get` 也无需独立 `staging_dir` 配置**。
  - `herdr/upload.rs` 在连接级状态中保存 `upload_id -> ActiveHerdrUpload { channel, hasher: Sha256, available_credit, machine }`：
    - 收到 `terminal.put_chunk` 时，解码分片、更新 `Sha256`、按 `<= 64 KiB` 切片并在 `available_credit` 允许时通过 `synthetic_rx_tx` 向 `HubRuntime` 注入 `Ch >= 1` `FrameKind::Data` 帧（写方向拦截 Hub 返回的该 `channel` `Credit` 帧以补充 `available_credit`，避免触发 `HubRelay` 的 `CreditViolation`）；
    - 收到 `terminal.put_finish` 时，先通过 `synthetic_rx_tx` 注入 `FrameKind::Close`，再将计算得到的 `sha256` 拼入 `filesystem.upload_finish` 转发给 `HubRuntime`，最后返回落盘 `path`；
    - 收到 `terminal.put_abort` 时，清理本地上传上下文并转发 `filesystem.upload_abort`。
- **错误体归一化（`herdr/errors.rs`）**：

| `sheepcote` 错误类型 / 场景 | `herdr-core` `data.kind` | 说明 |
| :--- | :--- | :--- |
| 目标终端 / 机器 / 文件不存在 | `not_found` | 附带排查建议 `hint`（注意 `doc.get` 不存在时不报错，返回 `{ value: null, version: 0 }`） |
| `store.put` CAS 版本冲突（`Conflict`） | `conflict` | 从 `error.data.details.current_version` 透传当前版本号 |
| 参数缺失或格式非法（`InvalidParams`） | `invalid_params` | 对应 JSON-RPC `-32602` |
| 需 Framed 会话但在 Plain 模式调用（`UnsupportedMode`） | `invalid_state` | 提示先发送 `hello { "framed": true }` |
| 沙箱拒绝（`Forbidden`） | `forbidden` | 提示检查 `[worker]` `allowed_exec_prefixes` / `machine_allowed_roots` |
| 通道内存额度超限或人工输入静默保护（`Busy`） | `busy` | 对应 `hub_relay.rs` 128 MiB 上限或 3s 人工静默窗口 |
| 未支持的扩展方法（如 `template.*`） | `not_supported` | 明确提示当前不支持该方法 |

- **入站 vs 出站方向说明**：本设计聚焦入站（外部 `hc` / `herdr-app` 连入 `sheepcote`）；若后续需要 `sheepcote` 主动出站挂载原生 `herdr-core` 机器，可在 Phase 3 复用 `TransportDialer::spawn_via_pipe("ssh", [host, "hc", "connect"])` 与反向 `HerdrFramedTransport` 扩展，不改动 `ssh/via.rs`。

## 4. 模块与核心代码结构设计

### 4.1 目录规划

```text
crates/sheepcote-transport/src/
├── lib.rs                 # 仅新增 `pub mod herdr;`
├── http/                  # 零改动
├── ssh/                   # 零改动
└── herdr/                 # 纯传输与连接级协议适配层
    ├── mod.rs             # HerdrConfig、路径解析与公共导出
    ├── server.rs          # 基于 LocalIpcListener::bind_path 的监听循环与优雅停机
    ├── handshake.rs       # Plain NDJSON 循环、hello 升级（复用 PrefixedStream）
    ├── codec.rs           # 基于 FrameCodec::with_limits(16MiB) 的解码与 64 KiB 切片封装
    ├── adapter.rs         # HerdrRpcAdapter + HerdrFramedTransport (连接级翻译态 / ping 代答 / 事件桥接)
    ├── upload.rs          # [Phase 2] terminal.put_* → filesystem.upload_* (TerminalStaging) 桥接
    ├── errors.rs          # sheepcote 错误到 herdr-core data.kind / data.hint 的映射
    └── bridge.rs          # 供 `sheepcote herdr-connect` 使用的 stdio 双向透传

crates/sheepcote-storage/src/actor.rs          # 微调：CAS Conflict 补充 details.current_version
crates/sheepcote-proto/src/methods/events.rs   # 微调：EventsSubscribeParams 新增可选 store_filter
crates/sheepcote-runtime/src/services/events.rs # 微调：EventBus 匹配 StoreEventFilter
```

### 4.2 核心类型与连接级翻译状态

#### `herdr/mod.rs`

```rust
pub mod adapter;
pub mod bridge;
pub mod codec;
pub mod errors;
pub mod handshake;
pub mod server;
pub mod upload;

use std::path::PathBuf;
use sheepcote_core::ports::PrincipalRecord;

pub use bridge::run_stdio_bridge;
pub use server::serve_herdr;

/// `doc.*` 映射到的独立 `store` 命名空间。
pub const HERDR_DOC_NAMESPACE: &str = "herdr_doc";

#[derive(Debug, Clone)]
pub struct HerdrConfig {
    /// 显式指定的 Socket 路径；为空时按 herdr-core 默认规则推导
    pub socket_path: Option<PathBuf>,
    /// 会话名称，默认 "default"
    pub session_name: String,
    /// 本地 Socket / sshd 接入所使用的合成 admin 主体（可自定义 id 以便审计区分）
    pub local_principal: PrincipalRecord,
    /// 入站流式分片上限，默认 64 KiB（对齐 sheepcote-proto MAX_STREAM_FRAME_LEN）
    pub max_stream_chunk_len: usize,
}

impl HerdrConfig {
    /// 路径解析优先级：
    /// 1. 环境变量 HC_SOCKET
    /// 2. 配置项 socket_path
    /// 3. Unix: $XDG_RUNTIME_DIR/herdr-core/<session>.sock（或 /run/user/<uid>/herdr-core/<session>.sock）
    /// 4. Unix 回退: ~/.local/state/herdr-core/<session>/<session>.sock
    pub fn resolve_socket_path(&self) -> PathBuf {
        // 按上述优先级解析；绑定时复用 LocalIpcListener::bind_path 确保 0o700/0o600 与 stale socket 清理
        todo!()
    }
}
```

#### `herdr/adapter.rs`（连接级协议翻译态 + `system.ping` 代答 + 事件/上传桥接）

```rust
/// 单连接生命周期内的协议翻译状态（不持有任何持久化业务数据）。
struct HerdrConnectionState {
    /// Ch 0 在途请求映射：用于写方向把 HubRuntime 的 RpcResponse 改写回 herdr-core 格式
    pending_rpcs: HashMap<RpcId, PendingRpcKind>,
    /// Hub 为 events.subscribe 分配的内部 Ch >= 1 通道集合（写方向转为 Ch 0 Notification 并补 Credit）
    event_channels: HashSet<u32>,
    /// [Phase 2] 活跃的 terminal.put_* 上传会话（channel / Sha256 / available_credit）
    active_uploads: HashMap<String, ActiveHerdrUpload>,
    upload_channels: HashMap<u32, String>,
}

pub struct HerdrFramedTransport<S> {
    inner: S,
    max_stream_chunk_len: usize,
}

impl<S> SessionTransport for HerdrFramedTransport<S>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    fn kind(&self) -> TransportKind {
        TransportKind::LocalIpc
    }

    fn into_split(self: Box<Self>) -> (Box<dyn FrameReader>, Box<dyn FrameWriter>) {
        let (read_half, write_half) = tokio::io::split(self.inner);
        let (synthetic_rx_tx, synthetic_rx_rx) = tokio::sync::mpsc::channel(64);
        let state = Arc::new(Mutex::new(HerdrConnectionState::default()));

        let reader = HerdrFrameReader::new(
            read_half,
            synthetic_rx_rx,
            Arc::clone(&state),
            self.max_stream_chunk_len,
        );
        let writer = HerdrFrameWriter::new(write_half, synthetic_rx_tx, state);

        (Box::new(reader), Box::new(writer))
    }
}
```

- **`HerdrFrameReader::next_frame`**：
  - 通过 `tokio::select!` 监听 `synthetic_rx_rx`（优先吐出本地 `system.ping` 代答帧、事件通道回充的 `Credit` 帧、Phase 2 上传合成帧）与底层客户端流；
  - 读到 `channel == 0 && kind == FrameKind::Data`：解析 `herdr-core` JSON-RPC 请求，登记 `pending_rpcs[id]`，执行 `machine/target` 拆解与参数映射（含 `doc.*` → `store.*`、`events.subscribe` → `store_filter`）；
  - 读到 `channel >= 1` 且 `payload.len() > max_stream_chunk_len`（仅 `Data`/`AutomaticInput`）：切分为 `<= 64 KiB` 分片队列依次返回；
  - 其余 `channel >= 1` 控制帧（`Credit`、`Resize`、`Focus`、`Facts`、`Close`）**原样透传**。
- **`HerdrFrameWriter::write_frame`**：
  - 写 `channel == 0 && kind == FrameKind::Data`：
    - 若为 Hub 发出的 `system.ping` Request → 拦截并通过 `synthetic_rx_tx` 立即代答；
    - 若为 `RpcResponse` → 取出 `pending_rpcs.remove(&id)`，按 `PendingRpcKind` 改写响应体（如 `doc.get` `NotFound → { value: null, version: 0 }`、`exec` base64 解码、`events.subscribe` 注册 `event_channels`）及 `errors.rs` 错误体后写入客户端；
  - 写 `channel >= 1`：
    - 若 `frame.channel` 属于 `event_channels` → 拦截，将 `EventEnvelope` 转为 `herdr-core` Ch 0 Notification 写入客户端，并向 `synthetic_rx_tx` 回注 `Frame::credit(ch, len)`；
    - [Phase 2] 若 `frame.channel` 属于 `upload_channels` 且为 `Credit` → 更新对应上传会话的 `available_credit` 并唤醒发送，不透传给客户端；
    - 其余 `channel >= 1` 帧（如 `terminal.attach` 数据流）**原样写入底层流**。

#### `herdr/bridge.rs`（`hc connect` stdio 桥接）

```rust
pub async fn run_stdio_bridge(socket_path: &Path) -> std::io::Result<()> {
    let mut stream = LocalIpcStream::connect_path(socket_path).await?;
    let mut stdin = tokio::io::stdin();
    let mut stdout = tokio::io::stdout();
    let (mut r, mut w) = tokio::io::split(&mut stream);
    tokio::select! {
        res = tokio::io::copy(&mut stdin, &mut w) => { res?; }
        res = tokio::io::copy(&mut r, &mut stdout) => { res?; }
    }
    Ok(())
}
```

## 5. 最小装配改动与配置设计

### 5.1 配置文件扩展（`sheepcote.example.toml` & `crates/sheepcote-core/src/config.rs`）

新增可选 `[herdr]` 配置段，默认关闭，不影响既有部署：

```toml
[herdr]
# [RESTART] 是否启用 herdr-core 兼容本地 Socket 端点（仅挂载于 sheepcote hub）
# 注意：若需在本机直接运行/挂载终端，请同时将 [hub].role 设为 "standalone"（或传 --with-local-worker），
# 并在 [worker] 中配置允许的 allowed_exec_prefixes 与 machine_allowed_roots（WorkerLocalSandbox 默认拒绝空列表）。
enabled = false
session = "default"
# 可选覆盖默认 socket 路径，留空时遵循 HC_SOCKET -> XDG runtime/state 规则
# socket_path = "/run/user/1000/herdr-core/default.sock"
# 本地合成 admin 主体的审计标识，默认 "local-herdr"（沿用 LocalIpc OS 用户信任边界）
# principal_id = "local-herdr"
```

### 5.2 Hub 启动入口（`src/cli/hub.rs`）

在 `HubRuntime::start` 之后，与 `serve_local_ipc`、`serve_ssh`、`serve_http` 并列新增第 4 个 `tokio::spawn` 任务，共享同一个 `Arc<HubRuntime>` 和 `shutdown_rx`：

```rust
let herdr_task = if cfg.herdr.enabled {
    if cfg.hub.role != HubRole::Standalone {
        tracing::warn!(
            "herdr compat endpoint is enabled on pure Hub (no local worker); \
             pass --with-local-worker or set hub.role = \"standalone\" for local terminals"
        );
    }
    let herdr_cfg = build_herdr_config(&cfg.herdr);
    let hub_herdr = Arc::clone(&hub);
    let sd_herdr = shutdown_rx.clone();
    Some(tokio::spawn(async move {
        if let Err(e) = sheepcote_transport::herdr::serve_herdr(
            herdr_cfg,
            hub_herdr.clone(), // Arc<dyn RpcDispatcher>
            hub_herdr,         // Arc<dyn SessionAcceptor>
            sd_herdr,
        )
        .await
        {
            tracing::error!(error = %e, "Hub herdr compat endpoint exited with error");
        }
    }))
} else {
    None
};
```

### 5.3 CLI 桥接与兼容子命令（`src/cli/`）

新增轻量 CLI 子命令：
- `sheepcote herdr-connect [--socket <PATH>] [--session <NAME>]`（Phase 1）：不启动 runtime，仅解析 socket 路径并运行 `run_stdio_bridge`。
- `sheepcote herdr-schema [--socket <PATH>]`（Phase 2）：通过 Plain NDJSON 调用 `rpc.discover` 并打印 `herdr-core` 兼容 OpenRPC 文档（供 `hc schema` 使用）。

## 6. 宿主机 `sshd` 接入与安全模型

### 6.1 `hc` / `herdr-core` Wrapper 部署

`herdr-app`、`hc machine add` 及编码 Agent 通过 SSH 连接远端时，会探测 `hc --version`（校验输出以 `hc ` 开头）、执行 `hc connect` / `herdr-core connect` 或查询 `hc schema`。其中 **`hc machine add` 在远端默认查找的是 `herdr-core`**（优先 `command -v herdr-core`，回退 `$HOME/.local/bin/herdr-core`，找不到即报 `has no hc`）。

因此，在目标宿主机非交互 SSH 登录 Shell 可见的路径（如 `/usr/local/bin/hc`）放置以下可执行脚本（仓库内见 `scripts/hc`），并**同时创建 `herdr-core` 软链**：

```sh
#!/bin/sh
case "$1" in
  --version)
    echo "hc 0.1.0-sheepcote"
    ;;
  connect)
    shift
    exec sheepcote herdr-connect "$@"
    ;;
  schema)
    shift
    exec sheepcote herdr-schema "$@"
    ;;
  *)
    echo "unsupported hc subcommand on sheepcote compat wrapper: $1" >&2
    exit 2
    ;;
esac
```

安装与软链命令（确保 `sheepcote` 同样位于非交互 SSH 的 `PATH` 中，或在脚本中改为 `sheepcote` 的绝对路径；若 `sheepcote hub` 使用自定义 `--config`，需在 `herdr-connect` / `herdr-schema` 前透传相同 `--config`）：

```sh
install -m 755 scripts/hc /usr/local/bin/hc
ln -sf /usr/local/bin/hc /usr/local/bin/herdr-core
# 若无 root 权限，也可安装到 $HOME/.local/bin/hc 并软链至 $HOME/.local/bin/herdr-core
```

### 6.2 权限隔离、沙箱边界与共存策略

- **OS 用户认证与权限边界**：复用 `LocalIpcListener::bind_path`，Unix Socket 文件权限强制为 `0o600`，父目录权限为 `0o700`，启动前自动探测并清理无活跃监听者的 stale socket。远程连接依托宿主机 `sshd` 的 SSH 密钥认证与操作系统 UID 隔离；接入主体采用合成 `admin` `PrincipalRecord`（默认 `id = "local-herdr"`，可在审计日志中与 `local-admin` 区分）。
- **`WorkerLocalSandbox` 无条件生效**：即使接入主体具备 `admin` 角色，Worker 侧 [security.rs](file:///root/workspace/sheepcote/crates/sheepcote-runtime/src/security.rs) 的 `WorkerLocalSandbox` 仍无条件强制执行（`allowed_exec_prefixes` / `machine_allowed_roots` 默认为空即全拒绝）。部署者在启用 `[herdr]` 时必须按实际需要显式配置 `[worker]` 白名单。
- **与原生 `herdr-core` 共存**：若宿主机同时运行原生 `herdr-core`，可通过配置 `[herdr].session = "sheepcote"` 或设置 `HC_SOCKET` 避免与默认 `default.sock` 冲突。

## 7. `herdr-core` 功能兼容性矩阵与运行时边界

| 能力域 | 支持状态 | 实现归属 | 说明与边界 |
| :--- | :--- | :--- | :--- |
| 本地 Socket + `ssh hc connect` | **Phase 1 支持** | `herdr/server.rs` + `bridge.rs` + `LocalIpcListener::bind_path` | Linux/macOS Phase 1；Windows Named Pipe 归属 Phase 3 |
| Plain NDJSON → 9 字节 Framed 升级 | **Phase 1 支持** | `herdr/handshake.rs` + `codec.rs` + `PrefixedStream` | `FrameKind` `0..=6` 与控制帧编码逐字节对齐，读路径超长帧自动切片 |
| `terminal.*`（含 `terminal.attach` 与多机中继） | **Phase 1 支持** | 复用 `HubRuntime` + `herdr/adapter.rs` | 补齐 `machine/target` / `on` 拆解与上游 Schema 字段映射 |
| `machine.*`、`exec`、`server.status` | **Phase 1 支持** | 复用 `HubRuntime` + `herdr/adapter.rs` | `exec` 映射至 `machine.exec` 并做 base64 解码 |
| `doc.get` / `doc.set`（含 CAS 与 `null` 保留版本） | **Phase 1 支持** | 复用原生 `store` CAS（`actor.rs` 补冲突版本详情）+ `herdr_doc` namespace | 1 MiB 上限对齐；写入 `null` 存 JSON `"null"` 保留单调版本号 |
| `events.subscribe` / `events.poll` | **Phase 1 支持** | `EventBus` 补 `store_filter` + `HerdrFramedTransport` `Ch >= 1 → Ch 0` 桥接 | 支持 `docs: ["name", "prefix*"]` 过滤，自动向 Hub 补发 `Credit` |
| **OSC 7501 状态解析** | **已原生支持** | `crates/sheepcote-runtime/src/vt.rs` (`Osc7501Scanner`) | 已内置 `OSC 7501;status=...` 解析与 `turn` 计数（联调时核实是否需兼容 `state=` 别名） |
| **服务端首屏重绘（First Paint）与 `>4 MiB` 落后重绘** | **已原生支持** | `vt.rs` (`serialize_ansi_snapshot`) + `terminal.rs` | `terminal.attach` 建连即下发全屏 ANSI 快照，慢观察者超 4 MiB 自动重置重绘 |
| **Core 重启后 PTY 领养（Holder Adoption）** | **已原生支持** | `sheepcote-holder` + `terminal.rs` (`reconcile_existing_holder`) | `Standalone` / `core` 重启自动重连存活 `holder` 并恢复 PTY |
| `terminal.put_*` 文件上传 | **Phase 2 支持** | `herdr/upload.rs` → `filesystem.upload_*` (`TerminalStaging`) | 仅 Framed 模式（与上游一致）；复用 Worker Staging 配额与自动清理 |
| `file.*` 与 `rpc.discover` / `herdr-schema` | **Phase 2 支持** | `herdr/adapter.rs` + `errors.rs` | 映射 `filesystem.*` 并输出过滤后的 `herdr-core` OpenRPC Schema |
| **Windows Named Pipe + 指标限流 + 出站挂载原生 `herdr-core`** | **Phase 3 支持** | `herdr/` + `HealthMetricsSource` + `TransportDialer::spawn_via_pipe` | 按需扩展 |
| **Agent 模板系统（`templates/*.md`）** | **暂不支持** | 需 `sheepcote-runtime` 新增能力 | 当前无 `template.*` 命名空间，调用返回 `not_supported` |
| **父子终端树与自动回报（Helper / Notes）** | **暂不支持** | 需 `sheepcote-runtime` / `sheepcote-holder` 新增能力 | `$HC_TERMINAL_ID` 注入、父停子停及子任务完成写回父终端属引擎层能力 |

## 8. 测试与验证计划

### 8.1 单元测试

- **存储与运行时增量（`sheepcote-storage` / `sheepcote-runtime`）**：
  - `store.put` / `store.delete` CAS 冲突测试：验证 `ErrorKind::Conflict` 携带 `details.current_version` 且不影响已有调用方；
  - `EventBus` `StoreEventFilter` 测试：验证按 `namespace = "herdr_doc"` 与精确名/`prefix*` 过滤 `StoreUpdated`/`StoreDeleted`，且不影响 `Terminal`/`Machine` 等其他 scope 事件。
- **传输层（`crates/sheepcote-transport/src/herdr/`）**：
  - **握手与粘包升级测试**：单次写入同时包含 `hello { "framed": true }\n` 与首个 9 字节 `Frame`，验证 `PrefixedStream` 零字节丢失；
  - **Ch 0 拦截与 `system.ping` 代答测试**：向 `HerdrFrameWriter` 注入 `system.ping` 请求，验证客户端流未收到该帧且 `HerdrFrameReader` 立即返回匹配 `id` 的 `PingResult` 响应；
  - **超长帧切片测试**：向读方向注入 `200 KiB` 的 `channel = 1, kind = Data` 帧，验证按 `64 KiB` 切片后总字节与 `Credit` 计数一致，控制帧原样透传；
  - **连接级响应改写与 `doc.*` 语义测试**：覆盖 `doc.get` 不存在返回 `{ value: null, version: 0 }`、`doc.set { value: null }` 保留单调版本号、`doc.set` CAS 冲突透传 `current_version`、`machine/t7` 拆解与 `exec` base64 解码；
  - **事件通道桥接测试**：验证 `events.subscribe` 响应注册 `event_channels`、Hub 侧 `Ch >= 1` `EventEnvelope` 转为客户端 Ch 0 Notification 且自动向 Hub 回充 `Credit`；
  - **[Phase 2] `terminal.put_*` 桥接测试**：验证分片上传 `Sha256` 计算、`Credit` 流控背压、`Close` 屏障触发与 `put_abort` 清理。

### 8.2 集成测试（复用真实 `HubRuntime` + `Standalone` Local Worker）

- 启动 `HubRuntime`（`Standalone`）+ `serve_herdr`（临时目录 Unix Socket），验证 Plain 模式 `terminal.list`、`server.status`、`doc.get`/`doc.set`（含 CAS 冲突与 `null` 写入）。
- 验证发送 `hello { "framed": true }` 升级为 Framed 模式后，执行 `terminal.run` → `terminal.attach`，完成双向 PTY 输入/输出、`Resize`/`Focus` 与 `Credit` 流控交互；同时订阅 `events.subscribe`（含 `docs` 前缀过滤），验证 `doc.set` 触发 Ch 0 Notification 推送。
- 验证 Framed 会话持续静默超过 **60 秒**（跨越 `session.rs` 15s 心跳与 45s 驱逐阈值），客户端不发送任何 `ping` 仍保持在线。

### 8.3 端到端联调（真实 upstream 客户端）

- **本地验证**：设置 `HC_SOCKET` 指向 `sheepcote` 的 `herdr` socket，使用真实 upstream `hc ls` / `hc run` / `hc attach` / `hc doc` 联调；对照 [`herdrdev/herdr-core/schema`](https://github.com/herdrdev/herdr-core/tree/master/schema) 逐项校验字段兼容性。
- **远程验证**：在另一台机器上通过 `ssh <host> hc connect` 与真实 `herdr-app` 接入，验证终端创建与实时输出、布局文档（`doc.*` + `events.subscribe`）多端 CAS 同步、断线重连与窗口 `Resize`，以及 Phase 2 的文件拖拽上传（`terminal.put_*`）。

## 9. 分阶段实施路线图

1. **Phase 1（Linux/macOS MVP：`hc` CLI 全链路 + `herdr-app` 基础连接与布局同步）**：
   - `sheepcote-storage/src/actor.rs` 补齐 CAS `Conflict` 错误的 `details.current_version`；
   - `sheepcote-proto` + `sheepcote-runtime/src/services/events.rs` 为 `EventBus` 增量补齐 `StoreEventFilter`（`namespace` + `key_prefixes`）；
   - 实现 `crates/sheepcote-transport/src/herdr/{mod,server,handshake,codec,adapter,errors,bridge}.rs`（复用 `PrefixedStream` 与 `LocalIpcListener::bind_path`），打通 `hello` 升级、`server.status`、`terminal.*`（含 `terminal.attach` 与 `machine/target`）、`exec`、`machine.*`、`doc.get`/`doc.set`（`herdr_doc` namespace）、`events.subscribe`/`poll`（含 `Ch >= 1 → Ch 0` Notification 桥接与 `Credit` 补发）及 `system.ping` 本地代答；
   - 完成 `[herdr]` 配置、`src/cli/hub.rs` 装配（含非 `Standalone` 警告）、`sheepcote herdr-connect` 子命令、`hc` wrapper 及单测/集成测试。
2. **Phase 2（生态补全）**：
   - 实现 `herdr/upload.rs`：`terminal.put_begin/chunk/finish/abort`（Framed 模式）桥接至 `filesystem.upload_*`（`FilesystemUploadTarget::TerminalStaging`），含增量 `Sha256`、`Credit` 节奏控制与 `Close` 屏障；
   - 完成 `file.*` ↔ `filesystem.*` 适配；
   - 完成 `rpc.discover` 映射输出与 `sheepcote herdr-schema` 子命令。
3. **Phase 3（跨平台与生产加固）**：
   - 补齐 Windows Named Pipe 兼容端点；
   - 接入 `HealthMetricsSource` 连接指标与并发限流；
   - 按需基于 `TransportDialer::spawn_via_pipe` 补齐出站挂载原生 `herdr-core` 机器的能力。
