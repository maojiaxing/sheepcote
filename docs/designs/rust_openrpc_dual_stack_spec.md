# Rust OpenRPC 双栈（SSH + HTTP/WebSocket）Agent 运行时技术与功能实现文档

本文档给出一套基于 **Rust** 的完整工程实现规范，融合 [herdrdev/herdr-core](https://github.com/herdrdev/herdr-core) 的**无头 PTY 终端内核、OpenRPC 契约与二进制分帧流控**，以及 [myco-ai/myco](https://github.com/chenhg5/myco) 的**出站零端口穿透、租约消息状态机、异步离线附件交付与细粒度鉴权审计**，实现一套以 **OpenRPC（JSON-RPC 2.0）** 为唯一控制面契约、**SSH 与 HTTP/WebSocket 双传输层 100% 功能对等**、且零数据库依赖（纯文件系统 WAL + 原子落盘）的跨机多 Agent 编排引擎（工作空间代号 `sheepcote`）。

## 1. 架构总览与设计原则

### 1.1 核心设计原则

1. **严格传输对等（Strict Transport Parity）**：**SSH 与 HTTP/WebSocket 在功能上零差异**。凡是 OpenRPC 定义的控制面方法、全双工 PTY 流、节点文件读写与分块传文件、共享存储与离线附件、逻辑参与者发现、异步租约队列、出站反向 NAT 穿透、幂等去重、细粒度 ACL 与审计日志，均在两条传输栈上 **100% 全量支持**，运行时业务层严禁出现 `if transport == Http` 之类的功能分支。

2. **内核原语极简化（业务语义下沉应用层）**：核心协议只提供 8 个正交的基础原语——**系统（`system`）、终端（`terminal`）、物理文件（`filesystem`）、逻辑共享存储（`store`）、逻辑参与者（`agent`）、异步队列（`inbox`）、事件（`events`）、节点（`machine`）**。像 `project`（`PROJECT.md`、共享记忆）、客户端 UI 布局等均作为应用层语义，通过 `store` 的逻辑 `namespace` 约定拼装；**`agent` 在内核中仅代表可寻址的逻辑参与者（负责身份、标签发现、在线状态与 `allow_from` 白名单），内核绝不内置任何 LLM 模型参数、Prompt 模板或厂商 CLI/ACP Harness 适配逻辑**。

3. **单一契约源（Single Source of Truth）**：所有控制面方法、入参、出参和错误体均由 Rust 类型派生（`schemars` + `serde`），自动导出 `openrpc.json` 并在 CI 中强校验向后兼容性（对标 [herdr-core/schema/README.md](https://github.com/herdrdev/herdr-core/blob/master/schema/README.md)）。

4. **纯文件系统持久化（零 C 依赖）**：彻底不引入嵌入式关系型数据库，通过**独占目录锁 + 内存热索引 + Append-only JSONL WAL + 原子 `rename` + 内容寻址 `blobs/`** 实现全部持久化，确保静态交叉编译丝滑、状态目录人类与 Agent 均可直接检视。

5. **传输与会话彻底解耦**：`sheepcote-transport`（内置 `ssh` 与 `http` 两个对等子模块）只负责两件事——① 将传输层凭据认证为统一的 `Principal`，② 将底层通道封装为统一的 `FrameTransport`（`Stream<Item = Frame> + Sink<Frame>`）。进入 `sheepcote-runtime` 后，两条栈的会话状态机与路由代码完全同一份。

6. **双进程保活隔离**：PTY 生命周期归属极简 `holder` 进程，协议解析、终端状态与网络网关归属 `core` 进程；`core` 崩溃重启或二进制热升级不中断任何运行中的 Agent（对标 [cotty 对 herdr-core 的源码剖析](https://nowa.im/cotty/research/studies/2026-11-how-herdr-core-works/)）。

### 1.2 Rust Workspace 模块划分

```
sheepcote/
├── Cargo.toml                    # Workspace + 根二进制包（sheepcote）定义
├── src/                          # 统一单二进制 CLI 入口（main.rs、core/holder/hub/join/service 与应用层 project/skill/mcp/automation/provider 封装）
├── schema/
│   ├── current.openrpc.json      # 从 proto crate 自动生成
│   └── released.openrpc.json     # 上一正式版基线，用于 CI 兼容检查
└── crates/
    ├── sheepcote-proto/          # JSON-RPC 2.0 / OpenRPC 类型、错误码、9字节 FrameCodec
    ├── sheepcote-security/       # 统一 Principal、策略引擎(方法/路径/Namespace/Agent ACL)、E2EE、JSONL 审计日志
    ├── sheepcote-holder/         # 零解析纯 PTY 托管进程（spawn/pump/resize/signal/1MB 尾缓冲）
    ├── sheepcote-runtime/        # Core 引擎：传输无关 Router、OSC 7501 状态机、FilesystemBackend(WAL/原子落盘)、agent/filesystem/store/inbox
    ├── sheepcote-transport/      # 统一双栈传输层（src/ssh/：IPC、connect、正向/反向 SSH；src/http/：Axum HTTP/WebSocket、SSE/Long-Poll、反向 WebSocket）
    └── sheepcote-runner/         # 可选外围适配层（不反向污染内核）：桥接 Claude/Codex/ACP/template CLI 为标准 agent




```

### 1.3 推荐核心依赖（`Cargo.toml` 蓝图，纯 Rust 零数据库依赖）

| 领域 | 推荐 Crate | 用途说明 | 
| ----- | ----- | ----- | 
| 异步运行时 | `tokio`（`full`）、`tokio-util`（`codec`）、`futures` | 高并发 I/O、统一 `FrameCodec` 流抽象、定时器与信号处理 | 
| HTTP / WebSocket | `axum`、`tower-http`、`tokio-tungstenite`、`reqwest` | HTTP `/rpc`、`/websocket` 二进制帧透传、SSE、出站 WebSocket 反向隧道 | 
| SSH 通道 | 系统 `ssh` 子进程管道或 `russh` | 正向 `ssh host sheepcote connect` 与出站反向 `ssh hub sheepcote tunnel-accept` | 
| 序列化与 OpenRPC | `serde`、`serde_json`、`schemars` | 强类型 JSON-RPC 编解码与自动生成 JSON Schema / OpenRPC | 
| 文件持久化与锁 | `fs2`（或 `fd-lock`）、`tempfile` | 数据目录单写者独占锁（`sheepcote.lock`）与同目录临时文件原子 `rename` | 
| 终端与 PTY | `portable-pty`（或原生 `libc`/`ConPTY`）+ 终端解析器（如 `libghostty-vt` / `alacritty_terminal`） | 跨平台 PTY 托管与屏幕/历史状态维护 | 
| 安全与加密 | `rustls`、`sha2`、`x25519-dalek`、`chacha20poly1305` | HTTPS/mTLS、对象 SHA-256 校验、双栈通用的可选 E2EE | 
| CLI 与观测 | `clap`（`derive`）、`tracing`、`tracing-subscriber` | 命令行解析、自动帮助生成与结构化日志 | 

## 2. 统一 OpenRPC 契约与全量对等矩阵

### 2.1 控制面方法矩阵（8 个正交命名空间，SSH 与 HTTP/WebSocket 100% 全量支持）

所有方法统一遵循 `namespace.action` 命名，OpenRPC 文档通过 `rpc.discover` 或 `sheepcote schema` 实时输出：

| 命名空间 | 核心方法 | SSH 栈承载方式 | HTTP/WebSocket 栈承载方式 | 说明 | 
| ----- | ----- | ----- | ----- | ----- | 
| `system` | `hello`、`rpc.discover`、`server.status` | Plain 行协议 / Framed Ch 0 | `POST /v1/rpc` / WebSocket Framed Ch 0 | 协议版本、能力位协商与运行时环境状态 | 
| `terminal` | `run`、`list`、`get`、`read`、`send`、`keys`、`interrupt`、`wait`、`kill`、`keep`、`label`；流式：`attach` | 控制走 Ch 0；`attach` 走 SSH Framed Ch >= 1 | 控制走 `/v1/rpc` 或 WebSocket Ch 0；`attach` 走 WebSocket Framed Ch >= 1 | PTY 终端全生命周期、Agent 互调与全双工交互接管 | 
| `filesystem` | 文本：`read`、`write`、`edit`；二进制分块：`upload_begin/chunk/finish/abort`、`download_begin/chunk` | 文本走 Ch 0；分块走 SSH Framed Ch >= 1 | 文本走 `/v1/rpc` 或 WebSocket Ch 0；分块走 WebSocket Framed Ch >= 1 | **物理视角**：操作指定机器（`on`）的真实 OS 路径或终端旁路目录，支持对称上传/下载 | 
| `store` | 小对象：`list`、`get`、`put`、`delete`；大对象分块：`stream_put_*`、`stream_get_*` | 小对象走 Ch 0；分块走 SSH Framed Ch >= 1 | 小对象走 `/v1/rpc` 或 WebSocket Ch 0；分块走 WebSocket Framed Ch >= 1 | **逻辑共享视角**：按 `(namespace, key)` 寻址，支持乐观锁 `version`、SHA-256 与离线大附件 | 
| `agent` | `register`、`unregister`、`heartbeat`、`get`、`list`（支持 `selector` 与 `online_only`） | Plain 行协议 / Framed Ch 0 | `POST /v1/rpc` / WebSocket Framed Ch 0 | **逻辑参与者注册表**：管理可寻址身份、能力标签、连接级在线状态与 `allow_from` 白名单（零 LLM/Harness 耦合） | 
| `inbox` | `send`（支持单 `agent_id` 或 `selector` 广播）、`poll`、`ack`、`hold`、`release`、`reply`、`fail` | Plain 行协议 / Framed Ch 0 | `POST /v1/rpc` / `/v1/inbox/poll` / WebSocket Ch 0 | 异步离线协作与 6 态租约状态机，消息通过 `StoreRef` 引用 `store` 附件 | 
| `events` | `subscribe`、`poll` | SSH Framed 推送 / Plain 轮询 | WebSocket Framed 推送 / SSE / HTTP 轮询 | 实时状态变更流（含 `seq`、15s 心跳、`missed` 快照，支持按终端、`agent` 或 `store` `namespace` 前缀过滤） | 
| `machine` | `add`、`list`、`remove`、`exec`、`exec_stream`、`tunnel.register` | 正向/反向 SSH；`exec_stream` 走 SSH Framed Ch >= 1 | 正向/反向 WebSocket；`exec_stream` 走 WebSocket Framed Ch >= 1 | 跨机节点互联、零端口 NAT 穿透、单次执行与无 PTY 纯净 `stdin/stdout` 流式通道 | 

> **关键设计说明**：唯一会影响可用方法集合的不是“SSH 还是 HTTP”，而是当前连接是否处于 **全双工 Framed 模式**。在短连接降级模式下（例如一次性 `socat` SSH Plain 管道，或单次无状态 `POST /v1/rpc`），调用 `terminal.attach`、`machine.exec_stream`、`filesystem.upload_*`、`store.stream_*` 等长流方法会统一返回 `ErrorKind::UnsupportedMode`，提示升级到 Framed（SSH 调 `hello {framed: true}`，HTTP 切 `/v1/websocket`）。

### 2.2 核心协议 Rust 类型定义（`sheepcote-proto`）

```
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

/// 统一 JSON-RPC 2.0 请求信封（SSH 与 HTTP 完全共用）
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct RpcRequest {
    pub jsonrpc: String, // 固定 "2.0"
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<Value>,
    pub method: String,
    #[serde(default)]
    pub params: Value,
    /// 双栈通用的写操作幂等键：无论 SSH 断线重连还是 HTTP 超时重试均防重复执行
    #[serde(skip_serializing_if = "Option::is_none")]
    pub idempotency_key: Option<String>,
}

/// 统一结构化错误体：兼顾机器重试与 Agent 自修复提示
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct RpcErrorData {
    pub kind: ErrorKind,
    pub hint: String,
    pub retryable: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retry_after_ms: Option<u64>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ErrorKind {
    NotFound,
    InvalidParams,
    Unauthorized,
    Forbidden,
    Conflict,         // 例如 store.put 乐观锁版本冲突或幂等键参数不一致
    Blocked,          // 目标终端处于 OSC 7501 blocked 状态
    Busy,             // 人类正在输入（draft_wait 或 90s 活跃退避）
    Unavailable,      // 节点离线或 kept 终端正在恢复
    UnsupportedMode,  // 非 Framed 短连接上调用了流式方法
    QuotaExceeded,    // 存储空间、单 namespace 配额或并发终端/流数达到上限
    RateLimited,      // 调用频率超限（防失控 Agent 循环风暴）
    Internal,
}

/// 逻辑参与者注册记录：仅包含寻址、标签、在线状态与权限边界，绝不耦合 LLM/Prompt/Harness
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct AgentRecord {
    pub id: String,                            // 全局唯一逻辑标识，如 "build-reviewer"
    pub labels: BTreeMap<String, String>,      // 能力/位置标签，如 {"role": "review", "machine": "vps"}
    pub presence: AgentPresence,               // online / offline
    #[serde(skip_serializing_if = "Option::is_none")]
    pub terminal: Option<String>,              // 可选：关联的 PTY 终端地址（无 PTY 云端会话为 None）
    pub allow_from: Vec<String>,               // 允许向该参与者投递 inbox 任务的主体或角色白名单
    pub last_seen_ms: u64,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum AgentPresence {
    Online,
    Offline,
}

/// inbox.send 的路由目标：支持 1:1 精确寻址或按标签广播
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum AgentTarget {
    Id { agent_id: String },
    Selector { match_labels: BTreeMap<String, String>, online_only: bool },
}

/// machine.exec_stream 请求参数：无 PTY 的纯净 stdin/stdout 字节流通道（供 MCP/LSP 等协议复用）
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct MachineExecStreamParams {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub machine: Option<String>,
    pub argv: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    #[serde(default)]
    pub merge_stderr: bool, // 默认 false，确保 stdout 保持绝对纯净的协议字节流
}

/// filesystem.upload_begin 的目标定位：统一替代旧版 terminal.put_* 与远端路径上传
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum FilesystemUploadTarget {
    /// 写入指定机器的明确路径（受 allowed_roots 白名单校验）
    Path { machine: Option<String>, path: String },
    /// 写入指定终端的旁路工作区（自动保留文件扩展名并返回落盘路径）
    TerminalStaging { terminal: String, filename: String },
}

/// 逻辑共享对象引用：用于 inbox 离线消息携带附件，或应用层跨对象引用
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct StoreRef {
    pub namespace: String, // 例如 "inbox:thr_01J..." 或 "project:website"
    pub key: String,       // 例如 "artifacts/report.png" 或 "PROJECT.md"
    pub version: u64,
    pub size_bytes: u64,
    pub sha256: String,
}

/// hello 握手请求与能力位协商（SSH 与 WebSocket 握手字段完全一致）
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct HelloParams {
    pub protocol_generation: u32, // 当前为 1
    #[serde(default)]
    pub framed: bool,             // 请求切换为 9 字节二进制分帧模式
    #[serde(default)]
    pub features: Vec<FeatureFlag>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, JsonSchema, PartialEq, Eq, Hash)]
#[serde(rename_all = "snake_case")]
pub enum FeatureFlag {
    FramedBinary,        // 9 字节头二进制多路复用（SSH & WebSocket 均支持）
    AutomaticInput,      // kind=6 自动终端查询应答帧，不重置人类静默计时
    ResizeNotifications, // 观察者模式支持 RESIZE + 权威重绘同步
    LongPoll,            // 支持基于游标的阻塞轮询（events.poll / inbox.poll）
    Idempotency,         // 支持写操作幂等键缓存
    E2eeEnvelope,        // 支持端到端加密载荷信封（SSH 经 Hub 中继与 HTTP 均支持）
    ReverseTunnel,       // 支持节点出站反向注册隧道（SSH & WebSocket 均支持）
}




```

### 2.3 CI 向后兼容守护机制

借鉴 [herdr-core/schema/README.md](https://github.com/herdrdev/herdr-core/blob/master/schema/README.md) 的发布策略，在 `sheepcote-proto` 的集成测试中内置 Schema 守卫：

* `cargo test --package sheepcote-proto schema_is_fresh`：将内存生成的 OpenRPC JSON 与 `schema/current.openrpc.json` 比对，防止代码与契约文档漂移。

* `cargo test --package sheepcote-proto schema_is_backward_compatible`：将 `current.openrpc.json` 与 `schema/released.openrpc.json` 逐字段比对，拦截任何**删除方法、删除返回值字段、新增必填入参、收窄入参类型或改变返回值类型**的破坏性变更；只有主动递增 `protocol_generation` 时才允许破坏性升级。

## 3. 9 字节二进制分帧与双栈流控实现

为保证 **SSH 管道** 与 **HTTP WebSocket** 拥有完全一致的字节级行为，两条传输栈在 Framed 模式下共用同一套 9 字节帧头（兼容 [herdr-core/schema/README.md](https://github.com/herdrdev/herdr-core/blob/master/schema/README.md)）：

```
+-------------------+------------+------------------+----------------------+
| channel (u32 LE)  | kind (u8)  | len (u32 LE)     | payload (len bytes)  |
| 4 bytes           | 1 byte     | 4 bytes          | <= 16 MiB            |
+-------------------+------------+------------------+----------------------+




```

* **Channel 0**：专用于双向 JSON-RPC 2.0 控制消息（每帧一条完整 JSON，支持并发调用与反向 RPC 中继）。

* **Channel >= 1**：专用于 `terminal.attach` PTY 字节流、`machine.exec_stream` 无 PTY 纯净流、`events.subscribe` 实时推送流、`filesystem.upload/download` 节点文件流以及 `store.stream_put/get` 共享对象流。

### 3.1 `FrameKind` 与 `tokio_util::codec` 实现

```
use bytes::{Buf, BufMut, Bytes, BytesMut};
use std::io;
use tokio_util::codec::{Decoder, Encoder};

pub const MAX_FRAME_PAYLOAD: usize = 16 * 1024 * 1024; // 16 MiB
pub const FRAME_HEADER_LEN: usize = 9;

#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrameKind {
    Data = 0,           // ch=0: JSON-RPC; ch>0: 原始终端、事件、filesystem 或 store 分块字节
    Credit = 1,         // payload: u32 LE，接收方已消费字节数
    Close = 2,          // payload: 可选 JSON 关闭原因
    Resize = 3,         // payload: u16 LE cols + u16 LE rows
    Focus = 4,          // payload: 1 byte (1=gained, 0=lost)
    Facts = 5,          // payload: JSON 显示属性
    AutomaticInput = 6, // 终端自动应答字节，不重置人类静默计时
}

impl TryFrom<u8> for FrameKind {
    type Error = io::Error;
    fn try_from(v: u8) -> Result<Self, Self::Error> {
        match v {
            0 => Ok(Self::Data),
            1 => Ok(Self::Credit),
            2 => Ok(Self::Close),
            3 => Ok(Self::Resize),
            4 => Ok(Self::Focus),
            5 => Ok(Self::Facts),
            6 => Ok(Self::AutomaticInput),
            _ => Err(io::Error::new(io::ErrorKind::InvalidData, format!("unknown frame kind: {v}"))),
        }
    }
}

#[derive(Debug, Clone)]
pub struct Frame {
    pub channel: u32,
    pub kind: FrameKind,
    pub payload: Bytes,
}

pub struct FrameCodec;

impl Decoder for FrameCodec {
    type Item = Frame;
    type Error = io::Error;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        if src.len() < FRAME_HEADER_LEN {
            return Ok(None);
        }
        let mut header = &src[..FRAME_HEADER_LEN];
        let channel = header.get_u32_le();
        let kind = FrameKind::try_from(header.get_u8())?;
        let len = header.get_u32_le() as usize;

        if len > MAX_FRAME_PAYLOAD {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "frame payload exceeds 16 MiB"));
        }
        if src.len() < FRAME_HEADER_LEN + len {
            src.reserve(FRAME_HEADER_LEN + len - src.len());
            return Ok(None);
        }

        src.advance(FRAME_HEADER_LEN);
        let payload = src.split_to(len).freeze();
        Ok(Some(Frame { channel, kind, payload }))
    }
}

impl Encoder<Frame> for FrameCodec {
    type Error = io::Error;

    fn encode(&mut self, item: Frame, dst: &mut BytesMut) -> Result<(), Self::Error> {
        if item.payload.len() > MAX_FRAME_PAYLOAD {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "frame payload exceeds 16 MiB"));
        }
        dst.reserve(FRAME_HEADER_LEN + item.payload.len());
        dst.put_u32_le(item.channel);
        dst.put_u8(item.kind as u8);
        dst.put_u32_le(item.payload.len() as u32);
        dst.put_slice(&item.payload);
        Ok(())
    }
}




```

### 3.2 应用层 `CREDIT` 流控与防阻塞机制

SSH 与 WebSocket 共享同一套 `ChannelFlowController`：

* **初始信用窗口**：每条数据通道（`terminal.attach`、`machine.exec_stream`、`filesystem.*` 或 `store.stream_*`）初始分配 `256 KiB`（`262_144` 字节）信用额度。

* **窗口补充**：接收方每消费一段字节，发送 `FrameKind::Credit`（`u32 LE`）归还信用；`RESIZE`、`CLOSE` 等控制帧不消耗信用，且始终优先于 `DATA` 帧调度。

* **区分实时终端流与可靠文件流**：

  * **`terminal.attach`（可丢弃重绘）**：待发积压超过 `4 MiB` 时清空积压，待归还信用后直接下发最新全屏权威快照（以 `CAN` 字节中止未完转义序列）。

  * **`machine.exec_stream`、`filesystem.*` 与 `store.stream_*`（可靠背压）**：严格等待 `CREDIT` 而不丢包，既保证协议帧与大文件完整性，又确保慢速流绝不阻塞 Channel 0 控制面或终端敲键。

## 4. 对等双栈传输适配层设计

### 4.1 传输无关的统一流抽象（`FrameTransport`）

为彻底消除传输层的功能差异，`sheepcote-runtime` 只依赖下面一个核心 trait。SSH 和 WebSocket 在完成各自认证与握手后，都转换为 `Box<dyn FrameTransport>` 交给同一个 `serve_framed_session` 驱动：

```
use futures::{Sink, Stream};
use sheepcote_proto::Frame;
use sheepcote_security::Principal;
use std::io;

/// 所有全双工传输（Unix Socket、SSH stdin/stdout、SSH 反向隧道、WebSocket 正向/反向隧道）的唯一抽象
pub trait FrameTransport:
    Stream<Item = Result<Frame, io::Error>> + Sink<Frame, Error = io::Error> + Send + Unpin
{
    fn transport_kind(&self) -> TransportKind;
    fn principal(&self) -> &Principal;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransportKind {
    Local,                  // Unix Socket / Named Pipe
    SshDirect,              // 正向 ssh host sheepcote connect
    SshReverseTunnel,       // 出站反向 ssh hub sheepcote tunnel-accept
    HttpRpc,                // 无状态 POST /v1/rpc（单次请求-响应适配）
    WebSocketDirect,        // 正向 WebSocket /v1/websocket
    WebSocketReverseTunnel, // 出站反向 wss://hub/v1/tunnel/{node_id}
}

/// 统一会话驱动器：SSH 与 WebSocket 100% 复用此函数，内部零传输分支
pub async fn serve_framed_session<T: FrameTransport>(
    mut transport: T,
    router: std::sync::Arc<RpcRouter>,
) -> anyhow::Result<()> {
    use futures::{SinkExt, StreamExt};

    let (out_tx, mut out_rx) = tokio::sync::mpsc::channel::<Frame>(256);
    let session = router.register_session(transport.principal().clone(), out_tx).await;

    loop {
        tokio::select! {
            inbound = transport.next() => {
                match inbound {
                    Some(Ok(frame)) => {
                        router.handle_frame(&session, frame).await;
                    }
                    Some(Err(e)) => return Err(e.into()),
                    None => break,
                }
            }
            outbound = out_rx.recv() => {
                match outbound {
                    Some(frame) => transport.send(frame).await?,
                    None => break,
                }
            }
        }
    }

    router.unregister_session(&session).await;
    Ok(())
}




```

### 4.2 SSH 与 HTTP/WebSocket 双栈对等实现对照

| 能力 | SSH 栈实现（`sheepcote-transport::ssh`） | HTTP/WebSocket 栈实现（`sheepcote-transport::http`） | 
| ----- | ----- | ----- | 
| **正向直连（Framed 全能力）** | 本地执行 `ssh <host> sheepcote connect`，通过 `hello {framed: true}` 将 `stdin/stdout` 包装为 `Framed<Io, FrameCodec>`。 | 客户端连接 `wss://<host>/v1/websocket`，通过 WebSocket Binary 帧直接喂给 `FrameCodec`，进入同一个 `serve_framed_session`。 | 
| **轻量非 Framed 交互** | 本机 Socket 或 `ssh <host> sheepcote connect` 默认以 Plain 逐行 JSON-RPC 2.0 启动，支持 `events.poll` / `inbox.poll` 轮询。 | `POST /v1/rpc` 承载单条/批量 JSON-RPC 2.0，配合 `/v1/events`（SSE）与 `/v1/inbox/poll`（Long-Poll）支持无 WebSocket 环境。 | 
| **出站反向 NAT 穿透** | 内网节点主动发起出站 `ssh <hub> sheepcote tunnel-accept --node <id>`（无需内网开放 22 端口），将出站 SSH `stdin/stdout` 升级为 Framed 通道并注册到 Hub 路由表。 | 内网节点主动发起出站 `wss://<hub>/v1/tunnel/<id>`（无需内网开放 443 端口），将出站 WebSocket 升级为 Framed 通道并注册到 Hub 路由表。 | 
| **断线重连与连接复用** | 正向复用 SSH ControlMaster（10 分钟保活）；出站反向隧道断线按 `2s → 5s → 30s` 指数退避重连。 | 客户端与出站 WebSocket 隧道均按 `2s → 5s → 30s` 指数退避重连，配合 15s 心跳与 `seq` 游标自动续传。 | 
| **自定义通道扩展** | `--via` 支持任意字节透明管道（如 `wsl.exe`、`fly ssh console`、容器 `kubectl exec -i`）。 | 标准 HTTPS 代理、Cloudflare Tunnel、Tailscale Funnel 与企业 L7 网关无缝透传。 | 

### 4.3 HTTP/WebSocket 适配器包装为 `FrameTransport` 示意（`sheepcote-transport::http`）

只需实现一个极薄的 `WebSocketFrameAdapter`，即可让 WebSocket 与 SSH 共享 100% 的 `serve_framed_session` 逻辑：

```
use axum::extract::ws::{Message, WebSocket};
use bytes::BytesMut;
use futures::{Sink, Stream};
use sheepcote_proto::{Frame, FrameCodec};
use sheepcote_security::Principal;
use std::{io, pin::Pin, task::{Context, Poll}};
use tokio_util::codec::{Decoder, Encoder};

pub struct WebSocketFrameAdapter {
    socket: WebSocket,
    codec: FrameCodec,
    read_buf: BytesMut,
    write_buf: BytesMut,
    principal: Principal,
    kind: TransportKind,
}

impl Stream for WebSocketFrameAdapter {
    type Item = Result<Frame, io::Error>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.as_mut().get_mut();
        loop {
            if let Some(frame) = this.codec.decode(&mut this.read_buf)? {
                return Poll::Ready(Some(Ok(frame)));
            }
            match Pin::new(&mut this.socket).poll_next(cx) {
                Poll::Ready(Some(Ok(Message::Binary(data)))) => {
                    this.read_buf.extend_from_slice(&data);
                }
                Poll::Ready(Some(Ok(Message::Close(_)))) | Poll::Ready(None) => {
                    return Poll::Ready(None);
                }
                Poll::Ready(Some(Ok(_))) => continue,
                Poll::Ready(Some(Err(e))) => {
                    return Poll::Ready(Some(Err(io::Error::new(io::ErrorKind::BrokenPipe, e))));
                }
                Poll::Pending => return Poll::Pending,
            }
        }
    }
}

impl Sink<Frame> for WebSocketFrameAdapter {
    type Error = io::Error;

    fn poll_ready(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Pin::new(&mut self.socket)
            .poll_ready(cx)
            .map_err(|e| io::Error::new(io::ErrorKind::BrokenPipe, e))
    }

    fn start_send(mut self: Pin<&mut Self>, item: Frame) -> Result<(), Self::Error> {
        let this = self.as_mut().get_mut();
        this.write_buf.clear();
        this.codec.encode(item, &mut this.write_buf)?;
        let bytes = this.write_buf.split().freeze();
        Pin::new(&mut this.socket)
            .start_send(Message::Binary(bytes))
            .map_err(|e| io::Error::new(io::ErrorKind::BrokenPipe, e))
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Pin::new(&mut self.socket)
            .poll_flush(cx)
            .map_err(|e| io::Error::new(io::ErrorKind::BrokenPipe, e))
    }

    fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Pin::new(&mut self.socket)
            .poll_close(cx)
            .map_err(|e| io::Error::new(io::ErrorKind::BrokenPipe, e))
    }
}




```

## 5. 核心功能模块实现规范（双栈完全一致）

### 5.1 双进程 PTY 托管与状态感知（`sheepcote-holder` + `sheepcote-runtime`）

* **Holder 进程职责**：纯同步/多线程进程，只做 5 件事——创建 PTY 并 `spawn` 子进程、持续读取 PTY 输出并保留最近 `1 MiB` 环形尾缓冲、将原始字节转发给 `core`（最多排队 `8 MiB`）、执行 `resize`/信号发送/回收僵尸进程、每 `500ms` 上报前台进程组（Linux 读 `/proc`，macOS 读 `KERN_PROCARGS2`）。

* **Core 热恢复**：计划内重启（`sheepcote update`）时，旧 `core` 持久化屏幕快照并移交 `holder` 连接；异常崩溃时，新 `core` 重放 `holder` 的 `1 MiB` 尾缓冲并微调行列尺寸触发全屏程序重绘。

* **OSC 7501 与 OSC 7577**：终端解析器拦截 `OSC 7501` 转义序列更新终端 `status`（`idle/working/done/blocked/error`）与 `turn` 计数（每次离开 `working` 递增 1）；拦截 `OSC 7577` 记录恢复命令供 `--keep` 终端异常恢复。

* **双层人机防冲突**：

  * **终端按键级（借鉴 `herdr-core`）**：单终端维护串行输入队列；Agent 调用 `terminal.send` 需等待人类停敲 `3s`，若检测到未提交草稿则最多等待 `draft_wait = 60s`；目标上报 `blocked` 时默认拒发（除非 `--force`）。

  * **异步会话级（借鉴 `myco`）**：通过 `inbox` 派发给外部会话型 Runner（如 Claude Code `--resume` / ACP）的任务，若检测到 90 秒内存在人类交互写入，则自动执行 `inbox.release` 退回队列并从 10s 起指数退避，不消耗重试次数。

### 5.2 逻辑参与者注册表（`agent.*`）与异步离线租约队列（`inbox.*`）

`agent` 与 `inbox` 协作闭环了跨机发现、1:1 委派、标签广播与离线投递，且严格保持内核零 AI 厂商耦合（借鉴 [myco/docs/architecture.md](https://github.com/chenhg5/myco/blob/main/docs/architecture.md)）：

* **轻量 `agent` 注册与连接级在线感知**：

  * 任何参与者——无论是常驻 PTY 终端、按需唤醒的本地 Runner、无终端的云端会话（如 `claude.ai`）还是普通 CI 脚本——均通过 `agent.register` 声明 `id`、`labels`、可选 `terminal` 关联与 `allow_from` 白名单。

  * 在 SSH/WebSocket Framed 长连接上注册的参与者，其在线状态与连接会话绑定（断连即自动置为 `offline` 并广播 `events`）；短连接/轮询型参与者通过 `agent.heartbeat` 续租在线状态（超时未续租则自动离线）。

  * 静态注册元数据原子落盘至 `agents/registry.json`，重启后保留身份与白名单配置，初始在线状态均为 `offline` 等待重连。

* **6 态租约消息状态机（内存索引 + Append-only WAL）**：

```
queued ──(poll 获租约)──▶ delivered ──(ack)──▶ acked ──(hold)──▶ held
                             │                   │                │
                         (租约过期)          (release 退避)        │
                             ▼                   ▼                ▼
                      重投(≤5次)/failed      delivered       reply / done / failed




```

* **1:1 投递与标签广播**：`inbox.send` 支持 `AgentTarget::Id`（精准投递到单个参与者队列，支持离线排队）或 `AgentTarget::Selector`（匹配所有符合 `match_labels` 的 `agent`，自动扇出生成共享 `thread_id` 的子任务并逐一追踪回执）。

* **离线附件交付流程**：发送方先通过 `store.stream_put_*`（或小文件 `store.put`）将附件写入 `namespace = "inbox:<thread_id>"`，获取带 `sha256` 的 `StoreRef`，再调用 `inbox.send` 将 `attachments: Vec<StoreRef>` 随任务入队。即使发送方随后关机或断网，接收方上线 `inbox.poll` 后仍可直接凭授权调用 `store.stream_get_*` 拉取并校验 SHA-256。

* **双栈统一幂等缓存（`idempotency/wal.jsonl`）**：所有带副作用的 OpenRPC 写操作（`terminal.send`、`filesystem.write`、`filesystem.edit`、`store.put`、`inbox.send`、`machine.exec`），只要携带 `idempotency_key`，无论来自 SSH 还是 HTTP，均写入内存 24 小时 `HashMap` 并追加落盘到 `idempotency/wal.jsonl`（每小时压缩一次清理过期键）；重复调用直接返回首次结果，参数哈希不一致返回 `ErrorKind::Conflict`。

* **租约续期与归档**：活跃消息全在内存优先队列中按 `lease_expires_at` 调度，状态变更先追加写入 `inbox/events.wal.jsonl` 并 `fsync` 再响应调用方；`done/failed` 终态消息在压缩时移入按日归档的 `inbox/archive/YYYY-MM-DD.jsonl`，保持活跃内存极小。

### 5.3 统一物理文件（`filesystem`）与逻辑共享存储（`store`）实现

内核明确不做 POSIX 级 FUSE 挂载，而是通过两个正交命名空间，同时覆盖“远端双手操作代码”与“跨机离线共享与交付”：

#### 1. 物理视角：`filesystem`（操作指定机器的真实 OS 路径）

* **文本原语**：

  * `filesystem.read`：支持 `offset` 与 `limit` 按行读取，单次响应上限 `8 MiB`，仅限 UTF-8 文本。

  * `filesystem.write`：先写同目录临时文件再 `rename` 原子替换，自动创建父目录。

  * `filesystem.edit`：校验每个 `old` 子串在目标文件中**恰好出现 1 次**，多组替换全部在内存中应用并校验通过后再原子落盘（all or none）。

* **对称分块二进制流**：

  * `filesystem.upload_begin/chunk/finish/abort`：支持 `FilesystemUploadTarget::Path`（写远端路径）与 `FilesystemUploadTarget::TerminalStaging`（写目标终端旁路目录并返回路径，完全替代旧版 `terminal.put_*`）。

  * `filesystem.download_begin/chunk`：补齐对称的远端二进制拉取能力，每块 ≤ `256 KiB`，受 `CREDIT` 流控并校验 SHA-256。

#### 2. 逻辑共享视角：`store`（按 `(namespace, key)` 寻址的共享对象库）

* **存储架构**：所有对象元数据以原子 JSON 文件持久化在 `store/meta/<ns_hash>/<key_hash>.json` 并在启动时加载到内存 `RwLock<BTreeMap>` 索引；对象正文统一按内容寻址（Content-Addressed）落盘于 `blobs/<sha256[0..2]>/<sha256>`，天然去重。

* **乐观并发控制与事件订阅**：

  * `store.put` / `store.delete` 支持传入 `expected_version`（版本不匹配返回 `ErrorKind::Conflict`），删除保留版本号（tombstone）防止旧写者静默复活。

  * 任何对象变更均向 `events.subscribe` 推送轻量通知（含 `namespace`、`key`、`version`，不含正文），支持按 `namespace` 前缀过滤（如 `store_namespaces: ["project:web*", "client:app"]`）。

* **大对象流式交付与 GC**：`store.stream_put_*` / `store.stream_get_*` 复用与 `filesystem` 相同的 9 字节 `FrameCodec` 分块与 `CREDIT` 流控；后台定期扫描 `ttl_expires_at` 清理过期对象，并对 `blobs/` 执行引用计数垃圾回收。

#### 3. 应用层如何基于 `store` 拼装业务语义（零协议耦合）

| 上层业务概念 | 约定 `namespace` 规则 | 典型 `key` 与调用方式 | 备注 | 
| ----- | ----- | ----- | ----- | 
| **项目上下文与共享记忆**（原 `project.*`） | `project:<project_id>` | `brief.md`、`memory/rules.json`；CLI 层的 `sheepcote project pull` 封装 `store.get` 写入本地 `PROJECT.md` | 内核完全不感知项目结构，应用层可自由演进字段 | 
| **异步任务离线附件**（原 `blob.*`） | `inbox:<thread_id>` | `attachments/<msg_id>/<filename>`；配合 `ttl_expires_at` 自动回收过期附件 | 支持发送方离线交付与接收方按需拉取 | 
| **客户端 UI 布局与状态**（原 `doc.*`） | `client:<app_name>` | `layout.json`、`sidebar.json`；使用 `store.put(expected_version)` 做多端冲突检测 | 取代独立 `doc.*` 命名空间，保持极简内核 | 

### 5.4 纯文件系统状态目录布局与崩溃恢复规范（`FilesystemBackend`）

在 `sheepcote-runtime` 中定义传输无关的 `StateBackend` trait，默认且唯一内置零依赖的 `FilesystemBackend`（未来若有超大规模多实例 Hub 需求可外挂 Postgres 实现）。状态根目录（默认 `$XDG_STATE_HOME/sheepcote/<session>/`）布局如下：

```
<state_dir>/
├── sheepcote.lock              # 启动时抢占的独占文件锁（flock / LockFileEx），严格保证单写者
├── agents/
│   └── registry.json           # 已注册逻辑参与者的静态元数据、标签与 allow_from（原子 rename 替换）
├── inbox/
│   ├── snapshot.json           # 定期压缩生成的活跃队列快照（原子 rename 替换）
│   ├── events.wal.jsonl        # 状态迁移追加日志（每行一条带 seq 与 JSON 校验的事件）
│   └── archive/
│       └── 2026-12-04.jsonl    # 已终结（done/failed）消息按日归档
├── idempotency/
│   └── wal.jsonl               # 24 小时幂等键追加日志（每小时压缩清理过期键）
├── store/
│   └── meta/
│       └── <ns_hash>/
│           └── <key_hash>.json # 单个对象的元数据（namespace/key/version/sha256/ttl/tombstone）
├── blobs/
│   └── <ab>/
│       └── <sha256>            # 内容寻址不可变对象正文（先写临时文件校验 SHA-256 再原子 rename）
├── audit/
│   └── 2026-12-04.jsonl        # 按日切分的只追加结构化审计日志
└── terminals/
    └── screens/                # 计划内重启/keep 恢复时的终端屏幕快照




```

#### 崩溃一致性与恢复铁律

1. **单写者独占锁**：进程启动第一时间对 `sheepcote.lock` 加排他锁；若锁已被占用则直接报错退出，杜绝双进程并发写导致索引错乱。

2. **严格原子落盘（Atomic Write）**：所有快照与元数据更新必须执行 `write(same_dir_tmp) → fsync(tmp) → rename(tmp, dst) → fsync(parent_dir)`；失败时保留旧文件完好无损。

3. **WAL 残行自愈**：回放 `events.wal.jsonl` 或 `idempotency/wal.jsonl` 时，若最后一行因 `SIGKILL` 或断电出现不完整 JSON（无结尾 `\n` 或反序列化失败），记录警告日志并将文件安全截断（`set_len`）至上一条完整记录末尾，保证服务永远可正常拉起。

4. **定期压缩（Compaction）**：当 `events.wal.jsonl` 超过 `16 MiB` 或累计超过 `10,000` 条记录时，将当前内存活跃态原子写入新 `snapshot.json`，再轮转清空旧 WAL。

## 6. 双栈统一安全模型与审计设计（`sheepcote-security`）

安全层采用“认证凭据按传输适配，授权与审计 100% 统一”的架构：

```
Unix Socket (SO_PEERCRED)    ──┐
SSH (公钥指纹 / 系统用户)     ──┼──▶ Principal ──▶ 统一 PolicyEngine (方法 + filesystem路径 + store命名空间 + agent allow_from + JSONL审计) ──▶ RpcRouter
HTTP/WebSocket (Bearer/mTLS) ──┘




```

| 维度 | SSH 栈（正向 / 反向） | HTTP/WebSocket 栈（正向 / 反向） | 
| ----- | ----- | ----- | 
| **认证凭据来源（Authenticator）** | 本机 `SO_PEERCRED`、SSH 公钥指纹 / 证书、或可选作用域 Token | TLS 1.3 + Bearer Token（短期/作用域 Token）或 mTLS 双向证书 | 
| **统一身份抽象（Principal）** | 映射到同一 `Principal { id, roles, allowed_methods, allowed_roots, allowed_namespaces }` | 映射到同一 `Principal { id, roles, allowed_methods, allowed_roots, allowed_namespaces }` | 
| **物理路径隔离（`filesystem.*`）** | 对所有路径执行 `canonicalize` 并强制校验位于 `allowed_roots` 内，阻断软链接与 `../` 穿越 | 与 SSH 共享同一套 `PolicyEngine` 判定代码 | 
| **逻辑共享与投递隔离（`store.*` / `agent.*`）** | 按 `store` `namespace` 前缀授 `read / write / admin` 权限；校验目标 `agent.allow_from` 白名单 | 与 SSH 共享同一套 `PolicyEngine` 判定代码 | 
| **载荷端到端加密（E2EE）** | 支持可选 X25519 + ChaCha20-Poly1305 信封（经 Hub 中继时 Hub 不可见明文） | 支持完全一致的 X25519 + ChaCha20-Poly1305 信封 | 
| **结构化审计日志** | 按日追加写入 `audit/YYYY-MM-DD.jsonl`（含 `transport = ssh_direct / ssh_reverse`） | 按日追加写入 `audit/YYYY-MM-DD.jsonl`（含 `transport = http_rpc / websocket_direct / websocket_reverse`） | 

> **默认配置便利性**：本机开发模式下可为 `LocalTransport` / 本机同账户 SSH 预置 `owner` 角色策略以保持零配置体验；但在多机/团队/公网部署中，SSH 与 HTTP 均可绑定细粒度角色策略，不存在“必须换 HTTP 才有 ACL/审计”的限制。

## 7. 分阶段工程落地路线图与对等验证矩阵

### 7.1 推荐迭代节奏

1. **阶段 1（契约、帧引擎与纯文件持久化层）**：完成 `sheepcote-proto`（8 个命名空间 OpenRPC 生成 + CI 兼容测试 + 9 字节 `FrameCodec`）、`sheepcote-security`（`Principal` + `PolicyEngine` + JSONL 审计）与 `sheepcote-runtime`（`FrameTransport` trait + `serve_framed_session` + `FilesystemBackend` 目录锁/WAL/原子落盘）。

2. **阶段 2（双进程 PTY 与 `agent` / `filesystem` / `store` / `inbox` 服务）**：完成 `sheepcote-holder`（PTY 托管 + 1 MiB 尾缓冲）与 `sheepcote-runtime` 内的 `terminal.*`（OSC 7501/7577、人机防冲突）、`agent.*`（轻量注册/心跳/标签发现）、`filesystem.*`、`store.*`（乐观锁 + 分块流 + `blobs/` 内容寻址 GC）与 `inbox.*`（1:1、标签广播与 `StoreRef` 离线附件）。

3. **阶段 3（SSH 与 HTTP/WebSocket 双适配器并行落地）**：在 `sheepcote-transport` 中同步实现 `ssh`（本机 IPC、正向 `connect`、出站反向 `tunnel-accept`）与 `http`（`POST /v1/rpc`、`WebSocketFrameAdapter`、SSE/Long-Poll、出站反向 WebSocket 隧道）子模块，从第一天起跑通双栈对等测试。

4. **阶段 4（Hub 路由、E2EE 与外围应用生态）**：补全多节点 Hub 路由转发、双栈 E2EE 载荷信封、一键入网（`join`）与 OS 服务托管（`service`）、Cron/Webhook 自动化触发器、独立的 `sheepcote-runner`（Claude/Codex/ACP 桥接），以及根包 `src/` 中的 `project` / `skill` / `mcp` / `provider` 封装、`--dry-run`、`--skill` 与 `sheepcote update` 热升级。

### 7.2 双栈对等与持久化验证矩阵（CI 强制门禁）

* **100% 双栈等价性测试（Parity Suite）**：编写一套传输无关的测试集，覆盖全部 8 个命名空间（`terminal.attach`、`machine.exec_stream` 无 PTY 纯净字节流、`agent.register/heartbeat/list`、`filesystem.edit/upload/download`、`store.put/get/stream_put/stream_get`、`inbox.send` 单发与 `selector` 广播、离线附件拉取、`events.subscribe`、出站反向隧道、ACL 拦截与审计日志），在 CI 中**参数化跑满 5 种传输通道**（`LocalTransport`、`SshDirect`、`SshReverseTunnel`、`WebSocketDirect`、`WebSocketReverseTunnel`），断言所有响应、错误码、流控行为与审计记录完全一致。

* **纯文件系统崩溃与锁测试**：验证第二个进程打开同一 `<state_dir>` 时被 `sheepcote.lock` 立即拒绝；向 `inbox/events.wal.jsonl` 与 `idempotency/wal.jsonl` 末尾人为注入半截损坏 JSON 行后重启，验证自动截断修复且之前所有状态与租约完整恢复；验证 `store` 过期对象的 `blobs/` 引用计数回收无误删。

* **离线协作与背压测试**：验证发送方经 SSH 或 WebSocket 上传附件到 `store` 并投递 `inbox.send` 后立即断线，接收方随后从另一协议栈上线仍可完整拉取并校验 SHA-256；验证长连接断开后 `agent.presence` 自动切为 `offline`；模拟慢速观察者触发 `> 4 MiB` 丢包重绘，验证 Channel 0 RPC 延迟不受影响。

* **热升级与崩溃恢复测试**：`SIGKILL` 杀掉 `core` 进程后重启，验证 `holder` 下运行的子进程 PID 不变且 `terminal.read` 可通过 1 MiB 尾缓冲恢复输出。

* **安全基线测试**：分别通过 SSH 与 HTTP 入口验证未授权拒绝、`agent.allow_from` 白名单拦截、`filesystem` 软链接/路径穿越拦截，以及 `store` 跨 `namespace` 越权读写拦截。

## 8. 应用层与外围扩展设计（零内核协议污染）

基于上述 8 个正交命名空间与 `machine.exec_stream` 通用流原语，Skill、MCP、一键入网、自动化触发、多厂商 CLI Runner 以及模型 Provider 管理均在根包应用层（`src/cli/`）或独立外围 crate 中闭环实现，内核继续保持零业务与零厂商耦合。

### 8.1 统一 Skill 管理（纯应用层闭环）

Skill 本质上是带版本号的静态文件包（`SKILL.md`、`scripts/`、`references/`、`assets/`），直接复用 `store` + `events` + `filesystem` 实现：

* **存储与版本控制（`store`）**：约定 `namespace = "skill:<name>"`，存放 `manifest.json`（版本号、兼容标签、SHA-256）与打包产物 `bundle.tar.gz`（走 `store.stream_put_*`，天然内容寻址去重并支持乐观锁升级）。

* **权限管控（`PolicyEngine`）**：直接使用 `store` 的 `namespace` 前缀 ACL，例如 `skill:*` 对普通节点与 Agent 只读，仅管理员角色具备发布权限。

* **跨机热分发（`events` + `filesystem`）**：节点守护进程订阅 `events.subscribe(store_namespaces: ["skill:*"])`；收到新版本号通知后调用 `store.stream_get_*` 拉取并校验 SHA-256，随后通过 `filesystem` 解压同步至本机各 AI CLI 的 Skills 目录。

* **CLI 命令**：在 `src/cli/skill.rs` 提供 `sheepcote skill publish / list / sync / install / show`。

### 8.2 统一 MCP 管理（三层落地与跨机安全代理）

MCP 同时涉及静态配置与动态运行时通信（stdio / Streamable HTTP），通过三层组合落地：

1. **声明式配置注册表与同步（`store` + `filesystem`）**：

   * 约定 `namespace = "mcp:registry"` 存储各 MCP Server 的声明式配置（名称、宿主 `machine`、启动命令、传输类型、角色访问策略）。**敏感密钥（API Key、数据库密码）严禁写入 `store`**，仅保留在宿主机本地环境变量或受控密钥文件中。

   * `sheepcote mcp sync` 根据当前 `Principal` 的授权范围，自动渲染本地配置文件写入各 Agent 客户端（如 `.mcp.json`）。

2. **进程保活与在线发现（`terminal` + `agent`）**：

   * 常驻型 MCP Server 可通过 `terminal.run --bg --keep --label kind=mcp` 交由 `sheepcote-holder` 保活；同时调用 `agent.register(id="mcp:<name>", labels={"kind": "mcp"})` 暴露在线状态与 `allow_from` 访问白名单。

3. **跨机零端口安全代理（`sheepcote mcp bridge`）**：

   * 任意客户端机器（甚至云端会话）只需在本地 Agent 的 MCP 配置中声明一行 stdio 桥接命令：

```
{
  "mcpServers": {
    "prod-db": {
      "command": "sheepcote",
      "args": ["mcp", "bridge", "--server", "prod-db"]
    }
  }
}



```

* `sheepcote mcp bridge` 对接本地 Agent 的标准输入输出，背后通过 **SSH 或 WebSocket 的 9 字节 Framed 通道**向宿主机发起 `machine.exec_stream`（无 PTY 污染、受 `CREDIT` 流控），将 MCP 的 JSON-RPC 请求透明转发至宿主机上的真实 MCP Server。

* **核心收益**：宿主机无需暴露任何公网端口（天然复用正向/反向双栈隧道）；凭据始终不离宿主机；`bridge` 与 Hub 网关可解析 MCP `tools/call`，统一经过 `PolicyEngine` 拦截高危工具并将调用明细写入 `audit/YYYY-MM-DD.jsonl`。

### 8.3 一键入网（Enrollment）与系统服务托管

为解决多机部署与鉴权配置门槛高的问题，在根包 `src/cli/` 中提供开箱即用的引导与服务管理命令：

* **一次性入网令牌（`sheepcote join`）**：Hub 管理员执行 `sheepcote token create --role node --ttl 15m` 生成一次性入网链接或短令牌（支持 SSH 或 HTTPS 两条通道）；新节点执行 `sheepcote join <url-or-token>` 后自动完成密钥交换、拉取节点作用域凭证、写入 `sheepcote.toml` 并建立出站反向隧道。

* **系统守护进程托管（`sheepcote service`）**：提供 `sheepcote service install / uninstall / status`，自动生成并注册平台原生用户级服务（Linux `systemd --user` 并检测/提示开启 `loginctl enable-linger`、macOS `launchd`、Windows Service），确保终端登出或重启后 `core`、`holder` 与反向隧道自动拉起。

* **零公网端口辅助启动**：Hub 启动命令支持可选 `--tunnel cloudflare|tailscale` 辅助参数，直接拉起外部隧道暴露 `/v1/websocket` 与 `/v1/rpc`，无需手配反向代理与公网 IP。

### 8.4 轻量定时调度（Cron）与 Webhook / GitHub 触发器

在 Hub 侧作为可选应用层模块运行，所有触发规则持久化在 `store` 的 `namespace = "automation:rules"` 下，核心协议零改动：

* **Cron 调度器**：按规则配置的 IANA 时区定时触发，自动构造带确定性 `idempotency_key`（如 `cron:<rule_id>:<scheduled_ts>`）的 `inbox.send` 调用，即使本地机器当时关机，任务也会在队列中等待其上线拉取。

* **Webhook / GitHub Ingress**：在 `sheepcote-transport::http` 中可选挂载 `/v1/hooks/{hook_id}` 端点，校验签名（如 GitHub `X-Hub-Signature-256` 或自定义 HMAC）后，按模板将外部事件转译为标准 `inbox.send`（支持 1:1 或 `selector` 标签广播），并全量写入 `audit/YYYY-MM-DD.jsonl`。

### 8.5 独立外挂适配层：`sheepcote-runner`（桥接无 PTY 的多厂商 CLI）

针对不常驻 PTY 的会话型 CLI（Claude Code `claude -p --output-format stream-json --resume`、Codex `codex exec --json`、各类 ACP 代理及自定义 `template`/`shell`），由独立 crate **`sheepcote-runner`** 在内核之外提供桥接（严格单向依赖 `sheepcote-proto` 与 `sheepcote-transport`，**绝不被 `sheepcote-runtime` 反向依赖**）：

* **标准协议接入**：Runner 启动后自动扫描或读取本地配置，将每个托管 Agent 通过标准 `agent.register` 注册到 Core/Hub，并通过 `inbox.poll`（SSH 或 WebSocket 均可）持续拉取任务。

* **会话恢复与防冲突**：支持 `--session-scope agent|thread` 自动维护 CLI 原生 `session_id` 并调用 `--resume` 延续上下文；拉起执行前自动探测 90 秒内是否存在人类交互写入，若存在则调用 `inbox.release` 退避重试，不消耗失败次数。

* **自动回传与上下文注入**：执行前自动将 `SHEEPCOTE_MESSAGE_ID`、`SHEEPCOTE_THREAD_ID`、`SHEEPCOTE_FROM` 等环境变量注入子进程；任务正常结束时自动调用 `inbox.reply` 回传最终输出，异常时调用 `inbox.fail` 通知发送方。

### 8.6 统一模型供应商（Provider）管理与安全分发

针对多机器、多 Agent 共享模型厂商配置与 API Key 切换的需求，在根包 `src/cli/provider.rs` 与 `sheepcote-runner` 中构建统一 Provider 管理层（内核仍保持零新增命名空间）：

* **配置存储与密文信封（`store` + E2EE）**：
  * 约定 `namespace = "provider:<profile_name>"` 存放供应商非敏感元数据（厂商类型 `anthropic` / `openai` / `google` / `openai-compatible`、Base URL、默认模型、路由标签与授权节点列表）。
  * **密钥严禁明文入库**：真实 API Key 必须使用授权目标节点的 X25519 公钥加密为 **ChaCha20-Poly1305 密文信封（Secret Envelope）** 存入 `store`，并受 `PolicyEngine` 的 `provider:*` `namespace` ACL 严格保护。
* **两种分发模式（兼顾零泄漏安全与直连兼容性）**：
  1. **代理分发模式（推荐，凭据不离宿主机）**：托管节点或 Hub 运行轻量 `sheepcote provider proxy`（兼容 OpenAI / Anthropic / Gemini 协议），经 SSH 或 WebSocket 隧道向已授权的远端节点或云端 Agent 下发**短期作用域代理 Token 与代理 Base URL**。上游真实 API Key 永不离开托管机，支持秒级吊销与按 `Principal` 统计用量。
  2. **加密下发与内存注入模式（直连兼容）**：受信任节点订阅 `events.subscribe(store_namespaces: ["provider:*"])`，拉取并解密授权给自己的 Profile；在 `sheepcote-runner` 或 `terminal.run` 启动 Agent 时优先通过**进程内存环境变量**注入（如 `ANTHROPIC_API_KEY`、`ANTHROPIC_BASE_URL`、`OPENAI_API_KEY`），尽量避免明文落盘；对强依赖配置文件的 CLI 则支持原子写入 `0600` 权限配置文件实现一键切换。
* **CLI 命令与脱敏审计**：提供 `sheepcote provider add / list / grant / revoke / sync / switch / proxy`；所有授权、拉取、切换与吊销动作全量写入 `audit/YYYY-MM-DD.jsonl`（严格脱敏，绝不记录密钥明文）。

## 9. 生产级工程约束与运行时边界

为确保 `sheepcote` 从单机原型平滑演进到多机生产环境，核心实现必须显式覆盖以下 6 项运行时边界与兜底机制：

### 9.1 Hub 多跳路由与二进制 Channel 重映射（Channel Remapping）

当客户端经 Hub 反向隧道访问远端节点的流式接口（`terminal.attach`、`machine.exec_stream`、`filesystem.upload_*`、`store.stream_*`）时，不同客户端可能各自申请相同的本地 `channel` 编号。

* **双向映射表**：Hub 转发层必须维护 `(src_conn_id, src_channel) <-> (dst_conn_id, dst_channel)` 映射，为每条跨跳流重新分配目标连接上唯一的 `dst_channel`，避免多客户端并发冲突。

* **级联释放**：任一端连接断开或发送 `FrameKind::Close` 时，Hub 必须立即向对端关联的所有通道注入 `FrameKind::Close`（`reason: "relay_disconnected"`）并回收路由条目，防止宿主机 PTY 或 `exec_stream` 句柄泄漏。

### 9.2 重启事件游标保护（`epoch_id` + `seq`）

由于内存事件序号 `seq` 在进程重启后会重新从 `1` 开始计数，所有 `events.subscribe`、`events.poll` 以及 HTTP SSE / Long-Poll 均须携带双元组 `(epoch_id, seq)`：

* 每次 `core` / Hub 启动生成全局唯一的随机 `epoch_id`（ULID/UUID）。

* 当服务端收到客户端续传请求且 `epoch_id` 与当前进程不一致时，无论 `seq` 大小一律立即返回 `missed` + 最新全量快照，彻底消除重启后因 `seq` 倒退导致的静默丢事件。

### 9.3 E2EE 与审计 / MCP 拦截的分层职责

开启可选 X25519 + ChaCha20-Poly1305 端到端加密（E2EE）时，Hub 对载荷明文不可见，因此安全职责明确分层：

* **Hub 侧**：负责传输鉴权、路由级 ACL（`agent.allow_from`）、频率限制以及元数据级审计（记录 `from`、`to`、`method`、`idempotency_key`、`sha256`）。

* **宿主机 `core` 侧**：在完成 E2EE 解密后，执行最终的 `filesystem` 路径白名单校验、MCP `tools/call` 工具级拦截以及明文参数审计。

* **公钥信任**：节点注册或首次建立 E2EE 会话时采用预置公钥或 TOFU（首次信任指纹钉扎）机制，防止被攻陷的 Hub 实施中间人公钥替换。

### 9.4 纯文件系统跨平台兼容与磁盘配额

* **Windows 原子替换**：POSIX 下 `rename` 覆盖已存在文件为原子操作，而 Windows 下标准 `rename` 在目标已存在或被占用时会失败；`FilesystemBackend` 统一通过 `tempfile::NamedTempFile::persist`（Windows 底层走 `ReplaceFileW`）保证跨平台原子落盘。

* **配额与自动轮转**：在配置文件中强制设定单 `store` `namespace` 上限、总 `blobs/` 磁盘上限及 `audit/` / `inbox/archive/` 按天保留周期（默认 30 天自动清理）；超限时返回 `ErrorKind::QuotaExceeded`，绝不将宿主机磁盘写满。

### 9.5 资源限流与半开连接清理

* **防失控 Agent 熔断**：按节点与按 `Principal` 实施硬性上限——最大并发 PTY 终端数、最大并发 `machine.exec_stream` 数、单连接最大活跃 Channel 数及单位时间 RPC 频率上限，超限返回 `ErrorKind::QuotaExceeded` 或 `ErrorKind::RateLimited`。

* **僵尸会话回收**：为解决设备休眠、断网导致的 TCP 半开连接问题，SSH 与 WebSocket Framed 通道均强制执行应用层 15 秒心跳与读超时；连续 3 个心跳窗口无响应即强制关闭会话、释放所有关联 Channel 并将该连接绑定的 `agent.presence` 自动切为 `offline`。

### 9.6 配置热重载（`sheepcote.toml`）与运行态可观测性

* **配置分层**：统一使用 `sheepcote.toml` 管理节点参数。`PolicyEngine` ACL 规则、`allowed_roots`、`draft_wait` 与配额参数支持 `SIGHUP` 或管理 RPC **不中断热重载**；监听地址与 TLS 根证书变更需计划内重启（借助 `holder` 保持下方终端存活）。

* **健康探针与指标**：通过 `system.status` RPC 及 HTTP `/healthz`（及可选 `/metrics`）暴露核心运行态指标——活跃 PTY 数、在线 `agent` 数、活跃正向/反向隧道数、待确认 `inbox` 租约数、WAL 当前体积与 `blobs/` 磁盘占用。

## 参考资料

1. [herdrdev/herdr-core — GitHub 仓库主页](https://github.com/herdrdev/herdr-core)

2. [herdr-core/schema/README.md — OpenRPC、Plain/Framed 双模与流控规范](https://github.com/herdrdev/herdr-core/blob/master/schema/README.md)

3. [herdr-core/docs/machines.md — SSH 多机与远端文件原语规范](https://github.com/herdrdev/herdr-core/blob/master/docs/machines.md)

4. [myco-ai/myco — GitHub 仓库主页](https://github.com/chenhg5/myco)

5. [myco/docs/architecture.md — Hub/Runner 架构、Lease 状态机与出站长轮询](https://github.com/chenhg5/myco/blob/main/docs/architecture.md)

6. [cotty — How herdr-core works（v0.1.22 源码剖析）](https://nowa.im/cotty/research/studies/2026-11-how-herdr-core-works/)