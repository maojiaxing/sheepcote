# Sheepcote 与 `herdr-core` OpenRPC 协议拆分独立演进设计文档

**目标仓库**：`maojiaxing/sheepcote`  
**涉及模块**：`crates/sheepcote-proto/`、`crates/sheepcote-runtime/`、`crates/sheepcote-transport/src/herdr/`、`schema/`、`src/cli/`、`tests/`  
**前置设计**：[`docs/designs/herdr_compat_transport_design.md`](./herdr_compat_transport_design.md)、[`docs/designs/rust_openrpc_dual_stack_spec.md`](./rust_openrpc_dual_stack_spec.md)  
**状态**：Implemented (v1 — 已完成全部 4 阶段落地与验证)

---

## 1. 背景与现状问题

当前 `sheepcote` 已经落地了完整的 `herdr-core` 兼容传输层（`crates/sheepcote-transport/src/herdr/`），但在 OpenRPC 契约与协议边界上，`herdr-core` 兼容协议仍与 `sheepcote` 原生协议深度耦合，存在以下四类结构性问题：

1. **原生 OpenRPC 契约与运行时被兼容别名污染**
   - `crates/sheepcote-proto/src/openrpc.rs` 与 `schema/current.openrpc.json` 中直接注册了 `server.status`（标注为 `herdr-core compatibility alias routed to system.status`）。
   - `crates/sheepcote-proto/src/methods/system.rs` 中的 `HelloParams` 保留了 `framed: Option<bool>` 兼容字段（等价于 `FeatureFlag::FramedBinary`）。
   - `crates/sheepcote-runtime/src/security.rs`、`router.rs`、`system.rs` 也在核心控制面里硬编码了 `server.status` 与 `HelloParams.framed`。

2. **`herdr` OpenRPC 文档运行时裁剪生成，与真实线协议严重漂移**
   - `crates/sheepcote-transport/src/herdr/adapter.rs` 中的 `herdr_openrpc_document()` 在运行时调用 `sheepcote_proto::generate_openrpc_document()`，通过 `rename_from(...)` 拷贝并改名原生方法的 schema，再手工拼装少量 `json!({...})` 字面量。
   - 这导致文档中的字段与 `adapter.rs` 实际在线路上收发的字段大量不符（例如 `hello`、`server.status`、`terminal.*`、`file.*`、`machine.*` 在 OpenRPC 里暴露的是 `sheepcote` 原生字段，而非 `herdr-core` 真实字段）。

3. **方法面声明不一致，且存在隐式原生透传漏洞**
   - `adapter.rs` 中 `hello` 响应宣告的 `HERDR_METHODS` 包含 **31 个**上游核心方法，而 `herdr_openrpc_document()` 导出了 **36 个**方法（多出 `exec`、`doc.delete`、`doc.list`、`events.poll`、`terminal.report_status`）。
   - `translate_request_with_shell()` 末尾存在 `_ => TranslatedRequest::Forward { kind: PendingRpcKind::Passthrough }`，允许经由 `herdr` 兼容端口隐式调用任意 `sheepcote` 原生方法，破坏两套协议的边界隔离。

4. **缺乏独立的 Schema 落盘、版本治理与向后兼容守卫**
   - `schema/` 目录目前只有 `schema/current.openrpc.json`，没有 `herdr` 协议的持久化 OpenRPC 快照，也没有针对 `herdr` 协议的 freshness 检查和 `released` 向后兼容门禁；任何 `sheepcote` 原生协议演进都可能无意间改变 `herdr_openrpc_document()` 的输出。

---

## 2. 设计目标与非目标

### 2.1 设计目标

1. **彻底净化 `sheepcote` 原生协议与运行时**
   - 从 `sheepcote-proto`、`schema/current.openrpc.json` 以及 `sheepcote-runtime` 中彻底移除 `server.status` 与 `HelloParams.framed`，统一收口到 `herdr` 适配层边界完成翻译。
2. **`schema/` 扁平双轨落盘与独立演进治理**
   - `schema/` 根目录平铺维护两套协议各自的 `current` 与 `released` 基线：
     - `sheepcote` 原生协议：`schema/current.openrpc.json` / `schema/released.openrpc.json`
     - `herdr` 兼容协议：`schema/herdr.openrpc.json` / `schema/herdr.released.openrpc.json`
   - 两套协议拥有独立版本号常量（`herdr` 与 `CARGO_PKG_VERSION` 解耦）与独立刷新开关（`UPDATE_SCHEMA=1` vs `UPDATE_HERDR_SCHEMA=1`），互不误改。
3. **单一轻量契约 Crate + 可选 Feature 裁剪**
   - `herdr` 协议契约归属在 `crates/sheepcote-proto/src/herdr/`（导出为 `sheepcote_proto::herdr`），复用 `sheepcote-proto` 既有的轻量依赖（`serde`、`serde_json`、`schemars`），不引入重型传输依赖。
   - 在 `crates/sheepcote-proto/Cargo.toml` 中通过默认开启的 feature（`default = ["herdr"]`）隔离，外部纯原生消费方可通过 `default-features = false` 在编译期彻底裁剪 `herdr` 模块。
4. **强类型 Rust DTO 作为单一真相源，同步重构 `adapter.rs` 与 `errors.rs`**
   - 在 `sheepcote_proto::herdr` 中为上游 `herdr-core` Gen 1 的 **31 个核心公开方法**及共享模型（`HerdrCoreInfo`、`HerdrTerminal`、`HerdrTerminalForeground`、`HerdrErrorKind`、`HerdrErrorData`、`HerdrEvent` 等）定义完整的 `serde` + `schemars` 强类型 DTO。
   - `schema/herdr.openrpc.json`、`hello.methods` 与 `rpc.discover` / `sheepcote herdr-schema` 全部由 `sheepcote_proto::herdr` 单一注册表派生，不再依赖 `sheepcote_proto::generate_openrpc_document()`。
   - 重构 `crates/sheepcote-transport/src/herdr/adapter.rs` 与 `errors.rs` 使用强类型 DTO 进行请求反序列化、向原生 `sheepcote_proto::methods::*` 的类型转换以及响应/事件/错误序列化。
5. **严格的协议边界与受控的内部兼容**
   - 公开契约（`schema/herdr.openrpc.json` 与 `hello.methods`）严格收敛为上游 `herdr-core` Gen 1 的 **31 个核心方法**。
   - `adapter.rs` 内部保留 5 个已有扩展方法（`exec`、`doc.delete`、`doc.list`、`events.poll`、`terminal.report_status`）的非公开兼容分支（不暴露至 OpenRPC Schema 与 `hello.methods`），保障既有测试与客户端兼容。
   - 移除 `_ => Passthrough`，所有未声明方法统一返回 JSON-RPC `-32601 Method not found`（`template.*` 继续返回 `not_supported`）。

### 2.2 非目标（Non-Goals）

- **不拆分 9 字节二进制帧层**：`crates/sheepcote-proto/src/frame.rs`（含 `FrameCodec`、`FrameKind`、`FactsPayload` 及其 `cell`/`fg`/`bg`/`cursor` 等兼容字段与 serde 别名）继续由两套协议共用，避免在二进制热路径引入额外反序列化与重编码开销。
- **不新增独立 workspace crate**：保持 6 个现有内部 crate 拓扑不变，通过 `sheepcote-proto` 内模块 + feature gate 实现逻辑与编译期隔离。
- **本次不冻结 `released` 基线文件**：不提交 `schema/released.openrpc.json` 或 `schema/herdr.released.openrpc.json`；守卫测试保留“文件不存在时跳过、冻结后强制生效”机制（同时保留自检与破坏性变更负向单测）。
- **不改动 HTTP/WS/SSE 与内嵌 `russh` 传输栈行为**：原生传输层仅随原生协议移除 `server.status` / `HelloParams.framed` 残留。

---

## 3. 整体架构与模块划分

### 3.1 协议分层与依赖关系

```mermaid
flowchart TB
    subgraph Proto["crates/sheepcote-proto (轻量契约层)"]
        NativeProto["native: methods/* + openrpc.rs<br/>generate_openrpc_document()"]
        SharedFrame["shared: frame.rs + rpc.rs<br/>9B FrameCodec / FactsPayload / JSON-RPC 2.0"]
        HerdrProto["herdr (default feature = 'herdr'):<br/>herdr/types.rs + herdr/methods.rs + herdr/openrpc.rs<br/>generate_herdr_openrpc_document()"]
        CompatEngine["shared guard: openrpc::schema_is_backward_compatible()"]

        NativeProto --> SharedFrame
        HerdrProto --> SharedFrame
        NativeProto --> CompatEngine
        HerdrProto --> CompatEngine
    end

    subgraph SchemaDir["schema/ (扁平双轨契约快照)"]
        NativeCur["current.openrpc.json<br/>(UPDATE_SCHEMA=1)"]
        NativeRel["released.openrpc.json<br/>(冻结后校验)"]
        HerdrCur["herdr.openrpc.json<br/>(UPDATE_HERDR_SCHEMA=1)"]
        HerdrRel["herdr.released.openrpc.json<br/>(冻结后校验)"]
    end

    subgraph RuntimeAndTransport["运行时与传输层"]
        Runtime["sheepcote-runtime<br/>仅认领原生方法 (system.status / FramedBinary)"]
        HerdrAdapter["sheepcote-transport/src/herdr/<br/>adapter.rs + errors.rs (强类型 DTO 双向翻译)"]
        Cli["src/cli/{schema.rs, herdr.rs}<br/>sheepcote schema / herdr-schema"]
    end

    NativeProto -.->|"freshness & compat guard"| NativeCur
    NativeCur -.-> NativeRel
    HerdrProto -.->|"freshness & compat guard"| HerdrCur
    HerdrCur -.-> HerdrRel

    Runtime --> NativeProto
    HerdrAdapter --> HerdrProto
    HerdrAdapter --> NativeProto
    HerdrAdapter -->|"纯原生 RpcRequest / RpcResponse"| Runtime
    Cli --> NativeProto
    Cli --> HerdrProto
```

### 3.2 `crates/sheepcote-proto` 目录与 Feature 结构

`crates/sheepcote-proto/Cargo.toml` 新增可选 feature：

```toml
[features]
default = ["herdr"]
herdr = []
```

`crates/sheepcote-proto/src/` 模块组织：

```text
crates/sheepcote-proto/src/
├── lib.rs                 # 导出原生符号；#[cfg(feature = "herdr")] pub mod herdr;
├── frame.rs               # 共用 9B 二进制帧编解码（保持不变）
├── rpc.rs                 # 共用 JSON-RPC 2.0 编解码与 ErrorKind
├── openrpc.rs             # 原生 OpenRPC 生成器 + 共用 schema_is_backward_compatible()
├── methods/               # 原生 8 大命名空间 DTO（移除 server.status / HelloParams.framed）
│   └── ...
└── herdr/                 # [cfg(feature = "herdr")] 独立 herdr-core Gen 1 协议契约
    ├── mod.rs             # 协议版本常量、统一导出
    ├── types.rs           # 共享组件 DTO：HerdrCoreInfo, HerdrTerminal, HerdrEvent, HerdrErrorKind 等
    ├── methods.rs         # 31 个公开核心方法 + 5 个内部兼容方法的强类型 Params/Result DTO
    └── openrpc.rs         # 独立 OpenRPC 1.2.6 文档生成器与 HERDR_PUBLIC_METHODS 派生
```

### 3.3 `schema/` 目录布局

```text
schema/
├── current.openrpc.json          # sheepcote 原生协议当前快照（63 个方法，无 server.status）
├── released.openrpc.json         # [未来冻结] sheepcote 原生协议上一正式版基线
├── herdr.openrpc.json            # herdr-core Gen 1 兼容协议当前快照（31 个公开核心方法 + 独立 components）
└── herdr.released.openrpc.json   # [未来冻结] herdr 兼容协议上一正式版基线
```

---

## 4. `sheepcote` 原生协议与 Runtime 清理清单

彻底清除原生控制面中的 `herdr-core` 兼容残留：

| 文件位置 | 变更内容 |
| :--- | :--- |
| `crates/sheepcote-proto/src/openrpc.rs` | 移除 `server.status` 的 `MethodDescriptor` 注册；更新文档注释（63 个原生方法 = 8 大内核命名空间 + `rpc.discover`）。 |
| `crates/sheepcote-proto/src/methods/system.rs` | 移除 `HelloParams.framed: Option<bool>` 字段及 `herdr-core` 注释；`HelloParams::wants_framed()` 仅检查 `FeatureFlag::FramedBinary`；更新 `StatusParams` 注释移除 `server.status` 引用。 |
| `crates/sheepcote-runtime/src/security.rs` | 从 `BASELINE_METHODS` 移除 `"server.status"`。 |
| `crates/sheepcote-runtime/src/services/router.rs` | 两处 `"system.status" \| "server.status"` 分发改为仅匹配 `"system.status"`。 |
| `crates/sheepcote-runtime/src/services/system.rs` | 更新模块注释，移除 `server.status` 与 `framed` 别名说明（`handle_hello` 仍通过 `params.wants_framed()` 检查 `FeatureFlag::FramedBinary`）。 |
| `schema/current.openrpc.json` | 通过 `UPDATE_SCHEMA=1` 重新生成，移除 `server.status` 方法与 `HelloParams.framed` 属性。 |
| `crates/sheepcote-proto/tests/schema_guard.rs` | 拆离原 `herdr_core_compat_aliases_and_open_enums`：原生测试断言 `current.openrpc.json` **不包含** `server.status` 且 `HelloParams` 仅通过 `FeatureFlag::FramedBinary` 协商；`herdr` 兼容断言迁移至独立 `herdr` 测试组。 |
| `crates/sheepcote-runtime/tests/runtime_coverage.rs` | 将 `server.status` 与 `{"framed": true}` 测试用例更新为 `system.status` 与 `{"features": ["framed_binary"]}`，并补充断言原生端口调用 `server.status` 返回错误。 |
| `tests/common/stub_services.rs`、`tests/parity_stage2_stub.rs`、`tests/parity_suite.rs` | 原生双栈测试与 stub 统一改为调用 `system.status` 与 `features: ["framed_binary"]`。 |

> **保留项**：`crates/sheepcote-proto/src/frame.rs`（含 `FactsPayload` 的 `cell` 与 serde aliases）保持不变。

---

## 5. `sheepcote_proto::herdr` 强类型契约建模

### 5.1 独立版本标识与 OpenRPC 元信息

`herdr` 协议在 `crates/sheepcote-proto/src/herdr/mod.rs` 维护独立版本常量，与 `CARGO_PKG_VERSION` 彻底解耦：

```rust
/// herdr-core wire protocol generation (negotiated in `hello`).
pub const HERDR_PROTOCOL_GENERATION: u32 = 1;

/// Independent semantic version of the herdr-core compatible OpenRPC contract.
pub const HERDR_SCHEMA_VERSION: &str = "1.0.0";

/// Feature flags advertised in `herdr-core` Generation 1 `hello` responses.
pub const HERDR_FEATURES: &[&str] = &[
    "framed",
    "attach",
    "events",
    "status",
    "shell",
    "resize_notifications",
    "automatic_input",
    "put_chunks",
];
```

`schema/herdr.openrpc.json` 顶层元信息：
- `"openrpc": "1.2.6"`
- `"info.title": "sheepcote herdr-core Compatible OpenRPC API"`
- `"info.version": HERDR_SCHEMA_VERSION`（`"1.0.0"`，独立演进）
- `"info.description": "Independent herdr-core Generation 1 compatible wire contract backed by sheepcote"`

### 5.2 共享组件模型（导出至 `components.schemas`）

`schema/herdr.openrpc.json` 的 `components.schemas` 导出以下独立共享模型，与原生 `components.schemas` 完全独立：

| Schema 名称 | Rust 类型 | 用途与关键字段 |
| :--- | :--- | :--- |
| `HerdrCoreInfo` | `herdr::types::HerdrCoreInfo` | `{ id: String, name: String }`，用于 `hello` 与 `server.status` |
| `HerdrTerminal` | `herdr::types::HerdrTerminal` | 完整 `herdr-core` 终端记录：`address`, `terminal_id`, `id`, `name`, `argv`, `cwd`, `cols`, `rows`, `state`, `screen`, `created_ms`, `finished_ms`, `exit_code`, `signal`, `reason`, `pid`, `labels`, `status`, `status_ms`, `reported`, `turn`, `records`, `title`, `identity`, `keep`, `rm`, `notify`, `die_with_parent`, `parent`, `template`, `foreground`（及可选 `ok` 用于 `terminal.kill` 兼容响应） |
| `HerdrTerminalStatus` | `herdr::types::HerdrTerminalStatus` | `{ state: String }`（`idle`/`working`/`done`/`blocked`/`error`） |
| `HerdrTerminalForeground` | `herdr::types::HerdrTerminalForeground` | `{ pid: u32, name: String, argv: Vec<String>, cwd: String }` |
| `HerdrErrorKind` | `herdr::types::HerdrErrorKind` | 开放错误分类枚举：`not_found`, `conflict`, `invalid_params`, `invalid_state`, `not_supported`, `busy`, `blocked`, `forbidden`, `unauthorized`, `quota_exceeded`, `rate_limited`, `unavailable`, `internal`, `Unknown(String)` |
| `HerdrErrorData` | `herdr::types::HerdrErrorData` | `{ kind: HerdrErrorKind, hint: String, retryable: bool, retry_after_ms?: u64, current_version?: u64, details?: Value }` |
| `HerdrEvent` | `herdr::types::HerdrEvent` | 内部带标签（`#[serde(tag = "type", rename_all = "snake_case")]`）或信封结构体，覆盖全部事件流变体：`doc`、`status`、`foreground`、`finished`、`missed`（统一承载 `seq`、`terminal?`、`data`） |

### 5.3 31 个公开核心方法注册表（单一真相源）

`herdr_method_descriptors() -> Vec<MethodDescriptor>` 严格包含以下 **31 个**上游 `herdr-core` Gen 1 核心方法；`herdr_public_method_names()`（用于 `hello` 响应的 `methods` 数组）直接从此函数派生，彻底消除方法列表漂移：

| # | 方法名 | Params DTO | Result DTO | 关键 `#[serde(alias)]` / 线协议语义说明 |
| :-: | :--- | :--- | :--- | :--- |
| 1 | `hello` | `HerdrHelloParams` | `HerdrHelloResult` | 入参：`framed?`, `features?`, `client_name?`, `protocol_generation?`；出参：`generation`, `version`, `core`, `framed`, `methods`, `features`, `server`, `epoch_id`, `keeps_running_after_logout`, `logout_linger_user` |
| 2 | `server.status` | `HerdrEmptyParams` | `HerdrServerStatusResult` | 出参：`core`, `version`, `pid`, `uptime_ms`, `holder`, `holders`, `installed_by`, `keeps_running_after_logout`, `logout_linger_user`, `live`, `finished`（保留 `role`/`uptime_s`/`active_*` 兼容字段） |
| 3 | `rpc.discover` | `HerdrEmptyParams` | `serde_json::Value` | 直接返回 `generate_herdr_openrpc_document()` |
| 4 | `templates.list` | `HerdrEmptyParams` | `HerdrTemplatesListResult` | 出参：`{ templates: Vec<Value> }`（本地直接返回空数组） |
| 5 | `terminal.run` | `HerdrTerminalRunParams` | `HerdrTerminal` | 入参：`argv?`（alias `cmd`/`command`，支持字符串或数组）、`line?`、`cwd?`、`env?`、`size?: { cols, rows }`、`cols?`、`rows?`、`labels?`、`on?`（alias `machine`） |
| 6 | `terminal.list` | `HerdrTerminalListParams` | `HerdrTerminalListResult` | 入参：`on?`（alias `machine`）；出参：`terminals`, `hidden_finished`, `machines`, `items` |
| 7 | `terminal.get` | `HerdrTerminalTargetParams` | `HerdrTerminal` | 入参：`terminal`（alias `terminal_id`/`target`/`id`，支持 `<machine>/<tid>` 复合格式）、`on?`（alias `machine`） |
| 8 | `terminal.kill` | `HerdrTerminalTargetParams` | `HerdrTerminal` | 入参同上；出参为 `state = "finished"`, `reason = "killed"`, `signal = 9`, `ok = true` 的 `HerdrTerminal` |
| 9 | `terminal.rm` | `HerdrTerminalTargetParams` | `HerdrTerminalRmResult` | 入参同上；出参：`{ removed: String }`（目标不存在时幂等返回） |
| 10 | `terminal.keep` | `HerdrTerminalKeepParams` | `HerdrTerminal` | 入参：target + `keep: bool` |
| 11 | `terminal.label` | `HerdrTerminalLabelParams` | `HerdrTerminal` | 入参：target + `labels: BTreeMap<String, String>` |
| 12 | `terminal.read` | `HerdrTerminalReadParams` | `HerdrTerminalReadResult` | 入参：target + `lines?`（alias `last_lines`，`0` 表示仅读当前屏）；出参：`text`, `complete`, `how`, `why` |
| 13 | `terminal.attach` | `HerdrTerminalAttachParams` | `HerdrTerminalAttachResult` | 仅 Framed 模式；入参：target + `observe?` / `readonly?` + `cols?` / `rows?`；出参：`channel`, `terminal`, `resize_notifications`, `automatic_input` |
| 14 | `terminal.send` | `HerdrTerminalSendParams` | `HerdrTerminalSendResult` | 入参：target + `text`（alias `input`/`data`，自动补 `\r`）+ `force?` / `conflict_mode?`；出参：`turn`, `status`, `started`, `accepted` |
| 15 | `terminal.wait` | `HerdrTerminalWaitParams` | `HerdrTerminalWaitResult` | 入参：target + `timeout?`（秒，float）/ `timeout_s?` / `timeout_ms?` + `until?`（字符串或结构化谓词）+ `output?`；出参：`terminal`, `ended`, `reason`, `turn`, `status`, `children`, `matched`, `timed_out` |
| 16 | `terminal.keys` | `HerdrTerminalKeysParams` | `HerdrTerminalKeysResult` | 入参：target + `keys: Vec<String>`（键名归一化）；出参：`turn`, `status`, `sent` |
| 17 | `terminal.interrupt` | `HerdrTerminalTargetParams` | `HerdrTerminalInterruptResult` | 出参：`outcome`, `key`, `ok` |
| 18 | `terminal.put_begin` | `HerdrTerminalPutBeginParams` | `HerdrTerminalPutBeginResult` | 仅 Framed 模式；入参：target + `name`（alias `filename`）+ `bytes?`（alias `size`/`expected_size_bytes`）+ `transfer?`；出参：`transfer`, `upload_id` |
| 19 | `terminal.put_chunk` | `HerdrTerminalPutChunkParams` | `HerdrTerminalPutChunkResult` | 仅 Framed 模式；入参：`transfer`（alias `upload_id`）+ `data?`（alias `data_b64`/`chunk`）/ `text?` + `offset?`；出参：`bytes`, `ok` |
| 20 | `terminal.put_finish` | `HerdrTerminalPutTransferParams` | `HerdrTerminalPutFinishResult` | 仅 Framed 模式；入参：`transfer`（alias `upload_id`）；出参：`path`, `bytes`, `bytes_written`, `sha256` |
| 21 | `terminal.put_abort` | `HerdrTerminalPutTransferParams` | `HerdrTerminalPutAbortResult` | 仅 Framed 模式；入参：`transfer`（alias `upload_id`）；出参：`aborted` |
| 22 | `machine.exec` | `HerdrMachineExecParams` | `HerdrMachineExecResult` | 入参：`on?`（alias `machine`）+ `argv`/`cmd`/`command`/`line` + `cwd?` + `timeout?`/`timeout_ms?` + `env?`；出参：`code`, `signal`, `stdout`（b64）, `stderr`（b64）, `truncated`, `timed_out`, `ms` |
| 23 | `machine.add` | `HerdrMachineAddParams` | `HerdrMachineRecord` | 入参：`name`（alias `machine_id`/`id`）+ `via?`（字符串数组）/ `via_command?`（alias `command`）+ `via_args?` |
| 24 | `machine.list` | `HerdrEmptyParams` | `HerdrMachineListResult` | 出参：`machines`, `items`（每项含 `name`/`machine_id`, `state`, `online` 等） |
| 25 | `machine.remove` | `HerdrMachineRemoveParams` | `HerdrMachineRemoveResult` | 入参：`name`（alias `machine_id`/`machine`/`id`）；出参：`removed` |
| 26 | `file.read` | `HerdrFileReadParams` | `HerdrFileReadResult` | 入参：`on?`（alias `machine`）+ `path` + `cwd?` + `offset?`（1-based 行号）+ `limit?`；出参：`text`, `content`, `first`, `last`, `lines`, `content_b64`, `size_bytes`, `truncated` |
| 27 | `file.write` | `HerdrFileWriteParams` | `HerdrFileWriteResult` | 入参：`on?` + `path` + `cwd?` + `data?`（alias `content_b64`）/ `content?`（alias `content_utf8`）+ `create_parents?`；出参：`path`, `bytes`, `bytes_written`, `sha256` |
| 28 | `file.edit` | `HerdrFileEditParams` | `HerdrFileEditResult` | 入参：`on?` + `path` + `cwd?` + `edits?: Vec<{ old/old_text, new/new_text }>` 或单次简写 `old`/`new`；出参：`path`, `bytes`, `replacements` |
| 29 | `doc.get` | `HerdrDocGetParams` | `HerdrDocGetResult` | 入参：`name`（alias `key`）+ `on?`；出参：`{ value: Value, version: u64 }`（未写入返回 `null, 0`） |
| 30 | `doc.set` | `HerdrDocSetParams` | `HerdrDocSetResult` | 入参：`name`（alias `key`）+ `value: Value` + `version?`（alias `expected_version`）+ `on?`；出参：`{ version: u64, ok: bool }` |
| 31 | `events.subscribe` | `HerdrEventsSubscribeParams` | `HerdrEventsSubscribeResult` | 仅 Framed 模式；入参：`docs?: Vec<String>`、`cursor?`、`scopes?`；出参：`channel`, `seq`, `terminals`, `subscribed` |

### 5.4 非公开内部兼容方法（仅 `adapter.rs` 内部受理）

以下 5 个扩展方法及少量历史方法名别名**不注册**到 `herdr_method_descriptors()`（因此不出现在 `schema/herdr.openrpc.json` 与 `hello.methods`），但在 `sheepcote_proto::herdr::methods` 中同样具备内部强类型 DTO，供 `adapter.rs` 强类型受理，保证现有 `tests/herdr_compat.rs` 与兼容客户端无缝工作：

- **非公开扩展方法（5 个）**：
  1. `exec` → 映射至原生 `machine.exec`（出参解码为 UTF-8 `stdout`/`stderr` + `exit_code`）
  2. `doc.delete` → 映射至原生 `store.put`（写入 `"null"` 保持单调版本）
  3. `doc.list` → 映射至原生 `store.list`（限定 `namespace = "herdr_doc"`）
  4. `events.poll` → 映射至原生 `events.poll`（并将返回事件转换为 `HerdrEvent`）
  5. `terminal.report_status` → 映射至原生 `terminal.report_status`
- **非公开方法名别名**：
  - `system.hello` → 按 `hello` 受理
  - `system.status` → 按 `server.status` 受理
  - `machine.rm` → 按 `machine.remove` 受理
- **严格边界收口**：
  - `template.*` → 本地返回 `HerdrErrorKind::NotSupported`（`-32601`）
  - 其余任何未声明方法（例如 `agent.*`、`inbox.*`、`store.*`、`system.inspect` 等原生方法）→ **不再透传**，本地直接返回 JSON-RPC `-32601 Method not found`（`data.kind = "not_supported"` 或 `"method_not_found"`，见第 6.3 节）。

---

## 6. `adapter.rs` 与 `errors.rs` 强类型重构设计

### 6.1 请求翻译路径（Inbound Typed Deserialization）

改造前，`translate_request_with_shell()` 直接操作 `serde_json::Map<String, Value>`，大量手写 `params_obj.remove(...)` / `or_else(...)`。

改造后的数据流：

```text
Inbound RpcRequest (method, params: Value)
  │
  ├─► 按 method 分发
  ├─► serde_json::from_value::<Herdr*Params>(params)
  │       └─ 反序列化失败 -> invalid_params_response(&id, err.to_string())
  ├─► 领域归一化辅助函数（纯函数，无 Value 杂糅）：
  │       • resolve_target(&target, &on) -> (Option<String>, String)   // 拆分 <machine>/<tid>
  │       • resolve_argv(&cmd_or_argv, &line, default_shell) -> Result<Vec<String>>
  │       • normalize_cwd(cwd) / resolve_file_path(path, cwd)          // ~ 展开与相对路径
  │       • normalize_key_name(key)                                    // 按键名归一
  ├─► 构造强类型 sheepcote_proto::methods::*Params
  │       • hello -> HelloParams { client_name, protocol_generation, features }
  │           (若 herdr 请求 framed: true，显式注入 FeatureFlag::FramedBinary；并过滤 ExecStderrFrame)
  │       • server.status -> 路由至原生 "system.status"（不再发 "server.status"！）
  └─► RpcRequest::new(id, native_method, serde_json::to_value(native_params)?)
```

**关键兼容性注意**：
- 对于支持多种形态的字段（如 `HerdrArgv` 支持 `String` 或 `Vec<String>`，`HerdrWaitUntil` 支持字符串 `"exited"` / `"done"` 或结构化 `WaitPredicate` 对象），使用 `#[serde(untagged)]` 枚举建模，既能让 `schemars` 自动生成准确的 `anyOf` Schema，又能让 `serde` 一步反序列化完成。
- 对于 `params` 为 `Value::Null` 的空参请求，统一规范为 `json!({})` 后再反序列化为带 `#[serde(default)]` 的 `Herdr*Params`。

### 6.2 响应与事件翻译路径（Outbound Typed Serialization）

- `translate_response()` 对 `HubRuntime` 返回的 `resp.result` 先反序列化为原生强类型（如 `HelloResult`、`StatusResult`、`TerminalRecord`、`TerminalListResult`、`FilesystemReadResult`、`StoreGetResult` 等），再构造对应的 `Herdr*Result` 结构体并序列化输出。
- `HerdrConnectionState::known_terminals` 从 `HashMap<String, Value>` 升级为 `HashMap<String, HerdrTerminal>`，消除运行时动态字段插入。
- `translate_event_to_herdr_line()` 与 `translate_event_payload()` 直接构造 `HerdrEvent` 强类型枚举并序列化为 NDJSON 行 / JSON 值。

### 6.3 错误模型统一（`errors.rs`）

- `crates/sheepcote-transport/src/herdr/errors.rs` 移除重复的字符串硬编码，直接依赖 `sheepcote_proto::herdr::types::{HerdrErrorKind, HerdrErrorData}`：
  - 提供 `From<&ErrorKind> for HerdrErrorKind` 映射（其中 `ErrorKind::UnsupportedMode => HerdrErrorKind::InvalidState`）。
  - 新增 `method_not_found_response(id, method)` 用于未声明方法（移除 `_ => Passthrough` 后的兜底返回，JSON-RPC 标准错误码 `-32601`）。
  - `normalize_rpc_error()` 直接构建 `HerdrErrorData` 并序列化，保证错误信封结构与 `schema/herdr.openrpc.json` 的 `components.schemas.HerdrErrorData` 100% 一致。

### 6.4 CLI 与 `rpc.discover` 对接

- `crates/sheepcote-transport/src/herdr/adapter.rs` 删除 180 行手工拼接的 `herdr_openrpc_document()` 实现，改为直接 re-export `sheepcote_proto::herdr::generate_herdr_openrpc_document as herdr_openrpc_document`（保持对外公共 API 兼容）。
- `src/cli/herdr.rs`（`sheepcote herdr-schema`）与 `herdr` socket 的 `rpc.discover` 自动输出与 `schema/herdr.openrpc.json` 逐字节一致的文档。

---

## 7. 独立演进治理、Schema Guard 与 CI 验证

### 7.1 `schema_guard.rs` 双轨守卫设计

在 `crates/sheepcote-proto/tests/schema_guard.rs` 中独立维护两套守卫：

1. **原生协议守卫（始终编译运行）**
   - `schema_is_fresh`：比对 `generate_openrpc_document()` 与 `schema/current.openrpc.json`；仅当 `UPDATE_SCHEMA=1` 时覆写 `schema/current.openrpc.json`。
   - `schema_backward_compatibility_guard`：校验 `schema/released.openrpc.json`（存在时）与当前原生文档的向后兼容性，并保留破坏性变更拦截负向测试。
   - `native_schema_excludes_herdr_compat`：断言 `current.openrpc.json` **不含** `server.status` 方法，且 `system.hello` 入参 schema **不含** `framed` 字段。

2. **`herdr` 协议守卫（`#[cfg(feature = "herdr")]`）**
   - `herdr_schema_is_fresh`：比对 `sheepcote_proto::herdr::generate_herdr_openrpc_document()` 与 `schema/herdr.openrpc.json`；仅当 `UPDATE_HERDR_SCHEMA=1` 时覆写 `schema/herdr.openrpc.json`。
   - `herdr_schema_backward_compatibility_guard`：复用 `schema_is_backward_compatible`，校验 `schema/herdr.released.openrpc.json`（存在时）与当前 `herdr` 文档的向后兼容性，并包含自检与删方法/新增必填字段/删响应字段的负向测试。
   - `herdr_schema_matches_public_methods_and_components`：
     - 断言 `herdr.openrpc.json` 精确包含 **31 个**公开核心方法，且与 `herdr_public_method_names()` 完全一一对应；
     - 断言不包含那 5 个非公开内部兼容方法（`exec`、`doc.delete`、`doc.list`、`events.poll`、`terminal.report_status`）和原生专有方法（`agent.*`/`inbox.*`/`store.*`/`system.*`）；
     - 断言 `info.version == HERDR_SCHEMA_VERSION` 且 `components.schemas` 包含 `HerdrCoreInfo`、`HerdrTerminal`、`HerdrTerminalStatus`、`HerdrTerminalForeground`、`HerdrErrorKind`、`HerdrErrorData`、`HerdrEvent`。
   - `herdr_dto_serde_roundtrip_and_aliases`：覆盖关键 DTO 别名反序列化（如 `terminal`/`id`/`terminal_id`、`on`/`machine`、`cmd`/`argv`/`line`、`old`/`old_text`、`transfer`/`upload_id`）及 `HerdrErrorKind`/`HerdrEvent` 往返测试，确保 `sheepcote-proto` 覆盖率保持远高于 CI 的 `85%` 门禁。

### 7.2 CI 检查项

`.github/workflows/ci.yml` 中 `lint-and-schema` 作业补充一条 feature 裁剪编译校验：

```yaml
- run: cargo check --package sheepcote-proto --no-default-features
- run: cargo test --package sheepcote-proto --test schema_guard
```

- 现有 `coverage` 作业已覆盖 `--package sheepcote-proto --package sheepcote-storage --package sheepcote-runtime --fail-under-lines 85 --fail-under-regions 85`，新增的 `sheepcote_proto::herdr` 会自动纳入覆盖率门禁检查。
- 现有 `test-matrix` 建议补充 `cargo test --test herdr_compat`（或保持在本地与 CI 全量集成验证中执行）。

---

## 8. 分阶段实施计划与验收标准

### 实施阶段

1. **Stage 1：构建 `sheepcote_proto::herdr` 强类型契约与双轨守卫**
   - 更新 `crates/sheepcote-proto/Cargo.toml` 添加 `default = ["herdr"]`。
   - 新建 `crates/sheepcote-proto/src/herdr/{mod.rs, types.rs, methods.rs, openrpc.rs}`。
   - 清理 `crates/sheepcote-proto/src/{openrpc.rs, methods/system.rs}` 中的 `server.status` 与 `HelloParams.framed`。
   - 更新 `crates/sheepcote-proto/tests/schema_guard.rs`，运行 `UPDATE_SCHEMA=1` 与 `UPDATE_HERDR_SCHEMA=1` 分别生成 `schema/current.openrpc.json` 和 `schema/herdr.openrpc.json`。

2. **Stage 2：清理 `sheepcote-runtime` 与原生测试套件**
   - 清理 `crates/sheepcote-runtime/src/{security.rs, services/router.rs, services/system.rs}`。
   - 同步更新 `crates/sheepcote-runtime/tests/runtime_coverage.rs`、`tests/common/stub_services.rs`、`tests/parity_stage2_stub.rs`、`tests/parity_suite.rs`。

3. **Stage 3：同步重构 `crates/sheepcote-transport/src/herdr/{adapter.rs, errors.rs}`**
   - `adapter.rs` 全面切换至 `sheepcote_proto::herdr` 强类型 DTO，移除 `_ => Passthrough`，保留 5 个非公开内部兼容方法分支。
   - `errors.rs` 切换至 `HerdrErrorKind` / `HerdrErrorData`，补充 `method_not_found_response`。
   - 移除旧 `herdr_openrpc_document()` 手工拼接代码，改为透出 `sheepcote_proto::herdr::generate_herdr_openrpc_document()`。
   - 更新 `crates/sheepcote-transport/src/herdr/adapter.rs` 单元测试与 `tests/herdr_compat.rs`（补充未知原生方法被 `-32601` 拒绝、以及 `rpc.discover` 严格返回 31 个核心方法的断言）。

4. **Stage 4：CI 与设计文档同步**
   - 更新 `.github/workflows/ci.yml` 增加 `--no-default-features` 检查。
   - 同步更新 `docs/designs/sheepcote_runtime.md`、`docs/designs/herdr_compat_transport_design.md` 中对 `server.status` / `HelloParams.framed` 与 OpenRPC 位置的交叉引用说明。

### 验收标准

- `cargo fmt --all -- --check` 通过。
- `cargo clippy --workspace --all-targets -- -D warnings` 通过。
- `cargo check --package sheepcote-proto --no-default-features` 通过。
- `cargo test --package sheepcote-proto --test schema_guard` 通过（且 `schema/current.openrpc.json` 与 `schema/herdr.openrpc.json` 均为最新状态）。
- `cargo test --workspace --lib`、`cargo test --test herdr_compat`、`cargo test --test parity_stage2_stub`、`cargo test --test parity_suite`、`cargo test --package sheepcote-runtime --test runtime_coverage` 全部通过。
- `sheepcote-proto` / `sheepcote-runtime` 覆盖率满足 CI `>= 85%` 门禁。
