# Sheepcote Runtime VT 引擎迁移至 `libghostty-vt` 设计文档

**目标仓库**：`maojiaxing/sheepcote`  
**核心受影响模块**：`crates/sheepcote-runtime/src/vt.rs`、`crates/sheepcote-runtime/src/services/terminal.rs`、`crates/sheepcote-runtime/src/hub_relay.rs`、`crates/sheepcote-runtime/src/holder_client.rs`、`crates/sheepcote-core/src/{config.rs,holder_ipc.rs}`、`crates/sheepcote-holder/src/{ipc_server.rs,pty_unix.rs}`、`crates/sheepcote-proto/src/{frame.rs,methods/terminal.rs}`、`crates/sheepcote-transport/src/herdr/{mod.rs,handshake.rs,adapter.rs}`、`.github/workflows/ci.yml`  
**参考基线**：`herdr-core`（Active Viewer 仲裁、9 字节分帧控制语义、默认 Shell 优先级与 `libghostty-vt` 服务端状态建模）  
**状态**：Draft (v3 — 补全 `herdr` 兼容端点默认交互 Shell 解析：`[herdr].default_shell` + 本机 `$SHELL` basename 回退与沙箱白名单协同)

---

## 1. 背景与设计目标

### 1.1 现状与核心痛点

当前 `sheepcote-runtime` 的虚拟终端（VT）状态机位于 [vt.rs](file:///root/workspace/sheepcote/crates/sheepcote-runtime/src/vt.rs)，基于 `alacritty_terminal = "0.24"` + 手写 ANSI 快照序列化器实现。在面向 AI Coding Agent（Claude Code、Codex、Gemini CLI、Neovim 等现代重度 TUI）及 `herdr-app` / `hc attach` 联调场景中，暴露出五类结构性短板：

1. **手写重绘快照 [serialize_ansi_snapshot](file:///root/workspace/sheepcote/crates/sheepcote-runtime/src/vt.rs#L269-L343) 丢状态严重**：仅恢复当前视口文字、基础 SGR、Alt Screen（`?1049h/l`）与光标位置；**丢失 scrollback 历史**、光标显隐（`DECTCEM ?25l/h`）、Bracketed Paste（`?2004h`）、鼠标模式（`?1000/?1002/?1003/?1006`）、Focus Events（`?1004h`）、Application Cursor Keys（`?1h`）、Synchronized Output（`?2026h`）、**Kitty Keyboard Protocol**、多码点 Unicode Grapheme（Emoji ZWJ / 组合字符）、OSC 8 超链接、调色板及滚动区。
2. **与 `herdr-app` 渲染语义不一致**：`herdr-app` 前端基于 `libghostty-vt` 渲染，服务端采用 `alacritty_terminal` 时在宽字符、折行与 Resize Reflow 行为上容易出现状态漂移。
3. **Agent 读屏与匹配被列宽截断**：[read_text](file:///root/workspace/sheepcote/crates/sheepcote-runtime/src/vt.rs#L230-L264) 按物理列宽硬插 `\n` 且丢弃组合字符，导致长 URL、文件路径或 JSON 跨行折断，引发 `terminal.wait(WaitPredicate::OutputContains)` 误判超时与 LLM 读屏噪声。
4. **无头终端查询无应答**：[NoopEventListener](file:///root/workspace/sheepcote/crates/sheepcote-runtime/src/vt.rs#L14-L19) 丢弃了所有 `Event::PtyWrite`（DA1/DA2、DSR/CPR、DECRQM、OSC 10/11），无客户端 `attach` 时部分 TUI 会启动卡顿超时或降级渲染。
5. **配套交互、像素能力与默认 Shell 未闭环**：[terminal.rs](file:///root/workspace/sheepcote/crates/sheepcote-runtime/src/services/terminal.rs#L878-L943) 当前忽略 `FrameKind::Focus`、`FrameKind::Facts` 仅消费 `readonly`、多观察者缺少 `Active Viewer` 仲裁、`terminal.keys` 为静态硬编码；[pty_unix.rs:63-68](file:///root/workspace/sheepcote/crates/sheepcote-holder/src/pty_unix.rs#L63-L68) 将 `TIOCSWINSZ` 像素宽高硬编码为 `0x0`；同时 [herdr/adapter.rs:341-395](file:///root/workspace/sheepcote/crates/sheepcote-transport/src/herdr/adapter.rs#L341-L395) 在 `terminal.run` 未传 `argv`/`cmd`/`line` 时硬编码启动裸 `"sh"`，未读取本机 `$SHELL` 且不可配置。

### 1.2 设计目标

* **G1 — 一步到位替换底层 VT 引擎**：将 `sheepcote-runtime` 直接切换为社区 `libghostty-vt`（底层 `libghostty-vt-sys` 默认静态链接，启用 `kitty-graphics` feature），彻底移除 `alacritty_terminal`、未使用的 `vte` 以及 `crates/sheepcote-runtime/Cargo.toml` 中的 `rustix` workaround。
* **G2 — 线程安全、无竞态与内存可控的 Single VT Actor Thread 模型**：引入共享单专用 VT 线程（`sheepcote-vt`）托管所有 `!Send + !Sync` 的 `libghostty_vt::Terminal` 与 `KeyEncoder`；通过 **`applied_offset` 水位去重** 消除异步快照与实时输出的竞态；通过 **退出即冻结纯文本 + LRU 淘汰** 防止 `10 MiB` 僵尸 `VtSession` 泄漏；通过 **节流 + 增量窗口复核** 防止 `terminal.wait(OutputContains)` 打满单 VT 线程。
* **G3 — 高保真双档位重绘与软折行读屏**：以 `libghostty-vt` 官方 `VT Formatter` 替代手写快照，实现 First Paint（有界 scrollback + 活跃视口 + 完整模式）与 `> 4 MiB` 慢观察者重置（仅活跃视口 + 完整模式）分级策略；并在 `TerminalAttachParams` 新增可选初始 `cols/rows` 消除 `herdr-app` 建连双次重绘。
* **G4 — 对齐 `herdr-core` 的完整交互闭环与像素级透传**：补齐 **Active Viewer 多观察者仲裁（含 `HubRelay` 跨机能力过滤）**、**无头 `WRITE_PTY` 自动应答（含活跃观察者抑制与 `reconcile` 历史回放抑制）**、**`Focus`/`Facts` 帧联动**、**模式感知 `KeyEncoder`**，以及向后兼容扩展 `HolderFrame::Resize` 透传 `pixel_width`/`pixel_height` 以支持 Kitty Graphics / Sixel 像素查询。
* **G5 — 保持 G3 单文件零外部动态库承诺**：工作区 MSRV 同步升级至 Rust `1.96`，CI 与开发环境通过匹配版本 Zig 完成 Linux（glibc + `x86_64-unknown-linux-musl`）、macOS 与 Windows（MSVC）四平台**静态链接**，全部通过现有 `ldd` / `otool -L` / `dumpbin /dependents` / `readelf -d` 链接审计与 `>= 85%` 覆盖率门禁。
* **G6 — 配置平滑演进**：对齐 `herdr-core` / Ghostty 字节上限与默认 Shell 语义，新增 `[worker].vt_scrollback_bytes`（默认 `"10MiB"`）、`[worker].vt_kitty_image_storage_bytes`（默认 `"16MiB"`）与 `[herdr].default_shell`（未配时优先本机 `$SHELL` basename），保留 `vt_scrollback_lines` 向后兼容。

### 1.3 非目标（Non-Goals）

* 不保留 `alacritty_terminal` 作为长期 fallback 双后端。
* 不改动 `sheepcote-holder` 的零 VT 解析器、无网络定位与 `2 MiB` 环形缓冲/`StreamGap` 核心协议（仅向后兼容扩展 `HolderFrame::Resize` 的可选 JSON 像素字段，保持 `protocol_version = 1`）。
* 不在服务端自研 Sixel 状态机与图形光栅化引擎（`libghostty-vt` 原生支持 Kitty Graphics，但不实现 Sixel；Sixel 能力边界见 §4.5）。
* 不改动 `OSC 7501` 协议语法、人机冲突避让（3s 静默窗 + 草稿锁）与 `terminal.report_status` 侧信道语义。

---

## 2. 整体架构与 Single VT Actor Thread 模型

### 2.1 系统架构与数据流

`libghostty-vt::Terminal` 与 `libghostty-vt::key::Encoder` 封装底层 C 状态机，按设计为 **`!Send + !Sync`**。同时 `sheepcote` 单节点并发终端上限为 `max_terminals_per_node = 32`（多节点共 ~50 Agent）。因此采用 **Single VT Actor Thread** 拓扑：每个 `TerminalService` 实例启动 1 个命名常驻 OS 线程（`sheepcote-vt`），独占拥有所有活跃终端的 `VtSession`，Tokio 异步任务经轻量命令句柄 `VtActorHandle` 与其交互。

```mermaid
flowchart TB
    subgraph Tokio["Tokio Async Runtime (TerminalService)"]
        HolderEvt["handle_holder_event (Output / StreamGap / Exited)"]
        RpcApi["RPC Handlers (run / read / wait / keys / attach / report_status)"]
        ObsIn["Attach Inbound Tasks (Data / AutomaticInput / Resize / Focus / Facts)"]
        MetaMap["Arc&lt;Mutex&lt;HashMap&lt;tid, ManagedTerminalMeta&gt;&gt;&gt;\n(record, observers[Pending/Streaming], active_viewer_id,\nreplay_until_offset, frozen_exit_text, human draft)"]
        PtyReplyTask["Headless PtyReply Pump\n(仅 active_viewer_id.is_none() 且非历史回放时写回 holder)"]
    end

    subgraph VtThread["Single Dedicated OS Thread: sheepcote-vt"]
        CmdLoop["VtActor Loop (mpsc::UnboundedReceiver&lt;VtCommand&gt;)"]
        Sessions["Thread-Local HashMap&lt;tid, VtSession&gt;\n• libghostty_vt::Terminal (!Send, kitty-graphics)\n• libghostty_vt::key::Encoder (!Send)\n• Osc7501Scanner + applied_offset + tail_text_ring\n• FactsCache (cell_px / colors)"]
    end

    Holder["sheepcote-holder (PTY + TIOCSWINSZ ws_xpixel/ws_ypixel + 2 MiB Ring)"]

    Holder -->|"Output(offset, data) / StreamGap / Exited"| HolderEvt
    HolderEvt -->|"VtCommand::Advance(end_offset, suppress_pty_write)"| CmdLoop
    RpcApi -->|"Create / ReadText / MatchOutput / Snapshot / EncodeKeys / Remove"| CmdLoop
    ObsIn -->|"Resize / ApplyFacts / EncodeFocus"| CmdLoop
    CmdLoop --> Sessions
    Sessions -->|"on_pty_write (仅 !suppress_pty_write)"| PtyReplyTask
    PtyReplyTask -->|"复检 active_viewer_id.is_none() 后 write_input"| Holder
    HolderEvt -->|"推进输出 / Pending 水位入队 / 慢观察者重置"| MetaMap
    ObsIn -->|"ActiveViewer 仲裁 / Resize 广播(含 HubRelay 过滤)"| MetaMap
```

### 2.2 锁分层与零死锁不变量

原实现中 `VtTerminal` 嵌套在 `Arc<Mutex<HashMap<String, ManagedTerminal>>>` 内，导致任意 `vt_write` 或快照序列化都会锁住全部终端并阻塞 Tokio worker。重构后建立严格的双层隔离：

1. **`ManagedTerminalMeta`（位于 `Arc<Mutex<HashMap<String, ManagedTerminalMeta>>>`）**：
   * 仅保留轻量同步元数据：`record`、`last_offset`、`replay_until_offset: u64`、`exited`、`exited_at: Option<Instant>`、`frozen_exit_text: Option<String>`、`last_human_input`、`has_uncommitted_draft`、`active_viewer_id: Option<u64>`、`cell_width_px: Option<u16>`、`cell_height_px: Option<u16>`、`observers: Vec<AttachObserver>`、`state_notify: Arc<Notify>`、`status: TerminalStatus`、`turn: u64`。
   * **绝对不变量**：**任何代码路径均严禁在持有 `terminals` `Mutex` 锁期间 `.await` `VtActorHandle` 或 `HolderClient`**。
2. **`VtSession`（独占驻留于 `sheepcote-vt` OS 线程）**：
   * 独占拥有 `libghostty_vt::Terminal`、`libghostty_vt::key::Encoder`、`Osc7501Scanner`、`applied_offset: u64`、`status`/`turn`、`dirty_epoch: u64`（文本内容变化代次）、`full_rescan_needed: bool`（清屏/回退光标标记）以及最近生效的 `FactsPayload`。
   * 所有对同一个 `terminal_id` 的 `Create` → `Advance` → `Resize` → `Snapshot` → `Remove` 在单线程 FIFO 队列中**天然全序化**。

### 2.3 `VtCommand` 协议与生命周期

```rust
pub struct VtActorHandle {
    tx: tokio::sync::mpsc::UnboundedSender<VtCommand>,
    join_handle: Mutex<Option<std::thread::JoinHandle<()>>>,
}

enum VtCommand {
    Create {
        terminal_id: String,
        cols: u16,
        rows: u16,
        max_scrollback_bytes: usize,
        kitty_image_storage_bytes: usize,
        reply: oneshot::Sender<Result<(), VtError>>,
    },
    Advance {
        terminal_id: String,
        end_offset: u64,
        data: Bytes,
        /// `true` during `reconcile_existing_holder` historical ring replay
        suppress_pty_write: bool,
        reply: oneshot::Sender<AdvanceOutcome>,
    },
    ApplyStatus {
        terminal_id: String,
        status: TerminalStatus,
        reply: oneshot::Sender<Option<(TerminalStatus, u64)>>,
    },
    StreamGap {
        terminal_id: String,
        new_offset: u64,
        reply: oneshot::Sender<()>,
    },
    Resize {
        terminal_id: String,
        cols: u16,
        rows: u16,
        cell_width_px: Option<u32>,
        cell_height_px: Option<u32>,
        reply: oneshot::Sender<Result<(), VtError>>,
    },
    ReadText {
        terminal_id: String,
        last_lines: Option<u32>,
        /// Optional byte cap (used when freezing exited terminal text, e.g. 1 MiB)
        max_tail_bytes: Option<usize>,
        reply: oneshot::Sender<Result<String, VtError>>,
    },
    MatchOutput {
        terminal_id: String,
        substr: String,
        /// If `false`, prefer incremental tail window unless full rescan is required
        force_full_scan: bool,
        reply: oneshot::Sender<Result<bool, VtError>>,
    },
    Snapshot {
        terminal_id: String,
        mode: SnapshotMode,
        reply: oneshot::Sender<Result<SnapshotOutput, VtError>>,
    },
    EncodeKeys {
        terminal_id: String,
        keys: Vec<String>,
        reply: oneshot::Sender<Result<Vec<u8>, VtError>>,
    },
    EncodeFocus {
        terminal_id: String,
        gained: bool,
        reply: oneshot::Sender<Option<Bytes>>,
    },
    ApplyFacts {
        terminal_id: String,
        facts: FactsPayload,
    },
    Remove {
        terminal_id: String,
    },
    Shutdown,
}

pub struct SnapshotOutput {
    pub bytes: Bytes,
    pub applied_offset: u64,
}
```

* **`terminal.run` 创建与失败回滚顺序**：必须先完成 `VtActorHandle::create(...).await` 并将 `ManagedTerminalMeta` 插入 `terminals` 表，再调用 `holder.spawn_pty(...)`；若 `spawn_pty` 失败，需同步从 `terminals` 移除**并发送 `VtCommand::Remove`**，避免泄漏孤儿 `VtSession`。
* **优雅关闭与测试隔离**：`TerminalService::shutdown()` 发送 `VtCommand::Shutdown` 并 `join()` OS 线程，保证所有 C 层 `GhosttyTerminal` 与 `KeyEncoder` 确定性 `Drop`。

---

## 3. 核心 VT 状态机、竞态去重、Formatter 快照与内存治理

### 3.1 `Osc7501Scanner` 与 `advance()`

* 保留 [vt.rs](file:///root/workspace/sheepcote/crates/sheepcote-runtime/src/vt.rs#L43-L132) 中经充分验证的字节级 `Osc7501Scanner`（兼容 `status=` 与 `state=`，支持 `BEL 0x07` 与 `ST ESC \`，遇 `CAN 0x18`/`SUB 0x1a` 中止）。
* `Advance` 执行顺序：
  1. 将 `session.suppress_pty_write_flag` 置为命令入参 `suppress_pty_write`；
  2. 将 `data` 送入 `session.osc_scanner.feed(&data)`，更新 `status`/`turn`；
  3. 将 `data` 送入 `session.term.vt_write(&data)`（同步触发 `on_pty_write`，仅在 `!suppress_pty_write` 时将应答送入 `pty_reply_tx`）；
  4. 更新 `session.applied_offset = end_offset`，递增 `dirty_epoch`，并维护 §3.5 所述的增量匹配标记；
  5. 复位 `session.suppress_pty_write_flag = false`，返回 `AdvanceOutcome { status_changed }`。

### 3.2 `terminal.attach` 首屏快照与实时流的零竞态水位协议（关键不变量）

由于 `Snapshot` 是异步 `.await` VT Actor（不能在持 `terminals` 锁期间等待），若简单地先注册观察者再取快照会造成**字节重复**，先取快照再注册观察者会造成**字节丢失**。因此 `AttachObserver` 队列采用两阶段状态机 + `applied_offset` 水位去重：

```rust
enum ObserverDeliveryState {
    /// 已注册但在等待 First Paint 快照返回：暂存 (chunk_start_offset, chunk_end_offset, data)
    PendingSnapshot {
        buffered: VecDeque<(u64, u64, Bytes)>,
        buffered_bytes: usize,
    },
    /// 正常流式推送态
    Streaming {
        chunks: VecDeque<Bytes>,
        queued_bytes: usize,
    },
}
```

**精确执行顺序**：
1. 在 `terminals` 短锁内：校验终端存在且未退出；若非只读且 `params.cols`/`params.rows` 存在，先完成 Active Viewer 晋升（§4.1）；将新观察者以 **`PendingSnapshot`** 状态插入 `t.observers`（此时到达的任何 `Output` 都携带 `(start_offset, end_offset, data)` 暂存于 `buffered`，不会提前发给客户端）。
2. 释放锁；若 `attach` 携带初始 `(cols, rows)` 且不同于当前尺寸，先依次执行 `vt.resize(...).await` 与 `holder.resize(...).await`（§4.4 消除双次重绘）。
3. 调用 `vt.snapshot(terminal_id, SnapshotMode::FirstPaint { budget_bytes: backlog_limit / 2 }).await`，获得 `SnapshotOutput { bytes: snap, applied_offset: snap_offset }`。
4. 重新获取 `terminals` 短锁，将该观察者从 `PendingSnapshot` 原子切换为 `Streaming`：
   * 先压入 `snap` 作为首帧；
   * 遍历 `buffered` 中的每块 `(start, end, chunk)`：
     * 若 `end <= snap_offset`：已完整包含在快照中，直接丢弃；
     * 若 `start < snap_offset < end`：跨水位块，截取 `chunk[(snap_offset - start) as usize..]` 追加入队；
     * 若 `start >= snap_offset`：严格位于快照之后，整块追加入队；
   * 唤醒 `obs.notify.notify_one()`，出站 pump 按顺序平稳写出“首屏快照 → 无缝增量实时流”，**既不丢 1 字节，也不重复 1 字节**。

### 3.3 `VT Formatter` 双档位重绘快照策略

```rust
pub enum SnapshotMode {
    /// terminal.attach 首次连接（First Paint）
    FirstPaint { budget_bytes: usize },
    /// 慢观察者待发队列超 attach_backlog_limit (4 MiB) 时的重置重绘
    ViewportOnly,
}
```

1. **`SnapshotMode::FirstPaint { budget_bytes }`（`budget_bytes = attach_backlog_limit / 2`，默认 `2 MiB`）**：
   * 使用 `GHOSTTY_FORMATTER_FORMAT_VT` + `trim = true` + 完整 `extra` 标志（`palette`、`modes`、`scrolling_region`、`tabstops`、`pwd`、`keyboard`、`screen` 含光标位置/样式/超链接/保护属性），**不设选区限制**以包含 scrollback + 活跃视口。
   * 头部拼入前导 **`CAN (0x18)`**。
   * **预算保护与自动降级**：若 `bytes.len() <= budget_bytes` 直接返回；若超出 `budget_bytes`，自动降级执行 `ViewportOnly` 模式生成仅活跃视口 + 完整模式快照，并记录 `tracing::debug!`。
2. **`SnapshotMode::ViewportOnly`（慢观察者 `> 4 MiB` 重置 & First Paint 降级）**：
   * 使用 `GHOSTTY_FORMATTER_FORMAT_VT` + 完整 `extra` 标志，并通过 `GHOSTTY_FORMATTER_OPT_SELECTION` 将输出范围限定在当前活跃视口（`active_top_left ..= active_bottom_right`），不包含 scrollback，头部拼入前导 `CAN (0x18)`。
   * **Stage 2 实施校验点**：在锁定 `libghostty-vt` 具体版本后，编写单元测试专门验证 `selection`（活跃视口选区）与 `GHOSTTY_FORMATTER_EXTRA_*`（模式、光标、Alt Screen、调色板）同时启用时的完整输出；若上游某版本在设 `selection` 时跳过部分 terminal-level extra，则由薄 helper 显式补齐视口清屏 + `extra` 序列，确保契约 100% 满足。
3. **慢观察者重置批处理**：
   * 在 `handle_holder_event(Output)` 完成 `vt.advance` 后，在 `terminals` 短锁内向所有正常观察者推送 `data`（或 `PendingSnapshot` 暂存），并收集超过 `attach_backlog_limit` 的慢观察者 ID 列表；
   * 若列表非空，释放锁后向 VT Actor 请求**一次** `Snapshot(ViewportOnly)`（同批次多个慢观察者共享同一份 `Bytes`），再重新加锁替换其队列并递增 `observer_redraw_count`。

### 3.4 已退出终端（`Exited`）的内存冻结与 LRU 治理

解决默认 `vt_scrollback_bytes = "10MiB"` 下长期运行 Worker 积累僵尸终端的 OOM 风险：

1. **退出即冻结并释放 C 端资源**：
   * 当 `handle_holder_event` 收到 `HolderClientEvent::Exited`（或 `Disconnected`）时：
     1. 先向 VT Actor 请求 `ReadText { terminal_id, last_lines: None, max_tail_bytes: Some(1024 * 1024) }`（截取尾部最多 **`1 MiB`** 逻辑行文本，与 `sheepcote` 单次 RPC 文本响应上限一致）；
     2. 立即向 VT Actor 发送 `VtCommand::Remove { terminal_id }`，第一时间释放 `libghostty-vt::Terminal` 的全部 C 层 scrollback 与 Kitty 图像存储内存；
     3. 在 `ManagedTerminalMeta` 中设置 `exited = true`、`exited_at = Some(Instant::now())`、`frozen_exit_text = Some(text)`，关闭所有观察者队列。
2. **退出后的 `terminal.read` / `terminal.get` 兼容**：
   * `terminal.read` 遇到 `exited == true` 时直接从 `frozen_exit_text` 按 `last_lines` 切片返回，不再访问 VT Actor；`terminal.attach` 遇到已退出终端返回 `ErrorKind::Conflict` / `Unavailable`（或在首帧发完只读文本后立即 `Close`，沿用现有契约）。
3. **已退出元数据上限与 TTL 淘汰**：
   * Worker 最多保留 **`64` 条**已退出终端元数据，且最大保留时长 **`24 小时`**（可在创建新终端或收到新 `Exited` 时惰性清理最旧项），彻底封顶长稳运行内存占用。

### 3.5 `PLAIN Formatter` 读屏与 `terminal.wait(OutputContains)` 防单线程打满策略

* **`terminal.read`**：调用 `VtCommand::ReadText`（`GHOSTTY_FORMATTER_FORMAT_PLAIN` + `unwrap = true` + `trim = true`），移除末尾空行并按 `last_lines` 截取。`TerminalService::read` 升级为 `async fn`（对接 [router.rs:1875](file:///root/workspace/sheepcote/crates/sheepcote-runtime/src/services/router.rs#L1875)）。
* **`terminal.wait(WaitPredicate::OutputContains(substr))` 节流与增量匹配**：
  * **时间节流（Throttle）**：每个 `wait(OutputContains)` 循环在首次进入时立即执行一次全量检查（`force_full_scan = true`）；后续被 `state_notify` 唤醒时，按 **最小间隔 `50 ms`** 节流（避免 1000 chunks/s 刷屏触发 1000 次 FFI 格式化），但在终端转为 `exited == true` 或到达 `deadline` 前必须执行最后一次必检，确保零漏检。
  * **增量尾部窗口优先**：`VtSession` 维护最近追加的增量纯文本环形窗口（例如最近 `64 KiB` 的无转义文本，或在每次 `vt_write` 检测到可能覆盖旧屏的清屏/绝对光标定位/AltScreen 切换时置 `full_rescan_needed = true`）：
    * 当 `force_full_scan == false` 且 `!full_rescan_needed` 时，`MatchOutput` 仅对活跃视口 + 尾部窗口（长度 `>= max(64 KiB, substr.len() * 4)`）执行 `PLAIN Formatter` 或尾部缓冲匹配，耗时恒为微秒级；
    * 当 `force_full_scan == true` 或 `full_rescan_needed == true` 时，才对全量内容执行一次 `PLAIN Formatter` 扫描并清除 `full_rescan_needed`。
  * **多 Waiter 自然解耦**：所有 `MatchOutput` 调用均在释放 `terminals` 锁后异步执行，绝不阻塞 `Output` 转发、心跳或其他终端。

### 3.6 `StreamGap` 恢复与 `reconcile_existing_holder` 历史回放保护

* **`StreamGap`**：重置 `Osc7501Scanner`；向 `session.term.vt_write(&[0x18])` 注入 `CAN (0x18)` 中止残余转义序列，更新 `session.applied_offset = new_offset` 并置 `full_rescan_needed = true`；向所有在线观察者注入 `[0x18]` 并调用 `holder.trigger_redraw(terminal_id).await`。
* **`reconcile_existing_holder` 历史环回放保护（修复幽灵应答漏洞）**：
  * 重启重连 `holder` 时，从 `HolderActiveTerminal`（[holder_ipc.rs:62-69](file:///root/workspace/sheepcote/crates/sheepcote-core/src/holder_ipc.rs#L62-L69)）读取 `info.current_offset`，写入 `ManagedTerminalMeta.replay_until_offset = info.current_offset`；
  * 在 `handle_holder_event(Output { stream_offset, data })` 中，计算 `end_offset = stream_offset + data.len() as u64`：
    * 只要 `stream_offset < t.replay_until_offset`，传递给 VT Actor 的 **`suppress_pty_write = true`**（回放结束、追平 `replay_until_offset` 后自动清零），彻底阻止历史环中残留的 DA1/DSR/OSC 10/11 查询在重启时向存活 PTY 注入过期垃圾字节！

---

## 4. 对齐 `herdr-core` 的交互增强与像素级图形能力

### 4.1 Active Viewer（活跃观察者）多端仲裁与 `HubRelay` 跨机过滤

* **观察者晋升与退位规则**：
  * `AttachObserver` 新增 `session: SessionHandle`、`channel: u32`、`readonly: Arc<AtomicBool>`、`last_active_at: Instant`、`notify_resize: bool`（由 `session.has_feature(&FeatureFlag::ResizeNotifications)` 初始化）。
  * 非只读观察者在 `attach`、`Data` 输入、`Resize`、`Focus(Gained)` 时晋升为 `active_viewer_id = Some(obs.id)` 并刷新 `last_active_at`。
  * 活跃观察者断开或收到 `Facts { readonly: true }` 时，按剩余非只读观察者中 `last_active_at` 最大者接任；若无剩余非只读观察者则置 `active_viewer_id = None`。
* **`Resize` 仲裁与多端广播**：
  * 仅活跃观察者驱动 `vt.resize` 与 `holder.resize`；尺寸实际变化后向**其他所有 `notify_resize == true` 的观察者**发送 `obs.session.send_frame(Frame::resize(obs.channel, cols, rows))`。
* **`HubRelay` 跨机中继能力过滤（[hub_relay.rs](file:///root/workspace/sheepcote/crates/sheepcote-runtime/src/hub_relay.rs#L335-L435)）**：
  * 当 Client 经 Hub `HubRelay` attach 到远程 Worker 时，Worker 上的 `session` 是 Hub↔Worker 反向隧道（默认已协商 `ResizeNotifications`），无法直接知晓末端 Client 是否支持 `ResizeNotifications`。
  * 在 `RelayPeer` 新增 `drop_outbound_resize: bool`（与现有 `downgrade_stderr_to_data` 对称）：
    ```rust
    let drop_outbound_resize = req.method == "terminal.attach"
        && !client_sess.has_feature(&FeatureFlag::ResizeNotifications);
    ```
  * 在 `worker -> client` 方向（含 `mark_worker_channel_ready` 早到帧 flush 与 `intercept_frame` 实时转发）遇到 `FrameKind::Resize` 且 `drop_outbound_resize == true` 时静默丢弃，避免向老版本或不支持的客户端下发意外控制帧；同时确认 `herdr/adapter.rs` 为 `herdr-app`/`hc` 会话协商开启 `ResizeNotifications`。

### 4.2 后台无头 `WRITE_PTY` 自动应答（含双重应答抑制）

* 创建 `libghostty_vt::Terminal` 时注册 `on_pty_write` 回调，将应答字节（DA1/DA2、DSR/CPR、DECRQM、OSC 10/11、Kitty Graphics 查询应答等）在 `!suppress_pty_write` 时发往有界异步通道 `pty_reply_tx`。
* 后台 `PtyReply` 任务收到 `(terminal_id, bytes)` 后检查 `ManagedTerminalMeta`：
  * **仅当 `!exited && active_viewer_id.is_none() && last_offset >= replay_until_offset` 时**，调用 `holder.write_input(terminal_id, bytes)`；
  * 一旦存在非只读活跃观察者，直接丢弃服务端生成的应答，交由客户端通过 `FrameKind::AutomaticInput (kind = 6)` 应答，避免双重应答。
  * 服务端自动回写绝不更新 `last_human_input` 与 `has_uncommitted_draft`。

### 4.3 `FrameKind::Focus` 与 `FrameKind::Facts` 补齐

* **`FrameKind::Focus`（`kind = 4`）**：
  * `FocusState::Gained` 触发非只读观察者的 `active_viewer_id` 晋升；`FocusState::Lost` 仅在当前观察者为 `active_viewer_id` 时生效。
  * 向 VT Actor 发 `EncodeFocus { terminal_id, gained }`，查 `session.term.mode(Mode::FocusEvent)`（`?1004h`），仅开启时写入 `\x1b[I` / `\x1b[O`（不重置人类静默计时器）。
* **`FrameKind::Facts`（`kind = 5`）**：
  * 向后兼容扩展 [FactsPayload](file:///root/workspace/sheepcote/crates/sheepcote-proto/src/frame.rs#L81-L90)，添加 `#[serde(alias = ...)]` 兼容 `herdr-app` 常见字段命名，并同步更新 [schema_guard.rs:199](file:///root/workspace/sheepcote/crates/sheepcote-proto/tests/schema_guard.rs#L199)、[runtime_coverage.rs:1910](file:///root/workspace/sheepcote/crates/sheepcote-runtime/tests/runtime_coverage.rs#L1910)、[parity_suite.rs:1147](file:///root/workspace/sheepcote/tests/parity_suite.rs#L1147) 三处字面量构造（改为带 `..Default::default()`）：
    ```rust
    #[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
    pub struct FactsPayload {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub cols: Option<u16>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub rows: Option<u16>,
        #[serde(default, skip_serializing_if = "Option::is_none", alias = "cell_width")]
        pub cell_width_px: Option<u32>,
        #[serde(default, skip_serializing_if = "Option::is_none", alias = "cell_height")]
        pub cell_height_px: Option<u32>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub color_depth: Option<u8>,
        #[serde(default, skip_serializing_if = "Option::is_none", alias = "fg")]
        pub fg_color: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none", alias = "bg")]
        pub bg_color: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub readonly: Option<bool>,
    }
    ```
  * 若 `readonly == Some(true)` 触发 Active Viewer 退位；若发送方为活跃观察者，将 `fg_color`/`bg_color` 与 `cell_width_px`/`cell_height_px` 同步至 `VtSession` 与 `ManagedTerminalMeta`，并在像素尺寸或行列数变化时触发 §4.5 的像素级 Resize 同步。

### 4.4 `terminal.attach` 初始尺寸消抖（消除 `herdr-app` 双次重绘）

* 在 [TerminalAttachParams](file:///root/workspace/sheepcote/crates/sheepcote-proto/src/methods/terminal.rs#L197-L203) 中新增两个可选字段（完全向后兼容）：
  ```rust
  pub struct TerminalAttachParams {
      #[serde(default, skip_serializing_if = "Option::is_none")]
      pub machine: Option<String>,
      pub terminal_id: String,
      #[serde(default, skip_serializing_if = "Option::is_none")]
      pub readonly: Option<bool>,
      #[serde(default, skip_serializing_if = "Option::is_none")]
      pub cols: Option<u16>,
      #[serde(default, skip_serializing_if = "Option::is_none")]
      pub rows: Option<u16>,
  }
  ```
* 同步更新 `schema/current.openrpc.json` 以通过 `schema_guard`。
* 当非只读 `attach` 传入有效 `(cols, rows)` 时，在 §3.2 步骤 2 中**先完成 `vt.resize` + `holder.resize`（并广播给其他观察者），再生成 First Paint**，使客户端第一帧即拿到与目标窗口尺寸严丝合缝的快照。
* 简化 [crates/sheepcote-transport/src/herdr/adapter.rs](file:///root/workspace/sheepcote/crates/sheepcote-transport/src/herdr/adapter.rs#L833-L868) 与 [adapter.rs:2845-2856](file:///root/workspace/sheepcote/crates/sheepcote-transport/src/herdr/adapter.rs#L2845-L2856)：翻译 `terminal.attach` 请求时直接把 `herdr-app` 的 `cols`/`rows` 透传给 `TerminalAttachParams`，移除 attach 成功后的合成 `Frame::resize` 补丁，彻底消除“旧尺寸首屏 + 1ms 后二次重绘”的闪烁。

### 4.5 `HolderFrame::Resize` 像素级扩展与 Kitty Graphics / Sixel 能力边界

为支持现代终端图像协议所需的准确像素维度：

1. **向后兼容扩展 `holder` IPC（保持 `HOLDER_PROTOCOL_VERSION = 1`）**：
   * 在 [crates/sheepcote-core/src/holder_ipc.rs:94-99](file:///root/workspace/sheepcote/crates/sheepcote-core/src/holder_ipc.rs#L94-L99) 的 `HolderFrame::Resize` JSON 结构中新增可选字段：
     ```rust
     Resize {
         req_id: u64,
         terminal_id: String,
         cols: u16,
         rows: u16,
         #[serde(default, skip_serializing_if = "Option::is_none")]
         pixel_width: Option<u16>,
         #[serde(default, skip_serializing_if = "Option::is_none")]
         pixel_height: Option<u16>,
     }
     ```
   * 旧版 `holder` 忽略未知 JSON 字段，新版 `holder` 在 [crates/sheepcote-holder/src/pty_unix.rs](file:///root/workspace/sheepcote/crates/sheepcote-holder/src/pty_unix.rs) 中保存当前 `pixel_width`/`pixel_height` 并在 `resize()` 与 `trigger_redraw()`（`cols ± 1` 抖动复原）时透传给 `portable_pty::PtySize`（填充底层 `TIOCSWINSZ` 的 `ws_xpixel`/`ws_ypixel`）；Windows ConPTY（[pty_windows.rs](file:///root/workspace/sheepcote/crates/sheepcote-holder/src/pty_windows.rs)）因系统 `ResizePseudoConsole` 仅支持字符网格 `COORD` 而安全忽略像素字段。
   * `TerminalService` 在已知 `cell_width_px`/`cell_height_px` 时计算 `pixel_width = (cols as u32 * cell_w).min(u16::MAX as u32) as u16` 与 `pixel_height = (rows as u32 * cell_h).min(u16::MAX as u32) as u16`，同步发给 `holder.resize(...)` 与 `vt.resize(...)`。
2. **Kitty Graphics 与 Sixel 的真实能力边界（重要声明）**：
   * **Kitty Graphics Protocol（完整支持）**：
     * 启用 `libghostty-vt` 的 `kitty-graphics` Cargo feature；
     * 通过 `GHOSTTY_TERMINAL_OPT_KITTY_IMAGE_STORAGE_LIMIT` 绑定配置项 `[worker].vt_kitty_image_storage_bytes`（默认 `"16MiB"`，设 `"0"` 可禁用），防止图片缓存失控；
     * 实时流透明透传 + `TIOCSWINSZ` 精确像素宽高 + `CSI 14t/16t` 精确像素查询 + 无头模式下由 `libghostty-vt` 处理协议解析与 APC 查询应答；
     * *注意*：`VT Formatter` 主要面向文本网格与终端模式恢复，图片像素数据通常体积远超 `attach_backlog_limit / 2` 预算，重连后图片是否随 `VT Formatter` 重放受上游 `libghostty-vt` 版本能力及 `budget_bytes` 约束（实时已连接状态 100% 透传无损）。
   * **Sixel（实时透传 + 像素尺寸支持，服务端不做 Sixel 图像状态跟踪）**：
     * Ghostty 与 `libghostty-vt` **明确不支持 Sixel 状态机**；
     * 当支持 Sixel 的客户端已 `attach` 时，原始 PTY 字节流 100% 透明透传，且受益于本次新增的 `TIOCSWINSZ` 像素宽高与 `CSI 14t/16t` 应答，Sixel 程序可准确探测画布像素尺寸并正常渲染；
     * 但 `libghostty-vt` 服务端内部不会缓存 Sixel 图像，重连快照不会重绘历史 Sixel 图片，无头模式 DA1 应答也不宣告 Sixel 扩展属性。

### 4.6 模式感知的 `terminal.keys`（`KeyEncoder`）

替换 [terminal.rs:917-943](file:///root/workspace/sheepcote/crates/sheepcote-runtime/src/services/terminal.rs#L917-L943) 中的静态 `encode_named_key`：

* `TerminalService::keys` 交由 VT Actor 执行 `VtCommand::EncodeKeys`，复用 `session.key_encoder`（`libghostty_vt::key::Encoder`），每次编码前调用 `set_options_from_terminal(&session.term)` 动态对齐 Application Cursor Keys（`?1h`）、Kitty Keyboard Protocol 标志栈与 ModifyOtherKeys。
* **100% 兼容既有键名**：`Enter`/`Return`、`Tab`、`Escape`/`Esc`、`Backspace`、`Space`、`Up`/`Down`/`Left`/`Right`、`Home`/`End`、`Ctrl+C`/`C-c`、`Ctrl+D`/`C-d`、`Ctrl+Z`/`C-z`、`Ctrl+L`/`C-l`、单字符（含多字节 UTF-8）。
* **新增扩展键名**：修饰键组合（`Shift+`/`S-`、`Ctrl+`/`C-`、`Alt+`/`Meta+`/`M-`、`Super+`，如 `Shift+Enter`、`Shift+Tab`、`Ctrl+Shift+C`、`Alt+Backspace`）、导航与功能键（`PageUp`/`PgUp`、`PageDown`/`PgDn`、`Insert`/`Ins`、`Delete`/`Del`、`F1`–`F12`）。未知键名仍返回 `ErrorKind::InvalidParams`。

### 4.7 `herdr` 兼容端点默认交互 Shell 解析（对齐 `herdr-core`）

针对当前 [herdr/adapter.rs:341-395](file:///root/workspace/sheepcote/crates/sheepcote-transport/src/herdr/adapter.rs#L341-L395) 在 `terminal.run` 未提供 `argv`/`cmd`/`line` 时硬编码 `vec!["sh"]` 的体验短板，参考 `herdr-core` 的“配置优先 → 平台默认 Shell 回退”机制并兼顾 [WorkerLocalSandbox::validate_exec](file:///root/workspace/sheepcote/crates/sheepcote-runtime/src/security.rs#L423-L456) 裸命令名白名单规则：

1. **交互终端默认 Shell 解析优先级**（仅作用于 `terminal.run` 且未传 `argv`/`cmd`/`line` 的 `default_shell = true` 路径）：
   * **优先级 1 — 显式配置 `[herdr].default_shell`**：若在 TOML 中配置了 `default_shell`（支持字符串数组如 `["zsh", "-l"]` / `["bash"]`，也兼容单字符串 `"zsh"`），**原样作为 `argv` 使用**（允许运维按需附加 `-l`/`-i` 或显式绝对路径）。
   * **优先级 2 — 本机环境变量 `$SHELL`（Unix）**：未配置 `default_shell` 时读取 `std::env::var("SHELL")`，并**提取路径 basename**（如 `/bin/zsh` → `["zsh"]`、`/usr/bin/bash` → `["bash"]`），确保在 `[worker].allowed_exec_prefixes` 配置裸命令名（如 `["zsh"]`、`["bash"]`）时不会被 `validate_exec` 的防绝对路径伪造规则误拒。
   * **优先级 3 — 平台兜底**：`$SHELL` 缺失或为空时，Unix 回退 `["sh"]`，Windows 回退 `["pwsh"]`（若配置/环境中未安装可由 `[herdr].default_shell` 覆盖为 `["powershell"]` 或 `["cmd"]`）。
2. **显式命令与字符串命令语义保持不变**：
   * 显式 `argv: [...]` 直接透传，不套外层 Shell；
   * 字符串形式 `line: "..."` 或 `cmd: "..."`（含 `exec`、`machine.exec`、`terminal.run`）**继续使用 `["sh", "-c", ...]`**，避免当宿主机 `$SHELL` 为 `fish`/`csh` 等非 POSIX Shell 时破坏脚本语法，同时保持与既有 [tests/herdr_compat.rs](file:///root/workspace/sheepcote/tests/herdr_compat.rs) 完全兼容。
3. **配置透传路径**：
   * [HerdrConfig](file:///root/workspace/sheepcote/crates/sheepcote-transport/src/herdr/mod.rs#L32-L71) 新增 `default_shell: Option<Vec<String>>`，由 `HerdrConfig::from_compat_config` 从 `[herdr].default_shell` 载入；
   * `translate_request`（[adapter.rs:564](file:///root/workspace/sheepcote/crates/sheepcote-transport/src/herdr/adapter.rs#L564)）新增（或提供内部 `translate_request_with_shell`）将 `default_shell: Option<&[String]>` 透传至 `extract_argv`（Plain 入口 [handshake.rs:53](file:///root/workspace/sheepcote/crates/sheepcote-transport/src/herdr/handshake.rs#L53) 与 Framed 入口 [adapter.rs:2462](file:///root/workspace/sheepcote/crates/sheepcote-transport/src/herdr/adapter.rs#L2462) 均从 `cfg.default_shell` 传入）。
4. **沙箱白名单协同提示**：
   * 在 [sheepcote.example.toml](file:///root/workspace/sheepcote/sheepcote.example.toml#L99-L140) 的 `[worker].allowed_exec_prefixes` 示例补充 `["zsh"]`（与已有 `["sh"]`、`["bash"]` 并列），并在 `[herdr]` 注释说明：启用 `$SHELL` 自动解析或自定义 `default_shell` 时，目标 Worker 的 `allowed_exec_prefixes` 须放行对应命令名。

---

## 5. 配置演进、依赖变更与四平台静态构建

### 5.1 Scrollback 与 Kitty 图像存储配置演进

* **[config.rs](file:///root/workspace/sheepcote/crates/sheepcote-core/src/config.rs#L308-L338) `[worker]` 配置变更**：
  ```rust
  pub struct WorkerConfig {
      // ...
      /// Preferred byte-based scrollback cap for `libghostty-vt` (default: "10MiB").
      #[serde(default)]
      pub vt_scrollback_bytes: Option<String>,
      /// Deprecated line-based fallback (used only if `vt_scrollback_bytes` is unset; 1 line ≈ 512B).
      #[serde(default)]
      pub vt_scrollback_lines: Option<usize>,
      /// Per-terminal Kitty Graphics image storage limit (default: "16MiB", "0" disables).
      #[serde(default = "default_vt_kitty_image_storage_bytes")]
      pub vt_kitty_image_storage_bytes: String,
      // ...
  }
  ```
* **解析优先级（`WorkerConfig::effective_vt_scrollback_bytes(&self)`）**：
  1. 若显式配置 `vt_scrollback_bytes`，经 `parse_byte_size` 解析；
  2. 否则若显式配置旧字段 `vt_scrollback_lines`，按 `lines.saturating_mul(512)` 换算并输出一次 `tracing::warn!` 迁移提示；
  3. 两者均未显式配置时默认 **`10 MiB`**（`10 * 1024 * 1024` 字节）。
* **热重载（`system.reload`）**：`TerminalService::update_config` 同步更新 `vt_scrollback_bytes` 与 `vt_kitty_image_storage_bytes`（作用于后续新创建的终端）。
* **[config.rs](file:///root/workspace/sheepcote/crates/sheepcote-core/src/config.rs#L81-L123) `[herdr]` 配置变更**：
  ```rust
  pub struct HerdrCompatConfig {
      pub enabled: bool,
      pub session: String,
      pub socket_path: Option<PathBuf>,
      pub principal_id: Option<String>,
      pub max_stream_chunk_len: usize,
      /// Optional interactive default shell argv for `terminal.run` without argv/cmd/line.
      /// Accepts either a single string (`"zsh"`) or argv array (`["zsh", "-l"]`).
      /// When unset, falls back to basename of `$SHELL` on Unix, then `"sh"` (or `"pwsh"` on Windows).
      #[serde(default, deserialize_with = "deserialize_optional_shell_argv")]
      pub default_shell: Option<Vec<String>>,
  }
  ```
  * `HerdrCompatConfig::validate()` 校验：若 `default_shell` 为 `Some(argv)`，要求 `argv` 非空且 `argv[0].trim()` 非空。

### 5.2 Cargo 依赖与 MSRV 变更

| 文件 | 变更内容 |
| :--- | :--- |
| [Cargo.toml](file:///root/workspace/sheepcote/Cargo.toml#L61) | `workspace.package.rust-version` 从 `"1.85"` 升级至 **`"1.96"`**。 |
| [Cargo.toml](file:///root/workspace/sheepcote/Cargo.toml#L119-L120) | 移除 `alacritty_terminal = "0.24"` 与 `vte = "0.13"`；新增 `libghostty-vt = { version = "<pinned>", features = ["kitty-graphics"] }`（默认静态链接，**不启用** `link-dynamic`）。 |
| [crates/sheepcote-runtime/Cargo.toml](file:///root/workspace/sheepcote/crates/sheepcote-runtime/Cargo.toml#L8-L35) | 移除 `alacritty_terminal`、`vte` 以及 Unix 段的 `rustix` workaround；新增 `libghostty-vt = { workspace = true }`。 |

### 5.3 CI 四平台静态链接与缓存/离线构建设计

针对 [.github/workflows/ci.yml](file:///root/workspace/sheepcote/.github/workflows/ci.yml) 的全部 4 类构建/审计 Job：

1. **统一安装锁定版本 Zig**：在 `lint-and-schema`、`test-matrix`、`musl-static-audit`、`coverage` 中统一通过 `env.ZIG_VERSION` + `mlugg/setup-zig` 安装与 `libghostty-vt-sys` 匹配的 Zig 版本。
2. **构建缓存与离线构建支持**：缓存 `ZIG_GLOBAL_CACHE_DIR` 与 Cargo 缓存；支持并文档化 `ZIG`、`GHOSTTY_SOURCE_DIR`、`GHOSTTY_SOURCE_URL`、`GHOSTTY_ZIG_SYSTEM_DIR`、`LIBGHOSTTY_VT_SYS_OPTIMIZE` 环境变量。
3. **四平台静态链接门禁**：
   * Linux glibc：`ldd target/release/sheepcote` 白名单审计（零 `libghostty-vt.so`）；
   * macOS：`otool -L target/release/sheepcote` 白名单审计（零 `libghostty-vt.dylib`）；
   * Windows MSVC：`dumpbin /dependents target\release\sheepcote.exe` 升级为强断言（确认无 `ghostty-vt.dll` 或 MinGW/Zig 运行期 DLL）；
   * Linux musl：`! readelf -d target/x86_64-unknown-linux-musl/release/sheepcote | grep '(NEEDED)'`。
4. **覆盖率门禁**：保持 `cargo llvm-cov` 对 `sheepcote-runtime` 的 `>= 85%` 行/区域覆盖率要求。

---

## 6. 分阶段实施计划与文件改动清单

### Stage 1：工具链、协议、配置与 Holder 像素扩展
* [Cargo.toml](file:///root/workspace/sheepcote/Cargo.toml) & [crates/sheepcote-runtime/Cargo.toml](file:///root/workspace/sheepcote/crates/sheepcote-runtime/Cargo.toml)：升级 MSRV 至 `1.96`，切换依赖至 `libghostty-vt (kitty-graphics)`，移除 `alacritty_terminal`/`vte`/`rustix` workaround。
* [crates/sheepcote-core/src/config.rs](file:///root/workspace/sheepcote/crates/sheepcote-core/src/config.rs) & [sheepcote.example.toml](file:///root/workspace/sheepcote/sheepcote.example.toml)：新增 `[worker].vt_scrollback_bytes`、`[worker].vt_kitty_image_storage_bytes`、`vt_scrollback_lines` 兼容换算，以及 `[herdr].default_shell`（含单字符串/数组反序列化与非空校验，并在示例白名单补充 `["zsh"]`）。
* [crates/sheepcote-proto/src/frame.rs](file:///root/workspace/sheepcote/crates/sheepcote-proto/src/frame.rs)、[crates/sheepcote-proto/src/methods/terminal.rs](file:///root/workspace/sheepcote/crates/sheepcote-proto/src/methods/terminal.rs)、[schema/current.openrpc.json](file:///root/workspace/sheepcote/schema/current.openrpc.json)：向后兼容扩展 `FactsPayload`（含 `serde(alias)`）与 `TerminalAttachParams { cols, rows }`；同步更新 `schema_guard.rs`、`runtime_coverage.rs`、`parity_suite.rs` 中 3 处 `FactsPayload` 字面量。
* [crates/sheepcote-core/src/holder_ipc.rs](file:///root/workspace/sheepcote/crates/sheepcote-core/src/holder_ipc.rs)、[crates/sheepcote-holder/src/ipc_server.rs](file:///root/workspace/sheepcote/crates/sheepcote-holder/src/ipc_server.rs)、[crates/sheepcote-holder/src/pty_unix.rs](file:///root/workspace/sheepcote/crates/sheepcote-holder/src/pty_unix.rs)、[crates/sheepcote-runtime/src/holder_client.rs](file:///root/workspace/sheepcote/crates/sheepcote-runtime/src/holder_client.rs)：向后兼容扩展 `HolderFrame::Resize` 的可选 `pixel_width`/`pixel_height` 并在 Unix `PtySize` 与 `trigger_redraw` 中保留透传。

### Stage 2：重写 `vt.rs`（`libghostty-vt` + Single VT Actor Thread）
* 重写 [crates/sheepcote-runtime/src/vt.rs](file:///root/workspace/sheepcote/crates/sheepcote-runtime/src/vt.rs)：
  * 保留 `Osc7501Scanner`；
  * 实现 `VtSession`（`Terminal`、`KeyEncoder`、`kitty-graphics` 限额、`on_pty_write` 含 `suppress_pty_write`、`applied_offset`、双档位 `VT Formatter`、`PLAIN Formatter (unwrap+trim)`、增量尾部窗口 `MatchOutput`、`StreamGap` `CAN` 复位、Focus 模式查询与 `Facts` 应用）；
  * 实现 `VtActorHandle` 与 `sheepcote-vt` 常驻 OS 线程及优雅 `shutdown()`；
  * 实现向后兼容 + 扩展修饰键/功能键的 `KeyEncoder` 封装与全量单测。

### Stage 3：改造 `terminal.rs`、`hub_relay.rs`、`router.rs` 与 `herdr/adapter.rs`
* [crates/sheepcote-runtime/src/services/terminal.rs](file:///root/workspace/sheepcote/crates/sheepcote-runtime/src/services/terminal.rs)：
  * 接入 `VtActorHandle` 与 `PtyReply` 后台任务（双条件抑制：活跃观察者抑制 + `replay_until_offset` 历史回放抑制）；
  * 实现 `PendingSnapshot` → `Streaming` 的 `applied_offset` 水位去重；
  * 实现 `attach` 初始 `cols`/`rows` 一步 resize；
  * 实现 Active Viewer 仲裁与多观察者 `Frame::resize` 广播；
  * 实现 `Focus` 转发与 `Facts` 颜色/像素/只读同步；
  * 实现退出终端 `1 MiB` 文本冻结 + 释放 `VtSession` + `64 条 / 24h` LRU 淘汰；
  * 实现 `wait(OutputContains)` `50 ms` 节流 + 增量窗口复核；
  * 适配 `read` 为 `async fn`、`keys` 走 `KeyEncoder`、`run` 失败清理 `VtSession`。
* [crates/sheepcote-runtime/src/hub_relay.rs](file:///root/workspace/sheepcote/crates/sheepcote-runtime/src/hub_relay.rs)：在 `RelayPeer` 增加 `drop_outbound_resize` 按末端客户端 `FeatureFlag::ResizeNotifications` 过滤 `worker -> client` 方向 `FrameKind::Resize`。
* [crates/sheepcote-runtime/src/services/router.rs](file:///root/workspace/sheepcote/crates/sheepcote-runtime/src/services/router.rs) & [crates/sheepcote-runtime/src/lib.rs](file:///root/workspace/sheepcote/crates/sheepcote-runtime/src/lib.rs)：适配 `terminals.read(p).await` 与新配置项初始化/热重载。
* [crates/sheepcote-transport/src/herdr/mod.rs](file:///root/workspace/sheepcote/crates/sheepcote-transport/src/herdr/mod.rs)、[handshake.rs](file:///root/workspace/sheepcote/crates/sheepcote-transport/src/herdr/handshake.rs) & [adapter.rs](file:///root/workspace/sheepcote/crates/sheepcote-transport/src/herdr/adapter.rs)：`HerdrConfig` 透传 `default_shell` 并按“`[herdr].default_shell` → `$SHELL` basename → 平台默认”解析无参 `terminal.run` 默认 Shell（`line`/`cmd` 字符串保持 `sh -c`）；`terminal.attach` 透传 `cols`/`rows` 并移除合成 `Frame::resize`，确认 `ResizeNotifications` 协商一致。

### Stage 4：CI 门禁、集成测试补全与文档同步
* [.github/workflows/ci.yml](file:///root/workspace/sheepcote/.github/workflows/ci.yml)：统一安装锁定版本 Zig + 缓存 + 强化 Windows `dumpbin` 审计。
* [crates/sheepcote-runtime/tests/runtime_coverage.rs](file:///root/workspace/sheepcote/crates/sheepcote-runtime/tests/runtime_coverage.rs) & [tests/herdr_compat.rs](file:///root/workspace/sheepcote/tests/herdr_compat.rs)：补齐全部新增路径覆盖，确保 `llvm-cov >= 85%`。
* 同步更新 [docs/designs/sheepcote_runtime.md](file:///root/workspace/sheepcote/docs/designs/sheepcote_runtime.md)。

---

## 7. 测试与验收矩阵

### 7.1 单元测试与运行时专项测试

| 测试项 | 验证要点 |
| :--- | :--- |
| **Attach 水位去重零竞态** | 在 `Snapshot` 执行期间并发注入多批 `Output`（覆盖 `end <= snap_offset`、跨水位 `start < snap_offset < end`、`start >= snap_offset` 三种情况），验证观察者收到的字节流与连续流语义完全一致、零丢零重。 |
| **`reconcile` 历史回放 `WRITE_PTY` 抑制** | 向存活 `holder` 写入含 DA1/DSR 查询的历史数据后重启 `TerminalService` 执行 `reconcile_existing_holder`，验证回放阶段零幽灵应答写回 PTY；追平 `current_offset` 后新到达的 DA1 查询才触发正常自动应答。 |
| **退出终端内存冻结与 LRU** | 终端自然退出后 `VtSession` 立即从 VT Actor 移除；`terminal.read(Some(5))` 仍能从 `frozen_exit_text` 正确返回；连续退出 70 个终端后表内已退出条目自动淘汰至 `<= 64` 条。 |
| **`wait(OutputContains)` 节流与增量匹配** | 构造 5 MiB scrollback + 高频刷屏场景，验证 `wait(OutputContains)` 不会打满单 VT 线程且能稳定命中跨列折行子串；验证清屏重绘场景触发全量复核零漏检。 |
| **Attach 初始尺寸消抖** | `herdr-app` 调 `terminal.attach { cols: 100, rows: 30 }` 到当前 `120x40` 终端，验证仅下发一次 `100x30` First Paint 且不再触发合成二次重绘。 |
| **First Paint vs ViewportOnly 快照** | First Paint 含 scrollback + 视口 + 完整模式（DECTCEM/Bracketed Paste/Mouse/Alt Screen/Kitty Keyboard）+ 前导 `CAN`；超 `attach_backlog_limit / 2` 自动降级 `ViewportOnly`；`> 4 MiB` 慢观察者重置不含 scrollback。 |
| **`HubRelay` 跨机 `Resize` 过滤** | 远程 Worker 终端被 Client A（协商 `ResizeNotifications`）和 Client B（未协商）经 Hub 同时 attach，Client A Resize 后验证仅 Client A 侧同级支持者收到广播，Client B 不会收到 `FrameKind::Resize`。 |
| **Holder 像素级 Resize 与 Kitty Graphics** | 活跃观察者发送带 `cell_width_px`/`cell_height_px` 的 `Facts`，验证 Unix PTY `TIOCGWINSZ` 读出精确 `ws_xpixel`/`ws_ypixel` 且 `trigger_redraw` 复原后不归零；验证 Kitty Graphics 图片存储受 `vt_kitty_image_storage_bytes` 约束。 |
| **`KeyEncoder` 模式感知与 `Focus` 转发** | 验证普通/DECCKM/Kitty Keyboard 下按键编码及旧键名 100% 兼容；验证仅开启 `?1004h` 时转发 `\x1b[I`/`\x1b[O` 且不影响人类草稿锁。 |
| **`herdr` 默认 Shell 解析优先级** | 验证 `[herdr].default_shell`（单字符串与数组形式）覆盖 `$SHELL`；未配置时从 `$SHELL=/bin/zsh` 提取裸命令名 `["zsh"]` 并通过 `WorkerLocalSandbox` 裸名白名单；`$SHELL` 为空时回退 `["sh"]`；`line`/`cmd` 字符串命令始终保持 `["sh", "-c", ...]`；空 `default_shell` 配置校验报错。 |
| **资源清理** | `TerminalService::shutdown()` 后 `sheepcote-vt` 线程干净退出，无句柄/线程泄漏。 |

### 7.2 端到端验收

1. **全量自动化测试**：`cargo test --workspace`、`parity_suite`、`backpressure_relay`、`holder_recovery`、`herdr_compat`、`schema_guard` 全绿；`cargo llvm-cov >= 85%`。
2. **四平台 CI 静态链接门禁**：Linux glibc（`ldd`）、Linux musl（`readelf -d` 零 `NEEDED`）、macOS（`otool -L`）、Windows MSVC（`dumpbin /dependents`）全部无第三方运行期共享库依赖。
3. **真实客户端与 TUI 联调**：用 `herdr-app` / `hc attach` 联调 **Claude Code / Codex / Neovim / htop / 图像预览工具（Kitty Graphics & Sixel）**，验证重连历史完整、Bracketed Paste/`Shift+Enter`/鼠标正常、多端 Resize 同步无闪烁、像素查询准确、`> 4 MiB` 慢链路恢复平稳。

---

## 8. 风险清单与缓解措施

| 风险 | 影响 | 缓解措施 |
| :--- | :--- | :--- |
| **Zig 版本与 `libghostty-vt-sys` 强耦合** | 本机或 CI Zig minor 版本不匹配导致编译失败 | 在 CI 通过 `env.ZIG_VERSION` 锁定，并在仓库文档标注 Zig/Rust 工具链要求与离线环境变量指引。 |
| **Windows MSVC / Linux musl 交叉静态链接异常** | 静态库 CRT 或链接器符号冲突 | 在 Stage 1 优先跑通四平台 CI 矩阵与链接审计，全部验证通过后再合入主分支。 |
| **`ViewportOnly` 选区格式化与 `extra` 标志交互差异** | 某些版本 `libghostty-vt` 设置 `selection` 后可能省略部分 terminal-level 模式输出 | Stage 2 编写专门单测逐项断言 AltScreen/DECTCEM/Bracketed Paste/Mouse/Kitty Keyboard/光标输出，不足处由薄包装显式补全。 |
| **单终端极端刷屏拖慢共享 VT 线程** | 影响同节点其他终端的 `read`/`Snapshot` 响应延迟 | 整块批量 `vt_write(&chunk)` + `wait` `50 ms` 节流与增量窗口 + 延迟监控指标；必要时 `VtActorHandle` 内部可无感扩展为 2–4 线程按 `terminal_id` 哈希分片池。 |
| **Kitty 图像 + Scrollback 内存叠加** | 32 并发终端同时存大图和高历史占用较高内存 | 双重硬上限约束：`vt_scrollback_bytes`（默认 `10 MiB`）+ `vt_kitty_image_storage_bytes`（默认 `16 MiB`），且终端退出即冻结纯文本释放全部 C 层内存。 |
