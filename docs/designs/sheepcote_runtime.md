# sheepcote：Rust OpenRPC 双栈多 Agent 调度底座设计文档

*   **Author:** maojiaxing
*   **Status:** Approved
*   **Date:** 2026-12-04

--------------------------------------------------------------------------------

## Overview

`sheepcote` 是为上层多 Agent 调度系统构建的跨平台 Rust 运行时底座，面向个人开发者以及 5–10 人研发团队（目标规模约 50 个并发 Agent）。

它在同一套 OpenRPC（JSON-RPC 2.0）契约下整合了两类互补能力：一是面向交互式终端与二进制流的无头控制能力（借鉴 `herdr-core` 的 PTY 托管、9 字节分帧流控与 Schema 守卫），二是面向跨网多机协作的异步调度能力（借鉴 `myco` 的出站反向 NAT 穿透、租约消息队列、离线附件交付与细粒度鉴权审计）。核心系统对外暴露 8 个正交控制面命名空间（`system`、`terminal`、`filesystem`、`store`、`agent`、`inbox`、`events`、`machine`），在全双工 Framed 传输栈（SSH Framed 与 WebSocket Framed，含客户端直连与 Worker 反向隧道）上保持 100% 功能对等（同时提供 `POST /v1/rpc` 与 SSE `/v1/events` 作为非流式 HTTP 降级入口，以及 `--via` 外部管道穿透），并在 Linux、macOS 与 Windows（含 Hub 部署在 Windows 上）三端输出无第三方运行期 C/OS 共享库依赖的单一自包含可执行产物，全程以非特权 OS 用户运行。

## The Problem

构建跨机器、跨网络的多 Agent 调度系统时，现有开源底座存在三类直接工程阻碍：

1. **能力割裂，运维与协议面双份维护**：`herdr-core` 侧重无头 PTY 终端、OpenRPC 契约与二进制分帧，但缺少面向多机异步协作的逻辑参与者注册表、租约式离线消息队列、出站反向 NAT 穿透以及多用户细粒度权限边界；`myco` 侧重 Hub/Runner 反向穿透与租约收件箱，但缺少统一的终端 PTY 生命周期托管、高吞吐流式二进制通道与跨栈一致的 OpenRPC 控制契约。拼接两套系统会导致身份体系、传输隧道、事件流和状态存储重复建设。
2. **双传输栈与跨平台（尤其 Windows Hub）适配断裂**：受控机器分布在开发机（Windows/macOS）、内网服务器与公网主机之间，网络策略涵盖出站 HTTPS/WebSocket、SSH 密钥接入、单向正向拨入以及外部管道（`kubectl exec`/`wsl.exe`）穿透。依赖系统 OpenSSH（`sshd` 与 `ControlMaster`）、POSIX 信号（`SIGHUP`）、Unix 域套接字 `SO_PEERCRED`、`/proc` 进程探测或文件原地替换的设计在 Windows（尤其是 Windows Hub）上无法直接运行，迫使业务层引入平台与传输分支。
3. **上层调度缺少可靠原语、事务一致性与版本解耦**：面向 5–10 人、50 个并发 Agent 的协作场景，上层调度系统需要异步任务查询/取消原语、过期 Worker 栅栏令牌、实时状态事件、多用户终端与路径隔离、全链路追踪 ID 以及防 Agent 死循环消耗 Token 的熔断限制。同时，手写纯文件 WAL 与手动引用计数 GC 缺乏跨实体原子事务，并在 Windows Defender 实时扫描下易遭遇 `ERROR_SHARING_VIOLATION` 锁冲突；而把高频变动的厂商 CLI 适配器和多协议 LLM 代理内置于核心二进制会将其发版周期与外部工具变更绑定。

`sheepcote` 的解决思路是：以单一自包含 Rust 二进制统一双栈传输（内嵌 `russh` + `axum`/WebSocket，辅以 `--via` 外部管道穿透）、加固兼容 `herdr-core` 9 字节帧头的多路复用通道、以 `redb`（自适应 Group Commit）+ 事务外 I/O 池解耦的不可变磁盘 `blobs/` 提供事务化持久化，并将内核 8 原语与外围生态（Runner、Provider 代理、Skill 指令包同步、Cron/Webhook）沿公开 OpenRPC 契约分期解耦交付。

## Goals

*   **G1 — 单一 OpenRPC 契约与 Framed 双栈 100% 功能对等**：8 个内核命名空间（含上层调度原语 `inbox.get/list/cancel` 与 `inbox` 生命周期事件）由 Rust 类型自动生成 OpenRPC 契约；SSH Framed 与 WebSocket Framed（客户端直连与 Worker 反向隧道）通过同一套参数化 CI 对等测试套件，业务路由层无传输分支；`POST /v1/rpc` 与 SSE `/v1/events` 作为非流式 HTTP 降级入口直连同一路由。
*   **G2 — 兼容 `herdr-core` 9 字节帧头并隔离慢流背压**：保持 9 字节帧头（`kind = 0..=6`、`HelloParams.framed` 与 `server.status` 别名、Channel 0 `system.ping` 保活），扩展帧严格经 `hello` 能力位协商；在并发慢读场景下防止通道死锁与控制面队头阻塞，Hub 进程内部控制面转发与排队 P95 目标延迟 `< 50 ms`、每中继通道缓冲 `<= 256 KiB` 且全局中继缓冲硬上限 `128 MiB`。
*   **G3 — 跨平台（含 Windows Hub）、零 OS 管理员依赖与自包含产物**：Linux、macOS、Windows 三端均输出无第三方运行期 C/OS 共享库依赖的单一可执行产物（Linux 支持 musl 静态链接，macOS/Windows 仅依赖 OS 系统库，平台差异见 §7），全程以非特权 OS 用户运行；CI 覆盖 `(Linux Hub/Worker)`、`(Windows Hub/Worker)` 与 `(Windows Hub <-> Linux Worker)` 三组双栈对等验证。
*   **G4 — 事务一致性、无删除-复用竞态 Blob GC 与进程重启保活**：Hub 结构化状态通过 `redb` 单写者 Actor（自适应 Group Commit，目标吞吐 SLO `>= 150 RPC/s`）原子提交，大对象磁盘操作与元数据事务解耦以消除 GC 异步删除与并发复用上传的竞争；数据库升级前自动备份、不兼容降级拒绝启动；交互式 PTY 在 `core` 重启时由每节点独立 `holder` 守护进程保活，Hub 重启后保留终端归属权。
*   **G5 — 面向 5–10 人 / ~50 Agent 的隔离、防失控与在线/离线故障排查**：Hub 权威写操作支持按 `(principal.id, method, idempotency_key)` 隔离的 24 小时幂等；Hub 维护唯一按 `Principal` 的 ACL 真相源，Worker 强制执行本机能力上限沙箱（且零入站网络监听）；内核强制执行 `max_hops = 10`、`max_fanout = 5`、双层 `inbox.send` 限流与 2 级并发隔离（`Immediate` / `LongWait`）；全链路透传 `trace_id`，提供在线类型化查询（`system.inspect` / `*.list`）与离线 `sheepcote debug db-dump`。
*   **G6 — 核心与外围生态按契约解耦**：阶段 1–3 交付完整内核、Hub 多跳路由与跨 OS 双栈 CI 门禁；MCP（Model Context Protocol）工具拦截下沉至宿主机外围包装层 `sheepcote mcp serve`（保持 `machine.exec_stream` 字节透明）；跨机 LLM Provider 代理、`sheepcote-runner`（外部多厂商 CLI Agent 适配层）、Skill（面向 AI Agent 的版本化指令、脚本与参考资料包）同步与 Cron/Webhook 在阶段 4+ 作为独立扩展演进，且凭据零入库。

## Non-Goals

*   **不做任务 DAG 编排与工作流状态机**：依赖图调度、重试编排策略与状态机归属上层多 Agent 调度系统，底座仅提供原语、租约队列与事件流。
*   **不做多 Hub 集群联邦与跨地域高可用复制**：5–10 人 / ~50 Agent 规模下仅支持单逻辑 Hub 拓扑，不引入分布式共识（Raft/Paxos）或多活冲突解决。
*   **不做计费与用量账单系统**：不包含面向计费的按主体用量统计与账单能力；仅保留防死循环与防滥用的技术性速率/并发/深度熔断。
*   **不做图形化 Web UI**：仅提供 CLI、OpenRPC 契约与可观测指标端点，前端界面归属外部客户端。
*   **不在内核耦合 LLM 参数、Prompt 模板或厂商 CLI / ACP（Agent Client Protocol）Harness**：核心 crate 严禁依赖特定大模型厂商协议或 Claude/Codex CLI 命令行格式。
*   **v1 不实现公网中继端到端加密（Hub E2EE）、端到端调用方验签与密文密钥同步**：v1 信任传输层加密（SSH / TLS 1.3 + mTLS）与 Worker 本机能力上限沙箱，仅在 `params._meta` 与 `inbox`/`store` 元数据预留扩展位（如 `content_encoding`）供后续版本与端到端加密统筹增补；禁止将原始 API Key 或节点私钥（明文或密文）写入 `store` 或 `state.redb`。

## Open Questions

当前无未决阻塞问题。

## Critical User Journeys (CUJs)

### CUJ 1：跨机多 Agent 异步委派、离线附件交付与上层调度可控取消

*   **Given**：Hub（运行在 Windows 或 Linux 上）已启动且有 2 个已认证用户与多个 Worker 节点在线；`agent-A`（经 SSH 反向隧道连接）与 `agent-B`（当前离线，后续将经 WebSocket 反向隧道上线）已在 Hub 注册，且 `agent-B.allow_from` 允许上层调度系统的 `Principal` 投递；`agent-B` 未被授予宽泛的 `inbox:*` 命名空间读权限。
*   **When**：上层调度系统先将一份 20 MiB 产物经 `store.stream_put_begin` 上传至 `namespace = "inbox:thr_01"` 获取带 `sha256` 的 `StoreRef`，再携带 `idempotency_key`、`trace_id`、`thread_id = "thr_01"` 与 `attachments = [StoreRef]` 调用 `inbox.send` 向 `agent-B` 派发任务（随后发起方断开连接）；稍后 `agent-B` 经 WebSocket 上线并执行 `inbox.poll` 获取带 `lease_id` 的任务，并凭 `msg_id` 上下文调用 `store.stream_get_begin` 拉取附件。若调度系统在中途决定中止分支任务，调用 `inbox.cancel`；否则 `agent-B` 执行完成并凭有效 `lease_id` 调用 `inbox.reply`（可携带回复附件 `StoreRef`）。
*   **Then**：
    *   `inbox.send` 重复提交同一 `idempotency_key` 仅产生 1 条消息；过期 Worker 凭旧 `lease_id` 提交 `reply`/`fail` 返回 `ErrorKind::Conflict`。
    *   `inbox.send` 在同一事务内校验 `StoreRef` 存在且发送者有读权；`agent-B` 经不同传输栈仍可凭消息级隐式读授权拉取并校验 20 MiB 附件，且 `inbox_archive` 中的回复附件在 30 天保留期内不会被后台 GC 误删。
    *   上层调度系统经 `events.subscribe`（或 SSE `/v1/events`）实时收到 `InboxStateChanged` 事件，或在断线收到 `ResyncRequired` 哨兵后通过 `inbox.get`/`inbox.list` 查回最终结果；触发 `inbox.cancel` 后，`queued` 消息立即转 `failed(cancelled)`，运行中消息推送 `InboxCancelRequested`（若租约超时仍未结束则直接转 `failed(cancelled)` 不复活），且 `Immediate` 并发类请求不受 `LongWait` 请求阻塞。

### CUJ 2：Windows Hub 部署、多形态穿透接入与慢速流背压隔离

*   **Given**：一台 Windows 主机以非特权用户计划任务（或可选 Windows Service）运行 `sheepcote hub`（监听内嵌 `russh` `:2222`、`axum` HTTPS/WSS `:8443` 与受当前 OS 用户边界保护的 Named Pipe `LocalIpc` 端点，未安装系统 OpenSSH Server）；一台位于 NAT 后的 Linux 开发机与一台 Windows 笔记本无公网 IP；另有一台受限容器节点通过 `machine.add --via` 管道接入。
*   **When**：Linux 开发机与 Windows 笔记本分别使用 Hub 签发的短期入网 Token 执行 `sheepcote connect <hub> --token <short_token>` 完成接入并建立 SSH / WebSocket 反向隧道（Worker 零入站监听），受限容器经 `machine.add --via` 接入并执行一次 `machine.exec`；随后客户端 A 经 Hub 向 Linux 开发机发起 200 MiB `filesystem.download_begin` 并限速至 10 Mbps / 50 ms RTT 仿真慢读，同时客户端 B 经同一条 Hub↔Linux 隧道执行 `system.status`、`agent.list` 与交互式 `terminal.send`。
*   **Then**：
    *   反向隧道与受限 `--via` 节点均经统一 `Principal` 体系完成鉴权，本机 `LocalIpc` 依托 OS 用户边界接入；受限容器 `machine.exec` 返回正常结果；Framed 双栈下全部 8 命名空间返回一致结果与错误码，两端并发打开的 `Channel >= 1` 按响应方奇偶规则无碰撞。
    *   Hub 对客户端 A 的慢流维持单通道 `<= 256 KiB` 缓冲（且受全局 `128 MiB` 中继缓冲上限约束）并向上游停发 `CREDIT`，客户端 B 的 Channel 0 RPC、Channel 0 `system.ping` 心跳与 PTY 按键在 Hub 内部转发 P95 `< 50 ms`，隧道不死锁、不误踢下线。
    *   客户端 A 异常断开 TCP 连接时，Hub 经 RAII 清理立即向 Linux 节点注入 `FrameKind::Close` 并回收重映射表项，无通道或在线状态泄漏。

### CUJ 3：无头交互式 PTY 托管、人机防冲突、故障重启保活与进程树清理

*   **Given**：Linux 与 Windows Worker 节点以非特权 OS 用户运行 `sheepcote core`（Windows 运行在用户登录会话），并在首次 `terminal.run` 时自动以脱离会话方式拉起本机单实例 `sheepcote holder` 守护进程托管交互式 CLI 终端；人类开发者正在经 `terminal.attach` 观察该终端。
*   **When**：
    1. 人类正在输入未提交草稿时，Agent 以 `conflict_mode = respect_human` 调用 `terminal.send`；随后终端上报 `OSC 7501 status=blocked`，Agent 在不传 `conflict_mode = force` 时再次调用 `terminal.send`；
    2. 在子进程持续输出（或突发超过 `2 MiB` 触发环形缓冲溢出）期间，`core` 因计划内 `system.reload` 或异常崩溃重启；
    3. 任务结束后，上层调度器调用 `terminal.kill` 终止该终端及其派生子进程树。
*   **Then**：
    *   人类草稿活跃期内 `terminal.send` 立即返回 `ErrorKind::Busy { retry_after_ms }`（若人类停顿超 `draft_idle_timeout_s` 则自动释放草稿锁）；目标处于 `blocked` 且未传 `conflict_mode = force` 时返回 `ErrorKind::Blocked`。
    *   `core` 重启后经受当前 OS 用户边界保护的本地 IPC 端点重连存活 `holder`，托管子进程 PID 不变；输出突发时 `holder` 不阻塞子进程 `stdout`，经单 `2 MiB` 环形缓冲发出 `StreamGap` 通知 `core` 触发平台原生屏幕重绘（POSIX `SIGWINCH` / Windows `ResizePseudoConsole`）。
    *   Windows 节点通过 `terminal.report_status` 兜底 ConPTY 过滤自定义 OSC 的场景；执行 `terminal.kill` 后，POSIX 进程组与 Windows Job Object 均完整清除整棵子进程树无孤儿进程。

### CUJ 4：多用户隔离、抗 Hub 失陷沙箱、防失控熔断与零停服故障排查

*   **Given**：5–10 人团队共用 1 套 Hub（约 50 个 Agent），Hub 维护用户 A 与用户 B 的独立 `Principal` ACL 及 `terminals_active` 归属索引；每台 Worker 本地 `sheepcote.toml` 配置本机硬上限 `machine_allowed_roots` 与允许执行命令白名单 `allowed_exec_prefixes`。
*   **When**：
    1. 用户 B 试图注册劫持用户 A 的离线 `agent_id` 或向用户 A 的终端注入按键；同时模拟被攻陷的 Hub 伪造 `admin` 身份试图越界读写 `machine_allowed_roots` 之外的文件或执行未授权命令；
    2. 两个自治 Agent 出现 `inbox` 乒乓死循环，或单次 `Selector` 匹配 20 个 Agent 试图广播；
    3. 夜间出现某个 `inbox` 任务卡在 `held` 状态，拥有应用级 `role = "admin"` 的普通用户（无需 OS 管理员权限）在线排查，随后在 Hub 停机状态检查 `.bak` 离线备份。
*   **Then**：
    *   跨用户越权在 Hub `HubPolicyEngine` 被拒绝返回 `ErrorKind::Forbidden`；被攻陷 Hub 的越界文件与命令请求被 Worker `WorkerLocalSandbox` 直接拦截，Hub 与 Worker 各自写入带 `trace_id` 的本地审计日志。
    *   超过 `max_hops`、`max_fanout` 或每 Agent/每主体 `inbox.send` 限流的投递返回 `ErrorKind::QuotaExceeded` / `RateLimited`，阻断无限循环。
    *   运维人员无需 OS 管理员权限且无需停服，通过类型化 `system.inspect`（含活跃 `held` 租约与待清理计数摘要）配合 `inbox.list`/`inbox.get` 串联 `trace_id` 定位卡死租约；Hub 停机或检查 `.bak` 备份时运行纯离线 CLI `sheepcote debug db-dump --db-path <file>` 导出脱敏状态。

--------------------------------------------------------------------------------

## Technical Plan (Architecture)

### 1. 系统拓扑、角色与统一命名

全系统统一使用 **`machine`** 表示受控主机节点（路由字段统一为 `machine: Option<String>`，`None` 表示当前所连 Hub 或本机节点）。系统全程以非特权 OS 用户运行（监听非特权端口 `:2222` 与 `:8443`，无 Linux `root` / Windows 系统管理员运行依赖），由 3 类进程角色组成：

```text
                       +---------------------------------------------+
                       |     Upper Multi-Agent Scheduler / CLI       |
                       | (LocalIpc | SSH russh | WS | HTTP RPC/SSE   |
                       |  | --via Pipe)                              |
                       +----------------------+----------------------+
                                              |
          +-----------------------------------v-----------------------------------+
          |            sheepcote hub (Linux/macOS/Windows, Non-Privileged)        |
          |  +---------------------+ +--------------------+ +------------------+  |
          |  | Embedded russh:2222 | | Axum HTTPS/WSS:8443| | LocalIpc OpenRPC |  |
          |  | (sheepcote-connect  | | /v1/websocket      | | sheepcote.sock / |  |
          |  |  sheepcote-tunnel)  | | /v1/tunnel/{id}    | | Named Pipe       |  |
          |  |                     | | /v1/rpc, /v1/events| | (OS User ACL)    |  |
          |  +----------+----------+ +---------+----------+ +--------+---------+  |
          |             +----------------------+---------------------+            |
          |                                    v                                  |
          |         Unified Principal Auth + HubPolicyEngine + RpcRouter          |
          |   +--------------------------------+-------------------------------+  |
          |   v                                                                v  |
          | Authoritative Hub State                     Multi-Hop Channel Relay   |
          | * redb (Group-Commit Actor + Read Tx)       * (src_conn,ch)<->(dst)   |
          | * blobs/ (Off-Actor Pool + gc_candidates)   * 256 KiB/ch (128 MiB cap)|
          | * audit/YYYY-MM-DD.jsonl (Runtime Async)    * Responder-Alloc Parity  |
          | * Services: agent, inbox, store, events     * conn_id CAS Eviction    |
          +---------------+---------------------------------------+---------------+
                          | Reverse Tunnel (default,              | Reverse Tunnel /
                          |  SSH or WSS dual-stack)               | --via Pipe (machine.add)
          +---------------v--------------+        +---------------v--------------+
          | sheepcote core (Linux/macOS) |        | sheepcote core (Windows)     |
          | * Zero Inbound Network Ports |        | * User-Session Task (NOT S0) |
          | * LocalIpc + Local Audit Log |        | * Zero Inbound Network Ports |
          | * WorkerLocalSandbox         |        | * LocalIpc + Local Audit Log |
          | * libghostty-vt (VT Actor)   |        | * WorkerLocalSandbox + VT    |
          +---------------+--------------+        +---------------+--------------+
                          | Holder IPC (OS User ACL)              | Holder IPC (OS User ACL)
                          | Auto-spawned detached daemon          | Auto-spawned detached daemon
          +---------------v--------------+        +---------------v--------------+
          | sheepcote-holder (1/host)    |        | sheepcote-holder (1/host)    |
          | * Network-free, Zero-Parser  |        | * Network-free, Zero-Parser  |
          | * Single 2 MiB Offset Ring   |        | * ConPTY + Windows Job Obj   |
          |   + Explicit StreamGap       |        | * Single 2 MiB Offset Ring   |
          +------------------------------+        +------------------------------+
```

*   **权威状态与部署模式**：
    *   **Hub 权威托管**：`principals`（运行时唯一真相源）、`enrollment_tokens`（一次性短期入网 Token）、`machines`（`--via` 外部管道节点注册表）、`terminals_active`（活跃终端归属权与标签索引）、`agent.*`、`inbox.*`、`store.*`（含 `inline_blobs` 与磁盘 `blobs/`）、全局 `events.*`、`idempotency`（仅覆盖 Hub 权威写操作：终态落盘、活跃 `in_progress` 驻内存）、跨机路由表、唯一按 `Principal` 鉴权的 `HubPolicyEngine` 与 Hub 本地审计日志。
    *   **Worker `core` 本地执行（零入站网络监听）**：`terminal.*`（对接本机 `holder`）、`filesystem.*`、`machine.exec` / `machine.exec_stream`，本地落盘 Worker 侧审计日志 `audit/YYYY-MM-DD.jsonl`，并强制执行**本机能力上限沙箱**（`machine_allowed_roots` + `allowed_exec_prefixes`）。Worker 端不运行任何入站 `russh`/`axum` 网络监听，始终通过以下两种方式接入 Hub：
        *   **默认反向隧道入网**：Hub 签发一次性短期入网 Token（如 TTL 15 分钟），Worker 通过 **`sheepcote connect <hub> --token <short_token>`**（WSS 走 `POST /v1/enroll`，SSH 走 `sheepcote-enroll` 专有子系统，首次入网支持 `--hub-fingerprint` 或显式 `--trust-on-first-use` 钉扎 Hub 指纹）生成并绑定本地 Ed25519 密钥/长期节点 Token 后，建立 SSH 或 WSS 出站反向隧道（100% 双栈对等）。
        *   **外部管道穿透（`machine.add --via`）**：针对无出网或受限容器主机，调用方或 Hub 经 `machine.add --via` 注册外部管道命令（如 `kubectl exec -i`、`wsl.exe`、标准 SSH 管道），启动远端 `sheepcote connect --stdio` 桥接至远端本机 `LocalIpc` 端点。
    *   **单机合并模式（Standalone）**：通过 `sheepcote hub --with-local-worker`（或 `role = "standalone"`）在同一进程内直连挂载本机 Worker（默认 `machine_id = "local"`，`machine: None` 路由至 `"local"`）；同机拆跑独立 Hub 与 Worker 须使用不同 `<state_dir>`。
*   **每节点单一 `sheepcote-holder` 守护进程与自动拉起**：
    *   每台 Worker 主机运行 1 个独立、无网络、无 VT 解析器的 `sheepcote-holder` 守护进程，内部维护每终端单条 `2 MiB` 按 `stream_offset` 索引的环形缓冲（永不阻塞子进程 `stdout`，溢出时向 `core` 发送显式 `StreamGap`）。
    *   `sheepcote core` 在启动（或首次 `terminal.run`）时探测受当前 OS 用户边界保护的本机 `holder` 端点（POSIX `0700` 运行目录 + `0600` Socket；Windows 当前用户 SID DACL + 拒绝远端客户端）；若未运行，由 `core` 自动以脱离会话方式拉起 `sheepcote holder` 并完成重连。本地 IPC 遵循 `herdr-core`/`tmux`/`ssh-agent` 的 OS 用户信任边界模型（同 OS 用户下不隔离恶意子进程，多用户或不可信本地负载须使用独立 OS 账号或容器隔离）。
*   **上层多 Agent 调度系统对接**：上层调度器作为独立客户端以专用 `Principal` 连接 Hub，通过 8 个命名空间原语完成编排，底座不持有 DAG 状态。

### 2. Crate 依赖边界（有向无环图 DAG）

共享跨层边界库命名为 **`sheepcote-core`**（crate 名与 Worker 进程子命令 `sheepcote core` 属于不同命名空间，Rust crate 名不影响 CLI 子命令；代码引用时统一使用 `sheepcote_core::` 路径以示区分），且严格限定为轻量 trait/DTO、`HolderIpcProto` 与零网络依赖的底层 `local_ipc` 套接字/管道辅助模块（不含加密、HTTP/SSH 或路径规范化重依赖），具体 `HubPolicyEngine` 与 `WorkerLocalSandbox` 置于 `sheepcote-runtime`：

```text
                    +---------------------------------------------------+
                    |  sheepcote-proto (Zero I/O: OpenRPC, 9B Frame)    |
                    +-------------------------+-------------------------+
                                              |
                                              v
                    +---------------------------------------------------+
                    |  sheepcote-core (Traits/DTOs, InboundPort,       |
                    |  TransportDialer, HolderIpcProto, local_ipc base) |
                    +-------+-----------------+-----------------+-------+
                            |                 |                 |
                            v                 v                 v
               +------------------+  +------------------+  +------------------+
               |sheepcote-storage |  |sheepcote-transport| |sheepcote-holder  |
               |(redb + off-actor |  |(russh, axum 0.8, |  |(Network-free PTY |
               | blobs/, no audit)|  | WS, SSE, --via)  |  | + Win Job Object)|
               +--------+---------+  +--------+---------+  +--------+---------+
                        |                     |                     |
                        v                     |                     |
               +------------------+           |                     |
               |sheepcote-runtime |           |                     |
               |(concrete storage,|           |                     |
               | audit, policy,   |           |                     |
               | sandbox, relay,  |           |                     |
               | 8 services, VT;  |           |                     |
               | no holder crate) |           |                     |
               +--------+---------+           |                     |
                        |                     |                     |
                        +----------+----------+----------+----------+
                                   |                     |
                                   v                     |
                    +------------------------------------+--------------+
                    |        sheepcote (Root CLI Binary Assembly)       |
                    +---------------------------------------------------+
```

*   **Crate 依赖边界**：
    *   `sheepcote-holder` 仅依赖 `sheepcote-proto` 与 `sheepcote-core`（复用其中的 `HolderIpcProto` 与零网络 `local_ipc`），不拉入任何 HTTP/SSH/加密依赖。
    *   `sheepcote-runtime` 直接依赖具体存储句柄 `sheepcote-storage`，不依赖 `sheepcote-holder` crate（仅经 `local_ipc` 与运行期 `holder` 守护进程通信），内置异步 `audit` 模块、具体 `HubPolicyEngine` 与 `WorkerLocalSandbox`，实现 `sheepcote-core` 的入站与服务端口（`RpcDispatcher`、`SessionAcceptor`、`EventStreamSource`、`Authenticator`、`HealthMetricsSource`）并接收根二进制注入的 `TransportDialer` 与 `ConfigReloader`。
    *   `sheepcote-transport` 依赖 `sheepcote-proto` 与 `sheepcote-core`，经入站端口路由请求并实现 `SessionTransport` 与 `TransportDialer`。
    *   阶段 4+ 外围生态（宿主机 `sheepcote mcp serve`、代理型 `provider`、独立 `sheepcote-runner`、Skill 同步与 Cron/Webhook）位于核心阶段 1–3 之外，仅消费公开 OpenRPC 契约。

### 3. 严格 JSON-RPC 2.0 / OpenRPC 契约与 8 个内核命名空间

#### 3.1 信封规范、核心数据模型与 `herdr-core` 兼容边界

*   **严格遵循 JSON-RPC 2.0**：顶层仅允许 `jsonrpc: "2.0"`、`id`、`method`、`params`；`POST /v1/rpc` 仅接受单条请求对象。写操作幂等键 `idempotency_key` 与分布式追踪字段 `traceparent`/`trace_id` 嵌套于 `params._meta` 可选对象内（v1 保留 `_meta` 自由扩展占位字段，不实现端到端请求验签逻辑）。
*   **核心共享结构**：
    *   `PrincipalRecord`: `{ id, roles, pubkey_fingerprints, cert_sha256_fingerprints, token_hashes, allowed_methods, allowed_namespaces: BTreeMap<String, NamespaceAccess>, allowed_machines }`（`roles` 为应用级角色：`admin`、`member`、`node`，与 OS `root`/管理员无关；`NamespaceAccess` 为 `Read`/`Write`/`ReadWrite`）。
    *   `StoreRef`: `{ namespace, key, version, size_bytes, sha256 }`。
    *   `AgentTarget`: `Id { agent_id }`（1:1 精确投递，支持离线排队）或 `Selector { match_labels: Map<String, String>, machine?: String, online_only: bool }`（AND 精确键值匹配）。
*   **幂等边界（仅限 Hub 权威 `redb` 写操作）**：`idempotency_key` 仅适用于 Hub 权威写操作（`inbox.send`、`store.put`/`delete`、`agent.register`、`machine.add`），按 `(principal.id, method, idempotency_key)` 隔离：活跃 `in_progress` 并发锁驻留 Hub 内存（并发重入立即返 `Busy`），终态结果（`completed`/`failed`，24 小时 TTL）与业务写在同一 `redb` 事务原子提交（跨 Hub 崩溃严格至多一次），参数哈希不一致返 `Conflict`。Worker 路由写操作（`filesystem.write/edit`、`terminal.send`、`machine.exec`）不提供运行时幂等承诺，由上层调用方自行保障幂等。
*   **开放枚举与 `herdr-core` 兼容边界**：`ErrorKind` 与 `FeatureFlag` 采用支持未知值兜底的开放反序列化模型；`HelloParams` 保留 `framed: bool` 兼容别名（与 `FeatureFlag::FramedBinary` 等价）；`server.status` 保留兼容别名路由至 `system.status`；`inbox`/`store` 元数据预留可选 `content_encoding` 扩展位。协议注册表仅声明每个方法的入参/出参 Schema 与错误码集合；入站 2 级并发分类（`Immediate` / `LongWait`，`system.ping` 直通）由 `sheepcote-runtime` 独立维护，不耦合进 `sheepcote-proto`。

#### 3.2 8 个命名空间方法规范

所有方法遵循 `<namespace>.<action>` 两段式命名（`rpc.discover` 为 OpenRPC 标准例外，`server.status` 为 `herdr-core` 兼容别名）：

| 命名空间 | 规范化方法列表 | 运行时并发分类 | 路由归属 | 关键契约说明 |
| --- | --- | --- | --- | --- |
| `system` | `system.hello`、`system.ping`、`rpc.discover`、`system.status`（别名 `server.status`）、`system.reload`、`system.inspect`、`system.principal_upsert`、`system.principal_revoke`、`system.principal_list`、`system.token_create` | `ping` 直通；其余 `Immediate` | 本端 / Hub | `system.ping` 为双栈统一 15 秒保活原语；`system.reload` 热重载配额与沙箱参数（不覆盖已轮换的 `redb::principals`）；`system.inspect` 导出会话、信用水位、活跃 `held` 租约与待清理统计摘要；`system.principal_*` 与 `system.token_create` 为 `role = "admin"` 专属在线主体与短期入网 Token 管理接口（吊销立即踢出对应活跃会话）。 |
| `terminal` | `run`、`list`、`get`、`read`、`send`、`keys`、`interrupt`、`wait`、`kill`、`label`、`report_status`；流式：`attach` | `wait` 走 `LongWait`；其余 `Immediate` | 按 `machine` 路由（Hub 持久 `terminals_active`） | `TerminalRecord` 含 `owner_principal_id` 与 `labels`（创建时落盘 Hub `terminals_active`）；`send` 支持 `conflict_mode`（`respect_human` / `no_draft_wait` / `force`）：基于人类 `attach` 输入时间（排除 `kind = 6`）与草稿行标记（按下 Enter、Ctrl-C 或空闲超 `draft_idle_timeout_s = 60s` 清除）判定，`respect_human` 检查 3s 静默窗与未提交草稿、`no_draft_wait` 仅检查 3s 静默窗，冲突立即返 `Busy { retry_after_ms }`；`wait` 强制显式 `until` 谓词与 `timeout_ms`；`report_status` 为 ConPTY 侧信道兜底。 |
| `filesystem` | `read`、`write`、`edit`；流式：`upload_begin`、`upload_finish`、`upload_abort`、`download_begin`、`download_abort` | `Immediate` | 按 `machine` 路由 | `read` 单次响应原文 `<= 1 MiB`（超出走流式下载）；`edit` 接收有序精确查找替换列表（要求每项在文件内恰好匹配 1 次，全量通过后原子落盘，失败返回具体下标与匹配次数）；数据块走 `Ch >= 1` 原始帧；`FilesystemUploadTarget` 支持 `Path` 与 `TerminalStaging { terminal_id, filename }`（写入 `<worker_state_dir>/staging/terminals/<terminal_id>/<sanitized_filename>`，受 Worker 配额限制、终端退出或 24h 自动清理）。 |
| `store` | `list`、`get`、`put`、`delete`；流式：`stream_put_begin`、`stream_put_finish`、`stream_put_abort`、`stream_get_begin`、`stream_get_abort` | `Immediate` | Hub 权威 | `put` 支持 `expected_version` 乐观锁与可选 `ttl_seconds`；`get` 内联返回上限 `<= 1 MiB`（且支持传入 `msg_id` 触发消息级隐式只读授权）；`delete` 保留 `tombstone` 默认 `7 天`；元数据预留 `content_encoding`；保持 `store` 为领域无关的原语（内核不做基于业务命名空间的关键字内容扫描，凭据零入库由各写入方与上层扩展在结构化 schema 层保障）。 |
| `agent` | `register`、`unregister`、`heartbeat`、`get`、`list` | `Immediate` | Hub 权威 | `AgentRecord` 含 `owner_principal_id`、`allowed_pollers`（授权辅助主体执行 `inbox.poll/ack/hold/release/reply/fail`）与 `allow_from`；`presence` 与 `last_seen_ms` 仅驻内存；同主体重连按单调 `conn_id` CAS 接管；`unregister` 遇未完结消息默认返 `Conflict`（`force = true` 置 `failed(agent_unregistered)`）。 |
| `inbox` | `send`、`poll`、`ack`、`hold`、`release`、`reply`、`fail`、`get`、`list`、`cancel` | `poll` 走 `LongWait`；其余 `Immediate` | Hub 权威 | 所有租约写操作强制校验 `lease_id`；`send` 支持可选 `thread_id`、`parent_msg_id`（继承 `thread_id` 且 `hop_count = parent.hop_count + 1`，顶层为 `0`，超 `max_hops = 10` 返 `QuotaExceeded`）与 `attachments: Vec<StoreRef>`（同事务原子校验 `StoreRef` 存在且发送者有读权）；`Selector` 上限 `max_fanout = 5`；默认双层限流（每 `(principal_id, sender_agent_id)` `60 msg/min` + 每 `principal_id` `200 msg/min`）；`poll` 在 `POST /v1/rpc` 阻塞硬上限 `25s`。 |
| `events` | `subscribe`（流式 / SSE）、`poll`；内部通知：`emit` | `poll` 走 `LongWait`；`subscribe`/`emit` 走 `Immediate` | Hub 权威（汇聚节点事件） | 游标强制携带 `(epoch_id, seq)`；Framed `events.subscribe` 由响应方分配 `result.channel`（`Ch >= 1`），每条 `Data` 帧承载 1 条完整 UTF-8 JSON `EventEnvelope`；`events.emit`（Ch 0 Notification）仅允许已认证 `role = "node"` 会话且事件 `machine_id` 必须匹配当前隧道注册的 `machine_id`；慢消费者或 `epoch_id` 失配下发轻量 `ResyncRequired` 哨兵。 |
| `machine` | `add`、`list`、`remove`、`exec`、`exec_stream`（流式）、`register_tunnel` | `exec` 走 `LongWait`；其余 `Immediate` | Hub 路由 / 节点执行 | `register_tunnel { machine_id, capabilities, os, active_terminal_ids }` 在反向隧道 `system.hello` 后调用，Hub 校验 `Principal.allowed_machines` 防冒名并按 `active_terminal_ids` 对账清理 `terminals_active` 已退出项；v1 `machine.add` 仅注册 `--via` 外部管道节点至 `machines` 表（Worker 无入站监听）；`exec_stream`（默认 `merge_stderr = false`）经 `hello` 协商开启 `Stderr` 帧并在 `Close` 载荷携带 `exit_code`/`signal`。 |

#### 3.3 统一 JSON-RPC 错误码映射

| `ErrorKind` | JSON-RPC `code` | 默认 `retryable` | 典型触发场景 |
| --- | --- | --- | --- |
| `InvalidParams` | `-32602` | `false` | 参数校验失败、非法路径/ADS/保留设备名 |
| `Internal` | `-32603` | `true` | 未预期内部错误 |
| `NotFound` | `-32001` | `false` | `machine`/`agent`/`terminal`/`message`/`store` 键不存在 |
| `Unauthorized` | `-32002` | `false` | 凭据缺失、过期或密钥/证书无效 |
| `Forbidden` | `-32003` | `false` | Hub ACL 拒绝、无权认领 `machine_id`、伪造 `events.emit`、Worker 本机沙箱越界 |
| `Conflict` | `-32004` | `false` | `store.put` 版本冲突、过期 `lease_id`、幂等键参数哈希不一致、`unregister` 存在待处理任务 |
| `Blocked` | `-32005` | `false` | 终端处于 `OSC 7501 blocked` 状态且未传 `conflict_mode = force` |
| `Busy` | `-32006` | `true` | 人类活跃退避（携带 `retry_after_ms`）、并发幂等键 `in_progress`、Hub 全局中继缓冲满触发准入背压 |
| `Unavailable` | `-32007` | `true` | 目标 `machine` 离线、`holder` 恢复中、流完成屏障 `30s` 超时 |
| `UnsupportedMode` | `-32008` | `false` | 在非 Framed 连接（Plain 管道）或单次 HTTP 请求上调用流式方法 |
| `QuotaExceeded` | `-32009` | `false` | 超过 `max_hops`、`max_fanout`、存储/并发终端/通道上限 |
| `RateLimited` | `-32010` | `true` | 超出每 Agent 或每主体 RPC 频率限制（携带 `retry_after_ms`） |
| `Unknown(String)` | `-32099` | `false` | 未知前向扩展错误码兜底映射 |

### 4. `herdr-core` 兼容 9 字节分帧、终端转义契约、调度与多跳中继

#### 4.1 9 字节帧载荷与 `FeatureFlag` 完整契约

保持 9 字节二进制帧头（`channel: u32 LE | kind: u8 | len: u32 LE`）与 `herdr-core` `kind = 0..=6` 兼容；双栈 15 秒保活统一走 Channel 0 JSON-RPC `system.ping`：

| `FrameKind` | 方向 | 载荷编码与语义 |
| --- | --- | --- |
| `0 = Data` | 双向 | Ch 0：单条完整 UTF-8 JSON-RPC 2.0 报文（上限 `2 MiB`）；Ch >= 1：原始字节流（默认分块 `16 KiB`，单帧上限 `64 KiB`）。 |
| `1 = Credit` | 双向 | `u32 LE`（4 字节），接收方归还已消费字节数；控制帧不消耗信用；新建通道默认授予 `256 KiB` 初始发送信用。 |
| `2 = Close` | 双向 | 可选 UTF-8 JSON `ClosePayload { code, reason, exit_code?, signal?, sha256? }`。 |
| `3 = Resize` | Client → Host（`terminal.attach`） | `u16 LE cols + u16 LE rows`（4 字节）。 |
| `4 = Focus` | Client → Host（`terminal.attach`） | `1 byte`（`1 = gained`，`0 = lost`）。 |
| `5 = Facts` | Client → Host（`terminal.attach`） | UTF-8 JSON 显示能力属性（颜色深度、像素/字体尺寸与观察者只读标记）。 |
| `6 = AutomaticInput` | Client → Host（`terminal.attach`） | 客户端终端自动查询应答字节（如 DA/CPR 响应），写入 PTY 但不重置人类静默计时器。 |
| `7 = Stderr` | Host → Client（`machine.exec_stream`） | 仅在 `system.hello` 协商开启 `ExecStderrFrame` 后启用，承载独立标准错误字节流；未协商时降级合并。 |

*   **`FeatureFlag` 能力位定义**：`FramedBinary`（启用 9 字节二进制分帧）、`AutomaticInput`（识别 `kind = 6` 不重置人类计时）、`ResizeNotifications`（观察者模式同步 `Resize` 与权威屏幕重绘）、`LongPoll`（支持 `events.poll`/`inbox.poll` 阻塞等待）、`Idempotency`（支持 Hub 权威写 `_meta.idempotency_key`）、`ReverseTunnel`（支持节点出站反向注册）与 `ExecStderrFrame`（启用 `kind = 7`）；未识别值落入 `Unknown(String)`。

#### 4.2 传输入口、本地 IPC 与切换语义

*   **本机 OpenRPC 端点（`LocalIpc`）**：`sheepcote hub` 与 `sheepcote core` 监听独立于 `holder` 的本机 OpenRPC IPC 端点（POSIX 位于 `0700` 运行目录下的 `0600` `sheepcote.sock`；Windows `\\.\pipe\sheepcote-rpc-<session>` 强制拒绝远端 SMB 客户端并限定当前非特权用户 SID DACL，`<session>` 为 `state_dir` 规范路径 SHA-256 前 12 位小写 hex）。`LocalIpc` 统一以 **Plain 逐行 JSON-RPC 2.0 起手，经 `system.hello { framed: true }` 无损升级至 9 字节 Framed**，使 `sheepcote connect --stdio` 成为透明双向字节桥接器。**以 OS 用户边界作为唯一本地 IPC 信任边界**（与 `herdr-core`/`tmux`/`ssh-agent` 一致），同 OS 用户本机 CLI 免密直连 `LocalIpc` 获本机 `admin` 体验；同 OS 用户下不隔离恶意子进程，多用户或不可信负载须使用独立 OS 账号或容器隔离。
*   **内嵌 `russh` 专有 subsystem（`sheepcote-connect`、`sheepcote-tunnel`）与 WebSocket（`/v1/websocket`、`/v1/tunnel/{machine}`）**：从第 0 字节起进入 Framed Binary 模式，首帧在 Channel 0 执行 `system.hello`（隧道连接紧接着执行 `machine.register_tunnel`）；WebSocket 遇到文本帧直接报协议错误，关闭时检查截断尾帧。
*   **`--via` 外部管道与 Plain 互通**：经 `--via`（如 `wsl.exe`、`kubectl exec -i`、`fly ssh console`）拉起远端 `sheepcote connect --stdio`（桥接远端本机 `LocalIpc` 端点）时，以逐行 JSON-RPC 2.0（Plain 模式）起手，返回 `\n` 结尾 `system.hello` 响应后无损交接已读缓冲字节进入 9 字节 Framed 模式。
*   **HTTP 非 Framed 降级入口**：提供单条 `POST /v1/rpc`（所有阻塞型 RPC 阻塞硬上限 `25s`；调用流式方法返 `UnsupportedMode`）与 `GET /v1/events`（SSE 订阅，将 `Last-Event-ID` 映射为 `(epoch_id, seq)` 并每 15 秒发送保活注释）。

#### 4.3 终端转义协议（`OSC 7501`）与屏幕重绘契约

*   **`OSC 7501` 语法与语义**：格式为 `ESC ] 7501 ; <key=value;...> BEL`（或 `ST` 终止 `ESC \`），由受控 CLI 或终端包装脚本发射。`status` 合法枚举为 `idle`、`working`、`done`、`blocked`、`error`（默认 `idle`）；`turn` 为无符号单调计数器（初值 `0`），每当状态离开 `working` 进入其他态时 `turn += 1`。未发射 `OSC 7501` 的普通 Shell/CLI 保持 `status = idle`；Windows ConPTY 过滤自定义 OSC 时可通过 `terminal.report_status` 侧信道 RPC 等价上报。
*   **`holder` 缓冲 vs. `attach` 观察者缓冲与平台重绘**：
    *   `2 MiB` 为 `sheepcote-holder` 单终端上游偏移环形缓冲；当突发输出导致 `core` 落后超过 `2 MiB` 时，`holder` 推进读游标并发出 `StreamGap`，`core` 注入 `CAN (0x18)` 仅用于中止截断转义序列并重置本地 `libghostty-vt` 解析器与 `OSC 7501` 扫描器，随后由 `holder` 触发平台原生全屏重绘（POSIX `TIOCSWINSZ` 保留像素尺寸并执行 `cols ± 1` 微调复原，Windows `ResizePseudoConsole` 执行 `cols ± 1` 微调复原）。
    *   `4 MiB` 为 `core` 面向单个慢速 `terminal.attach` 观察者的待发背压队列上限；超限时清空该观察者积压，经 `libghostty-vt` `VT Formatter`（`ViewportOnly` 档位）重新序列化含完整终端模式与光标状态的权威视口快照（前导 `CAN` + 清屏重绘帧）下发，不影响其他观察者；首次 `terminal.attach` 下发带预算保护（`attach_backlog_limit / 2`）的 `FirstPaint` 快照并通过 `applied_offset` 水位实现零竞态衔接。

#### 4.4 并发防死锁、2 级并发隔离、流完成屏障与多跳中继

*   **读写拆分 + RAII 清理**：全双工会话拆分为独立读写任务，异常退出经 RAII 守护执行会话注销、绑定 `agent` 置离线并级联关闭中继通道。
*   **入站 2 级并发隔离（归属 `sheepcote-runtime`）**：每会话入站并发额度在 `sheepcote-runtime` 内按 `Immediate` 与 `LongWait` 两级隔离（`system.ping` 直通不占额度），防止阻塞等待请求饿死 `terminal.kill`、`inbox.cancel` 与心跳。
*   **统一 2 级出站队列、流完成屏障与缓冲治理**：
    *   v1 采用简洁统一的 **2 级出站队列**：Ch 0 控制帧（RPC、心跳、`Credit`/`Close`/`Resize`/`Focus`）优先于 `Ch >= 1` 数据帧（按 `channel_credit > 0` 轮询大块流）；解码增量预留上限 `64 KiB`，Ch 0 帧上限 `2 MiB`，`Ch >= 1` 默认分块固定 `16 KiB`（单帧上限 `64 KiB`），配合 `256 KiB` 应用层 `CREDIT` 窗口与标准 `TCP_NODELAY`（不引入 `socket2`、不静态压缩 `russh` 窗口、不做 Windows 用户态特化节流；仅当阶段 2 跨 OS `backpressure_relay` 基准实测未达 `< 50 ms` P95 时，再针对性评估 OS 级 socket 调优）。
    *   **流完成屏障（防 Ch 0 抢跑 `Ch >= 1` 数据队列）**：上传发送方在最后一块 `Data` 之后在 `Ch >= 1` 发出 `FrameKind::Close { sha256 }`；服务端收到 `Ch 0` `filesystem.upload_finish` / `store.stream_put_finish` 后屏障等待对应 `Ch >= 1` `Close` 帧到达（超时上限 `30s`）再核对 SHA-256 并提交。
*   **Hub 多跳中继、响应方分配通道与全局内存硬上限**：
    *   **响应方分配奇偶通道与隐式信用**：流式 RPC 请求 `params` 不含 `channel` 字段；由各跳响应方按自身连接段奇偶规则（连接发起方奇数 `1, 3, 5...`，接收方偶数 `2, 4, 6...`；`ViaPipe` 约定 Hub 为发起方奇数、远端 `connect --stdio` 为响应方偶数）在 `result.channel` 分配通道号并**隐式授予初始 `256 KiB` 发送信用**（双向通道 `terminal.attach`/`machine.exec_stream` 两个方向各自享有 `256 KiB` 初始信用）。Hub 转发响应时仅改写 `result.channel`（保持客户端 `params` 原样透传），并在 `result` 写出前将响应方提前到达的 `Ch >= 1` 帧暂存于该通道 `256 KiB` 中继缓冲中；对端发来的 `FrameKind::Close` 严格排在当前已缓冲 `Data` 帧之后按 FIFO 原样透传其 `ClosePayload`（含 `sha256`/`exit_code`/`signal`）。
    *   **逐跳有界缓冲与全局硬上限**：Hub 维护 `(src_conn_id, src_ch) <-> (dst_conn_id, dst_ch)` 映射与每通道 `256 KiB` 有界中继缓冲，仅在下游写出释放后向上游归还 `Credit`；同时施加**Hub 全局中继缓冲硬上限 `128 MiB`**（按活跃中继通道打开时静态预留 `256 KiB` 记账，超限统一返回 `ErrorKind::Busy`），`EventBus` 内存环限定 `16,384` 条（`<= 32 MiB`）；断连重连按单调 `conn_id` CAS 替换旧连接。

### 5. `inbox` 6 态租约状态机与事件重同步机制

`inbox` 消息严格限定在 6 个状态（`queued`、`delivered`、`acked`、`held`、`done`、`failed`），落盘截止时间统一采用 **Unix Epoch 毫秒 `u64`**（运行中以 `boot_unix_ms + Instant::elapsed()` 单调推进防 NTP 回调，Hub 重启时基于系统时钟恢复并立即扫描超时租约），并强制校验 `lease_id` 栅栏令牌（错配或过期返回 `ErrorKind::Conflict`）：

| 当前状态 | 触发动作 / 定时器 | 守卫条件 | 下一状态 | 副作用与默认参数（`sheepcote.toml` 可配） |
| --- | --- | --- | --- | --- |
| `queued` | `inbox.poll` | `now >= visible_after` 且调用方为所有者或 `allowed_pollers` | `delivered` | 生成新 `lease_id`，`lease_expires_at = now + 30s`，推 `InboxStateChanged` |
| `queued` | `inbox.cancel` | 调用方为发送者或 `admin` | `failed` | 记录 `reason = "cancelled"`，迁入归档并推 `InboxStateChanged` |
| `delivered` | 租约超时 | `now >= lease_expires_at` | `queued` 或 `failed` | 若 `cancel_requested == true` 直接转 `failed(cancelled)`；否则 `retry_count += 1`，超 `5` 次转 `failed(max_retries)`，未超回 `queued` |
| `delivered` | `inbox.ack` | `lease_id` 匹配 | `acked` | `lease_expires_at = now + 60s`，推 `InboxStateChanged` |
| `acked`/`held` | `inbox.hold(extend_ms)` | `lease_id` 匹配且总时长 `<= 24h` | `held` | `lease_expires_at = now + min(extend_ms, 300s)`（支持持续续租） |
| `delivered`/`acked`/`held` | `inbox.release` | `lease_id` 匹配 | `queued` 或 `failed` | 不增 `retry_count`；`release_count += 1`（超 `30` 次转 `failed(max_releases)`）；`visible_after = now + min(10s * 2^(release_count-1), 300s)` |
| `acked`/`held` | 租约超时 | `now >= lease_expires_at` | `queued` 或 `failed` | 若 `cancel_requested == true` 直接转 `failed(cancelled)`；否则 `retry_count += 1`，超上限转 `failed(lease_expired)` |
| `delivered`/`acked`/`held` | `inbox.reply` | `lease_id` 匹配 | `done` | 校验并绑定回复 `StoreRef` 至 `inbox_by_blob`，关联 `thread_id` 迁入归档并推 `InboxStateChanged` |
| `delivered`/`acked`/`held` | `inbox.fail` | `lease_id` 匹配 | `failed` | 记录错误原因，迁入归档并推 `InboxStateChanged` |
| `delivered`/`acked`/`held` | `inbox.cancel` | 发送者或 `admin` | 保持当前态 | 置位 `cancel_requested = true`，向目标 Worker 推送 `InboxCancelRequested` 事件 |

*   **`Selector` 广播与附件权限**：单次 `inbox.send` 若 `Selector` 匹配数超 `max_fanout`（默认 `5`）或 `hop_count > max_hops`（默认 `10`），返回 `ErrorKind::QuotaExceeded`；0 匹配返回 `{ thread_id, matched: 0, deliveries: [] }`；部分目标因 `allow_from` 拒绝时在单事务内投递合法目标并返回逐项回执 `deliveries`。所有随消息或回复绑定的 `StoreRef` 在 `inbox.send`/`inbox.reply` 事务内原子校验存在性与发送者读权限（缺失返 `NotFound`、无读权返 `Forbidden`、`sha256`/`size_bytes` 失配返 `InvalidParams`），并对该消息的发送者、目标 Agent 所有者与 `allowed_pollers` 授予消息级隐式只读权限（`store.get`/`stream_get_begin` 凭 `msg_id` 放行，无需开放宽泛 `inbox:*`）。
*   **轻量事件重同步（`ResyncRequired`）**：订阅者落后于内存 `(epoch_id, seq)` 环形缓冲（`16,384` 条上限）或 Hub 重启（每次启动生成新内存 `epoch_id`）导致 `epoch_id` 失配时，`EventBus` 下发固定结构 `ResyncRequired { new_epoch_id, current_seq, dropped_count, affected_scopes }`（`affected_scopes` 最多含 `terminal`/`agent`/`inbox`/`store`/`machine` 5 项），客户端推进游标后按需分页调用 `*.list` 幂等合并。

### 6. 纯 Rust `redb`（Group Commit）+ 事务外解耦磁盘 `blobs/` 与离线排查架构

持久化层采用 **纯 Rust `redb` + 不可变内容寻址磁盘 `blobs/`**（审计日志由 `sheepcote-runtime` 独立异步写入 `audit/YYYY-MM-DD.jsonl`）：

*   **状态目录布局**（定位至非特权 OS 用户本地应用数据目录，如 Windows `%LOCALAPPDATA%\sheepcote\<session>\`）：
    *   `state.redb`：唯一事务数据库（`redb` 内置单写者排他文件锁）。
    *   `blobs/<ab>/<sha256>`：所有 `> 64 KiB` 的不可变内容寻址载荷正文（`<= 64 KiB` 小对象统一存入内容寻址表 `inline_blobs(sha256 -> bytes)`，避免 `store_meta` 覆盖或过期破坏已钉扎的 `inbox` 附件）。
    *   `staging/<upload_id>.tmp`：上传中临时文件（空闲 15 分钟自动清理）。
    *   `audit/YYYY-MM-DD.jsonl`：Hub 与 Worker 各自独立写入的异步缓冲按日审计日志（默认保留 30 天轮转）。
*   **自适应 Group Commit 单写者 Actor 与持久化表清单**：
    *   **自适应批量提交**：专用单写者 OS 线程仅执行纯元数据事务（事务内元数据操作 `< 1 ms`，不含 `fsync`，严禁在事务内执行大文件磁盘搬移/删除），非阻塞排空队列（单批上限 `32–64` 条）合入单次 `redb::WriteTransaction` 逐条校验提交，单次 `fsync` 后派发响应；后台过期/归档扫描在事务外并发短 `ReadTransaction` 上执行，仅向 Actor 提交有界删除批次（`128–256` 键/批）。
    *   **持久化表清单（18 张物理 `redb::TableDefinition`，分 13 组逻辑实体与索引，精确定义见实施计划）**：
        *   `meta_schema`: `("schema_version" -> u32)`（注：运行期 `epoch_id` 仅在 Hub 每次启动时于内存随机生成，不落盘）
        *   `principals`: `principal_id -> PrincipalRecord`（运行时唯一真相源：首次启动由 `sheepcote.toml` 引导，日常经 `system.principal_*` 在线维护，吊销立即踢出对应活跃连接；启动加载至内存按 pubkey/cert/token-hash 索引）
        *   `enrollment_tokens`: `token_hash -> EnrollmentTokenRecord`（一次性短期入网 Token，含 `role`、`allowed_machines`、`expires_at_ms`、`consumed_at_ms?`）
        *   `machines`: `machine_id -> MachineRecord { via_command, via_args, labels }`（v1 仅记录 `--via` 外部管道节点，不存明文私钥或远程入站凭据）
        *   `terminals_active`: `(machine_id, terminal_id) -> { owner_principal_id, labels }`（跨 Hub 重启保留终端归属权，`terminal.run/label/kill`、`events.emit(TerminalExited)` 与重连 `machine.register_tunnel` 全路径保持同步）
        *   `agents`: `agent_id -> AgentRecord`（存静态元数据、`owner_principal_id`、`allowed_pollers` 与 `allow_from`；标签检索与 `presence`/`last_seen_ms` 驻内存，心跳零落盘）
        *   `inbox_active`: `msg_id -> InboxMessage` + 热路径索引 `inbox_by_lease((lease_expires_at_ms, msg_id))`、`inbox_by_agent_state((agent_id, state_u8, visible_after_ms, msg_id))`、`inbox_by_blob((sha256, msg_id))`
        *   `inbox_archive`: `msg_id -> ArchivedInboxMessage`（默认保留 30 天，其附件引用持续保留于 `inbox_by_blob` 直至归档淘汰）+ `inbox_archive_by_thread((thread_id, msg_id))`
        *   `idempotency_keys`: `(principal_id, method, key) -> TerminalIdempotencyRecord`（仅存 Hub 权威写终态结果，后台分批清理过期项）
        *   `store_meta`: `(namespace, key) -> StoreObjectMeta`（含 `version`、`tombstone`、`tombstone_expires_at_ms`、`sha256`、`storage_kind: Inline | DiskBlob`、`ttl_expires_at_ms`、`content_encoding?`）+ `store_by_blob((sha256, namespace, key))`
        *   `inline_blobs`: `sha256 -> bytes`（`<= 64 KiB` 内容寻址不可变载荷，与磁盘 `blobs/` 同样受 `store_by_blob` 与 `inbox_by_blob` 共同保护，`store.get(..., msg_id)` 直接按消息绑定的 `StoreRef.sha256` 读取）
        *   `active_uploads`: `upload_id -> UploadSession(tmp_path, finalized_sha256?, target, expires_at_ms)`
        *   `gc_candidates`: `sha256 -> marked_at_ms`
*   **事务外 I/O 解耦的两阶段 Blob GC（消除删除-复用竞态且避免 MVCC 页膨胀）**：
    内存中维护按 `sha256` 粒度的异步互斥锁表，所有 `blobs/` 与 `staging/` 文件系统操作均在单写者 Actor 之外的阻塞 I/O 池执行（隔离并退避重试 Windows Defender 扫描引发的 `ERROR_SHARING_VIOLATION`，不阻塞元数据写 Actor）：
    1. **上传提交**：(a) 事务外获取 `sha256` 互斥锁；(b) 纯元数据短事务 #1：从 `gc_candidates` 移除该 `sha256`（取消待回收标记）并在 `active_uploads` 钉扎 `finalized_sha256`；(c) 事务外阻塞 I/O 池原子移入 `staging/<upload_id>.tmp -> blobs/<ab>/<sha256>`（目标已存在则保留原文件并校验）；(d) 纯元数据短事务 #2：写入 `store_meta`/`store_by_blob` 并删 `active_uploads`（若因 `expected_version` 冲突返回 `Conflict`，同样在事务内清除 `active_uploads` 钉扎）；(e) 清理残余 `.tmp` 并释放锁。
    2. **GC 阶段 1（脱事务分块扫盘）**：在**无事务状态下**按批（每批 500 个文件）枚举磁盘 `blobs/` 路径，再对每批开启 `< 1 ms` 短 `ReadTransaction` 核查是否同时不在 `store_by_blob`、`inbox_by_blob` 与 `active_uploads`（避免长开 `ReadTransaction` 钉住 `redb` CoW 旧页导致库膨胀），仅将候选者经 Actor 写入 `gc_candidates(sha256 -> now)`；`inline_blobs` 的零引用清理在后台 60 秒短读扫表后直接按批交由 Actor 删除。
    3. **GC 阶段 2（回收）**：对持续留在 `gc_candidates` 超 **1 小时宽限期**的 `sha256`，先 `try_lock` 内存互斥锁（被活跃上传占用则跳过）→ 在纯元数据短事务内二次复核零引用并移除 `gc_candidates` 行（若复核发现已被重新引用则仅移除 `gc_candidates` 行且跳过删盘）→ 释放事务后在事务外 I/O 池删除磁盘文件 → 释放锁（删前崩溃仅残留孤儿文件待下次重扫，不误删已引用对象）。
*   **版本迁移、压缩维护与在线/离线故障排查**：
    *   启动校验 `schema_version`：遇 `db_version > binary_max_version` 立即报错拒启；正向迁移前自动生成备份 `state.redb.pre-v{N+1}.bak`；支持低峰期停服维护执行 `redb::Database::compact()` 回收碎片空间。
    *   **在线排查（类型化 OpenRPC，不暴露底层 `redb` 表）**：Hub 运行期通过 `system.inspect`（含会话、信用水位、活跃 `held` 租约与待清理统计摘要）及现有类型化 `*.list`/`*.get` RPC 完成排查，不将内部存储表结构耦合进公共 OpenRPC 契约。
    *   **离线验尸（`sheepcote debug db-dump --db-path <file>`）**：严格作为纯离线 CLI 工具，在 Hub 停机/崩溃现场或针对 `.bak` 冷备份直接以只读方式打开磁盘 `redb` 文件输出脱敏 JSON（自动脱敏 `token_hashes`）。

### 7. 跨平台实现矩阵

| 子系统 | Linux / macOS 实现 | Windows 实现（Hub + Worker，零 OS 管理员运行依赖） |
| --- | --- | --- |
| **SSH 服务端与客户端** | Hub 进程内嵌 `russh`（`:2222` 专有 subsystem，字节 0 起 Framed）；Worker 仅作 `russh` 出站客户端（零入站监听），`--via` 为外部管道穿透通道 | 同一份内嵌 `russh` 代码，零系统 `sshd`、零 OS 账户、无 `ControlMaster` 依赖 |
| **本地 IPC（OpenRPC 与 `holder`）** | `0700` 运行目录下的 `0600` Unix Domain Socket（`sheepcote.sock` 与 `holder.sock` 分离），以 OS 用户边界作为唯一本地信任边界 | Named Pipe（`sheepcote-rpc-<session>` 与 `sheepcote-holder-<session>` 分离，拒绝远端 SMB 客户端 + 当前用户 SID DACL），以 OS 用户边界作为唯一本地信任边界 |
| **PTY 托管与进程树** | `portable-pty` + POSIX 进程组探测与信号 + `TIOCSWINSZ`（`cols ± 1` 抖动触发 `SIGWINCH` 重绘） | 直调 Win32 ConPTY（`CreatePseudoConsole` + `CREATE_SUSPENDED` 先绑定 Windows Job Object 再恢复执行消除挂载竞态；ETX `0x03` 经 ConPTY 输入管道投递；Job Object 探测与完整清除子进程树；`ResizePseudoConsole` `cols ± 1` 抖动屏幕重绘） |
| **VT 解析与 OSC 7501** | 静态链接 `libghostty-vt`（Single VT Actor 线程 + `kitty-graphics`）+ 字节级 `OSC 7501` 扫描器 | 同一套静态链接 `libghostty-vt` 解析器；提供 `terminal.report_status` 侧信道兜底应对 ConPTY 过滤未知 OSC |
| **`holder` 自拉起与重连** | `core` 探测并脱离会话拉起单实例 `holder`；单 `2 MiB` 偏移环形缓冲 + `StreamGap`（握手含 `protocol_version: u32`） | `core` 探测并脱离会话拉起单实例 `holder`；单 `2 MiB` 偏移环形缓冲 + `StreamGap` |
| **路径越界防护** | 规范化真实路径并逐组件校验（未创建目标校验已存在父目录） | 规范化处理扩展路径前缀 + 大小写折叠比对 + 拦截 NTFS 备用数据流、8.3 短名与保留设备名 |
| **配置重载与 OS 服务** | `system.reload` RPC（兼容 `SIGHUP`）；Hub/Worker 用 `systemd --user` / `launchd` | `system.reload` RPC（无 `SIGHUP`）；Worker 用用户登录会话计划任务（避开 Session 0），Hub 支持用户计划任务（免提权）或可选无头 Windows Service |
| **二进制热升级** | 原子替换可执行文件 + 计划内重启 `core` | 运行中 `.exe` 重命名为 `.old` → 写入新 `.exe` → 服务拉起新 `core` 重连存活 `holder` → 下次启动清理 `.old` |

### 8. 安全纵深防御（抗 Hub 失陷）、可观测性与阶段 4+ 外围边界

*   **单一 ACL 真相源 + Worker 本机能力上限沙箱（零 PKI 爆炸半径边界）**：
    *   Hub `HubPolicyEngine` 为所有按 `Principal` 细粒度规则（方法、`agent.owner_principal_id`/`allowed_pollers`/`allow_from`、`terminal.owner_principal_id`、`Principal.allowed_machines`、`events.emit` 节点归属、`store` 命名空间读写权限与消息级附件隐式读授权）的唯一权威执行层，并将 `machine.add`/`remove`、`system.reload`/`inspect`、`system.principal_*`/`token_create` 严格限定为 `role = "admin"`。
    *   每台 Worker 不开入站网络监听，并在本地 `sheepcote.toml` 强制执行**本机能力上限沙箱**（本机硬上限 `machine_allowed_roots` + 允许执行命令白名单 `allowed_exec_prefixes`），无论 Hub 转发请求声称调用方是谁，越界一律拦截并写入 Worker 本地审计日志。`params._meta` 在 v1 仅保留自由扩展占位槽位，端到端调用方验签留待 v1.x+ 与 Hub E2EE 统筹设计（同时覆盖 Ch 0 控制面与 `Ch >= 1` 交互流）。
*   **全链路追踪与核心指标**：所有 RPC `_meta`、通道打开、`inbox` 消息、Hub 与 Worker 审计日志及外围 Runner 环境变量均透传 `trace_id`。`/healthz`、`/metrics`、`system.status` 与 `system.inspect` 暴露：活跃 PTY/隧道/重映射通道数、全局中继缓冲占用、2 级并发占用（`Immediate` / `LongWait`）、单通道信用耗尽时长、PTY `StreamGap` 与观察者 `> 4 MiB` 重绘次数、心跳 RTT、`redb` Group Commit 批次大小与延迟、`inbox` 死信与最老 `held` 租约年龄，以及 `blobs/` 磁盘占用与待清理统计。硬件与配额容量基线见 § Non-Functional Requirements。
*   **阶段 4+ 外围生态接口契约（无内核协议耦合）**：
    *   **MCP 安全桥接**：`sheepcote mcp bridge` 经 `machine.exec_stream` 在宿主机拉起外围包装进程 `sheepcote mcp serve --server <name> --principal <id>`，在宿主机本地解析 MCP `tools/call` 并执行工具 ACL 与审计，保持内核 `machine.exec_stream` 字节透明且凭据不离宿主机。
    *   **跨机 LLM Provider 共享（无密钥入库）**：仅支持宿主机代理模式（真实 API Key 留在托管机 OS 凭据库，远端仅获短效受限代理 Token）；不做计费型用量统计，仅留防死循环安全熔断；严禁向 `store` 或 `state.redb` 写入原始 API Key。
    *   **`sheepcote-runner`、Skill 与 Cron/Webhook**：作为消费公开 OpenRPC 契约的独立外围扩展在阶段 4+ 交付。

--------------------------------------------------------------------------------

## Alternatives Considered

### Alternative A：纯文件系统 JSONL WAL + 单键 JSON 元数据 + 手写压缩与 GC

*   **Pros**：状态目录全部为明文 JSON/JSONL，零第三方数据库依赖，人类与脚本可直接用 `cat`/`jq` 查看单文件。
*   **Cons**：无法在单个事务内原子提交跨实体操作；需要手写 WAL 残行截断恢复、快照压缩、排他文件锁与二级内存索引；在 Windows 下高频原子覆盖元数据易受 Windows Defender 锁文件触发 `ERROR_SHARING_VIOLATION`；手动引用计数 GC 存在崩溃竞态。
*   **Reason for Rejection**：Rejected by author: 相比嵌入式事务数据库，自研文件系统 WAL 的崩溃一致性与 Windows 维护成本过高，改为采用纯 Rust `redb`（Group Commit）+ 事务外 I/O 解耦的不可变磁盘 `blobs/`。

### Alternative B：使用 SQLite（`rusqlite bundled` WAL 模式）作为嵌入式数据库

*   **Pros**：提供成熟 SQL 索引查询、在线热备份（`VACUUM INTO`）以及直接用 `sqlite3` 命令行进行故障排查的能力。
*   **Cons**：在存储层引入 C-FFI 数据库绑定与 `libsqlite3` 编译封装，增加跨平台存储打包与动态/静态链接复杂度。
*   **Reason for Rejection**：Rejected by author: 优先保持存储层纯 Rust 实现、原生类型安全与单文件零外部数据库 DLL 打包，选定 `redb` + 磁盘 `blobs/`，并通过精简热点索引、自适应 Group Commit、在线类型化排查（`system.inspect` / `*.list`）与离线 `sheepcote debug db-dump` 弥补无 SQL 引擎的运维短板。

### Alternative C：用标准 `yamux` 多路复用替代 9 字节 `FrameCodec` 与自定义 `CREDIT` 流控

*   **Pros**：无需自研应用层信用窗口、2 级出站优先级调度器与 Hub 双向 Channel 重映射表；Hub 多跳中继简化为 `tokio::io::copy_bidirectional`，天然隔离单流背压并自带半关闭/RST 语义。
*   **Cons**：与上游 `herdr-core` 的 9 字节分帧线协议不兼容，无法复接或兼容 `herdr-core` 生态客户端，且每帧增加 12 字节 `yamux` 协议头。
*   **Reason for Rejection**：Rejected by author: 后续明确需要兼容 `herdr-core` 9 字节帧头线协议；保留 9 字节 `FrameCodec`（保持 `kind = 0..=6`、`framed` 与 `server.status` 别名、Ch 0 `system.ping` 保活），并通过 2 级出站优先级调度、固定 `16 KiB` 分块、流完成屏障、响应方奇偶 Channel ID 与 Hub `256 KiB` 逐跳有界信用传递防止死锁与控制面队头阻塞。

### Alternative D：依赖系统 OpenSSH（`sshd` + `ControlMaster`）作为主 SSH 传输栈

*   **Pros**：在 Linux/macOS 上可直接复用用户现有 `~/.ssh/config`、`ssh-agent` 与系统 22 端口 `sshd`，无需在应用内维护 SSH 主机密钥与协议实现。
*   **Cons**：Win32 OpenSSH 不支持 `ControlMaster`/`ControlPersist`；Windows Hub 依赖系统 `sshd` 需要管理员配置、绑定 Windows OS 账户、面临 `cmd.exe`/PowerShell 参数转义与 CRLF 破坏风险，且难以可靠透传 SSH 公钥指纹至应用层 `Principal`。
*   **Reason for Rejection**：Rejected by author: 无法满足 Windows Hub 部署约束；改为进程内嵌 `russh`（服务端 + 客户端）统一三平台 SSH 栈，同时保留 `--via` 作为受限容器/无出网穿透通道。

### Alternative E：v1 同步落地公网中继不可见明文的 Hub E2EE（X25519 + TOFU）

*   **Pros**：即便公网中继 Hub 被攻陷，攻击者也无法直接读取跨机传输的任务正文与对象内容。
*   **Cons**：与 Hub 侧有状态能力（`Selector` 动态标签广播扇出单份附件、Webhook/Cron 事件转译、MCP 策略审计与 Provider 代理）冲突；在 5–10 人团队规模下引入跨节点会话加密 PKI 与离职重加密重担。
*   **Reason for Rejection**：Rejected by author: v1 暂缓实现 Hub 端到端加密与端到端调用方验签，依托 SSH / TLS 1.3 + mTLS 传输加密、Worker 本机能力上限沙箱以及“密钥不入库、仅宿主机代理”策略控制风险，仅在 `params._meta` 与对象元数据预留 `content_encoding` 等扩展位供 v1.x+ 统筹增补。

### Alternative F：将全部外围生态（Skill、MCP 网关、Cron/Webhook、Runner、Provider 代理）打入核心二进制在阶段 1–3 同步交付

*   **Pros**：用户开箱只装一个二进制即可直接获得多厂商 CLI 桥接、LLM 代理与自动化触发。
*   **Cons**：`sheepcote-runner` 紧耦合高频变动的外部 AI CLI 参数与私有会话文件、`provider proxy` 需长期维护多家 LLM 线协议，且计费型用量统计违背非目标，同时将核心底座的发版节奏与易变外围生态强绑定。
*   **Reason for Rejection**：Rejected by author: 将外围生态从核心阶段 1–3 剥离，作为仅消费公开 OpenRPC 契约的独立扩展在阶段 4+ 分期交付；跨机 LLM 共享仅保留宿主机代理模式，MCP `tools/call` 拦截下沉至宿主机外围 `sheepcote mcp serve` 包装层。

### Alternative G：阶段 3 先在 `core` 同进程封装 `portable-pty`，阶段 4 再拆分独立 `holder` 守护进程

*   **Pros**：阶段 3 无需同步调试双进程本地 IPC 与 Windows Named Pipe 鉴权，前期交付更快。
*   **Cons**：阶段 4 完成前，`core` 每次崩溃或升级都会杀死本机所有交互式 PTY 会话，且后期拆分存在抽象泄露返工风险。
*   **Reason for Rejection**：Rejected by author: 阶段 3 直接按每节点 1 个独立 `sheepcote-holder` 守护进程（由 `core` 自动拉起）落地，首版即固化 `core <-> holder` 可重连 IPC 边界与子进程保活能力。

### Alternative H：每 PTY 独立 `holder` 进程（1-holder-per-PTY）替代每节点单 `holder` 守护进程

*   **Pros**：单个 `holder` 进程若因 OOM、Win32 ConPTY FFI 异常或 `abort` 崩溃，仅影响该单个终端，不波及同机其他终端。
*   **Cons**：50 个 Agent 在单机或少机场景下会额外派生数十个常驻进程与数十个独立的 Unix Socket / Named Pipe 端点，显著放大 Windows 句柄、命名管道管理与重连发现复杂度。
*   **Reason for Rejection**：Rejected by author: 面向 5–10 人团队规模，采用每节点单一无网络、无 VT 解析器的 `sheepcote-holder` 守护进程换取低资源开销与确定性重连端点，并在 `## Risks & Mitigations` 记录单进程致命故障爆炸半径与会话级隔离缓解措施。

### Alternative I：单独保留 REST 端点 `POST /v1/inbox/poll` 与 JSON-RPC Batch 数组

*   **Pros**：单独暴露 `/v1/inbox/poll` 便于 L7 网关按路径调超时；Batch 数组可合并单次 HTTP 往返。
*   **Cons**：`/v1/inbox/poll` 与标准 OpenRPC `inbox.poll` 语义重复；Batch 数组破坏单请求幂等键、`trace_id` 与双栈语义对等。
*   **Reason for Rejection**：Rejected by author: 保留 `GET /v1/events`（SSE）与单条 `POST /v1/rpc`（将阻塞硬上限 `25s` 内建至标准 `inbox.poll` 与全部阻塞型 RPC），消除重复 REST 路由与 Batch 歧义。

### Alternative J：新增公共 OpenRPC 方法 `system.debug_dump` 在线导出原始 `redb` 表

*   **Pros**：可在 Hub 不停服状态下经 SSH/HTTP 远程导出任意底层 `redb` 表记录，绕过 `redb` 单进程排他锁。
*   **Cons**：将底层存储表名与内部字段耦合进 `v1.0` 后受 `schema_is_backward_compatible` 冻结的公共远程 OpenRPC 契约，且与现有 8 个命名空间的类型化在线查询重叠。
*   **Reason for Rejection**：Rejected by author: 保持公共 OpenRPC 契约与底层存储实现解耦；运行期在线排查统一通过 `system.inspect`（含活跃 `held` 租约与待清理摘要）与现有 `*.list`/`*.get` 完成，`sheepcote debug db-dump --db-path <file>` 严格定位为针对停服库或 `.bak` 快照的纯离线 CLI 验尸工具。

--------------------------------------------------------------------------------

## Non-Functional Requirements

### Security & Privacy

*   **零 OS 管理员依赖与清晰信任边界**：Hub、Worker 与 `holder` 全程以非特权 OS 用户运行且 Worker 零入站网络监听；跨机通信运行在 SSH（内嵌 `russh` Ed25519 公钥鉴权）或 HTTPS/WSS（TLS 1.3 + Bearer 短期作用域 Token 或 mTLS 双向证书）之上；本地 `LocalIpc` 与 `core <-> holder` IPC 统一以 OS 用户边界作为唯一本地信任边界（POSIX `0700` 目录 + `0600` Socket；Windows 当前用户 SID DACL + 拒绝远端 SMB 客户端），多用户或不可信本地负载通过独立 OS 账号或容器隔离。
*   **单一 ACL 真相源与抗 Hub 失陷防线**：Hub 执行全量按 `Principal` 的细粒度 ACL（含消息级附件隐式只读授权、`terminals_active` 归属权与 `events.emit` 节点归属校验）；Worker 强制执行本机能力上限沙箱（`machine_allowed_roots` + `allowed_exec_prefixes`）作为零 PKI 爆炸半径边界。
*   **HTTP/WS 本机部署模式**：Hub 仅在同时配置 `tls_cert` 和 `tls_key` 时启用 HTTPS/WSS；两项都未配置时使用 HTTP/WS，默认只允许监听回环地址。若在可信网络或 TLS 反向代理后需要绑定非回环地址，须显式设置 `allow_insecure_http = true`。Bearer Token 和流量在该监听器上仍是明文；配置了 TLS 但证书或私钥无效时，Hub 会拒绝启动而不是降级。跨机直连应使用 SSH 或 HTTPS/WSS。
*   **密钥零入库约束**：`state.redb` 与 `blobs/` 严禁存储任何明文或密文上游 LLM API Key、MCP 凭据或节点私钥（该约束由写入方及阶段 4+ 外围扩展在结构化 schema 层强制保障，内核 `store` 保持领域无关）；离线 `sheepcote debug db-dump` 强制脱敏 `token_hashes`，Hub 与 Worker 审计日志严禁记录凭据明文。
*   **防失控 Token 消耗熔断**：内核硬性执行 `inbox` `max_hops = 10`、`Selector` `max_fanout = 5`、双层 `inbox.send` 限流（`60 msg/min` 每 `(principal, sender_agent)` + `200 msg/min` 每 `principal`）、2 级并发隔离（`Immediate` / `LongWait`）、单主体 RPC 频率限制、单节点 `max_terminals = 32`、单连接 `max_streams = 64`、单 `blob <= 256 MiB` 及总磁盘配额 `10 GiB`。

### Performance & Latency

*   **目标规模容量基线与 SLO（5–10 人 / ~50 Agent）**：控制面峰值 50–150 RPC/s；单写者 Actor 通过自适应 Group Commit（32–64 条/批，事务内纯元数据执行 `< 1 ms` 不含 `fsync`）、内存心跳隔离以及事务外 I/O 池解耦 `blobs/` 磁盘操作，目标持久写吞吐 SLO `>= 150 RPC/s`（Linux P95 事务提交延迟目标 `< 10 ms`，Windows NTFS 延迟在阶段 1 基准压测中实测校准）。
*   **内存与硬件预算**：单 Hub 实例内存预算 `<= 512 MiB`（1 vCPU），由**全局中继缓冲硬上限 `128 MiB`**、单通道 `256 KiB` 缓冲、`EventBus` 环形缓冲 `16,384` 条（`<= 32 MiB`）与单条 Ch 0 帧 `<= 2 MiB`（文本响应 `<= 1 MiB`）共同约束；每台 Worker 单 PTY 底座由 `vt_scrollback_bytes = "10MiB"`、`vt_kitty_image_storage_bytes = "16MiB"` 与单 `2 MiB` `holder` 环形缓冲共同封顶（终端退出后立即冻结尾部 `<= 1 MiB` 纯文本并释放 C 层资源，已退出元数据最多保留 `64` 条 / `24h`），50 个并发 CLI Agent 建议分摊在 2–4 台 Worker 主机。
*   **多路复用延迟与心跳活性**：在 10 Mbps / 50 ms RTT 仿真限速下同时承载 200 MiB 慢读下载与交互流量时，统一采用固定 `16 KiB` 数据块、`256 KiB` 应用层 `CREDIT` 窗口、标准 `TCP_NODELAY` 与 2 级出站队列（Ch 0 控制帧优先于 `Ch >= 1` 数据帧）保障 **Hub 进程内部控制面转发与排队 P95 `< 50 ms`**（不含底层 WAN 传播 RTT；若阶段 2 基准未达标再按实测补 OS 级调优）；双栈强制 15 秒 Ch 0 `system.ping` 心跳，连续 3 个窗口（45 秒）无响应经 RAII 回收。

### Rollout & Rollback

*   **分阶段前置风险验证**：将 Hub 多跳路由、响应方奇偶通道重映射与跨 OS（Linux Hub/Worker、Windows Hub/Worker、Windows Hub ↔ Linux Worker）双栈 CI 对等门禁前置至阶段 2（阶段 2 使用内置 stub/echo 服务跑通传输、中继与背压门禁，阶段 3 切换为真实 8 个领域服务）。
*   **Schema 与协议向后兼容**：`v1.0` 发布后启用 `schema_is_backward_compatible` CI 守卫；`ErrorKind` 与 `FeatureFlag` 采用开放枚举保障前向解析；`core <-> holder` 内部 IPC 握手预留 `protocol_version: u32` 字段。
*   **可逆升级与安全回滚**：启动迁移 `state.redb`（`vN -> vN+1`）前自动生成备份 `state.redb.pre-v{N+1}.bak`；遇 `db_version > binary_max_version` 立即拒绝启动并提示恢复 `.bak`；Windows 升级采用重命名 `.exe -> .old` + 服务重启 + 启动清理策略。

--------------------------------------------------------------------------------

## Risks & Mitigations

| 风险类别 | 具体风险与故障边界 | 缓解措施与可接受残余边界 |
| --- | --- | --- |
| **单 Hub 单点故障、备份与磁盘满** | v1 不做多 Hub 集群联邦，单 Hub 宕机导致跨机调度中断；宿主机磁盘写满会导致 `redb` 提交与审计写入失败。 | 采用低峰期短停 Hub 拷贝 `state.redb` + `blobs/`（或 ZFS/LVM/Windows VSS 文件系统快照）执行每日冷备份（目标 **RTO ~5 分钟，RPO ~24 小时**）；磁盘配额（`10 GiB`）提前拦截 `store`/`blobs` 写满，若 OS 磁盘仍满则写操作 fail-closed 返回 `Internal`/`QuotaExceeded` 同时保留只读排查与离线恢复。 |
| **Windows Worker 登录会话限制** | Windows Worker 运行在用户登录会话计划任务（避开 Session 0 对 ConPTY 的隔离），无人值守重启后在人工登录前不会自启，且用户注销会终止 `DETACHED_PROCESS` `holder` 及托管 PTY。 | 明确记录为 Windows 桌面节点平台边界；面向 7×24 无人值守 Worker 节点建议部署在 Linux 主机或启用持久化后台运行的 WSL2/专用受控桌面会话。 |
| **单进程 `holder` 致命故障半径** | 每节点单一 `sheepcote-holder` 虽对 Rust panic 做会话级隔离，但无法隔离 `abort`、OOM 或底层 Win32/ConPTY FFI 内存损坏，极端故障会中断本机全部交互式 PTY。 | 保持 `sheepcote-holder` 无网络、无 VT 解析器、无重依赖以最小化崩溃面；非交互 Agent 与 MCP 默认走 `machine.exec_stream` 不占 PTY；`core` 探测到 `holder` 异常退出时自动拉起新 `holder` 并经 `events.emit` 上报 `TerminalExited` 通知上层调度器重试。 |
| **延后 Hub E2EE 与调用方验签的残余暴露面** | v1 Hub 可见全部任务、控制面参数与 `Ch >= 1` 交互流明文。 | 强制全链路 SSH / TLS 1.3 + mTLS 传输加密；默认不把 Hub 暴露公网；Worker 零入站监听并通过 `WorkerLocalSandbox` 硬性限制文件系统与可执行命令范围；敏感凭证严禁写入 `store`；高敏感需求留待 v1.x+ 基于 `params._meta` 与 `content_encoding` 统筹增补端到端加密与调用方验签。 |
| **同 OS 用户子进程环境权限与 `OSC 7501` 伪造** | 本地 `LocalIpc` 与 `holder` 以 OS 用户边界作为唯一信任边界（同 `tmux`/`ssh-agent`/`herdr-core`），且 `machine_allowed_roots`/`allowed_exec_prefixes` 仅守卫 RPC 入口，无法阻止同一 OS 用户下的子进程直接读写本机 IPC 或环境文件；受控程序输出任意文本也可能伪造 `OSC 7501` 状态。 | 对不可信多用户或高隔离需求负载共享同一台宿主机场景，必须按用户分配独立 OS 账号或容器隔离；上层调度器应结合进程退出码、超时与任务输出校验而非盲信单一 `OSC 7501` `done` 信号。 |

--------------------------------------------------------------------------------

## Additional Resources

*   原始架构规范：[rust_openrpc_dual_stack_spec.md](../../rust_openrpc_dual_stack_spec.md)
*   上游参考设计：[herdrdev/herdr-core](https://github.com/herdrdev/herdr-core)（无头 PTY 托管、OpenRPC 契约、9 字节分帧流控）与 [myco-ai/myco](https://github.com/chenhg5/myco)（出站反向穿透、租约收件箱状态机、离线附件交付）

## Future Improvements

*   **v1.x+ 公网中继端到端加密（Hub E2EE）与端到端调用方验签**：基于 v1 已预留的 `params._meta` 扩展槽与 `content_encoding` 元数据位及开放 `FeatureFlag`，后续统筹增补同时覆盖 Ch 0 控制面与 `Ch >= 1` 交互流的端到端加密、调用方签名验证与公钥管理。
*   **静态正向拨号入站模式（Worker 入站 `russh`/HTTPS）**：针对既不允许反向外连又不适合 `machine.add --via` 外部管道的特殊内网主机，后续可按需在 Worker 增补受限入站监听与 Hub 公钥/证书钉扎。
*   **`terminal.keep` 与 `OSC 7577` 跨重启终端自动恢复**：`OSC 7577` 是上游 `herdr-core` 用于上报终端断后重建命令的自定义转义序列；v1 忽略不持久化，待后续引入主机重启编排后再落地。
*   **阶段 4+ 外围生态独立仓库/包**：在核心 8 原语稳定后，按公开 OpenRPC 契约独立演进宿主机 `sheepcote mcp serve` 包装器、代理型 `provider` 共享（支持 `keyring://` OS 凭据库）、外部 `sheepcote-runner` 适配层、基于 Git/`store` 的 Skill 同步与外部 Webhook/Cron 触发器。

--------------------------------------------------------------------------------

## Detailed Implementation Plan

本节给出阶段 1–3 核心底座的交付顺序、核心实现契约基线、目标文件白名单与验证门禁，并在文末单独界定阶段 4+ 外围扩展的延后范围。

### Phased Delivery Order（与 CI 门禁对齐）

根 `./Cargo.toml` 按阶段渐进演进，保证每个阶段边界均可通过 `cargo build --workspace` 与对应阶段测试：

1.  **阶段 1（契约、跨层端口与 `redb` 存储层）**：`./Cargo.toml` 为 virtual workspace，启用 `sheepcote-proto`、`sheepcote-core`、`sheepcote-storage` 3 个 crate；导出 `./schema/current.openrpc.json`（经 `UPDATE_SCHEMA=1` 测试开关）并落地 18 张物理 `redb::TableDefinition` 与事务外解耦 `blobs/` + `inline_blobs` 两阶段 GC；出口门禁：`schema_guard`、`storage_resilience` 与 Linux/Windows NTFS `group_commit` 基准（`>= 150 RPC/s`）全部通过。
2.  **阶段 2（双栈传输、Hub 多跳中继与背压门禁）**：向 `workspace.members` 增补 `sheepcote-transport` 与 `sheepcote-runtime`，并在根 `./Cargo.toml` 启用 `[package]`（`name = "sheepcote"`，`autobins = false`，承载 `./tests/` 所需的 `dev-dependencies`）；提供 `./crates/sheepcote-transport/examples/stdio_bridge.rs` 供阶段 2 `ViaPipe` 测试使用；出口门禁：在 Linux、macOS、Windows PR CI 上通过 `parity_stage2_stub` 与基于用户态限速代理的 `backpressure_relay`（10 Mbps / 50 ms RTT，Hub 内部转发 P95 `< 50 ms`）。
3.  **阶段 3（独立 `holder`、全量 8 个内核服务与根 CLI）**：向 `workspace.members` 增补 `sheepcote-holder`，在根 `./Cargo.toml` 启用 `[[bin]] name = "sheepcote" path = "src/main.rs"`；落地完整 `HubPolicyEngine`/`WorkerLocalSandbox`、全量 8 个内核服务与根 CLI；出口门禁：三平台单机 CI 通过 `parity_suite`、`backpressure_relay`、`holder_recovery` 与 `cargo llvm-cov` 覆盖率门禁，发版前在双机/自托管环境通过 `(Windows Hub <-> Linux Worker)` 跨 OS 矩阵。
4.  **阶段 4+（生产运维与解耦外围扩展轨道）**：不阻塞阶段 1–3，在阶段 3 门禁全部通过后独立交付 OS 服务安装器、`sheepcote update` 与消费公开 OpenRPC 契约的外围扩展（见文末 `Deferred Scope`）。

---

### 核心实现契约基线

#### A. Workspace 工具链、依赖版本与显式接线约束

*   **Rust 工具链**：Edition `2021`，MSRV `>= 1.85`（stable）。
*   **关键依赖钉扎**（仅声明无第三方运行期共享库依赖的纯 Rust / OS 原生库，不引入额外请求验签规范化库或原始套接字调优库）：

| 类别 | Crate 与主版本 | 关键特性与约束 |
| --- | --- | --- |
| 异步与编解码 | `tokio = "1"`、`tokio-util = "0.7"`、`bytes = "1"`、`futures = "0.3"`、`async-trait = "0.1"` | `tokio` 按 crate 按需启用最小特性；`async-trait` 支撑 `sheepcote-core` dyn 兼容异步 trait |
| 协议、配置与错误 | `serde = "1"`、`serde_json = "1"`、`schemars = "0.8"`、`toml = "0.8"`、`base64 = "0.22"`、`hex = "0.4"`、`sha2 = "0.10"`、`rand = "0.8"`、`subtle = "2"`、`ulid = "1"`、`thiserror = "2"`、`anyhow = "1"` | `schemars 0.8` 产出 OpenRPC 1.x 兼容 JSON Schema Draft-07；`subtle` 用于 `token_hashes` 常量时间比对 |
| 存储与基准 | `redb = ">=2.4, <3"`、`directories = "5"`、`tempfile = "3"` | 需 `>= 2.4` 提供 `ReadOnlyDatabase::open` 供离线 `db-dump` 使用；`benches/group_commit.rs` 采用 `[[bench]] harness = false` 自统计吞吐与 P95 |
| 双栈传输与 TLS | `russh = "0.49"`、`russh-keys = "0.49"`、`ssh-key = "0.6"`、`axum = "0.8"`（`features = ["ws"]`）、`hyper = "1"`、`hyper-util = "0.1"`、`tower = "0.5"`、`http-body-util = "0.1"`、`tokio-rustls = "0.26"`、`rustls = "0.23"`、`rustls-pki-types = "1"`、`rustls-pemfile = "2"`、`tokio-tungstenite = "0.26"`（`features = ["rustls-tls-webpki-roots"]`，**无 `ring` feature**）、`tower-http = "0.6"`、`rcgen = "0.13"`（dev-dep） | **全工作空间对 `rustls`、`tokio-rustls`、`russh` 显式设 `default-features = false` 关闭 `aws-lc-rs`，统一启用 `ring`**（`rustls`：`["ring","std","tls12","logging"]`；`tokio-rustls`：`["ring","tls12","logging"]`；`russh`：`["ring"]`），启动调用 `CryptoProvider::install_default()`；`hyper` + `http-body-util` 驱动自定义 `tokio-rustls` `axum` 服务与出站 HTTPS 客户端 |
| 终端、路径与 OS | `portable-pty = "0.8"`（仅 POSIX）、`libghostty-vt = "0.2.2"`（静态链接 + `kitty-graphics`，构建期需 Zig `0.15.2`）、`dunce = "1"`、`nix = "0.29"`、`windows-sys = "0.59"` | Windows PTY 直调 Win32 ConPTY + `Windows Job Object`；路径规范化用 `dunce`；支持 `GHOSTTY_SOURCE_DIR` / `GHOSTTY_ZIG_SYSTEM_DIR` / `LIBGHOSTTY_VT_SYS_OPTIMIZE` 离线与优化构建 |
| CLI 与可观测性 | `clap = "4"`、`tracing = "0.1"`、`tracing-subscriber = "0.3"`、`metrics = "0.24"`、`metrics-exporter-prometheus = "0.16"` | `/metrics` 导出标准 Prometheus 文本格式 |

*   **显式套接字与 mTLS 接线**：`ssh/server.rs`、`ssh/client.rs`、`http/server.rs` 与 `http/client.rs` 统一显式通过 `tokio::net::TcpListener::accept()` / `TcpStream::connect()` 调用 `set_nodelay(true)`，再交由 `russh::server::run_stream` / `connect_stream`、自定义 `tokio-rustls` + `hyper-util` 接受循环（在 TLS 握手完成时提取客户端 mTLS DER 证书指纹注入 `axum` 请求扩展）及出站 HTTPS/WSS 客户端。
*   **幂等参数规范化哈希**：对 Hub 权威写操作计算参数哈希时，克隆 `params` → 剔除 `_meta` 字段 → 递归将 JSON Object 键按 `BTreeMap` 字典序重排 → 紧凑 `serde_json::to_vec` → 小写 `SHA-256` hex。

#### B. OpenRPC 线契约、事件全集与双栈入网流程

*   **统一字段与分页约定**：全协议消息 ID 统一命名为 **`msg_id`**（`inbox.send` 上级消息字段为 `parent_msg_id`）；全部列表接口（`inbox.list`、`store.list`、`agent.list`、`system.principal_list`）使用不透明 Base64 `cursor?: String` 与 `limit?: u32`（默认 `50`，上限 `200`）。
*   **错误结构（`RpcErrorData`）**：`{ kind: ErrorKind, hint: String, retryable: bool, retry_after_ms?: u64, details?: serde_json::Value }`；`ErrorKind::Unknown(String)` 统一映射至 JSON-RPC 错误码 `-32099`。
*   **Framed `events.subscribe` 线编码与 `EventPayload` 9 变体**：
    *   Framed 模式下响应方分配 `result.channel`（`Ch >= 1`），**每条 `FrameKind::Data` 帧承载 1 条完整 UTF-8 JSON `EventEnvelope { epoch_id: String, seq: u64, timestamp_ms: u64, trace_id?: String, payload: EventPayload }`**；HTTP SSE `GET /v1/events?scopes=terminal,inbox` 推送同一 JSON 结构，并将 `Last-Event-ID` 编码为 `<epoch_id>:<seq>`。
    *   `EventCursor`: `{ epoch_id: String, seq: u64 }`；`EventScope`: `Terminal | Agent | Inbox | Store | Machine`；`WorkerEvent`: `TerminalStatusChanged | TerminalExited`。
    *   `EventPayload` 完整 9 变体：`TerminalStatusChanged { machine_id, terminal_id, status, turn }`、`TerminalExited { machine_id, terminal_id, exit_code?, signal? }`、`AgentPresenceChanged { agent_id, presence, machine_id? }`、`InboxStateChanged { msg_id, thread_id?, agent_id, state, reason? }`、`InboxCancelRequested { msg_id, agent_id }`、`StoreUpdated { namespace, key, version, sha256 }`、`StoreDeleted { namespace, key, version }`、`MachineConnectionChanged { machine_id, online }`、`ResyncRequired { new_epoch_id, current_seq, dropped_count, affected_scopes: Vec<EventScope> }`（`affected_scopes` 最多含上述 5 项）。
*   **8 个命名空间 `Params` / `Result` 完整契约**：
    *   `system`：
        *   `system.hello { client_name?: String, protocol_generation?: u32, features: Vec<FeatureFlag>, framed?: bool } -> { server_version, protocol_generation: 1, features, epoch_id }`
        *   `system.ping {} -> { ts_ms: u64 }`；`system.status {} -> { role, uptime_s, active_sessions, active_tunnels, active_terminals }`；`system.reload {} -> { reloaded_keys: Vec<String> }`
        *   `system.inspect {} -> { active_sessions: u32, relay_buffer_reserved_bytes: u64, credit_stalled_channels: u32, held_leases_count: u32, oldest_held_lease_age_s: u64, gc_pending_count: u32, blobs_bytes: u64 }`
        *   `system.principal_upsert { record: PrincipalRecord, token_mode?: Keep | Append | Replace } -> { principal_id, raw_token? }`；`system.principal_revoke { principal_id } -> { evicted_sessions: u32 }`；`system.principal_list { cursor?, limit? } -> { items: Vec<PrincipalRecord>, next_cursor? }`（脱敏 `token_hashes`）；`system.token_create { role, allowed_machines, ttl_seconds } -> { token_id, raw_token, expires_at_ms }`
    *   `terminal`：
        *   `run { machine?, argv: Vec<String>, cwd?, env?, cols?: 120, rows?: 40, labels? } -> TerminalRecord`；`list { machine? } -> { items: Vec<TerminalRecord> }`；`get { machine?, terminal_id } -> TerminalRecord`；`read { machine?, terminal_id, last_lines? } -> { text, status, turn }`
        *   `send { machine?, terminal_id, text, conflict_mode? } -> { accepted: true }`（3s 静默窗冲突返 `Busy { retry_after_ms: 3000 - elapsed_ms }`，活跃草稿冲突返 `Busy { retry_after_ms: draft_remaining_ms }`）；`keys { machine?, terminal_id, keys: Vec<String> } -> { sent: true }`；`interrupt / kill { machine?, terminal_id } -> { ok: true }`；`label { machine?, terminal_id, labels } -> TerminalRecord`；`report_status { machine?, terminal_id, status } -> { ok: true }`
        *   `wait { machine?, terminal_id, until: WaitPredicate, timeout_ms } -> { matched: bool, status, turn, timed_out: bool }`（`WaitPredicate`: `StatusIn(Vec<TerminalStatus>)` | `TurnGt(u64)` | `OutputContains(String)` | `Exited`）
        *   `attach { machine?, terminal_id, readonly?: bool } -> { channel }`；`FrameKind::Facts` JSON 为 `{ cols?: u16, rows?: u16, color_depth?: u8, readonly?: bool }`（只读生效规则：`attach.readonly || facts.readonly`）
    *   `filesystem`：
        *   `read { machine?, path, offset_bytes?, max_bytes? } -> { content_b64, size_bytes, truncated }`（`max_bytes` 原文字节上限 `<= 1 MiB`，Base64 后约 `<= 1.33 MiB` 稳居 `2 MiB` Ch 0 上限内）；`write { machine?, path, content_b64, create_parents? } -> { bytes_written, sha256 }`；`edit { machine?, path, edits: Vec<{ old_text, new_text }> } -> { edits_applied, sha256 }`（失败返 `InvalidParams` 且 `details = { edit_index, match_count }`）
        *   `FilesystemUploadTarget` 使用 `#[serde(tag = "kind", rename_all = "snake_case")]`：`Path { path }` | `TerminalStaging { terminal_id, filename }`；`upload_begin { machine?, target, expected_size_bytes? } -> { upload_id, channel }`；`upload_finish { machine?, upload_id, sha256 } -> { path, bytes_written, sha256 }`；`upload_abort { machine?, upload_id } -> { aborted: true }`；`download_begin { machine?, path } -> { channel, size_bytes }`；`download_abort { machine?, channel } -> { aborted: true }`
    *   `store`：
        *   公开 `StoreObjectMeta`: `{ namespace, key, version, size_bytes, sha256, updated_at_ms, ttl_expires_at_ms?, content_encoding? }`（内部 `storage_kind`/`tombstone` 不暴露线格式）
        *   `list { namespace, prefix?, cursor?, limit? } -> { items: Vec<StoreObjectMeta>, next_cursor? }`；`get { namespace, key, msg_id? } -> { meta: StoreObjectMeta, content_b64?, content_utf8? }`（`<= 1 MiB`）；`put { namespace, key, content_b64?, content_utf8?, expected_version?, ttl_seconds?, content_encoding? } -> StoreObjectMeta`（`content_b64`/`content_utf8` 二选一）；`delete { namespace, key, expected_version? } -> { deleted: true }`
        *   `stream_put_begin { namespace, key, expected_version?, ttl_seconds?, content_encoding?, expected_size_bytes? } -> { upload_id, channel }`；`stream_put_finish { upload_id, sha256 } -> StoreObjectMeta`；`stream_put_abort { upload_id } -> { aborted: true }`；`stream_get_begin { namespace, key, msg_id? } -> { channel, meta: StoreObjectMeta }`；`stream_get_abort { channel } -> { aborted: true }`
    *   `agent`：
        *   `AgentRecord`: `{ agent_id, owner_principal_id, machine_id?, labels, allowed_pollers, allow_from, presence, last_seen_ms? }`
        *   `register { agent_id, machine_id?, labels?, allowed_pollers?, allow_from? } -> AgentRecord`；`unregister { agent_id, force?: bool } -> { unregistered: true }`；`heartbeat { agent_id } -> { ok: true }`；`get { agent_id } -> AgentRecord`；`list { match_labels?, machine_id?, online_only?, cursor?, limit? } -> { items: Vec<AgentRecord>, next_cursor? }`
    *   `inbox`：
        *   `InboxMessage`: `{ msg_id, thread_id, parent_msg_id?, from_principal_id, sender_agent_id?, to_agent_id, hop_count, state, lease_id?, lease_expires_at_ms?, visible_after_ms, retry_count, release_count, cancel_requested, payload, attachments: Vec<StoreRef>, reply_payload?, reply_attachments?, reason?, trace_id?, created_at_ms, updated_at_ms }`
        *   `DeliveryItem`: `{ agent_id, msg_id?, status: Delivered | RejectedAllowFrom }`
        *   `send { target: AgentTarget, sender_agent_id?: String, thread_id?, parent_msg_id?, payload: serde_json::Value, attachments?: Vec<StoreRef> } -> { thread_id, matched: u32, deliveries: Vec<DeliveryItem> }`；`poll { agent_id, wait_ms?: 20_000 } -> { message?: InboxMessage }`
        *   `ack { msg_id, lease_id } -> { state, lease_expires_at_ms }`；`hold { msg_id, lease_id, extend_ms } -> { state, lease_expires_at_ms }`；`release { msg_id, lease_id, reason? } -> { state, visible_after_ms }`；`reply { msg_id, lease_id, payload, attachments?: Vec<StoreRef> } -> { state }`；`fail { msg_id, lease_id, reason } -> { state }`；`get { msg_id } -> InboxMessage`（自动回退 `inbox_archive`）；`list { agent_id?, thread_id?, state?, trace_id?, include_archived?: bool, cursor?, limit? } -> { items: Vec<InboxMessage>, next_cursor? }`；`cancel { msg_id } -> { state, cancel_requested }`（对已终态消息幂等返回当前态且 `cancel_requested: false`）
    *   `events`：
        *   `subscribe { cursor?: EventCursor, scopes?: Vec<EventScope> } -> { channel }`；`poll { cursor?: EventCursor, wait_ms?: 20_000, limit? } -> { events: Vec<EventEnvelope>, next_cursor: EventCursor }`；`emit { machine_id, event: WorkerEvent }`（Ch 0 Notification）
    *   `machine`：
        *   `add { machine_id, via_command, via_args, labels? } -> MachineRecord`；`list {} -> { items: Vec<MachineRecord> }`；`remove { machine_id } -> { removed: true }`；`register_tunnel { machine_id, capabilities: Vec<FeatureFlag>, os: String, active_terminal_ids: Vec<String> } -> { registered: true, pruned_terminal_ids: Vec<String> }`
        *   `exec { machine?, argv, cwd?, env?, timeout_ms? } -> { exit_code, stdout_b64, stderr_b64, truncated: bool }`（`stdout`/`stderr` 原文各上限 `512 KiB`，超出截断并置 `truncated = true`）；`exec_stream { machine?, argv, cwd?, env?, merge_stderr?: bool } -> { channel }`
*   **双栈短期 Token 入网协议（`sheepcote connect <hub_url> --token <short_token>`）**：
    *   `<hub_url>` 按 `ssh://host:port` 或 `wss://host:port` 分派双栈，`--machine-id` 默认取主机名，要求显式传入 `--hub-fingerprint <sha256>` 或 `--trust-on-first-use`。
    *   Worker 生成本地 Ed25519 密钥落盘至 `<worker_state_dir>/node_identity.key`（OpenSSH PEM，`0600` / 当前用户 SID DACL），换证结果与钉扎指纹写入 `<worker_state_dir>/node_token.json`（`{ hub_url, machine_id, principal_id, bearer_token?, hub_ssh_fingerprint?, hub_tls_fingerprint? }`）。
    *   Hub 校验短期 Token 未过期/未消费（失效返 `Unauthorized`）且请求 `machine_id` 命中 `enrollment_tokens.allowed_machines`（越界返 `Forbidden`）：**WSS 栈**走 `POST /v1/enroll { token, machine_id, ssh_pubkey }` 返回 `200 OK { principal_id, bearer_token }`（失败返回 `400`/`401`/`403` + `RpcErrorData` JSON）；**SSH 栈**以 `username = "enroll"` + password `<short_token>` 接入 `sheepcote-enroll` 子系统，交换单行 `\n` JSON `{ machine_id, ssh_pubkey }` → `{ ok, principal_id?, error? }` 后关闭入网会话。
    *   `http/client.rs` 在指定 `--hub-fingerprint` / 已钉扎 `hub_tls_fingerprint` / `--trust-on-first-use` 时，向 `rustls::ClientConfig` 挂载自定义 `rustls::client::danger::ServerCertVerifier` 核验服务端叶子证书 DER SHA-256 指纹；未指定时走 `webpki-roots` 标准校验。

#### C. 安全模型、事件可见性矩阵与 `redb` 18 张物理表定义

*   **`PrincipalRecord` 鉴权与 ACL**：
    *   `pubkey_fingerprints: Vec<String>`（OpenSSH `SHA256:<base64-no-pad>`）；`cert_sha256_fingerprints: Vec<String>`（mTLS 客户端 DER 证书小写 SHA-256 hex）；`token_hashes: Vec<String>`（32 字节随机令牌 `SHA-256` 小写 hex + `subtle` 常量时间比对）。
    *   `allowed_namespaces: BTreeMap<String, NamespaceAccess>`（`Read` / `Write` / `ReadWrite`，支持尾部 `*` 前缀通配）；`AgentRecord.allow_from` 与 `allowed_pollers` 支持精确 `principal_id`、`"role:<name>"` 与 `"*"`。
    *   `role = "admin"` 放行全部方法与命名空间；`member`/`node` 须满足角色默认集合与 allowlist 交集。`machine.add`/`remove`、`system.reload`/`inspect`、`system.principal_*` 与 `system.token_create` 严格限定仅 `role = "admin"`。`inbox.send` 若传入 `sender_agent_id` 必须属于调用方 `Principal`（或 `admin`，否则返 `Forbidden`），未传时限流桶键为 `(principal_id, "_anonymous_")`。
*   **多用户 `EventBus` 可见性矩阵**：`admin` 可见全部事件；非 `admin` 仅接收：`Terminal*`（该终端 `owner_principal_id == principal.id`）、`Inbox*`（发送者、目标 Agent 所有者或 `allowed_pollers`）、`Store*`（`allowed_namespaces` 含该命名空间 `Read`/`ReadWrite`）、`AgentPresenceChanged`（拥有该 Agent 或命中其 `allow_from`）、`MachineConnectionChanged`（命中 `Principal.allowed_machines`）。`cursor: None` 从 `current_seq`（tail）开始订阅；`cursor.seq > current_seq` 或落后出环一律发送 `ResyncRequired`（携带当前 `current_seq`）。
*   **`WorkerLocalSandbox` 与跨平台进程隔离**：
    *   `allowed_exec_prefixes: Vec<Vec<String>>`（每条前缀内部 `Vec<String>` 须非空；外层空列表拒绝一切执行），同时约束 `terminal.run` 与 `machine.exec*`；禁止隐式 `sh -c`/`cmd /c`。当白名单首元素为裸命令名（无路径分隔符，如 `["git"]`）时，强制要求请求 `argv[0]` 同样不含路径分隔符再按 `PATH` 解析匹配（阻断 `/tmp/git` 仿冒）。
    *   `FilesystemUploadTarget::TerminalStaging` 写入 `<worker_state_dir>/staging/terminals/<terminal_id>/<sanitized_filename>`（不要求 `<worker_state_dir>` 位于 `machine_allowed_roots` 内）；`sanitized_filename` 拒绝 `/`、`\`、`..`、`:`、控制字符与 Windows 保留设备名且 `<= 128` UTF-8 字节。
    *   Unix PTY、Windows PTY 与 `machine.exec*` 统一按 `strip_env_prefixes = ["SHEEPCOTE_"]` 剥离敏感环境变量；`pty_windows.rs` 调 `CreateProcessW` 时按 `CommandLineToArgvW` 逆向规则逐参数转义引号与反斜杠。
*   **`redb` 18 张物理 `TableDefinition<K, V>`（分 13 组逻辑实体与索引）**：
    值统一采用紧凑 UTF-8 `serde_json` 字节；落盘截止时间统一为 Unix Epoch 毫秒 `u64`（运行期按 `boot_unix_ms + Instant::elapsed()` 单调推进，重启时基于系统时钟恢复）；`InboxState` 持久化 `#[repr(u8)]` 固定为：`Queued = 0`、`Delivered = 1`、`Acked = 2`、`Held = 3`、`Done = 4`、`Failed = 5`：

| # | 表名 | `redb::TableDefinition<K, V>` | 清扫/维护策略 |
| --- | --- | --- | --- |
| 1 | `meta_schema` | `(&str, u32)` | 启动校验 `schema_version` |
| 2 | `principals` | `(&str, &[u8])` | 启动加载内存索引；吊销即驱逐活跃连接 |
| 3 | `enrollment_tokens` | `(&str, &[u8])` | 每 60s 短读扫描过期/已消费项，分批删除 |
| 4 | `machines` | `(&str, &[u8])` | `--via` 外部管道节点注册表 |
| 5 | `terminals_active` | `((&str, &str), &[u8])` | `run`/`label`/`kill`/`TerminalExited`/`register_tunnel` 同步 |
| 6 | `agents` | `(&str, &[u8])` | 启动加载内存标签索引；`presence`/`last_seen_ms` 驻内存 |
| 7 | `inbox_active` | `(&str, &[u8])` | 活跃消息主表 |
| 8 | `inbox_by_lease` | `((u64, &str), ())` | 每 **1s** 扫描到期租约并触发 `Notify` |
| 9 | `inbox_by_agent_state` | `((&str, u8, u64, &str), ())` | `inbox.poll` 按 `state: u8`（`0..=5`）范围检索 |
| 10 | `inbox_by_blob` | `((&str, &str), ())` | 钉扎活跃与 30d 归档消息的全部附件 `sha256` |
| 11 | `inbox_archive` | `(&str, &[u8])` | 每 60s 短读扫描超 30d 归档，分 `128–256` 键批删除并解钉 `inbox_by_blob` |
| 12 | `inbox_archive_by_thread` | `((&str, &str), ())` | 按 `thread_id` 检索历史归档 |
| 13 | `idempotency_keys` | `((&str, &str, &str), &[u8])` | 每 60s 短读扫描超 24h 终态项，分批删除 |
| 14 | `store_meta` | `((&str, &str), &[u8])` | 每 60s 短读扫描 TTL/7d tombstone 过期项，分批删除 |
| 15 | `store_by_blob` | `((&str, &str, &str), ())` | `store` 对象对 `inline_blobs`/磁盘 `blobs/` 的反向引用索引 |
| 16 | `inline_blobs` | `(&str, &[u8])` | `<= 64 KiB` 内容寻址载荷；每 60s 短读清理零引用项 |
| 17 | `active_uploads` | `(&str, &[u8])` | 每 60s 清理超 15m 空闲上传；`store.stream_put_finish` 统一落盘 `blobs/` |
| 18 | `gc_candidates` | `(&str, u64)` | 每 **15 分钟**无事务 500 文件/批扫盘写入；每 60s 回收超 1h 宽限期项 |

*   **`StorageHandle` 批量隔离不变量**：`StorageHandle` 暴露强类型 `StorageCommand`（各实体写命令均支持伴随原子写入 `idempotency_keys`）与只读查询接口；Group Commit Actor 对批内每条命令严格分两阶段执行——先纯只读校验全部前置条件（幂等哈希、版本、租约、存在性），全部通过后再一次性执行不可失败的写表操作，确保单条失败绝不在共享 `WriteTransaction` 中残留半写状态。

#### D. 跨 Crate 端口、本地 IPC 线格式与 Hub 中继不变量

*   **`sheepcote-core/src/ports.rs` dyn 兼容接口骨架**（全部异步 trait 标注 `#[async_trait::async_trait]`）：
    *   `TransportKind`: `LocalIpc | SshDirect | SshReverseTunnel | WebSocketDirect | WebSocketReverseTunnel | ViaPipe | HttpRpc`。
    *   `CallContext`: `{ principal: PrincipalRecord, transport_kind: TransportKind, is_framed: bool, max_blocking_timeout: Option<Duration>, conn_id: u64 }`。
    *   `FrameReader`: `async fn next_frame(&mut self) -> Result<Option<Frame>>;`；`FrameWriter`: `async fn write_frame(&mut self, frame: Frame) -> Result<()>; async fn flush(&mut self) -> Result<()>;`。
    *   `SessionTransport`: `fn kind(&self) -> TransportKind; fn into_split(self: Box<Self>) -> (Box<dyn FrameReader>, Box<dyn FrameWriter>);`。
    *   `RpcDispatcher`: `async fn dispatch(&self, ctx: &CallContext, req: RpcRequest) -> RpcResponse;`；`SessionAcceptor`: `async fn accept_session(&self, principal: PrincipalRecord, transport: Box<dyn SessionTransport>);`；`TransportDialer`: `async fn dial_reverse_tunnel(&self, cfg: &WorkerConfig) -> Result<Box<dyn SessionTransport>>;`、`async fn spawn_via_pipe(&self, cmd: &str, args: &[String]) -> Result<Box<dyn SessionTransport>>;`；`EventStreamSource`: `async fn subscribe_events(&self, principal: &PrincipalRecord, cursor: Option<EventCursor>, scopes: Vec<EventScope>) -> Result<EventReceiver>;`；`Authenticator`: `async fn verify_ssh_pubkey(&self, fp: &str) -> Result<Option<PrincipalRecord>>;`、`async fn verify_bearer_token(&self, raw: &str) -> Result<Option<PrincipalRecord>>;`、`async fn verify_mtls_cert(&self, der_sha256: &str) -> Result<Option<PrincipalRecord>>;`、`async fn enroll_with_token(&self, raw: &str, machine_id: &str, ssh_pubkey: &str) -> Result<EnrollmentResult>;`；`HealthMetricsSource`: `fn health_status(&self) -> HealthSnapshot;`、`fn render_prometheus_metrics(&self) -> String;`；`ConfigReloader`: `async fn reload_from_disk(&self) -> Result<Vec<String>>;`。
*   **`HolderIpcProto` 二进制线格式**（单连接复用全部 `terminal_id`，`len: u32 LE` 为后续 `1B tag + payload` 总字节数，单帧硬上限 `4 MiB`，`protocol_version = 1`，版本不匹配返 `Error { code: "version_mismatch", server_version: 1 }` 并断连）：
    *   原始字节二进制帧（免 Base64）：`0x10 = Write`（`tid_len: u16 LE | tid_utf8 | raw_bytes`）、`0x20 = Output`（`tid_len: u16 LE | tid_utf8 | stream_offset: u64 LE | raw_bytes`）。
    *   JSON 控制/事件帧（请求帧带 `req_id: u64` 与 `0x1F` 配对）：`0x01 = Hello { protocol_version: 1 }`、`0x02 = HelloAck { protocol_version: 1, holder_pid }`、`0x03 = Spawn`、`0x04 = Resize`、`0x05 = Signal`、`0x06 = Kill`、`0x07 = AttachFromOffset`、`0x08 = ListActive`、`0x09 = TriggerRedraw`、`0x1F = RpcReply { req_id, ok, result?, error? }`、`0x21 = StreamGap { terminal_id, skipped_bytes, new_offset }`、`0x22 = ForegroundProcess { terminal_id, pid, command }`、`0x23 = Exited { terminal_id, exit_code?, signal? }`。
    *   生命周期：新 `core` 重连主动驱逐旧 `core` 连接并按 `AttachFromOffset` 续传；`holder` 持 `<runtime_dir>/holder.lock` 排他锁防双起；`core` 自动拉起 `holder` 后以 `50ms -> 200ms` 退避轮询就绪（总超时 `5s`）。
*   **`LocalIpc` 交接与 `ViaPipe` 生命周期**：
    *   `LocalIpc` 接受连接后在轻量 Plain 读循环中用 `BytesMut` 逐行处理 JSON-RPC；收到 `system.hello { framed: true }` 写出 `\n` 响应后，将剩余未消费 `BytesMut` 前缀连同底层流封装为 `FramedLocalTransport` 移交 `SessionAcceptor`；OS 用户放行的 `LocalIpc` 连接统一赋予合成主体 `PrincipalRecord { id: "local-admin", roles: ["admin"], allowed_methods: ["*"], allowed_namespaces: { "*": ReadWrite }, allowed_machines: ["*"] }`；`sheepcote connect --stdio` 为双向透明字节桥接器。POSIX 监听前 `connect()` 探测旧 socket，仅 `ConnectionRefused` 时 `unlink()`；Windows Named Pipe 首个实例设独占，每次 `accept` 后立即异步创建下一实例。
    *   `ViaPipe` 由 Hub 在启动加载 `machines` 表与 `machine.add` 时拉起常驻监督任务（`2s -> 5s -> 30s` 带抖动重启，`machine.remove` 终止子进程）；建连后 Hub 主动发 `system.hello { framed: true }`，调 `system.status` + `terminal.list` 对账 `terminals_active`，并向远端发起 `events.subscribe` 转发 `TerminalStatusChanged`/`TerminalExited` 回 Hub `EventBus`。
*   **Hub 中继与双向复用硬不变量**：
    1. **Ch 0 双向分派与 `id` 重映射**：`session.rs` 按字段存在性分流 Request（`method`+`id`）、Notification（仅 `method`）、Response（`result`/`error`+`id`）；`hub_relay.rs` 为每条出站隧道维护单调 `u64` `forwarded_rpc_id` 映射表，隧道断开时立即向全部挂起请求返回 `ErrorKind::Unavailable`。
    2. **Hub 转发响应钩子与 `trace_id` 注入**：`router.rs` 转发跨机请求前若 `params._meta.trace_id` 为空则生成 ULID 注入；转发成功的 `terminal.run`/`label`/`kill` 响应在 Hub 侧拦截并原子更新 `redb::terminals_active`。
    3. **FIFO `ClosePayload` 与屏障错误码**：入站 `FrameKind::Close` 排在已缓冲 `Data` 帧之后按 FIFO 原样透传其 `ClosePayload`，仅底层异常断连才合成断连 `Close`；流完成屏障 `30s` 超时返 `Unavailable`，SHA-256 失配返 `InvalidParams` 并删临时文件。
    4. **隐式初始信用与全局 `128 MiB` 记账**：新建 `result.channel` 隐式授予 `256 KiB` 初始信用（双向通道 `terminal.attach`/`machine.exec_stream` 各自独立 `256 KiB`）；全局 `128 MiB` 按通道打开静态预留 `256 KiB`（精确 `512` 条活跃中继通道上限），超限统一返 `ErrorKind::Busy`。
    5. **`ViaPipe` 奇偶与流式归类**：`ViaPipe` 约定 Hub 为发起方（奇数）、远端 `connect --stdio` 为响应方（偶数）；显式区分 4 个跨机中继流式方法（`terminal.attach`、`filesystem.upload_begin`、`filesystem.download_begin`、`machine.exec_stream`）与 3 个 Hub 本端终结流式方法（`store.stream_put_begin`、`store.stream_get_begin`、`events.subscribe`）。

#### E. `sheepcote.toml` 配置基线与 `machine: None` 路由

*   **`[hub]` 默认项**：`role = "hub" | "standalone"`、`ssh_listen = "127.0.0.1:2222"`、`http_listen = "127.0.0.1:8443"`、`tls_cert`、`tls_key`（缺失时报错拒启）、`mtls_ca?`、`ssh_host_key`、`state_dir`、`[[hub.bootstrap_principals]]`（仅首次启动 `principals` 表为空时写入）、`immediate_concurrency_per_session = 64`、`long_wait_concurrency_per_session = 16`、`rpc_rate_limit_per_principal_min = 600`、`agent_heartbeat_timeout_s = 45`、`group_commit_max_batch = 64`、`global_relay_buffer_limit = "128MiB"`、`event_bus_ring_capacity = 16384`、`total_blobs_quota = "10GiB"` 及 §5 `inbox` 默认租约/熔断参数。
*   **`[worker]` 默认项**：`state_dir`（统一存放 `node_identity.key`、`node_token.json`、`staging/`、`audit/`、`run/`）、`machine_allowed_roots`、`allowed_exec_prefixes`、`strip_env_prefixes = ["SHEEPCOTE_"]`、`draft_idle_timeout_s = 60`、`vt_scrollback_bytes = "10MiB"`（兼容旧字段 `vt_scrollback_lines`）、`vt_kitty_image_storage_bytes = "16MiB"`、`holder_ring_buffer = "2MiB"`、`attach_backlog_limit = "4MiB"`、`max_terminals_per_node = 32`、`terminal_staging_quota = "256MiB"`、`node_staging_quota = "1GiB"`。`[herdr]` 支持可选 `default_shell`（未配置时 Unix 回退 `$SHELL` basename → `"sh"`，Windows 回退 `"pwsh"`）。
*   **`<session>` 派生与目录回退**：`<session>` 取自 `[hub].state_dir` 或 `[worker].state_dir` 规范路径的 `SHA-256` 前 12 位小写 hex；POSIX `XDG_RUNTIME_DIR` 未设置时，运行目录回退至 `<state_dir>/run`（权限 `0700`）。
*   **`Standalone` 与 `machine: None` 路由**：`--with-local-worker` 通过一对内存双工 `mpsc<Frame>` `SessionTransport` 将本机 Worker 注册为 `"local"` 至 `hub_relay.rs`（控制面与 `Ch >= 1` 流复用同一中继路径），`machine: None` 路由至 `"local"`；纯 Hub 模式收到 `machine: None` 的 Worker 类方法返回 `ErrorKind::NotFound`。

---

### Target Files to Create/Modify（阶段 1–3 精确文件白名单）

#### Workspace 根配置与契约基线

##### 1. `./Cargo.toml` (Create)
*   **Type / Scope**：Cargo Workspace 清单与根包定义
*   **Proposed Changes**：阶段 1 为 virtual workspace（`proto`/`ports`/`storage`）；阶段 2 增补 `transport`/`runtime` 并启用根 `[package]`（`autobins = false` + 集成测试 `dev-dependencies`）；阶段 3 增补 `holder` 与 `[[bin]] name = "sheepcote" path = "src/main.rs"`；钉扎 §A 全部依赖版本与 `ring` 特性。

##### 2. `./sheepcote.example.toml` (Create)
*   **Type / Scope**：分组参考配置文件
*   **Proposed Changes**：按 §E 提供完整的 `[hub]`（含 `[[hub.bootstrap_principals]]` 示例）与 `[worker]` 配置、全部默认数值配额，并逐项注释标明 `system.reload` 热重载项与需重启项。

##### 3. `./schema/current.openrpc.json` (Create)
*   **Type / Scope**：自动生成的 OpenRPC 1.x 控制面契约文件
*   **Proposed Changes**：阶段 1 经 `UPDATE_SCHEMA=1 cargo test -p sheepcote-proto --test schema_guard` 导出，作为所有客户端、上层调度器与 CI 漂移检查的唯一契约源。

##### 4. `./schema/released.openrpc.json` (Create — v1.0 发布时冻结)
*   **Type / Scope**：OpenRPC 向后兼容基线
*   **Proposed Changes**：在 `v1.0` 发布时从 `current.openrpc.json` 复制冻结，驱动 `schema_is_backward_compatible` 破坏性变更拦截。

##### 5. `./.github/workflows/ci.yml` (Create)
*   **Type / Scope**：跨平台 CI 门禁流水线
*   **Proposed Changes**：在 `ubuntu-latest`（安装 `musl-tools` 并设 `CC_x86_64_unknown_linux_musl=musl-gcc`）、`macos-latest`、`windows-latest`（配置 `ilammy/msvc-dev-cmd`）执行构建、动态/静态链接审计、`rustfmt`/`clippy`、`schema_guard`、`storage_resilience`、单元与单机双栈集成测试（阶段 2 `parity_stage2_stub` + `backpressure_relay`；阶段 3 `parity_suite` + `holder_recovery`）及 stable `cargo llvm-cov` 门禁；另定义双机/自托管 `(Windows Hub <-> Linux Worker)` 矩阵工作流。

---

#### Crate 1：`./crates/sheepcote-proto/`（零 I/O 协议契约与 9 字节帧编解码）

##### 6. `./crates/sheepcote-proto/Cargo.toml` & `./crates/sheepcote-proto/src/lib.rs` (Create)
*   **Type / Scope**：纯协议 Crate 入口
*   **Proposed Changes**：仅依赖序列化、Schema 生成与字节帧编解码抽象，严禁引入网络、存储或 OS I/O 依赖。

##### 7. `./crates/sheepcote-proto/src/rpc.rs` (Create)
*   **Type / Scope**：严格 JSON-RPC 2.0 信封与错误定义
*   **Proposed Changes**：实现严格单条请求/通知/响应信封、嵌套于 `params._meta` 的 `RequestMeta`（含 `idempotency_key`、`traceparent`/`trace_id` 及自由扩展占位）、开放枚举 `ErrorKind`、JSON-RPC 整数错误码映射（含 `Unknown -> -32099`）与 `RpcErrorData`。

##### 8. `./crates/sheepcote-proto/src/frame.rs` (Create)
*   **Type / Scope**：兼容 `herdr-core` 的 9 字节 `FrameCodec`
*   **Proposed Changes**：实现 9 字节帧头、`FrameKind`（`0..=6` 与受 `hello` 门控的 `7 = Stderr`）及全部控制载荷（含 `Facts` JSON）；实现防 DoS 预分配上限（解码增量 `64 KiB`、Ch 0 上限 `2 MiB`、`Ch >= 1` 单帧上限 `64 KiB`）与 EOF 截断尾帧检测。

##### 9. `./crates/sheepcote-proto/src/methods/`（`mod.rs`, `system.rs`, `terminal.rs`, `filesystem.rs`, `store.rs`, `agent.rs`, `inbox.rs`, `events.rs`, `machine.rs`）与 `./crates/sheepcote-proto/src/openrpc.rs` (Create)
*   **Type / Scope**：8 个命名空间强类型契约模型与 OpenRPC 注册表（不含运行时并发调度元数据）
*   **Proposed Changes**：按 §B 实现全部方法 `Params`/`Result` 与共享 DTO（统一 `msg_id`、`system.hello` `protocol_generation` 与可选 `client_name`、`HelloParams.framed` 与 `server.status` 兼容别名、`EventEnvelope` 与 9 变体 `EventPayload`），并由 `openrpc.rs` 导出 `schema/current.openrpc.json` 供 `rpc.discover` 返回。

##### 10. `./crates/sheepcote-proto/tests/schema_guard.rs` (Create)
*   **Type / Scope**：OpenRPC 新鲜度、`herdr-core` 兼容与 `FrameCodec` 集成测试
*   **Proposed Changes**：支持 `UPDATE_SCHEMA=1` 写入 `./schema/current.openrpc.json`；验证 `schema_is_fresh`、`schema_is_backward_compatible`（`v1.0` 前检测 `./schema/released.openrpc.json` 不存在时跳过，冻结后强制生效）、`params._meta` 严格嵌套、`HelloParams.framed` 与 `server.status` 兼容解析、`FrameKind` 编解码、截断尾帧报错与 DoS 预分配上限。

---

#### Crate 2：`./crates/sheepcote-core/`（跨层端口、共享配置、`HolderIpcProto` 与零网络 `local_ipc`）

##### 11. `./crates/sheepcote-core/Cargo.toml` & `./crates/sheepcote-core/src/lib.rs` (Create)
*   **Type / Scope**：轻量跨层边界 Crate（无网络、无加密、无路径规范化依赖）
*   **Proposed Changes**：保证 `sheepcote-holder` 依赖本 crate 时不引入 HTTP/SSH 或加密依赖。

##### 12. `./crates/sheepcote-core/src/ports.rs` & `./crates/sheepcote-core/src/config.rs` (Create)
*   **Type / Scope**：dyn 兼容跨 crate 端口、安全 DTO 与共享配置结构
*   **Proposed Changes**：
    *   `ports.rs`：按 §C/§D 实现 `PrincipalRecord`、`NamespaceAccess`、`TransportKind`、`CallContext`、`FrameReader`、`FrameWriter`、`SessionTransport`、`TransportDialer`、`RpcDispatcher`、`SessionAcceptor`、`EventStreamSource`、`Authenticator`、`HealthMetricsSource` 与 `ConfigReloader`。
    *   `config.rs`：定义 §E 的 `HubConfig`（含 `BootstrapPrincipal`）与 `WorkerConfig` 结构及默认值校验，供 `sheepcote-runtime` 热重载与根 CLI 加载共用。

##### 13. `./crates/sheepcote-core/src/holder_ipc.rs` & `./crates/sheepcote-core/src/local_ipc/`（`mod.rs`, `unix.rs`, `windows.rs`） (Create)
*   **Type / Scope**：`core <-> holder` 二进制 IPC 协议与跨平台 OS 用户边界 `local_ipc` 底座
*   **Proposed Changes**：
    *   `holder_ipc.rs`：按 §D 实现完整 `HolderIpcProto` 帧编解码（`4B u32 LE len` + `1B tag` + 原始字节/JSON 载荷，单帧上限 `4 MiB`，`protocol_version = 1`）。
    *   `local_ipc/{mod.rs, unix.rs, windows.rs}`：提供 OS 用户边界本地 IPC（POSIX `0700` 运行目录 + `0600` Socket + 启动前 `connect()` 探测清理陈旧 socket；Windows Named Pipe 当前用户 SID DACL + 拒绝远端客户端 + 首个实例独占与 `accept` 循环重建）。

---

#### Crate 3：`./crates/sheepcote-storage/`（纯 Rust `redb` Group Commit + `inline_blobs` + 事务外解耦 `blobs/`）

##### 14. `./crates/sheepcote-storage/Cargo.toml` & `./crates/sheepcote-storage/src/lib.rs` (Create)
*   **Type / Scope**：事务持久化与大对象库 Crate（不含审计日志）
*   **Proposed Changes**：暴露具体句柄 `StorageHandle`（强类型 `StorageCommand` Actor 通道、只读查询与解耦 `BlobManager`）、基于 `redb::ReadOnlyDatabase::open` 的离线只读导出入口 `open_readonly(path)`（自动脱敏 `token_hashes`）以及低峰压缩入口 `compact_database(path)`（循环执行 `while db.compact()? {}` 直至收敛）。

##### 15. `./crates/sheepcote-storage/src/schema.rs` & `./crates/sheepcote-storage/src/migrations.rs` (Create)
*   **Type / Scope**：`redb` 18 张物理表定义（13 组逻辑实体）与版本迁移守卫
*   **Proposed Changes**：按 §C 声明全部 18 张 `redb::TableDefinition<K, V>` 与持久化 `InboxState` `#[repr(u8)]` 枚举（`0..=5`）；启动校验 `schema_version`（高版本库拒启；正向迁移前自动复制 `.bak` 备份）。

##### 16. `./crates/sheepcote-storage/src/actor.rs` (Create)
*   **Type / Scope**：纯元数据自适应 Group Commit 单写者 Actor
*   **Proposed Changes**：专用 OS 线程接收 `StorageCommand` 并按批（上限 `64` 条）合入单次 `redb::WriteTransaction`，严格执行“先纯只读校验前置条件 → 后一次性不可失败写表”隔离提交，严禁在 Actor 线程执行磁盘 `blobs/` 搬移或删除；维护内存 `principals` 与 `agents` 热索引；按 §C 周期（1s 租约、60s 过期/归档/`inline_blobs` 清理）在事务外短读扫描后分 `128–256` 键批提交删除。

##### 17. `./crates/sheepcote-storage/src/blobs.rs` (Create)
*   **Type / Scope**：事务外 I/O 池解耦的磁盘 `blobs/` 与两阶段 GC
*   **Proposed Changes**：维护按 `sha256` 粒度的异步互斥锁表与事务外阻塞 I/O 池；上传提交遵循“获取 `sha256` 锁 → 短元数据事务 #1（从 `gc_candidates` 移除该 `sha256` 并在 `active_uploads` 钉扎 `finalized_sha256`）→ 事务外原子移入 `blobs/`（含 Windows 共享锁冲突有界重试）→ 短元数据事务 #2（写 `store_meta`/`store_by_blob` 并删 `active_uploads`；若遇 `expected_version` `Conflict` 同样清除 `active_uploads`）→ 删残余 `.tmp` 并释锁”；每 15 分钟无事务按 500 文件/批扫盘标记 `gc_candidates`；1 小时宽限期后在短事务内二次复核零引用（若已重新被引用则仅移出 `gc_candidates` 跳过删盘）并在事务外删除磁盘文件。

##### 18. `./crates/sheepcote-storage/tests/storage_resilience.rs` & `./crates/sheepcote-storage/benches/group_commit.rs` (Create)
*   **Type / Scope**：存储弹性集成测试与阶段 1 Group Commit 性能基准
*   **Proposed Changes**：
    *   `storage_resilience.rs`：验证单写者锁拒启、混合成功/失败 Group Commit 先校验后写入隔离、`<= 64 KiB` `inline_blobs` 在 `store_meta` 覆盖/TTL 过期/删除后仍保障 `inbox` 附件可读、并发“孤儿块进 `gc_candidates` + 新上传相同 SHA-256 取消待回收”与 Tx #2 `Conflict` 清理、大文件搬移不阻塞并发元数据写事务、升级前 `.bak` 生成与降级拒启、`compact_database` 循环压缩、以及离线只读导出的 `token_hashes` 脱敏。
    *   `group_commit.rs`（`[[bench]] harness = false`）：阶段 1 在 Linux 与 Windows NTFS 测量并发纯元数据写吞吐与 P95 延迟，验证满足 `>= 150 RPC/s` 目标 SLO。

---

#### Crate 4：`./crates/sheepcote-transport/`（双栈传输：内嵌 `russh` + `axum` 0.8 + `--via`）

##### 19. `./crates/sheepcote-transport/Cargo.toml` & `./crates/sheepcote-transport/src/lib.rs` (Create)
*   **Type / Scope**：双栈传输适配 Crate（仅依赖 `proto` + `ports`）
*   **Proposed Changes**：复用 `sheepcote-core::local_ipc` 暴露 OpenRPC `LocalIpc` 监听（按 §D 实现 Plain→Framed 无损交接并赋予合成 `local-admin` 主体），通过 `sheepcote-core::ports` 对接 `runtime`（经 `Authenticator` 鉴权、经 `HealthMetricsSource` 暴露监控端点）。

##### 20. `./crates/sheepcote-transport/src/ssh/`（`mod.rs`, `server.rs`, `client.rs`, `via.rs`）与 `./crates/sheepcote-transport/examples/stdio_bridge.rs` (Create)
*   **Type / Scope**：Hub 内嵌 `russh` 服务端、Worker 出站客户端、`--via` 穿透管道与阶段 2 测试桥接辅助程序
*   **Proposed Changes**：
    *   `server.rs`：仅用于 Hub 的内嵌 `russh` 服务端（默认 `:2222`），显式 `set_nodelay(true)` + `run_stream`；持久化 Ed25519 主机密钥；支持常规 Ed25519 公钥登录 `sheepcote-connect`/`sheepcote-tunnel`（字节 0 起 Framed）以及 `username = "enroll"` + 短期 Token 登录 `sheepcote-enroll` 子系统（单行 `\n` JSON 换证后关闭通道）。
    *   `client.rs`：纯 Rust `russh` 出站客户端（显式 `set_nodelay(true)` + `connect_stream`），承载 CLI 直连、`sheepcote-enroll` 短期 Token 入网（含 `--hub-fingerprint` / `--trust-on-first-use` 校验）与 Worker 出站反向隧道（带抖动指数退避重连）。
    *   `via.rs`：外部管道适配器（`wsl.exe`、`kubectl exec -i`、标准 SSH 管道），驱动 Plain 行协议无损切换至 9 字节 Framed。
    *   `examples/stdio_bridge.rs`（阶段 2 测试辅助程序）：轻量 `stdin/stdout <-> LocalIpc` 桥接器，供阶段 2 `parity_stage2_stub.rs` 参数化验证 `ViaPipe`（阶段 3 切换至真实 `sheepcote connect --stdio`）。

##### 21. `./crates/sheepcote-transport/src/http/`（`mod.rs`, `server.rs`, `ws_adapter.rs`, `client.rs`, `sse.rs`） (Create)
*   **Type / Scope**：Hub `axum` 0.8 HTTP/WebSocket 服务端、出站 HTTPS/WSS 客户端与 SSE 适配层
*   **Proposed Changes**：
    *   `ws_adapter.rs`：统一封装服务端与客户端 WebSocket 流为二进制帧通道，对齐最大帧长、拒绝文本帧、维持协议保活并在关闭时校验截断尾帧。
    *   `server.rs`：仅用于 Hub，通过自定义 `tokio-rustls` + `hyper-util` 接受循环（显式 `set_nodelay(true)` + 提取客户端 mTLS DER 证书指纹）驱动 `axum` 0.8，挂载 `POST /v1/enroll`、`/v1/websocket`、`/v1/tunnel/{machine}`、单条 `POST /v1/rpc`（构造 `CallContext { transport_kind: HttpRpc, is_framed: false, max_blocking_timeout: Some(25s) }`）、`/healthz` 与 `/metrics`（Prometheus 文本格式）。
    *   `sse.rs`：实现 `GET /v1/events`（解析 `scopes` 查询参数与 `Last-Event-ID: <epoch_id>:<seq>`，按 15 秒发送保活注释）。
    *   `client.rs`：显式 `set_nodelay(true)`，基于 `hyper` + `tokio-rustls`（支持自定义 `ServerCertVerifier` 叶子证书指纹钉扎）实现 `POST /v1/enroll` 与出站 HTTP/SSE/WSS 客户端（含带抖动指数退避重连）。

---

#### Crate 5：`./crates/sheepcote-holder/`（每节点独立无网络 PTY 守护进程）

##### 22. `./crates/sheepcote-holder/Cargo.toml` & `./crates/sheepcote-holder/src/lib.rs` (Create)
*   **Type / Scope**：独立无网络 PTY 托管 Crate（仅依赖 `proto` + `ports`、POSIX `portable-pty` 与 OS 进程原语）
*   **Proposed Changes**：启动获取 `<runtime_dir>/holder.lock` 排他锁防双起；校验 `HolderHello { protocol_version: 1 }` 握手并维持会话级 panic 隔离主循环（单终端异常不影响其他终端或导致守护进程退出）；不引入任何网络或加密依赖。

##### 23. `./crates/sheepcote-holder/src/ring.rs`, `pty_unix.rs`, `pty_windows.rs`, `ipc_server.rs` (Create)
*   **Type / Scope**：单环形缓冲、跨平台 PTY 进程树管理与可重连 IPC 服务
*   **Proposed Changes**：
    *   `ring.rs`：每 PTY 单条 `2 MiB` 按单调 `stream_offset` 索引的环形缓冲（永不阻塞 PTY 读线程）；消费端落后超 `2 MiB` 时推进读游标并发出显式 `StreamGap`。
    *   `pty_unix.rs`：基于 `portable-pty` 托管 POSIX PTY，按 `strip_env_prefixes` 剥离敏感环境变量，周期上报前台进程组，响应重绘请求执行 `cols ± 1` 抖动触发 `SIGWINCH` 屏幕重绘，并保证终止时回收整组子进程无僵尸。
    *   `pty_windows.rs`：直调 Win32 ConPTY（`CreatePseudoConsole` + 按 `CommandLineToArgvW` 逆向规则严格转义参数 + `CREATE_SUSPENDED` 创建子进程并先绑定 `Windows Job Object` 再恢复执行，消除挂载竞态），按 `strip_env_prefixes` 剥离敏感环境变量；经 ConPTY 输入管道投递 ETX（`0x03`）中断；经 `Windows Job Object` 探测活动进程树并在终止时完整清除整棵子进程树；响应重绘请求对 `ResizePseudoConsole` 执行 `cols ± 1` 抖动触发屏幕重绘。
    *   `ipc_server.rs`：复用 `sheepcote-core::local_ipc` 监听受 OS 用户边界保护的本机 `holder` 端点，使用 `HolderIpcProto` 二进制帧，新 `core` 重连时主动驱逐旧连接并从 `stream_offset` 续传。

---

#### Crate 6：`./crates/sheepcote-runtime/`（会话调度、多跳中继、安全引擎、独立审计、VT 扫描与 8 个内核服务）

##### 24. `./crates/sheepcote-runtime/Cargo.toml` & `./crates/sheepcote-runtime/src/lib.rs` (Create)
*   **Type / Scope**：核心运行时 Crate（依赖 `proto` + `ports` + `storage` 与纯 Rust VT/路径规范化库；不依赖 `sheepcote-holder` 与 `sheepcote-transport`）
*   **Proposed Changes**：实现 `sheepcote-core::ports` 的全部入站与服务端口（`RpcDispatcher`、`SessionAcceptor`、`EventStreamSource`、`Authenticator`、`HealthMetricsSource`），并接收根二进制注入的 `TransportDialer` 与 `ConfigReloader`。

##### 25. `./crates/sheepcote-runtime/src/security.rs` & `./crates/sheepcote-runtime/src/audit.rs` (Create)
*   **Type / Scope**：Hub 策略引擎、Worker 本机能力上限沙箱与异步审计日志
*   **Proposed Changes**：
    *   `security.rs`：按 §C 实现 `HubPolicyEngine`（方法 ACL、`admin` 专属方法校验、`agent`/`terminal` 归属权与 `allowed_pollers`/`allow_from`、`Principal.allowed_machines`、`events.emit` 节点归属、`EventBus` 按 `Principal` 可见性过滤、`store` 命名空间读写权限与消息级附件隐式只读授权，不做 `store` 业务关键字内容扫描）与 `WorkerLocalSandbox`（无条件 `machine_allowed_roots` + `allowed_exec_prefixes: Vec<Vec<String>>` 含裸命令名禁路径分隔符防仿冒，同时约束 `terminal.run` 与 `machine.exec*`）。
    *   `audit.rs`：供 Hub 与 Worker 共用：异步缓冲写入按日切分的 `audit/YYYY-MM-DD.jsonl`（30 天轮转），强制透传 `trace_id` 并脱敏凭据。

##### 26. `./crates/sheepcote-runtime/src/session.rs` & `./crates/sheepcote-runtime/src/scheduler.rs` (Create)
*   **Type / Scope**：全双工会话驱动、Ch 0 双向分派、运行时 2 级并发隔离、流完成屏障与 2 级出站调度器
*   **Proposed Changes**：拆分读写半部任务与 RAII 会话守卫；在 Ch 0 区分 Request/Notification/Response 支撑双向并发调用；在运行时维护 `Immediate`（64）/ `LongWait`（16）两级并发隔离（`system.ping` 直通）；实现统一 2 级出站调度（Ch 0 控制帧优先于 `Ch >= 1` 固定 `16 KiB` 数据块，按 `credit > 0` 轮询）；实现 `Ch 0` `*_finish` 等待 `Ch >= 1` `Close` 帧的流完成屏障（30s 超时返 `Unavailable`，SHA-256 失配返 `InvalidParams`）；实现 15 秒 Ch 0 `system.ping` 与 45 秒半开连接回收。

##### 27. `./crates/sheepcote-runtime/src/hub_relay.rs` (Create)
*   **Type / Scope**：Hub 多跳路由、`ViaPipe` 监督器与响应方奇偶 Channel 重映射器（阶段 2 落地）
*   **Proposed Changes**：按 §D 全部中继不变量维护反向隧道、`Standalone` 内存双工 `"local"` 与常驻 `--via` 监督任务（启动加载 `machines`、`machine.add`/`remove` 启停、建连后自动 `hello` + 对账 `terminals_active` + 订阅远端事件）统一路由表及单调 `conn_id` CAS 接管；维护 Ch 0 `forwarded_rpc_id` 重映射表（断连统一返 `Unavailable`）；仅对 4 个跨机中继流式方法改写 `result.channel`；维护 FIFO `ClosePayload` 透传、每通道 `256 KiB` 缓冲与静态预留的全局 `128 MiB` 硬上限（精确 `512` 条上限，超限返 `ErrorKind::Busy`）。

##### 28. `./crates/sheepcote-runtime/src/vt.rs` & `./crates/sheepcote-runtime/src/holder_client.rs` (Create)
*   **Type / Scope**：纯 Rust VT 屏幕状态、`OSC 7501` 扫描、ANSI 快照序列化与 `holder` 自动拉起/IPC 客户端
*   **Proposed Changes**：`vt.rs` 通过共享单专用 OS 线程（`sheepcote-vt` Single VT Actor）托管 `!Send` 的 `libghostty_vt::Terminal`（启用 `kitty-graphics`）与 `key::Encoder`，保留字节级 `OSC 7501` 扫描器，提供双档位 `VT Formatter` 快照（`FirstPaint` 预算保护 + `ViewportOnly` 慢观察者重置）、`PLAIN Formatter` 软折行还原读屏、增量尾部窗口 `MatchOutput`、模式感知 `KeyEncoder`、Focus 编码、无头 `on_pty_write` 应答与 `StreamGap` `CAN (0x18)` 复位；`holder_client.rs` 复用 `sheepcote-core::local_ipc` 探测本机 `holder`，支持像素级 `Resize` 透传，未运行时以脱离会话方式自动拉起 `sheepcote holder` 并按 `50ms -> 200ms`（总超时 `5s`）轮询就绪。

##### 29. `./crates/sheepcote-runtime/src/services/`（`mod.rs`, `router.rs`, `system.rs`, `terminal.rs`, `filesystem.rs`, `store.rs`, `agent.rs`, `inbox.rs`, `events.rs`, `machine.rs`） (Create)
*   **Type / Scope**：8 个内核命名空间业务逻辑与路由
*   **Proposed Changes**：
    *   `router.rs`：提取嵌套 `params._meta`（跨机转发前缺失 `trace_id` 时生成 ULID 注入）；按 `CallContext` 校验非 Framed / `HttpRpc` 下的 `UnsupportedMode` 与 `25s` 阻塞上限；Hub 端执行 `HubPolicyEngine` + `BTreeMap` 规范化哈希幂等 + 拦截转发成功的 `terminal.run`/`label`/`kill` 响应原子同步 `redb::terminals_active`；Worker 端执行 `WorkerLocalSandbox`；按 §E 处理 `machine: None` 路由；记录 Hub/Worker 本地 `audit`。
    *   `system.rs`：处理 `system.hello`（含 `protocol_generation` 与 `framed` 别名）、`system.ping`、`rpc.discover`、`system.status`（含 `server.status` 别名）、`system.reload`（经 `ConfigReloader` 重载且不覆盖 `redb::principals`）、`system.inspect` 以及 `admin` 专属的 `system.principal_upsert`（支持 `token_mode: Keep | Append | Replace`）/`principal_revoke`（驱逐活跃会话）/`principal_list` 与 `system.token_create`。
    *   `terminal.rs`：Worker 侧对接 `holder_client.rs`；实现人机防冲突立即退避（按 §B 计算 `retry_after_ms`，含 `draft_idle_timeout_s = 60s` 自动清除草稿锁，只读 `attach` 观察者丢弃输入帧且不重置静默计时）、`wait` 谓词、`report_status` 侧信道与单观察者 `> 4 MiB` 背压全屏 ANSI 快照重绘。
    *   `filesystem.rs`：Worker 经 `WorkerLocalSandbox` 校验 `machine_allowed_roots`（`TerminalStaging` 写入 `<worker_state_dir>/staging/terminals/<terminal_id>/<sanitized_filename>`，受 `terminal_staging_quota = 256MiB`、`node_staging_quota = 1GiB` 配额限制并自动清理），实现 `read`（原文 `<= 1 MiB`）/`write`（含 Windows 文件共享冲突有界重试）/`edit`（有序唯一匹配原子落盘）及带流完成屏障的对称 `upload`/`download`。
    *   `store.rs`：对接 `StorageHandle`，保持领域无关，实现乐观锁版本、`ttl_seconds`、7 天 `tombstone`、`inline_blobs` 与磁盘 `blobs/` 统一内容寻址读取（携带 `msg_id` 且 `store_meta` 已覆盖/过期/删除时，从 `inbox_active`/`inbox_archive` 解析 `StoreRef` 合成 `StoreObjectMeta` 并按 `size_bytes <= 64 KiB` 探测 `inline_blobs` 或 `blobs/`）与变更推送 `EventBus`。
    *   `agent.rs`：管理 `owner_principal_id` / `allowed_pollers` / `allow_from` 校验、内存 `presence`/`last_seen_ms`（45s 心跳超时置离线）与标签检索、`unregister` 待处理任务检查。
    *   `inbox.rs`：实现 6 态租约状态机（Unix Epoch ms + 单调推进）、每 `agent_id` 内存 `tokio::sync::Notify`（Group Commit 与 1s 扫描放行即时唤醒 `inbox.poll`）、`inbox_active`/`inbox_archive` 迁移、`lease_id` 栅栏、原子校验 `StoreRef`（缺失 `NotFound` / 无权 `Forbidden` / 校验失配 `InvalidParams`）并钉扎 `inbox_by_blob`、`sender_agent_id` 归属校验、`parent_msg_id` `hop_count` 递增与 `max_hops`/`max_fanout`/双层限流、`Selector` 原子扇出、`get`（回退 `inbox_archive`）、`list`（按 §B 过滤与分页）、`cancel`、`poll`（`HttpRpc` 阻塞硬上限 `25s`）与事件发射。
    *   `events.rs`：维护内存 `(epoch_id, seq)` 环形事件总线（`16,384` 条 / `<= 32 MiB`），执行 §C 多用户按 `Principal` 可见性过滤；支持 Framed `Ch >= 1` 与 SSE 订阅；校验 `role = "node"` + `machine_id` 后接收 `events.emit`（收到 `TerminalExited` 同步删除 `terminals_active`）；`cursor.seq > current_seq` 或慢消费者下发 `ResyncRequired` 哨兵。
    *   `machine.rs`：管理 `machine.register_tunnel`（校验 `Principal.allowed_machines` 并按 `active_terminal_ids` 对账清理 `terminals_active`）、`admin` 专属 `machine.add`（持久化 `--via` 节点并启动监督任务）/`remove`、`list`、`exec`（剥离 `strip_env_prefixes`，`stdout`/`stderr` 各上限 `512 KiB`）与 `exec_stream`（响应方分配 `result.channel`、协商 `Stderr` 帧与退出码关闭载荷）。

---

#### 根二进制 CLI 与跨 OS 集成测试套件

##### 30. `./src/main.rs` & `./src/cli/`（`mod.rs`, `hub.rs`, `core.rs`, `holder.rs`, `connect.rs`, `principal.rs`, `debug.rs`, `schema.rs`, `config.rs`） (Create — 阶段 3)
*   **Type / Scope**：统一单二进制 CLI 装配入口（装配工作空间内全部 6 个内部 crate）
*   **Proposed Changes**：
    *   `hub.rs`：`sheepcote hub [--with-local-worker]` 启动 Hub（可选进程内双工挂载本机 `"local"` Worker）。
    *   `core.rs`：`sheepcote core` 读取 `<worker_state_dir>/` 已落盘凭据运行 Worker 守护进程并维持 SSH/WSS 反向隧道与本机 `LocalIpc`。
    *   `connect.rs`：`sheepcote connect <hub_url> --token <short_token> [--machine-id <id>] [--hub-fingerprint <sha256> | --trust-on-first-use] [--run]` 完成一次性双栈换证落盘（加 `--run` 直接进入 `core` 运行循环）；隐藏模式 `connect --stdio` 为双向透明字节桥接远端 `LocalIpc`；另提供 `sheepcote rpc <method> [json]` 执行直接 RPC 调用。
    *   `principal.rs`：承载 `principal add/rotate/revoke/list`（`rotate` 默认 `token_mode = Append`）与 `token create --role node --ttl 15m`；默认连本机 `LocalIpc` 在线调用 `system.principal_*`/`token_create`，仅显式传 `--offline --db-path <file>` 时直接读写 `redb`。
    *   `debug.rs` & `schema.rs`：离线 `debug db-dump --db-path <file>`（仅用于停服/崩溃现场或 `.bak` 快照，自动脱敏 `token_hashes`）、`debug compact`（低峰循环 `redb` 压缩）、`schema`（复用 `sheepcote-proto` 导出）。
    *   `holder.rs` & `config.rs`：隐藏 `holder` 子命令；`config.rs` 加载 §E 配置并向 `runtime` 注入 `ConfigReloader`（支持 `system.reload` RPC 与 Unix `SIGHUP`）。

##### 31. `./tests/common/`（`mod.rs`, `stub_services.rs`, `shaper.rs`）, `./tests/parity_stage2_stub.rs`, `./tests/parity_suite.rs`, `./tests/backpressure_relay.rs`, `./tests/holder_recovery.rs` (Create — 阶段 2/3)
*   **Type / Scope**：共享测试夹具（用户态限速代理 + 阶段 2 Stub）、分阶段双栈对等、背压隔离与故障恢复集成测试
*   **Proposed Changes**：
    *   `tests/common/{mod.rs, stub_services.rs, shaper.rs}`（阶段 2）：提供阶段 2 内置 stub/echo RPC 与流式服务，以及零管理员权限的进程内用户态异步 TCP 代理 `shaper.rs`（令牌桶限速 10 Mbps + 双向各 25 ms 延迟队列模拟 50 ms RTT）。
    *   `parity_stage2_stub.rs`（阶段 2）：基于 `stub_services.rs` 与 `examples/stdio_bridge.rs` 验证 `herdr-core` 兼容别名、双栈 framed 传输、Hub 多跳中继、Ch 0 双向重映射、FIFO `ClosePayload` 与流完成屏障，参数化覆盖 6 种连接模式 + `POST /v1/rpc` / SSE `GET /v1/events`。
    *   `parity_suite.rs`（阶段 3）：切换至全量 8 个真实内核服务与真实 `sheepcote connect --stdio`，覆盖 `HubPolicyEngine` ACL + 多用户 `EventBus` 隔离 + 附件隐式读授权（含 `inline_blobs` 覆盖不丢失）、`WorkerLocalSandbox`、双栈 `connect --token` 入网、在线 `principal`/`token` 管理与吊销驱逐、OS 用户边界 `LocalIpc` 与离线 `debug db-dump`；支持读取 `SHEEPCOTE_TEST_HUB_SSH_ADDR`、`SHEEPCOTE_TEST_HUB_WS_ADDR`、`SHEEPCOTE_TEST_HUB_SSH_FINGERPRINT`、`SHEEPCOTE_TEST_HUB_TLS_FINGERPRINT`、`SHEEPCOTE_TEST_TOKEN`、`SHEEPCOTE_TEST_ADMIN_TOKEN` 执行 `(Windows Hub <-> Linux Worker)` 跨 OS 矩阵。
    *   `backpressure_relay.rs`（阶段 2 基于 stub 激活，阶段 3 切换真实服务）：经 `shaper.rs` 在 10 Mbps / 50 ms RTT 下执行慢读下载（PR CI 默认 `24 MiB`，可通过 `SHEEPCOTE_BACKPRESSURE_BYTES=209715200` 切换 `200 MiB` 压测），断言单通道中继缓冲 `<= 256 KiB`、全局中继缓冲 `<= 128 MiB`（超限返 `Busy`）、Hub 内部转发 P95 `< 50 ms`、无中继通道/缓冲/在线状态泄漏及无死锁。
    *   `holder_recovery.rs`（阶段 3）：验证 `core` 脱离会话自动拉起 `holder`（含 `holder.lock` 与 `5s` 就绪轮询）、强制终止 `core` 与重启 Hub 后子进程 PID 不变且 `terminals_active` 归属权保留、突发 `> 2 MiB` 输出触发 `StreamGap` 与 `cols ± 1` 屏幕重绘且不阻塞子进程 `stdout`、跨平台 `terminal.kill` 完整清除整棵子进程树，以及 Windows ConPTY `terminal.report_status` 侧信道兜底。

---

### Deferred Scope (Stage 4+ — 不属于阶段 1–3 文件写入白名单)

以下外围模块待阶段 1–3 全部门禁通过后在 `./extensions/` 或独立仓库交付，阶段 1–3 不创建：
*   **MCP 安全桥接（`mcp-serve` / `mcp-bridge`）**：客户端 `sheepcote mcp bridge` 与宿主机 `sheepcote mcp serve` 包装层（解析 `tools/call` 并审计，保持内核 `exec_stream` 透明）。
*   **跨机 LLM 代理（`provider-proxy`）**：仅宿主机代理模式（支持 `keyring://` OS 凭据库，在写入方 schema 层保障凭据零入库，无用量计费统计，仅留防死循环熔断）。
*   **OS 服务安装器与热升级（`service-installer`、`sheepcote update`）**：Hub 支持用户计划任务或可选 Windows Service / `systemd`；Worker 用 Windows 计划任务 `At Logon` / `systemd --user`；Windows `.exe -> .old` 替换与升级后 `holder` 重连。
*   **独立外围生态**：`sheepcote-runner`（多厂商 CLI 适配）、基于 Git/`store` 的 `skill-sync` 与外部 Webhook/Cron `automation`。

---

### Verification Plan

*   **Compilation, Build & Link Audit（三平台非特权用户干净环境，无外部 `sshd` 或第三方共享库）**：
    *   宿主构建：`cargo build --workspace --release`
    *   Linux 静态构建与审计（需 `musl-tools` + `CC_x86_64_unknown_linux_musl=musl-gcc`）：`cargo build --release --target x86_64-unknown-linux-musl`，随后执行 `file target/x86_64-unknown-linux-musl/release/sheepcote` 与 `readelf -d target/x86_64-unknown-linux-musl/release/sheepcote` 断言静态无 `NEEDED` 条目。
    *   三平台宿主动态链接审计（确认仅链接 OS 系统库，零第三方运行期库）：Linux `ldd target/release/sheepcote`（仅允许 `libc`/`libm`/`libgcc_s`/`ld-linux`）；macOS `otool -L target/release/sheepcote`（仅允许 `/usr/lib/libSystem*` 与系统 Framework）；Windows（`ilammy/msvc-dev-cmd`）`dumpbin /dependents target\release\sheepcote.exe`（仅允许标准 Windows 系统 DLL）。
*   **Static Analysis & Linting**：
    *   `cargo fmt --all -- --check`
    *   `cargo clippy --workspace --all-targets -- -D warnings`
*   **Contract, Storage, Unit Tests & Stage 1 Benchmark**（场景细则见 Target Files #10、#18）：
    *   `cargo test --package sheepcote-proto --test schema_guard`（阶段 1 变更契约后执行 `UPDATE_SCHEMA=1 cargo test -p sheepcote-proto --test schema_guard` 刷新）
    *   `cargo test --package sheepcote-storage --test storage_resilience`
    *   `cargo test --workspace --lib`
    *   阶段 1 基准：`cargo bench --package sheepcote-storage --bench group_commit`（Linux 与 Windows NTFS 验证持续吞吐 `>= 150 RPC/s` 并记录 P95 基线）
*   **Test Coverage Gate（Stable Rust）**：
    *   `cargo llvm-cov --package sheepcote-proto --package sheepcote-storage --package sheepcote-runtime --lcov --output-path lcov.info --fail-under-lines 85 --fail-under-regions 85`（要求上述核心 crate 汇总的 line 与 region 覆盖率同时 `>= 85%`）。
*   **E2E Integration & Cross-OS Matrix Gates**（场景细则见 Target Files #31）：
    *   阶段 2 PR CI（`ubuntu-latest`、`macos-latest`、`windows-latest`）：`cargo test --test parity_stage2_stub -- --nocapture` 与 `cargo test --test backpressure_relay`（默认 `24 MiB`，验证 Hub 内部转发 P95 `< 50 ms`、单通道 `<= 256 KiB`、全局 `<= 128 MiB`）。
    *   阶段 3 PR CI（三平台）：`cargo test --test parity_suite -- --nocapture`、`cargo test --test backpressure_relay` 与 `cargo test --test holder_recovery`。
    *   发版前压测与跨 OS 矩阵：以 `SHEEPCOTE_BACKPRESSURE_BYTES=209715200` 运行 `cargo test --test backpressure_relay` 验证 `200 MiB` 满载背压；并在双机/自托管环境配置 §31 所列 6 个 `SHEEPCOTE_TEST_*` 环境变量后于 Linux Worker 执行 `cargo test --test parity_suite -- --nocapture` 验证 `(Windows Hub <-> Linux Worker)` 全量双栈对等。

--------------------------------------------------------------------------------

*Drafted with EGM*
