# Sheepcote 系统架构

[文档索引](README.md) · [单机试运行](running.md) · [Supervisor 运维](supervisor.md) · [协议与客户端](protocol.md) · [备份与恢复](durability.md)

**Cloud 决定谁能在哪台机器上做什么，Worker 在目标机器上执行，Holder 保持交互终端存活。** 每台机器上的 Supervisor 负责管理本机进程，不转发业务请求。本文描述当前代码的行为，历史方案和迁移计划见[设计文档索引](README.md#设计文档)。

## 进程与部署

下图把常见的单机部署和远端 Worker 放在一起。实线表示业务连接或数据访问，虚线表示进程监管。箭头表示谁发起连接；Worker 注册成功后，Cloud 可以沿同一条连接反向发送请求。

```mermaid
flowchart TB
    Client[客户端] -->|本地 IPC / SSH / HTTP / WebSocket| Cloud
    subgraph A[主机 A · 单机模式]
        SA[Supervisor A] -.-> Cloud
        SA -.-> WA[Worker local]
        SA -.-> HA[Holder A]
        WA -->|本机注册| Cloud
        WA -->|终端 IPC| HA
        Cloud --> DB[(state.redb + blobs)]
    end
    subgraph B[主机 B · 远端执行节点]
        SB[Supervisor B] -.-> WB[Worker build-01]
        SB -.-> HB[Holder B]
        WB -->|终端 IPC| HB
    end
    WB -->|主动建立反向隧道| Cloud
```

- **单机**：同一台机器启用 Cloud 和 Worker。两者是独立进程，通过本机 IPC 通信。`local` 是保留的机器 ID，不表示调用客户端所在的机器。
- **分布式**：主机 A 可只启用 Cloud。主机 B 先用一次性令牌注册身份，再由 Worker 使用保存的凭据连接 Cloud。注册成功不等于在线，是否可路由取决于当前隧道。另有 `machine.add` 的 `via` 子进程通道，见[机器服务](../crates/sheepcote-runtime/src/services/machine.rs)。
- **离线与嵌入**：没有 Cloud 时，Worker 仍可通过本机端点处理终端、文件和本地 Agent 会话，但没有 Cloud 的共享收件箱和存储。宿主程序也可用 `WorkerRuntime::new_embedded` 和独立运行目录嵌入 Worker，通过 `HolderEnsurer` 按需启动 Holder，无需外部 Supervisor 守护进程。这是库接入方式，不是另一个 CLI 子命令。

### 从启动到可接收请求

1. 安装后的 [Launcher](../src/launcher.rs) 按自身路径区分安装模式，读取 `state.json` 的当前版本，交给 `sheepcote-runtime` 执行。源码调试直接运行 Runtime。[CLI](../src/cli/mod.rs) 区分管理命令、业务调用和内部服务角色。
2. [Supervisor](../crates/sheepcote-runtime/src/supervisor/daemon.rs) 启动时先检查仍存活的 Holder、Cloud、Worker，结合锁、运行记录和进程身份决定能否接管。处理未完成的更新后，先启动缺失的 Cloud，再启动 Worker。Cloud 启动失败不应阻止 Worker 提供本机服务。
3. [受管 Worker](../src/cli/internal.rs) 先尝试接回已有 Holder。启动时若本机 Cloud 已启用或正在运行，Worker 选择本机注册；否则有节点凭据时建立远端隧道。两条路径不会同时启用。
4. Worker 通过 `machine.register_tunnel` 上报机器能力、Profile、活动终端和会话等信息。Cloud 用这些信息校正记录。重连时按 `conn_id` 区分新旧连接，旧连接迟到的断开通知不会移除新路由。

排障时区分三个信号：`sheepcote supervisor status` 看进程，`sheepcote rpc system.ping` 看 Cloud 是否响应，`sheepcote rpc machine.list` 看目标 Worker 是否在线。只有单机模式才要求 `sheepcote rpc system.status` 返回的 `result.local_route_ready` 为真。

## 进程之间如何通信

| 入口 | 接收方 | 处理内容 |
| --- | --- | --- |
| `sheepcote worker restart` 等管理命令 | `supervisor.sock` | 启停、健康检查、版本切换。管理命令不经过 Cloud。 |
| `sheepcote rpc …`、网络客户端 | 通常是 `cloud.sock`、SSH 或 HTTP/WebSocket 监听器 | 认证、授权、执行 Cloud 方法或路由到 Worker。 |
| 直接接入本机 Worker 的客户端 | `worker.sock` | 在本机执行，不经过 Cloud；只提供 Worker 实现的方法。 |
| Worker 的 `HolderClient` | `holder.sock` | 创建、读写、调整大小及重新接管 PTY，不是公开 OpenRPC 接口。 |

表中是 Unix 名称，Windows 使用[命名管道](../crates/sheepcote-core/src/local_transport/mod.rs)。本机业务端点信任通过操作系统身份校验的用户，使用本地管理员身份；应保护运行目录及套接字权限。可选的 [herdr 兼容端点](../crates/sheepcote-transport/src/herdr/)接入 Cloud，不与原生协议共用一份契约。

### Cloud 如何决定在哪里执行

[CloudRuntime](../crates/sheepcote-runtime/src/services/router.rs) 根据调用者身份检查方法权限、速率和连接能力，再按方法决定执行位置。

| 请求 | Cloud 的工作 | Worker 的工作 |
| --- | --- | --- |
| `store.*`、`inbox.*`、`agent.register` | 校验命名空间或收件人权限，读写权威记录 | 不需要在线 Worker |
| `machine.list`、`machine.register_tunnel` | 管理节点信息、连接和可用能力 | 注册并报告运行状态 |
| `terminal.*`、`filesystem.*`、`machine.exec*` | 选机、检查机器权限和适用的资源归属、转发 | 校验本地路径或命令，操作目标机器的资源 |
| `agent.session_open`、`agent.turn_*` | 保存会话与归属，按会话绑定的机器转发执行请求 | 管理模型后端、审批、运行中的 Turn 和输出流 |

对于支持选机的调用，优先使用显式 `machine`，其次按 `machine_selector` 匹配；两者都没有时只尝试在线的 `local`，不会随意挑选远端机器。执行端的 [WorkerLocalSandbox](../crates/sheepcote-runtime/src/security.rs) 仍检查工作目录、命令前缀和环境变量。Cloud 的管理员权限不能替代 Worker 的许可，命令白名单也不是操作系统级隔离。

## 追踪一次终端请求

```mermaid
sequenceDiagram
    participant C as 客户端
    participant G as Cloud
    participant W as Worker
    participant S as 目标机 Supervisor
    participant H as Holder
    C->>G: terminal.run(machine, argv, cwd)
    G->>W: 校验权限并转发
    W->>W: 检查命令和目录，初始化 VT
    opt Holder 尚不可连接
        W->>S: holder.ensure
        S->>H: 按需启动
        S-->>W: Holder 就绪
    end
    W->>H: 创建 PTY 和子进程
    H-->>W: 创建成功
    W-->>G: 返回终端记录
    G->>G: 记录终端归属
    G-->>C: terminal_id
    C->>G: terminal.attach(terminal_id)
    G->>W: 转发 attach
    W-->>G: Worker 侧通道号
    G-->>C: 客户端侧通道号
    H-->>W: PTY 输出
    W-->>G: 屏幕快照与增量输出
    G-->>C: 按映射转发帧
```

**为什么终端和 Worker 分进程？** [Holder](../crates/sheepcote-runtime/src/holder/daemon.rs) 持有真实 PTY、子进程和有限的输出环形缓冲；[终端服务](../crates/sheepcote-runtime/src/services/terminal.rs) 使用 [libghostty-vt](../crates/sheepcote-runtime/src/vt.rs) 维护屏幕、解析按键并服务多个观察者。初次 attach 用快照的 `applied_offset` 区分已包含的输出和还要发送的增量。

Worker 重启后能重新连接仍存活的 Holder，从缓冲重放输出。若缓冲已覆盖部分历史，Worker 可请求重绘，但不能找回全部字节。Holder 或主机重启后，数据库里的终端记录不能复活原 Shell。

## 流式通道与背压

普通 RPC 只需一问一答；`terminal.attach`、`agent.turn_attach` 等方法需要持续的分帧连接。`POST /v1/rpc` 或单次 CLI 调用不能承载后续数据流。

- [Session](../crates/sheepcote-runtime/src/session.rs) 在通道 0 上双向传递 JSON-RPC 请求、响应和通知，非零通道传递流数据。通道号只在当前连接中有效。
- [CloudRelay](../crates/sheepcote-runtime/src/cloud_relay.rs) 为跨机流维护两端的 `(conn_id, channel)` 映射。例如 Worker 返回通道 7，客户端可能得到通道 3。Cloud 改写响应中的 `result.channel`，后续双向转发。`store` 上传下载和 `events.subscribe` 在 Cloud 结束，不占用 Worker 隧道。
- [调度器](../crates/sheepcote-runtime/src/scheduler.rs) 把长等待与即时请求分开计数，`system.ping` 不占这两类名额。出站控制帧优先，数据按通道轮转。下游归还可发送字节额度后，中继才给上游补充额度；中继预算不足时拒绝新流，而不是无限缓存。正常关闭时，`Close` 排在本通道已排队的数据之后。

## Agent 会话与消息

通过 Cloud 打开会话时，[Agent 服务](../crates/sheepcote-runtime/src/services/agent.rs) 把所有者、目标机器、Profile 与工作目录写入会话记录。**拿到 `session_id` 并不表示模型进程已经启动。**

1. `agent.turn_start` 根据会话记录复核权限、分配 `turn_id`，向对应 Worker 发送内部请求 `agent._worker_turn_start`。内部方法不属于客户端契约。
2. Worker 的 [HarnessManager](../crates/sheepcote-runtime/src/harness/manager.rs) 管理会话并发、权限审批和后端进程。[ACP 适配层](../crates/sheepcote-runtime/src/harness/acp/) 将后端输出转换为统一事件。客户端通过 `agent.turn_attach` 读取这一轮的输出。
3. 重连时可用 `after_seq` 请求 [TurnEventLog](../crates/sheepcote-runtime/src/harness/event_log.rs) 仍保留的事件。它是 Worker 内存缓冲，不是永久对话记录。后端是否能恢复原生会话取决于其能力。

跨 Agent 的任务投递使用 [Inbox](../crates/sheepcote-runtime/src/services/inbox.rs)，不依赖客户端一直保持 attach。`inbox.poll` 领取消息及租约，`inbox.ack` 确认接收而非任务完成；`Acked` 仍有租期，`Done` 和 `Failed` 才是终态。租约过期可能导致再次投递，消费者应按消息 ID 避免重复产生外部效果。

## 状态与故障边界

| 状态 | 谁保存 | 中断后如何处理 |
| --- | --- | --- |
| 主体、共享存储、收件箱、受管会话、终端归属 | Cloud 的 `state.redb` 与 `blobs/` | [单写入者](../crates/sheepcote-storage/src/actor.rs) 批量提交元数据事务，提交后更新内存索引。备份要包含外部 Blob。 |
| 直接在 Worker 创建的本地会话 | Worker 的 `worker_sessions.redb` | 与 Cloud 分库；注册时上报活动会话摘要，不是两个数据库互为副本。 |
| 机器在线状态与通道映射 | CloudRelay 内存 | 重新注册隧道，客户端重新建立流；旧通道号不能复用。 |
| Cloud 事件订阅 | 有界 [EventBus](../crates/sheepcote-runtime/src/services/events.rs) | 按 `(epoch_id, seq)` 续读。进程重启或游标越界时收到 `resync_required`，重新查询业务状态，再从新游标继续。 |
| 版本选择与更新进度 | `state.json`、`update.json` | Supervisor 启动时检查未完成的事务；无法安全恢复时进入 `recovery_required`，不盲目拉起新实例。 |

Cloud 对支持幂等键的本地写入可将结果与业务变更一起提交。跨机调用不同：例如 `agent.turn_start` 先检查幂等记录，再调用 Worker，收到成功响应后才记录结果。数据库提交和远端执行不在同一事务里，超时不代表未执行。重试前先查会话状态，不要用新请求重复启动一轮。

### 更新时哪些进程会停止？

[受管更新](../crates/sheepcote-runtime/src/supervisor/update.rs) 校验候选版本后，Supervisor 要求运行中的服务排空新任务。若停机前排空超时，恢复服务并推迟更新；进入切换后先停 Worker、再停 Cloud，按配置先启动新 Cloud、再启动新 Worker。候选版本通过观察期后才切换当前版本。Holder 不随这次切换停止。**回退二进制版本不等于回滚业务数据。**

## 代码边界与验证入口

根包负责把传输、运行时和进程入口接在一起。下表只列工作区内的直接普通依赖，省略第三方库与测试依赖。

| Crate | 主要职责 | 依赖的工作区模块 |
| --- | --- | --- |
| [sheepcote-proto](../crates/sheepcote-proto/src/) | RPC 类型、帧编解码、OpenRPC 导出 | 无 |
| [sheepcote-supervisor](../crates/sheepcote-supervisor/src/) | 通用启动器、IPC、进程监管与更新机制 | 无 |
| [sheepcote-core](../crates/sheepcote-core/src/) | 配置、本机端点及跨模块接口 | proto、supervisor |
| [sheepcote-storage](../crates/sheepcote-storage/src/) | Cloud 数据库、Blob 与迁移 | proto |
| [sheepcote-transport](../crates/sheepcote-transport/src/) | SSH、HTTP、WebSocket、本机接入与 herdr 适配 | core、proto |
| [sheepcote-runtime](../crates/sheepcote-runtime/src/) | 业务路由、执行、终端和 Sheepcote 的监管策略 | core、proto、supervisor；启用 cloud 时依赖 storage |

Transport 与 Runtime 不直接依赖彼此。[ports.rs](../crates/sheepcote-core/src/ports.rs) 定义 `RpcDispatcher`、`SessionAcceptor`、`TransportDialer` 等接口，[服务入口](../src/cli/internal.rs) 把具体实现连接起来。新增传输方式时应复用业务路由；新增公开方法时应同步检查协议类型、Schema、权限与实际执行端。

可执行的架构示例：[启动、接管和更新](../tests/supervisor_lifecycle.rs) · [嵌入式 Worker](../tests/embedded_worker_and_boot_guard.rs) · [慢读与断线清理](../tests/backpressure_relay.rs) · [终端恢复](../tests/holder_recovery.rs) · [协议一致性](../tests/parity_suite.rs)。
