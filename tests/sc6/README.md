# SC6 交付：A → Stop → B、受管 MCP 与崩溃恢复

## SC6.5 交付边界

**SC6 本仓交付已完成。** Worker 候选提交为 `3408c61a910d6d0e3904197614bb70caf7ccd9ac`（0.2.4）。[Sheepcote 剩余任务](../../docs/designs/turn_execution_v1_tasks.md)只包括本仓实现、协议契约和独立回归，不要求检出、构建或修改 ewe。

**集成测试统一在 ewe 仓库编写、运行和记录结果。** 客户端生命周期、真实 Pi ACP/MCP 全链路、跨设备切路、长稳验收及依赖升级不作为本仓交付条件，也不阻塞 SC7 开发。下文跨仓探针和历史记录不属于本仓回归步骤，不能据此宣布产品验收通过。

## Sheepcote 独立回归

在 Linux 的 Sheepcote 根目录执行下列命令。需要已缓存的锁定依赖、Node、回环网络、Unix socket、可读的 `/proc` 和能回收孤儿进程的 PID 1。临时目录路径应足够短，避免超出 Unix socket 路径限制。

```sh
./tests/exec_linux.sh
```

[脚本](../exec_linux.sh)先运行 Node 并检查 ACP 夹具语法，任一步失败即退出。用 `--offline --locked` 跑协议、Runtime 单测和指定集成测试，过滤 `real_pi_`，最后跑 `parity_stage2_stub` 和 `exec_linux`。无需外部仓库、真实 Pi、额外挂载或填满磁盘。

- Unix 上的 [Cloud V01–V08 和故障回归](../../crates/sheepcote-runtime/src/services/router/exec_tests.rs)在 `--lib` 中，不在 `cloud_worker_architecture` 测试二进制中。内存 framed 连接承载 Cloud → Worker，真实 Node 夹具记录 Prompt。测试推进已有租约和窗口，覆盖控制器替换、Worker 已提交而响应丢失、模拟本地凭据接管、重连、过期通道关闭和中继配额归零。不是实机断网或跨设备验收。
- `parity_stage2_stub` 使用回环 SSH/WSS 和临时凭据：仅正确固定指纹的反向隧道报告 `authenticated_cloud()`；错误指纹连接失败，未固定指纹的连接和直连都不受信任。
- [exec_linux](../exec_linux.rs) 使用实际 Unix socket、固定指纹的 SSH/WSS 和 Node。洪峰为 64 × 8192 字节，测试用 384 KiB 输出缓存、256 KiB 初始信用和 1 秒停滞阈值。不给信用的读者收到 `slow_consumer`；补充信用的读者读完截断后的连续后缀。客户端断开时保持隧道在线，等待中继对数和预留字节都降至零。
- Worker 子进程是测试二进制中的 `WorkerRuntime`，不是 Supervisor 或正式 CLI。崩溃用例在输入确认后再产生一段输出，确认内存水位推进后 SIGKILL，等原进程组消失后同库重启。按恢复水位重挂应报告截断，按崩溃前的更高水位重挂应返回 `cursor_gap`。短跑另用两次进程生命周期，每次 12 轮重新连接、接管、交替取消和正常完成，逐轮核对 Prompt 数和进程组退出。跳过前两轮预热后，FD 与 RSS 相对首个样本最多允许增加 3 个和 32 MiB。用 `cargo test --offline --locked -p sheepcote --test exec_linux repeated_reconnect -- --nocapture` 查看采样。这是泄漏回归阈值，不是长期内存上限。
- ACP 回归覆盖旧热连接续接、同根互斥与后台任务保护，受管回合的用量合并与历史隔离，以及受限主体不能提升 Session 访问、伪造父链或借旧绑定绕过 Profile 限制。
- Windows 原生验证需 `node.exe` 在 `PATH` 中，另运行 `cargo test --offline --locked -p sheepcote-runtime --lib windows_job_`。验证启动器先退出后子孙进程仍在同一 Job；普通 Job 中 Node ACP 可启动 MCP，单进程 Job 中 MCP 不能完成握手。各场景回收后活动进程数须归零。尚未在原生 Windows 验收，受管执行仍禁用。

## Worker → 本机 Pi ACP（可选独立探针，需在 Pi 之外运行）

在 Linux 的独立终端、Sheepcote 根目录执行，参数是可信的本地 `pi-tachikoma` 包目录。需要 `pi` 和兼容的 Node 在 PATH 中、Python ≥ 3.11、Rust 离线依赖、可用的用户和挂载命名空间、inotify 及 util-linux。无需 ewe 或独立的 `pi-acp`。

```sh
python3 -B tests/sc6/pi_local.py ../pi-tachikoma
```

脚本只编译并运行 `managed_acp` 中显式忽略的 `real_pi_acp_stop_then_continue`。它在临时 HOME 中加载指定插件，用 `pi --mode rpc --acp` 启动真实后端，模型由 `127.0.0.1` 上的流式服务代替，不继承个人模型配置或密钥。旧 `real_pi_acp_process_integration` 只查独立的 `pi-acp`，不能替代此检查。

- A：通过 `agent.exec.output_attach` 看到根会话的 `user_message` 和首段 `HOLD` 后发 Stop。插件可能在 `idle` 后才返回 `session/prompt`，因此不等 `input_ack` 才取消，但终态仍须有 `input_ack`、`cancelled`、`effects=confirmed` 和释放证据。
- B：A 释放后复用绑定，冷启动续接原生会话，收到 `OK`、`completed` 并释放。两次 Start 各重试一次，回环服务必须只收到 A、B 各一次，并观察到 A 的连接被中断。
- 仅当插件会话映射只有一个会话、两个独立进程组均已退出、只读空工作区全程无变更时才报告成功。脚本拒绝在 Pi 会话内运行；找不到后端或测试未执行均不算通过。此项不覆盖真实模型、MCP 或 ewe 端到端验收。

**本机独立验证通过（操作员在外部终端运行，据终端截图记录）。** `sheepcote-runtime` 0.2.4 的 `real_pi_acp_stop_then_continue` 通过（1 通过，0 失败，0 忽略，12.13 秒）。真实 Pi 经 `pi-tachikoma` 连接回环模型，A、B 各请求一次：A 在 Stop 后取消（`cancelled`），B 续接同一会话并完成（`completed`）。两轮均为 `input_ack=true`、`released=true`，工作区无写入，两个进程组均已退出。

## 跨仓探针（历史参考，仅在 ewe 侧使用）

以下是既有探针的使用说明和历史联调记录。由 ewe 侧从其仓库根目录显式调用 `python3 /path/to/sheepcote/tests/sc6/run.py --ewe .`。需要 Linux、Python ≥ 3.11、Node、Rust 和两个锁文件所需的本地 Cargo 缓存。探针要求可用的用户和挂载命名空间、`/proc`、inotify、系统路径 `/usr/bin:/bin` 中的 util-linux（`unshare`、`mount`、`setpriv`）以及能回收孤儿的 PID 1。可指定 `CARGO_TARGET_DIR` 和短的 `TMPDIR`（Unix socket 路径有限）。

- `run.py` 默认读取 `../ewe`，可用 `--ewe` 指向冻结副本。用 `--offline --locked` 构建当前 `sheepcote-runtime`，只在临时 ewe 副本的 `exec_v1::control` 下加入测试模块，不改依赖、锁文件或生产代码。缺少依赖、未运行指定测试、缺少后端证据均失败。
- `cancel`、`complete`、`crash` 各自使用独立的只读 Profile、状态库、HOME、IPC、工作目录、证据目录和域绑定，只有一个执行槽。前两例由 ewe `TurnScheduler` 和 `AgentRuntime` 提交命令，监听 `agent.exec.watch` 并查收据。`crash` 通过 ewe 的本机 framed IPC 和控制租约直接调用 Worker，强杀的只是本例启动的 Worker 子进程。
- `managed_acp` 使用进程内 `WorkerRuntime`、本机帧传输和真实 Node 子进程，覆盖可写工作区和控制权交接。该套件在没有 Node 时可跳过，故先检查 Node。夹具写标记在临时工作区内；它和只读参数均不能代替独立写审计或操作系统隔离证明。

## SC6.2 只读和独立写审计

`run.py` 的两种模式都在私有挂载命名空间中启动 Worker，把空工作区 bind-remount 为只读，设置 `no_new_privs` 并移除能力后原 PID `exec`。没有权限则失败，不用 `chmod` 或命令行标志替代。ACP 和 MCP 夹具尝试创建文件必须得到 `EROFS`。宿主侧 Python 在启动前用创建后立即删除的文件校验 inotify，直至 Worker 和进程组退出都监测工作区，出现写入、改名、元数据变化、监视失效或队列溢出均失败。空目录中新建子树必经顶层变更；已有内容的目录不适用。另做负测确认瞬时创建再删除也能使审计失败。

这是**探针工作区**的只读约束，不改变生产 Worker 的权限，不隔离整个文件系统或网络，也不能认证后端身份或防范恶意启动器。Pi 的独立外部证据要求仍然有效。

## SC6.3 受管动态 MCP

- 本机 framed 控制租约下的 `agent.exec.session_open` 只校验和绑定配置，不启动任何子进程。要求 `managed_execution`；沿用 `mcp_refs` / `allowed_session_mcp_names`，拒绝重名、静态冲突、未允许的 stdio 命令前缀、危险或被剥离的环境变量。只给实际命令和固定参数授权，不要放行整个解释器。
- Start 再校验，按原生会话执行 `new` 或 `resume`。后端不支持所请求的 MCP 时在 Prompt 前失败，不静默省略。测试用同组 Node 子进程执行 `initialize` → `notifications/initialized`，也覆盖卡在握手时的取消。发送带 MCP 的绑定请求之前就标记效果待核对。
- 动态配置只在当前 Worker 内存保留；收据保留请求摘要，绑定仅记录是否需要动态配置。成功关闭或关闭 Worker 时清除，因占用而拒绝关闭则保留。重启后旧绑定 `healthy=false`，解除占用后 Start 仍返回 `binding_conflict`，必须重新显式绑定。未验证真实服务或远端 HTTP/SSE 的回收。

## SC6.4 崩溃后核对

每次启动（包括协议回退）先持久登记未完成的尝试，启动后在首个 ACP 请求前补记 Linux boot ID、PID 命名空间和进程组。重启时撤销未决审批，不重发 Prompt。能证明尚未跨过创建进程边界的 Start 可直接结算；否则 Linux 在恢复占用前主动核对全部登记，无法证明已退出才保留占用。此后当前控制者用**新操作 ID** 对原 `target_start_id` 发 `agent.exec.cancel` 可触发一次核对；同 ID 只重放原收据。用 `get_operation` / `inspect_session` 或 `watch` 核对释放，不把 Cancel 回包当成退出。

对于已进入启动流程的占用，只有登记非空且全部完整、同一次系统启动和 PID 命名空间、每个 `killpg(pgid, 0)` 都返回 `ESRCH` 时，才在同一事务中按原占用条件释放，提交后归还工作区和并发槽。不向旧进程发终止信号。已有终态原样保留，否则记为 `interrupted`；效果未知仍拒绝 `ack`，需人工核对，不自动继续。旧库无证据、半登记、组仍存在或被复用、权限不足、跨系统启动、非 Linux、提交失败均不能据此放行。仅适用于可信启动器把所有本地写进程留在同组的契约，不覆盖自行脱组的后代或外部副作用。

## 故障矩阵

| 故障 | 验证结果 |
|---|---|
| Cancel 先到 | `managed_acp`：Start 前取消得到 `prevented`，迟到 Start 返回 `start_prevented`，不启动 ACP。`cancel`：运行中 Stop 撤销审批，A 的 Turn 为 `Cancelled`。`complete`：同样先 Stop，但 ACP 收到 `session/cancel` 后返回 `end_turn`，Turn 保留 `Completed`。两例的 Run 均为 `Stopped`。 |
| Complete 先到 | Worker 在完成后、释放前收到 Cancel 返回 `already_finished`，原结果不变，游标只因释放推进一次。ewe 对已成功的 B 再 Stop 返回 `AlreadyDone`，两个 Run 均不变。 |
| 写进程未退出 | `managed_acp`：批准并实际写入一次后取消，夹具收到 TERM 仍保持进程组。另一 Session 的读请求返回 `capacity`，写请求返回 `workspace_busy`。进程组消失后新写请求可启动；原执行释放后 `effects` 仍为 `unknown`。 |
| Worker 崩溃 | `crash`：等 `input_ack` 和待审批同时可查后发 SIGKILL。同库、新 IPC 和新控制代次重启，原 Start/Turn 可查、审批清空、执行和效果均 `unknown`、未释放。旧请求、改绑原 ID、新 B 依次返回 `stale_control`、`operation_conflict`、`session_busy`。ACP 已退出而 MCP 仍活着时，定向取消不能释放，新绑定也返回 `capacity`。 |
| 孤儿退出 | 解除 MCP 屏障并等其退出，重放旧 Cancel 仍未释放；新 Cancel 核对后释放 A，`effects=unknown`、拒绝 ack。只有使用新绑定和新操作 ID 显式提交的 B 成功。另测回退启动登记中断、释放事务回滚、已完成结果不变及迟到取消不清除 B。 |
| Stop 与审批竞争 | `managed_acp`：先取消则迟到批准失效；先写入则重试不再写。并发提交时回放只能是 `pending → revoked` 或 `pending → allowed`。决定已落库仍可能在最后一次授权检查被取消，不能把批准次数当写入次数。 |
| 旧控制器迟到 | `managed_acp`：重新获取控制权后，旧 Start、定向 Cancel 和审批均返回 `stale_control`。新控制器不能重答旧审批，且可使用未被旧请求占用或禁止的 B ID。 |
| Start 回包丢失 | `cancel`、`complete` 都在帧层丢弃 A 首次 `accepted`，由 ewe 自行查询找回审批。Stop 后同 ID 提交 B 两次；在 A 已完成但进程仍被屏障挡住时，A 为 `Settling`、B 为 `Queued` 且无 Start。解除屏障后，B 收到 Prompt 时检查 A 进程组已消失。 |

## 历史联调记录（冻结的脏工作树，不是正式验收）

| 项目 | 观测 |
|---|---|
| 平台 | Linux 6.1.0-25-arm64 / aarch64，Rust 1.100.1，Node 26.13.1 |
| Sheepcote | 基线 `9da06a3480761572cbc13c8a0bab44cd4a1147d1`，Worker 0.2.4，二进制 SHA-256 `5b1111f657414584c74cd5fb6ab683565b197e22338683e534bbee2403e2441e` |
| ewe | 基线 `6d447deaa71c1b6844c15f2da1dbd3ebe9e6ae77`，注入测试前的暂存源码 SHA-256 `9d5a520ed72830b44d6662e4aa7c72d8c9165fe274f5e550ad8551e0bab550d9`；客户端仍锁 `e3270b57fef318cef40050261a29b205766d5c94` |
| 本机只读 Profile 实际返回 | `control`, `replay`, `durable_receipts`, `cancel_by_start`, `release_evidence`, `managed_session`, `enforced_read_only`, `scoped_approval`；租约和投递窗口均 30000 ms |
| 未宣称 | `workspace_exclusion`, `parallel_sessions`, `input_ack`, `in_place_model`, `in_place_effort`。个别执行有输入确认不代表 Profile 保证该能力 |
| 只读夹具计数 | 三例 A、B 各 1 次 Prompt。`cancel`、`complete` 同一原生会话，各 1 次 `session/cancel`；`crash` 使用新绑定执行 B，1 个 MCP 孤儿、无 ACP `session/cancel`。三例工作区审计均无变更，全部受测进程组消失。 |

脱敏 `watch` 轨迹（`cancel` 和 `complete` 各观测到 16 个事件，不写死输出和审批的相对时序）：

```text
 1–3   A preparing → invoking → running
 4–6   A permission pending → waiting_permission → input_ack
 7–8   A permission revoked → cancel_requested (user_stop)
 9–10  A turn_finished(cancelled / completed) → execution_released
11–14  B preparing → invoking → running → input_ack
15–16  B turn_finished(completed) → execution_released
```

- Sheepcote：协议 16、Runtime 单测 83、`agent_harness_acp` 17（过滤两个 `real_pi_` 自动探测）、`cloud_worker_architecture` 4、`managed_acp` 14、`turn_execution_v1` 1，共 135 项通过。架构用例不代表跨机验收。
- ewe：未应用补丁的冻结副本 `run.py` 三例通过。Core 126、Bridge 27 和下列旧版生命周期测试为 SC6.1 历史结果，本轮未重跑。

### 旧版 ewe 生命周期（历史）：原样 1/5，隔离修正后 5/5

此前 SC6 快照（暂存源码 SHA-256 `bd3e1255b78307adc0d16bf27b092682936505c3e61dbc7203f24868ab92b3de`）的 `tests/worker_lifecycle.rs` 使用 ewe 锁定的旧嵌入式 Worker，不是 SC6 候选。在独立 HOME、TMPDIR 和不含 Pi 的 PATH 下，用 `--no-default-features --features web` 单线程运行两个 P0、两个 P3 及 `rejects_legacy`，过滤两个涉及 Pi 的用例。四个会话用例原样均超时。

1. **共同阻塞点**：重连用例的 Python mock 收到 `initialize`、`session/new`、`session/set_config_option` 各一次，只回复前两个。ewe 仅投影两个 `phase_changed`，后端 Prompt 为 0。让 mock 对未实现的请求回复 JSON-RPC `-32601`（不回复通知）后，两个 P3 通过，两个 P0 继续到下列故障。
2. **回放缺口**：Worker 发出 `events_truncated`，ewe 的 `crates/ewe-core/src/agent/streams.rs` 只认 `replay_truncated`。兼容实际事件名、标记 `history_incomplete` 并提示部分历史已过期后，重连、审批和尾部输出断言通过。
3. **崩溃恢复**：续接失败后，同一 Session / Turn 的 `agent.turn_get` 返回 `interrupted=true`，但 ewe 的 `src/bootstrap.rs` 将回合标为 `Interrupted`。按此证据标为 `Unknown` 并提示核对结果后，崩溃恢复用例通过，未重发 Prompt。

四个会话用例通过时仍有 8 次动态 MCP 请求被 `allowed_exec_prefixes` 拒绝并回退，后端收到 8 次 Prompt；未放宽权限。这不证明动态 MCP 可用。当时仅在 SC6.1 快照的另一份副本上应用既有外部补丁后复测，5 通过、2 过滤；未重跑未修正版本的旧生命周期测试。**未修改 ewe 工作树或锁文件**；合入与复测仍需 ewe 侧完成，`run.py` 不应用上述修正。

## 跨仓真实 Pi：仅供 ewe 侧获授权的操作员使用

在允许启动 Pi 的隔离机上，固定两仓候选提交，审计启动器、模型授权、硬只读限制和进程树归属后，在 ewe 仓库根目录运行 `python3 /path/to/sheepcote/tests/sc6/run.py --ewe . --pi-profile /path/to/profile.toml`。文件只含一个 Profile 本身（不含 `[worker]` 外层），必须指定 `preset = "pi"`、可执行的绝对 `binary`、`managed_execution = true`、`max_access = "read_only"` 和启动器实际支持的非空 `access_args.read_only`。不要照搬夹具参数。Worker 不继承调用者的凭据或 HOME；凭据由受信启动器从安全渠道取得，不能写入 Profile。

此模式只运行 A → Stop → B，不运行夹具的迟到完成和 SIGKILL 场景。A 收到 `input_ack` 后发 Stop；若 `tachikoma-acp` 延迟回包，也可在 A 运行中看到独立观察端实时写入的 A 输入记录后发 Stop，仍核对 A 的最终 `input_ack`。必须由可信的外部观察端在 `SC6_TRACE_DIR` 提供以下证据（临时目录随测试清除）：

- `trace`：每次后端实际收到 Prompt 追加一行 JSON，字段 `kind="prompt"`、`slot`（A/B）、`sid`（原生会话的稳定匿名标识）、`pid`（Worker 启动的进程组长 PID）、`backend`（`pi-acp` 或 `tachikoma-acp`）、非空 `version`。两轮后端及版本必须一致，不得用 RPC 发送次数推算。
- `audit.json`：监测完整工作区写入后报告 `{"writes":0,"complete":true}`；不能只检查最终目录是否为空。观察端不能由模型写入或替换。正文、附件、凭据及完整命令行均不得进入证据和日志。

脚本不提供或认证外部启动器和审计端。缺失证据不回退到夹具；即使探针成功，仍须人工核对真实后端和审计链。真实 Pi 的取消先到、终态先到、写进程未退出及故障恢复矩阵仍待验证；Windows、真实 MCP、Cloud 和长稳不在本次结果内。
