# SC6 本机联调：A → Stop → B

**已验证真实 Worker + ewe E1/E2 + 可控 ACP。未通过真实 Pi ACP 验收。** 这不是更新 ewe 正式依赖、启用受管执行或宣布 P0/P1 完成的依据。

## 可重复的只读回归

在 Sheepcote 根目录执行 `python3 tests/sc6/run.py`。默认读取 `../ewe`，可用 `--ewe` 指向冻结的源码副本。需要 Linux、Python ≥ 3.11、Node、Rust 和两个锁文件所需的本地 Cargo 缓存。可指定 `CARGO_TARGET_DIR` 和短的 `TMPDIR`（Unix socket 路径有限）。缺少依赖、未运行指定测试、缺少后端证据均失败，不自动跳过。

- 脚本用 `--offline --locked` 构建当前 `sheepcote-runtime`。只在临时 ewe 副本的 `exec_v1::control` 下加入测试模块，以访问绑定到原连接的控制权。不改两仓的依赖或锁文件，不给生产代码增加测试入口。
- 独立 Worker 使用全新状态库、HOME、IPC、工作目录和域绑定，只有一个执行槽。ewe 通过本机 framed IPC 获取控制权，实际 `TurnScheduler` 和 `AgentRuntime` 提交命令。测试监听 `agent.exec.watch`，不把事件当作释放收据。
- 丢弃 A 首次 `accepted` 响应，等 ewe 自行查询找回待审批项。定向 Stop 后用相同命令 ID 两次提交 B。夹具收到 TERM 后保留进程，直到核对 Worker 仍由 A 占用、待审批为空、ewe 的 A 为 `Settling` 且 B 为 `Queued`、没有 Start。解除屏障后，B 在接收 Prompt 时检查 A 的进程组已消失。
- 断言同一 Worker 绑定和原生会话、不同 Start/Turn、连续且同域的游标、A/B 终态和释放、最终无活跃执行和审批。独立核对后端 Prompt 次数、夹具写标记、空工作目录和两个进程组。夹具的只读参数是测试输入，不是操作系统隔离证明。

## 本次记录（冻结的脏工作树，不是发布提交）

| 项目 | 观测 |
|---|---|
| 平台 | Linux 6.1.0-25-arm64 / aarch64，Rust 1.100.1，Node 26.13.1 |
| Sheepcote | 基线 `0ce1a29fb836a54b07ff039c107148735cebcbdd`，Worker 0.2.4，二进制 SHA-256 `934dfbde1376cf291cd4d63afa1e803d9241c4c38f2db8c3a4ffaac9d1247b7c` |
| ewe | 基线 `6d447deaa71c1b6844c15f2da1dbd3ebe9e6ae77`，注入测试前的暂存源码 SHA-256 `bd3e1255b78307adc0d16bf27b092682936505c3e61dbc7203f24868ab92b3de`；客户端仍锁 `e3270b57fef318cef40050261a29b205766d5c94` |
| 本机只读 Profile 实际返回 | `control`, `replay`, `durable_receipts`, `cancel_by_start`, `release_evidence`, `managed_session`, `enforced_read_only`, `scoped_approval`；租约和投递窗口均 30000 ms |
| 未宣称 | `workspace_exclusion`, `parallel_sessions`, `input_ack`, `in_place_model`, `in_place_effort`。个别执行有输入确认不代表 Profile 保证该能力 |
| 后端计数 | A、B 各 1 次 Prompt，工作区写入 0 次，两个进程组均已退出。另一个 `managed_acp` 的可写审批用例独立断言写入 1 次，不计入本次只读执行 |

脱敏 `watch` 轨迹（一次观测，不把输出和审批的相对时序写死）：

```text
 1–3   A preparing → invoking → running
 4–6   A permission pending → waiting_permission → input_ack
 7–8   A permission revoked → cancel_requested (user_stop)
 9–10  A turn_finished(cancelled) → execution_released
11–14  B preparing → invoking → running → input_ack
15–16  B turn_finished(completed) → execution_released
```

- Sheepcote：协议 16、Runtime 单测 82、`agent_harness_acp` 17（过滤两个 `real_pi_` 自动探测）、`cloud_worker_architecture` 4、`managed_acp` 8、`turn_execution_v1` 1 通过。架构用例不代表跨机验收。
- ewe：冻结副本的 Core 120、Bridge 25 通过。旧版生命周期结果单列如下。

### 旧版 ewe 生命周期：原样 1/5，隔离修正后 5/5

冻结副本的 `tests/worker_lifecycle.rs` 使用 ewe 锁定的旧嵌入式 Worker，不是 SC6 候选。在独立 HOME、TMPDIR 和不含 Pi 的 PATH 下，用 `--no-default-features --features web` 单线程运行两个 P0、两个 P3 及 `rejects_legacy`，过滤两个涉及 Pi 的用例。四个会话用例原样均超时。

1. **共同阻塞点**：重连用例的 Python mock 收到 `initialize`、`session/new`、`session/set_config_option` 各一次，只回复前两个。ewe 仅投影两个 `phase_changed`，后端 Prompt 为 0。让 mock 对未实现的请求回复 JSON-RPC `-32601`（不回复通知）后，两个 P3 通过，两个 P0 继续到下列故障。
2. **回放缺口**：Worker 发出 `events_truncated`，ewe 的 `crates/ewe-core/src/agent/streams.rs` 只认 `replay_truncated`。兼容实际事件名、标记 `history_incomplete` 并提示部分历史已过期后，重连、审批和尾部输出断言通过。
3. **崩溃恢复**：续接失败后，同一 Session / Turn 的 `agent.turn_get` 返回 `interrupted=true`，但 ewe 的 `src/bootstrap.rs` 将回合标为 `Interrupted`。按此证据标为 `Unknown` 并提示核对结果后，崩溃恢复用例通过，未重发 Prompt。

四个会话用例通过时仍有 8 次动态 MCP 请求被 `allowed_exec_prefixes` 拒绝并回退，后端收到 8 次 Prompt；未放宽权限。这不证明动态 MCP 可用。移除诊断计数后，在全新副本上复测 5 通过、2 过滤。**未修改 ewe 工作树或锁文件**；合入与复测仍需 ewe 侧完成，`run.py` 不应用上述修正。

## 真实 Pi：仅由外部操作员显式运行

在允许启动 Pi 的隔离机上，固定两仓候选提交，审计启动器、模型授权、硬只读限制和进程树归属后，运行 `python3 tests/sc6/run.py --pi-profile /path/to/profile.toml`。文件只含一个 Profile 本身（不含 `[worker]` 外层），必须指定 `preset = "pi"`、可执行的绝对 `binary`、`managed_execution = true`、`max_access = "read_only"` 和启动器实际支持的非空 `access_args.read_only`。不要照搬夹具参数。Worker 不继承调用者的凭据或 HOME；凭据由受信启动器从安全渠道取得，不能写入 Profile。

此模式在 A 收到 `input_ack` 后发 Stop，不依赖夹具屏障。必须由可信的外部观察端在 `SC6_TRACE_DIR` 提供以下证据（临时目录随测试清除）：

- `trace`：每次后端实际收到 Prompt 追加一行 JSON，字段 `kind="prompt"`、`slot`（A/B）、`sid`（原生会话的稳定匿名标识）、`pid`（Worker 启动的进程组长 PID）、`backend="pi-acp"`、`version`。不得用 RPC 发送次数推算。
- `audit.json`：监测完整工作区写入后报告 `{"writes":0,"complete":true}`；不能只检查最终目录是否为空。观察端不能由模型写入或替换。正文、附件、凭据及完整命令行均不得进入证据和日志。

脚本不提供或认证外部启动器和审计端。缺失证据不回退到夹具；即使探针成功，仍须人工核对真实后端和审计链。真实 Pi 的取消先到、终态先到、写进程未退出及故障恢复矩阵仍待验证；Windows、真实 MCP、Cloud 和长稳不在本次结果内。
