# Turn Execution v1：Sheepcote 交付状态与剩余任务

SC 编号沿用《Sheepcote 并行改造规格：Turn Execution v1》。以下是相对 `5c19ee0` 的本仓进展，不代表跨仓验收通过。

## 已实现

| 工作包 | 行为与边界 |
| --- | --- |
| SC0：协议 | 补齐结果、错误和只读流的[类型回归](../../crates/sheepcote-proto/tests/turn_execution_v1.rs)及 OpenRPC Schema。`output_attach` 使用 `ExecOutputFrame`，`seq` 为十进制字符串。取消和禁止启动收据可返回 `reason`，兼容没有该字段的旧记录。 |
| SC1 / SC3：执行准入 | 新 Start 复核控制、受管执行、回放及审批模式要求的权限；缺少必需权限时拒绝启动。重放、查询、快照、订阅、取消、审批、关闭和确认都复核 Profile。收据在绑定关闭后保留授权依据；旧 SessionOpen 从结果取 Profile，旧活动 Start 在启动时从匹配绑定回填。其他缺少依据的旧记录不向受限主体开放。即使所有者相同，换用较窄授权也不能沿旧绑定越权启动；Start 不能提升 Session 的访问上限或覆盖 Profile，Open 不接受自报父链。 |
| SC2 / SC5：恢复与停止 | 持久记录启动阶段、取消来源和处理结果。重启时可结算确定未创建进程的 Start。Linux 还会[主动核对所有登记进程组](../../tests/sc6/README.md#sc64-崩溃后核对)，证据齐全才在同一事务中补齐终态与释放事件；未确认则保留 `unknown` 和占用，允许新定向 Cancel 复查。退出不证明外部调用未生效。崩溃后补结算不能证明输出完整，见[续读规则](../agents.md#受管执行的只读订阅本机与-cloud)。 |
| SC3 / SC4：工作区与工具 | 同一进程内的 Manager 共享写入仲裁，旧写者之间也互斥，范围含共享 Git 元数据。旧 ACP 热连接持有占用；仅同一 Session、相同范围和启动键可复用。分叉或替换不能抢占后台工作，退出未证实时保留占用。受管工作区另需显式设置 `exclusive_workspace = true`（默认 `false`）。工具审批绑定调用、参数指纹和版本，参数变化使旧答复失效，放行前持久记录授权依据。 |
| SC1 / SC5 / SC7：Cloud | Cloud 从已认证的 framed 连接取得主体并检查目标和权限。Worker 只接受当前可信上游转发的私有请求，租约绑定隧道与客户端连接。响应丢失、限流和排空拦截均返回 `unknown`，不代为重试。限流保留重试间隔；排空拦截 Start/Open，允许核对与停止。可显式[映射本机管理员](../agents.md#受管执行的只读订阅本机与-cloud)到同一所有者。`watch` 和 `output_attach` 通过只读通道转发，独立读者退出不取消执行。 |
| SC7：独立故障回归 | [Cloud 单测](../../crates/sheepcote-runtime/src/services/router/exec_tests.rs)在 Unix 上用真实 Worker、临时 redb 和 Node 夹具执行 V01–V08，只在测试中推进既有租约与窗口。另测已提交 Start 丢回复、本地接管、反复重连与通道回收。[Cloud 集成测试](../../crates/sheepcote-runtime/tests/cloud_worker_architecture/exec.rs)覆盖多读者、截断等；[回环传输](../../tests/parity_stage2_stub.rs)单独验证 SSH/WSS 指纹与信任。 |
| SC4：用量 | 只合并本轮根会话的用量，Prompt 回复按字段覆盖通知，缺失字段不抹去已知值。resume/load 回放不计入新回合。 |
| SC2：收据回收 | 复用租约扫描，每轮最多检查 64 条记录，只压缩已确认且窗口已失效的可回收收据。不按时间清除未决执行、审批、占用或禁止启动记录。 |

## Linux 独立验证（L01–L13）

[离线回归脚本](../../tests/exec_linux.sh)与[运行前提](../../tests/sc6/README.md#sheepcote-独立回归)仅针对本仓。L01 构建门禁另按 [Linux CI](../../.github/workflows/ci.yml) 检查格式、特性隔离、Schema、双二进制、动态链接白名单和全工作区 Clippy。

| 项目 | 验证内容 |
| --- | --- |
| L02–L04 | Unix IPC 本机身份与接管；独立 Worker 进程被 SIGKILL 后同库恢复；回环 SSH/WSS 上的 Start、Cancel、Watch 和收据核对。 |
| L05–L07 | 仅对临时 redb 启用故障注入，让下一次 FileBackend 写入返回 ENOSPC，覆盖 Start、终态和释放提交。快慢读者、输出洪峰及断连回收；重复 Start 与 Cancel、续租与重载、双连接接管、审批与取消并发。 |
| L08–L09 | 同一 redb 文件中写入缺少新字段的旧格式 JSON 和旧版禁止启动原因，重开后检查未决列表和 Profile 权限。测试已退出与存活组共存、半登记、boot ID 或 PID 命名空间不匹配。不是跨 redb 文件版本升级或真实系统重启。 |
| L10–L11 | 测量留存表、检查窗口失效后的压缩及事件上限；核对 Worker 审批、活动任务和 Cloud 中继计数。 |
| L12–L13 | 脚本强制预检 Node，离线执行。Linux aarch64、Node 26.13.1、Rust 1.100.1 的一次 24 轮短跑中，预热后两个 Worker 进程各 10 个采样均为 13 FD，RSS 从首个样本到末个样本分别增加 240、208 KiB。不是长稳或跨设备验收。 |

### 留存预算与诊断

- 在上述环境用 redb 2.6.4 的 `stored_bytes()` 测量表内键值大小，不含页开销、空闲空间或文件预分配。一个域、一个未确认的 Open，32 轮 Renew、Start、完成、释放、Ack：65 条收据 43,618 B；窗口过期并扫描两轮后剩 578 B，另有 64 条退役 ID 13,024 B、33 条握手 5,478 B、160 条事件 62,656 B。单独填满 4,096 条控制事件的样本为 1,560,629 B。用 `cargo test --offline --locked -p sheepcote-runtime --lib -- retained_storage watch_history_is --nocapture` 复测。
- 每个所有者和域只保留最后 4,096 条控制事件，**不是字节上限**。握手与退役 ID 按次数持续增长；未确认收据、未决占用和禁止启动标记不能按 TTL 丢弃。按实际握手、操作频率和未决积压估算增长，监控状态卷剩余空间，预留事务和恢复空间；不足时停止新准入、扩容并核对原收据，不删除库或换 ID 重试未知写入。
- Worker 的 `system.status` 和 `system.drain` 统计运行中的托管回合和等待答复的审批。停止运行不代表释放；扫描时的 debug 字段 `exec_active_leases`、`exec_unreleased` 为快照；告警字段 `exec_unknown`、`exec_recovered_unknown`、`exec_recovery_failures`、`exec_sweep_failures` 是单次事件计数，不是持久累计值。Cloud 的 `sheepcote_active_relay_pairs`、`sheepcote_relay_buffer_reserved_bytes` 和 `sheepcote_credit_stalled_channels` 是即时指标。不要把 Prompt、凭据或操作 ID 加进指标标签。

## 剩余任务与运行限制

- **SC4 / Windows**：`MANAGED_TREE_SUPPORTED` 仍仅对 Unix 开启。[Windows ACP 启动](../../crates/sheepcote-runtime/src/harness/acp/codec/windows.rs)先挂起，加入 kill-on-close Job 后才恢复；找不到唯一初始线程或无法分配 Job 时启动失败，旧 ACP 也不降级为无约束运行。回收须等启动器退出且 Job 活动进程数归零，查询失败或超时均不算证明。已加入[原生测试](../../tests/sc6/README.md#sheepcote-独立回归)，覆盖子孙进程和普通、单进程 Job 下的 Node ACP/MCP。仍待 Windows 实机验证；跨目标类型检查不替代验收。
- **部署前提**：[可信启动器](../../sheepcote.example.toml)必须强制只读沙箱或写入范围，约束工具、MCP 和共享 Git 元数据。进程内仲裁不是系统级写锁；不能排除其他写端时不要启用 `exclusive_workspace`。已使用的握手指纹和压缩后的操作 ID 保留以防重用，存储量仍会增长。

## 交付与测试边界

- **Sheepcote**：按[独立回归命令](../../tests/sc6/README.md#sheepcote-独立回归)运行协议、Worker、Cloud 和 ACP 测试。[收据单测](../../crates/sheepcote-runtime/src/local_sessions/exec/receipts/tests.rs)使用[本仓向量 V01–V08](../../crates/sheepcote-proto/tests/fixtures/turn_execution_v1_cases.json)、真实事务和模拟执行器；[受管 ACP 夹具](../../crates/sheepcote-runtime/tests/managed_acp.rs)覆盖启动、resume/load、审批与取消。SC6 本仓交付已完成，`tests/sc6/run.py`、`sc6.rs` 仅供历史联调参考，`pi_local.py` 是可选探针。
- **ewe**：集成测试统一在 ewe 仓库编写、运行、维护和记录结果，包括客户端调度与恢复、真实 Pi ACP/MCP 全链路、Cloud 断网切回本机、跨设备和长稳验收。客户端依赖升级、锁文件、版本配对和上线决策不属于本仓任务，也不阻塞本仓回归或交付。
