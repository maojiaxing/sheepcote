# Turn Execution v1：Sheepcote 交付状态与剩余任务

SC 编号沿用《Sheepcote 并行改造规格：Turn Execution v1》。以下是相对 `5c19ee0` 的本仓进展，不代表跨仓验收通过。

## 已实现

| 工作包 | 行为与边界 |
| --- | --- |
| SC0：协议 | 补齐结果、错误和只读流的[类型回归](../../crates/sheepcote-proto/tests/turn_execution_v1.rs)及 OpenRPC Schema。`output_attach` 使用 `ExecOutputFrame`，`seq` 为十进制字符串。取消和禁止启动收据可返回 `reason`，兼容没有该字段的旧记录。 |
| SC1 / SC3：执行准入 | 新 Start 复核控制、受管执行、回放及审批模式要求的权限；缺少必需权限时拒绝启动。历史收据仍按原操作核对，不重发 Prompt。 |
| SC2 / SC5：恢复与停止 | 持久记录启动阶段、取消来源和处理结果。重启可结算有证据表明尚未创建进程的 Start；无法确认退出时保留 `unknown` 和占用。终态与释放分别提交，失败不提前解锁。 |
| SC3 / SC4：工作区与工具 | 同一进程内的 Manager 共享写入仲裁，旧启动路径也考虑共享 Git 元数据。受管工作区另需显式设置 `exclusive_workspace = true`（默认 `false`）。工具审批绑定调用、参数指纹和版本，参数变化使旧答复失效，放行前持久记录授权依据。 |
| SC1 / SC5 / SC7：Cloud | Cloud 从已认证的 framed 连接取得主体并检查目标和权限。Worker 只接受当前可信上游转发的私有请求，租约绑定隧道与客户端连接。Start 响应丢失返回 `unknown`，不代为重试。`watch` 和 `output_attach` 通过只读通道转发，独立读者退出不取消执行。 |
| SC2：收据回收 | 复用租约扫描，每轮最多检查 64 条记录，只压缩已确认且窗口已失效的可回收收据。不按时间清除未决执行、审批、占用或禁止启动记录。 |

## 剩余任务与运行限制

- **SC4 / Windows**：受管进程树能力仍禁用。需要从启动时覆盖 launcher、Node、ACP 和 MCP 后代，并在 Windows 原生环境验证整棵树退出后才释放占用。现有启动后绑定 Job 的方式不足以证明这一点。
- **SC7 / 故障覆盖**：[Cloud 回归](../../crates/sheepcote-runtime/tests/cloud_worker_architecture/exec.rs)使用内存 framed 连接、模拟丢包和 Node 夹具，覆盖授权、迟到请求、响应丢失、输出截断、多读者和通道回收。尚未在 Cloud 路径逐一运行 V01–V08，也没有独立的 Cloud 可控时钟；租约到期由收据单测覆盖。
- **部署前提**：[可信启动器](../../sheepcote.example.toml)必须强制只读沙箱或写入范围，约束工具、MCP 和共享 Git 元数据。进程内仲裁不是系统级写锁；不能排除其他写端时不要启用 `exclusive_workspace`。已使用的握手指纹和压缩后的操作 ID 保留以防重用，存储量仍会增长。

## 交付与测试边界

- **Sheepcote**：按[独立回归命令](../../tests/sc6/README.md#sheepcote-独立回归)运行协议、Worker、Cloud 和 ACP 测试。[收据单测](../../crates/sheepcote-runtime/src/local_sessions/exec/receipts/tests.rs)使用[本仓向量 V01–V08](../../crates/sheepcote-proto/tests/fixtures/turn_execution_v1_cases.json)、真实事务和模拟执行器；[受管 ACP 夹具](../../crates/sheepcote-runtime/tests/managed_acp.rs)覆盖启动、resume/load、审批与取消。SC6 本仓交付已完成，`tests/sc6/run.py`、`sc6.rs` 仅供历史联调参考，`pi_local.py` 是可选探针。
- **ewe**：集成测试统一在 ewe 仓库编写、运行、维护和记录结果，包括客户端调度与恢复、真实 Pi ACP/MCP 全链路、Cloud 断网切回本机、跨设备和长稳验收。客户端依赖升级、锁文件、版本配对和上线决策不属于本仓任务，也不阻塞本仓回归或交付。
