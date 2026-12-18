# Supervisor：管理本机服务

[文档索引](README.md) · [首次安装与试运行](running.md) · [进程架构](architecture.md) · [Rust 库接入](../crates/sheepcote-supervisor/README.md)

每台主机管理自己的 Supervisor。**重启远端 Worker，要在那台 Worker 主机上执行命令。** Cloud 可以转发业务请求，但不会把本机的管理命令转发给其他主机。

下面使用安装后的 `sheepcote`。从源码试运行时，沿用[试运行终端](running.md)中的环境变量，改用 `./target/debug/sheepcote-runtime`。不要在试运行终端中操作正式实例。

## 先看状态，再决定重启谁

```sh
sheepcote supervisor status
sheepcote cloud status
sheepcote worker status
sheepcote update status
```

这些查询不会拉起服务。第一条返回整机状态；`cloud status` 和 `worker status` 只看一个服务。若连不上 Supervisor，先确认执行账户、安装模式和运行目录，再检查服务是否启动。`--config` 不负责选择管理套接字。

| 想知道什么 | 检查 `supervisor status` 的字段 |
| --- | --- |
| 管的是哪一个实例？ | `install_mode`、`config_path`、`pid`、`generation`。同一 PID 也可能因进程重新执行而换代。 |
| Worker 是故意停的，还是启动失败？ | `services.worker.enabled` 是 Supervisor 已读取的配置；`desired_running` 是当前意图；`state`、`ready`、`last_error` 是实际结果。Cloud 同理。 |
| 为什么版本不一致？ | 顶层 `running_version` 是监管进程自身版本，`current_version` 是已提交的 Runtime 版本。各服务和 Holder 另有自己的 `running_version`。 |
| 终端是否还有进程托管？ | `holder.state`、`holder.pid` 和 `services.worker.holder_status`。没有启动过终端时 Holder 为 `stopped` 是正常的。 |
| 现在是否适合人工重启？ | 先看 `update.active`、`update.phase`、`update.recovery_required`。更新进行中不要并行干预服务。 |

例如，`enabled=true`、`desired_running=false`、`state=stopped` 表示本轮不打算运行该服务，并不是崩溃循环。反过来，`desired_running=true`、`state=backoff` 表示 Supervisor 正在等待重试。

**进程存活不等于业务可用。** 单机模式再检查 `sheepcote rpc system.status` 的 `result.local_route_ready`。分布式部署在 Cloud 主机查 `sheepcote rpc machine.list`，查看目标节点的 `online`。不要因为远端节点离线就先重启 Cloud。

## 选择影响范围最小的操作

| 目的 | 命令 | 行为 |
| --- | --- | --- |
| 启动或复用监管进程 | `sheepcote supervisor start` | 已运行时直接返回现有状态，不会切换配置文件。未运行时后台启动，并按配置启动服务。 |
| 本次启动或停止 Worker | `sheepcote worker start` / `sheepcote worker stop` | 不改 TOML。`start` 在需要时也会拉起 Supervisor，因此其他已启用服务可能一起启动。 |
| 应用 Worker 的重启类变更 | `sheepcote worker restart` | 只重启 Worker 并重置其退避和熔断状态。现有流需要重连。 |
| 永久启用或停用 Worker | `sheepcote worker enable` / `sheepcote worker disable` | 用户级修改 TOML，加 `--now` 再立即执行启停。若第二步失败，配置仍已写入。系统级由管理员修改配置。 |
| 更换监管进程 | `sheepcote supervisor restart` | 保留业务进程和 Holder。Unix 下尝试原地执行当前版本并重新接管；其他平台或执行失败时需确认宿主是否重新拉起。 |
| 停止本机服务 | `sheepcote supervisor stop` | 先停 Worker，再停 Cloud，最后退出 Supervisor。不会主动杀掉 Holder 持有的 PTY。 |

`cloud` 与 `worker` 的管理子命令相同。只需重载部分字段时，优先按[配置生效规则](settings.md)操作。`supervisor restart` 不会把新配置自动应用到仍在运行的业务进程。

### 与 systemd 配合

`supervisor enable` / `disable` 管的是 **操作系统自启动**，与 `worker enable` / `cloud enable` 不同。Linux 用户安装且标准配置文件已就绪时：

```sh
sheepcote supervisor enable
systemctl --user start sheepcote.service
systemctl --user status sheepcote.service
```

先确认 `enable` 返回 `systemctl_ok: true`。如已有手动启动的实例，先安排停机再交给 systemd，不要让两个启动入口竞争同一把锁。系统级由管理员安装[系统单元](../deploy/systemd/sheepcote.service)，使用系统级 `systemctl`。非 Linux 平台的 CLI 只提示如何接入系统服务管理器。

若想保留业务进程，**不要用 `systemctl restart` 代替 `sheepcote supervisor restart`**：前者先发送停止信号，Supervisor 会按停机处理。需要把机器完全停干净时，应先安排结束活动终端，再停止服务并确认 Holder 已退出。

## 服务失败后会发生什么

[健康检查策略](../crates/sheepcote-supervisor/src/process/health.rs) 对 Cloud 和 Worker 独立计数。启动就绪期限为 30 秒；后台启动命令等待管理端点的时间只有 10 秒。遇到启动超时，先重新查状态和日志，不要立即启动第二份实例。

| 现象 | Supervisor 的处理 | 建议操作 |
| --- | --- | --- |
| `running` 但探测失败 | 正常每 60 秒探测，单次超时 5 秒；失败后每 10 秒复查，连续 3 次失败才按无响应处理。 | 看 `consecutive_probe_failures`、`last_probe_at_ms` 和日志。 |
| `backoff` | 可重试失败按 1、2、4、8、16、30 秒退避，之后上限 30 秒。 | 看 `next_retry_at_ms` 和 `last_error`，优先修复根因。 |
| `circuit_open` | 5 分钟内累计 10 次失败后暂停重启，15 分钟后尝试一次。 | 看 `restart_failures_in_window` 和 `circuit_open_until_ms`。修复后可手动重启对应服务。 |
| `failed` | 例如配置错误导致退出码 78，不再反复重试。 | 修复实际生效的配置，再执行对应的 `restart`。 |
| `ownership_conflict` | 服务锁、运行记录或进程身份不允许安全接管。 | 核对启动账户、安装模式和已有进程。不要直接删锁、删套接字或按旧 PID 杀进程。 |

[日志目录](durability.md)下的 `cloud.log`、`worker.log`、`holder.log` 对应受管子进程。排查 Supervisor 本身时，systemd 用户实例看 `journalctl --user -u sheepcote.service`；手动调试且没有运行实例时用 `sheepcote supervisor start --foreground`。

### Holder 为什么没有自动重启？

Holder 是按需进程。Worker 需要创建终端且找不到可用 Holder 时，才通过 `holder.ensure` 请求 Supervisor 启动它。Supervisor 校验请求来自当前受管 Worker，并合并并发请求。Holder 没有活动 PTY 时默认空闲 5 分钟后退出，不按 Cloud / Worker 的策略反复重启。

Worker 重启后会接回存活的 Holder。**保留的是原 PTY，不是所有客户端连接、完整输出历史或 Agent 子进程。** 若 Holder 已退出，重新启动它无法恢复原 Shell。见[终端请求时序](architecture.md#追踪一次终端请求)。

## Runtime 更新与回滚

先[备份数据](durability.md)，检查 `sheepcote supervisor status` 的 `current_version`、`previous_version` 和 `update`。下列命令要求 Supervisor 已运行。

| 命令 | 当前实现 |
| --- | --- |
| `sheepcote update status` | 查询更新进度、版本、错误与恢复标志。 |
| `sheepcote update --check` | 记录检查时间，返回本机已记录的可用版本；不访问远端发布源。`checked` 不代表已经联网确认是最新版。 |
| `sheepcote update --version <版本>` | 从数据根目录的 `staging/<版本>/` 读取已准备的 Runtime、`manifest.json` 和 `manifest.sig`，不会自动下载。 |
| `sheepcote update --file <包.tar.gz>` | 从离线包准备候选版本。清单与签名不在包内时，另传 `--manifest <文件> --signature <文件>`。 |
| `sheepcote update rollback` | 以已提交的 `previous_version` 为目标重新执行切换流程；没有上一版本时拒绝。不会恢复数据库。 |

**首次安装包不能直接当作已验证的更新包。** [离线包处理器](../src/cli/updater.rs) 会拒绝非预期可执行文件，例如带执行位的 `install.sh`。[内置验签公钥](../crates/sheepcote-runtime/src/supervisor/update.rs) 目前标为占位值；正式使用前需核对发布签名与受信公钥，不能仅凭包名判断可安装。不要跳过验签或手改 `state.json` 强行切换。

### 怎样确认切换成功

收到 `accepted: true` 和 `operation_id` 只表示已受理。用 `sheepcote update status` 跟踪，关闭 CLI 不会取消事务。

1. `preparing → draining`：校验候选版本后，排空实际运行中的服务。停机前若排空超时，更新推迟；检查 `last_error` 中的活动任务、待审批项或传输。
2. `stopping → starting`：先停 Worker 后停 Cloud，再按重新读取的 `enabled` 先启 Cloud 后启 Worker。未启用的服务可能列在 `unverified_services`，本轮没有验证其启动。
3. `observing → committing`：候选版本默认需连续健康 60 秒，再原子切换 `state.json`。完成后事务记录可能已清除；确认 `active=false`、没有恢复要求或错误，再看 `supervisor status` 中的 `current_version` 和运行服务版本是否符合预期。
4. 若候选失败，允许安全回退时进入 `rolling_back`。若 `recovery_required=true`，暂停重复尝试，按下节保留现场。

### 中断后如何排查

[Supervisor](../crates/sheepcote-runtime/src/supervisor/daemon.rs) 启动时先核对存活进程和更新记录，再决定能否安全启动。出现恢复要求时，保留以下信息交给维护者：

- `supervisor status` 和 `update status` 中的版本、阶段、操作 ID、`last_error`，以及相关服务日志。
- [数据根目录](durability.md)的 `state.json` 和 `versions/` 版本清单；Supervisor 状态目录中的 `update.json`（若存在）和 `supervisor_state.json`。
- 最近一次一致备份及数据库版本。不要删除事务日志来解除保护，也不要把私钥、节点令牌或未脱敏的完整数据目录附在问题报告里。
