# 状态、备份与恢复

[文档索引](README.md) · [配置](settings.md) · [平台路径实现](../crates/sheepcote-runtime/src/supervisor/mod.rs)

## 数据写在哪里？

下表是 Linux 默认值。用户级安装优先使用对应的 XDG 环境变量，系统级安装使用固定路径。

| 用途 | 当前用户 | 系统级 |
| --- | --- | --- |
| Runtime 版本与数据根目录 | `~/.local/share/sheepcote/` | `/var/lib/sheepcote/` |
| Supervisor 状态 | `~/.local/state/sheepcote/supervisor/` | `/var/lib/sheepcote/supervisor/` |
| 日志目录 | `~/.local/state/sheepcote/logs/` | `/var/log/sheepcote/` |
| 本机控制套接字 | `$XDG_RUNTIME_DIR/sheepcote/` | `/run/sheepcote/` |

用户级没有可用的 `XDG_RUNTIME_DIR` 时，控制套接字放在 Supervisor 状态目录的 `run/` 下。

**仓库里的 `state/` 不一定是正在使用的数据目录。** [CLI 配置加载器](../src/cli/config.rs)会将示例中的 `./state/sheepcote/cloud` 和 `./state/sheepcote/worker` 映射到数据根目录下的 `cloud/` 和 `worker/`。默认主机密钥跟随 Cloud 数据目录。其他自定义相对状态路径按启动时的工作目录解析，而不是按 TOML 文件所在目录解析。正式部署建议写绝对路径。

## 重启后还剩什么？

| 对象 | 保存位置或生命周期 |
| --- | --- |
| 身份、消息、共享存储及关联文件 | Cloud 的 `state.redb` 和 `blobs/`。只复制数据库可能丢失外部文件内容。 |
| SSH 服务身份 | `cloud.ssh_host_key` 指向的私钥。丢失后重新生成会改变指纹，已固定指纹的客户端需要重新核验。 |
| Worker 注册与会话 | 注册产生 `node_identity.key`、`node_token.json`；本地会话记录在 `worker_sessions.redb`。会话记录不等于运行中的子进程。 |
| 交互终端 | Holder 持有 PTY，Worker 重启后可尝试重新接管。主机重启或 Holder 退出后，不能靠数据库恢复原 Shell 进程。 |
| Agent 输出 | Worker 的事件缓冲有大小和时间上限。需要完整记录时由客户端保存，不能将重新订阅当作永久历史。 |
| 当前 Runtime 版本 | 数据根目录的 `state.json` 指向 `versions/` 下的版本，与 Cloud 的 `state.redb` 用途不同。 |

## 备份、迁移或清理前

1. 用 `sheepcote supervisor status` 确认实例、配置路径及 Holder 状态。先结束需要关闭的终端，再停止服务。若由 systemd 托管，从相应的服务管理器停机，确认没有进程仍在写入目标目录。
2. 同时备份配置、Cloud 和 Worker 数据目录，以及另行指定的主机密钥。保留权限，限制备份访问；不要将节点令牌、私钥或数据库提交到 Git。
3. 要检查已停用的 Cloud 数据库或其副本，使用 `sheepcote debug db-dump --db-path /path/to/state.redb`。诊断输出不能替代备份。恢复时不要让两个实例同时打开同一份数据。
4. 启动后检查 `sheepcote rpc system.status`、`sheepcote rpc machine.list` 和实际业务数据。验证无误后再删除旧副本。

[Supervisor 更新与回滚](supervisor.md#runtime-更新与回滚)：`sheepcote update status` 查询更新事务，`sheepcote update rollback` 回退 Runtime 版本。**版本回滚不会把数据库或文件还原到更新前。**
