# 单机试运行、安装与服务管理

[文档索引](README.md) · [配置](settings.md) · [数据位置](durability.md)

## 单机试运行（Linux）

先按[首页](../README.md)构建两个二进制。在仓库根目录打开一个新的 Bash 终端，以下命令都在这个终端运行。用临时 XDG 目录隔离本次试运行的配置、数据和控制套接字；只换 `--config` 并不能隔离两个 Supervisor。

```bash
lab=$(mktemp -d)
export XDG_CONFIG_HOME="$lab/config" XDG_DATA_HOME="$lab/data"
export XDG_STATE_HOME="$lab/state" XDG_CACHE_HOME="$lab/cache" XDG_RUNTIME_DIR="$lab"
export SHEEPCOTE_CONFIG="$lab/sheepcote.toml"
sc=./target/debug/sheepcote-runtime

cat > "$SHEEPCOTE_CONFIG" <<'TOML'
[cloud]
enabled = true
ssh_listen = "127.0.0.1:0"
http_listen = "127.0.0.1:0"

[worker]
enabled = true

[update]
mode = "manual"
TOML

"$sc" supervisor start
"$sc" supervisor status
```

这里的 `:0` 让系统分配空闲端口。下面的命令走本机套接字，无需知道端口，也没有开放工作目录或命令执行权限。

```bash
"$sc" rpc system.ping
"$sc" rpc system.status
"$sc" rpc machine.list
```

- `system.ping` 返回 `result.ts_ms`，证明 Cloud 可以处理 RPC。
- `system.status` 返回 `result.local_route_ready = true`，证明本机 Worker 已注册。首次启动可能需要几秒，若为 `false`，稍后再查。
- `machine.list` 的 `result.items` 应包含 `machine_id` 为 `local` 且 `online` 为 `true` 的节点。若始终没有，检查 `"$sc" worker status` 和 `"$sc" cloud status`，不要只看进程是否存在。

试用结束后执行：

```bash
"$sc" supervisor stop
echo "本次试运行目录：$lab"
```

`phase: stopping` 表示已接受停止请求。确认已退出再清理临时目录，随后关闭这个终端，避免临时环境变量影响正式安装。

## 安装到当前用户（Linux）

在正常的终端中，从仓库根目录执行。`--version` 取自编译出的 Runtime，安装器按版本写入目录，并将它设为当前版本。重复安装相同版本会替换该版本的文件。

```bash
cargo build --release --locked -p sheepcote --bins
version=$(./target/release/sheepcote-runtime --version | awk '{print $NF}')
./deploy/install.sh --mode user --version "$version" \
  --launcher ./target/release/sheepcote \
  --runtime ./target/release/sheepcote-runtime
export PATH="$HOME/.local/bin:$PATH"
sheepcote --version
```

使用 Unix 发布包时，安装脚本和两个二进制在解压目录的同一层，改用 `./install.sh`、`./sheepcote` 和 `./sheepcote-runtime`。

安装器不会启动服务。不提供配置时默认只启用 Worker。要在新安装上运行单机模式，先执行 `sheepcote cloud enable` 写入用户配置，再执行 `sheepcote supervisor start`。如需基于[示例](../sheepcote.example.toml)配置，请先审查其中的 Shell 权限；安装器的 `--config` 只在目标文件不存在时复制模板。

## 管理已有服务

需要判断服务为什么反复重启、如何让 systemd 接管，或怎样更新与回滚版本，见 [Supervisor 运维指南](supervisor.md)。

| 目的 | 命令 | 影响 |
| --- | --- | --- |
| 查看全局状态 | `sheepcote supervisor status` | 只查询，不启动服务 |
| 排查启动问题 | `sheepcote supervisor start --foreground` | 在前台启动，适合尚未运行的实例 |
| 本次临时停止或重启 Worker | `sheepcote worker stop` / `sheepcote worker restart` | 不改 TOML |
| 以后都启用 Cloud 并立即启动 | `sheepcote cloud enable --now` | 用户级先写 TOML，再请求启动；省略 `--now` 只写配置 |
| 只重启监管进程 | `sheepcote supervisor restart` | 不等于重启 Cloud 和 Worker |
| 停止受管服务 | `sheepcote supervisor stop` | 仍有活动 PTY 的 Holder 可以继续运行 |

`cloud` 和 `worker` 支持相同的管理子命令。`supervisor enable` 则是注册系统自启动：在 Linux 用户模式下生成 systemd 用户单元，检查返回值 `systemctl_ok`；它不会替你启动本次服务。系统级部署需由管理员维护配置和 [systemd 单元](../deploy/systemd/)，不要与用户级服务同时启用。
