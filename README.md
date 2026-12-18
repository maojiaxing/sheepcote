# Sheepcote

Sheepcote 是用 Rust 编写的多 Agent 运行时。客户端通过一套 OpenRPC 接口，在本机或远端 Worker 上启动 Agent 会话、操作终端、读写文件，也可以通过收件箱和共享存储在 Agent 之间传递任务与结果。

- **只想在一台机器上试用**：同时启动 Cloud 和 Worker。Cloud 接收请求，Worker 在本机执行，无需先注册远端节点。
- **需要多台机器**：由 Cloud 统一管理身份、消息和路由，各 Worker 保留自己的工作目录和命令限制。

## 从源码开始

需要 Rust 1.96 或更高版本和 Zig 0.15.2（用于编译 libghostty-vt）。在仓库根目录执行：

```sh
cargo build --locked -p sheepcote --bins
./target/debug/sheepcote-runtime --help
./target/debug/sheepcote-runtime schema --namespace terminal
```

最后一条命令离线输出终端接口的 OpenRPC JSON，无需启动服务。接下来按[单机试运行](docs/running.md)启动服务并调用 `system.ping`。

源码目录用 `sheepcote-runtime`；安装后用 `sheepcote`。后者是按安装路径查找版本的启动器，不能在 `target/debug/` 里直接代替 Runtime。

## 文档

- [运行与安装](docs/running.md) · [Supervisor 管理](docs/supervisor.md) · [配置与访问控制](docs/settings.md) · [状态、备份与恢复](docs/durability.md)
- [客户端接入与协议](docs/protocol.md) · [Agent 会话与事件流](docs/agents.md)
- [系统架构](docs/architecture.md) · [文档索引](docs/README.md) · [配置样例](sheepcote.example.toml) · [OpenRPC 契约](schema/current/index.openrpc.json)
