# OpenRPC 与 herdr 客户端接入

[文档索引](README.md) · [单机试运行](running.md) · [Agent 会话](agents.md)

## 先选协议

原生客户端使用 Sheepcote 的 OpenRPC 契约。已有 `hc` / `herdr-core` 客户端走独立的兼容端点；两套协议即使方法同名，参数也不一定相同。以下命令均可离线运行：

```sh
sheepcote schema
sheepcote schema --namespace terminal
sheepcote herdr-schema --offline
```

仓库提供[原生索引](../schema/current/index.openrpc.json)、[公共类型](../schema/current/components.json)和 [herdr 契约](../schema/herdr.openrpc.json)。开发时可以直接查分片；交付客户端时应与目标版本的导出结果核对。

| 要实现的功能 | 方法示例 |
| --- | --- |
| [系统](../schema/current/system.json)与[机器](../schema/current/machine.json) | `system.status`、`machine.list`、`machine.exec` |
| [终端](../schema/current/terminal.json)与[文件](../schema/current/filesystem.json) | `terminal.run`、`terminal.attach`、`filesystem.read` |
| [Agent](../schema/current/agent.json)与[收件箱](../schema/current/inbox.json) | `agent.session_open`、`inbox.poll`、`inbox.ack` |
| [共享存储](../schema/current/store.json)与[事件](../schema/current/events.json) | `store.get`、`store.put`、`events.subscribe` |

## 调试一次调用

在运行 Cloud 的主机上执行。`rpc` 使用本机传输，第二个参数是 JSON 对象，省略时为 `{}`。

```sh
sheepcote rpc system.ping
sheepcote rpc machine.list
sheepcote rpc terminal.list '{"machine":"local"}'
```

单机模式的目标是 `local`。远端执行时用 `machine.list` 返回的在线 `machine_id` 替换它。收到 `no local worker connected` 时，先确认本机 Worker 已注册，或显式选择远端机器。请求失败时查看 `error.code`、`error.message` 和可选的 `error.data`；`rpc` 收到错误响应会以非零状态退出。

## 接入网络客户端

- **单次 HTTP 调用**：向 `POST /v1/rpc` 发送一个带 `id` 的 JSON-RPC 2.0 请求，例如 `{"jsonrpc":"2.0","id":1,"method":"system.ping","params":{}}`。使用已授权的身份，跨机配置 [TLS](settings.md)。
- **持续会话**：使用 SSH 或 `/v1/websocket`。终端和 Agent 的 attach 方法会返回通道号，客户端需要保持连接并消费后续帧。单次 `rpc` 命令只读取一条响应，不是流式客户端。
- **事件订阅**：HTTP 服务还提供 `GET /v1/events`（SSE）。具体路由见 [HTTP 服务实现](../crates/sheepcote-transport/src/http/server.rs)。

## 兼容 hc

在 Cloud 配置里启用以下端点并重启 Cloud：

```toml
[herdr]
enabled = true
session = "default"
```

[deploy/hc](../deploy/hc) 将 `hc connect` 转发给 `sheepcote herdr-connect`，将 `hc schema` 转发给 `sheepcote herdr-schema`。使用 SSH 探测时，远端非交互 PATH 中应能找到 `sheepcote`、`hc` 和指向同一包装脚本的 `herdr-core`。不要覆盖已有的原生安装。

`hc --version` 只验证脚本可运行。要确认服务可达，使用 `sheepcote herdr-schema --socket <实际套接字路径>`；省略显式路径时，查询失败可能回退到内置 Schema。兼容端点信任本机 OS 用户，不要向其他用户共享套接字。
