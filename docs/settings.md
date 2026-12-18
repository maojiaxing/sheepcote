# 配置与访问控制

[文档索引](README.md) · [完整示例](../sheepcote.example.toml) · [配置加载代码](../src/cli/config.rs)

## 哪份配置生效？

CLI 依次选择 `--config <文件>`、`SHEEPCOTE_CONFIG`、当前安装模式的标准配置文件，最后才是内置默认值。显式指定的文件不存在会报错，不会悄悄换用下一份。用 `sheepcote supervisor status` 查看运行中实例的 `config_path`。

Linux 用户配置默认在 `~/.config/sheepcote/sheepcote.toml`，系统配置在 `/etc/sheepcote/sheepcote.toml`。用户目录支持 XDG 覆盖；[状态目录](durability.md)与配置文件是分开的。

| 模式 | `[cloud].enabled` | `[worker].enabled` | 用途 |
| --- | --- | --- | --- |
| Worker（默认） | false | true | 在执行节点上运行，不启动本机 Cloud |
| Cloud | true | false | 只做控制面，将执行请求路由到远端 |
| 单机 | true | true | 两个独立进程，本机 Worker 注册为 `local` |

## 给 Worker 最小权限

下面是一个单机示例。先将路径改为实际存在、运行账户有权访问的专用工作目录。合并到已有文件时，修改已有表，避免重复声明 `[worker]`。

```toml
[cloud]
enabled = true

[worker]
enabled = true
machine_allowed_roots = ["/srv/sheepcote/work"]
allowed_exec_prefixes = [["git", "status"]]
strip_env_prefixes = ["SHEEPCOTE_"]
```

内置的工作目录和命令白名单都为空，默认拒绝相应操作。`allowed_exec_prefixes` 按参数前缀匹配，示例不是对所有 Git 命令放行。允许 `sh` 或 `bash` 就允许执行 Shell 脚本，不能依靠目录白名单把任意子进程隔离在工作区内。请使用低权限系统账户。

## 接入远端 Worker

Cloud 默认只监听回环地址：SSH 为 `127.0.0.1:2222`，HTTP/WebSocket 为 `127.0.0.1:8443`。端口号并不代表启用了 TLS。跨机时选用可达的 SSH 监听地址，或同时配置 `tls_cert` 和 `tls_key` 使用 HTTPS/WSS。不要用明文 HTTP/WS 传递注册令牌。

以下以 SSH 为例。在 Cloud 所在机器签发限定节点和有效期的一次性令牌：

```sh
sheepcote token create --machine build-01 --ttl 15m
```

目标机器应使用 Worker 模式（关闭本机 Cloud）。单机模式的 Worker 优先注册到本机 Cloud，不会建立远端反向隧道。把 `cloud.example.org` 替换为实际地址，`TOKEN` 设为刚签发的令牌，`FINGERPRINT` 设为通过可信渠道核对过的 Cloud SSH 主机指纹（`SHA256:…`）。

```sh
sheepcote connect ssh://cloud.example.org:2222 --machine-id build-01 \
  --token "$TOKEN" --cloud-fingerprint "$FINGERPRINT"
sheepcote worker restart
```

`connect` 成功只表示注册信息已写入 Worker 数据目录。回到 Cloud 运行 `sheepcote rpc machine.list`，确认 `build-01` 在线。节点凭据和一次性令牌都不应提交到仓库。

## 修改后何时生效？

- **可重载**：对 Cloud 执行 `sheepcote rpc system.reload`，检查响应里的 `reloaded_keys`。不要假定同机 Worker 也已重载。Unix 下可向目标服务进程发送 `SIGHUP`。
- **需重启**：修改监听地址、证书路径或状态目录后，重启对应的 `cloud` 或 `worker`。更换数据目录不会自动迁移旧数据。
- **仅初始化**：`[[cloud.bootstrap_principals]]` 只在主体表为空时导入。已有部署用 `sheepcote principal list` 查看，使用 `add`、`rotate`、`revoke` 管理，不要靠重启轮换凭据。
