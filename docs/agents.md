# Agent 会话与事件流

[文档索引](README.md) · [配置](settings.md) · [Agent 接口](../schema/current/agent.json)

要让模型执行一轮任务，依次选择 **Worker → Profile → Session → Turn**。Profile 描述机器上可用的后端，Session 保留会话上下文，Turn 是一次输入及其输出。`agent.register` 用于登记逻辑 Agent 身份，不能代替打开模型会话。

## 选择后端

```sh
sheepcote rpc machine.list
sheepcote rpc agent.profile_list '{"machine":"local","refresh":true}'
```

查看 `result.items` 中的 `profile_id`、`available`、`auth_status` 和 `capabilities`。列表可能包含自动发现的后端。应在 **Worker 所在机器** 检查程序是否可执行、服务账户是否有权使用模型，而不是只检查客户端的 PATH。

例如，已有 Pi ACP 后端时，可在 Worker 配置中显式声明 Profile。将目录替换为已存在的工作区，若已有 `[worker]` 表则合并字段。

```toml
[worker]
machine_allowed_roots = ["/srv/sheepcote/work"]

[worker.agent_profiles.pi]
kind = "acp"
preset = "pi"
max_access = "workspace"
```

配置不会安装后端或替你登录模型服务。让 Worker 重载配置或重启后，再查一次 Profile 列表。后端预设见 [presets.rs](../crates/sheepcote-runtime/src/harness/acp/presets.rs)。

## 打开会话并运行一轮

下面是客户端按顺序发送的原生 RPC 方法和参数。假设机器为 `local`、可用 Profile 为 `pi`。将占位符替换为上一步返回的 ID。`turn_start` 会实际调用模型，可能产生费用。

| 方法 | `params` |
| --- | --- |
| `agent.session_open` | `{"machine":"local","profile_id":"pi","cwd":"/srv/sheepcote/work"}` |
| `agent.turn_start` | `{"session_id":"<session_id>","prompt":[{"type":"text","text":"只回复 OK"}]}` |
| `agent.turn_attach` | `{"session_id":"<session_id>","turn_id":"<turn_id>"}` |

`turn_start` 返回 `turn_id` 而非最终答案。用[支持流式通道的客户端](protocol.md)读取 `turn_attach` 返回的 `channel`，处理事件和审批请求。如果连接中断，重连后带上最后已处理的序号 `after_seq`，只请求后续事件。缓冲有上限，不能保证无限期重放。

- 重连时收到 `events_truncated`（`seq=0`），表示部分历史已过期。提示用户并继续消费可用的尾部事件，不要把这个通知当作新的进度。
- 若 `agent.turn_attach` 失败，可用相同的 `session_id` 和 `turn_id` 查询 `agent.turn_get`。`interrupted=true` 表示副作用是否发生尚不明确，应先核对文件或外部操作，不能自动重发 Prompt。

## 取消还是关闭？

- 只想停止当前一轮：`agent.turn_cancel`，提供 `session_id` 和 `turn_id`。
- 想继续同一会话：在上一轮结束后复用 `session_id` 调用 `agent.turn_start`。
- 不再使用会话：`agent.session_close`，提供 `session_id`。需要恢复或分叉时，先检查后端能力，不要假设所有 ACP 后端都支持。

## 受管执行的只读订阅（本机与 Cloud）

[Turn Execution v1 交付状态与剩余任务](designs/turn_execution_v1_tasks.md)只跟踪 Sheepcote 改动。本仓按 [SC6 独立回归](../tests/sc6/README.md#sheepcote-独立回归)验证，不依赖 ewe。集成测试由 ewe 仓库维护、运行并记录结果，不阻塞本仓交付。

通过本机或已认证的 Cloud framed 连接调用 `agent.exec.capabilities`，仅当目标 Profile 返回 `replay` 时使用以下接口。远程转发要求 Worker 绑定可信上游；使用 SSH 或 WSS 反向隧道时必须固定并校验服务端指纹。两者都需要当前控制租约的 `scope`，允许多个读者；关闭通道只取消订阅。不要向通道发送取消或审批指令。

本机管理员默认使用 `default`。需与非默认 Cloud 所有者交接时，可在 Worker 配置 [`exec_local_owner_user_id`](../sheepcote.example.toml)，取值必须已在 `exec_domain_owners` 中绑定。映射只用于受操作系统保护的本机 `local-admin`，要求传输提供 UID 或非零 PID，不接受客户端声明。仅在信任该系统账户管理此所有者时启用。重载变更映射会撤销本地租约，变更域绑定会撤销该域租约；接管后先按原操作 ID 核对，不能因 `unknown` 重发 Prompt。

旧 ACP 热连接即使前台回合已结束也会占用工作区。遇到 `Busy` 或 `workspace_busy`，先核对原会话与后台任务；可继续原会话，或在后台任务结束后关闭旧会话、等待空闲回收。要并发运行，请用写入范围和共享 Git 元数据均不重叠的目录。退出未证实时不要强行重试。

受限控制者只能查看和操作获准的 Profile。`list_unsettled` 遇到越权记录拒绝该页，`watch` 不跳过越权事件，均返回 `access_denied`。旧记录无法确定 Profile 时也拒绝访问；若事件引用的 Start 已压缩，受限订阅返回 `cursor_gap`。

- `agent.exec.watch`：用 `list_unsettled` 的 `snapshot_cursor` 或 `inspect_session` 的 `cursor` 作为 `after_cursor`，读取该所有者和域内后续控制事件。遇到 `cursor_gap` 重新取快照。终态和释放分别以 `turn_finished` 和 `execution_released` 为准。
- `agent.exec.output_attach`：传 `start_id` 和最后已处理的 `after_seq`（从头读用 `"0"`）。数据帧使用 `ExecOutputFrame`，`seq` 与游标一样是十进制字符串。输出只保留有界的内存后缀；`truncated=true` 表示不能完整续读，仍可从 `earliest_seq` 读取剩余内容。无缓存时 `earliest_seq` 为 `last_seq + 1`。崩溃后若没有最终输出水位，即使 `after_seq == last_seq` 也返回 `truncated=true`；超过已知水位则返回 `cursor_gap`，应按原 `start_id` 核对收据，不重发 Prompt。输出通道关闭不代表执行已结束或已释放。
