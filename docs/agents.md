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

## 取消还是关闭？

- 只想停止当前一轮：`agent.turn_cancel`，提供 `session_id` 和 `turn_id`。
- 想继续同一会话：在上一轮结束后复用 `session_id` 调用 `agent.turn_start`。
- 不再使用会话：`agent.session_close`，提供 `session_id`。需要恢复或分叉时，先检查后端能力，不要假设所有 ACP 后端都支持。
