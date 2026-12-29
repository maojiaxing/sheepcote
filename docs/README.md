# Sheepcote 文档

[项目首页](../README.md) · [配置样例](../sheepcote.example.toml) · [原生协议](../schema/current/index.openrpc.json) · [herdr 兼容协议](../schema/herdr.openrpc.json)

## 按任务查找

| 我想做什么 | 从这里开始 |
| --- | --- |
| 了解进程职责、请求路由、数据归属和故障恢复 | [系统架构](architecture.md) |
| 第一次启动，确认 Cloud 和 Worker 都能工作 | [单机试运行、安装与服务管理](running.md) |
| 管理服务、排查重启循环或回退运行版本 | [Supervisor 运维指南](supervisor.md) |
| 在 Rust 宿主中接入独立或嵌入式监管 | [sheepcote-supervisor 库指南](../crates/sheepcote-supervisor/README.md) |
| 设置监听地址、工作目录、命令权限或注册远端节点 | [配置与访问控制](settings.md) |
| 查找数据库、迁移机器、判断哪些数据可以清理 | [状态、备份与恢复](durability.md) |
| 写客户端、查参数或接入现有 hc 工具 | [OpenRPC 与 herdr](protocol.md) |
| 查看可用后端，启动一轮 Agent 对话并接收输出 | [Agent 会话与事件流](agents.md) |

## 架构导读

- [进程与部署](architecture.md#进程与部署)：单机与远端 Worker 如何注册，Supervisor 和 Holder 各自负责什么？
- [追踪一次终端请求](architecture.md#追踪一次终端请求)：从 `terminal.run` 到 `terminal.attach`，为什么 Worker 重启后 Shell 还能继续运行？
- [Agent 会话与消息](architecture.md#agent-会话与消息)：会话、模型执行和收件箱投递有什么区别？
- [代码边界与验证入口](architecture.md#代码边界与验证入口)：修改协议、传输或运行时时，应该从哪个 crate 和测试开始？

## 设计文档

以下文档保留当时的背景、方案和实施计划，不代表所有功能都已交付。旧稿中的 Hub 对应现在的 Cloud；不要照搬 `sheepcote hub`、`core` 或 `--with-local-worker`。当前命令看 `--help`，接口以目标版本导出的 Schema 为准。

| 主题 | 阅读顺序 |
| --- | --- |
| 总体架构 | [Cloud / Worker 与 ewe](designs/cloud_worker_ewe_architecture_design.md) → [早期运行时设计](designs/sheepcote_runtime.md) → [双栈协议原始规范](designs/rust_openrpc_dual_stack_spec.md) |
| 监管与更新 | [Supervisor 生命周期](designs/supervisor_design.md) → [独立监管库与嵌入模式](designs/sheepcote_supervisor_crate_design.md) |
| 终端 | [libghostty-vt 迁移与终端重绘](designs/vt_libghostty_migration_design.md) |
| 受管执行 | [Turn Execution v1：Sheepcote 剩余任务与测试边界](designs/turn_execution_v1_tasks.md) |
| Agent | [ACP 后端与会话管理](designs/agent_harness_acp_design.md) → [ACP Subagent 全链路设计](designs/acp_subagent_e2e_design.md) · [UI 通知](designs/agent_ui_notice_design.md) · [MCP 跨机工作区方案](designs/mcp_on_acp_abstract_fs_design.md) |
| herdr | [兼容传输层](designs/herdr_compat_transport_design.md) → [协议拆分与独立演进](designs/herdr_protocol_split_design.md) |
