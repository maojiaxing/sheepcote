# sheepcote-supervisor

[Sheepcote 服务管理](../../docs/supervisor.md) · [系统架构](../../docs/architecture.md) · [原始设计](../../docs/designs/sheepcote_supervisor_crate_design.md)

这个 crate 提供单机进程监管、版本切换和资源重载，不依赖 Sheepcote 的 RPC 类型或业务服务。**如果只想管理 Cloud、Worker 或 Holder，请看[运维指南](../../docs/supervisor.md)。** Sheepcote CLI 使用 [Runtime 专用守护进程](../sheepcote-runtime/src/supervisor/daemon.rs)；下文的通用 `services.d`、`bundle.*` 和蓝绿切换不是该 CLI 自动开放的能力。

## 选用哪种模式

| 宿主需求 | Cargo feature | 入口 |
| --- | --- | --- |
| 独立守护进程管理多个服务 | `daemon`（crate 默认） | [SupervisorBuilder](src/daemon.rs) + [GenericSupervisorClient](src/client.rs) |
| 桌面应用在进程内管理按需助手 | `embedded` | [EmbeddedSupervisor](src/embedded.rs) |
| 固定启动入口，根据版本指针选择可执行文件 | `launcher` | [LauncherConfig](src/launcher.rs) |

本仓库在 `[workspace.dependencies]` 中关闭了该 crate 的默认特性，成员包需要显式选择。例如，只需要嵌入式监管的成员可以这样声明：

```toml
[dependencies]
sheepcote-supervisor = { workspace = true, features = ["embedded"] }
```

## 独立守护进程（Mode A）

下面的构造函数需要 `daemon` 和 `anyhow`。它注册一个持续运行的子进程，不依赖特定业务协议；传入的 `program` 应是可信可执行文件的绝对路径。

```rust
use sheepcote_supervisor::{
    daemon::{SupervisorBuilder, SupervisorDaemon},
    service::ServiceSpec,
    AppLayout,
};

fn build(layout: AppLayout, program: String) -> anyhow::Result<SupervisorDaemon> {
    let mut service = ServiceSpec::new("indexer", "process")?;
    service.command.program = program;
    SupervisorBuilder::new(layout)
        .running_version(env!("CARGO_PKG_VERSION"))
        .register_service(service)
        .build()
}
```

1. 用 [AppLayout](src/layout.rs) 设置应用身份、配置和运行目录。测试可用 `for_custom_root` 传入独立临时目录。创建守护进程前保留 `layout.runtime_dir`，供管理客户端连接。
2. 在 Tokio 中调用 `daemon.run(shutdown_rx).await`。`shutdown_rx` 是初始值为 `false` 的 `watch::Receiver<bool>`，宿主保留发送端，停机时发送 `true`。`build()` 本身不启动进程。
3. 用 `GenericSupervisorClient::new(runtime_dir)` 查询 `status()`。如自定义了端点名，客户端也要使用 `with_endpoint_name`。管理端点和业务 RPC 是两条独立连接。
4. 处理 `SupervisorExitReason`：`Stop` 按依赖逆序停止常驻服务，保留按需服务；`Restart` 和 `Upgrade` 保留子进程，宿主负责启动下一代监管进程接管。

[ServiceSpec](src/service.rs) 可以由代码、主配置的 `[services.<id>]` 或 `services.d/*.toml` 提供。服务 ID 重复、缺少依赖或循环依赖会使整批配置被拒绝，不存在后加载覆盖前定义的规则。默认 `Persistent` 按依赖顺序启动；`OnDemand` 由 `service.ensure` 触发，必要时通过 `allowed_ensure_callers` 限制调用者。

[驱动](src/driver/)负责启动、探测、接管和停止。`process` 适合只需要进程存活检查的程序；需要业务就绪判断或优雅排空时，选择 `http`、`local_rpc` 或实现 `ServiceDriver`。完整的服务端、控制客户端和接管流程见 [Mode A 集成测试](tests/mode_a_generic_daemon.rs)。

## 进程内监管（Mode B）

1. 若同一宿主支持两种模式，先用 `resolve_connection_mode(ConnectionMode::Auto, …)` 探测标准运行目录。检测到外部实例时，宿主应连接现有服务；这个函数只返回选择结果，不会建立业务会话。
2. 选择嵌入模式后，用 `AppLayout::for_embedded` 指定私有运行目录，创建 `EmbeddedSupervisorConfig` 和 `EmbeddedSupervisor`。不要复用独立服务的锁、端点或活动数据库。
3. 调用 `register_on_demand` 注册助手，再用 `ensure_on_demand` 获取就绪实例。需要 PTY 时，Sheepcote 提供 [EmbeddedHolderEnsurer](../sheepcote-runtime/src/holder/client.rs) 连接 `WorkerRuntime::new_embedded`。此模式不需要独立的 `supervisor.sock`。
4. 宿主重启后重新注册助手并核对存活进程，而不是无条件启动第二个。参考[嵌入 Worker 与 PTY 恢复测试](../../tests/embedded_worker_and_boot_guard.rs)。

默认更新模式为 `Notify`。宿主负责发现版本、提示用户并在用户确认后调用 `apply_manual_update_with_boot_guard`。新版本必须通过支持启动保护的 Launcher 启动，完成关键初始化后调用 `confirm_boot_health`。默认允许两次未确认的启动，耗尽后再启动会尝试回到上一版本；宿主可用 `take_last_boot_rollback` 读取并清除回退记录。

## 更新、重载与切换的区别

| 变化 | 使用的机制 | 需要注意 |
| --- | --- | --- |
| 可执行文件 | [版本轨道与更新事务](src/update/mod.rs) | 通用 Builder 和嵌入配置默认没有受信发布密钥，宿主必须显式配置。版本回滚不撤销业务数据迁移。 |
| 运行时配置 | [ConfigReloader](src/reload/config.rs) | 先校验再应用。不可变字段变化时要求重启，不能把整批修改当成已生效。 |
| 静态资源或插件包 | [BundleManager](src/reload/bundle.rs) | 读者在操作期间持有当前资源引用，避免切换后旧文件被提前清理。 |
| 同一入口更换服务实例 | [BlueGreenEngine](src/blue_green/mod.rs) | 默认服务策略是先停再起。蓝绿切换需单独配置并验证新实例就绪；Windows 不支持无代理回退的 FD 交接。 |

## 验证

在仓库根目录运行：

```sh
cargo test --locked -p sheepcote-supervisor --features embedded,launcher
cargo test --locked -p sheepcote --test embedded_worker_and_boot_guard --test supervisor_lifecycle
```

第一条覆盖通用守护进程、[重载与资源包](tests/reload_and_bundles.rs)及[蓝绿切换](tests/blue_green_handover.rs)。第二条验证 Sheepcote 的接入层，涉及真实子进程和本机 IPC，部分场景仅在 Unix 下执行。

若签名更新测试在 `observing` 阶段回滚，先区分验签失败与候选服务未就绪。该测试把观察期缩短到 600 毫秒，同时检查本机 Worker 路由。可在独立的 HOME 和最小 PATH 下复测，排除本机 Agent 探测等环境差异。调试版二进制较大，复制和计算摘要也要计入外层测试超时。
