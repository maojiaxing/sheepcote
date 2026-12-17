# Supervisor：单机进程监管、终端保活与 Runtime 更新

**状态：设计已按逐项决议修订，尚未实施。** 本文是目标架构；[运行时设计](sheepcote_runtime.md) 和源码描述现有实现。本文中的新命令、方法、配置和目录不是当前版本的使用说明。项目处于初始开发阶段，**允许不兼容变更，一次性切换，不维护新旧两套启动架构**（OQ-50 A）。

每台机器运行一个 Supervisor，最多管理一个 Cloud、一个 Worker 和一个按需启动的 Holder。**Supervisor 管进程，Holder 持有 PTY，Worker 执行节点业务，Cloud 管全局状态。** 日常更新只更换磁盘上的 Runtime 版本并受控重启业务服务，不强制替换正在运行的 Supervisor 或 Holder。

这里的热更新允许 Cloud、Worker 同时短暂离线。保障目标是已有交互式终端进程不因业务更新而被杀死，不承诺长连接、VT 全量历史、任意在途请求或 Agent 回合无缝迁移。

## 1. 进程与发布边界

```text
用户 / Ewe / OS 服务管理器
            │ 固定入口
            ▼
  sheepcote（Launcher）──读取 state.json.current──► sheepcote-runtime <命令>
                                                        │
                                      supervisor start  │
                                                        ▼
                                         Supervisor（单机唯一）
                                      ┌────────┬────────┴───────┐
                                      ▼        ▼                ▼
                                    Cloud    Worker ── PTY ──► Holder
                                              │               （按需）
                                              └─ Agent / MCP / 命令

临时 Updater：由 Supervisor 启动，获取发布物或协助替换 Supervisor。
业务请求：Ewe / CLI → 本地 Worker，或 Ewe / CLI → Cloud → Worker。
```

### 1.1 根包的两个入口与五个内部库

根包只负责两个可执行文件的入口、CLI 参数解析和组件装配。Launcher 使用 `src/launcher.rs`，现有 `src/main.rs` 直接改名为 `src/runtime.rs`，不保留转发入口。Supervisor 和 Holder 都放在 `sheepcote-runtime` 库中，不单独建包。**模块合并不改变进程边界**：Supervisor、Cloud、Worker、Holder 仍可分别启动和退出。

```text
src/
├── launcher.rs                   # sheepcote
├── runtime.rs                    # sheepcote-runtime，初始化并调用 CLI 分派
└── cli/                          # 参数解析与组件装配
crates/
├── sheepcote-core/
├── sheepcote-proto/
├── sheepcote-storage/
├── sheepcote-transport/
└── sheepcote-runtime/src/
    ├── lib.rs
    ├── services/
    ├── harness/
    ├── supervisor/
    │   ├── mod.rs
    │   ├── daemon.rs             # 管理端点与监管循环
    │   ├── client.rs             # 本地管理客户端
    │   ├── process.rs            # 进程启动、接管与停止
    │   ├── health.rs             # 健康检查、退避与熔断
    │   └── update.rs             # 更新调度、验证、切换与回滚
    └── holder/
        ├── mod.rs
        ├── client.rs
        ├── protocol.rs
        ├── daemon.rs
        ├── ring.rs
        └── pty/{mod.rs,unix.rs,windows.rs}
```

[根 Cargo.toml](../../Cargo.toml) 显式声明两个二进制目标：

```toml
[[bin]]
name = "sheepcote"
path = "src/launcher.rs"

[[bin]]
name = "sheepcote-runtime"
path = "src/runtime.rs"
```

两个目标共享根包的依赖声明，但分别编译为独立可执行文件。Launcher 只定位并执行已确认版本，不加载 `src/cli/` 或初始化业务运行时。Runtime 承载 CLI、Supervisor、Cloud、Worker、Holder 和临时 Updater。Windows 文件名加 `.exe`。

`crates/sheepcote-runtime/src/supervisor/` 实现节点监管。Worker 通过库内的 `supervisor::SupervisorClient` 调用 `holder.ensure`，无需将管理客户端放入 `sheepcote-core`。客户端与服务端共用本模块的管理类型，复用 `sheepcote-core` 的本地传输和 `sheepcote-proto` 的 JSON-RPC 编解码。Runtime 库不反向依赖根包，管理接口不注册为远程业务方法。

`sheepcote-runtime` 库按四个运行角色划分 Cargo feature，完整 Runtime 二进制启用全部四项：

| Feature | 启用的能力 | 不引入的实现（单独构建时） |
| --- | --- | --- |
| `supervisor` | 管理端点、进程监管、健康检查、更新编排和最终验签 | Cloud 存储、VT、PTY 后端和发布物下载器 |
| `cloud` | Cloud 身份、路由、权威存储等服务 | Supervisor 服务端、Holder、PTY 后端和 VT |
| `worker` | Worker 业务、VT、Agent、MCP、`supervisor::client`、`holder::client` 和 `holder::protocol` | Supervisor 与 Holder 的守护进程、`portable-pty` |
| `holder` | `holder::protocol`、`daemon`、`ring` 和平台 PTY 后端 | Supervisor 服务端、Agent 执行、VT 和 Cloud 存储 |

`supervisor::client` 在 `worker` 或 `supervisor` 启用时可用，只有 `supervisor` 启用监管服务端。`holder::protocol` 由 `worker` 和 `holder` 共享。原 Holder 的 `supervisor.rs` 改名为 `holder/daemon.rs`，只负责 PTY 托管。Supervisor 通过进程句柄和本地 RPC 管理服务，不直接调用同库内的 Cloud、Worker 或 Holder 业务实现。

**只有一套 Runtime 发布物和一组版本指针。** 不发布独立的 Supervisor 或 Holder 可执行文件，不为四个进程分别设置 `current`。Launcher 只随安装器或人工更新。Updater 是 `sheepcote-runtime` 的隐藏子命令，不是常驻进程或第三个构件。

| 角色 | 新版本生效时机 |
| --- | --- |
| CLI、临时 Updater | 提交后下次启动。已在运行的命令不切换。 |
| Cloud、Worker | 同一事务内先停止再切换，按 `enabled` 启动候选，验证通过后正式提交。 |
| Holder | 保持旧进程和新旧 PTY，空闲自然退出后下次按需启动使用 `current`。 |
| Supervisor | 日常更新不中断。用户执行 `supervisor restart` 或下次启动（包括机器重启）时使用 `current`。不设置独立固定版本。 |

### 1.2 单机和部署模式

单机单用户是首版支持边界。无实例 ID、多租户路由或按 `state_dir` 创建多个 Supervisor 的机制。安装器拒绝同时激活系统级和用户级部署；启动时检查另一部署的管理端点和可见锁，归属冲突时停止。不同用户目录里的锁本身不能提供跨账户机器级互斥，不宣称支持互不信任的多用户并行部署。

| `cloud.enabled` | `worker.enabled` | 冷启动结果 |
| --- | --- | --- |
| `false` | `false` | 仅 Supervisor，可接受管理命令。 |
| `true` | `false` | 独立 Cloud，无需本地 Worker。 |
| `false` | `true` | 独立 Worker，允许离线运行；默认组合。 |
| `true` | `true` | Standalone，Cloud 与 Worker 是两个独立进程。 |

不新增 `SupervisorRole`，不再通过 `CloudRole::Standalone`、`--with-local-worker` 或 `attach_local_worker` 创建内嵌 Worker。无论哪种组合，启动 Supervisor 都不会预先创建 Holder。已经存活的 Holder 例外，须接管而不是重复创建。

## 2. 安装、配置和权限

### 2.1 标准目录

Launcher 按**自身真实可执行文件路径**确定安装模式，不按 `argv[0]`、工作目录或是否为 root 判断。只接受安装器定义的标准位置，不在系统级和用户级之间回退。不新增 `SHEEPCOTE_HOME`、`launcher.toml`、安装标记文件或安装模式参数。开发调试可直接执行构建目录中的 `sheepcote-runtime`。

| 用途 | Linux 系统级 | Linux 用户级（XDG 默认值） |
| --- | --- | --- |
| Launcher | `/usr/local/bin/sheepcote` | `~/.local/bin/sheepcote` |
| 统一配置 | `/etc/sheepcote/sheepcote.toml` | `~/.config/sheepcote/sheepcote.toml` |
| Runtime 根目录 | `/var/lib/sheepcote/` | `~/.local/share/sheepcote/` |
| Cloud / Worker 数据 | `/var/lib/sheepcote/{cloud,worker}/` | `~/.local/share/sheepcote/{cloud,worker}/` |
| 监管状态 | `/var/lib/sheepcote/supervisor/` | `~/.local/state/sheepcote/supervisor/` |
| 日志 | `/var/log/sheepcote/` | `~/.local/state/sheepcote/logs/` |
| 下载缓存 | `/var/cache/sheepcote/` | `~/.cache/sheepcote/` |
| 锁、运行记录、socket | `/run/sheepcote/` | `$XDG_RUNTIME_DIR/sheepcote/` |
| systemd Unit | `/etc/systemd/system/sheepcote.service` | `~/.config/systemd/user/sheepcote.service` |

用户级优先遵循 `XDG_CONFIG_HOME`、`XDG_DATA_HOME`、`XDG_STATE_HOME`、`XDG_CACHE_HOME`、`XDG_RUNTIME_DIR`。没有可用运行目录时沿用 [local_transport](../../crates/sheepcote-core/src/local_transport/mod.rs) 的受限目录回退逻辑。系统级不因调用方的 XDG 环境改变路径。

| 用途 | macOS 用户级 | Windows 用户级 |
| --- | --- | --- |
| Launcher | `~/.local/bin/sheepcote` | `%LOCALAPPDATA%\Programs\Sheepcote\sheepcote.exe` |
| Runtime 根目录 | `~/Library/Application Support/Sheepcote/` | `%LOCALAPPDATA%\Programs\Sheepcote\` |
| 配置 | `~/Library/Application Support/Sheepcote/sheepcote.toml` | `%APPDATA%\Sheepcote\sheepcote.toml` |
| 业务数据 / 状态 | Application Support 下的 `Sheepcote/{cloud,worker,state}` | `%LOCALAPPDATA%\Sheepcote\{cloud,worker,state}` |
| 缓存 / 日志 | `~/Library/Caches/Sheepcote/`、`~/Library/Logs/Sheepcote/` | `%LOCALAPPDATA%\Sheepcote\{cache,logs}` |

macOS、Windows 系统级安装器必须与 Launcher 共享该平台的固定路径规则及测试用例；未定义的安装位置拒绝执行。路径解析遵循平台规范，Runtime 侧优先复用 `directories`。Windows 本地端点使用受当前账户 SID 限制的 Named Pipe，拒绝远程客户端。

### 2.2 版本文件与 Launcher

```text
<runtime_root>/
├── state.json                         # 仅已提交版本，Launcher 只读 current
├── versions/
│   ├── 1.2.0/sheepcote-runtime
│   └── 1.3.0/sheepcote-runtime
└── staging/                           # 与 versions 同一文件系统，原子发布
<supervisor_state_dir>/
├── update.json                        # 仅存在于未完成更新或恢复期间
└── …                                  # 检查时间、失败摘要、重启预算等非配置状态
```

```json
{"current":"1.3.0","previous":"1.2.0"}
```

- 首次安装 `previous` 可为空。`state.json` 不保存服务启停意图、各组件版本或候选进度。Launcher 忽略未知字段，不读业务配置或 `update.json`。
- 只接受合法的单段版本号，校验规范化目标位于指定版本目录内、为可执行普通文件，拒绝路径逃逸和递归执行自身。禁止扫描目录猜版本、自动执行 `previous` 或自动修复。缺文件、记录损坏、权限不符时输出原因、目标路径和重新安装指引，非零退出。
- 参数、环境、工作目录和标准流透明转交；Unix 使用 `exec`，Windows 保持前台命令退出码、控制事件和服务管理语义。Launcher 不联网、不解包、不做持续监管，尽量只依赖标准库及轻量 JSON 解析。
- Supervisor 创建各子进程时直接执行已验证的绝对版本路径，不经过 Launcher。候选尚未提交时，外部 Launcher 仍指向旧 `current`；旧 CLI 必须能查询升级状态，不可借机启动第二套服务。

### 2.3 唯一业务配置

```toml
[cloud]
enabled = false

[worker]
enabled = true

[update]
mode = "notify"
check_interval = "24h"
drain_timeout = "5m"
# maintenance_window = "02:00-05:00"
```

`sheepcote.toml` 是启停配置的唯一持久化来源。配置查找顺序：`--config` → `SHEEPCOTE_CONFIG` → 当前安装模式的标准路径 → 内置默认值。显式路径缺失、不可读或内容无效时直接报错，不静默使用默认配置。保留显式业务 `state_dir`，启动时解析为稳定绝对路径；不能随版本目录改变配置、数据路径、机器身份或 SSH 密钥。

Supervisor 只解析关心的启用字段、必要路径及更新参数，忽略新版本增加的无关业务字段。Cloud、Worker 各自校验业务配置并处理 `system.reload`。Holder、Updater 通过受控启动参数获取必要信息。不新增 `[supervisor]`、`[holder]`、`restart`、`keep_versions` 或重试周期配置。

| 命令 | 当前运行意图 | `enabled` |
| --- | --- | --- |
| `start` / `stop` | 立即运行 / 停止，影响本次监管周期 | 不变 |
| `restart` | 有界停止并重新启动 | 不变 |
| `enable` / `disable` | 不变 | `true` / `false` |
| `enable --now` / `disable --now` | 写入成功后立即启动 / 停止 | `true` / `false` |

用户级 CLI 只修改指定 TOML 字段，保留注释、格式和未知字段；串行修改，原子写回，发现并发编辑则报告冲突。写入失败不得执行 `--now`；写入成功但即时操作失败时分别报告两步结果。`stop` 不等于永久停用，更新及回滚均重新读取 `enabled`。需要跨重启停止必须 `disable`。

### 2.4 Linux 系统级权限

| 对象 | 所有者及规则 |
| --- | --- |
| `/usr/local/bin/sheepcote`、systemd Unit | `root` 持有，服务账户不可修改。 |
| `/etc/sheepcote/`、`sheepcote.toml` | `root:sheepcote`，建议目录 `0750`、文件 `0640`；Supervisor 只读。 |
| Runtime、版本指针、暂存、业务数据、运行目录 | 非特权 `sheepcote` 服务账户管理，实现无人值守更新，不新增特权更新进程。 |

管理员用 `sudoedit /etc/sheepcote/sheepcote.toml` 修改持久化配置，需要立即生效时再由授权账户执行 `start/stop`。系统级 `enable/disable` 不提权写文件，返回明确指引。**即使 Launcher 属于 root，也不得以 root 身份执行服务账户可修改的 Runtime。** 系统服务先降至 `User=sheepcote` 再执行 Launcher；管理员运行普通命令亦使用受权非特权身份。非特权账户内不提供强进程隔离，发布验签不能消除同账户文件被篡改的风险。

## 3. 启动、接管和停止

### 3.1 启动入口

默认由 Ewe 或显式 CLI 按需启动，支持手动前台运行。系统自启动为可选后续能力，使用 systemd、launchd 或 Windows 服务管理器，不再增加一个守护进程。`supervisor enable/disable` 指注册或取消 OS 自启动，区别于 Cloud、Worker 的配置开关。只读查询不得隐式启动全部服务。

```bash
sheepcote supervisor start
sheepcote supervisor status
sheepcote supervisor restart
sheepcote supervisor stop
sheepcote cloud status
sheepcote worker start
sheepcote worker disable --now    # 用户级安装
sheepcote update --check
sheepcote update
sheepcote update --version 1.3.0
sheepcote update --file ./sheepcote-1.3.0.tar.gz
sheepcote update status
sheepcote update rollback
```

1. 启动方经 Launcher 连接或启动 Supervisor。OS 已托管时由 OS 启动，不能绕过它再拉一个。进程先获取 `supervisor.lock`，再绑定管理端点；并发启动的其他调用方等待就绪或报告冲突。
2. 校验配置及 `state.json`，清点现有进程和锁。若有 `update.json`，先按 §7 恢复，不能先根据 `enabled` 启动业务进程。恢复受阻时仅提供状态、诊断和明确授权的恢复操作。
3. 无更新事务时先接管存活进程。冷启动按 `enabled` 先启动 Cloud，再启动 Worker。缺少 Cloud 凭据或 Cloud 故障不能阻止 Worker 离线运行。**不因 Supervisor 重启而终止已接管的健康进程。** 成功接管本身不是一次 `stop/start`；对缺失的服务按配置补齐，不恢复上一个 Supervisor 的临时停止意图。
4. 受管 Worker 启动时主动恢复已有 Holder，不能因没连 Cloud 而跳过。Holder 不存在是正常情况，不创建也不阻碍 Worker 就绪。Worker 不反向拉起 Supervisor。

### 3.2 无注册的已有进程接管

Cloud、Worker、Holder **自行**持有各自独占锁并原子写入 `<service>.json` 运行记录，退出时只清理自身代次的记录，锁句柄不传给后代。临时记录不是配置来源。按角色分开本地业务端点，即使目录可配置也不得发生冲突。

```json
{"service":"worker","pid":18236,"started_at_ms":1790000000123,"generation":"g-42","version":"1.3.0","managed":true}
```

| 观察结果 | 动作 |
| --- | --- |
| 锁空闲，旧进程和端点均已确认不存在 | 清除陈旧记录；按意图启动服务，Holder 等待 `holder.ensure`。 |
| 锁占用，记录匹配 | 校验真实 OS 进程身份、启动时间、服务账户、可执行文件与代次。Cloud/Worker 再通过本地 `system.status` 校验角色、版本和代次。 |
| Holder 锁占用 | 只验证锁、运行记录与 OS 身份，不发 PTY `Hello`，不抢占 Worker 连接。 |
| 身份不符、直接启动的非受管服务、记录缺失或无法证明所有权 | 启动中的服务允许短暂就绪等待；仍有歧义则返回 `ownership_conflict`，不抢锁、不删除活动端点、不重复启动、不盲杀。 |

PID 和记录里的 `managed` 字段都不能单独证明身份。接管成功后使用系统支持的进程退出通知；非原始父进程不能假设可 `waitpid` 回收或取得退出码。终止前再次校验身份。旧代次的回调、断连、定时器及迟到响应不得改变新代次状态。Supervisor 私有连接断开**不触发业务进程退出**，不要求各服务主动反复注册。

### 3.3 停机语义

| 操作 | Cloud / Worker | Holder / PTY |
| --- | --- | --- |
| `worker stop` 或 `cloud stop` | 只排空并停止指定服务，取消其自动拉起。 | 不连带停止。 |
| `supervisor stop`、SIGTERM、Ctrl+C、`systemctl stop` | `Stop`：停止新业务、协调排空，再停 Worker 和 Cloud，最后退出监管者。 | 保活，最后一个 PTY 退出后遵循 5 分钟空闲策略。 |
| `supervisor restart` | `Restart`：仅更换监管者，新进程接管现存服务。 | 保持。 |
| Updater 协调的监管者替换 | `Upgrade`：业务继续运行，不触发业务排空。 | 保持。 |
| Supervisor 崩溃 | 服务继续运行，等待 OS 或下次按需启动恢复监管。 | 保持。 |
| `systemctl restart sheepcote` | 普通 stop 后重新 start，Cloud、Worker 按 `enabled` 恢复；不同于 CLI 仅重启监管者。 | 保持。 |
| OS 关机 | 尽力有界排空，报告未完成操作，最终由 OS 结束进程。 | 不承诺跨机器重启保活。 |

退出意图由明确的管理命令设置，仅在本轮有效；不得猜测 SIGTERM 是热更新。正常停止不能把未完成任务标记为成功。计划更新排空超时按 §7 撤销，不套用系统关机的强制终止行为。服务进程组及 Windows Job Object 不得因监管者句柄关闭而连带终止其他服务或 Holder；Holder 仍负责自己的 PTY 树。

### 3.4 Linux systemd

系统级示例，使用单个 Unit，不拆分额外 Service 或 Scope：

```ini
[Unit]
Description=Sheepcote Supervisor
After=network.target

[Service]
Type=simple
User=sheepcote
Group=sheepcote
ExecStart=/usr/local/bin/sheepcote --config /etc/sheepcote/sheepcote.toml supervisor start
Restart=on-failure
RestartSec=5s
KillMode=process
RuntimeDirectory=sheepcote
RuntimeDirectoryMode=0700
RuntimeDirectoryPreserve=yes
StateDirectory=sheepcote
CacheDirectory=sheepcote
LogsDirectory=sheepcote

[Install]
WantedBy=multi-user.target
```

`KillMode=process` 是为保留独立业务进程作出的取舍，不保证监管者失效时整个控制组被清理。`RuntimeDirectoryPreserve=yes` 避免主动停止后删除存活 Holder 的锁与 socket。不能由 Supervisor 整目录清空 `/run/sheepcote`。部署需验证管理器的停机期限与排空期限匹配，异常中断后按 §3.2 核实遗留进程。

CLI 仅重启监管者时，systemd 必须继续跟踪正确的主进程。优先让 Updater 协调已验证目标，Unix 由前台 Supervisor 原位 `exec`，保留主 PID；不可让 Updater 私自派生一个脱离 systemd 的替代主进程。原位替换失败保留旧进程并报告失败，无法保持监管归属的平台须交由宿主协调，禁止双重拉起。

## 4. 通信与业务边界

| 方向 | 传输与方法 | 约束 |
| --- | --- | --- |
| CLI / Ewe / Worker / Updater → Supervisor | 独立 `supervisor.sock` 或 `\\.\pipe\sheepcote-supervisor`，LocalTransport + JSON-RPC 2.0 NDJSON。 | 不监听网络端口，不实现 Framed 多路复用；单条上限 64 KiB。 |
| Supervisor → Cloud / Worker | 各自本地 OpenRPC，复用 `system.ping`、`system.status`、`system.reload`；新增 `system.drain`、`system.resume`、`system.shutdown`。 | 不加下划线前缀，不另建心跳或生命周期协议。新增控制方法只允许经校验的本机 Supervisor 调用。 |
| Worker → Holder | `sheepcote_runtime::holder::protocol`，保留现有 PTY v1 帧、单活动客户端、4 MiB 上限与偏移恢复机制。 | 只传终端操作和输出；不能把 PTY 握手用作状态探针。 |
| Worker ↔ Cloud | 本地 Standalone 注册或原有远端反向隧道，复用帧化业务会话与 `CloudRelay`。 | 业务路由不得透传 Supervisor 管理请求。 |

### 4.1 管理操作和身份

- `supervisor.status/stop/restart`，`service.status/start/stop/restart`，`holder.ensure`，`update.check/start/status/rollback`。持久化开关由有权限的配置编辑方处理，不通过服务接口绕过文件权限。`holder.ensure` 只接受受管 Worker 的请求，服务端合并并发启动。
- 本地端点沿用 Unix `0700` 目录、`0600` socket 或 Windows 当前用户 DACL。对控制方法额外核对对端进程身份和当前监管代次；不能仅依靠 `local_admin`、方法名、请求中自报的 PID 或 `machine_id`。无法验证时拒绝操作。HTTP、SSH、WebSocket、普通 Agent 或 Ewe 业务连接均不可直接执行生命周期方法。
- 只接受固定的操作和服务枚举。Updater 只可交付已登记的暂存构件和当前操作进度，不得提供任意待执行路径、Shell 或环境覆盖。管理请求不允许借本地文件更新入口读取任意服务账户文件。
- 变化操作使用 `operation_id`；同一 ID 和参数的重试返回已记录结果，参数不同拒绝。单机同一时刻只有一个更新事务，冲突操作返回 `busy` 与操作 ID。RPC `id` 只关联一次请求。长操作返回受理状态，断开 CLI 不取消事务。

```json
{"jsonrpc":"2.0","id":7,"method":"update.start","params":{"operation_id":"op-42","version":"1.3.0"}}
```

```json
{"jsonrpc":"2.0","id":7,"result":{"accepted":true,"operation_id":"op-42","phase":"preparing"}}
```

`supervisor.status` 区分 `enabled`、本轮运行意图、实际运行状态、PID、代次、实际版本与统一 `current`。另报就绪、降级、上次探活时间、重启预算、下次重试、待更新版本和安全摘要。日志记录变更发起者、版本摘要、代次、时间、结果和回滚原因，不记录密钥、令牌、环境、原始命令行、用户输入或终端内容。

### 4.2 Standalone 和 Ewe

- 以经过本机身份校验的独立注册连接取代 [进程内挂载](../../crates/sheepcote-runtime/src/services/router.rs)。Cloud 为本机受管 Worker 保留 `machine_id=local`；双方核对受管身份和代次，协商能力后走现有路由和授权。外部节点不得抢占 `local`，旧连接关闭不得注销新连接。不额外建立一条面向自身的网络隧道。
- 分别报告进程健康和 `local` 路由就绪。Cloud 缺席时 Worker 可离线运行；Worker 缺席时 Cloud 仍服务远端节点。两者同时运行时重新注册和对账终端、Agent 会话及能力。不能因对方离线而互相触发重启。
- Ewe 需要本地节点时只确保 Supervisor 运行，按用户意图请求 Worker 启动，随后连接其业务端点；不得绕过用户的停止决定静默拉起。只连接远端 Cloud 时不启动本地 Cloud。关闭窗口不停止节点。更新后重连并重新订阅，明确报告不可恢复的流；不自动重发有副作用的请求。参见 [Ewe 集成基线](cloud_worker_ewe_architecture_design.md)。

## 5. 保活策略

### 5.1 Cloud 与 Worker

只有期望运行的 Cloud、Worker 采用 `Always`。未预期退出码 0 和非零退出一样处理。手动停止、排空、计划替换、回滚、监管者交接不消耗故障预算。每个服务独立管理状态和计时器。

| 项目 | 固定规则 |
| --- | --- |
| 启动 | `starting` 最长 30 秒，校验本地 `system.status` 的身份、就绪和必要组件，再确认业务循环响应。显式数据迁移独立处理，不因普通超时杀死迁移进程。 |
| 日常监控 | OS 事件立即感知退出，不轮询 PID。健康状态每 60 秒一次 `system.ping`，单次超时 5 秒；失败改为每 10 秒复检，连续 3 次才判定假死。成功一次清零连续探测失败并恢复低频。 |
| 异常处理 | 核验归属后请求优雅退出，默认等待 15 秒；仅在确认目标、授权和存储安全时兜底终止。未确认旧进程退出或服务锁释放前禁止启动替代进程。 |
| 退避 | 1、2、4、8、16、30 秒封顶；连续健康 60 秒重置退避级别。每次失败只记一次，不重复统计探测和随后退出回调。 |
| 熔断 | 滚动 5 分钟内第 10 次失败即熔断，15 分钟后只试启动一次，失败再等 15 分钟；手动 `restart` 可提前解除。近期失败记录不能因监管者重启而被无意清空。 |
| 不可重试 | 配置错误、锁冲突、版本或数据格式不兼容等明确错误直接报告 `failed`，修复后人工重试，不进入自动半开重试。 |

`system.status` 用于启动、接管、更新验证和异常诊断，不与每次日常 `ping` 捆绑。探测应经过真实服务循环，不能仅证明某个心跳线程还活着。计时采用单调时钟，停止或代次变化时作废旧定时器。观察期按 §7 临时提高探测频率。

- **Worker 就绪**：配置、沙箱、本地 RPC 和持久化会话库可用；如已有 Holder，报告清点和恢复结果。区分无 Holder、无终端及已有终端恢复失败。Holder 未运行或外网不可达均不构成 Worker 假死。
- **Cloud 就绪**：存储线程和必要读写检查通过，身份、密钥及所配置的本地、HTTP(S)、SSH 和兼容监听器正常。监听任务退出不能只写日志后仍报告健康。无在线节点不算异常。

### 5.2 Holder：只在有需求时启动

1. 首次 `terminal.run` 需要 PTY 时，Worker 通过 `holder.ensure` 请求 Supervisor 确保 Holder 运行。Supervisor 先校验已有进程，合并并发启动并等待端点就绪；只有 Worker 与 Holder 建立业务握手。监管者暂不可用时可继续使用现有连接，不可绕过监管另起 Holder。
2. Holder 在存活 PTY 数量为零时启动一次性 **5 分钟**计时器，包括启动后尚未成功创建终端的情形。用户断开或 Worker 停止不是 PTY 退出。接受新建时取消计时，最后一个子进程退出后重新计时。
3. 超时时原子复查活跃会话和正在创建的请求。确认空闲才停止接受新建，完成可交付的退出通知并释放端点和锁。与退出并发的请求，只有确认未创建时才能重新 `ensure` 后重试；结果未知时先按终端 ID 对账，不能重复创建 Shell。
4. Supervisor 对 Holder **仅监控进程存活**。空闲退出不重启；崩溃记录诊断，等待下次实际需求。业务超时由 Worker 报告，禁止因超时自动强杀、重启 Holder 或自动重建已退出的 Shell。Holder 自身崩溃可能丢失已有 PTY，不能承诺恢复同一个进程。
5. Holder 跨版本继续工作时，新建会话也使用现有 Holder，不运行第二个版本。自然退出后下次从统一 `current` 启动。若首次启动失败且能证明尚未创建 PTY，可在协议兼容时临时使用已验证的旧构件，显式报告降级，不建立独立版本指针。

## 6. 发现更新与验证发布物

### 6.1 调度

| `update.mode` | 行为 |
| --- | --- |
| `manual` | 无后台检查、下载或安装；用户显式操作。 |
| `notify`（默认） | 定时检查，记录新版本并通知 Ewe / CLI，不主动下载或安装。 |
| `auto` | 定时检查、下载并验证，在符合条件时自动安装。 |

- `check_interval` 默认 `24h`，支持 `30m`、`6h`、`7d` 等时长，最小 30 分钟。持久化最近检查时间，重启或多次打开 Ewe 不重复检查。手动检查不受此限。外部网络失败不影响业务，不高频重试。
- 可选 `maintenance_window = "23:00-05:00"`，按本机时间支持跨午夜。只限制自动安装的开始，不限制下载，不中断已开始的事务。未配置时满足安全条件即可安装。窗口外已准备好的更新等待最近窗口；排空失败等延期则等下一个检查周期再评估，仍须遵守窗口。不新增独立重试周期、Cron 或业务事件订阅。
- 手动安装可指定稳定版本，或使用包含签名清单的本地离线包，不受维护时间限制，但不能绕过排空、签名、兼容性或数据安全检查。保留有效缓存，不重复下载。签名错误、已回滚的相同构件等按版本和摘要记录，禁止自动反复安装；运行中的旧 Holder 不兼容属于可等待条件，退出后再评估。

### 6.2 更新职责与验签

Supervisor 是日常更新的唯一事务编排者。它调度临时 Updater 查询官方 GitHub Releases、获取指定平台构件、验证并安全解压到指定暂存目录。无自定义更新源，不新增更新服务器。Updater 完成获取后退出，不负责业务切换；Supervisor 不直接下载、不解析压缩包，不因更新初始化网络服务。

发布物示例（摘要为占位值）：

```json
{
  "version": "1.3.0",
  "key_id": "release-01",
  "min_supervisor_version": "1.0.0",
  "holder_protocol_version": 1,
  "artifacts": [
    {
      "target": "aarch64-unknown-linux-gnu",
      "file": "sheepcote-linux-aarch64.tar.gz",
      "size": 12582912,
      "sha256": "<archive-sha256>",
      "runtime_sha256": "<runtime-sha256>"
    }
  ]
}
```

1. [发布流水线](../../.github/workflows/release.yml) 生成 `manifest.json` 与分离的 `manifest.sig`。对清单**原始字节**做 Ed25519 签名，不重新序列化后验证。私钥不进入仓库或发布包；可信公钥内置，通过 `key_id` 选择，轮换先发布含新公钥的受信版本，再切换签名。未知密钥拒绝。
2. Updater 验证签名、发布版本、目标平台和架构、包长度及 SHA-256。限制解压后大小和成员路径，拒绝绝对路径、越界路径、链接逃逸及意外可执行文件。下载缓存不是可信版本库。离线包执行同样校验。
3. Supervisor 独立校验原始清单签名、候选 Runtime 摘要及文件身份；不能只相信 Updater 的成功标志。核对启动入口、监管接口、运行中的 Holder、业务协议、持久化格式、剩余空间和回滚资格。身份不明、签名失效或未经授权的降级直接拒绝。
4. 已验构件从同一文件系统的 `staging/` 原子发布到不可原地覆盖的版本目录。相同版本不同摘要不得覆盖。在执行前复核路径和文件。验证失败保持原版本运行，无普通配置开关跳过验证。
5. 当前 Supervisor 太旧时，若 `current` 已满足要求，提示先执行 `sheepcote supervisor restart`；否则需要受支持的中间版本或安装器维护，不自动执行未经验证的候选。新 Worker 必须兼容现有 Holder，旧监管者须能管理新服务，新监管者须能接管尚未退出的旧服务；无交集时整体延期。

## 7. 统一更新事务、回滚与恢复

### 7.1 业务更新顺序

```text
预检 → 排空 Cloud / Worker → 停 Worker → 停 Cloud → 指定候选路径
     → 按 enabled 启 Cloud → 启 Worker → 验证路由 → 观察 60 秒
     → 原子提交 current / previous → 清理事务和无引用旧版本
```

**运行中的 Supervisor 和 Holder 全程不替换。** “切换”指为本次启动选择候选路径，不是提前修改 Launcher 的 `current`。

1. **准备。** 锁定本机唯一更新事务，重新读取配置并记录指纹。参与排空的是实际运行的 Cloud、Worker，包括已 `disable` 但尚未停止的服务；候选启动集合取 `enabled=true`，不是更新前进程列表。提前显示哪些服务会被停用或重新启用。变更过程中配置被修改则重新验证，不能凭过期指纹提交。
2. **排空。** 两端协调 `system.drain`，先关闭新任务入口，保留既有审批、取消、结果回传和控制通道。报告活动数及阻塞原因。`drain_timeout` 默认 `5m`。任一方超时或拒绝，在停止任一业务进程前对已排空的服务执行 `system.resume`，确认恢复，保留候选并延期。不得自动强制中断任务。
3. **停止。** 双方均已排空后先 `system.shutdown` Worker，再停 Cloud。先落盘意图，再执行；等待退出、服务锁、端点和数据库句柄释放。无法确认旧服务已退出时不并行启动。旧进程已经退出则不能只靠 `resume` 恢复，需进入回滚判定。
4. **试运行。** 根据统一配置先启动候选 Cloud，再启动候选 Worker，跳过未启用项。启用双方时验证 `local` 注册、路由与存量终端恢复。没有启用的业务服务时不为验收擅自启动它们；仍需完成构件、配置和持久化兼容性校验，报告本次未验证的服务。
5. **稳定观察。** 所有参与服务就绪后允许恢复业务，固定连续健康 60 秒。每 10 秒探测，单次超时 5 秒；瞬时失败打断连续健康计时，连续 3 次失败或任一候选异常退出转整体回滚，不触发普通 `Always` 重启。观察结束必须最后一次探测通过。监管者和原 Holder 不被当作本次候选。
6. **提交。** 在 `committing` 阶段一次原子写入 `previous=原 current`、`current=候选`。确认持久化后标记完成，恢复日常 60 秒探测并记录审计。只有此时 CLI 和新启动的 Holder 才默认选新版。切换与观察中若需首次启动 Holder，使用已提交版本；预检须覆盖此组合，不能为候选提前切换 `current`。
7. **清理。** 固定保留上一个成功版本。任何仍被 Supervisor、Holder、Cloud、Worker、CLI、Updater 或未完成事务引用的构件均不删除。旧 Holder 或老 Supervisor 可跨越多个版本，确认最后引用释放后才回收；无法证明无引用时延期清理。不得删除业务数据。

### 7.2 业务排空和数据安全

| 资源 | 处理与恢复要求 |
| --- | --- |
| Agent / MCP | 阻止新回合及排队任务派发。已受理任务须完成、明确取消或阻止切换；未决审批不默认通过。Agent、MCP 不由 Holder 托管。Worker 异常退出不伪造任务成功或承诺原回合可重接。 |
| 命令、文件和流 | 禁止新命令、新传输，等待已受理命令及文件写入、上传、下载完成；未提交内容按原协议清理。不可盲目重放命令、写入或审批。 |
| 交互式 PTY | 活跃 PTY 不阻塞兼容更新。Holder 继续持有句柄及每终端默认 2 MiB 的原始输出环形缓冲。Worker 停止不发 `Kill`，重连按终端 ID 复核所有权，身份不明禁止输入。 |
| VT 和连接 | 复用 [TerminalService](../../crates/sheepcote-runtime/src/services/terminal.rs) 的 `ListActive`、`AttachFromOffset`、重放水位和自动答复抑制。缓冲溢出显式报告 `StreamGap` 并请求重绘。终端观察者重新连接，不重放按键。 |
| Cloud | 排空写入来源和后台任务，等待 Group Commit，关闭 [StorageHandle](../../crates/sheepcote-storage/src/actor.rs) 及监听器。通知维护后断开持久连接，空闲长连接不无限阻塞。重建 SSH、WebSocket、SSE、隧道、注册和路由；不重启远端健康 Worker。 |

**二进制回滚不能代替数据恢复。** `state.redb`、引用的 `blobs/`、[worker_sessions.redb](../../crates/sheepcote-runtime/src/local_sessions.rs) 和配置都必须满足旧版重新打开及读写要求。受管 Worker 遇到数据库锁冲突必须拒绝就绪，不能退回临时内存库。

- 在停机前获取只读兼容性判定，不通过试启动候选来检查。[现有迁移逻辑](../../crates/sheepcote-storage/src/migrations.rs) 在打开时就可能升级 schema，且拒绝用旧版打开更高版本。仅新增表也不等于可降级。
- 观察期允许产生新写入。无人值守切换要求旧版能够处理这些写入，且候选与回滚版本均可连接实际运行的 Holder。用副本验证升级、写入和降级，不能仅凭版本号判断。
- 不兼容或不可逆迁移需另行维护、明确确认、写入静止后的数据库和 Blob 一致性备份及恢复验证。`.pre-vN.bak` 不等于完整恢复点。禁止自动用旧备份覆盖最新业务数据、创建空库或循环尝试不兼容版本。

### 7.3 整体回滚和断电恢复

在提交前任一参与服务启动失败、稳定期崩溃或达到健康失败阈值，**只要数据安全允许，整体恢复本次切换前的已确认版本**，不能只回滚失败组件。确认候选写入已停止并按业务约束排空；无法安全停止或无法证明数据兼容时进入 `recovery_required`。先停 Worker 再停 Cloud，按重新读取的 `enabled` 用旧版先启 Cloud 再启 Worker，验证就绪。保留旧监管者和运行中的 Holder。自动回滚最多一次，失败保留现场、构件及诊断，禁止来回切换。已提交版本的手动回滚也须执行同等预检、排空和观察。

`state.json` 与 `update.json` 分别采用同目录临时文件、落盘、原子替换和平台等价的目录同步。二者不是一次跨文件原子写入。Supervisor 单写活动事务，在关键动作前记意图、完成后记结果，记录新旧监管者均可读取。示例：

```json
{
  "operation_id":"op-42",
  "from":"1.2.0",
  "to":"1.3.0",
  "phase":"observing",
  "artifact_sha256":"<runtime-sha256>",
  "started_at_ms":1790000000123,
  "config_digest":"<config-sha256>",
  "rollback_attempted":false
}
```

记录必要的分步完成标记、参与代次和兼容性结论；恢复时以锁、实际进程版本和真实存储格式重新验证，不能只相信上次记录。Launcher 始终只读 `current`，即使启动的是旧 Supervisor，也必须先处理未完成事务。

| 持久化阶段 | Supervisor 恢复动作 |
| --- | --- |
| `preparing` | 不改 `current`，清理不完整暂存；完整、有效的构件可留作重试。 |
| `draining` | 旧服务仍在则 `resume`；确认未切换后撤销更新。 |
| `stopping` | 清点已停和仍存活的进程，确认无候选写入及锁冲突后安全恢复旧版。 |
| `starting` / `observing` | 未提交，不把存活等同成功。核实候选及其写入，优先执行安全整体回滚。 |
| `committing` | 若 `current=to` 且摘要相符，则补完提交；若仍为 `from` 则按未提交恢复。其他状态拒绝猜测。 |
| `rolling_back` | 按已完成步骤及真实代次继续同一次回滚，禁止重复停启已恢复服务或再次发起回滚。 |
| `completed` / `rolled_back` | 校验 `current`、记录结果和失败摘要，删除活动事务，保留审计记录。 |
| `recovery_required` / 未知或损坏的事务 | 仅允许查询、诊断及人工恢复，不自动开库或更改版本。若 `state.json` 自身损坏，Launcher 按 §2.2 直接报错。 |

### 7.4 Supervisor 自身替换

日常更新不接管监管者。需要立即生效时执行 `sheepcote supervisor restart`，由临时 Updater 协调释放或交接唯一监管权，使用已提交的 `current` 启动新 Supervisor，核对接管结果。替换和业务更新互斥；Cloud、Worker 与 Holder 继续运行。系统服务场景遵守 §3.4 的主进程归属。

若新监管者启动或接管失败，Updater 在核实旧运行路径、进程身份和监管协议兼容后，最多尝试一次恢复原监管进程。**这不是业务版本回滚**，不得擅改 `current`、重启未参与切换的业务或另存永久 Supervisor 版本。恢复失败报告人工维护；机器重启仍按 `current` 选版。没有正在运行的 Supervisor 时不需要 Updater 交接。

## 8. 一次性切换与实施顺序（OQ-50 A）

**兼容性取舍：允许更换 CLI、Rust API、安装布局和启动协议，不为旧 Ewe、旧脚本或旧 Worker 保留运行分支。允许接口不兼容不等于允许丢失数据。** 为新架构内的常规升级，仍必须遵守旧运行进程与新构件之间的兼容性检查。

1. **同批交付。** 更新 [Workspace](../../Cargo.toml)、[CLI 分派](../../src/cli/mod.rs)、[配置解析](../../src/cli/config.rs)、安装器、[CI](../../.github/workflows/ci.yml)、发布流水线和 Ewe。在 `crates/sheepcote-runtime/src/supervisor/` 实现监管逻辑，根包通过 CLI 调用库入口。将 `crates/sheepcote-holder/src/` 迁入 `crates/sheepcote-runtime/src/holder/`，将原库入口 `lib.rs` 改为 `mod.rs`，同步移除旧 Workspace 成员、依赖和锁文件条目。使用 `cargo build -p sheepcote --bins` 构建根包的两个目标；集成测试不再把 `target/debug/sheepcote` 当成完整业务程序。安装测试走真实 Launcher，业务测试可直接指定 Runtime。
2. **移除旧入口。** 删除 `sheepcote core` 旧启动方式、`cloud --with-local-worker` 和 [Cloud 内嵌 Worker](../../src/cli/cloud.rs) 分支；管理命令与 Runtime 内部执行入口明确分离。`holder` 保留为 Supervisor 调用的内部角色，不继续提供旧 Worker 自动拉起模式。移除 `sheepcote_runtime::holder::client::HolderClient` 的自动拉起及自定义启动器、仅为旧调用方保留的转发接口和别名。Ewe 移除 `--internal-worker`、`--internal-holder` 和旧进程清理逻辑，只使用新 Launcher 与管理端点。无 `legacy` 开关、旧二进制回退或双启动器。
3. **首次部署维护窗口。** 明确列出旧 Cloud、Worker、Holder、服务管理器、自启动项及现有目录。停止旧启动器，完成或取消在途任务，停止旧业务服务。仍有活跃 PTY 时延期，等用户自然结束或另行明确处理；不能通过握手抢占旧 Holder，也不能为迁移静默杀掉 Shell。确认旧进程已退出、端点和锁已释放。首次切换不承诺跨架构实时接管。
4. **保留数据。** 备份并校验配置、Cloud 数据库和 Blob、Worker 会话库、SSH 密钥和节点凭据；显式映射原目录或由管理员完成迁移。校验服务账户权限和存储格式，不自动移动、覆盖或删除原数据。迁移失败保留现场并停止，不能在默认目录创建空库后宣称成功。
5. **启用新架构。** 安装可信 Launcher 和首个已验证的 Runtime，原子初始化 `state.json`，配置 `enabled`，启动 Supervisor，再启用可选 OS 自启动。验证业务数据、身份、端点和 Ewe 连接，确认无第二套启动链。首装失败由安装器或人工恢复，不把旧布局注册为自动回滚版本。

## 9. 验收门槛

沿用 [终端恢复测试](../../tests/holder_recovery.rs)、[运行时覆盖测试](../../crates/sheepcote-runtime/tests/runtime_coverage.rs) 和 [跨传输测试](../../tests/parity_suite.rs) 的场景，重写其启动夹具。时间相关规则用受控时钟测试；进程、文件锁、端点和服务管理器必须做真实进程验证。

| 场景 | 通过条件 |
| --- | --- |
| 构建根包两个目标，并对 `supervisor`、`cloud`、`worker`、`holder` 逐一执行 `cargo check -p sheepcote-runtime --lib --no-default-features --features <角色>` | 两个入口与 §1.1 一致；四个单特性构建分别通过，依赖树符合隔离表。Worker 可调用 `holder.ensure`，不要求启用 `supervisor` 服务端。 |
| 新安装，四组 `enabled`，Ewe / CLI 同时启动 | 只有一个 Supervisor，每种服务最多一个，未请求终端时无新 Holder；无内嵌 Worker。 |
| `stop`、`disable`、`--now`，随后业务更新、回滚、冷启动 | 运行意图与持久化配置分离，更新和回滚只根据最新 `enabled` 启动；系统级不提权写配置。 |
| Launcher 路径异常、指针损坏、缺文件、用户级与系统级混用 | 明确报错，不扫描历史、不跨模式回退、不以 root 执行可写 Runtime。 |
| Supervisor 崩溃或 CLI 仅重启监管者 | 存活的业务和 Holder PID 不变，代次正确，失效记录及 PID 复用不会误接管；无额外 PTY 握手。 |
| 真实 systemd 下 `stop`、`restart`、主进程崩溃 | 区分节点停启和监管者交接，Holder、锁及 socket 存活；新主进程归属正确，无重复拉起。 |
| Worker 或 Cloud 意外正常退出、进程假死、网络离线 | 意外退出立即感知；`ping` 按 60/10 秒规则复检，3 次失败才重启；外网故障不触发重启。 |
| 一方反复失败，另一方健康 | 单独退避；5 分钟第 10 次熔断，15 分钟只试一次；确定性错误不反复尝试。 |
| 首次建终端并发、无人连接的 Shell、空闲边界同时创建 | 只启动一个 Holder；仍有 Shell 不退出；连续空闲 5 分钟才退出；不重复创建、不自动拉起空闲 Holder。 |
| Holder 崩溃、业务超时、跨多次版本更新 | 不因超时强杀；崩溃后按需启动；存活时保留旧构件，无协议交集则延期。 |
| 更新时终端持续输出超过 2 MiB | Shell PID 不变，显式 `StreamGap` 并重绘，不重放按键、命令或自动答复。 |
| 待审批、在途传输、排空中另一端失败 | 允许已有审批和收尾；超时两端恢复接单，不强制更新；下一检查周期再试。 |
| 自动模式、跨午夜窗口、重启、手动更新 | 不重复查询或下载，窗口只限制自动安装开始；`manual` 无后台请求；手动操作不能跳过安全检查。 |
| 篡改清单、未知密钥、错误平台、路径逃逸、磁盘不足 | 排空前拒绝，原服务与版本指针不变；离线包同样拒绝。 |
| 候选观察中失败、回滚再失败 | 60 秒前不提交；兼容时整体回滚一次，否则 `recovery_required`。不改运行中 Holder 及监管者。 |
| 在每个事务阶段断电或终止监管者 | 依据 `current`、事务阶段和实际进程恢复，不重复切换、不双写、不自动覆盖新数据。 |
| Cloud schema 升级、Blob 引用、新写入、旧版本拒绝开库 | 未验证可逆时不自动切换或回滚；维护备份可以验证恢复。 |
| Standalone、远端 Worker 重接、Ewe 关闭后重开 | `local` 只注册一次，权限不扩大；业务连接可重建，不把不可恢复回合标为成功。 |
| 首次迁移时发现旧 Holder 活跃、旧 Ewe 或旧服务仍在拉起 | 中止切换并给出维护指引，不自动清理业务数据，不并行运行新旧链路。 |

Linux、macOS、Windows 分别验收 Launcher 参数与退出码、接管非子进程、停止进程树、更新时文件占用及 PTY 保活。交叉编译不能替代 Windows ConPTY、命名管道及真实系统服务测试。

## 10. 决议索引

以下按最后一次确认归并。发生过选项重编号的事项以最后确认的**语义**为准，不叠加已被替代的方案。

| 编号 | 结论 | 章节 |
| --- | --- | --- |
| OQ-01 | 仅留有选择 C 的记录，缺少问题和选项原文；不据此推导额外约束。 | — |
| OQ-02 A、03 C、04 B、05 C | 单机唯一、按需启动与可选 OS 自启动、独立 `enabled`、区分临时启停和持久开关。 | §1–3 |
| OQ-06 B、07 B、08 A、09 A | Always、低频 RPC、无下划线的生命周期方法、异常后接管存活服务。 | §3–5 |
| OQ-10 B、11 C、12 B、13 A、14 A | 独立 Holder、按需拉起、空闲 5 分钟、只监控进程、自然退出后更新。 | §5.2 |
| OQ-15 B、16 修订、17 B、18 修订 C | 临时 Updater、统一 Runtime 版本、Holder 延迟生效、Supervisor 编排。 | §1、6–7 |
| OQ-19 B、20 C、21 C、22 B、23 A | GitHub / 离线、可配频率、可选维护窗口、限时排空、下一周期重试。 | §6–7 |
| OQ-24 A、25 A、26 B、27 A、28 C | 保留前版、安全整体回滚、观察 60 秒、重读配置、统一停启。 | §7 |
| OQ-29 修订、30 C、31 D（命名 C）、32 A | 监管者不随业务强制更新；根包 `src/launcher.rs` 和 `src/runtime.rs` 分别构建 `sheepcote` 与 `sheepcote-runtime`；Launcher 人工更新。 | §1–2、7.4 |
| OQ-33 C、34 A、35 A、36 A、37 A | 平台标准目录、固定解析、异常即报错、统一配置、区分系统级和用户级。 | §2 |
| OQ-38 A、39 A、40 B、41 A、42 A | 管理员持有配置，服务账户管理 Runtime，系统级人工编辑，真实路径识别，`KillMode=process`。 | §2–3 |
| OQ-43 C、44 A、45 A、46 B、47 C | 停节点保留 Holder、显式意图、本地 JSON-RPC、锁和运行记录接管、熔断后试运行。 | §3–5 |
| OQ-48 B、49 B、50 A | Ed25519 + SHA-256、轻量更新事务、初始开发阶段一次性不兼容切换。 | §6–9 |
