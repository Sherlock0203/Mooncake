# Store UB 端口状态哨兵设计（sysfs 快照 + xalarm link 事件订阅）

- 状态：设计稿 v1.1（2026-12-08）；**S1+S2+S3 已实现并通过测试**
  （`ub_port_watcher_test` 15 用例 + `real_client_ub_port_watcher_test` 4 用例，
  相邻回归 `health_check_test` 通过），S4（真机验证）待做
- 基线提交：`reliable_dev_p1` @ `7166976d`（当前工作树）
- 范围：`mooncake-store` **客户端（`RealClient`，存储节点进程）**
- 前置决策：**远端 `Sherlock0203/reliable_dev_p1` 上的 P1 `UbPortMonitor` 方案废弃，不再合入**
  （用户决策，2026-12-08）。本设计是独立的新组件，不复用其代码；TENT UB 数据路径零改动。
- v1.1 修订（2026-12-08）：集成对象由 `mooncake_master` 改为 **client（`RealClient`）**。
  用户澄清：「存储节点才是 store」——真正持有数据、走 UB 传数据的是存储节点上的
  store client 进程，哨兵应随它启动/退出。

## 0. 需求与目标

**需求原文**：store 启动时获取 UB 口状态，随后订阅事件，每 3 秒在日志中打印 UB 口状态。

拆解为三个能力：

| # | 能力 | 实现手段 |
|---|---|---|
| G1 | 启动时获取本机全部 UB 物理口的链路状态快照 | 扫描 sysfs `/sys/bus/ub/devices/<uent>/port<N>/linkup` |
| G2 | 运行期实时感知 link up/down | 订阅 xalarmd 的 `ALARM_LINK_EVENT`（1016），`xalarm_register_event` + `xalarm_get_event` |
| G3 | 每 3 秒在日志打印 UB 口状态 | 专用 tick 线程：周期 sysfs 对账（兜底丢事件）+ 打印状态日志 |

**非目标（v1 明确不做）**：

- 不驱动故障链（不调 `UbContext::markUnavailable()` / `EndpointStore::retireLocalDevice()`），
  不做恢复决策，不干预数据路径。纯观测组件。
- 不做 etcd 上报（原 P2 范畴）。
- 不改 TENT / URMA / 内核任何代码。
- 不覆盖 `mooncake_master`（v1 只集成进 client `RealClient`；组件本身进程无关、可复用，见 §12 扩展点）。

**与仓内约定的关系**：工作区 AGENTS.md §5「不要新造口状态抽象」约束的是 TENT UB
数据路径的故障/恢复链路；本组件是 store 侧观测面，不进入数据路径决策，不构成冲突。
v1 之后若要联动故障链，必须走既有 `markUnavailable` 链路，不得另起抽象（见 §12 扩展点）。

## 1. 事实基线（全部逐行核实，勿重复考证）

### 1.1 内核侧（`kernel/` @ OLK-6.6，只读参考）

| 事实 | 证据 |
|---|---|
| link 事件源：`ub_notify_share_port(port, UB_PORT_EVENT_LINK_DOWN/UP)`，由管理消息驱动（`ublc_link_down_handle` / `hi_vdm_link_down_handle`）；**up 与 down 都会通知** | `drivers/ub/ubus/link.c:329`（up）、`:424`（down）；`ubus/port.c:713` 扇出 |
| sentry 驱动挂在同一扇出上：`sentry_port_event_notify` → `link_event_handler(port_id, scna, event)`，受 `g_link_event_enable`（= `/proc/sentry_reporter/link_event`）门控 | `drivers/ub/sentry/sentry_local_reporter.c:640-690` |
| 事件中 `scna = ue->cna`（UBC 实体的 CNA），`port_id` = 物理口 index | `sentry_local_reporter.c:672-690`（`scna = ue->cna`） |
| `dcat_ub` 强写 linkup 寄存器**不触发任何事件**（寄存器只被读，无 write→notify 路径）；纯寄存器注入只能靠 sysfs 对账观测 | 工作区 AGENTS.md §4 已核实基线 |
| ubus 实体 sysfs 设备名 = `uent_num` 的 `%05x`（如 `00001`） | `drivers/ub/ubus/ubus_entity.c:228` |
| **port 目录只出现在 primary 实体**（`is_primary(uent)` 才 `ub_ports_add`）；`port<N>` 的 N = `port->index` | `ubus_entity.c:417-419`；`ubus/port.c:523` |
| 实体属性：`entity_idx`（0=primary）、`primary_cna`（`%#06x`，即 `uent->cna`，**与事件 scna 同源**）、`eid`、`guid`、`numa`、`mgmt_state` | `drivers/ub/ubus/sysfs.c:68-90, 321-328` |
| `linkup` 输出 `"Phy State: %u, DL State: %u\n"`；bit0=物理链路（`UB_PORT_LINK_STATE 0x1`）、bit1=数据链路（`UB_PORT_DL_STATE BIT(1)`）；虚拟口返回固定字符串 `"Virtual port does not have real link status"`；读失败返回 `-EIO` | `ubus/port.c:87-103`；`include/uapi/ub/ubus/ubus_regs.h:252-253` |
| 每次读 `linkup` 是一次同步 config 空间消息往返，**禁止高频轮询**（仓内基线 ≥100ms，通常 1s；本设计对账周期 3s） | `ubus/port.c:94`（`ub_port_read_byte`）；AGENTS.md §4 |

### 1.2 sysSentry / xalarm 侧（`sysSentry/` @ master `6f3f757`）

| 事实 | 证据 |
|---|---|
| 链路：内核 → `/dev/sentry_msg_helper`（88 字节定长、阻塞读、**单等待者，归 sysSentry 独占**）→ 插件 `sentry_msg_monitor` → `xalarm_report_event(1016, ...)` → xalarmd → 广播给所有订阅连接 | `sentryPlugins/sentry_msg_monitor/sentry_msg_monitor.c:657-726` |
| **1016 payload 不是 JSON**：`"%llu_{port_id:%u,scna:%u,event:%s}"`，event ∈ `up`/`down`，无空格 | `sentry_msg_monitor.c:361-373` |
| link 事件**无需 ACK**（只有 reboot/oom/panic/kernel_reboot 有 ack 回路；`timeout_time=ULLONG_MAX`，发完即忘） | `sentry_msg_monitor.c:787-795`；`sentry_local_reporter.c:657` |
| **订阅即自动开内核开关**：首个客户端 register 1016 → xalarmd 写 `on` 到 `/proc/sentry_reporter/link_event`（必要时自动 modprobe `sentry_reporter`）；最后一个订阅者断开 → 写 `off`（1016 不在 CRITICAL_EVENTS 保护名单）。**业务进程无需 root 手工开开关，也不碰 `/dev/sentry_msg_helper`** | `services/xalarm/xalarm_events.py:306-357`（引用计数）、`:64`（CRITICAL_EVENTS 只含 1007/1009） |
| 必须用**双向阻塞式** `xalarm_register_event`：注册时发 `{"action":"register_events","event_ids":[1016]}`（白名单含 1016）。**回调式 `xalarm_Register` 不发注册 JSON → 不会触发内核开关自动打开**，link 场景下是陷阱 | `libs/libxalarm/register_xalarm.c:610-651`（白名单）、`:259-292`（Register 无注册消息）；`xalarm_transfer.py:137-148`（无注册消息视为纯接收者） |
| `xalarm_get_event` **无限期阻塞调用线程**（`RecvAll` = 非阻塞 socket + 100ms usleep 轮询），无 timeout 参数，不能进 epoll/poll 循环 → 必须专用线程 | `register_xalarm.c:712-785`；`libsentry/c/io/io_utils.c:84-118`、`io_utils.h:14` |
| 断线错误码：`-ENOTCONN`/`-EBADF`/`-ECONNRESET` → unregister 后重新 register；收到 1128（sysSentry-down 广播）时 `xalarm_get_event` 返回 `-EBADF`。权威重连样例 = 插件 receiver_thread 的 `re_register` 循环 | `register_xalarm.c:740-762`；`sentry_msg_monitor.c:787-831` |
| xalarmd **广播给所有连接**，按 id 筛选在客户端 bitmap；服务端 `id_mask` 默认全开 | `xalarm_transfer.py:266-288`；`register_xalarm.c:763-768`；`xalarm_config.py:68` |
| **慢消费者被踢**：单帧（8216 字节定长 `struct alarm_info`）发送超时 0.1s 即断连 → 接收线程必须只做解析+更新，不做任何慢操作（sysfs 读、重日志落盘等） | `xalarm_transfer.py:40-59, 202-263` |
| 连接上限 100；xalarmd 由 systemd socket 激活（`xalarmd.socket`），socket 路径 `/var/run/xalarm/alarm`（STREAM）/ `/var/run/xalarm/report`（DGRAM） | `xalarm_transfer.py:29`；`xalarm_server.py:50-126`；`register_xalarm.c:32-34` |
| 事件**无持久化、无重放**：store 未连接期间的事件永久丢失；sysSentry 服务停止 → 广播 1128 + 清空开关状态 | `xalarm_server.py:186-204`；`xalarm_events.py:292-303` |
| 部署依赖：内核 sentry 驱动（版本 major=1/minor=7）+ sysSentry 服务 + `sentry_msg_monitor` 插件（`enabled=yes`、`onstart=yes`、`task_pre=modprobe sentry_reporter;...`）+ `xalarmd.socket` + `libxalarm`/`libxalarm-devel` | `config/tasks/sentry_msg_monitor.mod`；`sentry_msg_monitor.c:53-65` |

## 2. 总体架构

新组件 `UbPortWatcher`，落在 `mooncake-store/src/ub/ub_port_watcher.{h,cpp}`，
由 `RealClient` 实例持有（`setup_internal()` 成功尾部启动，teardown/析构停止，RAII）。
宿主进程 = 存储节点进程（独立 `real_client_main`，或经 pyclient/C API 嵌入的业务进程）。

```
存储节点进程（RealClient 宿主）
└── UbPortWatcher
    ├── 启动快照（主线程，一次性）
    │     扫描 /sys/bus/ub/devices/*/（entity_idx==0）
    │     读 primary_cna + port*/linkup → 建立端口表
    ├── xalarm 接收线程（可选，MC_UB_PORT_WATCH_XALARM=true 且编译/运行可用）
    │     xalarm_register_event({1016}) → 循环 xalarm_get_event（阻塞）
    │     解析 (scna, port_id, up/down) → 快速更新端口表 + 边沿日志
    │     down：立即生效；up：只置 pending，等 tick 确认
    │     断线 → unregister + 退避重注册
    └── tick 线程（周期 3s，可配）
          ① 对账：串行重读各端口 linkup，修正内存状态（兜底丢事件/纯寄存器注入）
          ② 确认 pending up：sysfs Phy/DL 均 1 才置 Up
          ③ 打印状态日志（汇总行 + 每端口行）
```

设计要点：

1. **事件是加速源，sysfs 是权威源**。xalarm 事件可丢（§1.2），3s 对账保证最终一致；
   启动快照与订阅之间的窗口期事件也由首次对账补齐。
2. **down 快、up 慢**：down 事件立即更新状态并打 WARNING（观测面无需"确认后才隔离"，
   但保留证据字段）；up 事件必须经 sysfs 确认才置 Up（对齐仓内「确认后恢复」纪律，
   避免日志抖动，也为将来联动故障链留好语义）。
3. **接收线程极薄**：只做 sscanf + 加锁更新 + 边沿日志，不做 sysfs 读
   （规避 xalarmd 0.1s 慢消费者断连，§1.2）。
4. **无 UB 硬件 / 无 sysSentry 时优雅降级**（§8），UT/ST 环境（WSL 无 UB）自动 no-op。

## 3. 状态模型

### 3.1 端口记录（每物理口一条）

```cpp
struct UbPortRecord {
    std::string entity;        // ubus 实体名，如 "00001"（uent_num %05x）
    uint32_t scna = 0;         // primary_cna（十六进制解析），与事件 scna 匹配键
    uint16_t port_id = 0;      // port<N> 的 N（物理口 index）
    std::string sysfs_linkup;  // 预拼好的 .../port<N>/linkup 路径
    bool phy_up = false;
    bool dl_up = false;
    PortState state = PortState::kUnknown;
    bool pending_up = false;   // 收到 up 事件、尚未 sysfs 确认
    bool read_error = false;   // 最近一次 sysfs 读失败（-EIO 等）
    int64_t changed_at_ms = 0; // 最近一次 state 变化（steady clock）
    uint64_t state_seq = 0;    // 每次 state 变化 +1，日志对账用
    std::string last_source;   // "startup" | "event" | "reconcile"
};
enum class PortState { kUp, kDown, kDegraded, kUnknown };
```

### 3.2 状态判定（唯一真值表）

| sysfs / 事件输入 | state |
|---|---|
| Phy=1 且 DL=1 | `kUp` |
| Phy=0（无论 DL） | `kDown` |
| Phy=1 且 DL=0 | `kDegraded`（日志按 down 类呈现，单独标注） |
| 虚拟口（固定字符串） | 不入表（启动时识别并跳过，打一条 INFO） |
| 读失败（-EIO / 文件消失） | `kUnknown`，保留最近已知 phy/dl 供诊断；连续失败不清空端口表 |
| 事件 down | 立即 `kDown`（phy/dl 标记为事件推断值，`last_source="event"`，下次对账修正细节） |
| 事件 up | 置 `pending_up=true`，**不改 state**；tick 读 sysfs 确认 Phy=1&&DL=1 后才 `kUp` |

端口表由单一 `std::mutex` 保护；接收线程与 tick 线程都只持锁做内存操作，
sysfs 读在锁外执行（读前拷贝路径列表，读后加锁回填），避免 config 空间往返阻塞接收线程。

### 3.3 (scna, port_id) → 端口记录映射

- 启动扫描时以 `(scna, port_id)` 为键建索引（`std::map<std::pair<uint32_t,uint16_t>, size_t>`）。
- 事件到达 → 查索引；**未命中**（热插拔/启动后新增实体）→ 打 WARNING + 置 `rescan_requested`，
  由 tick 线程执行一次增量 discovery（不在接收线程做 sysfs 扫描）。
- `primary_cna` 输出为 `%#06x`（如 `0x000101`），事件 payload 中 scna 为十进制 `%u`，
  解析时统一转 `uint32_t` 比较。⚠️ 真机验证项 V1（§11.2）：确认两者数值一致。

## 4. G1：启动快照

时序（主线程，`UbPortWatcher::Start()` 内同步执行）：

1. 若配置禁用（`MC_UB_PORT_WATCH=false`）→ 直接返回（no-op）。
2. 枚举 `<sysfs_root>/bus/ub/devices/` 下所有目录；目录不存在 → INFO
   `event=ub_port_watch_disabled reason=no_ub_bus` 后 no-op（WSL/无硬件环境）。
3. 对每个实体读 `entity_idx`，仅保留 `==0`（primary；port 目录也只存在于 primary，§1.1）。
4. 读 `primary_cna`（`strtoul(base=16)`）；读失败 → 该实体跳过 + WARNING。
5. 枚举实体下 `port*` 目录，逐个读 `linkup`：
   - 匹配 `"Phy State: %u, DL State: %u"` → 按 §3.2 入表；
   - 以 `"Virtual port"` 开头 → 跳过（INFO 记一条）；
   - 读失败 → 入表为 `kUnknown` + WARNING。
6. 串行读取（每口一次 config 往返，启动一次性开销可接受；端口数上限受
   `MAX_UBC_NUM=28` × 每 UBC 口数约束）。
7. 打启动汇总日志（§7），然后启动 tick 线程与 xalarm 接收线程。

**顺序说明**：先快照后订阅。快照→订阅窗口内的事件会丢，由首次 tick 对账（≤3s）补齐；
反向顺序（先订阅后快照）会让事件落到不存在的记录上，更复杂，不采用。

可选增强（v1 不实现，字段预留）：把 ubus 实体映射到 `/dev/uburma/<name>` 设备名
（经 `/sys/class/uburma/*/device` 符号链接反查），便于与 TE 日志对照。

## 5. G2：xalarm 事件订阅

### 5.1 接口选择（定死，不再讨论）

- **只用双向阻塞式**：`xalarm_register_event` / `xalarm_get_event` / `xalarm_unregister_event`。
- 禁用回调式 `xalarm_Register`：它不发注册 JSON，xalarmd 不会自动打开内核
  `link_event` 开关（§1.2），且全局单例、非线程安全。
- 订阅列表：`id_filter.id_list[0] = 1016; id_filter.len = 1;`
  （不订阅 1017 local_ras 等其它事件，v1 只关心 link。）

### 5.2 接收线程伪代码

```cpp
void XalarmLoop() {
    int backoff_s = 1;
    while (!stop_) {
        alarm_register* reg = nullptr;
        alarm_subscription_info filter{};
        filter.id_list[0] = ALARM_LINK_EVENT;  // 1016
        filter.len = 1;
        int ret = xalarm_register_event(&reg, filter);
        if (ret < 0) {           // -ENOTCONN：xalarmd 未起/socket 不存在
            LOG_EVERY_N(WARNING, 10) << "event=ub_xalarm_register_failed ret=" << ret;
            SleepInterruptible(backoff_s);          // 1,2,4,...,30s 封顶
            backoff_s = std::min(backoff_s * 2, 30);
            continue;
        }
        backoff_s = 1;
        LOG(INFO) << "event=ub_xalarm_registered";  // 内核开关由 xalarmd 自动打开
        while (!stop_) {
            alarm_msg msg{};                        // 8216B 栈对象，memset 清零
            ret = xalarm_get_event(&msg, reg);      // 无限期阻塞
            if (ret == 0) {
                HandleLinkEvent(msg);               // §5.3，薄处理
            } else if (ret == -ENOTCONN || ret == -EBADF || ret == -ECONNRESET) {
                LOG(WARNING) << "event=ub_xalarm_disconnected ret=" << ret;
                break;                              // → unregister + 重注册
            } else {
                LOG(ERROR) << "event=ub_xalarm_get_failed ret=" << ret;
                break;
            }
        }
        xalarm_unregister_event(&reg);              // close(fd)
    }
}
```

### 5.3 事件处理（接收线程内，必须快）

payload 格式（与插件输出严格一致，**无空格**，`sentry_msg_monitor.c:363`）：

```
"<msgid>_{port_id:<u16>,scna:<u32>,event:up|down}"
```

解析：`sscanf(pucParas, "%llu_{port_id:%hu,scna:%u,event:%15[^}]}", ...)`，
校验 consumed 长度 == strlen（防半截字符串），`event` 只接受 `up`/`down`。
解析失败 → WARNING + 丢弃（不重连）。

命中记录后（持锁）：

- `down`：`state=kDown`、`pending_up=false`、`last_source="event"`、`state_seq++`，
  解锁后立即打 WARNING 边沿日志（§7）。
- `up`：仅置 `pending_up=true`（state 不变），解锁后打 INFO
  `event=ub_port_up_pending ...`；确认交给 tick（≤3s）。
- 未命中：WARNING + `rescan_requested=true`。

**禁止**在接收线程内：读 sysfs、全表扫描、落盘重日志、调用任何可能阻塞 >10ms 的函数
（xalarmd 0.1s 单帧超时即断连，§1.2）。边沿日志单行、glog 异步缓冲，可接受。

### 5.4 关闭时序（get_event 无 timeout 的应对）

`stop_=true` → 主线程调 `xalarm_unregister_event(&reg)` 关闭 fd →
阻塞中的 `recv` 返回 `EBADF` → `xalarm_get_event` 返回负值 → 线程见 `stop_` 退出 → join。
（与 `sentry_msg_monitor` 用 `pthread_cancel` 唤醒同理，但我们用 close-fd，无取消点风险。）
实现上 `reg` 指针需以原子/锁保护地暴露给 Stop()；若线程正处于重注册退避 sleep，
用可中断 sleep（condvar wait_for）保证 ≤100ms 内响应停止。

### 5.5 副作用告知（写进运维手册）

- 本组件注册会使 xalarmd 打开 `/proc/sentry_reporter/link_event`；
  store 是最后一个订阅者时，退出/断连会导致开关被关（引用计数，§1.2）。
  同机若有其它 link 事件消费者，彼此互不影响（各自注册、引用计数保护）。
- 同机多 store 进程各自注册没问题（连接上限 100）。

## 6. G3：3 秒 tick（对账 + 打印）

专用线程，`steady_clock` 周期 `MC_UB_PORT_WATCH_INTERVAL_SEC`（默认 3，下限 1）：

1. **对账**：锁外串行重读端口表各 `linkup`（每口一次 config 往返；3s 周期满足
   ≥100ms 基线）。读结果加锁回填：
   - 与内存 state 不一致 → 以 sysfs 为准修正（`last_source="reconcile"`），
     打边沿日志（down→WARNING，up→INFO `up_confirmed`）；
   - `pending_up` 且 Phy=1&&DL=1 → `kUp`（`last_source="reconcile"`）；
     确认失败则保留 pending，下轮再试；
   - 读失败 → `read_error=true`，state 置 `kUnknown`（保留旧值字段供诊断）。
2. **增量 discovery**：若 `rescan_requested` 或距上次全量扫描 ≥60s，重走 §4 步骤 2-5
   的枚举（只新增/删除记录，不重置已有 state），处理热插拔。
3. **打印**（无论有无变化，每 tick 必打，满足 G3）：汇总行 + 每端口行（§7）。

时钟与节流：tick 用 `wait_until(next_tick)`，sysfs 读耗时计入周期（不补偿漂移）；
单轮读总耗时若超过周期（极端端口数），打 WARNING 并顺延，不叠加并发读。

## 7. 日志契约（glog，进宿主进程日志；`MC_LOG_DIR` 生效时进对应 INFO journal）

所有行带 `event=` 前缀，便于 `grep -F 'event=ub_port'`。同进程多 `RealClient` 实例时
附加 `client=<实例标识>` 字段区分。

**每 3s 汇总行（INFO）**：

```
event=ub_port_state_summary ports=3 up=2 down=1 degraded=0 unknown=0 xalarm=connected seq_max=7
```

**每 3s 每端口行（INFO）**：

```
event=ub_port_state entity=00001 scna=0x000101 port=0 phy=1 dl=1 state=up source=reconcile pending_up=0 read_error=0 changed_ms_ago=12043 seq=3
```

**边沿日志（变化即打，不等 tick）**：

```
event=ub_port_down entity=00001 scna=0x000101 port=0 source=event seq=4        ← WARNING
event=ub_port_up_pending entity=00001 port=0 source=event seq=4                ← INFO
event=ub_port_up_confirmed entity=00001 port=0 phy=1 dl=1 source=reconcile seq=5 ← INFO
event=ub_port_degraded entity=00001 port=1 phy=1 dl=0 source=reconcile seq=2   ← WARNING
event=ub_port_read_error entity=00001 port=1 errno=5 state=unknown             ← WARNING（每端口限频，LOG_EVERY_N）
```

**订阅生命周期**：

```
event=ub_xalarm_registered / ub_xalarm_disconnected ret=... / ub_xalarm_register_failed ret=...
event=ub_port_watch_started ports=3 xalarm=on interval_sec=3
event=ub_port_watch_stopped
event=ub_port_watch_disabled reason=no_ub_bus|env_off|no_libxalarm
```

日志量估算：每端口每 3s 一行（~150B）+ 汇总行；8 口 ≈ 0.4KB/s ≈ 34MB/天，
宿主进程日志现有轮转策略可承受；端口数异常多时可用 `MC_UB_PORT_WATCH_INTERVAL_SEC` 调大。

## 8. 降级矩阵

| 环境缺失 | 行为 |
|---|---|
| `MC_UB_PORT_WATCH=false` | 完全 no-op |
| 无 `/sys/bus/ub/devices`（WSL/无硬件） | 启动打一条 INFO 后 no-op，不起任何线程 |
| 编译期未找到 libxalarm（`STORE_USE_XALARM=OFF` 或探测失败） | 纯 sysfs 模式：快照 + 3s 对账打印照常，`xalarm=compiled_out` |
| 运行期 xalarmd 未起 / socket 无权限 | 注册失败退避重试（1→30s），期间纯 sysfs 模式照常；WARNING 限频 |
| sysSentry / sentry_msg_monitor 停止 | 无事件到达；收到 1128 → 重连循环；对账兜底，状态最终一致（延迟 ≤3s） |
| 内核无 sentry 驱动 / proc 开关打开失败 | xalarmd 侧报错，订阅连接仍在但无事件；对账兜底 |
| 单口读失败（-EIO） | 该口 `kUnknown`，其余口不受影响 |
| 虚拟口 | 不入表 |

**不变式：任何降级下，G1（快照）与 G3（3s 打印）只要 sysfs 可用就必须成立；G2 是尽力而为。**

## 9. 集成与构建

### 9.1 进程集成（`mooncake-store/src/real_client.cpp`）

- `RealClient` 增加成员 `std::unique_ptr<UbPortWatcher> ub_port_watcher_`。
- **启动点**：`setup_internal()`（当前 :1195）尾部、`Client::Create` 成功之后、返回成功之前：
  ```cpp
  auto cfg = UbPortWatcher::Config::FromEnvironment();
  ub_port_watcher_ = std::make_unique<UbPortWatcher>(cfg);
  ub_port_watcher_->Start();   // 快照同步 + 起线程；内部失败只降级，不影响 setup 结果
  ```
  现有 re-entry guard（`client_` 非空即拒绝二次 setup）天然保证 watcher 每实例只启动一次。
- **停止点**：`tearDownAll_internal()`（:2242）中 `ub_port_watcher_.reset()`；
  析构（:1096）已调用 tearDownAll，兜底覆盖未显式 close 的路径。
  停止顺序见 §10；watcher 停止失败不阻塞 client teardown（对齐现有 teardown 容错纪律）。
- **观测组件不得改变存储节点可用性**：Start/Stop 的任何失败只打日志 + 降级，
  绝不向 `setup_internal` 返回错误码。
- 多实例：同进程多个 `RealClient` 各自持有 watcher（xalarm 引用计数保护、连接上限 100），
  日志带实例标识；典型部署每进程一个实例。
- 协议无关：protocol=tcp 时同样启用（有 UB bus 就能看到口状态）；纯 TCP 节点可用环境变量关闭。

### 9.2 新文件

```
mooncake-store/src/ub/ub_port_watcher.h        # 组件接口 + Config + 状态模型
mooncake-store/src/ub/ub_port_watcher.cpp      # sysfs 扫描/对账/tick/日志
mooncake-store/src/ub/ub_xalarm_client.h       # XalarmClient 接口（UT 注入缝）
mooncake-store/src/ub/ub_xalarm_client.cpp     # libxalarm 真实实现（条件编译）
mooncake-store/tests/ub_port_watcher_test.cpp  # UT
```

`XalarmClient` 抽象接口（Register/GetEvent/Unregister 三方法）是为 UT 注入 fake 的
**编译期缝**，不是新的「口状态」抽象；真实实现直接透传 libxalarm。

### 9.3 CMake（`mooncake-store/src/CMakeLists.txt`）

- 新源文件加入 `MOONCAKE_STORE_CLIENT_SOURCES`（:149，进 `mooncake_store_client_objects`，:802）；
  **不进 master 目标**。
- 新 option：`STORE_USE_XALARM`（默认 OFF）。ON 时
  `find_path(XALARM_INCLUDE_DIR xalarm/register_xalarm.h)` + `find_library(XALARM_LIB xalarm)`；
  找到 → 定义 `MC_STORE_HAVE_XALARM` 并链接到 `mooncake_store_client_objects`；
  找不到 → 警告并回落纯 sysfs（不 fail configure，
  对齐仓内「可选依赖缺失必须可构建」惯例）。
- 不依赖 TENT/URMA 头文件；组件可独立编译。
- 将来 `mooncake_master` 集成：同一组件挂进 master 启动路径即可（v1 不做，见 §12）。

### 9.4 配置（环境变量为主，对齐 client 侧 `MC_UB_*` 既有惯例）

client 是嵌进宿主进程的库形态，宿主不一定解析 gflags → **环境变量是主配置通道**
（与现有 `MC_UB_NUMA_NODES`、`MC_UB_GPU_MODE`、`HugepageConfig::IsEnabledFromEnvironment()`
同一模式，见 `real_client.cpp:738/1093/1555`）。`real_client_main.cpp`（独立 client 服务进程）
可另加同名 gflags，解析后覆盖 Config，方便命令行部署。

| 环境变量 | 默认 | 说明 |
|---|---|---|
| `MC_UB_PORT_WATCH` | `true` | 总开关；无 UB bus 时自动 no-op |
| `MC_UB_PORT_WATCH_INTERVAL_SEC` | `3` | tick 周期，下限 1（禁止 <1，防高频 config 读） |
| `MC_UB_PORT_WATCH_XALARM` | `true` | false = 强制纯 sysfs 模式（即使编译/运行可用） |
| `MC_UB_PORT_WATCH_SYSFS_ROOT` | `/sys` | UT 注入用；真机不改 |

`Config::FromEnvironment()` 负责解析与钳制；非法值回退默认 + WARNING（不 fail 启动）。

## 10. 并发与生命周期小结

- 线程：setup 调用线程（快照）+ tick 线程 + xalarm 接收线程（可选）。
- 生命周期边界：Start 仅在 `setup_internal()` 成功尾部；Stop 在 `tearDownAll_internal()`/析构；
  同实例重复 setup 被既有 re-entry guard 拒绝，watcher 不会重复启动。
- 锁：单 `std::mutex` 保护端口表与索引；sysfs 读、日志格式化在锁外。
- 停止顺序：`stop_=true` → 中断退避 sleep → `xalarm_unregister_event`（close fd 唤醒
  阻塞 recv）→ join 两线程 → `event=ub_port_watch_stopped`。
- 异常安全：任何线程异常退出不得拖垮宿主进程（线程体内 catch-all + ERROR 日志 + 降级标记）。

## 11. 测试计划

### 11.1 UT（无硬件，WSL 可跑；fake sysfs 目录树 + FakeXalarmClient）

| 用例 | 判据 |
|---|---|
| 快照解析 | up/down/degraded/虚拟口/EIO 五种输入 → 状态与 §3.2 真值表一致；虚拟口不入表 |
| 事件 down | Fake 推 down → state 立即 kDown、WARNING 边沿日志、seq+1 |
| 事件 up 需确认 | Fake 推 up → 仅 pending；fake sysfs 仍 down → tick 后仍 kDown；改 fake sysfs 为 up → tick 后 kUp + up_confirmed |
| 丢事件对账 | 不推事件，直接改 fake sysfs → ≤1 tick 内状态修正（source=reconcile） |
| 未知 (scna,port) | 推未注册 scna → WARNING + rescan；fake 新增实体目录 → 下轮 tick 入表 |
| 重连 | Fake GetEvent 返回 -ENOTCONN/-EBADF → unregister+重新 register；退避序列 1,2,4,...,30 |
| 1128 处理 | Fake 返回 -EBADF（模拟 sysSentry-down）→ 重连循环 + WARNING |
| 3s 打印 | 注入时钟，验证每 tick 汇总行+每端口行必打（无变化也打） |
| 降级 | 无 ub bus 目录 → no-op；`MC_UB_PORT_WATCH_XALARM=false` → 纯 sysfs；interval<1 → 钳到 1 |
| 关闭 | Start→Stop 无泄漏、无线程悬挂（get_event 阻塞中被 close-fd 唤醒） |
| RealClient 集成 | setup 成功 → watcher 启动；tearDownAll/析构 → 停止；setup 失败路径 → watcher 不启动；watcher 内部失败 → setup 仍返回成功 |
| payload 解析 | 合法/半截/非法 event 字符串/超长 → 按 §5.3 处理，不崩不死循环 |

### 11.2 真机验证清单（需 UB 硬件 + openEuler + sysSentry 全链路）

| # | 验证项 | 方法 / 判据 |
|---|---|---|
| V1 | scna 映射 | 对比 `cat /sys/bus/ub/devices/<e>/primary_cna`（hex）与事件 payload scna（dec）数值一致 |
| V2 | socket 权限 | 非 root store 进程能 connect `/var/run/xalarm/alarm`；不能则记录所需权限/组配置 |
| V3 | 开关自动打开 | store 启动后 `cat /proc/sentry_reporter/link_event` == on；store 退出（最后订阅者）后 == off |
| V4 | down 端到端 | 物理 down / 对端 shutdown → store WARNING 边沿日志延迟（记录实测值）；`sentry_msg_monitor` 日志有 `Send msg success: alarm_type: 1016` |
| V5 | up 确认 | 恢复链路 → up_pending → ≤3s 内 up_confirmed |
| V6 | 寄存器注入兜底 | `dcat_ub link --error link_down`（不触发事件，基线）→ ≤3s 对账发现 down |
| V7 | 断链降级 | 停 sysSentry → 1128/断连日志 + 纯 sysfs 继续打印；恢复后自动重注册 |
| V8 | 慢消费者保护 | 接收线程人为阻塞 >0.1s（测试钩子）→ 被 xalarmd 断连 → 自动重连，无帧错位 |
| V9 | 多口/ubagg | 多物理口设备与 bonding 场景下端口表完整、映射正确（bonding 口 down 的呈现仅观测，不做设备级判断） |

### 11.3 回归

- 现有 UT/ST 全量不受影响（无 UB bus 环境组件 no-op）；`run_ut_all.sh` / `run_st_all.sh` 照跑。
- 构建矩阵：`STORE_USE_XALARM=ON/OFF` × 有无 libxalarm，四种组合均可 configure+build。

## 12. 风险、开放问题与扩展点

| 项 | 说明 / 对策 |
|---|---|
| 事件丢失语义 | xalarm 无重放；本设计以 3s 对账兜底，**状态延迟上界 = tick 周期**（down 事件正常时远小于此） |
| up 确认延迟 ≤3s | 观测面可接受；将来联动故障链时恢复本就走「JFC poll 成功 + cooldown」，不依赖此延迟 |
| 0.1s 慢消费者断连 | 接收线程薄处理（§5.3）+ V8 验证 |
| 内核开关引用计数副作用 | store 退出可能关掉同机 link 开关（若为最后订阅者）；运维手册明示（§5.5） |
| scna/port 映射驱动相关性 | V1/V9 真机钉扎；未命中只告警+rescan，不误判 |
| 日志量 | §7 估算；interval 可调 |
| 与废弃 P1 的关系 | 本组件不依赖、不复用远端 `UbPortMonitor`；远端分支改动不合入。若将来需要数据路径联动，另行设计走 TENT 既有故障链（§0 非目标） |

**扩展点（v1 预留、不实现）**：

1. `on_port_down/on_port_up` 回调钩子 → 将来接 TENT `markUnavailable` 链路或 etcd 上报（P2）。
2. ubus 实体 → `/dev/uburma/<name>` 设备名映射字段（§4）。
3. `mooncake_master` 进程集成（组件进程无关，挂进 master 启动路径即可）。
4. Prometheus 指标（`ub_port_state` gauge）——v1 只日志。

## 13. 实施拆分

| 步骤 | 内容 | 产物 |
|---|---|---|
| S1 | 状态模型 + sysfs 扫描/对账 + tick + 日志（纯 sysfs 模式即可独立交付 G1+G3） | `ub_port_watcher.{h,cpp}` + UT |
| S2 | XalarmClient 接口 + libxalarm 实现 + 接收线程 + 重连（G2） | `ub_xalarm_client.{h,cpp}` + UT |
| S3 | RealClient 集成（setup/teardown）+ 环境变量/flags + CMake option | 构建矩阵验证 |
| S4 | 真机验证 V1-V9 + 运维手册（部署依赖、开关副作用、日志 grep 契约） | 验证记录文档 |

S1 完成即满足需求的可观测闭环（无 sysSentry 环境也能用）；S2 叠加实时性。

## 附录 A：证据索引

- 内核：`kernel/drivers/ub/ubus/{port.c, sysfs.c, ubus_entity.c, link.c}`、
  `kernel/drivers/ub/sentry/sentry_local_reporter.c`、
  `kernel/include/uapi/ub/ubus/ubus_regs.h`、`kernel/include/uapi/ub/sentry/smh_common_type.h`
- sysSentry：`sysSentry/src/sentryPlugins/sentry_msg_monitor/sentry_msg_monitor.c`、
  `sysSentry/src/libs/libxalarm/register_xalarm.{c,h}`、
  `sysSentry/src/libsentry/c/io/io_utils.{c,h}`、
  `sysSentry/src/services/xalarm/{xalarm_server.py, xalarm_transfer.py, xalarm_events.py, xalarm_config.py}`、
  `sysSentry/config/tasks/sentry_msg_monitor.mod`、
  `sysSentry/docs/zh/master/developer_guide.md`
- Mooncake：`mooncake-store/src/real_client.cpp`（create :1111、setup_internal :1195、
  析构 :1096、tearDownAll_internal :2242、环境变量惯例 :738/:1093/:1555）、
  `mooncake-store/src/real_client_main.cpp`、
  `mooncake-store/src/CMakeLists.txt`（client sources :149、client objects :802）
- 工作区基线：根 `AGENTS.md` §4（UB 口状态事实基线）、§5（TENT 改动约定）
