# RouteWatchLoop UT 设计方案

> 状态：设计稿（待评审）
> 日期：2026-12-08
> 对应需求：`submaster高可用方案_v3.md`（工作区根目录）§2「降低 etcd 压力：etcd watch 直接推送到 client + 1h 兜底」
> 被试代码：`mooncake-store/src/client_service.cpp` `Client::RouteWatchLoop`（约 :1286-1419）、
> `mooncake-store/src/master_client.cpp` `ReloadRouteTable` / `RefreshSubmasterRouting` / `ApplyRouteTable`（约 :1265-1369）
> 背景：第二/九章实现审查（2026-12-08）确认 **RouteWatchLoop 及其 P1–P5 路径目前零直接测试**；
> 现有覆盖仅有纯策略 UT（`cvm_ha_policy_test` 的 revision 单调性）、路由安装 UT（`partition_router_test`）
> 与不能区分「推送/轮询」的 ST（`ClientSurvivesPrimaryKill` 用轮询断言最终可读）。

---

## 1. 目标与非目标

### 1.1 目标

1. 对 §2.3 的 **P1–P5 五条路由获取路径**、§2.4 的**全部抖动/限流参数**建立可重复、确定性、秒级跑完的 UT 覆盖。
2. 固化审查中发现的两个边角行为（错误结果缓存 10s、compaction×限流叠加），先做 characterization test，修复后翻转断言。
3. 验证 watch 生命周期安全：cancel-before-recreate、停止后无回调、多 Client 实例 handle 隔离。
4. 用真 etcd 集成 UT 覆盖 fake 无法模拟的 Go wrapper / etcd 服务端语义（compaction、progress notify、断流续传）。

### 1.2 非目标

- gRPC proxy 扇出、万级 client 规模压测（部署层，另立基准测试）。
- 真实 1h / 20min 等待（全部参数化，用虚拟时钟推进）。
- ST 级「杀 owner 后 client 秒级收到推送」断言（属于 ST 增强，本方案 §9 给出衔接建议但不展开）。
- `RefreshSubmasterAddresses` 的建连行为本身（用 sink 记录调用代替）。

---

## 2. 现状与可测性分析

### 2.1 硬依赖清单（当前代码）

| 依赖 | 形态 | 对 UT 的阻碍 |
|---|---|---|
| `EtcdHelper::WatchKeyFromRevision / CancelWatchWithPrefix / WaitWatchWithPrefixStopped / GetRevisioned` | **静态函数**，直通 Go wrapper → 真 etcd | 无法脚本化事件序列（broken/compaction/progress/delete） |
| `master_client_.ApplyRouteTable / RouteRevision / ReloadRouteTable / RoutingNamespace` | Client 成员 | 需要真实 MasterClient + etcd 连接 |
| `RefreshSubmasterAddresses()` | Client 成员，发起 RPC 建连 | UT 不应建真连接 |
| `steady_clock::now()` + `condition_variable::wait_until/wait_for` | 硬编码真实时钟 | 1h 兜底、20min 判活、退避序列无法在秒级 UT 内推进 |
| `randomUniform(…)` | thread-local 引擎（`include/random.h`） | 抖动序列不可复现 |
| 全部时间常量 | 函数字面量 | 无法缩短 |

### 2.2 硬编码常量 → 参数表（重构后默认值必须逐一相等，行为不变）

| 常量 | 现值 | 代码位置 | Tuning 字段 |
|---|---|---|---|
| 初始兜底相位 | `uniform(0, 3600)` s | client_service.cpp:1331 | `fallback_initial_phase` |
| 兜底周期 | `uniform(2880, 4320)` s | :1355 | `fallback_period_lo/hi` |
| 退避基数 | 500 ms | :1332 | `backoff_base` |
| 退避上限 | 30 s | :1417 | `backoff_cap` |
| compaction 重载延迟 | `uniform(0, 5000)` ms | :1395 | `reload_jitter_hi` |
| watch 判活 | 20 min | :1372 | `liveness_timeout` |
| P2 等推送窗口 | 200 ms | master_client.cpp:1362 | `stale_wait_window`（Loader 侧） |
| Get 限流窗口 | 10 s | master_client.cpp:1336 | `read_rate_limit`（Loader 侧） |
| 启动抖动 | `uniform(0, 2000)` ms | client_service.cpp:1004 | 不在本循环，L1 边界测试覆盖 |
| 空转 tick | 100 ms（cv wait 粒度） | 循环结构 | 由时钟抽象接管 |

---

## 3. 总体方案：三层测试金字塔

```
L3  真 etcd 集成 UT（route_watch_etcd_test）
    └ 验证 Go wrapper / etcd 服务端语义：from-revision 续传、ErrCompacted、
      progress notify、断流重连、DELETE。复用 cvm_controller_ha_test 的
      「--etcd_endpoints + 不可达 SKIP」模式。
L2  引擎 UT（route_watch_engine_test）★ 本方案主体
    └ RouteWatchEngine + FakeEtcdPort + ManualClock + 种子化 jitter。
      全确定性：事件序列脚本化、时间虚拟推进、断言基于记录器。
      覆盖 P1/P3/P4/P5/判活/启停/单调性/并发安全/回归。
L1  纯策略 UT（并入 cvm_ha_policy_test 或新 route_watch_policy_test）
    └ 抽取的决策纯函数：退避序列、兜底调度、cursor 推进、事件分类。
      无时钟无端口，显式种子（遵守 mooncake-store/AGENTS.md 随机数规则）。
P2  路由刷新（Loader）UT（route_table_loader_test）
    └ ReloadRouteTable 的 single-flight/限流/错误缓存 + RefreshSubmasterRouting
      的 200ms 等推送。与 L2 并列，因为该逻辑在 MasterClient 而非 watch 循环。
```

分层原则：**决策逻辑全部下沉到 L1/L2 用虚拟时间确定性覆盖；只有「fake 模拟不了的服务端行为」才上 L3 真 etcd。**

---

## 4. 可测性重构设计（最小侵入、行为保持）

### 4.1 新增组件

```
include/route_watch_engine.h      RouteWatchEngine + 接口 + Tuning
src/route_watch_engine.cpp        循环体从 Client::RouteWatchLoop 原样搬移
include/route_table_loader.h      RouteTableLoader（ReloadRouteTable 的静态 map 逻辑搬移）
src/route_table_loader.cpp
```

#### 4.1.1 端口与槽接口

```cpp
// 对 EtcdHelper 静态函数的唯一封装面（生产实现逐字转发，不做重试/缓存）
struct RouteWatchPort {
  virtual ~RouteWatchPort() = default;
  // 对应 EtcdHelper::WatchKeyFromRevision；回调签名与现 on_event 一致
  virtual ErrorCode Watch(const std::string& key, const std::string& handle,
                          EtcdRevisionId start_revision, WatchCallback cb) = 0;
  virtual ErrorCode Cancel(const std::string& handle) = 0;
  virtual ErrorCode WaitStopped(const std::string& handle, int timeout_ms) = 0;
  // 对应 GetRevisioned(key, serializable=true, …)
  virtual ErrorCode Get(std::string_view key, bool serializable,
                        std::string& value, EtcdRevisionId& mod_revision,
                        EtcdRevisionId& read_revision) = 0;
};

// 对 MasterClient 路由侧的最小面
struct RouteSink {
  virtual ~RouteSink() = default;
  virtual EtcdRevisionId RouteRevision() const = 0;
  virtual ErrorCode ApplyRouteTable(std::string_view value,
                                    EtcdRevisionId revision) = 0;
  virtual void RefreshSubmasterAddresses() = 0;
  virtual void NotifyRoutingChanged() = 0;   // routing_changed_.notify_all
};
```

#### 4.1.2 时钟抽象（仓内无现成 FakeClock，需新增）

```cpp
struct RouteWatchClock {
  using TimePoint = std::chrono::steady_clock::time_point;
  virtual TimePoint Now() const = 0;
  // 引擎所有等待都经此二函数；生产实现 = cv.wait_until / wait_for
  virtual bool WaitUntil(std::unique_lock<std::mutex>& lock, TimePoint tp,
                         std::function<bool()> pred) = 0;
  virtual bool WaitFor(std::unique_lock<std::mutex>& lock,
                       std::chrono::milliseconds d,
                       std::function<bool()> pred) = 0;
  virtual void NotifyAll() = 0;              // 事件到达时唤醒引擎
};
```

- 生产实现 `RealRouteWatchClock`：绑定引擎自己的 mutex/cv，逐字转发。
- 测试实现 `ManualClock`（tests/ 内）：`Advance(d)` 推进虚拟时间并唤醒所有到期等待者；
  事件注入与 `Advance` 都在测试线程串行执行，引擎线程只做被唤醒后的决策 → **无真实时间竞态**。
  测试线程与引擎线程的汇合用「记录器计数 + 真实短超时 WaitFor」做 rendezvous
  （唯一允许的真实等待，仅用于线程调度汇合，不参与任何策略判定）。

#### 4.1.3 抖动采样注入

```cpp
struct RouteWatchTuning {
  …§2.2 全部字段…
  // 默认 = randomUniform（遵守 random.h 规则：生产不得另建引擎）
  std::function<int64_t(int64_t, int64_t)> jitter =
      [](int64_t lo, int64_t hi) { return randomUniform(lo, hi); };
};
```

测试注入显式种子的 `randomUniform(lo, hi, engine)`（random.h 已有该重载；
测试允许显式种子，见 mooncake-store/AGENTS.md）。

### 4.2 Client / MasterClient 侧改动

- `Client::RouteWatchLoop()` 变为薄包装：构造 `RealPort/RealSink/RealClock/默认Tuning`，
  调 `engine.Run()`。**循环体逐行搬移，不改任何判定与常量**；
  `route_watch_mutex_/cv_/running_` 的所有权移入引擎，Client 保留 Stop 转发。
- `MasterClient::ReloadRouteTable` 委托 `RouteTableLoader`（per-ns 静态 map 原样搬移，
  端口/时钟可注入）；`RefreshSubmasterRouting` 保留在 MasterClient，
  200ms 窗口走真实 cv（UT 可接受 200ms 真实等待），等推送成功/超时两分支均可测。
- `ApplyRouteTable` 不动（已可经 Sink fake 驱动；其内部布局校验由 L1 既有
  `partition_router_test` + 本方案 S31–S33 覆盖）。

### 4.3 重构验收（防行为漂移）

1. 默认 Tuning 下新旧代码对同一事件脚本产生**相同的端口调用序列**（用 L2 的录制回放对拍，可选）。
2. 既有 ST 全绿：`ctest -L st`（重点 `submaster_routing_test`、`ClientSurvivesPrimaryKill`）。
3. `git diff` 中 Client/MasterClient 侧只允许「委托 + 成员搬移」，不允许判定改动。
4. 按 Mooncake/AGENTS.md：PR 披露 AI 参与，handoff 前对改动文件跑 PR-scoped pre-commit。

---

## 5. L1 纯策略场景（无端口无时钟）

抽取为 `route_watch_policy.h` 内联纯函数（沿用 ha_policy.h 模式）：

| # | 函数 | 场景 | 断言 |
|---|---|---|---|
| L1-1 | `NextBackoff(current, cap)` | 500→1000→…→30000 封顶 | 序列精确；封顶后不再增长 |
| L1-2 | `BackoffResetOnProgress` | 收到有效变化后重置 | 回到 base |
| L1-3 | `FullJitterBounds` | 种子化采样 ×1000 | 全部落在 [0, min(cap, base×2ⁿ))；两端都可达 |
| L1-4 | `FallbackSchedule` | 首次 uniform(0,3600)、后续 uniform(2880,4320) | 边界与分布范围（种子化） |
| L1-5 | `AdvanceCursor(old, event_rev, event_type, reload_pending)` | PUT/progress 推进、reload 挂起时不推进、取 max | 与现 :1324-1326 语义逐条一致 |
| L1-6 | `ClassifyWatchEvent(type)` | 0=apply、1/3=reload、2=broken、4=liveness-only | 映射表 |
| L1-7 | `ShouldRebuildAfterFallback(before, current, cursor)` | current>before 且 current>cursor 才重建 | 三分支真值表 |
| L1-8 | `LivenessExpired(last_activity, now, timeout)` | 恰好 20min 边界 | >= 判过期 |

## 6. L2 引擎场景矩阵（主体，FakePort + ManualClock）

约定：
- **脚本** = FakePort 预置的「watch 会话」序列：每次 `Watch()` 调用按脚本返回成功/失败，
  会话内按测试指令投递事件（PUT(value,rev) / DELETE / COMPACT / BROKEN / PROGRESS(rev)）。
- **记录器**：Sink 记录 Apply(value,rev) 序列、RefreshAddresses 次数；Port 记录
  Get 次数/serializable 标志/返回 revision、Watch 的 start_revision 序列、Cancel/WaitStopped 顺序。
- 每个用例结尾断言「无未预期的 Get」（P1 的核心收益就是免 Get）。
- 时间一律 `clock.Advance()`；除 rendezvous 外无真实 sleep。

### A. 启动与初始加载（P1 前置）

| # | 场景 | 脚本 | 断言 |
|---|---|---|---|
| S1 | 先 Get 后 Watch，watch 从 read_revision+1 起 | Get 返回 rev=100 | Watch.start_revision==101；Get 恰 1 次；顺序 Get→Watch |
| S2 | 初始 Get 失败（etcd 不可达） | Get 返回错误 | 不建 watch；按退避重试；不 Apply |
| S3 | 初始 Get KEY_NOT_EXIST（集群未引导） | Get 返回 NOT_EXIST | cursor=read_revision；watch 仍建立；后续 PUT 事件正常 Apply |
| S4 | namespace 为空 | RoutingNamespace()="" | Run 立即返回，无端口调用 |
| S5 | 路由已预载（TryLoadRoutingOnce 先行） | Sink.RouteRevision=100，Get 限流窗口内 | 初始 Get 被 Loader 合并（不重复读）；watch 从正确 revision 起 |

### B. P1 watch 推送

| # | 场景 | 脚本 | 断言 |
|---|---|---|---|
| S6 | PUT 事件带全表，免 Get | 投递 PUT(table_v2, rev=102) | Apply(value,102) 恰 1 次；**Get 计数不增**；RefreshAddresses 1 次 |
| S7 | 连续多次 PUT | rev 102,103,104 | Apply 按序 3 次；Refresh 3 次；cursor=104 |
| S8 | 乱序/旧 revision 事件 | 当前 104，投递 rev=103 | Apply 被单调性拒绝（Sink 返回 OK 但 revision 不变）；Refresh **不**触发；cursor 仍推进到 max |
| S9 | Apply 失败（值损坏/布局不符） | Sink.Apply 返回 INVALID_VERSION | 进入 reload：延迟 uniform(0,5s) 后 Get；成功后 cursor=read_revision 并重建 watch |
| S10 | DELETE 事件（route_table 被删） | 投递 DELETE | 触发 reload；Get 返回 NOT_EXIST 且 read_revision>=start 时接受、保留旧路由、重建 watch |
| S11 | PROGRESS 事件 | 投递 PROGRESS(rev=200)（无 PUT） | 不 Apply、不 Refresh；cursor=200；last_activity 刷新 |
| S12 | 事件与停止竞态 | 投递事件后立即 Stop | 无崩溃；停止后投递的事件不再产生 Apply（回调生命周期安全） |

### C. P3 断流重建与退避

| # | 场景 | 脚本 | 断言 |
|---|---|---|---|
| S13 | BROKEN 后从 cursor+1 续 watch，不丢事件 | watch#1 投递 rev102 后 BROKEN；断流期间 etcd 侧发生 rev103；watch#2 脚本从 103 续投 | Watch#2.start_revision==103；Apply(103) 到达；无 Get |
| S14 | Watch 创建失败重试 | Watch 连续返回错误 ×3 后成功 | 退避序列 500/1000/2000ms 上界内（种子化精确值）；无 busy-loop（Advance 前无新调用） |
| S15 | full-jitter 退避序列 | 连续 broken ×8 | 第 n 次等待 ∈ [0, min(30s, 500ms×2ⁿ))；第 6 次起封顶 30s |
| S16 | 有效变化重置退避 | broken×3 后成功收到 PUT，再 broken | 退避回到 [0,500ms) |
| S17 | cancel-before-recreate 顺序 | 任意重建 | 记录序列恒为 Cancel→WaitStopped(直到 OK)→Watch；WaitStopped 未 OK 前不得 Watch（回调 ctx 生命周期） |
| S18 | WaitStopped 持续超时 | WaitStopped 返回非 OK ×N | 引擎持续等待不前进（现 :1383-1386 语义）；Stop 可中断 |

### D. P4 compaction 重载

| # | 场景 | 脚本 | 断言 |
|---|---|---|---|
| S19 | COMPACT → 抖动延迟 → Get → 重建 | 投递 COMPACT；Get 返回新表 rev=300/read=305 | 延迟 ∈[0,5s)（种子化精确）；Get serializable=true；cursor=305；Watch.start=306 |
| S20 | compaction 风暴 | 连续 COMPACT ×5 | 每轮独立抖动；无 Get 风暴（受 Loader 限流约束，见 S24） |
| S21 | 【回归】compaction × 限流叠加 | COMPACT 前 1s 内刚发生过 Get（缓存 read=100 < start=101） | **固化现状**：本轮 reload 不接受缓存值、保持 pending，≤10s 窗口过后拿到新值自愈；记录最坏恢复时延。（若采纳修复「reload 绕过限流」，翻转断言为立即 Get） |

### E. P5 兜底

| # | 场景 | 脚本 | 断言 |
|---|---|---|---|
| S22 | 首次兜底相位 | 种子化 jitter | 首次 Get 发生在 uniform(0,3600)s 的采样点；此前无周期 Get |
| S23 | 兜底周期 ±20% | 连续 3 个周期 | 间隔 ∈[2880,4320)s（种子化精确值） |
| S24 | 兜底发现更新 → 重建 watch | watch 静默（吞事件），Get 返回 rev>本地 | Apply 新表；cursor=read_revision；broken 置位触发重建；Refresh 1 次 |
| S25 | 兜底 revision 相同 | Get 返回同 revision | 不 Apply、不重建、不 Refresh |
| S26 | progress cursor 领先于表 revision | PROGRESS(rev=500) 后兜底 Get 返回 mod=400/read=500 | current>before 但 current<=cursor → **不**误重建 |
| S27 | 兜底 Get 失败 | Get 返回错误 | 保留旧路由；下一周期照常；无崩溃无 busy-loop |

### F. watch 判活（progress_notify 配套）

| # | 场景 | 脚本 | 断言 |
|---|---|---|---|
| S28 | 20min 无任何事件/进度 → 主动重建 | watch 保持 OK 但静默；Advance(20min) | Cancel→Watch 重建；期间无 Get（判活不触发兜底读） |
| S29 | 临界前收到 PROGRESS 续命 | Advance(19min)→PROGRESS→Advance(19min) | 不重建；再 Advance(1min) 后重建 |
| S30 | PUT 同样刷新判活 | 周期 PUT 间隔 <20min，持续 1h | 从不因判活重建 |

### G. 单调性与布局（经 Sink 集成）

| # | 场景 | 脚本 | 断言 |
|---|---|---|---|
| S31 | 拒绝 revision 回退 | Apply(rev=100) 后事件 rev=99 | Sink 拒绝；本地 revision 不变 |
| S32 | fixed↔legacy 布局切换拒绝 | Sink.Apply 返回 INVALID_VERSION（布局不符） | 走 reload；reload 仍不符则持续有界重试（不崩溃、不 tight-loop） |
| S33 | reload 接受 NOT_EXIST 的 revision 门槛 | Get NOT_EXIST 且 read_revision < start_revision | 不接受、保持 pending 重试（现 :1404-1406 语义） |

### H. 停止与多实例

| # | 场景 | 脚本 | 断言 |
|---|---|---|---|
| S34 | 各等待点 Stop 均快速退出 | 分别在 兜底等待/退避等待/reload 抖动等待/WaitStopped 循环 中 Stop | 引擎线程在 rendezvous 超时内退出；Cancel 已发出 |
| S35 | 停止后无回调副作用 | Stop 后 FakePort 再投递事件 | 无 Apply/Refresh；无 use-after-free（ASAN/TSAN 下跑） |
| S36 | 双 Client 实例 handle 隔离 | 两个引擎同进程运行，handle 前缀相同 | 各自 Cancel 只停自己的 watch（FakePort 按 handle 断言）；互不丢事件 |
| S37 | RefreshAddresses 不在锁内 | Sink.Refresh 回调中反向调用引擎查询接口 | 无死锁（现 :1348-1350 解锁语义） |

### I. P2 路由刷新（RouteTableLoader + RefreshSubmasterRouting）

| # | 场景 | 脚本 | 断言 |
|---|---|---|---|
| S38 | STALE_ROUTE 先等推送 ≤200ms | 触发 Refresh 后 100ms（虚拟）内 Apply 新 revision | 等待谓词命中返回 OK；**Get 计数 0** |
| S39 | 等推送超时 → 单次 Get | 200ms 内无事件 | 恰 1 次 Get（serializable=true）；Apply 成功 |
| S40 | single-flight 合并 | 10 并发 Refresh 同 ns | 真实 Get 恰 1 次；其余复用结果 |
| S41 | 10s 限流 | t=0 Get 成功；t=5s 再 Refresh | 第二次不发 Get、复用缓存值/revision；t=11s 发新 Get |
| S42 | 【回归】错误缓存 10s | t=0 Get 失败；t=5s Refresh | **固化现状**：返回缓存错误、不发 Get；t=11s 恢复。（若采纳修复「错误不入缓存」，翻转断言） |
| S43 | 跨 ns 隔离 | ns-A 限流窗口内，ns-B 首次 Refresh | ns-B 立即 Get（map 按 ns 键控） |
| S44 | previous 已被超越 | 触发 Refresh 前路由已更新 | 谓词立即真，无等待无 Get |
| S45 | legacy NOT_EXIST 回退 | Get NOT_EXIST + legacy 开关 + route_revision==0 | 走 LoadLegacyRouteFallback（现 :1345-1350）；非 legacy 不走的反例 |

> 规模：L1 8 组 + L2 45 例。全部用例目标单二进制 < 30s（虚拟时钟，无真实长等待）。

## 7. L3 真 etcd 集成场景（route_watch_etcd_test）

复用 `cvm_controller_ha_test` 模式：`--etcd_endpoints`（默认 127.0.0.1:12379）、
`GetEtcdSkipReason()` 不可达即 SKIP、ctest 注册带 `--etcd_endpoints=127.0.0.1:2379`、TIMEOUT 1200。
被试对象 = **真实 Port/Clock + 引擎**（即重构后的生产路径），每用例独占 namespace。

| # | 场景 | 手段 | 断言 |
|---|---|---|---|
| E1 | from-revision 续传不丢不重 | 先写 rev R₁，引擎 Get+Watch 后再写 R₂/R₃ | Apply 序列恰为 R₂,R₃；无 R₁ 重放 |
| E2 | ErrCompacted → type 3 | 写入多版后 `etcdctl compact <rev>`（etcdctl 路径沿用 ST 的查找逻辑；或加 test-only Compact wrapper） | 引擎收到 COMPACT、Get 重载、续 watch 成功 |
| E3 | DELETE → type 1 | 删 route_table key | reload；NOT_EXIST 处理与 S10 一致 |
| E4 | progress notify 判活 | 需自起 etcd 并设 `--experimental-watch-progress-notify-interval=1s`（借用 tests/st/cluster 的 etcd 启动 helper；无法自起时本例 SKIP） | 空闲 watch 周期收到 type 4；引擎不重建 |
| E5 | 断流重连 | SIGSTOP etcd >判活窗口（Tuning 缩短为秒级）后 SIGCONT | broken→重建→续传；期间路由保留 |
| E6 | serializable 读 | 拦截/统计 Get 的 serializable 标志（Port 录制） | 引擎所有 Get 均 serializable=true |
| E7 | 真实 ApplyRouteTable 联动 | 用真 MasterClient 作 Sink，etcd 写合法/非法表 | 合法表安装且 RouteRevision 推进；非法表拒绝并走 reload |
| E8 | 与 CASSwitchPartitionOwner 联动 | 复用 ControllerHaHarness 起 3 控制器，杀 leader 触发接管 | 引擎在秒级（真实时间，Tuning 默认）收到新 route_table——**这是「推送在工作」的直接证据**，补 ST 缺口的 UT 版 |

## 8. 测试基础设施细节

### 8.1 FakeEtcdPort（tests/route_watch_fake_port.h）

```cpp
class FakeEtcdPort : public RouteWatchPort {
 public:
  // 脚本 API（测试线程调用）
  void ScriptWatchResult(int n, ErrorCode result);      // 第 n 次 Watch 的返回值
  void DeliverPut(std::string value, EtcdRevisionId rev);
  void DeliverDelete(); void DeliverCompact();
  void DeliverBroken(); void DeliverProgress(EtcdRevisionId rev);
  void ScriptGet(ErrorCode err, std::string value,
                 EtcdRevisionId mod, EtcdRevisionId read);
  // 记录器
  int get_count() const; bool last_get_serializable() const;
  std::vector<EtcdRevisionId> watch_start_revisions() const;
  std::vector<std::string> call_log() const;            // Get/Watch/Cancel/WaitStopped 全序
};
```

- 事件投递 = 在测试线程直接调用引擎注册的回调（与 Go 层「回调在独立线程」不同，
  但引擎对回调的锁语义相同；**回调线程安全性另由 S35/S37 + TSAN 用真实线程投递覆盖**：
  FakePort 提供 `DeliverFromThread` 模式）。
- `WaitStopped` 默认立即 OK；S18 脚本化超时。

### 8.2 ManualClock（tests/route_watch_manual_clock.h）

- `Advance(d)`：now += d；唤醒所有 deadline ≤ now 的等待者；
- 等待者注册表记录 (deadline, pred)，被唤醒后引擎重查 pred；
- 与 FakePort 投递串行化：测试线程每个动作后 `Rendezvous()`（记录器计数达标，真实超时 2s 兜底）。

### 8.3 种子化 jitter

```cpp
tuning.jitter = [eng = std::mt19937_64{seed}](int64_t lo, int64_t hi) mutable {
  return randomUniform(lo, hi, eng);   // random.h 既有重载；测试显式种子合规
};
```

每个用例固定 seed；边界用例另用「恒返回 lo / 恒返回 hi」的确定性采样器打两端。

### 8.4 文件与 CMake 注册

```
tests/route_watch_policy_test.cpp      → add_store_test(route_watch_policy_test …)
tests/route_watch_engine_test.cpp      → add_store_test(route_watch_engine_test …)
tests/route_table_loader_test.cpp      → add_store_test(route_table_loader_test …)
tests/route_watch_etcd_test.cpp        → add_executable + add_test(--etcd_endpoints=127.0.0.1:2379)
                                          + TIMEOUT 1200（照抄 cvm_controller_ha_test 段）
tests/route_watch_fake_port.h / route_watch_manual_clock.h（测试专用头）
```

运行：

```bash
ctest --test-dir build -R 'route_watch|route_table_loader' --output-on-failure
# 真 etcd 层（本机 etcd 在 2379）：
./build/mooncake-store/tests/route_watch_etcd_test --etcd_endpoints=127.0.0.1:2379
# 并发安全：
cmake -S . -B build-tsan -G Ninja -DCMAKE_BUILD_TYPE=Debug -DSTORE_USE_ETCD=ON …
ctest --test-dir build-tsan -R route_watch_engine_test
```

## 9. 与 ST 的衔接（不在本方案实施）

`ClientSurvivesPrimaryKill` 增加两条断言即可证明推送机制（而非轮询兜底）在工作：
1. 杀 owner 后、**发起任何业务 Get 之前**，轮询 `client.RouteRevision()` 在 ≤5s 内自行推进；
2. 推进后的 revision == etcd `route_table` 的 mod_revision。
E8 是该断言的 UT 版；ST 版建议随本方案落地后另行提交。

## 10. 覆盖映射（需求 → 场景）

| 方案 v3 条款 | 场景 |
|---|---|
| §2.2 单 key watch、事件带全表、免 Get | S1,S6,S7,E1 |
| §2.3 P1 | S6–S11,E1 |
| §2.3 P2（200ms + single-flight） | S38–S44 |
| §2.3 P3（cursor+1 续传 + full-jitter） | S13–S18,E5 |
| §2.3 P4（compaction + uniform(0,5s)） | S19–S21,E2 |
| §2.3 P5（1h±20% + revision 比较重建） | S22–S27 |
| §2.3 路由单调性 | S8,S31,L1-5,E7 |
| §2.3 progress_notify + 2 周期判活 | S28–S30,E4 |
| §2.4 启动抖动 | L1-4（采样边界；启动路径在 ConnectToCvmSubmasters，另见 §1.2 非目标） |
| §2.4 serializable | S19,E6 |
| §2.4 限流 ≤1 次/10s | S41–S43 |
| 生命周期/并发安全 | S12,S17,S18,S34–S37 |
| 审查回归项 | S21（错误缓存×compaction）、S42（错误缓存） |

## 11. 分期与工作量

| 期 | 内容 | 预估 |
|---|---|---|
| P0 | 重构：engine/loader 抽取 + Tuning/Port/Clock + 默认值对拍 + 既有 ST 回归 | 1.5–2 人日 |
| P1 | L1 + L2 全量（45 例）+ FakePort/ManualClock | 2–3 人日 |
| P2 | L3（E1–E8，E4/E5 依赖自起 etcd helper） | 1–1.5 人日 |
| P3 | 回归项修复（错误缓存、compaction×限流）+ 断言翻转 + ST 增强 | 1 人日 |

## 12. 风险与对策

| 风险 | 对策 |
|---|---|
| 重构引入行为漂移 | §4.3 四条验收；循环体逐行搬移禁改判定；默认 Tuning 常量逐一相等 |
| 引擎线程与测试线程 rendezvous flake | 策略判定全走虚拟时钟；真实等待仅用于汇合且带 2s 兜底超时；失败输出 call_log 全序便于定位 |
| Fake 回调线程模型与 Go 层不一致 | S35/S37 用 DeliverFromThread + TSAN/ASAN 专项覆盖 |
| L3 依赖外部 etcd / etcdctl | 沿用既有 SKIP 模式；E4/E5 自起 etcd 失败时 SKIP 并在 CI 备注 |
| 随机数合规 | 生产 jitter 默认仍走 random.h；测试显式种子用既有 randomUniform(lo,hi,engine) 重载 |
| 用例规模膨胀导致维护成本 | 场景表即文档；每例只断言一个行为；命名 S# 与本文档互引 |

## 13. 明确不覆盖（及原因）

- gRPC proxy 合并扇出：etcd 基础设施行为，非本仓代码。
- 万 client 规模 / 真实 1h 兜底耗时：参数化后由 L2 覆盖决策正确性，规模属基准测试。
- `ConnectToCvmSubmasters` 的 namespace 发现与启动抖动：独立路径，建议另立 small UT（本方案仅 L1-4 覆盖采样边界）。
- Go wrapper 内部 goroutine 泄漏：由 L3 长跑 + 既有 etcd 层测试负责。