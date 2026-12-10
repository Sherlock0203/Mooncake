# RouteWatchLoop 测试补全方案（v2：零生产代码改动）

> 状态：设计稿 v2（待评审）。**v1 的引擎/Loader 重构方案作废**：按评审约束，
> 生产代码一行不改（不加 friend、不改常量、不抽接口），只新增 UT/ST 测试代码与测试注册。
> 日期：2026-12-09
> 对应需求：`submaster高可用方案_v3.md`（工作区根目录）§2「etcd watch 直接推送到 client + 1h 兜底」
> 被试代码（只读）：`client_service.cpp` `Client::RouteWatchLoop`（约 :1286-1419）、
> `master_client.cpp` `ReloadRouteTable` / `RefreshSubmasterRouting` / `ApplyRouteTable`（约 :1265-1369）

---

## 1. 约束与可行边界（已逐项核实）

### 1.1 硬约束

- **不修改任何生产代码**：包括头文件 friend 声明、常量、签名。仓内 test-peer 模式
  （`master_service.h:145` friend）不可用于 Client/MasterClient 新增访问点。
- 不使用 `#define private public` 类 hack（仓内无先例，ODR 风险）。
- 只允许：新增 `tests/` 下文件、测试专用头、CMake 测试注册。

### 1.2 公开 API 事实（决定技术路线）

| 事实 | 位置 | 含义 |
|---|---|---|
| `MasterClient::ReloadRouteTable / ApplyRouteTable / RouteRevision / RoutingNamespace / LoadRoutingFromEtcd` **public**；**`RefreshSubmasterRouting` 是 private**（master_client.h:1081 `private:` 之后，:1140） | master_client.h:190-194 | **Loader/单调性可纯 UT 直测**；**P2 的 200ms 等推送路径（R4/R5/R10）零改动约束下无法纯 UT 驱动**，转入残留登记（§6），行为级由 ST 的 STALE_ROUTE 重试路径间接覆盖 |
| `Client::Create` / `ConnectToMaster(entry)` / `GetSubmasterAddresses()` public | client_service.h:158, :1204, :850 | watch 循环可经公开路径启动；**`GetSubmasterAddresses()` 反映已应用路由表**（实现 :7002 直通 master_client_），是推送的黑盒观测点 |
| `ConnectToCvmSubmasters` 要求 `master_client_.Connect(address)` 成功至少一个 | client_service.cpp:1099, :1146 | **纯 etcd 环境起不了 Client watch 循环** → 这部分必须放 ST（真集群） |
| ST fixture 拥有每用例独占 etcd，且已有 SIGSTOP/SIGCONT 先例 | submaster_etcd_outage_test | 断流/重连场景可在 ST 安全操纵 etcd |
| 真 etcd UT 先例：`--etcd_endpoints` + 不可达 SKIP | cvm_controller_ha_test:60-100 | T1 层照抄该模式 |

### 1.3 黑盒技巧：「删 key 当 Get 探测器」

Loader/Refresh 路径是否真的发了 Get，黑盒不可直接计数。但有一个判定技巧：

> **先把 `route_table` key 从 etcd 删掉**。此后任何真实 Get 必然返回 NOT_EXIST；
> 若调用仍返回 OK/旧值，证明它走的是「等推送命中」或「10s 缓存复用」，**没有发 Get**。

用这个技巧可以把 v1 里依赖端口计数的断言（S38/S41/S42/S44）改写成纯黑盒断言。

---

## 2. 总体结构：两层测试 + 一处增强

```
T1  纯 UT：route_refresh_test（新二进制，外部 etcd，MasterClient 公开 API）
    └ P2 等推送/超时、10s 限流、错误缓存、单调性、布局拒绝、legacy 回退、并发正确性
    └ 真实时间即可测（最长窗口 10s），无需 master 进程
T2  新 ST：submaster_route_watch_test（新文件，SubmasterTestBase 真集群）
    └ watch 推送到达（业务 RPC 前）、etcd 断流续传、compaction 重载、多 client 隔离
T3  增强既有 ST：ClientSurvivesPrimaryKill 加「推送先于业务 RPC」断言
```

---

## 3. T1：route_refresh_test（UT，外部 etcd）

- 模式照抄 `cvm_controller_ha_test`：`DEFINE_string(etcd_endpoints, "127.0.0.1:12379", …)`、
  `GetEtcdSkipReason()` 不可达 SKIP、ctest 注册 `--etcd_endpoints=127.0.0.1:2379`、TIMEOUT 300。
- 每用例独占 namespace（`route_refresh_<case>_<pid>`），结束清理；**不 compact、不停 etcd**，
  对共享 etcd 安全。
- 路由表值直接用 `EtcdViewStore::SerializeRouteTable` 构造合法 fixed 表
  （owner 地址可以是不可达的假地址——本层不发业务 RPC，Connect 不参与）。
- 时间用真实时钟；10s 窗口用例真实等 ~11s，两个合计 ~22s，全二进制目标 < 60s。

| # | 场景 | 脚本 | 断言 | 对应 v1 |
|---|---|---|---|---|
| R1 | 单调性 | Apply(rev=100) 后 Apply(99)/(100)/(101) | 99/100 被拒（RouteRevision 不变），101 接受 | S31/S8 |
| R2 | 布局切换拒绝 | fixed 表安装后 Apply legacy 表（及反向） | INVALID_VERSION；旧路由保留 | S32 |
| R3 | legacy NOT_EXIST 回退 | `MOONCAKE_ENABLE_LEGACY_SUBMASTER_LAYOUT=1`（测试内 setenv）+ key 不存在 + route_revision==0 | 走 LoadLegacyRouteFallback；非 legacy 反例不走 | S45 |
| R4 | ~~P2 等推送命中且免 Get~~ **不可实施**：`RefreshSubmasterRouting` private，零改动约束下无法驱动 → 转 §6 残留 | — | — | S38 |
| R5 | ~~P2 超时落 Get~~ **不可实施**（同 R4）→ 转 §6 残留 | — | — | S39 |
| R6 | 10s 限流复用 | Reload OK(rev=R) → 删 key → 立即再 Reload | 第二次仍 OK（缓存值，未发 Get）；**真实等 11s** 后再 Reload → NOT_EXIST（窗口过期发了新 Get） | S41 |
| R7 | 【回归固化】错误缓存 10s | key 不存在 → Reload 得 NOT_EXIST → 1s 内写回合法 key → 再 Reload | **固化现状**：仍 NOT_EXIST（错误被缓存）；等 11s 后 Reload → OK。若将来修复，翻转断言 | S42 |
| R8 | 并发刷新正确性 | 装表后 10 线程并发 Refresh/Reload | 全部成功、RouteRevision 一致、无崩溃（TSAN 下跑）。**严格 single-flight 计数黑盒不可观测 → 降级**（见 §6） | S40 |
| R9 | 跨 ns 隔离 | ns-A 处于限流窗口（删 key 后缓存 OK）；ns-B 首次 Reload（key 在） | ns-B 立即拿到新值，不受 ns-A 窗口影响 | S43 |
| R10 | ~~previous 已被超越~~ **不可实施**（同 R4）→ 转 §6 残留 | — | — | S44 |
| R11 | 损坏值拒绝 | Apply 非法 JSON / partition_id 越界表 | 返回错误、RouteRevision 不变、旧路由保留 | S9 部分 |

## 4. T2：submaster_route_watch_test（新 ST 文件，真集群）

- 注册方式照抄 `tests/st/CMakeLists.txt` 既有 submaster 二进制（label `st,submaster`，TIMEOUT 3600）。
- fixture：`SubmasterTestBase`，3 master、1 etcd、copies=1、distinct host ids。
- **被试 client 用 `mooncake::Client` 公开 API**：`Client::Create` +
  `ConnectToMaster("etcd://<本用例 etcd>")`；观测点 `GetSubmasterAddresses()`。
  （ST 既有 `EnsureClient()` 的 RealClient 不暴露路由观测点，故新用例自建 Client；
  每用例只创建一次，遵守 §7.12「绝不在轮询里创建客户端」。）
- 路由表推进靠**真实集群动作**（杀 owner 触发接管），不手工伪造表——保证与生产语义一致。

| # | 场景 | 脚本 | 断言 | 对应 v1 |
|---|---|---|---|---|
| W1 | **推送先于业务 RPC（核心缺口）** | 建集群 → Client 连上 → 记录地址集合 A₀ → SIGKILL 某 owner → **不发任何 Get/Put**，轮询 `GetSubmasterAddresses()` | 地址集合在 ≤15s 内变化（victim 地址被 standby 取代）；**期间零业务 RPC ⇒ 变化只能来自 watch 推送**（STALE_ROUTE 路径未被触发） | E8/§9 |
| W2 | 推送内容正确 | W1 收敛后 | 老 key Get 可读、新 key Put 可写（与 ClientSurvivesPrimaryKill 同判据） | S6 集成 |
| W3 | etcd 断流续传 | Client 就绪 → SIGSTOP etcd 5s → SIGCONT → 再杀一个 owner | Client 地址集合再次收敛；期间已装路由保留（断流不清空） | S13/E5 |
| W4 | compaction 重载（**手工验证用例，不进 CI**） | Client 就绪 → SIGSTOP etcd → SIGCONT 后**立即** `etcdctl compact <当前rev>`（etcdctl 从 etcd 二进制同目录/PATH 找，找不到则手工跳过）→ 杀 owner 触发新表 | Client 最终收敛到最新表（ErrCompacted→Get 重载路径走通）。**时序有竞态：ctest 注册用 `--gtest_filter=-*CompactionReload*` 排除；手工运行时允许重试 3 次，结果人工判读** | S19/E2 |
| W5 | 重连有界收敛 | SIGSTOP etcd 30s（跨过若干退避档）→ SIGCONT | 恢复后 ≤30s 内 watch 续传可用（杀 owner 验证）；不断言精确退避值 | S14-S16 降级 |
| W6 | 同进程双 Client 隔离 | 两个 Client 实例连同集群 | 杀 owner 后两者都收敛；互不干扰（handle 隔离的行为级验证） | S36 降级 |

## 5. T3：既有 ST 增强（改测试文件，允许）

`submaster_failover_test.cpp` `ClientSurvivesPrimaryKill`（:644）在 `KillMaster(victim)` 之后、
第一个 `Get` 之前插入：

```cpp
// 推送证明：业务 RPC 之前，路由观测点必须自行收敛（watch 推送，而非 STALE_ROUTE 兜底）。
// 注意：EnsureClient 的 RealClient 无路由观测点，此断言用 W1 的独立 Client 承载；
// 若不愿在本用例引入第二个 Client，则本条由 W1 独立覆盖，此处仅加注释互引。
```

实施取两种之一：(a) 本用例内自建一个观测 Client（成本 +1 连接）；(b) 保持原用例不动，
推送证明完全由 W1 承载。**推荐 (b)**：不碰既有用例的时序假设，缺口由新用例补。

---

## 6. 残留风险登记（零改动约束下测不了的，如实列出）

| 项 | 原因 | 缓解 |
|---|---|---|
| **P2 等推送路径（R4/R5/R10：200ms 命中免 Get / 超时落 Get / previous 已超越）** | `RefreshSubmasterRouting` 是 **private**（master_client.h:1081/:1140），零改动约束无法驱动；唯一公开入口是收到 STALE_ROUTE 的 routed RPC | W2 的接管后 Get 会走 STALE_ROUTE→Refresh 重试路径（行为级间接覆盖）；精确断言留待允许重构时补；走查 :1355-1369 |
| P5 兜底精确调度（首次 uniform(0,1h)、周期 1h±20%） | 常量硬编码，真实等待 1h 不可行 | 代码走查清单（:1331/:1355 两处采样边界）；可选 nightly 长 soak（≥65min 观察一次兜底 Get，非 CI） |
| 20min 判活精确阈值 | 同上 | 走查 :1371-1372；W3/W5 覆盖「断流会重建」的行为级证据 |
| full-jitter 精确序列/上限 | 退避值不可观测 | W5 断言有界收敛；走查 :1414-1417 |
| **watch PUT 推送严格免 Get** | 黑盒无法让「Get 失败而 watch 正常」 | 事件带全表值由代码结构保证（:1311-1318 直接 Apply 事件值）；R4 已证明 Refresh 路径免 Get；W1 证明推送到达 |
| single-flight 严格合并计数 | Loader 静态状态不可观测 | R8 降级为并发正确性 + TSAN |
| cancel-before-recreate 顺序 / 回调生命周期 | 内部顺序不可观测 | W3/W5/W6 + **ASAN/TSAN 构建跑 T2**（use-after-free 会现形） |
| S21 compaction×限流最坏时延 | 依赖精确注入 | W4 仅手工验证（不进 CI）；走查 :1393-1412 |
| 启动抖动 uniform(0,2s) | 在 ConnectToCvmSubmasters，观测不到 | 走查 :1004 |

> 结论：零改动方案能覆盖 **P1 到达性、P2 全路径、P3 行为级续传、P4 尽力重载、单调性/布局/限流/错误缓存**；
> **精确时间参数与内部顺序类断言是残留**，以走查清单 + 可选 soak 兜底。若将来允许重构，
> v1 方案（git 历史可查）可把这些残留全部补齐。

## 7. 文件与注册

```
tests/route_refresh_test.cpp                 T1（add_executable + add_test --etcd_endpoints=127.0.0.1:2379
                                                + TIMEOUT 300，照抄 cvm_controller_ha_test 段）
tests/st/submaster/submaster_route_watch_test.cpp   T2（照抄既有 submaster ST 注册，label st,submaster；
                                                ctest COMMAND 追加 --gtest_filter=-*CompactionReload*
                                                把 W4 排除出 CI）
tests/st/CMakeLists.txt                      仅新增 T2 注册行
tests/CMakeLists.txt                         仅新增 T1 注册段
```

运行：

```bash
# T1（本机 etcd 在 2379）
ctest --test-dir build -R route_refresh_test --output-on-failure
# T2（CI 自动排除 W4）
ctest --test-dir build -R submaster_route_watch_test --output-on-failure
# W4 手工验证（需要 etcdctl；时序竞态人工判读，可重试）
./build/mooncake-store/tests/st/submaster_route_watch_test \
  --gtest_filter='*CompactionReload*'
# 内存/并发安全（T2 专项）
cmake -S . -B build-asan -G Ninja -DCMAKE_BUILD_TYPE=Debug \
  -DSTORE_USE_ETCD=ON -DUSE_TENT=ON -DBUILD_UNIT_TESTS=ON \
  -DCMAKE_CXX_FLAGS="-fsanitize=address" -DMOONCAKE_SPDIAG_SOURCE_DIR=$WS/spdiag
ctest --test-dir build-asan -R submaster_route_watch_test
```

## 8. 分期（无重构，直接写测试）

| 期 | 内容 | 预估 |
|---|---|---|
| P0 | T1 全量（R1–R11）+ CMake | 1–1.5 人日 |
| P1 | T2（W1–W6）+ CMake；W4 用 gtest_filter 排除出 CI，留手工运行入口 | 1.5–2 人日 |
| P2 | ASAN/TSAN 跑 T2 + 走查清单（§6）归档到本文档附录 | 0.5 人日 |
| 可选 | nightly soak（兜底/判活长窗口）；R7 修复后翻转断言（**修复本身另立 PR，不在本方案**） | 另议 |

## 9. 验收

1. `git diff` 生产目录（include/ src/）**零改动**；改动仅 tests/ 与两个 CMakeLists。
2. T1 在 etcd 可达时全绿、不可达时全 SKIP；T2 的 CI 用例（W1–W3、W5、W6）全绿；W4 不在 CI 内，手工验证结果记录归档。
3. 既有 UT/ST 全量回归不变（`run_ut_all.sh` / `run_st_all.sh`，注意 §8.4 已知失败项）。
4. §6 残留清单经评审确认接受；走查清单完成并记录。
5. 按 Mooncake/AGENTS.md：PR 披露 AI 参与，handoff 前对改动文件跑 PR-scoped pre-commit。
