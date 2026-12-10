# 第九章（Store 与 Client 故障）测试补全方案（零生产代码改动）

> 状态：设计稿（待评审）
> 日期：2026-12-10
> 对应需求：`submaster高可用方案_v3.md`（工作区根目录）§9「Store 与 Client 故障」
> 姊妹篇：`route-watch-loop-ut-design.md`（第二章，已落地提交 `5fca44a1`）
> 约束：**生产代码一行不改**（不加 friend、不改常量、不抽接口）；只新增 tests/ 文件与测试注册。
> 允许使用**既有** `MasterServiceTestPeer`（friend 声明早已在生产头文件中，使用它不构成改动）。

---

## 1. 缺口清单（来自 2026-12-08 覆盖盘点，本方案的输入）

9.1：① client 侧 lease 链路零测试；② nof_store_daemon 零测试；③ StoreIsolationWatchLoop 零测试；
④ SetSegmentIsolation 并发/CAS 失败路径；⑤ MountNoFSegment lease 缺失拒绝、SaveSegmentDescriptor
合并规则；⑥ ReportInvalidReplicaEndpoints 非 NoF 分支；⑦ store 故障 ST 完全空白；
⑧ 探测隔离「时间制 vs 次数制」语义无固化。
9.2：⑨ offboarding 全流程 E2E；⑩ client 3 次 ping 失败重连 / NEED_REMOUNT 响应；⑪ 杀 client→TTL 清理 ST。

## 2. 可行性事实（已逐项核实）

| 事实 | 位置 | 含义 |
|---|---|---|
| **当前构建 `USE_NOF=OFF`** | build/CMakeCache.txt | NoF 探测/daemon/NoF mount 用例全部**门控**：`#ifdef USE_NOF` + 运行时 SKIP；本机主链路测试不受影响 |
| `nof_store_daemon` 目标在 `STORE_USE_ETCD` 下即构建 | src/CMakeLists.txt:1140 | 二进制存在；但其 `set_register` 需要 master 侧 USE_NOF，否则注册后回滚循环 → daemon 用例必须整套 NOF 构建 |
| **内存段也走 store lease**：descriptor 发布时读 `stores/<te_endpoint>`，存在即 `store_lease_managed=true`、value 即 `store_instance_id` | master_service.cpp:3988-3998 | **lease→隔离→恢复 E2E 用普通 TCP client 内存段即可**，无需 NoF |
| `SetSegmentIsolation / SaveSegmentDescriptor / RegisterStoreWithLease / LoadActiveStoreRegistrations` 均 public static | etcd_view_store.h:49-57 | 纯 etcd UT 直测 CAS/合并规则，无需 master/client |
| `ReportInvalidReplicaEndpoints` public | master_service.h:1023（public 段） | 在进程 MasterService UT 直调 |
| 既有 peer：`client_liveness_records_` 访问、`ProcessClientOffboardingJob` 同步驱动、`SetNoFProbeFnForTesting`、NoF 挂载/失败计数 | master_service_test_peer.h:106-143, :570 | offboarding/liveness/探测门控 UT 无需新访问点 |
| `MasterServiceConfigBuilder::set_client_active_ttl_sec / set_client_suspicion_ttl_sec` public | master_config.h:1210-1217 | UT 可把 TTL 缩到 1s，真实时间秒级跑完 |
| ST：`CreateClientWithStore()`（RealClient 公开 API，tcp + etcd 入口）、`StopEtcd/WaitEtcdAlive/RestartMaster`、`PutOnSegment` | submaster_test_base.cpp:81、route_watch/failover 用例先例 | lease E2E 与重连用例的现成积木 |
| client 析构会 RevokeLease（优雅退出路径） | client_service.cpp:613-616 | 「进程崩溃」不能靠析构模拟 → 用 **etcd SIGSTOP 超 TTL** 或 **外部 lease 覆盖**两种手法（§4） |

## 3. 总体结构：三条主 track + 一条门控 track

```
E  纯 etcd UT：store_lease_etcd_test（ public static API，无需 master/client）
   └ SetSegmentIsolation CAS 矩阵、SaveSegmentDescriptor 合并规则、注册 lease 生命周期
U  在进程 MasterService UT：store_fault_service_test（既有 fixture + 既有 peer）
   └ 非 NoF 报错分支、offboarding 全流程、liveness 恢复、（NOF 门控）时间制固化
S  ST：submaster_store_fault_test（真集群，内存段承载 lease 链路）
   └ lease 过期→隔离→排除分配→自动恢复 E2E、incarnation 失配、优雅退出、跨 submaster 收敛、client 重连
N  门控 track（USE_NOF=ON 独立构建，本机暂不可跑）：daemon 行为 + NoF mount 拒绝 + 探测时间制
   └ 全部 #ifdef USE_NOF + SKIP；CI 无 NOF 构建时自动缺席，不红
```

## 4. 两个关键测试手法（零改动模拟「store 死亡」）

**手法 A：etcd SIGSTOP 超 TTL（真过期 + 真自愈）。**
client 的 store lease TTL=10s、续租 3s。`StopEtcd()` 15s → etcd 恢复后旧 lease 过期、
`stores/<endpoint>` key 消失；client 的 `StoreLeaseThreadMain` 在 keepalive 失败后
自动 GrantLease+重注册（**incarnation 不变**，仍是 client_id）→ leader 清隔离。
一次停顿同时驱动「过期→隔离→重注册→恢复」全链，且全部是生产真实路径。
副作用：master 注册 lease（TTL 3s）也过期重注册，CVM leader 可能换人——
`WaitAllMastersReady` 后断言，与 W3 先例一致；master_id 是 host:port，重注册不改分区归属。

**手法 B：外部 lease 覆盖（确定性隔离，不依赖停顿）。**
测试自己 `GrantLease(60)` + `RegisterStoreWithLease(ns, endpoint, "foreign-incarnation", lease)`
覆盖 key → `ReconcileStoreLeases` 判 `value != descriptor.store_instance_id` → 隔离（确定性、秒级）。
恢复：用 descriptor 里的原 `store_instance_id` 重新注册 → 清隔离。
测试期间用 `KeepAliveOnce` 维持测试 lease。此手法隔离的是「旧世代」，client 本体还活着——
恰好覆盖「新世代复用 endpoint 不误伤」的 recovered_endpoints 逻辑。

> 顺带发现（**不在本方案修**，登记为候选生产问题）：手法 B 若让外部 lease 自然过期而
> client 自身 lease 仍活着，key 消失但 `StoreLeaseThreadMain` 只查 keepalive 不查 key 存在性，
> 不会重注册 → 隔离无法自愈。生产中该 key 只有同一 client 写，触发条件罕见；
> 建议后续单独评审是否补「key 丢失自检」。E8 用例可固化此现状。

## 5. E track：store_lease_etcd_test（纯 etcd UT）

模式照抄 `cvm_controller_ha_test` / `route_refresh_test`：`--etcd_endpoints`、不可达 SKIP、
每用例独占 ns。descriptor 用 `SaveSegmentDescriptor` 直接构造（public）。

| # | 场景 | 脚本 | 断言 |
|---|---|---|---|
| E1 | 隔离拒绝活 store | descriptor(managed, instance=X) + 注册 key=X → `SetSegmentIsolation(true)` | 返回 TRANSACTION_FAIL，descriptor 不变 |
| E2 | 隔离失配世代 | 注册 key=Y(≠X) → isolate(true) | OK；isolated=true |
| E3 | 清隔离必须世代匹配 | isolated=true；key=Y → isolate(false) | INVALID_VERSION；key=X → OK |
| E4 | fence 失效 | 用不存在的 leader 注册 / term=0 | INVALID_PARAMS / TRANSACTION_FAIL，无写入 |
| E5 | descriptor CAS | 读后被第三方改 mod_revision 再 isolate | TRANSACTION_FAIL（内部重读+CAS，验证无脏写） |
| E6 | 合并规则：保留隔离 | isolated=true 的 descriptor 被 remount 覆盖写 | isolated 保持 true（:320-321） |
| E7 | 合并规则：拒绝换世代 | 同 segment_id、不同 store_instance_id 再 Save | INVALID_VERSION（:325-328） |
| E8 | 【现状固化】key 丢失而 client lease 活着 | 手法 B 覆盖后让外部 lease 过期；不重注册 | key 消失、隔离成立且**不自愈**（候选生产问题的 characterization，修复后翻转） |
| E9 | 注册 lease 生命周期 | GrantLease(2)+Register → 不续租等 4s | key 消失；LoadActiveStoreRegistrations 只返回活 key |
| E10 | 并发压力不变量 | 线程 A 循环重注册(X/Y 交替)，线程 B 循环 isolate/clear | 无崩溃；终态满足「isolated ⇔ 注册缺失或失配」；TSAN 下跑 |

## 6. U track：store_fault_service_test（在进程 MasterService UT）

复用 `master_service_test.cpp` 的 fixture 构造方式与**既有** peer；TTL 用 builder 缩到 1s。

| # | 场景 | 脚本 | 断言 |
|---|---|---|---|
| U1 | 非 NoF 报错→分配排除 | 挂两个内存段 A/B → `ReportInvalidReplicaEndpoints({A})`（public）→ 分配新副本 | 副本只落 B；A 进 invalid 集合（行为级） |
| U2 | 报错自愈 | U1 后对 A 重新 MountSegment | A 恢复可分配（MountSegment erase 自愈，:4454/:4971 注释语义） |
| U3 | 三形式插入 | 分别用 endpoint / segment_name / segment_id 上报 | 三种形式都生效（:13355-13367） |
| U4 | offboarding 全流程 | ttl=1/1；client 挂段 + 完成态 LOCAL_DISK 副本 + 内存副本 → 停 Ping | SUSPECTED→OFFLINE；段卸载、handle 清空、SSD 注销、liveness 记录移除（peer 观测） |
| U5 | offboarding 等 processing | U4 加一个 processing 中副本 | job 重试等待（`ProcessClientOffboardingJob` 返回 false），副本完成后才清理 |
| U6 | liveness 恢复 | suspected 后 Ping | RECOVERED_ACTIVE，资源保留（既有 client_liveness_test 的集成版，若重复可删） |
| U7 | 【NOF 门控】时间制固化 | interval=10/threshold=3，probe 注入恒失败；用报错队列 1s 节流加速连打 3 次失败 | **3s 时仍挂载**（时间 gate 未满 30s）；≥30s 后卸载。固化「时间制」现状，语义评审后翻转 |

## 7. S track：submaster_store_fault_test（ST，真集群）

fixture：3 master、1 etcd、copies=1、distinct host ids；store 用 `CreateClientWithStore()`
（TCP 内存段，§2 事实：同样走 lease 管理）。观测：etcd descriptor/注册 key（public 读）+
`PutOnSegment` 行为 + 管理端口指标（http_client 先例）。

| # | 场景 | 脚本 | 断言 |
|---|---|---|---|
| S1 | **lease 过期→隔离→自愈 E2E（核心）** | client 挂段 → 确认 key/descriptor(managed) → StopEtcd 15s → SIGCONT → WaitAllMastersReady | 恢复后先观察到 isolated=true（或日志 isolated），随后 client 自动重注册（value 不变）→ isolated=false；全程 ≤60s；期间 PutOnSegment(该段) 失败、恢复后成功 |
| S2 | incarnation 失配隔离+恢复 | 手法 B：foreign 覆盖 → 等 leader 5s 扫描 → 用原 instance 重注册 | isolated true→false；**新世代复用 endpoint 不被误排除**（recovered_endpoints：另挂一个同 endpoint 新段验证可分配） |
| S3 | 优雅退出≠隔离 | client.reset()（析构 RevokeLease + UnmountSegment） | 注册 key 消失、descriptor 被移除（非 isolated 残留）；其余 client 不受影响 |
| S4 | 跨 submaster 收敛 | S2 隔离期间，向**每个** master 分别发 PutOnSegment(该段) | 全部排除（StoreIsolationWatchLoop 各节点收敛）；恢复后全部可分配 |
| S5 | etcd 断流期间隔离决定冻结 | StopEtcd 期间观察 | descriptor 不变（静态稳定，无人能写）；恢复后才推进 |
| S6 | client 重连（9.2 心跳路径） | client 就绪 → KillMaster(所连 master) | 3 次 ping 失败后 re-discover（≤10s）；Put/Get 恢复；段在幸存 master 重新挂载（etcd mount entry 观测） |
| S7 | client TTL 清理资源释放 | 手法 A 变体：client 挂段后 StopEtcd 15s（client 租约与 master 租约同过期）| 恢复后 store 侧隔离/清理收敛；容量指标回落（管理端口 /metrics） |

> S1/S7 的 etcd 停顿会连带 master 重注册与 leader 切换，判据一律在 `WaitAllMastersReady`
> 之后取；每用例只创建一次 client（§7.12 规矩）。

## 8. N track（USE_NOF=ON 门控，本机暂不可跑）

全部 `#ifdef USE_NOF` + 运行时 SKIP；需要 SPDK 依赖的独立构建，CI 无该构建时自动缺席。

| # | 场景 | 要点 |
|---|---|---|
| N1 | daemon 独占创建 | 起两个 daemon 同 endpoint → 第二个 exit 1 + "Another Store owns endpoint" |
| N2 | daemon lease 丢失→新 incarnation | SIGKILL daemon → key 过期消失 → 重启 → value 是新 UUID；旧 descriptor 隔离、新段可挂 |
| N3 | daemon 冲突退出 | keepalive 失败且 key 被他人持有 → exit 1（**顺带固化「退出不 unregister」现状**，审查问题 P4） |
| N4 | MountNoFSegment lease 缺失拒绝 | 无注册 key 时 mount → 拒绝（:5027-5032） |
| N5 | NoF 隔离→unmount | S2 手法作用于 NoF 段 → TryUnmountNoFSegmentByHeartbeat("store_lease_expired") 生效 |

## 9. 残留登记（零改动约束下不覆盖）

| 项 | 原因 | 缓解 |
|---|---|---|
| 真「client 进程崩溃」（SIGKILL 带 store 的独立进程） | ST client 在测试进程内，析构走优雅路径；无 store-client 子进程 helper | 手法 A/B 在 etcd 层等价模拟死亡；U4/U5 覆盖清理机制 |
| client 侧 `StoreLeaseThreadMain` 的精确 3s 节拍/锁内 RPC 时延 | 私有线程不可注入 | S1 行为级覆盖（过期能自愈）；走查 :1579-1627 |
| `StoreIsolationWatchLoop` 600s 对账周期精确值 | 常量硬编码 | S4 覆盖事件驱动收敛；周期路径走查 :15734 |
| unmount 失败重试最坏 600s（审查问题 P2） | 需要注入 PrepareUnmount 失败 | 登记为候选生产问题，修复另立 PR |
| N track 全部 | 本机 USE_NOF=OFF | 有 NOF 构建的机器上跑；CI 门控缺席 |

## 10. 文件与注册

```
tests/store_lease_etcd_test.cpp        E（add_executable + --etcd_endpoints=127.0.0.1:2379 + TIMEOUT 300）
tests/store_fault_service_test.cpp     U（add_store_test；NOF 用例 #ifdef 门控）
tests/st/submaster/submaster_store_fault_test.cpp   S（glob 自动注册，label st,submaster）
```

运行：

```bash
ctest --test-dir build -R 'store_lease_etcd_test|store_fault_service_test' --output-on-failure
ctest --test-dir build -R '^mooncake_store_st_submaster_store_fault_test$' --output-on-failure
# TSAN（E10/U4 并发专项）：Debug + -fsanitize=thread 独立构建
```

## 11. 分期

| 期 | 内容 | 预估 |
|---|---|---|
| P0 | E track（E1–E10）+ CMake | 1 人日 |
| P1 | U track（U1–U6；U7 NOF 门控） | 1–1.5 人日 |
| P2 | S track（S1–S7） | 2 人日（S1/S7 停顿调参占大头） |
| P3 | N track 编写（本机 SKIP，NOF 机器验证）+ 候选生产问题清单归档（E8/P2/P4） | 1 人日 |

## 12. 验收

1. 生产目录（include/ src/）零改动；仅 tests/ 与 CMakeLists。
2. E/U 在 etcd 可达时全绿、不可达 SKIP；S 全绿（每用例 <300s）；N 在无 NOF 构建时缺席不红。
3. 既有 UT/ST 回归不变（重点：nof_heartbeat_test、cvm_controller_ha_test、submaster_failover_test）。
4. 三个候选生产问题（E8 key 丢失不自愈、unmount 重试 600s、daemon 冲突退出不 unregister）
   以 characterization/走查记录归档，**修复不在本方案**。
5. PR 披露 AI 参与；handoff 前对改动文件跑 PR-scoped pre-commit（工具链缺失时按第二章先例做手工等价检查并记录）。