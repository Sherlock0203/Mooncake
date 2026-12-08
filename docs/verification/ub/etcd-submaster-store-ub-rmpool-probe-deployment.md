# 部署教程：etcd + submaster + store（TENT UB rm_pool + 链路探测）

- 基线：`reliable_dev_p1` @ `7166976d`（2026-12-08 核实，所有配置键/闸门/日志均对照当前代码）
- 适用：**真机 UB 环境**（openEuler + OLK-6.6 UB 内核 + liburma）。WSL/无 UB 硬件只能跑
  `USE_UB_MOCK` 单测，不适用本教程。
- 目标形态：3 节点，每节点运行 1 个 etcd 成员 + 1 个 submaster（`mooncake_master`）+
  1 个存储节点（store client，`mooncake_client`，protocol=ub）；数据面走 TENT UB
  **rm_pool（jetty 池化）+ 链路探测（probe）**。
- 关联文档：总设计 `docs/analyze/tent-ub-post-poll-threadpool-design.md` §9（探测）、
  工作区 `AGENTS.md` §7（submaster HA 深读）/§8（跑测）。

```
            etcd 集群（3 成员，2379/2380）
           /            |             \
  node1 submaster   node2 submaster   node3 submaster     ← 控制面：1024 分区互备
  node1 store-client  node2 store-client  node3 store-client ← 数据面：TENT UB rm_pool+probe
           \______________ UB 物理链路 ______________/
```

## 0. 先读：三个决定成败的模式事实

1. **rm_pool 是 fail-closed 的显式选择**。配置闸门（`tent/include/tent/transport/ub/params.h`
   `FromConfig`）要求同时满足：`trans_mode=rm`、`runtime_profile=rm_pool`、
   `jetty_pool/enable=true`、`jetty_pool/force_disable=false`、
   `jetty_pool/business_desired_serving>=1`。任何一条不满足，install 直接报错退出，
   **不会静默降级**。RM profile 强制 `physical_only=true`（只用物理口，bonding/ubagg
   设备被过滤）。
2. **rm_pool 不自动开探测**（params.h M-3 注释：探测是独立决策）。要链路探测必须显式
   `transports/ub/probe/enabled=true`。
3. **无拓扑声明时探测自动进入"已连接链路学习"模式**（`ub_transport.cpp` install：
   `learn_connected`）：不配置 `probe/topology` 声明、不注入 provider 时，install 自动置
   `provider=standalone`、`dynamic_edges=true`、`monitor_connected_paths=true`，
   **随业务 RM endpoint 建连学习探测边**。前提：RM 运行时 + `probe/jfc_mode=dedicated`
   （默认值）。含义：**没有业务连接就没有探测边**；探测不是全网状主动扫描。

## 1. 前提条件

### 1.1 硬件与内核（每个节点）

- UB 网卡（UBC），内核为带 UB 子系统的 OLK-6.6：`ubcore`/`uburma`/`udma` 模块加载，
  `/sys/class/ubcore` 存在，`/sys/bus/ub/devices/<uent>/port<N>/linkup` 可读
  （输出 `Phy State: X, DL State: Y`）。
- **非 bonding 物理口**：rm_pool 与探测都只走物理口（`physical_only=true`；探测枚举
  过滤 bond）。ubagg 聚合设备不在本教程范围。
- 设备必须 advertise RM 传输模式：install 期逐设备检查
  `capabilities.transport_modes & RM`，不满足报
  `runtime_profile=rm_pool requires devices that support the RM transport mode`。
- liburma 用户态库：`urma_api.h` + `urma_ubagg.h` 可被 CMake 找到（否则设
  `URMA_ROOT`/`UMDK_ROOT`）。

### 1.2 工具链（构建机）

| 依赖 | 版本/位置 | 用途 |
|---|---|---|
| Go | 1.26.10，`/usr/local/go`；`GOPROXY=https://goproxy.cn,direct` | etcd c-shared wrapper |
| etcd | 3.5.21，`/usr/local/bin/etcd`（etcdctl 同版本） | HA 后端 |
| cmake + ninja | 发行版即可 | 构建 |
| SpDiag 源码 | 工作区 `spdiag/`（detached `46b7b843`） | 离线构建必传，否则 FetchContent 联网拉取 |

## 2. 构建

```bash
cd $WS/Mooncake    # $WS = 工作区根目录
cmake -S . -B build -G Ninja \
  -DCMAKE_BUILD_TYPE=RelWithDebInfo \
  -DUSE_TENT=ON -DUSE_UB=ON \
  -DSTORE_USE_ETCD=ON \
  -DBUILD_UNIT_TESTS=ON \
  -DMOONCAKE_SPDIAG_SOURCE_DIR=$WS/spdiag
cmake --build build --target mooncake_master mooncake_client --parallel
```

产物：`build/mooncake-store/src/mooncake_master`、`build/mooncake-store/src/mooncake_client`。
首次全量构建约 21 分钟（12 核 `-j6` 实测，见工作区 AGENTS.md §8.2）。

> `STORE_USE_ETCD=OFF` 时 submaster 相关能力不编译；`USE_TENT=OFF` 时没有 TENT 引擎，
> 本教程的 rm_pool/probe 无从谈起。二者必开。

冒烟测试工具（可选）：Python `store` binding（mooncake-wheel）+
`mooncake-store/benchmarks/store_kv_bench.py`。

## 3. 部署 etcd

每节点一个成员，组成 3 节点集群（示例 IP：node1=10.0.0.1，node2=10.0.0.2，node3=10.0.0.3）。
以 node1 为例（static bootstrap）：

```bash
ETCD_NAME=node1
LOCAL_IP=10.0.0.1
ALL="node1=http://10.0.0.1:2380,node2=http://10.0.0.2:2380,node3=http://10.0.0.3:2380"

etcd --name $ETCD_NAME \
  --data-dir /var/lib/mooncake-etcd \
  --listen-client-urls http://$LOCAL_IP:2379,http://127.0.0.1:2379 \
  --advertise-client-urls http://$LOCAL_IP:2379 \
  --listen-peer-urls http://$LOCAL_IP:2380 \
  --initial-advertise-peer-urls http://$LOCAL_IP:2380 \
  --initial-cluster $ALL \
  --initial-cluster-token mooncake-prod \
  --initial-cluster-state new \
  --quota-backend-bytes 8589934592   # 8GiB：OpLog 批次会持续增长，配额别用默认 2GiB
```

node2/node3 改 `--name` 与 IP，其余相同。验证：

```bash
etcdctl --endpoints=http://10.0.0.1:2379,http://10.0.0.2:2379,http://10.0.0.3:2379 \
  endpoint health --cluster
etcdctl ... endpoint status --cluster -w table   # 确认有且仅有一个 leader
```

> 单节点 etcd 也能跑通全流程（ST 就是这么做的），但生产建议 3 成员：
> submaster 的成员租约、静态断连证明（多数派）都依赖 etcd 可用性。
> etcd 全断时 submaster 只有 60s 静态写预算（AGENTS.md §7.12），读不受影响。

## 4. 部署 submaster 集群（每节点 1 个 mooncake_master）

**flag 组合的权威样例是 ST 的 `BuildMasterArgs`**
（`mooncake-store/tests/st/cluster/submaster_cluster.cpp:468`）。node1 示例：

```bash
MOONCAKE_HOST_ID=node1 \
./build/mooncake-store/src/mooncake_master \
  --enable_ha=true \
  --ha_backend_type=etcd \
  --etcd_endpoints=10.0.0.1:2379;10.0.0.2:2379;10.0.0.3:2379 \
  --ha_mode=submaster \
  --cluster_id=prod1 \
  --enable_oplog=true \
  --expected_submaster_count=3 \
  --submaster_standby_copies=1 \
  --rpc_address=10.0.0.1 --rpc_port=50051 \
  --metrics_port=9003 --cvm_http_port=9004 \
  --root_fs_dir=/var/lib/mooncake/master/store \
  --log_dir=/var/log/mooncake/master
```

node2/node3 相同，只改 `MOONCAKE_HOST_ID`、`rpc_address`、各端口与目录。

**必须注意的启动约束**（`master.cpp` 校验，违反直接退出）：

| 约束 | 说明 |
|---|---|
| `rpc_address` 不能是 `0.0.0.0` | master_id = "host:rpc_port"，要可被对端直连 |
| `enable_ha` + `ha_backend_type=etcd` + `enable_oplog` + 非空 `cluster_id` 缺一不可 | 否则报 `--ha_mode=submaster requires etcd HA, enable_oplog=true, ...` |
| `submaster_standby_copies ∈ {1,2}` | 3 节点建议 1（每分区 1 个跨机 standby） |
| **每节点 `MOONCAKE_HOST_ID` 必须不同** | 同 host_id 视为同机 → **一个 standby 都配不出来**（AGENTS.md §7.12） |
| 连不上 etcd 不允许退回单主 | 日志 `refusing single-leader fallback`，进程退出 |
| 可选 `MOONCAKE_AZ` | standby 优先跨 AZ 配对 |

**启动时序**：成员集合稳定 `bootstrap_quiet_period`（默认 10s）后，CVM leader
（最早注册者）才写 `cluster_meta` 并一次性创建 1024 个分区（每 32 条一个事务）。
三个 master 尽量在 10s 窗口内先后拉起；迟到成员会触发再平衡（join 稳定 60s 后才迁）。

**验证（不需要连 master）**：

```bash
E=http://10.0.0.1:2379
etcdctl --endpoints=$E get /cvm/prod1/cluster_meta            # schema_version=1
etcdctl --endpoints=$E get --prefix /cvm/prod1/partitions/ | grep -c primary_id   # 1024
etcdctl --endpoints=$E get /cvm/prod1/route_table | head -c 400
# 每个 master 的管理端口（不是 CVM 端口！）：
curl -s http://10.0.0.1:9003/health    # JSON: service_ready=true
```

判据：分区按 `create_revision` 轮转（`partition_id % 3`），各成员分区数差 ≤1；
每分区 `standby_ids` 恰有 1 个**跨机**成员；日志出现
`CvmController became leader: master_id=..., term=...`。
CVM 端口 9004 的 `/health` 只返回纯文本 `OK`，看角色必须打 9003。

## 5. TENT UB 配置：rm_pool + 链路探测（存储节点侧）

TENT 配置经 **`MC_TENT_CONF`**（JSON 字符串或文件路径）加载，环境变量
**`MC_URMA_TRANS_MODE`** 在其后覆盖模式（`tent/src/common/config.cpp:205-303`）。

### 5.1 推荐配置文件

`/etc/mooncake/tent-ub-rmpool-probe.json`：

```json
{
  "transports": {
    "ub": {
      "enable": true,
      "physical_only": true,
      "trans_mode": "rm",
      "runtime_profile": "rm_pool",
      "jetty_pool": {
        "enable": true,
        "business_desired_serving": 6
      },
      "probe": {
        "enabled": true,
        "jfc_mode": "dedicated",
        "interval_ms": 1000,
        "timeout_ms": 1000,
        "backoff_max_ms": 30000,
        "failure_threshold": 3,
        "peer_budget": 4
      }
    }
  }
}
```

要点：

- **不写 `probe/topology` 声明、不写 `probe/provider`** → install 自动进入
  learn-connected 模式（§0 事实 3）：provider 自动 standalone、动态边、监控已连接路径。
  这是当前代码推荐的免声明部署形态（提交 `aba0533c`/`285671b2`）。
- `device_identities` 可不配：install 时从 provider 发现**自动导入**并回写配置源文件
  （日志 `UB auto-imported N device identities`；显式配置优先）。
- `jfc_per_context`/`poller_count` 在 rm_pool 下默认收敛为 1（params.h：一个 JFC
  服务 Context 内全部收发 Jetty），无特殊需求不要覆盖。
- 探测参数上表即代码默认值（`probe_types.h:357-383`），写出来是为了显式可审计。
  `stop_on_recovery=true`、`recover_success_threshold=1` 是**固定值**，配其它值会被拒绝。

### 5.2 环境变量等价/覆盖

```bash
export MC_USE_TENT=1                          # 启用 TENT 引擎（transfer_engine.cpp:550）
export MC_TENT_CONF=/etc/mooncake/tent-ub-rmpool-probe.json
# 可选快捷方式：MC_URMA_TRANS_MODE=rm_pool 会置 trans_mode=rm + runtime_profile=rm_pool
# + jetty_pool.enable=true，但【不会】开 probe —— probe 仍必须由 JSON 显式开启。
```

### 5.3 配置约束速查（违反即 install 失败，错误信息原文可 grep）

| 约束 | 错误信息关键词 |
|---|---|
| rm_pool ⇒ trans_mode=rm | `runtime_profile=rm_pool requires trans_mode=rm` |
| rm_pool ⇒ jetty_pool/enable=true | `requires jetty_pool/enable=true` |
| force_disable=true 一票否决 | `rejected while jetty_pool/force_disable=true` |
| desired_serving ≥ 1 | `business_desired_serving >= 1` |
| probe timeout ≤ interval | `probe/timeout_ms must be <= ... interval_ms` |
| probe backoff_max ≥ interval | `probe/backoff_max_ms must be >= ...` |
| probe jfc_depth ≥ 8 | `probe/jfc_depth must be >= 8` |
| standalone provider ⇒ dedicated JFC | `provider=standalone requires ... jfc_mode=dedicated` |
| 自动探测 ⇒ RM + dedicated | `automatic UB probing requires RM and a dedicated probe JFC` |
| 声明拓扑 ⇒ standalone + RM + 禁 device_filter | `declared probe topology requires ...` |
| 设备不支持 RM | `requires devices that support the RM transport mode` |

> 实验用途的 `probe/test/periodic_all`（忽略 HEALTHY 不探、全路径周期探测）
> **生产禁用**（总设计 §9.4）；它要求 probe/enabled=true 且启动打 warning。

## 6. 启动存储节点（store client）

每节点：

```bash
export MC_USE_TENT=1
export MC_TENT_CONF=/etc/mooncake/tent-ub-rmpool-probe.json
# 可选：本分支新增的 UB 口观测哨兵（纯日志，不影响数据面）
export MC_UB_PORT_WATCH=true

./build/mooncake-store/src/mooncake_client \
  --host=10.0.0.1:50071 \
  --metadata_server=P2PHANDSHAKE \
  --protocol=ub \
  --device_names=<UB 设备名，逗号分隔> \
  --master_server_address=etcd://10.0.0.1:2379;10.0.0.2:2379;10.0.0.3:2379 \
  --global_segment_size=4GB --local_buffer_size=1GB \
  --port=50072
```

要点（全部对照代码核实）：

- **`--master_server_address=etcd://...` 是 submaster 客户端的正确入口**
  （权威样例 `tests/st/submaster/submaster_test_base.cpp:89`）。
  **endpoint 格式用裸 `host:port`，分隔符 `;`（或 `,`，wrapper 会归一为 `;`，
  `mooncake-common/etcd/etcd_wrapper.go:329`）；不要在 `etcd://` 后再套 `http://`**
  （入口解析按第一个 `://` 切分，剩余部分原样交给 etcd 客户端；裸 host:port
  是 ST 验证过的形态）。客户端先等单主
  leader view（最多 30s），submaster 集群不发布单主 view → 转 CVM 注册表
  （`ConnectToCvmSubmasters`），再经 `GetFsdir` 解析 `cluster_id` 并
  `LoadRoutingFromEtcd` 加载全量 1024 分区路由（`client_service.cpp:1230-1285`）。
  **客户端只创建一次**，不要在重试循环里反复建。
- `--protocol=ub` → `installTransport("ub")`（`client_service.cpp:1849`）→ TENT UB
  transport install（§5 配置在此生效）。`--device_names` 传真实 UB 设备名
  （`/sys/class/uburma` 下的名字）；**不要用默认的 `bonding_dev_0`**（那是 bonding
  遗留默认值，与 physical_only 冲突）。TENT 侧设备身份仍会自动导入。
- `--host` 用可路由 IP:port（P2PHANDSHAKE 握手端口嵌在 local hostname 里），
  不要 0.0.0.0。
- 嵌入式形态（业务进程经 pyclient/C API 用 RealClient）同理：`setup_real(...,
  protocol="ub", master_server_addr="etcd://...")`，环境变量一致。
- `MC_UB_PORT_WATCH*` 哨兵（本分支 S1–S3）：启动快照 + xalarm 1016 订阅（需
  sysSentry/libxalarm，缺失自动降级纯 sysfs）+ 每 3s 打印 `event=ub_port_state*`。
  纯观测，不驱动故障链。

## 7. 端到端验证

### 7.1 install 证据（存储节点日志，缺一不可）

```bash
grep -F "UB runtime selection" client.log
# 期望：UB runtime selection: mode=pooled_rm profile=rm_pool trans_mode=rm
#       jetty_pool=on probe=on force_disable=false
grep -F "UB auto-imported" client.log        # 设备身份自动导入
```

`probe=off` 或 `mode=rm_legacy` 说明配置没生效（检查 MC_TENT_CONF 路径/JSON 合法性，
解析失败只打 WARNING 不退出，**容易静默走默认**）。

### 7.2 数据面冒烟（put/get 读回校验）

```bash
python3 mooncake-store/benchmarks/store_kv_bench.py \
  --scenario verify_write \
  --local-hostname 10.0.0.1:50073 \
  --metadata-server P2PHANDSHAKE \
  --master-server etcd://10.0.0.1:2379;10.0.0.2:2379;10.0.0.3:2379 \
  --protocol ub --device-name <UB 设备名> \
  --nr-objects 128 --write-objects 128
```

（同样需要 `MC_USE_TENT=1` + `MC_TENT_CONF`。）读回校验通过 = 路由、分区 owner、
UB RM 数据路径全通。

### 7.3 探测证据

业务连接建立后（learn-connected 模式的前提），日志应出现：

```bash
grep -F "UB probe path state:" client.log      # 路径健康状态迁移
grep -F "UB probe campaign" client.log         # 业务错误触发的 peer 核验（entry/summary）
grep -F "UB probe: context" client.log         # context 可用性
```

健康状态机（总设计 §9.2）：`ELIGIBLE_UNVERIFIED → HEALTHY → ISOLATED → RECOVERING →
HEALTHY`。注意三条纪律：

- 合格业务成功只能把 UNVERIFIED 提升为 HEALTHY，**不能解除 ISOLATED**；
  隔离只能靠当前代次 probe 成功 + 恢复门禁（§9.5）。
- **probe 成功 ≠ 物理端口 GOOD**（§9.6 证据契约）：WRITE probe 只证明探测配置可用，
  端口/节点级证据交控制面核验。
- 无业务连接 → 无探测边 → 无 probe 日志，这是 learn-connected 模式的正常状态，
  不是故障。

### 7.4 submaster 故障接管演练

写一个 key → 等 standby 追平（`etcdctl get --prefix /cvm/prod1/standby_progress/`
追上 `.../durable_prefix`）→ `kill -9` 该分区 primary 的 master。硬判据
（AGENTS.md §7.9，ST 已固化）：

- `epoch == before+1`，`cold_epoch` 不变；
- `oplog_fence/<pid> == "<新owner>|<新epoch>"`；`partition_ready/<pid>` 被消费；
- 日志 `event=partition_takeover ... path=warm_standby` +
  `event=partition_ready_report ... status=ready`；
- route_table 重发布；老 key 可读、新 key 可写；客户端只需重试，不必重建。

### 7.5 UB 链路故障演练

**物理 down / 对端 shutdown** 才会触发内核事件与真实 CQE 错误
（`dcat_ub` 强写寄存器不触发任何事件——已核实基线，勿用于演练判定）。预期：

- 业务错误 → 对应 PathVersion 隔离 + 该 peer 唯一 campaign（§9.3）；
- 探测按 `interval << (failures-1)` 指数退避（上限 backoff_max_ms）；
- 链路恢复 → 当前代次 probe 成功 + 门禁 → RECOVERING → HEALTHY，停止该路径周期任务；
- 若同时部署了 sysSentry 全链路，`MC_UB_PORT_WATCH` 哨兵日志会给出
  `event=ub_port_down`（xalarm 事件或 ≤3s sysfs 对账）。

## 8. 常见故障速查

| 现象 | 原因/处置 |
|---|---|
| master 启动即退，`requires etcd HA, enable_oplog=true...` | flag 组合不全，按 §4 补齐 |
| `refusing single-leader fallback` | etcd 不可达；先修 etcd |
| 分区全有 primary 但 `standby_ids` 全空 + `under_replicated` 告警 | 所有 master 同 host_id（忘设 MOONCAKE_HOST_ID）；或 `MC_STANDBY_MUTUAL_PAIRING=0` |
| install 报 `UB transport is disabled by configuration` | JSON 里 `transports/ub/enable` 缺失/false |
| install 报 §5.3 表中任一闸门 | 按表修配置；全部 fail-closed，不会降级 |
| `probe=off` 但想要探测 | rm_pool 不强制 probe（M-3）；显式 `probe/enabled=true` |
| 客户端 30s 后才连上 | submaster 无单主 view，等满 leader-view 超时才转 CVM 注册表，属预期 |
| 写返回 `UNAVAILABLE_IN_CURRENT_STATUS` + `submaster self-fenced` | etcd 断连超 60s 静态写预算；恢复 etcd 后自动续 |
| etcd `no_space`/`near_quota` 告警 | OpLog 增长超配额；开 `--enable_oplog_snapshot=true` + 共享对象存储（快照教程另见 ST submaster_snapshot_test 形态），或调大 quota |

## 9. 参考

- 配置闸门/探测装配：`tent/include/tent/transport/ub/params.h`、
  `tent/src/transport/ub/ub_transport.cpp`（install）、
  `tent/src/common/config.cpp`（MC_TENT_CONF / MC_URMA_TRANS_MODE）
- 探测语义：`docs/analyze/tent-ub-post-poll-threadpool-design.md` §9、
  `tent-ub-probe-link-detail-design.md`、`tent-ub-probe-standalone-supply.md`
- submaster flag 权威样例：`tests/st/cluster/submaster_cluster.cpp:468`；
  客户端 etcd 入口样例：`tests/st/submaster/submaster_test_base.cpp:89`
- HA 行为/判据/观测面：工作区 `AGENTS.md` §7（深读）、§8（跑测脚本）
- 冒烟工具：`benchmarks/store_kv_bench.md`
- UB 口观测哨兵（可选）：`docs/analyze/store-ub-link-watch-design.md`
