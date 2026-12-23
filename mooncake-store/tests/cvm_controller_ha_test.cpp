// CvmController 互环备高可用集成测试（P1-1 补测）。
//
// 针对可靠分支控制面核心路径的端到端验证（真实 etcd 后端，单进程内运行
// 多个 CvmController 实例，etcd 不可达时按 high_availability_test.cpp 的
// 范式整体跳过）：
//   1) bootstrap 静默期 + 选主（create_revision 最早者为 leader）
//   2) 死主接管状态机（A 挂 → B 挂 → C 接管，warm 路径）
//   3) 无存活 standby 的 cold 接管 + history_lost 冷启动 CAS
//   4) oplog_fence 值跟随 owner/epoch 推进（fencing 契约）
//   5) route_table 随接管单调推进且 owner 正确
//   6) TryRebalance：新成员加入触发迁移、pause/pin 阻断、manual 队列
//   7) ScheduleSnapshots：接管后按 partition 调度快照且优先 standby 执行
//   8) CvmHttpServer：/health /partitions /reshard /rebalance/pause 端点
//
// 反亲和：所有实例运行在同一进程，通过不同 loopback 地址
// （127.0.0.2/3/4）让 HostOfAddress 产出不同主机，绕开 standby 同机排除。

#include <gflags/gflags.h>
#include <glog/logging.h>
#include <gtest/gtest.h>

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <chrono>
#include <cstdlib>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include "cvm/cvm_controller.h"
#include "cvm/cvm_keys.h"
#include "cvm/cvm_types.h"
#include "cvm/etcd_view_store.h"
#include "etcd_helper.h"
#include "ha/oplog/oplog_batch_types.h"

DEFINE_string(etcd_endpoints, "127.0.0.1:12379",
             "Etcd endpoints for CvmController HA tests");

namespace mooncake::test {
namespace {

using cvm::CvmController;
using cvm::EtcdViewStore;
using cvm::PartitionAssign;
using cvm::PartitionLayout;
using cvm::PartitionSnapshotJob;
using cvm::PartitionState;
using cvm::PinnedPartition;
using cvm::RebalanceControl;
using cvm::ReshardIntent;
using cvm::RouteTable;
using mooncake::ErrorCode;

constexpr int kDefaultTimeoutMs = 120000;

// ---------------------------------------------------------------------------
// etcd 可用性探测（不可达则跳过全部用例）。
#ifdef STORE_USE_ETCD
std::once_flag g_etcd_probe_once;
bool g_etcd_available = false;

void ProbeEtcdAvailability() {
    ErrorCode err = EtcdHelper::ConnectToEtcdStoreClient(FLAGS_etcd_endpoints);
    if (err != ErrorCode::OK) {
        LOG(WARNING) << "Failed to initialize etcd client, skipping tests.";
        g_etcd_available = false;
        return;
    }
    std::string val;
    EtcdRevisionId rev = 0;
    err = EtcdHelper::Get("cvm_ha_probe_connection_key", 20, val, rev);
    if (err == ErrorCode::ETCD_OPERATION_ERROR) {
        LOG(WARNING) << "Etcd not reachable at " << FLAGS_etcd_endpoints
                     << ", skipping CvmController HA tests.";
        g_etcd_available = false;
        return;
    }
    g_etcd_available = true;
}

std::optional<std::string> GetEtcdSkipReason() {
    std::call_once(g_etcd_probe_once, ProbeEtcdAvailability);
    if (!g_etcd_available) {
        return "Etcd server not reachable at " + FLAGS_etcd_endpoints;
    }
    return std::nullopt;
}
#else
std::optional<std::string> GetEtcdSkipReason() {
    return "Etcd HA backend is not enabled in this build";
}
#endif

// ---------------------------------------------------------------------------
// 通用等待工具。

template <typename Predicate>
bool WaitFor(Predicate pred, int timeout_ms, const std::string& what) {
    const auto deadline = std::chrono::steady_clock::now() +
                          std::chrono::milliseconds(timeout_ms);
    while (std::chrono::steady_clock::now() < deadline) {
        if (pred()) {
            return true;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
    if (!pred()) {
        LOG(WARNING) << "WaitFor timeout (" << timeout_ms
                     << "ms): " << what;
        return false;
    }
    return true;
}

// ---------------------------------------------------------------------------
// 测试台架：一批控制器 + 观测工具。

struct ControllerHaHarness {
    std::string ns;
    std::map<std::string, std::unique_ptr<CvmController>> controllers;

    explicit ControllerHaHarness(std::string namespace_name)
        : ns(std::move(namespace_name)) {}

    CvmController* Start(const std::string& id, const std::string& address,
                         uint16_t http_port = 0, bool snapshots = false) {
        CvmController::Config cfg;
        cfg.cluster_namespace = ns;
        cfg.master_id = id;
        cfg.address = address;
        cfg.bootstrap_quiet_period = std::chrono::milliseconds(1500);
        cfg.sync_interval = std::chrono::milliseconds(300);
        cfg.registration_lease_ttl_sec = 2;
        cfg.rebalance_join_stable = std::chrono::milliseconds(500);
        cfg.rebalance_max_inflight = 2;
        cfg.standby_copies = 1;
        cfg.enable_snapshots = snapshots;
        cfg.snapshot_interval_seconds = 1;
        cfg.snapshot_max_inflight = 2;
        cfg.http_host = "127.0.0.1";
        cfg.http_port = http_port;
        auto controller = std::make_unique<CvmController>(std::move(cfg));
        CHECK(controller->Start() == ErrorCode::OK)
            << "failed to start controller " << id;
        CvmController* raw = controller.get();
        controllers[id] = std::move(controller);
        return raw;
    }

    // Stop 即注销（Stop() 会 revoke registration lease，etcd 立即删除
    // masters/<id>，控制面通过 watch 感知死亡）。
    void Kill(const std::string& id) {
        auto it = controllers.find(id);
        ASSERT_NE(it, controllers.end()) << "unknown controller " << id;
        it->second->Stop();
        controllers.erase(it);
    }

    void StopAll() {
        for (auto& [id, controller] : controllers) {
            controller->Stop();
        }
        controllers.clear();
    }

    std::vector<PartitionAssign> Assigns() {
        std::vector<PartitionAssign> out;
        ViewVersionId version = 0;
        EtcdViewStore::LoadAllPartitionAssigns(ns, out, version);
        return out;
    }

    const PartitionAssign* Find(const std::vector<PartitionAssign>& assigns,
                                uint32_t partition_id) {
        for (const auto& a : assigns) {
            if (a.partition_id == partition_id) return &a;
        }
        return nullptr;
    }

    bool AllStable() {
        auto assigns = Assigns();
        if (assigns.size() != cvm::kPartitionCount) return false;
        for (const auto& a : assigns) {
            if (a.state != static_cast<int32_t>(PartitionState::kStable)) {
                return false;
            }
        }
        return true;
    }

    std::string FenceValue(uint32_t partition_id) {
        const auto key = cvm::PartitionOpLogFenceKey(ns, partition_id);
        std::string value;
        EtcdRevisionId rev = 0;
        if (EtcdHelper::Get(key.data(), key.size(), value, rev) !=
            ErrorCode::OK) {
            return "";
        }
        return value;
    }

    // 观察到 kMigrating 的 partition 由其接管对象（primary 或 migrating_to）
    // 上报 ready，驱动到 kStable。reshard 两阶段（先 kMigrating+目标，
    // 后 kStable）同样被覆盖：目标会随状态推进被再次要求上报。
    bool DriveToStable(
        const std::string& what, int timeout_ms,
        const std::function<bool(const std::vector<PartitionAssign>&)>& done =
            nullptr) {
        return WaitFor(
            [&] {
                auto assigns = Assigns();
                if (assigns.size() != cvm::kPartitionCount) return false;
                bool all_stable = true;
                for (const auto& a : assigns) {
                    if (a.state ==
                        static_cast<int32_t>(PartitionState::kStable)) {
                        continue;
                    }
                    all_stable = false;
                    const std::string target = a.migrating_to_id.empty()
                                                    ? a.primary_id
                                                    : a.migrating_to_id;
                    auto it = controllers.find(target);
                    if (it != controllers.end()) {
                        // STALE_ROUTE 表示接管方 watch 缓存尚未追上，下轮重试。
                        (void)it->second->ReportPartitionReady(a.partition_id,
                                                               a.epoch, false);
                    }
                }
                return done ? done(assigns) : all_stable;
            },
            timeout_ms, what);
    }

    // 等待 bootstrap 完成：cluster_meta + 3 个 kStable assign + route_table。
    bool AwaitBootstrapped() {
        return WaitFor(
            [&] {
                PartitionLayout meta;
                ViewVersionId version = 0;
                if (EtcdViewStore::LoadClusterMeta(ns, meta, version) !=
                        ErrorCode::OK ||
                    meta.partition_count != cvm::kPartitionCount) {
                    return false;
                }
                RouteTable route;
                std::string raw;
                return AllStable() &&
                       EtcdViewStore::LoadRouteTable(ns, route, raw) ==
                           ErrorCode::OK &&
                       route.entries.size() == cvm::kPartitionCount;
            },
            kDefaultTimeoutMs, "bootstrap partitions");
    }
};

std::string MakeNamespace(const char* test_name) {
    const auto now = std::chrono::system_clock::now().time_since_epoch();
    const auto ms =
        std::chrono::duration_cast<std::chrono::milliseconds>(now).count();
    return "cvmha_" + std::string(test_name) + "_" +
           std::to_string(::getpid()) + "_" + std::to_string(ms);
}

std::unique_ptr<ControllerHaHarness> MakeHarness(const char* test_name) {
    auto harness = std::make_unique<ControllerHaHarness>(
        MakeNamespace(test_name));
    return harness;
}

// 三个成员固定启动顺序 A→B→C（create_revision 决定环序与首选 leader）。
void StartAbc(ControllerHaHarness* harness) {
    harness->Start("A", "127.0.0.2:7101");
    harness->Start("B", "127.0.0.3:7102");
    harness->Start("C", "127.0.0.4:7103");
}

// ---------------------------------------------------------------------------
// 极简 HTTP 客户端（仅测试用途）。

struct HttpResponse {
    int status = 0;
    std::string body;
    std::string headers;
};

HttpResponse HttpRequest(const std::string& method, uint16_t port,
                         const std::string& path) {
    HttpResponse out;
    const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return out;
    struct timeval tv { 3, 0 };
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));
    sockaddr_in addr {};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);
    if (connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
        close(fd);
        return out;
    }
    const std::string request = method + " " + path + " HTTP/1.1\r\n" +
                               "Host: 127.0.0.1:" + std::to_string(port) +
                               "\r\nConnection: close\r\n"
                               "Content-Length: 0\r\n\r\n";
    if (write(fd, request.data(), request.size()) < 0) {
        close(fd);
        return out;
    }
    std::string raw;
    char buf[4096];
    ssize_t n = 0;
    while ((n = read(fd, buf, sizeof(buf))) > 0) {
        raw.append(buf, static_cast<size_t>(n));
    }
    close(fd);
    const auto status_pos = raw.find(' ');
    if (status_pos == std::string::npos) return out;
    out.status = atoi(raw.c_str() + status_pos + 1);
    const auto body_pos = raw.find("\r\n\r\n");
    if (body_pos != std::string::npos) {
        out.headers = raw.substr(0, body_pos);
        out.body = raw.substr(body_pos + 4);
    }
    return out;
}

// ---------------------------------------------------------------------------

TEST(CvmControllerHaTest, LayoutRequiresFixedPartitionCountAndVersion) {
    PartitionLayout layout;
    std::string raw;
    ASSERT_EQ(EtcdViewStore::SerializePartitionLayout(layout, raw),
              ErrorCode::OK);
    EXPECT_EQ(raw.find("slot_group_count"), std::string::npos);
    EXPECT_EQ(raw.find("submaster_count"), std::string::npos);

    PartitionLayout restored;
    ASSERT_EQ(EtcdViewStore::DeserializePartitionLayout(raw, restored),
              ErrorCode::OK);
    EXPECT_EQ(restored.schema_version, cvm::kPartitionLayoutVersion);
    EXPECT_EQ(restored.partition_count, cvm::kPartitionCount);
    for (const auto* invalid :
         {"{}", R"({"schema_version":0,"partition_count":1024})",
          R"({"schema_version":1,"partition_count":16384})"}) {
        EXPECT_EQ(EtcdViewStore::DeserializePartitionLayout(invalid, restored),
                  ErrorCode::INVALID_VERSION);
    }
}

TEST(CvmControllerHaTest, LegacyWireLayoutRequiresExplicitOptIn) {
    const std::string legacy =
        R"({"submaster_count":2,"slot_group_count":4,"slot_count":16384})";
    PartitionLayout layout;
    EXPECT_EQ(EtcdViewStore::DeserializePartitionLayout(legacy, layout),
              ErrorCode::INVALID_VERSION);
    ASSERT_EQ(EtcdViewStore::DeserializePartitionLayout(legacy, layout, true),
              ErrorCode::OK);
    EXPECT_FALSE(layout.fixed_partitions());
    EXPECT_EQ(layout.legacy_primary_count, 2u);
    EXPECT_EQ(layout.assignment_count(), 4u);

    auto table = cvm::BuildRouteTable({}, {}, layout);
    table.entries.push_back({3, "A", "a:7100", 1, 0, {}});
    std::string raw;
    ASSERT_EQ(EtcdViewStore::SerializeRouteTable(table, raw), ErrorCode::OK);
    EXPECT_NE(raw.find("\"rank\""), std::string::npos);
    RouteTable decoded;
    EXPECT_EQ(EtcdViewStore::DeserializeRouteTable(raw, decoded),
              ErrorCode::INVALID_VERSION);
    ASSERT_EQ(EtcdViewStore::DeserializeRouteTable(raw, decoded, true),
              ErrorCode::OK);
    EXPECT_TRUE(cvm::SameRouteContent(table, decoded));

    PartitionAssign assignment;
    assignment.partition_id = cvm::kPartitionCount;
    assignment.primary_id = "A";
    assignment.epoch = 1;
    ASSERT_EQ(EtcdViewStore::SerializePartitionAssign(assignment, raw, false),
              ErrorCode::OK);
    PartitionAssign restored;
    EXPECT_EQ(EtcdViewStore::DeserializePartitionAssign(raw, restored),
              ErrorCode::DESERIALIZE_FAIL);
    ASSERT_EQ(EtcdViewStore::DeserializePartitionAssign(raw, restored, false),
              ErrorCode::OK);
    EXPECT_EQ(restored.partition_id, assignment.partition_id);
}

TEST(CvmControllerHaTest, RouteTableUsesPartitionIdAndValidatesLayout) {
    RouteTable table;
    table.version = 1;
    table.entries.push_back({1023, "A", "a:7100", 1, 0, {}});
    std::string raw;
    ASSERT_EQ(EtcdViewStore::SerializeRouteTable(table, raw), ErrorCode::OK);
    EXPECT_EQ(raw.find("slot_count"), std::string::npos);
    EXPECT_EQ(raw.find("\"rank\""), std::string::npos);
    RouteTable restored;
    ASSERT_EQ(EtcdViewStore::DeserializeRouteTable(raw, restored),
              ErrorCode::OK);
    EXPECT_TRUE(cvm::SameRouteContent(table, restored));
    ++table.version;
    table.entries.front().epoch = 2;
    ASSERT_EQ(EtcdViewStore::SerializeRouteTable(table, raw), ErrorCode::OK);
    ASSERT_EQ(EtcdViewStore::DeserializeRouteTable(raw, restored), ErrorCode::OK);
    EXPECT_EQ(restored.version, table.version);
    EXPECT_TRUE(cvm::SameRouteContent(table, restored));
    EXPECT_EQ(EtcdViewStore::DeserializeRouteTable(raw + raw, restored),
              ErrorCode::DESERIALIZE_FAIL);

    EXPECT_EQ(EtcdViewStore::DeserializeRouteTable(
                  R"({"partition_count":1024,"entries":[]})", restored),
              ErrorCode::INVALID_VERSION);

    table.entries.front().partition_id = cvm::kPartitionCount;
    EXPECT_EQ(EtcdViewStore::SerializeRouteTable(table, raw),
              ErrorCode::SERIALIZE_FAIL);
}

TEST(CvmControllerHaTest, StoreIsolationDescriptorRoundTripAndLegacyDefault) {
    cvm::SegmentDescriptor descriptor;
    descriptor.segment_id = "segment-1";
    descriptor.te_endpoint = "store:1234";
    descriptor.isolated = true;
    descriptor.store_lease_managed = true;
    descriptor.store_instance_id = "store-incarnation-1";
    std::string raw;
    ASSERT_EQ(EtcdViewStore::SerializeSegmentDescriptor(descriptor, raw),
              ErrorCode::OK);
    cvm::SegmentDescriptor decoded;
    ASSERT_EQ(EtcdViewStore::DeserializeSegmentDescriptor(raw, decoded),
              ErrorCode::OK);
    EXPECT_TRUE(decoded.isolated);
    EXPECT_TRUE(decoded.store_lease_managed);
    EXPECT_EQ(decoded.store_instance_id, descriptor.store_instance_id);
    EXPECT_EQ(cvm::StoreRegistrationKey("cluster", "store:1234"),
              "/cvm/cluster/stores/store:1234");

    const std::string legacy =
        R"({"segment_id":"old","te_endpoint":"old:1234"})";
    cvm::SegmentDescriptor legacy_decoded;
    ASSERT_EQ(EtcdViewStore::DeserializeSegmentDescriptor(legacy, legacy_decoded),
              ErrorCode::OK);
    EXPECT_FALSE(legacy_decoded.isolated);
    EXPECT_FALSE(legacy_decoded.store_lease_managed);
}

TEST(CvmControllerHaTest, MigrationFailureHistoryAssignmentRoundTrip) {
    constexpr auto initial =
        R"({"partition_id":3,"primary_id":"A","standby_ids":["B"],"state":0,"migrating_to_id":"","epoch":1,"recovery_source_id":"","cold_epoch":0})";
    PartitionAssign assignment;
    assignment.migration_failures_ms = {123};
    ASSERT_EQ(EtcdViewStore::DeserializePartitionAssign(initial, assignment),
              ErrorCode::OK);
    EXPECT_TRUE(assignment.migration_failures_ms.empty());
    EXPECT_EQ(assignment.partition_id, 3u);

    assignment.migration_failures_ms = {1000, 2000, 3000};
    std::string raw;
    ASSERT_EQ(EtcdViewStore::SerializePartitionAssign(assignment, raw),
              ErrorCode::OK);
    PartitionAssign restored;
    ASSERT_EQ(EtcdViewStore::DeserializePartitionAssign(raw, restored),
              ErrorCode::OK);
    EXPECT_EQ(restored.migration_failures_ms, assignment.migration_failures_ms);
    EXPECT_EQ(restored.epoch, assignment.epoch);
    EXPECT_EQ(
        EtcdViewStore::DeserializePartitionAssign(R"({"rank":3})", restored),
        ErrorCode::DESERIALIZE_FAIL);
}

TEST(CvmControllerHaTest, BootstrapElectsEarliestLeaderAndBuildsTopology) {
    const auto reason = GetEtcdSkipReason();
    if (reason) {
        GTEST_SKIP() << *reason;
    }
    auto harness = MakeHarness("bootstrap_topology");
    StartAbc(harness.get());
    ASSERT_TRUE(harness->AwaitBootstrapped());

    // 选主：最早注册（create_revision 最小）的 A 是 leader。
    auto leader_or_c = harness->controllers.find("A");
    ASSERT_NE(leader_or_c, harness->controllers.end());
    ASSERT_TRUE(WaitFor([&] { return leader_or_c->second->IsLeader(); },
                        kDefaultTimeoutMs, "A becomes leader"))
        << "earliest-registered member should win leadership";

    // Bootstrap spreads the 1024 partitions in registration order.
    const auto assigns = harness->Assigns();
    ASSERT_EQ(assigns.size(), cvm::kPartitionCount);
    std::map<std::string, int> owner_count;
    for (const auto& a : assigns) {
        EXPECT_EQ(a.state, static_cast<int32_t>(PartitionState::kStable));
        ASSERT_EQ(a.standby_ids.size(), 1u);
        EXPECT_NE(a.standby_ids.front(), a.primary_id);
        owner_count[a.primary_id]++;
    }
    EXPECT_EQ(owner_count["A"], 342);
    EXPECT_EQ(owner_count["B"], 341);
    EXPECT_EQ(owner_count["C"], 341);

    // 路由表已发布，owner 与 assign 一致。
    RouteTable table;
    std::string raw;
    ASSERT_EQ(EtcdViewStore::LoadRouteTable(harness->ns, table, raw), ErrorCode::OK);
    EXPECT_GE(table.version, 1u);
    EXPECT_EQ(table.partition_count, cvm::kPartitionCount);
    ASSERT_EQ(table.entries.size(), cvm::kPartitionCount);
    for (const auto& entry : table.entries) {
        const auto* a = harness->Find(assigns, entry.partition_id);
        ASSERT_TRUE(a);
        EXPECT_EQ(entry.owner_id, a->primary_id);
        EXPECT_EQ(entry.epoch, a->epoch);
    }

    std::map<uint32_t, std::string> fences;
    ASSERT_EQ(EtcdViewStore::LoadPartitionOpLogFences(harness->ns, fences),
              ErrorCode::OK);
    ASSERT_EQ(fences.size(), cvm::kPartitionCount);
    for (const auto& a : assigns) {
        EXPECT_EQ(fences[a.partition_id],
                  a.primary_id + "|" + std::to_string(a.epoch))
            << "partition " << a.partition_id;
    }

    // Every member participates in cross-host replication.
    std::map<std::string, int> standby_count;
    for (const auto& a : assigns) {
        standby_count[a.standby_ids.front()]++;
    }
    EXPECT_GT(standby_count["A"], 0);
    EXPECT_GT(standby_count["B"], 0);
    EXPECT_GT(standby_count["C"], 0);

    harness->StopAll();
}

TEST(CvmControllerHaTest, RecoveryBatchKeepsAssignmentsFencesAndRoutesAtomic) {
    const auto reason = GetEtcdSkipReason();
    if (reason) GTEST_SKIP() << *reason;
    auto harness = MakeHarness("recovery_batch");
    StartAbc(harness.get());
    ASSERT_TRUE(harness->AwaitBootstrapped());
    const auto assignments = harness->Assigns();
    ASSERT_EQ(assignments.size(), cvm::kPartitionCount);
    const auto first = assignments.at(1);
    const auto second = assignments.at(4);
    ASSERT_EQ(first.primary_id, "B");
    ASSERT_EQ(second.primary_id, "B");
    const cvm::CvmWriteFence fence{
        "A", harness->controllers.at("A")->RegistrationRevision()};

    const auto adoption = [](PartitionAssign current) {
        current.primary_id = "C";
        current.standby_ids = {"A"};
        current.state = static_cast<int32_t>(PartitionState::kMigrating);
        current.recovery_source_id = "B";
        ++current.epoch;
        return EtcdViewStore::PartitionRecoveryUpdate{std::move(current), {}};
    };
    std::vector updates{adoption(first), adoption(second)};
    const auto first_key = cvm::AssignmentKey(harness->ns, first.partition_id);
    const auto second_key = cvm::AssignmentKey(harness->ns, second.partition_id);
    std::vector<std::string> keys{first_key};
    for (size_t i = 0; i < mooncake::EtcdHelper::kMaxBatchReadKeys; ++i) {
        keys.push_back(cvm::CvmNamespaceRoot(harness->ns) + "missing/" +
                       std::to_string(i));
    }
    keys.push_back(second_key);
    std::map<std::string, EtcdViewStore::RevisionedValue> read;
    ASSERT_EQ(EtcdViewStore::LoadExactValues(keys, read), ErrorCode::OK);
    ASSERT_EQ(read.size(), 2u);
    EXPECT_EQ(read.at(first_key).revision, first.mod_revision);
    EXPECT_EQ(read.at(second_key).revision, second.mod_revision);
    const auto check_persisted = [&](const PartitionAssign& a) {
        PartitionAssign observed;
        ViewVersionId revision = 0;
        ASSERT_EQ(EtcdViewStore::LoadPartitionAssign(
                      harness->ns, a.partition_id, observed, revision),
                  ErrorCode::OK);
        EXPECT_EQ(observed.primary_id, a.primary_id);
        EXPECT_EQ(observed.state, a.state);
        EXPECT_EQ(observed.epoch, a.epoch);
        EXPECT_EQ(harness->FenceValue(a.partition_id),
                  cvm::PartitionOpLogFenceValue(a.primary_id, a.epoch));
        RouteTable routes;
        std::string raw;
        ASSERT_EQ(EtcdViewStore::LoadRouteTable(harness->ns, routes, raw),
                  ErrorCode::OK);
        ASSERT_EQ(routes.entries.size(), cvm::kPartitionCount);
        const auto& route = routes.entries.at(a.partition_id);
        EXPECT_EQ(route.partition_id, a.partition_id);
        EXPECT_EQ(route.owner_id, a.primary_id);
        EXPECT_EQ(route.state, a.state);
        EXPECT_EQ(route.epoch, a.epoch);
    };

    --updates.back().assignment.mod_revision;
    EXPECT_EQ(EtcdViewStore::CASPartitionRecoveryBatch(harness->ns, updates, fence),
              ErrorCode::STALE_ROUTE);
    ASSERT_NO_FATAL_FAILURE(check_persisted(first));
    ASSERT_NO_FATAL_FAILURE(check_persisted(second));

    ++updates.back().assignment.mod_revision;
    using Compare = EtcdHelper::TxnCompareKind;
    const auto registration = cvm::MasterRegistrationKey(harness->ns, "A");
    updates.front().compares.push_back(
        {registration, Compare::kCreateRevisionEquals, {}, fence.term});
    updates.back().compares.push_back(
        {registration, Compare::kCreateRevisionEquals, {}, fence.term - 1});
    EXPECT_EQ(EtcdViewStore::CASPartitionRecoveryBatch(harness->ns, updates, fence),
              ErrorCode::STALE_ROUTE);
    ASSERT_NO_FATAL_FAILURE(check_persisted(first));
    ASSERT_NO_FATAL_FAILURE(check_persisted(second));

    updates.back().compares.back().expected_revision = fence.term;
    ASSERT_EQ(EtcdViewStore::CASPartitionRecoveryBatch(harness->ns, updates, fence),
              ErrorCode::OK);
    for (const auto& update : updates) {
        ASSERT_NO_FATAL_FAILURE(check_persisted(update.assignment));
    }
}

TEST(CvmControllerHaTest, StoreLeaseExpiryIsolatesAndRenewalRecovers) {
    const auto reason = GetEtcdSkipReason();
    if (reason) GTEST_SKIP() << *reason;
    auto harness = MakeHarness("store_lease_isolation");
    StartAbc(harness.get());
    ASSERT_TRUE(harness->AwaitBootstrapped());
    EtcdLeaseId lease = 0;
    ASSERT_EQ(EtcdHelper::GrantLease(10, lease), ErrorCode::OK);
    const std::string endpoint = "store:1234";
    ASSERT_EQ(EtcdViewStore::RegisterStoreWithLease(
                  harness->ns, endpoint, "incarnation-1", lease),
              ErrorCode::OK);
    cvm::SegmentDescriptor descriptor;
    descriptor.segment_id = "segment-1";
    descriptor.segment_name = "segment-1";
    descriptor.te_endpoint = endpoint;
    descriptor.store_lease_managed = true;
    descriptor.store_instance_id = "incarnation-1";
    ASSERT_EQ(EtcdViewStore::SaveSegmentDescriptor(harness->ns, descriptor),
              ErrorCode::OK);

    const auto isolated = [&]() -> std::optional<bool> {
        std::vector<cvm::SegmentDescriptor> descriptors;
        ViewVersionId revision = 0;
        if (EtcdViewStore::LoadAllSegmentDescriptors(
                harness->ns, descriptors, revision) != ErrorCode::OK)
            return std::nullopt;
        if (descriptors.size() != 1) return std::nullopt;
        return descriptors.front().isolated;
    };
    ASSERT_EQ(EtcdHelper::RevokeLease(lease), ErrorCode::OK);
    ASSERT_TRUE(WaitFor([&] { return isolated() == true; }, 15000,
                        "Store lease expiry isolates segment"));
    ASSERT_EQ(EtcdViewStore::SaveSegmentDescriptor(harness->ns, descriptor),
              ErrorCode::OK);
    EXPECT_EQ(isolated(), true);
    auto different_incarnation = descriptor;
    different_incarnation.store_instance_id = "incarnation-2";
    EXPECT_EQ(EtcdViewStore::SaveSegmentDescriptor(harness->ns,
                                                   different_incarnation),
              ErrorCode::INVALID_VERSION);
    ASSERT_EQ(EtcdHelper::GrantLease(30, lease), ErrorCode::OK);
    ASSERT_EQ(EtcdViewStore::RegisterStoreWithLease(
                  harness->ns, endpoint, "incarnation-1", lease),
              ErrorCode::OK);
    ASSERT_TRUE(WaitFor([&] { return isolated() == false; }, 15000,
                        "Store lease renewal clears isolation"));
    (void)EtcdHelper::RevokeLease(lease);
    harness->StopAll();
}

TEST(CvmControllerHaTest, WarmTakeoverChainABC) {
    const auto reason = GetEtcdSkipReason();
    if (reason) {
        GTEST_SKIP() << *reason;
    }
    auto harness = MakeHarness("warm_chain_abc");
    StartAbc(harness.get());
    ASSERT_TRUE(harness->AwaitBootstrapped());

    const auto initial = harness->Assigns();
    const auto epoch0 = harness->Find(initial, 0)->epoch;

    RouteTable table;
    std::string raw;
    ASSERT_EQ(EtcdViewStore::LoadRouteTable(harness->ns, table, raw), ErrorCode::OK);
    const auto version_after_bootstrap = table.version;

    // --- A 挂：partition 0 由 standby B 接管，epoch +1，fence 同事务更新。---
    harness->Kill("A");
    ASSERT_TRUE(WaitFor(
        [&] {
            const auto assigns = harness->Assigns();
            const auto* a = harness->Find(assigns, 0);
            return a && a->primary_id == "B" &&
                   a->state ==
                       static_cast<int32_t>(PartitionState::kMigrating) &&
                   a->migrating_to_id.empty();
        },
        kDefaultTimeoutMs, "partition 0 taken over by standby B"));

    const auto mid = harness->Assigns();
    const auto* a0_mid = harness->Find(mid, 0);
    ASSERT_TRUE(a0_mid);
    EXPECT_EQ(a0_mid->epoch, epoch0 + 1)
        << "owner change must advance epoch by exactly one";
    EXPECT_EQ(harness->FenceValue(0), "B|" + std::to_string(epoch0 + 1))
        << "oplog fence must move with the new owner and epoch";

    // leader 已转移到存活成员（A 死后为 B 或 C，最终为 C）。
    ASSERT_TRUE(harness->DriveToStable("partition 0 stable at B",
                                        kDefaultTimeoutMs));
    auto after_first = harness->Assigns();
    ASSERT_EQ(harness->Find(after_first, 0)->primary_id, "B");

    // --- B 挂：partition 0/partition 1 由 standby C 接管，最终全部归 C。---
    harness->Kill("B");
    ASSERT_TRUE(harness->DriveToStable(
        "all partitions stable at C", kDefaultTimeoutMs,
        [](const auto& assignments) {
            return std::all_of(
                assignments.begin(), assignments.end(), [](const auto& a) {
                    return a.primary_id == "C" &&
                           a.state ==
                               static_cast<int32_t>(PartitionState::kStable);
                });
        }));

    const auto final_assigns = harness->Assigns();
    for (uint32_t partition_id = 0; partition_id < cvm::kPartitionCount; ++partition_id) {
        const auto* a = harness->Find(final_assigns, partition_id);
        ASSERT_TRUE(a) << "partition " << partition_id;
        EXPECT_EQ(a->primary_id, "C") << "partition " << partition_id;
        EXPECT_EQ(a->state, static_cast<int32_t>(PartitionState::kStable));
    }
    // epoch 只增不减：partition 0 = epoch0+2（A→B→C），partition 1 = epoch1+1（B→C）。
    EXPECT_EQ(harness->Find(final_assigns, 0)->epoch, epoch0 + 2);
    const auto* final0 = harness->Find(final_assigns, 0);
    const auto* final1 = harness->Find(final_assigns, 1);
    EXPECT_EQ(harness->FenceValue(0), "C|" + std::to_string(final0->epoch));
    EXPECT_EQ(harness->FenceValue(1), "C|" + std::to_string(final1->epoch));

    // 存活成员 C 成为新 leader。
    auto* controller_c = harness->controllers["C"].get();
    ASSERT_TRUE(WaitFor([&] { return controller_c->IsLeader(); },
                        kDefaultTimeoutMs, "C becomes leader"));

    // route_table 单调推进：接管后的版本高于 bootstrap 版本，owner 正确。
    ASSERT_EQ(EtcdViewStore::LoadRouteTable(harness->ns, table, raw), ErrorCode::OK);
    EXPECT_GT(table.version, version_after_bootstrap)
        << "route table version must advance after takeovers";
    for (const auto& entry : table.entries) {
        const auto* a = harness->Find(final_assigns, entry.partition_id);
        ASSERT_TRUE(a);
        EXPECT_EQ(entry.owner_id, a->primary_id);
        EXPECT_EQ(entry.epoch, a->epoch);
    }

    harness->StopAll();
}

TEST(CvmControllerHaTest, ColdTakeoverWithoutLiveStandby) {
    const auto reason = GetEtcdSkipReason();
    if (reason) {
        GTEST_SKIP() << *reason;
    }
    auto harness = MakeHarness("cold_no_standby");
    StartAbc(harness.get());
    ASSERT_TRUE(harness->AwaitBootstrapped());

    const auto initial = harness->Assigns();
    const auto epoch0 = harness->Find(initial, 0)->epoch;
    const auto epoch1 = harness->Find(initial, 1)->epoch;

    // partition 0 有 durable prefix（冷启动 CAS 的前置输入；schema_version 为
    // DecodeDurablePrefix 的必填字段）。
    {
        const auto key = BuildDurablePrefixKey(
            harness->ns, PartitionOpLogSourceId(0));
        const std::string value =
            R"({"schema_version":1,"batch_id":5,"last_seq":9})";
        ASSERT_EQ(EtcdHelper::Put(key.data(), key.size(), value.data(),
                                  value.size()),
                  ErrorCode::OK);
    }

    // 同时杀死 A（partition 0 owner + leader）与 B（partition 0 standby、partition 1 owner）。
    // partition 0 无存活 standby，故障保护期后即可开始冷接管。
    harness->Kill("A");
    harness->Kill("B");
    ASSERT_TRUE(WaitFor(
        [&] {
            const auto assigns = harness->Assigns();
            const auto* a0 = harness->Find(assigns, 0);
            return a0 && a0->primary_id == "C" &&
                   a0->state ==
                       static_cast<int32_t>(PartitionState::kMigrating) &&
                   a0->standby_ids.empty();
        },
        kDefaultTimeoutMs, "partition 0 cold-taken over by C with no standby"));

    const auto staged = harness->Assigns();
    const auto* a0 = harness->Find(staged, 0);
    ASSERT_TRUE(a0);
    EXPECT_EQ(a0->epoch, epoch0 + 1) << "cold takeover advances epoch";
    EXPECT_EQ(harness->FenceValue(0), "C|" + std::to_string(epoch0 + 1));

    // partition 1（B 的）同样由 C 冷接管（与 partition 0 在同一轮 reconcile 内提交，
    // 但两次 CAS 之间存在可观察窗口，故轮询等待）。
    ASSERT_TRUE(WaitFor(
        [&] {
            const auto assigns = harness->Assigns();
            const auto* a1 = harness->Find(assigns, 1);
            return a1 && a1->primary_id == "C";
        },
        kDefaultTimeoutMs, "partition 1 taken over by C"));

    // 冷启动 CAS：接管对象上报 history_lost，leader 执行 cold reset
    // （epoch 再 +1、cold_epoch 落位）。C 的 watch 缓存需先追上接管后的
    // assign（mod_revision/epoch），ReportPartitionReady 才会成功，故重试等待。
    auto* controller_c = harness->controllers["C"].get();
    EXPECT_EQ(controller_c->ReportPartitionReady(0, epoch0),
              ErrorCode::STALE_ROUTE);
    const auto ready_key = cvm::PartitionReadyKey(harness->ns, 0);
    ViewVersionId revision = 0;
    std::string raw_ready;
    EXPECT_EQ(EtcdHelper::Get(ready_key.data(), ready_key.size(), raw_ready,
                              revision),
              ErrorCode::ETCD_KEY_NOT_EXIST);
    ASSERT_TRUE(WaitFor(
        [&] {
            return controller_c->ReportPartitionReady(0, a0->epoch, true) ==
                   ErrorCode::OK;
        },
        kDefaultTimeoutMs, "C reports partition 0 ready with history_lost"));
    ASSERT_TRUE(WaitFor(
        [&] {
            const auto assigns = harness->Assigns();
            const auto* a = harness->Find(assigns, 0);
            return a && a->cold_epoch > 0 && a->epoch == epoch0 + 2;
        },
        kDefaultTimeoutMs, "cold reset bumps epoch and cold_epoch"));

    // 恢复完成：正常上报 → kStable。
    ASSERT_TRUE(harness->DriveToStable("partitions stable after cold reset",
                                        kDefaultTimeoutMs));
    const auto final_assigns = harness->Assigns();
    const auto* final0 = harness->Find(final_assigns, 0);
    const auto* final1 = harness->Find(final_assigns, 1);
    ASSERT_TRUE(final0 && final1);
    EXPECT_EQ(final0->primary_id, "C");
    EXPECT_EQ(final1->primary_id, "C");
    EXPECT_EQ(final0->epoch, epoch0 + 2);
    EXPECT_EQ(final0->cold_epoch, epoch0 + 2);
    EXPECT_EQ(final1->epoch, epoch1 + 1);
    EXPECT_EQ(harness->FenceValue(0), "C|" + std::to_string(final0->epoch));
    ASSERT_TRUE(WaitFor(
        [&] {
            PartitionAssign cached;
            return controller_c->GetCachedPartitionAssign(0, cached) &&
                   cached.epoch == final0->epoch &&
                   cached.state ==
                       static_cast<int32_t>(PartitionState::kStable);
        },
        kDefaultTimeoutMs, "the stable assignment reached the owner's cache"));
    EXPECT_EQ(controller_c->ReportPartitionReady(0, final0->epoch),
              ErrorCode::STALE_ROUTE);
    EXPECT_EQ(EtcdHelper::Get(ready_key.data(), ready_key.size(), raw_ready,
                              revision),
              ErrorCode::ETCD_KEY_NOT_EXIST);

    harness->StopAll();
}

TEST(CvmControllerHaTest, NewMemberTriggersRebalanceAndIntentLifecycle) {
    const auto reason = GetEtcdSkipReason();
    if (reason) {
        GTEST_SKIP() << *reason;
    }
    auto harness = MakeHarness("rebalance_new_member");
    StartAbc(harness.get());
    ASSERT_TRUE(harness->AwaitBootstrapped());

    // 新成员 D 加入：触发再均衡（kMigrating + migrating_to=D + intent）。
    harness->Start("D", "127.0.0.5:7104");
    ASSERT_TRUE(WaitFor(
        [&] {
            const auto assigns = harness->Assigns();
            for (const auto& a : assigns) {
                if (a.migrating_to_id == "D") return true;
            }
            return false;
        },
        kDefaultTimeoutMs, "rebalance plans a move to D"));

    ViewVersionId version = 0;
    std::vector<ReshardIntent> intents;
    ASSERT_EQ(EtcdViewStore::LoadAllReshardIntents(harness->ns, intents, version),
              ErrorCode::OK);
    ASSERT_FALSE(intents.empty());
    ASSERT_LE(intents.size(), 2u);
    const auto partition_id = intents.front().partition_id;
    EXPECT_EQ(intents.front().target_primary_id, "D");

    ASSERT_TRUE(harness->DriveToStable(
        "partition moves to D", kDefaultTimeoutMs,
        [&](const auto& assignments) {
            const auto* assignment = harness->Find(assignments, partition_id);
            if (!assignment || assignment->primary_id != "D" ||
                assignment->state !=
                    static_cast<int32_t>(PartitionState::kStable)) {
                return false;
            }
            std::vector<ReshardIntent> pending;
            ViewVersionId revision = 0;
            return EtcdViewStore::LoadAllReshardIntents(
                       harness->ns, pending, revision) == ErrorCode::OK &&
                   std::none_of(pending.begin(), pending.end(),
                                [&](const auto& intent) {
                                    return intent.partition_id == partition_id;
                                });
        }));

    harness->StopAll();
}

TEST(CvmControllerHaTest, PauseBlocksAndManualQueueDrivesReshard) {
    const auto reason = GetEtcdSkipReason();
    if (reason) {
        GTEST_SKIP() << *reason;
    }
    auto harness = MakeHarness("pause_and_manual");
    StartAbc(harness.get());
    ASSERT_TRUE(harness->AwaitBootstrapped());

    // 暂停再均衡（control key 尚不存在 → expect_absent 事务写入）。
    RebalanceControl control;
    control.paused = true;
    ASSERT_EQ(EtcdViewStore::CASRebalanceControl(
                  harness->ns, control, "", true),
              ErrorCode::OK);

    // D 加入但被 paused 挡住：5s 内无任何到 D 的迁移。
    harness->Start("D", "127.0.0.5:7104");
    EXPECT_FALSE(WaitFor(
        [&] {
            const auto assigns = harness->Assigns();
            for (const auto& a : assigns) {
                if (a.migrating_to_id == "D") return true;
            }
            return false;
        },
        5000, "no move while paused"))
        << "paused rebalance must not plan moves";

    // manual_queue 仍然可执行：人工迁移不受 pause 限制。
    {
        RebalanceControl current;
        std::string raw;
        ASSERT_EQ(EtcdViewStore::LoadRebalanceControl(harness->ns, current, raw),
                  ErrorCode::OK);
        RebalanceControl next = current;
        PinnedPartition manual;
        manual.partition_id = 1;
        manual.target_id = "D";
        next.manual_queue.push_back(manual);
        next.request_seq = current.request_seq + 1;
        ASSERT_EQ(EtcdViewStore::CASRebalanceControl(
                      harness->ns, next, raw, false),
                  ErrorCode::OK);
    }
    ASSERT_TRUE(harness->DriveToStable(
        "manual move to D completes", kDefaultTimeoutMs,
        [&](const auto& assignments) {
            const auto* assignment = harness->Find(assignments, 1);
            return assignment && assignment->primary_id == "D" &&
                   assignment->state ==
                       static_cast<int32_t>(PartitionState::kStable);
        }));
    {
        const auto assigns = harness->Assigns();
        EXPECT_EQ(harness->Find(assigns, 1)->primary_id, "D");
    }

    // Resuming automatic rebalance triggers further moves to D.
    {
        RebalanceControl current;
        std::string raw;
        ASSERT_EQ(EtcdViewStore::LoadRebalanceControl(harness->ns, current, raw),
                  ErrorCode::OK);
        current.paused = false;
        ASSERT_EQ(EtcdViewStore::CASRebalanceControl(
                      harness->ns, current, raw, false),
                  ErrorCode::OK);
    }
    ASSERT_TRUE(harness->DriveToStable(
        "automatic rebalance resumes", kDefaultTimeoutMs,
        [](const auto& assignments) {
            return std::count_if(assignments.begin(), assignments.end(),
                                 [](const auto& a) {
                                     return a.primary_id == "D" &&
                                            a.state ==
                                                static_cast<int32_t>(
                                                    PartitionState::kStable);
                                 }) > 1;
        }));

    harness->StopAll();
}

TEST(CvmControllerHaTest, SnapshotJobScheduledForMigratedPartition) {
    const auto reason = GetEtcdSkipReason();
    if (reason) {
        GTEST_SKIP() << *reason;
    }
    auto harness = MakeHarness("snapshot_after_takeover");
    // 全员开启快照调度（leader 负责调度）。
    harness->Start("A", "127.0.0.2:7101", 0, /*snapshots=*/true);
    harness->Start("B", "127.0.0.3:7102", 0, /*snapshots=*/true);
    harness->Start("C", "127.0.0.4:7103", 0, /*snapshots=*/true);
    ASSERT_TRUE(harness->AwaitBootstrapped());

    harness->Kill("A");
    ASSERT_TRUE(WaitFor(
        [&] {
            const auto assigns = harness->Assigns();
            const auto* a0 = harness->Find(assigns, 0);
            return a0 && a0->primary_id == "B" &&
                   a0->state ==
                       static_cast<int32_t>(PartitionState::kMigrating) &&
                   a0->migrating_to_id.empty();
        },
        kDefaultTimeoutMs, "partition 0 taken over by standby B"));

    // 快照调度的前置输入：durable prefix。接管后再写：若在 bootstrap 阶段
    // 写入，leader 会在 A 存活时就为 partition 0 创建 job（executor=B），接管后
    // 旧 job 因 epoch 变化失效被清理，触发 30s 的重调度退避，拖垮本用例。
    {
        const auto key = BuildDurablePrefixKey(
            harness->ns, PartitionOpLogSourceId(0));
        const std::string value =
            R"({"schema_version":1,"batch_id":5,"last_seq":9})";
        ASSERT_EQ(EtcdHelper::Put(key.data(), key.size(), value.data(),
                                  value.size()),
                  ErrorCode::OK);
    }
    ASSERT_TRUE(harness->DriveToStable("partition 0 stable at B",
                                        kDefaultTimeoutMs));

    // 接管完成后，leader 为迁移过的 partition 调度快照，优先由 standby 执行
    //（partition 0 迁至 B 后 standby 为 C）。
    ASSERT_TRUE(WaitFor(
        [&] {
            std::vector<std::pair<PartitionSnapshotJob, std::string>> jobs;
            if (EtcdViewStore::LoadPartitionSnapshotJobs(harness->ns, jobs) !=
                ErrorCode::OK) {
                return false;
            }
            for (const auto& [job, raw] : jobs) {
                if (job.partition_id == 0 && job.executor_id == "C")
                    return true;
            }
            return false;
        },
        kDefaultTimeoutMs, "snapshot job for partition 0 executed by standby C"));

    harness->StopAll();
}

TEST(CvmControllerHaTest, HttpEndpointsServeRingViewAndControl) {
    const auto reason = GetEtcdSkipReason();
    if (reason) {
        GTEST_SKIP() << *reason;
    }
    auto harness = MakeHarness("http_endpoints");
    constexpr uint16_t kHttpPort = 28471;
    harness->Start("A", "127.0.0.2:7101", kHttpPort);
    harness->Start("B", "127.0.0.3:7102");
    harness->Start("C", "127.0.0.4:7103");
    ASSERT_TRUE(harness->AwaitBootstrapped());

    // /health
    ASSERT_TRUE(WaitFor(
        [&] {
            const auto resp = HttpRequest("GET", kHttpPort, "/health");
            return resp.status == 200 && resp.body == "OK";
        },
        kDefaultTimeoutMs, "http server ready"));

    // The partition endpoint exposes assignment and rebalance state.
    {
        const auto resp = HttpRequest("GET", kHttpPort, "/partitions");
        ASSERT_EQ(resp.status, 200);
        EXPECT_NE(resp.body.find("rebalance_paused"), std::string::npos)
            << resp.body;
        EXPECT_NE(resp.body.find("\"partition_id\""), std::string::npos);
        EXPECT_EQ(resp.body.find("\"rank\""), std::string::npos);
        EXPECT_EQ(resp.body.find("\"ranks\""), std::string::npos);
    }

    // POST /rebalance/pause：control.paused 落盘。
    {
        const auto resp =
            HttpRequest("POST", kHttpPort, "/rebalance/pause");
        ASSERT_EQ(resp.status, 200) << resp.body;
        RebalanceControl control;
        std::string raw;
        ASSERT_EQ(EtcdViewStore::LoadRebalanceControl(harness->ns, control, raw),
                  ErrorCode::OK);
        EXPECT_TRUE(control.paused);
    }

    ASSERT_TRUE(WaitFor(
        [&] {
            const auto resp =
                HttpRequest("POST", kHttpPort, "/rebalance?dry_run=true");
            return resp.status == 200 && resp.body == "[]" &&
                   resp.headers.find("X-Mooncake-Rebalance-Status: paused") !=
                       std::string::npos;
        },
        kDefaultTimeoutMs, "dry run reflects the leader's pause"));

    // POST /rebalance/pause 幂等 + resume 恢复。
    {
        const auto resp =
            HttpRequest("POST", kHttpPort, "/rebalance/resume");
        ASSERT_EQ(resp.status, 200) << resp.body;
        RebalanceControl control;
        std::string raw;
        ASSERT_EQ(EtcdViewStore::LoadRebalanceControl(harness->ns, control, raw),
                  ErrorCode::OK);
        EXPECT_FALSE(control.paused);
    }

    // POST /reshard?partition_id=1&target=B：目标即当前 owner → 幂等 OK。
    {
        const auto resp =
            HttpRequest("POST", kHttpPort, "/reshard?partition_id=1&target=B");
        ASSERT_EQ(resp.status, 200) << resp.body;
        const auto assigns = harness->Assigns();
        EXPECT_EQ(harness->Find(assigns, 1)->primary_id, "B");
    }

    // POST /reshard 非法 target：INVALID_PARAMS → 400。
    {
        const auto resp = HttpRequest(
            "POST", kHttpPort, "/reshard?partition_id=1&target=no-such-member");
        EXPECT_EQ(resp.status, 400) << resp.body;
    }

    // The fixed layout accepts IDs 0..1023 through partition_id.
    for (const auto* path : {"/reshard", "/reshard?rank=1&target=B",
                             "/reshard?partition_id=1024&target=B"}) {
        const auto resp = HttpRequest("POST", kHttpPort, path);
        EXPECT_EQ(resp.status, 400) << path << " " << resp.body;
    }

    harness->StopAll();
}

}  // namespace
}  // namespace mooncake::test

// The binary defines --etcd_endpoints; gtest_main would never parse it and the
// flag would stay at its default, so the test provides its own entry point
// (same as redis_ha_kv_backend_test).
int main(int argc, char** argv) {
    ::testing::InitGoogleTest(&argc, argv);
    gflags::ParseCommandLineFlags(&argc, &argv, true);
    return RUN_ALL_TESTS();
}
