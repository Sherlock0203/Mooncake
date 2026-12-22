/**
 * Copyright (c) 2026 Alibaba Cloud Computing
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

// Route refresh paths of MasterClient against a real etcd, driven only through
// its public API (no production code is touched, no private access):
//
//   ReloadRouteTable  per-namespace 10 s read rate limit, error caching,
//                     legacy fallback, cross-namespace isolation
//   ApplyRouteTable   revision monotonicity, layout and value validation
//
// Scenario ids R1-R11 are the T1 table of
// docs/analyze/route-watch-loop-ut-design.md (v2). R12 (wire format
// round-trip, sparse table indexing, rejection of tables the router cannot
// install) comes from the SubMaster HA chapter 2 / 9 UT/ST design (§3.3.2),
// which extends that document. The cases share one etcd instance but every
// case owns its namespace, because the read cache of ReloadRouteTable is
// keyed by namespace and lives for the whole process.
//
// R4, R5 and R10 (the push wait of RefreshSubmasterRouting: hit without a
// read, timeout then one read, baseline already surpassed) are deliberately
// absent. MasterClient::RefreshSubmasterRouting is private
// (master_client.h:1140, behind the `private:` at :1081), so under the
// "no production change, no access hack" constraint of the design they cannot
// be driven from a pure etcd test; its only public callers are routed RPCs
// that got PARTITION_NOT_OWNED / STALE_ROUTE from a live master. The read half
// of that path is covered by R6, R7 and R9.
//
// "Did it read etcd?" is answered black-box: the route_table key is deleted
// first, so any real read from then on fails with ETCD_KEY_NOT_EXIST while a
// cached value or a pushed table still succeeds.
//
// The suite is skipped as a whole when etcd is not reachable (same pattern as
// cvm_controller_ha_test.cpp). R6 and R7 wait out the 10 s read window, so the
// binary needs ~25 s; every other case is instant.

#include <gflags/gflags.h>
#include <glog/logging.h>
#include <gtest/gtest.h>

#include <unistd.h>

#include <algorithm>
#include <cctype>
#include <chrono>
#include <cstdlib>
#include <mutex>
#include <optional>
#include <set>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#if __has_include(<jsoncpp/json/json.h>)
#include <jsoncpp/json/json.h>
#else
#include <json/json.h>
#endif

#include "cvm/cvm_keys.h"
#include "cvm/cvm_types.h"
#include "cvm/etcd_view_store.h"
#include "cvm/legacy_partition_layout.h"
#include "cvm/partition_hash.h"
#include "etcd_helper.h"
#include "master_client.h"
#include "tenant_id.h"
#include "types.h"

DEFINE_string(etcd_endpoints, "127.0.0.1:12379",
              "Etcd endpoints for the route refresh tests");

namespace mooncake::test {
namespace {

using cvm::EtcdViewStore;
using cvm::RouteEntry;
using cvm::RouteTable;
using mooncake::ErrorCode;

// ReloadRouteTable reads a namespace at most once per 10 s.
constexpr int kReadWindowMs = 10000;
constexpr int kReadWindowSlackMs = 1000;
// Rank groups of the legacy layout used by R2/R3.
constexpr uint32_t kLegacyGroups = 2;

// ---------------------------------------------------------------------------
// etcd availability (the whole suite is skipped when it is unreachable).

#ifdef STORE_USE_ETCD
std::once_flag g_etcd_probe_once;
bool g_etcd_available = false;

void ProbeEtcdAvailability() {
    if (EtcdHelper::ConnectToEtcdStoreClient(FLAGS_etcd_endpoints) !=
        ErrorCode::OK) {
        LOG(WARNING) << "Failed to initialize etcd client, skipping tests.";
        g_etcd_available = false;
        return;
    }
    const std::string probe_key = "route_refresh_probe_connection_key";
    std::string value;
    EtcdRevisionId revision = 0;
    if (EtcdHelper::Get(probe_key.data(), probe_key.size(), value, revision) ==
        ErrorCode::ETCD_OPERATION_ERROR) {
        LOG(WARNING) << "Etcd not reachable at " << FLAGS_etcd_endpoints
                     << ", skipping route refresh tests.";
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
// Helpers.

// MOONCAKE_ENABLE_LEGACY_SUBMASTER_LAYOUT is process wide and read on every
// route table decision; a case flips it and gets the original value back.
class ScopedLegacyLayoutEnv {
   public:
    ScopedLegacyLayoutEnv() {
        const char* previous = std::getenv(cvm::kLegacySubmasterLayoutEnv);
        if (previous != nullptr) {
            previous_ = previous;
        }
    }
    ~ScopedLegacyLayoutEnv() {
        if (previous_.has_value()) {
            ::setenv(cvm::kLegacySubmasterLayoutEnv, previous_->c_str(), 1);
        } else {
            ::unsetenv(cvm::kLegacySubmasterLayoutEnv);
        }
    }
    ScopedLegacyLayoutEnv(const ScopedLegacyLayoutEnv&) = delete;
    ScopedLegacyLayoutEnv& operator=(const ScopedLegacyLayoutEnv&) = delete;

    static void Set(bool enabled) {
        if (enabled) {
            ::setenv(cvm::kLegacySubmasterLayoutEnv, "1", 1);
        } else {
            ::unsetenv(cvm::kLegacySubmasterLayoutEnv);
        }
    }

   private:
    std::optional<std::string> previous_;
};

std::string Sanitize(const std::string& text) {
    std::string out;
    out.reserve(text.size());
    for (const char c : text) {
        out.push_back(std::isalnum(static_cast<unsigned char>(c)) ? c : '_');
    }
    return out;
}

std::set<std::string> AddressSet(const MasterClient& client) {
    const auto addresses = client.GetSubmasterAddresses();
    return std::set<std::string>(addresses.begin(), addresses.end());
}

bool ParseJson(const std::string& text, Json::Value* out) {
    Json::CharReaderBuilder builder;
    std::string errors;
    std::istringstream stream(text);
    return Json::parseFromStream(builder, stream, out, &errors);
}

std::string DumpJson(const Json::Value& value) {
    Json::StreamWriterBuilder builder;
    builder["indentation"] = "";
    return Json::writeString(builder, value);
}

RouteEntry Entry(uint32_t partition_id, const std::string& owner_address) {
    RouteEntry entry;
    entry.partition_id = partition_id;
    entry.owner_id = "owner-" + owner_address;
    entry.owner_address = owner_address;
    entry.epoch = 1;
    entry.state = static_cast<int32_t>(cvm::PartitionState::kStable);
    return entry;
}

// A complete fixed-layout table (1024 partitions) owned by one fake primary.
// The address is never dialed: this layer issues no business RPC.
RouteTable FixedTable(const std::string& owner_address) {
    RouteTable table;
    table.entries.reserve(table.partition_count);
    for (uint32_t id = 0; id < table.partition_count; ++id) {
        table.entries.push_back(Entry(id, owner_address));
    }
    return table;
}

// A legacy-layout table: `groups` rank groups over the legacy slot count.
RouteTable LegacyTable(const std::string& owner_address, uint32_t groups) {
    RouteTable table;
    table.schema_version = 0;
    table.partition_count = groups;
    table.legacy_hash_partition_count = cvm::LegacyPartitionCount();
    for (uint32_t id = 0; id < groups; ++id) {
        table.entries.push_back(Entry(id, owner_address));
    }
    return table;
}

std::string Serialize(const RouteTable& table) {
    std::string raw;
    EXPECT_EQ(EtcdViewStore::SerializeRouteTable(table, raw), ErrorCode::OK);
    return raw;
}

// A key of the default tenant that hashes to the partition, empty on give-up
// (one try out of 1024 hits on average).
std::string KeyOfPartition(uint32_t partition_id) {
    for (uint32_t i = 0; i < 1000000; ++i) {
        std::string key = "route_refresh_key_" + std::to_string(i);
        if (cvm::KeyToPartitionId(TenantId("default"), key) == partition_id) {
            return key;
        }
    }
    return {};
}

class RouteRefreshTest : public ::testing::Test {
   protected:
    void SetUp() override {
        if (const auto reason = GetEtcdSkipReason()) {
            GTEST_SKIP() << *reason;
        }
        const auto* info =
            ::testing::UnitTest::GetInstance()->current_test_info();
        ns_ = "route_refresh_" + Sanitize(info->test_suite_name()) + "_" +
              Sanitize(info->name()) + "_" + std::to_string(::getpid());
        namespaces_.push_back(ns_);
        // Cases opt into the legacy layout explicitly.
        ScopedLegacyLayoutEnv::Set(false);
    }

    void TearDown() override {
        for (const auto& ns : namespaces_) {
            const auto root = cvm::CvmNamespaceRoot(ns);
            const auto end = cvm::PrefixEnd(root);
            (void)EtcdHelper::DeleteRange(root.data(), root.size(), end.data(),
                                          end.size());
        }
    }

    // A second namespace of the same case (the read cache is per namespace).
    std::string NsFor(const std::string& suffix) {
        namespaces_.push_back(ns_ + "_" + suffix);
        return namespaces_.back();
    }

    static void Put(const std::string& key, const std::string& value) {
        ASSERT_EQ(
            EtcdHelper::Put(key.data(), key.size(), value.data(), value.size()),
            ErrorCode::OK);
    }

    // Writes the route table key and returns its modification revision.
    static EtcdRevisionId PutRouteTable(const std::string& ns,
                                        const RouteTable& table) {
        const auto key = cvm::RouteTableKey(ns);
        Put(key, Serialize(table));
        std::string value;
        EtcdRevisionId mod_revision = 0;
        EtcdRevisionId read_revision = 0;
        EXPECT_EQ(EtcdHelper::GetRevisioned(key, /*serializable=*/false, value,
                                            mod_revision, read_revision),
                  ErrorCode::OK);
        return mod_revision;
    }

    EtcdRevisionId PutRouteTable(const RouteTable& table) {
        return PutRouteTable(ns_, table);
    }

    // From here on every real read of the namespace answers NOT_EXIST.
    static void DeleteRouteTable(const std::string& ns) {
        const auto key = cvm::RouteTableKey(ns);
        const auto end = cvm::PrefixEnd(key);
        ASSERT_EQ(EtcdHelper::DeleteRange(key.data(), key.size(), end.data(),
                                          end.size()),
                  ErrorCode::OK);
    }

    void DeleteRouteTable() { DeleteRouteTable(ns_); }

    // Legacy cluster metadata with `groups` rank groups and one primary.
    static void SeedLegacyClusterMeta(const std::string& ns, uint32_t groups) {
        const cvm::PartitionLayout layout{0, 0, 1, groups,
                                          cvm::LegacyPartitionCount()};
        std::string raw;
        ASSERT_EQ(EtcdViewStore::SerializePartitionLayout(layout, raw),
                  ErrorCode::OK);
        Put(cvm::ClusterMetaKey(ns), raw);
    }

    static void SeedMaster(const std::string& ns, const std::string& id,
                           const std::string& address) {
        cvm::MasterRegistration member;
        member.master_id = id;
        member.address = address;
        std::string raw;
        ASSERT_EQ(EtcdViewStore::SerializeMasterRegistration(member, raw),
                  ErrorCode::OK);
        Put(cvm::MasterRegistrationKey(ns, id), raw);
    }

    std::string ns_;
    std::vector<std::string> namespaces_;
    ScopedLegacyLayoutEnv legacy_env_;
};

// ---------------------------------------------------------------------------
// R1: a route table revision only moves forward.

TEST_F(RouteRefreshTest, R1_RouteRevisionIsMonotonic) {
    MasterClient client(generate_uuid());
    const auto first = Serialize(FixedTable("127.0.0.1:1001"));
    const auto second = Serialize(FixedTable("127.0.0.1:1002"));

    ASSERT_EQ(client.ApplyRouteTable(first, 100), ErrorCode::OK);
    ASSERT_EQ(client.RouteRevision(), 100);
    ASSERT_EQ(AddressSet(client), (std::set<std::string>{"127.0.0.1:1001"}));

    // A stale or equal revision is answered OK but changes nothing.
    EXPECT_EQ(client.ApplyRouteTable(second, 99), ErrorCode::OK);
    EXPECT_EQ(client.RouteRevision(), 100);
    EXPECT_EQ(AddressSet(client), (std::set<std::string>{"127.0.0.1:1001"}));
    EXPECT_EQ(client.ApplyRouteTable(second, 100), ErrorCode::OK);
    EXPECT_EQ(client.RouteRevision(), 100);
    EXPECT_EQ(AddressSet(client), (std::set<std::string>{"127.0.0.1:1001"}));

    EXPECT_EQ(client.ApplyRouteTable(second, 101), ErrorCode::OK);
    EXPECT_EQ(client.RouteRevision(), 101);
    EXPECT_EQ(AddressSet(client), (std::set<std::string>{"127.0.0.1:1002"}));
}

// ---------------------------------------------------------------------------
// R2: a table of another layout never replaces the installed one.

TEST_F(RouteRefreshTest, R2_LayoutSwitchIsRejected) {
    ScopedLegacyLayoutEnv::Set(true);
    SeedLegacyClusterMeta(ns_, kLegacyGroups);
    const auto fixed = Serialize(FixedTable("127.0.0.1:2001"));

    // fixed -> legacy
    MasterClient fixed_client(generate_uuid());
    ASSERT_EQ(fixed_client.ApplyRouteTable(fixed, 100), ErrorCode::OK);
    EXPECT_EQ(fixed_client.ApplyRouteTable(
                  Serialize(LegacyTable("127.0.0.1:2002", kLegacyGroups)), 101),
              ErrorCode::INVALID_VERSION);
    EXPECT_EQ(fixed_client.RouteRevision(), 100);
    EXPECT_EQ(AddressSet(fixed_client),
              (std::set<std::string>{"127.0.0.1:2001"}));

    // legacy -> fixed. The first table of a client may be legacy when the
    // cluster metadata says so; going back to the fixed layout is refused.
    const auto legacy_ns = NsFor("legacy");
    SeedLegacyClusterMeta(legacy_ns, kLegacyGroups);
    const auto legacy_revision =
        PutRouteTable(legacy_ns, LegacyTable("127.0.0.1:2002", kLegacyGroups));
    MasterClient legacy_client(generate_uuid());
    ASSERT_EQ(
        legacy_client.LoadRoutingFromEtcd(FLAGS_etcd_endpoints, legacy_ns),
        ErrorCode::OK);
    ASSERT_EQ(legacy_client.RouteRevision(), legacy_revision);
    ASSERT_EQ(AddressSet(legacy_client),
              (std::set<std::string>{"127.0.0.1:2002"}));

    EXPECT_EQ(legacy_client.ApplyRouteTable(fixed, legacy_revision + 1),
              ErrorCode::INVALID_VERSION);
    EXPECT_EQ(legacy_client.RouteRevision(), legacy_revision);
    EXPECT_EQ(AddressSet(legacy_client),
              (std::set<std::string>{"127.0.0.1:2002"}));
}

// ---------------------------------------------------------------------------
// R3: without a route_table key a legacy namespace falls back to the ring
// derived from the cluster metadata and the registered members.

TEST_F(RouteRefreshTest, R3_LegacyNamespaceFallsBackWhenRouteTableIsAbsent) {
    const auto legacy_ns = NsFor("legacy");
    for (const auto& ns : {ns_, legacy_ns}) {
        SeedLegacyClusterMeta(ns, kLegacyGroups);
        // Registration order decides the ring: the first member is the primary.
        SeedMaster(ns, "z-first", "127.0.0.1:3001");
        SeedMaster(ns, "a-second", "127.0.0.1:3002");
    }

    // Without the legacy switch the absent key is reported as such.
    MasterClient plain(generate_uuid());
    EXPECT_EQ(plain.LoadRoutingFromEtcd(FLAGS_etcd_endpoints, ns_),
              ErrorCode::ETCD_KEY_NOT_EXIST);
    EXPECT_EQ(plain.RouteRevision(), 0);
    EXPECT_TRUE(plain.GetSubmasterAddresses().empty());

    ScopedLegacyLayoutEnv::Set(true);
    MasterClient client(generate_uuid());
    ASSERT_EQ(client.LoadRoutingFromEtcd(FLAGS_etcd_endpoints, legacy_ns),
              ErrorCode::OK);
    EXPECT_EQ(client.RoutingNamespace(), legacy_ns);
    // The fallback installs a ring, not a published table: no revision.
    EXPECT_EQ(client.RouteRevision(), 0);
    EXPECT_EQ(AddressSet(client), (std::set<std::string>{"127.0.0.1:3001"}));
}

// ---------------------------------------------------------------------------
// R6: inside the 10 s window a reload reuses the cached value.

TEST_F(RouteRefreshTest, R6_ReloadReusesTheCachedValueInsideTheReadWindow) {
    const auto revision = PutRouteTable(FixedTable("127.0.0.1:6001"));
    MasterClient client(generate_uuid());
    // LoadRoutingFromEtcd sets the namespace and performs the first read; a
    // bare ReloadRouteTable needs the namespace to be set already.
    ASSERT_EQ(client.LoadRoutingFromEtcd(FLAGS_etcd_endpoints, ns_),
              ErrorCode::OK);
    ASSERT_EQ(client.RouteRevision(), revision);

    EtcdRevisionId read_revision = 0;
    ASSERT_EQ(client.ReloadRouteTable(/*serializable=*/true, read_revision),
              ErrorCode::OK);
    ASSERT_GT(read_revision, 0);

    DeleteRouteTable();
    // Still OK although the key is gone: the cached value was reused.
    EtcdRevisionId cached_read_revision = 0;
    EXPECT_EQ(
        client.ReloadRouteTable(/*serializable=*/true, cached_read_revision),
        ErrorCode::OK);
    EXPECT_EQ(client.RouteRevision(), revision);
    EXPECT_EQ(cached_read_revision, read_revision);

    std::this_thread::sleep_for(
        std::chrono::milliseconds(kReadWindowMs + kReadWindowSlackMs));
    // The window expired, so this one really reads etcd.
    EtcdRevisionId late_read_revision = 0;
    EXPECT_EQ(
        client.ReloadRouteTable(/*serializable=*/true, late_read_revision),
        ErrorCode::ETCD_KEY_NOT_EXIST);
    EXPECT_EQ(client.RouteRevision(), revision);
}

// ---------------------------------------------------------------------------
// R7 (characterization): a failed read is cached for the whole window too, so
// a key that appears right after a failed reload stays invisible until the
// window expires. Flip the marked assertion when a failed read stops being
// cached.

TEST_F(RouteRefreshTest, R7_FailedReadIsCachedForTheReadWindow) {
    MasterClient client(generate_uuid());
    // The first read of the namespace fails: no route_table key yet.
    ASSERT_EQ(client.LoadRoutingFromEtcd(FLAGS_etcd_endpoints, ns_),
              ErrorCode::ETCD_KEY_NOT_EXIST);
    ASSERT_EQ(client.RouteRevision(), 0);

    const auto revision = PutRouteTable(FixedTable("127.0.0.1:7001"));
    EtcdRevisionId read_revision = 0;
    EXPECT_EQ(client.ReloadRouteTable(/*serializable=*/true, read_revision),
              ErrorCode::ETCD_KEY_NOT_EXIST)
        << "characterization: the cached error hides the new key";
    EXPECT_EQ(client.RouteRevision(), 0);
    EXPECT_TRUE(client.GetSubmasterAddresses().empty());

    std::this_thread::sleep_for(
        std::chrono::milliseconds(kReadWindowMs + kReadWindowSlackMs));
    EXPECT_EQ(client.ReloadRouteTable(/*serializable=*/true, read_revision),
              ErrorCode::OK);
    EXPECT_EQ(client.RouteRevision(), revision);
    EXPECT_EQ(AddressSet(client), (std::set<std::string>{"127.0.0.1:7001"}));
}

// ---------------------------------------------------------------------------
// R8: concurrent refreshes converge on one table. The strict single-flight
// count is not observable black-box; correctness and crash freedom are. All
// threads reload: RefreshSubmasterRouting is private (see the header note).

TEST_F(RouteRefreshTest, R8_ConcurrentRefreshesConvergeOnOneTable) {
    constexpr int kThreads = 10;
    const auto revision = PutRouteTable(FixedTable("127.0.0.1:8001"));
    MasterClient client(generate_uuid());

    std::vector<ErrorCode> results(kThreads, ErrorCode::INTERNAL_ERROR);
    std::vector<std::thread> threads;
    threads.reserve(kThreads);
    // Wave 1: every thread races for the first read of the namespace.
    for (int i = 0; i < kThreads; ++i) {
        threads.emplace_back([&, i] {
            results[i] = client.LoadRoutingFromEtcd(FLAGS_etcd_endpoints, ns_);
        });
    }
    for (auto& thread : threads) {
        thread.join();
    }
    for (const auto result : results) {
        EXPECT_EQ(result, ErrorCode::OK);
    }
    EXPECT_EQ(client.RouteRevision(), revision);
    EXPECT_EQ(AddressSet(client), (std::set<std::string>{"127.0.0.1:8001"}));

    // Wave 2: plain reloads against the populated cache.
    threads.clear();
    std::fill(results.begin(), results.end(), ErrorCode::INTERNAL_ERROR);
    for (int i = 0; i < kThreads; ++i) {
        threads.emplace_back([&, i] {
            EtcdRevisionId read_revision = 0;
            results[i] =
                client.ReloadRouteTable(/*serializable=*/true, read_revision);
        });
    }
    for (auto& thread : threads) {
        thread.join();
    }
    for (const auto result : results) {
        EXPECT_EQ(result, ErrorCode::OK);
    }
    EXPECT_EQ(client.RouteRevision(), revision);
    EXPECT_EQ(AddressSet(client), (std::set<std::string>{"127.0.0.1:8001"}));
}

// ---------------------------------------------------------------------------
// R9: the read window of one namespace does not hold back another one.

TEST_F(RouteRefreshTest, R9_ReadWindowsAreIsolatedPerNamespace) {
    const auto ns_a = NsFor("a");
    const auto ns_b = NsFor("b");
    MasterClient client(generate_uuid());

    const auto revision_a = PutRouteTable(ns_a, FixedTable("127.0.0.1:9001"));
    ASSERT_EQ(client.LoadRoutingFromEtcd(FLAGS_etcd_endpoints, ns_a),
              ErrorCode::OK);
    ASSERT_EQ(client.RouteRevision(), revision_a);
    // ns-A is inside its read window with a stale (now deleted) key.
    DeleteRouteTable(ns_a);
    EtcdRevisionId read_revision = 0;
    ASSERT_EQ(client.ReloadRouteTable(/*serializable=*/true, read_revision),
              ErrorCode::OK);
    ASSERT_EQ(client.RouteRevision(), revision_a);

    // ns-B has its own cache entry: its first read goes to etcd right away.
    const auto revision_b = PutRouteTable(ns_b, FixedTable("127.0.0.1:9002"));
    ASSERT_EQ(client.LoadRoutingFromEtcd(FLAGS_etcd_endpoints, ns_b),
              ErrorCode::OK);
    EXPECT_EQ(client.RoutingNamespace(), ns_b);
    EXPECT_EQ(client.RouteRevision(), revision_b);
    EXPECT_EQ(AddressSet(client), (std::set<std::string>{"127.0.0.1:9002"}));
}

// ---------------------------------------------------------------------------
// R11: corrupt values are rejected and leave the installed routing alone.

TEST_F(RouteRefreshTest, R11_CorruptTablesAreRejected) {
    MasterClient client(generate_uuid());
    const auto valid = Serialize(FixedTable("127.0.0.1:11001"));
    ASSERT_EQ(client.ApplyRouteTable(valid, 100), ErrorCode::OK);
    ASSERT_EQ(AddressSet(client), (std::set<std::string>{"127.0.0.1:11001"}));

    // Not JSON at all.
    EXPECT_NE(client.ApplyRouteTable("this is not a route table", 101),
              ErrorCode::OK);

    // A partition id outside the fixed layout.
    Json::Value out_of_range;
    ASSERT_TRUE(ParseJson(valid, &out_of_range));
    ASSERT_TRUE(out_of_range["entries"].isArray());
    ASSERT_FALSE(out_of_range["entries"].empty());
    out_of_range["entries"][0]["partition_id"] = cvm::kPartitionCount;
    EXPECT_NE(client.ApplyRouteTable(DumpJson(out_of_range), 102),
              ErrorCode::OK);

    // A partition count the fixed layout does not have.
    Json::Value wrong_count;
    ASSERT_TRUE(ParseJson(valid, &wrong_count));
    wrong_count["partition_count"] = cvm::kPartitionCount / 2;
    EXPECT_NE(client.ApplyRouteTable(DumpJson(wrong_count), 103),
              ErrorCode::OK);

    EXPECT_EQ(client.RouteRevision(), 100);
    EXPECT_EQ(AddressSet(client), (std::set<std::string>{"127.0.0.1:11001"}));
}

// ---------------------------------------------------------------------------
// R12: the published wire format round-trips field by field, the table is a
// sparse array indexed by partition id (D2-2), and a table the router cannot
// install never replaces the routing that is already installed.

TEST_F(RouteRefreshTest,
       R12_SerializationRoundTripsAndSparseTablesAreValidated) {
    // A fixed-layout table as a publisher writes it: sorted, sparse (one
    // entry per assigned partition, not 1024 slots), addresses inlined.
    RouteTable table;
    table.version = 7;
    table.entries = {Entry(0, "127.0.0.1:12001"), Entry(511, "127.0.0.1:12002"),
                     Entry(1023, "127.0.0.1:12003")};
    table.entries[1].state =
        static_cast<int32_t>(cvm::PartitionState::kMigrating);
    table.entries[1].migrating_to_address = "127.0.0.1:12004";

    const auto raw = Serialize(table);
    EXPECT_EQ(raw.find("slot_count"), std::string::npos);
    EXPECT_EQ(raw.find("\"rank\""), std::string::npos);
    EXPECT_NE(raw.find("\"partition_id\""), std::string::npos);

    RouteTable decoded;
    ASSERT_EQ(EtcdViewStore::DeserializeRouteTable(raw, decoded),
              ErrorCode::OK);
    EXPECT_EQ(decoded.version, 7u);
    EXPECT_EQ(decoded.schema_version, cvm::kPartitionLayoutVersion);
    EXPECT_EQ(decoded.partition_count, cvm::kPartitionCount);
    EXPECT_EQ(decoded.legacy_hash_partition_count, 0u);
    ASSERT_EQ(decoded.entries.size(), 3u)
        << "characterization: the table is a sparse array (D2-2)";
    for (size_t i = 0; i < table.entries.size(); ++i) {
        EXPECT_EQ(decoded.entries[i], table.entries[i]);
    }
    EXPECT_TRUE(cvm::SameRouteContent(table, decoded));

    // The client indexes the sparse array by partition id: a key of a listed
    // partition resolves to the inlined owner address, a key of an unlisted
    // partition has no owner.
    MasterClient client(generate_uuid());
    ASSERT_EQ(client.ApplyRouteTable(raw, 200), ErrorCode::OK);
    EXPECT_EQ(client.RouteRevision(), 200);
    const auto owner_of = [&](uint32_t partition_id) {
        const auto key = KeyOfPartition(partition_id);
        EXPECT_FALSE(key.empty()) << "no key hashes to " << partition_id;
        return client.ResolveSubmaster(key);
    };
    EXPECT_EQ(owner_of(0), std::optional<std::string>("127.0.0.1:12001"));
    EXPECT_EQ(owner_of(511), std::optional<std::string>("127.0.0.1:12002"));
    EXPECT_EQ(owner_of(1023), std::optional<std::string>("127.0.0.1:12003"));
    EXPECT_FALSE(owner_of(1).has_value());
    // The migration target is part of the address set as well.
    EXPECT_EQ(AddressSet(client),
              (std::set<std::string>{"127.0.0.1:12001", "127.0.0.1:12002",
                                     "127.0.0.1:12003", "127.0.0.1:12004"}));

    // Tables the router cannot install: a duplicate partition, an epoch of
    // zero, a state outside the enum. The wire format is well-formed, so they
    // decode, but they are refused and the installed routing stays.
    const auto refused = [&](const RouteTable& broken, const char* what) {
        const auto broken_raw = Serialize(broken);
        EXPECT_EQ(client.ApplyRouteTable(broken_raw, 201),
                  ErrorCode::INVALID_PARAMS)
            << what;
        EXPECT_EQ(client.RouteRevision(), 200) << what;
        EXPECT_EQ(owner_of(0), std::optional<std::string>("127.0.0.1:12001"))
            << what;
    };
    auto duplicate = table;
    duplicate.entries.push_back(Entry(0, "127.0.0.1:12009"));
    refused(duplicate, "duplicate partition id");
    auto zero_epoch = table;
    zero_epoch.entries[0].epoch = 0;
    refused(zero_epoch, "epoch 0");
    auto bad_state = table;
    bad_state.entries[0].state = 7;
    refused(bad_state, "state outside the enum");

    // A partition id outside the fixed layout never even decodes.
    Json::Value out_of_range;
    ASSERT_TRUE(ParseJson(raw, &out_of_range));
    ASSERT_TRUE(out_of_range["entries"].isArray());
    ASSERT_FALSE(out_of_range["entries"].empty());
    out_of_range["entries"][0]["partition_id"] = cvm::kPartitionCount;
    EXPECT_EQ(client.ApplyRouteTable(DumpJson(out_of_range), 202),
              ErrorCode::DESERIALIZE_FAIL);
    EXPECT_EQ(client.RouteRevision(), 200);
    EXPECT_EQ(owner_of(0), std::optional<std::string>("127.0.0.1:12001"));

    // A legacy table is only accepted when the layout switch allows it.
    const auto legacy_raw =
        Serialize(LegacyTable("127.0.0.1:12005", kLegacyGroups));
    RouteTable legacy;
    EXPECT_EQ(EtcdViewStore::DeserializeRouteTable(legacy_raw, legacy),
              ErrorCode::INVALID_VERSION);
    ASSERT_EQ(EtcdViewStore::DeserializeRouteTable(legacy_raw, legacy,
                                                   /*allow_legacy=*/true),
              ErrorCode::OK);
    EXPECT_FALSE(legacy.fixed_partitions());
    EXPECT_EQ(legacy.partition_count, kLegacyGroups);
    EXPECT_EQ(legacy.legacy_hash_partition_count, cvm::LegacyPartitionCount());
    ASSERT_EQ(legacy.entries.size(), kLegacyGroups);
    EXPECT_EQ(legacy.entries.front().owner_address, "127.0.0.1:12005");
}

}  // namespace
}  // namespace mooncake::test

// The binary defines --etcd_endpoints; gtest_main would never parse it and the
// flag would stay at its default, so the test provides its own entry point
// (same as cvm_controller_ha_test). gtest goes first and strips its own flags
// from argv, so --gtest_filter and --etcd_endpoints both work; gflags then
// only sees the suite flag.
int main(int argc, char** argv) {
    google::InitGoogleLogging(argv[0]);
    ::testing::InitGoogleTest(&argc, argv);
    gflags::ParseCommandLineFlags(&argc, &argv, /*remove_flags=*/true);
    return RUN_ALL_TESTS();
}
