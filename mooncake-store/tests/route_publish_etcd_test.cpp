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

// Route publication contracts of EtcdViewStore against a real etcd, driven
// only through its public static API (no controller, no master process, no
// client, no production change):
//
//   CreatePartitionAssign / CASSwitchPartitionOwner
//       a partition assignment and the aggregated route table are written by
//       one etcd transaction, and a lost CAS leaves both keys untouched
//   PublishRouteTable
//       the compare matrix (absent / value / leader record / leader_revision
//       CAS) and the one-shot catch-up publication after a bootstrap batch
//   WatchRouteTable
//       a watch event carries the whole table, so a consumer never has to
//       read it back
//
// Scenario ids RP1-RP6 are the L1 publish-side track of the SubMaster HA
// chapter 2 / 9 UT/ST design (§3.3.1). Every existing route test stands on
// the consuming side; this file is the publication side.
//
// "Same transaction" is asserted black-box: etcd gives every key written by
// one transaction the same mod_revision, so equal mod_revisions of
// partitions/<id> and route_table prove that they were written together.
//
// The suite is skipped as a whole when etcd is not reachable (same pattern as
// route_refresh_test.cpp). Every case owns its namespace; the suite never
// compacts or stops etcd, so it is safe on a shared instance.

#include <gflags/gflags.h>
#include <glog/logging.h>
#include <gtest/gtest.h>

#include <unistd.h>

#include <algorithm>
#include <cctype>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdlib>
#include <mutex>
#include <optional>
#include <string>
#include <vector>

#include "cvm/cvm_keys.h"
#include "cvm/cvm_types.h"
#include "cvm/etcd_view_store.h"
#include "cvm/ha_policy.h"
#include "cvm/legacy_partition_layout.h"
#include "etcd_helper.h"
#include "types.h"

DEFINE_string(etcd_endpoints, "127.0.0.1:12379",
              "Etcd endpoints for the route publish tests");

namespace mooncake::test {
namespace {

using cvm::EtcdViewStore;
using cvm::PartitionAssign;
using cvm::PartitionState;
using cvm::RouteEntry;
using cvm::RouteTable;
using mooncake::ErrorCode;

using Clock = std::chrono::steady_clock;

constexpr char kLeaderId[] = "leader-a";
constexpr char kLeaderAddress[] = "127.0.0.1:7001";
constexpr char kPeerId[] = "peer-b";
constexpr char kPeerAddress[] = "127.0.0.1:7002";
constexpr char kGhostId[] = "ghost-leader";
constexpr uint32_t kPartitionId = 7;
constexpr int32_t kStable = static_cast<int32_t>(PartitionState::kStable);
// The registrations only have to outlive one case; nothing renews them.
constexpr int kMemberLeaseTtlSecs = 300;
constexpr int kWatchTimeoutMs = 10000;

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
    const std::string probe_key = "route_publish_probe_connection_key";
    std::string value;
    EtcdRevisionId revision = 0;
    if (EtcdHelper::Get(probe_key.data(), probe_key.size(), value, revision) ==
        ErrorCode::ETCD_OPERATION_ERROR) {
        LOG(WARNING) << "Etcd not reachable at " << FLAGS_etcd_endpoints
                     << ", skipping route publish tests.";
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

std::string Sanitize(const std::string& text) {
    std::string out;
    out.reserve(text.size());
    for (const char c : text) {
        out.push_back(std::isalnum(static_cast<unsigned char>(c)) ? c : '_');
    }
    return out;
}

struct KeyState {
    std::string value;
    EtcdRevisionId mod_revision{0};
    EtcdRevisionId read_revision{0};
};

// A key with its modification revision; nullopt when it is absent.
std::optional<KeyState> ReadKey(const std::string& key) {
    KeyState state;
    if (EtcdHelper::GetRevisioned(key, /*serializable=*/false, state.value,
                                  state.mod_revision,
                                  state.read_revision) != ErrorCode::OK) {
        return std::nullopt;
    }
    return state;
}

RouteEntry Entry(uint32_t partition_id, const std::string& owner_id,
                 const std::string& owner_address, uint64_t epoch,
                 int32_t state = kStable,
                 const std::string& migrating_to_address = {}) {
    RouteEntry entry;
    entry.partition_id = partition_id;
    entry.owner_id = owner_id;
    entry.owner_address = owner_address;
    entry.epoch = epoch;
    entry.state = state;
    entry.migrating_to_address = migrating_to_address;
    return entry;
}

const RouteEntry* FindEntry(const RouteTable& table, uint32_t partition_id) {
    const auto it = std::lower_bound(table.entries.begin(), table.entries.end(),
                                     partition_id,
                                     [](const RouteEntry& entry, uint32_t id) {
                                         return entry.partition_id < id;
                                     });
    return it != table.entries.end() && it->partition_id == partition_id
               ? &*it
               : nullptr;
}

// ---------------------------------------------------------------------------
// Route table watch collector. The callback runs on a Go goroutine thread, so
// everything it touches is guarded; WaitNext() returns the first event of a
// given type that arrived after a given index.

struct RouteWatchEvent {
    std::string key;
    std::string value;
    int type{0};  // 0 = PUT, 1 = DELETE, 2 = WATCH_BROKEN
    int64_t revision{0};
};

class RouteWatchCollector {
   public:
    void OnEvent(const char* key, size_t key_size, const char* value,
                 size_t value_size, int type, int64_t revision) {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            RouteWatchEvent event;
            if (key != nullptr) event.key.assign(key, key_size);
            if (value != nullptr) event.value.assign(value, value_size);
            event.type = type;
            event.revision = revision;
            events_.push_back(std::move(event));
        }
        cv_.notify_all();
    }

    size_t Size() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return events_.size();
    }

    // The first event of `type` at or after `index`; nullopt when none
    // arrives in time. Filtering by type keeps a caller independent of
    // whatever else the watch delivers in between.
    std::optional<RouteWatchEvent> WaitNext(size_t index, int type,
                                            int timeoutMs) const {
        std::unique_lock<std::mutex> lock(mutex_);
        const auto deadline =
            Clock::now() + std::chrono::milliseconds(timeoutMs);
        const auto find = [&] {
            for (size_t i = index; i < events_.size(); ++i) {
                if (events_[i].type == type) return i;
            }
            return events_.size();
        };
        while (true) {
            const size_t found = find();
            if (found < events_.size()) return events_[found];
            if (cv_.wait_until(lock, deadline) == std::cv_status::timeout) {
                const size_t last = find();
                return last < events_.size()
                           ? std::optional<RouteWatchEvent>(events_[last])
                           : std::nullopt;
            }
        }
    }

   private:
    mutable std::mutex mutex_;
    mutable std::condition_variable cv_;
    std::vector<RouteWatchEvent> events_;
};

void OnRouteWatchEvent(void* context, const char* key, size_t key_size,
                       const char* value, size_t value_size, int type,
                       int64_t revision) {
    static_cast<RouteWatchCollector*>(context)->OnEvent(
        key, key_size, value, value_size, type, revision);
}

class RoutePublishEtcdTest : public ::testing::Test {
   protected:
    void SetUp() override {
        if (const auto reason = GetEtcdSkipReason()) {
            GTEST_SKIP() << *reason;
        }
        const auto* info =
            ::testing::UnitTest::GetInstance()->current_test_info();
        ns_ = "route_publish_" + Sanitize(info->test_suite_name()) + "_" +
              Sanitize(info->name()) + "_" + std::to_string(::getpid());
        // gtest calls TearDown() even when SetUp() skipped or failed, and the
        // etcd helpers abort in a build without etcd: clean up only once
        // armed, which happens right after the skip check.
        armed_ = true;
        // Every case here publishes the fixed layout.
        ::unsetenv(cvm::kLegacySubmasterLayoutEnv);

        // Two real registrations: the create_revision of the leader's key is
        // the write fence, the peer gives its route entries a real address.
        ASSERT_EQ(RegisterMember(kLeaderId, kLeaderAddress), ErrorCode::OK);
        ASSERT_EQ(RegisterMember(kPeerId, kPeerAddress), ErrorCode::OK);
        std::vector<cvm::MasterRegistration> members;
        ViewVersionId version = 0;
        ASSERT_EQ(EtcdViewStore::LoadAllMasters(ns_, members, version),
                  ErrorCode::OK);
        const auto leader = std::find_if(
            members.begin(), members.end(),
            [](const auto& member) { return member.master_id == kLeaderId; });
        ASSERT_NE(leader, members.end());
        ASSERT_GT(leader->create_revision, 0);
        fence_.master_id = kLeaderId;
        fence_.term = leader->create_revision;
        fence_.fixed_partitions = true;

        // The rewritten base fences every control-plane write with the
        // published leader record as well (LeaderCompares compare ②).
        // Synthesize it exactly as the elected CVM would
        // (cvm_controller.cpp:3172), minus the lease: this layer tests the
        // compare semantics, not the lease lifecycle.
        const auto leader_key = cvm::CvmLeaderKey(ns_);
        const auto leader_value = cvm::CvmLeaderValue(kLeaderId, fence_.term);
        ASSERT_EQ(EtcdHelper::Put(leader_key.data(), leader_key.size(),
                                  leader_value.data(), leader_value.size()),
                  ErrorCode::OK);

        // StorePartitionAndRoute builds the first table from the layout.
        ASSERT_EQ(
            EtcdViewStore::SaveClusterMeta(ns_, cvm::PartitionLayout{}, fence_),
            ErrorCode::OK);
    }

    void TearDown() override {
        if (!armed_) return;
        // A watch that outlived its case would call back into a dead context.
        (void)EtcdViewStore::CancelWatchRouteTable(ns_);
        (void)EtcdViewStore::WaitWatchRouteTableStopped(ns_, 5000);
        for (const auto lease : leases_) {
            (void)EtcdHelper::RevokeLease(lease);
        }
        const auto root = cvm::CvmNamespaceRoot(ns_);
        const auto end = cvm::PrefixEnd(root);
        (void)EtcdHelper::DeleteRange(root.data(), root.size(), end.data(),
                                      end.size());
    }

    ErrorCode RegisterMember(const std::string& id,
                             const std::string& address) {
        EtcdLeaseId lease = 0;
        if (EtcdHelper::GrantLease(kMemberLeaseTtlSecs, lease) !=
            ErrorCode::OK) {
            return ErrorCode::ETCD_OPERATION_ERROR;
        }
        leases_.push_back(lease);
        cvm::MasterRegistration reg;
        reg.master_id = id;
        reg.address = address;
        reg.role = static_cast<int32_t>(cvm::MasterRole::kPrimary);
        return EtcdViewStore::RegisterMaster(ns_, reg, lease);
    }

    std::string AssignmentKey(uint32_t partition_id = kPartitionId) const {
        return cvm::AssignmentKey(ns_, partition_id);
    }
    std::string RouteKey() const { return cvm::RouteTableKey(ns_); }

    static PartitionAssign Assign(uint32_t partition_id,
                                  const std::string& owner, uint64_t epoch) {
        PartitionAssign assign;
        assign.partition_id = partition_id;
        assign.primary_id = owner;
        assign.epoch = epoch;
        assign.state = kStable;
        return assign;
    }

    std::optional<PartitionAssign> LoadAssign(uint32_t partition_id) {
        PartitionAssign assign;
        ViewVersionId version = 0;
        if (EtcdViewStore::LoadPartitionAssign(ns_, partition_id, assign,
                                               version) != ErrorCode::OK) {
            return std::nullopt;
        }
        return assign;
    }

    std::string ns_;
    cvm::CvmWriteFence fence_;
    std::vector<EtcdLeaseId> leases_;
    bool armed_{false};
};

// ---------------------------------------------------------------------------
// RP1: creating an assignment publishes the aggregated route table in the same
// etcd transaction.

TEST_F(RoutePublishEtcdTest, RP1_AssignmentAndRouteTableShareOneTransaction) {
    ASSERT_EQ(EtcdViewStore::CreatePartitionAssign(
                  ns_, Assign(kPartitionId, kLeaderId, 1), fence_),
              ErrorCode::OK);

    const auto assignment = ReadKey(AssignmentKey());
    const auto route = ReadKey(RouteKey());
    ASSERT_TRUE(assignment.has_value());
    ASSERT_TRUE(route.has_value());
    // One transaction, one mod_revision for every key it wrote.
    EXPECT_GT(assignment->mod_revision, 0);
    EXPECT_EQ(assignment->mod_revision, route->mod_revision);

    const auto stored = LoadAssign(kPartitionId);
    ASSERT_TRUE(stored.has_value());
    EXPECT_EQ(stored->partition_id, kPartitionId);
    EXPECT_EQ(stored->primary_id, kLeaderId);
    EXPECT_EQ(stored->epoch, 1u);
    EXPECT_EQ(stored->state, kStable);
    EXPECT_EQ(stored->mod_revision, assignment->mod_revision);

    RouteTable table;
    std::string raw;
    ASSERT_EQ(EtcdViewStore::LoadRouteTable(ns_, table, raw), ErrorCode::OK);
    EXPECT_EQ(raw, route->value);
    EXPECT_TRUE(table.fixed_partitions());
    EXPECT_EQ(table.schema_version, cvm::kPartitionLayoutVersion);
    EXPECT_EQ(table.partition_count, cvm::kPartitionCount);
    // The table is sparse: it holds exactly the partitions that have an
    // assignment, each with its owner address inlined.
    ASSERT_EQ(table.entries.size(), 1u);
    EXPECT_EQ(table.entries.front(),
              Entry(kPartitionId, kLeaderId, kLeaderAddress, 1));

    // The oplog fence is part of the same transaction.
    const auto fence = ReadKey(cvm::PartitionOpLogFenceKey(ns_, kPartitionId));
    ASSERT_TRUE(fence.has_value());
    EXPECT_EQ(fence->value, cvm::PartitionOpLogFenceValue(kLeaderId, 1));
    EXPECT_EQ(fence->mod_revision, assignment->mod_revision);
}

// ---------------------------------------------------------------------------
// RP2: an owner switch advances the assignment and the table together; a
// switch that lost its CAS (stale assignment view or dead leader) writes
// nothing at all.

TEST_F(RoutePublishEtcdTest,
       RP2_OwnerSwitchAdvancesBothKeysAndALostCasWritesNothing) {
    ASSERT_EQ(EtcdViewStore::CreatePartitionAssign(
                  ns_, Assign(kPartitionId, kLeaderId, 1), fence_),
              ErrorCode::OK);
    const auto first = LoadAssign(kPartitionId);
    ASSERT_TRUE(first.has_value());
    ASSERT_GT(first->mod_revision, 0);

    PartitionAssign switched;
    ASSERT_EQ(EtcdViewStore::CASSwitchPartitionOwner(
                  ns_, *first, kPeerId, PartitionState::kStable, "", switched,
                  /*new_standby_ids=*/nullptr, fence_),
              ErrorCode::OK);
    EXPECT_EQ(switched.primary_id, kPeerId);
    EXPECT_EQ(switched.epoch, 2u);

    const auto assignment = ReadKey(AssignmentKey());
    const auto route = ReadKey(RouteKey());
    ASSERT_TRUE(assignment.has_value());
    ASSERT_TRUE(route.has_value());
    EXPECT_EQ(assignment->mod_revision, route->mod_revision);
    EXPECT_GT(assignment->mod_revision, first->mod_revision);

    const auto stored = LoadAssign(kPartitionId);
    ASSERT_TRUE(stored.has_value());
    EXPECT_EQ(stored->primary_id, kPeerId);
    EXPECT_EQ(stored->epoch, 2u);
    RouteTable table;
    std::string raw;
    ASSERT_EQ(EtcdViewStore::LoadRouteTable(ns_, table, raw), ErrorCode::OK);
    ASSERT_EQ(table.entries.size(), 1u);
    EXPECT_EQ(table.entries.front(),
              Entry(kPartitionId, kPeerId, kPeerAddress, 2));
    const auto fence = ReadKey(cvm::PartitionOpLogFenceKey(ns_, kPartitionId));
    ASSERT_TRUE(fence.has_value());
    EXPECT_EQ(fence->value, cvm::PartitionOpLogFenceValue(kPeerId, 2));

    // The assignment view is stale now: the CAS on its mod_revision fails.
    // CASSwitchPartitionOwner reports every failed transaction as STALE_ROUTE.
    PartitionAssign rejected;
    EXPECT_EQ(EtcdViewStore::CASSwitchPartitionOwner(
                  ns_, *first, kLeaderId, PartitionState::kStable, "", rejected,
                  /*new_standby_ids=*/nullptr, fence_),
              ErrorCode::STALE_ROUTE);

    // A fresh view under a fence of a leader nobody registered fails too.
    const auto current = LoadAssign(kPartitionId);
    ASSERT_TRUE(current.has_value());
    const cvm::CvmWriteFence ghost{kGhostId, fence_.term + 1000, true};
    EXPECT_EQ(EtcdViewStore::CASSwitchPartitionOwner(
                  ns_, *current, kLeaderId, PartitionState::kStable, "",
                  rejected, /*new_standby_ids=*/nullptr, ghost),
              ErrorCode::STALE_ROUTE);

    // Neither failure wrote anything: same revisions, same values.
    const auto assignment_after = ReadKey(AssignmentKey());
    const auto route_after = ReadKey(RouteKey());
    ASSERT_TRUE(assignment_after.has_value());
    ASSERT_TRUE(route_after.has_value());
    EXPECT_EQ(assignment_after->mod_revision, assignment->mod_revision);
    EXPECT_EQ(assignment_after->value, assignment->value);
    EXPECT_EQ(route_after->mod_revision, route->mod_revision);
    EXPECT_EQ(route_after->value, route->value);
    const auto stored_after = LoadAssign(kPartitionId);
    ASSERT_TRUE(stored_after.has_value());
    EXPECT_EQ(stored_after->primary_id, kPeerId);
    EXPECT_EQ(stored_after->epoch, 2u);
}

// ---------------------------------------------------------------------------
// RP3 (characterization): a "switch" to the current owner changes neither
// owner, state nor epoch, so the route table is not written again. The
// assignment key is rewritten (its revision moves), the table keeps its
// revision: no useless push to every client. Flip the marked assertion when a
// no-op switch starts republishing the table.

TEST_F(RoutePublishEtcdTest, RP3_ASwitchThatChangesNothingKeepsTheTable) {
    ASSERT_EQ(EtcdViewStore::CreatePartitionAssign(
                  ns_, Assign(kPartitionId, kLeaderId, 1), fence_),
              ErrorCode::OK);
    const auto route_before = ReadKey(RouteKey());
    const auto assignment_before = ReadKey(AssignmentKey());
    ASSERT_TRUE(route_before.has_value());
    ASSERT_TRUE(assignment_before.has_value());
    const auto current = LoadAssign(kPartitionId);
    ASSERT_TRUE(current.has_value());

    PartitionAssign out;
    ASSERT_EQ(EtcdViewStore::CASSwitchPartitionOwner(
                  ns_, *current, kLeaderId, PartitionState::kStable, "", out,
                  /*new_standby_ids=*/nullptr, fence_),
              ErrorCode::OK);
    EXPECT_EQ(out.primary_id, kLeaderId);
    EXPECT_EQ(out.epoch, current->epoch);

    const auto route_after = ReadKey(RouteKey());
    const auto assignment_after = ReadKey(AssignmentKey());
    ASSERT_TRUE(route_after.has_value());
    ASSERT_TRUE(assignment_after.has_value());
    EXPECT_GT(assignment_after->mod_revision, assignment_before->mod_revision);
    EXPECT_EQ(route_after->mod_revision, route_before->mod_revision)
        << "characterization: a no-op switch does not republish the table";
    EXPECT_EQ(route_after->value, route_before->value);
}

// ---------------------------------------------------------------------------
// RP4: the compare matrix of PublishRouteTable. Every failed compare leaves
// the published table exactly as it was.

TEST_F(RoutePublishEtcdTest, RP4_PublishRouteTableCompareMatrix) {
    RouteTable first;
    first.version = 1;
    first.entries = {Entry(kPartitionId, kLeaderId, kLeaderAddress, 1)};
    std::string first_raw;
    ASSERT_EQ(EtcdViewStore::SerializeRouteTable(first, first_raw),
              ErrorCode::OK);

    // ① absent + expect_absent: created.
    ASSERT_EQ(EtcdViewStore::PublishRouteTable(ns_, first, /*expected_raw=*/"",
                                               /*expect_absent=*/true, fence_),
              ErrorCode::OK);
    const auto created = ReadKey(RouteKey());
    ASSERT_TRUE(created.has_value());
    EXPECT_EQ(created->value, first_raw);
    EXPECT_GT(created->mod_revision, 0);

    RouteTable second = first;
    second.version = 2;
    second.entries = {Entry(kPartitionId, kPeerId, kPeerAddress, 2),
                      Entry(9, kLeaderId, kLeaderAddress, 1)};
    std::string second_raw;
    ASSERT_EQ(EtcdViewStore::SerializeRouteTable(second, second_raw),
              ErrorCode::OK);

    // A failed compare writes nothing: the table is still exactly the one the
    // compare was made against.
    const auto expect_unchanged = [&](const std::string& expected_raw,
                                      EtcdRevisionId expected_mod_revision,
                                      const char* what) {
        const auto now = ReadKey(RouteKey());
        ASSERT_TRUE(now.has_value()) << what;
        EXPECT_EQ(now->mod_revision, expected_mod_revision) << what;
        EXPECT_EQ(now->value, expected_raw) << what;
    };

    // ② expect_absent on a key that exists.
    EXPECT_EQ(EtcdViewStore::PublishRouteTable(ns_, second, "", true, fence_),
              ErrorCode::ETCD_TRANSACTION_FAIL);
    expect_unchanged(first_raw, created->mod_revision,
                     "expect_absent on an existing table");

    // ③ the expected value is not the published one.
    EXPECT_EQ(EtcdViewStore::PublishRouteTable(ns_, second, first_raw + " ",
                                               false, fence_),
              ErrorCode::ETCD_TRANSACTION_FAIL);
    expect_unchanged(first_raw, created->mod_revision,
                     "value compare against a wrong expected value");

    // ④ the fence term is not the create_revision of the registration
    // (LeaderCompares ①), so the leader record does not match either (②).
    auto bad_term = fence_;
    bad_term.term += 1000;
    EXPECT_EQ(EtcdViewStore::PublishRouteTable(ns_, second, first_raw, false,
                                               bad_term),
              ErrorCode::ETCD_TRANSACTION_FAIL);
    expect_unchanged(first_raw, created->mod_revision,
                     "leader term compare against a wrong revision");

    // ⑤ a fence of a leader nobody registered: masters/<ghost> does not exist
    // (LeaderCompares ①) and the leader record names another master (②).
    auto ghost = fence_;
    ghost.master_id = kGhostId;
    EXPECT_EQ(
        EtcdViewStore::PublishRouteTable(ns_, second, first_raw, false, ghost),
        ErrorCode::ETCD_TRANSACTION_FAIL);
    expect_unchanged(first_raw, created->mod_revision,
                     "leader key that does not exist");

    // ⑥ the right expected value under the right fence: published, and the
    // revision moves forward.
    ASSERT_EQ(
        EtcdViewStore::PublishRouteTable(ns_, second, first_raw, false, fence_),
        ErrorCode::OK);
    const auto updated = ReadKey(RouteKey());
    ASSERT_TRUE(updated.has_value());
    EXPECT_EQ(updated->value, second_raw);
    EXPECT_GT(updated->mod_revision, created->mod_revision);

    // ⑦ the optional leader_revision compare (LeaderCompares ③): a stale
    // revision of the leader record fails the txn even when the value compare
    // and the registration fence both pass.
    RouteTable third = second;
    third.version = 3;
    std::string third_raw;
    ASSERT_EQ(EtcdViewStore::SerializeRouteTable(third, third_raw),
              ErrorCode::OK);

    const auto leader_key = cvm::CvmLeaderKey(ns_);
    std::string leader_raw;
    EtcdRevisionId leader_mod = 0, leader_read = 0;
    ASSERT_EQ(EtcdHelper::GetRevisioned(leader_key, /*serializable=*/false,
                                        leader_raw, leader_mod, leader_read),
              ErrorCode::OK);
    ASSERT_GT(leader_mod, 0);

    auto stale = fence_;
    stale.leader_revision = leader_mod - 1;  // never moved since SetUp
    EXPECT_EQ(EtcdViewStore::PublishRouteTable(ns_, third, second_raw,
                                               /*expect_absent=*/false, stale),
              ErrorCode::ETCD_TRANSACTION_FAIL);
    expect_unchanged(second_raw, updated->mod_revision,
                     "stale leader_revision");

    auto fresh = fence_;
    fresh.leader_revision = leader_mod;
    ASSERT_EQ(EtcdViewStore::PublishRouteTable(ns_, third, second_raw,
                                               /*expect_absent=*/false, fresh),
              ErrorCode::OK);
    const auto updated2 = ReadKey(RouteKey());
    ASSERT_TRUE(updated2.has_value());
    EXPECT_EQ(updated2->value, third_raw);
    EXPECT_GT(updated2->mod_revision, updated->mod_revision);
}

// ---------------------------------------------------------------------------
// RP5: a bootstrap batch writes the assignments without a table
// (characterization, D2-6), and the leader's catch-up publication is one-shot:
// it creates the table but never overwrites one that is already published.

TEST_F(RoutePublishEtcdTest,
       RP5_BootstrapBatchLeavesTheTableToTheCatchUpPublication) {
    std::vector<PartitionAssign> batch;
    for (const uint32_t id : {1u, 5u, 9u}) {
        batch.push_back(Assign(id, kLeaderId, 1));
    }
    ASSERT_EQ(EtcdViewStore::CreatePartitionAssignments(ns_, batch, fence_),
              ErrorCode::OK);

    std::vector<PartitionAssign> stored;
    ViewVersionId version = 0;
    ASSERT_EQ(EtcdViewStore::LoadAllPartitionAssigns(ns_, stored, version),
              ErrorCode::OK);
    EXPECT_EQ(stored.size(), 3u);
    RouteTable table;
    std::string raw;
    EXPECT_EQ(EtcdViewStore::LoadRouteTable(ns_, table, raw),
              ErrorCode::ETCD_KEY_NOT_EXIST)
        << "characterization: the bootstrap batch does not publish the table";
    EXPECT_FALSE(ReadKey(RouteKey()).has_value());

    // What CvmController::PublishRouteTableIfMissing does once the layout is
    // complete: build the table from etcd and create it.
    std::vector<cvm::MasterRegistration> members;
    ASSERT_EQ(EtcdViewStore::LoadAllMasters(ns_, members, version),
              ErrorCode::OK);
    cvm::PartitionLayout layout;
    ASSERT_EQ(EtcdViewStore::LoadClusterMeta(ns_, layout, version),
              ErrorCode::OK);
    auto next = cvm::BuildRouteTable(stored, members, layout);
    next.version = 1;
    ASSERT_EQ(EtcdViewStore::PublishRouteTable(ns_, next, /*expected_raw=*/"",
                                               /*expect_absent=*/true, fence_),
              ErrorCode::OK);

    ASSERT_EQ(EtcdViewStore::LoadRouteTable(ns_, table, raw), ErrorCode::OK);
    EXPECT_EQ(table.version, 1u);
    EXPECT_EQ(table.partition_count, cvm::kPartitionCount);
    ASSERT_EQ(table.entries.size(), 3u);
    for (const auto& assign : batch) {
        const auto* entry = FindEntry(table, assign.partition_id);
        ASSERT_NE(entry, nullptr) << "partition " << assign.partition_id;
        EXPECT_EQ(*entry,
                  Entry(assign.partition_id, kLeaderId, kLeaderAddress, 1));
    }

    // The catch-up is one-shot: a second one finds the table and gives up
    // instead of overwriting what the owners published since.
    const auto published = ReadKey(RouteKey());
    ASSERT_TRUE(published.has_value());
    next.version = 2;
    EXPECT_EQ(EtcdViewStore::PublishRouteTable(ns_, next, /*expected_raw=*/"",
                                               /*expect_absent=*/true, fence_),
              ErrorCode::ETCD_TRANSACTION_FAIL);
    const auto after = ReadKey(RouteKey());
    ASSERT_TRUE(after.has_value());
    EXPECT_EQ(after->mod_revision, published->mod_revision);
    EXPECT_EQ(after->value, published->value);
}

// ---------------------------------------------------------------------------
// RP6: a route table watch event carries the whole table. This is the API
// level evidence for "the push needs no read": the event value alone is
// enough to install the new routing.

TEST_F(RoutePublishEtcdTest, RP6_WatchEventsCarryTheWholeTable) {
    RouteTable first;
    first.version = 1;
    first.entries = {Entry(kPartitionId, kLeaderId, kLeaderAddress, 1)};
    ASSERT_EQ(EtcdViewStore::PublishRouteTable(ns_, first, /*expected_raw=*/"",
                                               /*expect_absent=*/true, fence_),
              ErrorCode::OK);
    const auto seeded = ReadKey(RouteKey());
    ASSERT_TRUE(seeded.has_value());

    RouteWatchCollector collector;
    // The watch is live server-side when this returns; starting after the
    // revision of the read only delivers what happens from here on.
    ASSERT_EQ(EtcdViewStore::WatchRouteTable(ns_, seeded->read_revision + 1,
                                             &collector, OnRouteWatchEvent),
              ErrorCode::OK);

    RouteTable second;
    second.version = 2;
    second.entries = {
        Entry(kPartitionId, kPeerId, kPeerAddress, 2),
        Entry(9, kLeaderId, kLeaderAddress, 1, kStable, kPeerAddress)};
    std::string second_raw;
    ASSERT_EQ(EtcdViewStore::SerializeRouteTable(second, second_raw),
              ErrorCode::OK);
    const size_t before_put = collector.Size();
    ASSERT_EQ(EtcdViewStore::PublishRouteTable(ns_, second, seeded->value,
                                               /*expect_absent=*/false, fence_),
              ErrorCode::OK);
    const auto updated = ReadKey(RouteKey());
    ASSERT_TRUE(updated.has_value());

    // The wait filters by event type: a prefix watch only delivers PUT and
    // DELETE (progress and compaction notifications belong to the exact-key
    // watch), but the assertions do not depend on that.
    const auto put =
        collector.WaitNext(before_put, /*type=*/0, kWatchTimeoutMs);
    ASSERT_TRUE(put.has_value()) << "no watch event for the published table";
    EXPECT_EQ(put->key, RouteKey());
    // The response holds this one event, so its revision is the mod_revision
    // of the new table: the cursor a consumer resumes from.
    EXPECT_EQ(put->revision, static_cast<int64_t>(updated->mod_revision));
    // The value is the complete new table, not a hint to go and read it.
    EXPECT_EQ(put->value, updated->value);
    RouteTable decoded;
    ASSERT_EQ(EtcdViewStore::DeserializeRouteTable(put->value, decoded),
              ErrorCode::OK);
    EXPECT_TRUE(cvm::SameRouteContent(second, decoded));

    // A deletion of the key reaches the watcher as well.
    const size_t before_delete = collector.Size();
    const auto key = RouteKey();
    const auto end = cvm::PrefixEnd(key);
    ASSERT_EQ(
        EtcdHelper::DeleteRange(key.data(), key.size(), end.data(), end.size()),
        ErrorCode::OK);
    const auto deleted =
        collector.WaitNext(before_delete, /*type=*/1, kWatchTimeoutMs);
    ASSERT_TRUE(deleted.has_value()) << "no watch event for the deleted table";
    EXPECT_EQ(deleted->key, RouteKey());
    EXPECT_FALSE(ReadKey(RouteKey()).has_value());

    // Cancel and wait: no callback can run after this point, so the collector
    // may go away (run this case under ASAN as well).
    ASSERT_EQ(EtcdViewStore::CancelWatchRouteTable(ns_), ErrorCode::OK);
    ASSERT_EQ(EtcdViewStore::WaitWatchRouteTableStopped(ns_, 5000),
              ErrorCode::OK);
}

}  // namespace
}  // namespace mooncake::test

// The binary defines --etcd_endpoints; gtest_main would never parse it and the
// flag would stay at its default, so the test provides its own entry point
// (same as route_refresh_test). gtest goes first and strips its own flags from
// argv, so --gtest_filter and --etcd_endpoints both work.
int main(int argc, char** argv) {
    google::InitGoogleLogging(argv[0]);
    ::testing::InitGoogleTest(&argc, argv);
    gflags::ParseCommandLineFlags(&argc, &argv, /*remove_flags=*/true);
    return RUN_ALL_TESTS();
}
