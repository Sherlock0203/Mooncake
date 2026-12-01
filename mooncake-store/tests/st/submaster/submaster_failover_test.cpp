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

// ST cases of the submaster mutual-ring backup high availability: warm
// takeover of a crashed primary by its standby, fencing epoch of the handed
// over partition, rejoin of the restarted owner, cold takeover when no standby
// is available, client behaviour across a takeover and failover of the CVM
// controller leader itself.
//
// Fault injection is a SIGKILL of a mooncake_master process, like the
// KillWorker of yuanrong.

#include <algorithm>
#include <chrono>
#include <map>
#include <sstream>
#include <string>
#include <utility>
#include <vector>

#include <glog/logging.h>

#if __has_include(<jsoncpp/json/json.h>)
#include <jsoncpp/json/json.h>
#else
#include <json/json.h>
#endif

#include "cvm/cvm_keys.h"
#include "cvm/cvm_types.h"
#include "cvm/etcd_view_store.h"
#include "etcd_helper.h"
#include "ha/oplog/oplog_batch_codec.h"
#include "ha/snapshot/batch_oplog/metadata.h"
#include "submaster/submaster_test_base.h"

namespace mooncake {
namespace st {
namespace {

class SubmasterFailoverTest : public SubmasterTestBase {
   protected:
    int GetTestCaseTimeoutSecs() const override { return 420; }
};

// Pairing gate off: no partition has a standby, so a primary crash is served
// by the cold takeover path.
class SubmasterColdFailoverTest : public SubmasterFailoverTest {
   protected:
    void ConfigureCluster(SubmasterClusterOptions &opts) override {
        const std::map<std::string, std::string> env{
            {"MC_STANDBY_MUTUAL_PAIRING", "0"}};
        opts.masterEnvs.assign(opts.numMasters, env);
        // Exercise the full cold-install grace within the test deadline.
        opts.masterFlags["put_start_discard_timeout_sec"] = "2";
        opts.masterFlags["put_start_release_timeout_sec"] = "5";
    }
};

class SubmasterLaggingStandbyTest : public SubmasterFailoverTest,
                                    public ::testing::WithParamInterface<bool> {
   protected:
    void ConfigureCluster(SubmasterClusterOptions& opts) override {
        opts.masterFlags["submaster_standby_max_lag_batches"] = "0";
    }
};

class SubmasterTwoStandbyFailoverTest : public SubmasterFailoverTest {
   protected:
    void ConfigureCluster(SubmasterClusterOptions& opts) override {
        opts.numMasters = 5;
        opts.standbyCopies = 2;
    }
};

constexpr int32_t kStable = static_cast<int32_t>(cvm::PartitionState::kStable);

// Index of the living member whose log records the CVM controller leadership,
// -1 while no living member is the leader.
int FindCvmLeader(SubmasterCluster &cluster) {
    for (uint32_t i = 0; i < cluster.MasterCount(); ++i) {
        if (cluster.IsMasterAlive(i) &&
            cluster.MasterLogContains(i, "CvmController became leader")) {
            return static_cast<int>(i);
        }
    }
    return -1;
}

std::string Describe(const std::optional<cvm::PartitionAssign>& assign) {
    if (!assign.has_value()) {
        return "<partition record missing>";
    }
    std::string standbys;
    for (const auto &standby : assign->standby_ids) {
        standbys += standby + ",";
    }
    return "primary=" + assign->primary_id + " standbys=" + standbys +
           " state=" + std::to_string(assign->state) +
           " epoch=" + std::to_string(assign->epoch);
}

}  // namespace

// A crashed primary is replaced by its standby, which serves the data it
// replicated: the partition is re-owned with epoch + 1, the oplog fence moves
// to the new owner, no cold reset happens and the client reads the old value
// without being recreated.
TEST_F(SubmasterFailoverTest, WarmTakeoverPreservesData) {
    ASSERT_TRUE(EnsureClient()) << clientError();
    const std::string key = NewKey();
    const std::string value = "warm";
    ASSERT_EQ(Put(key, value), ErrorCode::OK);
    const uint32_t partition_id = PartitionOf(key);

    const auto before = LoadPartition(partition_id);
    ASSERT_TRUE(before.has_value()) << Describe(before);
    ASSERT_EQ(before->state, kStable) << Describe(before);
    ASSERT_EQ(before->standby_ids.size(), 1u) << Describe(before);
    const std::string old_primary = before->primary_id;
    const std::string standby = before->standby_ids.front();
    const int victim = MasterIndexOf(old_primary);
    const int successor = MasterIndexOf(standby);
    ASSERT_GE(victim, 0) << old_primary;
    ASSERT_GE(successor, 0) << standby;
    ASSERT_NE(victim, successor);
    const uint64_t epoch = before->epoch;
    EXPECT_EQ(FenceValue(partition_id), old_primary + "|" + std::to_string(epoch));

    // The write is durable in the oplog and replicated by the standby before
    // the crash is injected, otherwise the takeover would be a cold one.
    ASSERT_TRUE(WaitStandbyCaughtUp(partition_id))
        << "standby " << standby << " of partition " << partition_id
        << " did not replicate the durable prefix";
    const auto durable = DurableBatchId(partition_id);
    ASSERT_TRUE(durable.has_value())
        << "partition " << partition_id << " has no durable prefix";

    cluster().KillMaster(victim);
    ASSERT_TRUE(WaitPrimaryIs(partition_id, standby))
        << "partition " << partition_id << " after killing " << old_primary << ": "
        << Describe(LoadPartition(partition_id));

    const auto after = LoadPartition(partition_id);
    ASSERT_TRUE(after.has_value()) << Describe(after);
    EXPECT_EQ(after->epoch, epoch + 1);
    EXPECT_EQ(after->cold_epoch, before->cold_epoch)
        << "warm takeover must not cold reset";
    EXPECT_EQ(FenceValue(partition_id), standby + "|" + std::to_string(epoch + 1));
    EXPECT_TRUE(ReadyValue(partition_id).empty())
        << "the stable transaction should consume readiness";
    const std::string ready =
        "event=partition_ready_report partition_id=" + std::to_string(partition_id) +
        " status=ready";
    EXPECT_TRUE(cluster().WaitForExpectedResult(
        [&] { return cluster().MasterLogContains(successor, ready); },
        kDefaultWaitMs))
        << cluster().MasterLog(successor);

    ASSERT_TRUE(WaitRouteOwnerIs(partition_id, standby))
        << "route table was not republished";
    const auto route = LoadRoute();
    ASSERT_TRUE(route.has_value());
    ASSERT_LT(partition_id, route->entries.size());
    EXPECT_EQ(route->entries[partition_id].epoch, epoch + 1);

    EXPECT_TRUE(WaitGetEquals(key, value))
        << "value lost across the warm takeover";
    // Preserve the original Store range when exercising the new writer.
    const auto write_store = AddWriteStore();
    ASSERT_TRUE(write_store.has_value()) << clientError();
    const auto next_key = NewKeyOnPartition(partition_id);
    ASSERT_FALSE(next_key.empty());
    ASSERT_EQ(PutOnSegment(next_key, "after-takeover", write_store->segment),
              ErrorCode::OK);
    EXPECT_TRUE(WaitGetEquals(next_key, "after-takeover"));
    EXPECT_TRUE(WaitGetEquals(key, value));
}

TEST_P(SubmasterLaggingStandbyTest, TakeoverWaitsForProgressOrDeadline) {
    ASSERT_TRUE(EnsureClient()) << clientError();
    const auto key = NewKey("lagging-standby");
    ASSERT_EQ(Put(key, "before-failover"), ErrorCode::OK);
    const auto partition_id = PartitionOf(key);
    ASSERT_TRUE(WaitStandbyCaughtUp(partition_id)) << DescribePartition(partition_id);
    const auto before = LoadPartition(partition_id);
    ASSERT_TRUE(before.has_value());
    ASSERT_EQ(before->standby_ids.size(), 1u);
    const auto& standby = before->standby_ids.front();
    const auto victim = MasterIndexOf(before->primary_id);
    ASSERT_GE(victim, 0);

    const auto progress =
        cvm::PartitionStandbyProgressKey(cluster().ns(), partition_id, standby);
    bool found = false;
    const auto applied = EtcdGet(progress, &found);
    ASSERT_TRUE(found);
    ASSERT_NE(applied, "0");
    using Compare = EtcdHelper::TxnCompareKind;
    ASSERT_EQ(EtcdHelper::TxnCompareAndPut(
                  {{progress, Compare::kValueEquals, applied}},
                  {{progress, "0", true}}),
              ErrorCode::OK);

    const auto killed_at = std::chrono::steady_clock::now();
    cluster().KillMaster(victim);
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] {
            const auto members = LoadMasters();
            return members.size() == 2 &&
                   std::none_of(
                       members.begin(), members.end(), [&](const auto& member) {
                           return member.master_id == before->primary_id;
                       });
        },
        15000))
        << DescribePartition(partition_id);
    const auto pending = LoadPartition(partition_id);
    ASSERT_TRUE(pending.has_value());
    ASSERT_EQ(pending->primary_id, before->primary_id);
    EXPECT_EQ(pending->epoch, before->epoch);
    EXPECT_EQ(EtcdGet(progress), "0");

    const bool catches_up = GetParam();
    if (catches_up) {
        ASSERT_EQ(EtcdHelper::TxnCompareAndPut(
                      {{progress, Compare::kValueEquals, "0"}},
                      {{progress, applied, true}}),
                  ErrorCode::OK);
        ASSERT_TRUE(WaitPrimaryIs(partition_id, standby)) << DescribePartition(partition_id);
    } else {
        ASSERT_TRUE(cluster().WaitForExpectedResult(
            [&] {
                const auto current = LoadPartition(partition_id);
                return current && current->primary_id != before->primary_id &&
                       current->state == kStable;
            },
            kDefaultWaitMs))
            << DescribePartition(partition_id);
        EXPECT_GE(std::chrono::steady_clock::now() - killed_at,
                  std::chrono::seconds(30));
    }
    const auto after = LoadPartition(partition_id);
    ASSERT_TRUE(after.has_value());
    EXPECT_EQ(after->epoch, before->epoch + 1);
    EXPECT_EQ(after->cold_epoch, before->cold_epoch);
    EXPECT_EQ(FenceValue(partition_id),
              after->primary_id + "|" + std::to_string(after->epoch));
    EXPECT_TRUE(WaitGetEquals(key, "before-failover"));

    const auto event =
        "event=partition_takeover partition_id=" + std::to_string(partition_id) +
        " path=" + (catches_up ? "warm_standby" : "replay_standby_timeout") +
        " ";
    EXPECT_TRUE(cluster().WaitForExpectedResult(
        [&] {
            for (uint32_t i = 0; i < cluster().MasterCount(); ++i) {
                if (cluster().MasterLogContains(i, event)) return true;
            }
            return false;
        },
        10000))
        << event << " " << DescribePartition(partition_id);
}

INSTANTIATE_TEST_SUITE_P(TakeoverPaths, SubmasterLaggingStandbyTest,
                         ::testing::Bool(),
                         [](const ::testing::TestParamInfo<bool>& info) {
                             return info.param ? "StandbyCatchesUp"
                                               : "DeadlineExpires";
                         });

TEST_F(SubmasterTwoStandbyFailoverTest, TwoConsecutiveOwnerCrashesKeepData) {
    ASSERT_TRUE(EnsureClient()) << clientError();
    const auto key = NewKey("two-takeovers");
    ASSERT_EQ(Put(key, "replicated"), ErrorCode::OK);
    const auto partition_id = PartitionOf(key);
    const auto initial = LoadPartition(partition_id);
    ASSERT_TRUE(initial.has_value());
    ASSERT_EQ(initial->standby_ids.size(), 2u);
    auto current = *initial;
    for (uint64_t step = 1; step <= 2; ++step) {
        ASSERT_TRUE(WaitStandbyCaughtUp(partition_id)) << DescribePartition(partition_id);
        ASSERT_FALSE(current.standby_ids.empty());
        const auto expected_owner = current.standby_ids.front();
        const int victim = MasterIndexOf(current.primary_id);
        ASSERT_GE(victim, 0);
        cluster().KillMaster(victim);
        ASSERT_TRUE(WaitPrimaryIs(partition_id, expected_owner))
            << DescribePartition(partition_id);
        const auto next = LoadPartition(partition_id);
        ASSERT_TRUE(next.has_value());
        EXPECT_EQ(next->epoch, initial->epoch + step);
        EXPECT_EQ(next->cold_epoch, initial->cold_epoch);
        EXPECT_EQ(FenceValue(partition_id),
                  expected_owner + "|" + std::to_string(next->epoch));
        EXPECT_TRUE(WaitGetEquals(key, "replicated"));
        current = *next;
    }
    const auto write_store = AddWriteStore();
    ASSERT_TRUE(write_store.has_value()) << clientError();
    const auto next_key = NewKeyOnPartition(partition_id);
    ASSERT_FALSE(next_key.empty());
    ASSERT_EQ(PutOnSegment(next_key, "after-two-failures", write_store->segment),
              ErrorCode::OK);
    EXPECT_TRUE(WaitGetEquals(next_key, "after-two-failures"));
    EXPECT_TRUE(WaitGetEquals(key, "replicated"));
}

TEST_F(SubmasterFailoverTest,
       PartitionStreamsAdvanceIndependentlyAcrossTakeover) {
    ASSERT_TRUE(EnsureClient()) << clientError();
    const auto key = NewKey("stream");
    const auto partition_id = PartitionOf(key);
    const auto original = LoadPartition(partition_id);
    ASSERT_TRUE(original.has_value());
    ASSERT_FALSE(original->standby_ids.empty());
    std::optional<cvm::PartitionAssign> other;
    for (const auto& assignment : LoadPartitions()) {
        if (assignment.partition_id != partition_id &&
            assignment.primary_id == original->primary_id) {
            other = assignment;
            break;
        }
    }
    ASSERT_TRUE(other.has_value());
    ASSERT_FALSE(other->standby_ids.empty());
    const auto other_key = NewKeyOnPartition(other->partition_id);
    ASSERT_FALSE(other_key.empty());
    ASSERT_EQ(Put(key, "first"), ErrorCode::OK);
    ASSERT_EQ(Put(other_key, "second"), ErrorCode::OK);
    ASSERT_TRUE(WaitStandbyCaughtUp(partition_id)) << DescribePartition(partition_id);
    ASSERT_TRUE(WaitStandbyCaughtUp(other->partition_id))
        << DescribePartition(other->partition_id);
    const auto first_prefix = DurableBatchId(partition_id);
    const auto other_prefix = DurableBatchId(other->partition_id);
    ASSERT_TRUE(first_prefix.has_value());
    ASSERT_TRUE(other_prefix.has_value());

    const int victim = MasterIndexOf(original->primary_id);
    ASSERT_GE(victim, 0);
    cluster().KillMaster(victim);
    ASSERT_TRUE(WaitPrimaryIs(partition_id, original->standby_ids.front()))
        << DescribePartition(partition_id);
    ASSERT_TRUE(WaitPrimaryIs(other->partition_id, other->standby_ids.front()))
        << DescribePartition(other->partition_id);
    EXPECT_EQ(DurableBatchId(partition_id), first_prefix);
    EXPECT_EQ(DurableBatchId(other->partition_id), other_prefix);
    const auto write_store = AddWriteStore();
    ASSERT_TRUE(write_store.has_value()) << clientError();
    const auto next_key = NewKeyOnPartition(partition_id);
    ASSERT_FALSE(next_key.empty());
    ASSERT_EQ(PutOnSegment(next_key, "after-failover", write_store->segment),
              ErrorCode::OK);
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] { return DurableBatchId(partition_id).value_or(0) > *first_prefix; },
        kDefaultWaitMs));
    EXPECT_EQ(DurableBatchId(other->partition_id), other_prefix);
    EXPECT_TRUE(WaitGetEquals(next_key, "after-failover"));
    EXPECT_TRUE(WaitGetEquals(key, "first"));
    EXPECT_TRUE(WaitGetEquals(other_key, "second"));
}

TEST_F(SubmasterFailoverTest, EmptyPartitionCanBePromotedWithoutAnOpLog) {
    constexpr uint32_t partition_id = 0;
    const auto before = LoadPartition(partition_id);
    ASSERT_TRUE(before.has_value());
    ASSERT_EQ(before->standby_ids.size(), 1u);
    const int victim = MasterIndexOf(before->primary_id);
    ASSERT_GE(victim, 0);
    bool found = false;
    const auto prefix = BuildDurablePrefixKey(
        cluster().ns(), PartitionOpLogSourceId(partition_id));
    (void)EtcdGet(prefix, &found);
    ASSERT_FALSE(found);

    cluster().KillMaster(victim);
    ASSERT_TRUE(WaitPrimaryIs(partition_id, before->standby_ids.front()))
        << DescribePartition(partition_id);
    const auto after = LoadPartition(partition_id);
    ASSERT_TRUE(after.has_value());
    EXPECT_EQ(after->epoch, before->epoch + 1);
    EXPECT_EQ(after->cold_epoch, before->cold_epoch);
    (void)EtcdGet(prefix, &found);
    EXPECT_FALSE(found);
}

// A restarted former owner has a new registration term and cannot reclaim
// its old partition before automatic rebalance selects a move.
TEST_F(SubmasterFailoverTest, RestartedPrimaryDoesNotPreemptCurrentOwner) {
    ASSERT_TRUE(EnsureClient()) << clientError();
    const std::string key = NewKey();
    const std::string value = "rejoin";
    ASSERT_EQ(Put(key, value), ErrorCode::OK);
    const uint32_t partition_id = PartitionOf(key);

    const auto before = LoadPartition(partition_id);
    ASSERT_TRUE(before.has_value()) << Describe(before);
    ASSERT_EQ(before->standby_ids.size(), 1u) << Describe(before);
    const std::string old_primary = before->primary_id;
    const std::string standby = before->standby_ids.front();
    const int victim = MasterIndexOf(old_primary);
    ASSERT_GE(victim, 0) << old_primary;
    ASSERT_TRUE(WaitStandbyCaughtUp(partition_id));

    cluster().KillMaster(victim);
    ASSERT_TRUE(WaitPrimaryIs(partition_id, standby)) << Describe(LoadPartition(partition_id));
    const auto adopted = LoadPartition(partition_id);
    ASSERT_TRUE(adopted.has_value()) << Describe(adopted);
    const uint64_t epoch = adopted->epoch;
    ASSERT_TRUE(WaitAllPartitionsStable(120)) << cluster().LastFailure();

    ASSERT_TRUE(cluster().RestartMaster(victim)) << cluster().LastFailure();
    ASSERT_TRUE(cluster().WaitMasterRegistered(victim, 120))
        << cluster().MasterLog(victim);

    const auto members = LoadMasters();
    ASSERT_EQ(members.size(), cluster().MasterCount());
    EXPECT_EQ(members.back().master_id, old_primary);
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] {
            const auto health = cluster().AdminHealthOf(victim);
            return health.parsed && health.haState != "starting" &&
                   health.role == "standby";
        },
        20000))
        << cluster().MasterLog(victim);

    const auto rejoined = LoadPartition(partition_id);
    ASSERT_TRUE(rejoined.has_value()) << Describe(rejoined);
    EXPECT_EQ(rejoined->primary_id, standby);
    EXPECT_EQ(rejoined->state, kStable) << Describe(rejoined);
    EXPECT_EQ(rejoined->epoch, epoch)
        << "rejoin must not move the partition back";
    EXPECT_EQ(FenceValue(partition_id), standby + "|" + std::to_string(epoch));
    const auto health = cluster().AdminHealthOf(victim);
    EXPECT_TRUE(health.parsed && health.haState != "starting")
        << cluster().MasterLog(victim);
    EXPECT_TRUE(WaitGetEquals(key, value));
}

// The durable cursor survives, but the recovering node cannot replay through
// the compaction floor without a snapshot or checkpoint.
TEST_F(SubmasterColdFailoverTest, MissingHistoryResetsThePartition) {
    ASSERT_TRUE(EnsureClient()) << clientError();
    const std::string key = NewKey();
    const std::string value = "cold";
    ASSERT_EQ(Put(key, value), ErrorCode::OK);
    const uint32_t partition_id = PartitionOf(key);

    const auto before = LoadPartition(partition_id);
    ASSERT_TRUE(before.has_value()) << Describe(before);
    ASSERT_TRUE(before->standby_ids.empty()) << Describe(before);
    const std::string old_primary = before->primary_id;
    const uint64_t epoch = before->epoch;
    const int victim = MasterIndexOf(old_primary);
    ASSERT_GE(victim, 0) << old_primary;
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] { return DurableBatchId(partition_id).value_or(0) > 0; }, kDefaultWaitMs))
        << DescribePartition(partition_id);
    const auto durable = DurableBatchId(partition_id);
    ASSERT_TRUE(durable.has_value())
        << "partition " << partition_id << " has no durable prefix";
    ASSERT_GT(*durable, 0u);
    const auto& ns = cluster().ns();
    const auto source = PartitionOpLogSourceId(partition_id);
    const auto durable_key = BuildDurablePrefixKey(ns, source);
    bool found = false;
    const auto raw = EtcdGet(durable_key, &found);
    ASSERT_TRUE(found);
    ASSERT_EQ(
        EtcdHelper::TxnCompareAndPut(
            {{durable_key, EtcdHelper::TxnCompareKind::kValueEquals, raw}},
            {{ha::BuildBatchOpLogSnapshotCompactionFloorKey(ns, source),
              std::to_string(*durable)}},
            {BuildBatchRecordKey(ns, *durable, source)}),
        ErrorCode::OK);

    cluster().KillMaster(victim);
    const bool taken_over = cluster().WaitForExpectedResult(
        [&] {
            const auto current = LoadPartition(partition_id);
            return current && current->primary_id != old_primary &&
                   current->state == kStable;
        },
        90000);
    ASSERT_TRUE(taken_over) << Describe(LoadPartition(partition_id));

    const auto after = LoadPartition(partition_id);
    ASSERT_TRUE(after.has_value()) << Describe(after);
    EXPECT_EQ(after->epoch, epoch + 2)
        << "owner reassignment and cold reset should each advance the epoch";
    EXPECT_EQ(after->cold_epoch, after->epoch);
    const std::string fence = FenceValue(partition_id);
    EXPECT_EQ(fence.rfind(after->primary_id + "|", 0), 0u)
        << "oplog_fence=" << fence;
    bool cold_logged = false;
    for (uint32_t i = 0; i < cluster().MasterCount() && !cold_logged; ++i) {
        cold_logged = cluster().MasterLogContains(
            i, "Cold cache after missing partition history");
    }
    EXPECT_TRUE(cold_logged) << "no member logged the cold takeover";

    // The objects of the partition did not survive: once the route names the
    // new owner the key is reported as absent and the partition accepts
    // writes again.
    ASSERT_TRUE(WaitRouteOwnerIs(partition_id, after->primary_id));
    const bool wiped = cluster().WaitForExpectedResult(
        [&] { return Exists(key) == ErrorCode::OBJECT_NOT_FOUND; },
        kDefaultWaitMs);
    EXPECT_TRUE(wiped)
        << "key of the cold-reset partition is still readable, isExist="
        << toString(Exists(key));

    const std::string fresh = NewKeyOnPartition(partition_id);
    ASSERT_FALSE(fresh.empty()) << "no key found for partition " << partition_id;
    ASSERT_EQ(Put(fresh, "fresh"), ErrorCode::OK);
    EXPECT_TRUE(WaitGetEquals(fresh, "fresh"));
}

TEST_F(SubmasterColdFailoverTest, NoStandbyReplaysIntactOpLog) {
    ASSERT_TRUE(EnsureClient()) << clientError();
    const auto key = NewKey("replay");
    ASSERT_EQ(Put(key, "durable"), ErrorCode::OK);
    const auto partition_id = PartitionOf(key);
    const auto before = LoadPartition(partition_id);
    ASSERT_TRUE(before.has_value());
    ASSERT_TRUE(before->standby_ids.empty());
    const int victim = MasterIndexOf(before->primary_id);
    ASSERT_GE(victim, 0);
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] { return DurableBatchId(partition_id).value_or(0) > 0; }, kDefaultWaitMs))
        << DescribePartition(partition_id);

    cluster().KillMaster(victim);
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] {
            const auto now = LoadPartition(partition_id);
            return now && now->primary_id != before->primary_id &&
                   now->state == kStable;
        },
        kDefaultWaitMs))
        << DescribePartition(partition_id);
    const auto after = LoadPartition(partition_id);
    ASSERT_TRUE(after.has_value());
    EXPECT_EQ(after->epoch, before->epoch + 1);
    EXPECT_EQ(after->cold_epoch, before->cold_epoch);
    EXPECT_TRUE(WaitGetEquals(key, "durable"));
}

TEST_F(SubmasterColdFailoverTest, CorruptDurableCursorKeepsPartitionFenced) {
    ASSERT_TRUE(EnsureClient()) << clientError();
    const auto key = NewKey("corrupt");
    ASSERT_EQ(Put(key, "durable"), ErrorCode::OK);
    const auto partition_id = PartitionOf(key);
    const auto before = LoadPartition(partition_id);
    ASSERT_TRUE(before.has_value());
    const int victim = MasterIndexOf(before->primary_id);
    ASSERT_GE(victim, 0);
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] { return DurableBatchId(partition_id).value_or(0) > 0; }, kDefaultWaitMs))
        << DescribePartition(partition_id);
    const auto durable_key =
        BuildDurablePrefixKey(cluster().ns(), PartitionOpLogSourceId(partition_id));
    bool found = false;
    const auto raw = EtcdGet(durable_key, &found);
    ASSERT_TRUE(found);
    constexpr char corrupted[] = "{";
    ASSERT_EQ(
        EtcdHelper::TxnCompareAndPut(
            {{durable_key, EtcdHelper::TxnCompareKind::kValueEquals, raw}},
            {{durable_key, corrupted}}),
        ErrorCode::OK);

    cluster().KillMaster(victim);
    const std::string blocked =
        "Partition cold start blocked, partition_id=" + std::to_string(partition_id) + ",";
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] {
            for (uint32_t i = 0; i < cluster().MasterCount(); ++i) {
                if (cluster().MasterLogContains(i, blocked)) {
                    return true;
                }
            }
            return false;
        },
        kDefaultWaitMs))
        << DescribePartition(partition_id);

    const auto after = LoadPartition(partition_id);
    ASSERT_TRUE(after.has_value());
    EXPECT_NE(after->primary_id, before->primary_id);
    EXPECT_EQ(after->state,
              static_cast<int32_t>(cvm::PartitionState::kMigrating));
    EXPECT_EQ(after->epoch, before->epoch + 1);
    EXPECT_EQ(after->cold_epoch, before->cold_epoch);
    EXPECT_TRUE(ReadyValue(partition_id).ends_with("|cold"));
    EXPECT_EQ(EtcdGet(durable_key, &found), corrupted);
    EXPECT_TRUE(found);
    const auto route = LoadRoute();
    ASSERT_TRUE(route.has_value());
    ASSERT_LT(partition_id, route->entries.size());
    EXPECT_EQ(route->entries[partition_id].epoch, after->epoch);
    EXPECT_EQ(route->entries[partition_id].state, after->state);

    const auto members = LoadMasters();
    ASSERT_FALSE(members.empty());
    const int leader = MasterIndexOf(members.front().master_id);
    ASSERT_GE(leader, 0);
    const auto response = cluster().CvmGet(leader, "/partitions");
    ASSERT_EQ(response.status, 200) << response.error << " " << response.body;
    std::istringstream body(response.body);
    Json::CharReaderBuilder reader;
    Json::Value layout;
    std::string parse_error;
    ASSERT_TRUE(Json::parseFromStream(reader, body, &layout, &parse_error))
        << parse_error;
    ASSERT_TRUE(layout["partitions"].isArray());
    ASSERT_LT(partition_id, layout["partitions"].size());
    const auto& entry = layout["partitions"][Json::ArrayIndex(partition_id)];
    EXPECT_EQ(entry["partition_id"].asUInt(), partition_id);
    EXPECT_EQ(entry["assignment_revision"].asInt64(), after->mod_revision);
    EXPECT_EQ(entry["cold_epoch"].asUInt64(), after->cold_epoch);
    EXPECT_EQ(entry["recovery_source"].asString(), before->primary_id);
    EXPECT_EQ(entry["migration_progress"].asString(), "recovering");
}

// The client is not recreated across a takeover: partitions of other owners
// keep being served while the takeover is in flight and the affected partition
// returns once the route table names the new owner.
TEST_F(SubmasterFailoverTest, ClientSurvivesPrimaryKill) {
    ASSERT_TRUE(EnsureClient()) << clientError();
    // Give each primary a distinct physical Store segment for its writes.
    // Independent classic allocators cannot share the same backing range.
    // The routed client stays the same and reads across all owners.
    std::vector<std::shared_ptr<RealClient>> stores;
    for (uint32_t i = 1; i < cluster().MasterCount(); ++i) {
        auto store = CreateClientWithStore();
        ASSERT_NE(store, nullptr) << clientError();
        stores.push_back(std::move(store));
    }
    std::vector<cvm::SegmentDescriptor> segments;
    ViewVersionId revision = 0;
    ST_ASSERT_OK(cvm::EtcdViewStore::LoadAllSegmentDescriptors(
        cluster().ns(), segments, revision));
    ASSERT_EQ(segments.size(), cluster().MasterCount());
    // One key per primary.
    std::map<int, std::pair<std::string, std::string>> keys;
    for (int attempt = 0;
         attempt < 5000 && keys.size() < cluster().MasterCount(); ++attempt) {
        const std::string key = NewKey();
        const uint32_t partition_id = PartitionOf(key);
        const int owner = PrimaryIndexOf(partition_id);
        ASSERT_GE(owner, 0);
        if (keys.count(owner) != 0) {
            continue;
        }
        const std::string value = "owner-" + std::to_string(owner);
        ASSERT_EQ(PutOnSegment(key, value, segments.at(owner).segment_name),
                  ErrorCode::OK);
        keys[owner] = {key, value};
        ASSERT_TRUE(WaitStandbyCaughtUp(partition_id));
    }
    ASSERT_EQ(keys.size(), cluster().MasterCount());

    const int victim = keys.begin()->first;
    const auto &affected = keys.begin()->second;
    const auto before = LoadPartition(PartitionOf(affected.first));
    ASSERT_TRUE(before.has_value()) << Describe(before);
    ASSERT_EQ(before->standby_ids.size(), 1u) << Describe(before);

    cluster().KillMaster(victim);
    for (const auto &[owner, entry] : keys) {
        if (owner == victim) {
            continue;
        }
        const auto got = Get(entry.first);
        ASSERT_TRUE(got.has_value())
            << entry.first << " of surviving owner " << owner;
        EXPECT_EQ(*got, entry.second);
    }

    ASSERT_TRUE(
        WaitPrimaryIs(PartitionOf(affected.first), before->standby_ids.front()))
        << Describe(LoadPartition(PartitionOf(affected.first)));
    EXPECT_TRUE(WaitGetEquals(affected.first, affected.second))
        << "the client did not follow the new owner";
    const auto next_key = NewKeyOnPartition(PartitionOf(affected.first));
    ASSERT_FALSE(next_key.empty());
    const int successor = MasterIndexOf(before->standby_ids.front());
    ASSERT_GE(successor, 0);
    ASSERT_EQ(PutOnSegment(next_key, "new-write",
                          segments.at(successor).segment_name),
              ErrorCode::OK);
    EXPECT_TRUE(WaitGetEquals(next_key, "new-write"));
    EXPECT_TRUE(WaitGetEquals(affected.first, affected.second));
}

// The CVM controller leader is itself a primary. Killing it moves the
// controller to another member, the layout converges again and the partitions
// of the surviving members keep their data.
TEST_F(SubmasterFailoverTest, CvmLeaderFailoverKeepsTheClusterServing) {
    ASSERT_TRUE(EnsureClient()) << clientError();
    const int leader = FindCvmLeader(cluster());
    ASSERT_GE(leader, 0)
        << "no living member logs the CVM controller leadership";

    // A key whose owner is not the leader.
    std::string key;
    for (int attempt = 0; attempt < 5000 && key.empty(); ++attempt) {
        const std::string candidate = NewKey();
        if (PrimaryIndexOf(PartitionOf(candidate)) != leader) {
            key = candidate;
        }
    }
    ASSERT_FALSE(key.empty());
    const std::string value = "survives-leader-failover";
    ASSERT_EQ(Put(key, value), ErrorCode::OK);
    ASSERT_TRUE(WaitStandbyCaughtUp(PartitionOf(key)));

    cluster().KillMaster(leader);
    const bool reelected = cluster().WaitForExpectedResult(
        [&] {
            const int current = FindCvmLeader(cluster());
            return current >= 0 && current != leader;
        },
        90000);
    EXPECT_TRUE(reelected)
        << "no surviving member took the CVM controller leadership";
    EXPECT_TRUE(WaitAllPartitionsStable(120)) << cluster().LastFailure();

    for (uint32_t i = 0; i < cluster().MasterCount(); ++i) {
        if (static_cast<int>(i) == leader) {
            continue;
        }
        const auto health = cluster().AdminHealthOf(i);
        EXPECT_TRUE(health.parsed && health.haState != "starting")
            << "master " << i << ": " << health.status << "/" << health.role
            << "/" << health.haState;
    }
    EXPECT_TRUE(WaitGetEquals(key, value));
}

}  // namespace st
}  // namespace mooncake
