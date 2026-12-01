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
#include "cluster/test_failpoint.h"
#include "cvm/cvm_types.h"
#include "cvm/etcd_view_store.h"
#include "etcd_helper.h"
#include "ha/oplog/oplog_batch_codec.h"
#include "ha/snapshot/batch_oplog/metadata.h"
#include "master_client.h"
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

enum class LaggingStandbyOutcome {
    kCatchesUp,
    kStalls,
    kProgressExtendsWait,
    kHistoryLost,
};

class SubmasterLaggingStandbyTest
    : public SubmasterFailoverTest,
      public ::testing::WithParamInterface<LaggingStandbyOutcome> {
   protected:
    void ConfigureCluster(SubmasterClusterOptions& opts) override {
        opts.masterFlags["submaster_standby_max_lag_batches"] = "0";
        if (GetParam() == LaggingStandbyOutcome::kProgressExtendsWait) {
            opts.masterEnvs.resize(opts.numMasters);
            for (auto& env : opts.masterEnvs) {
                env["MOONCAKE_SUBMASTER_REPLAY_WORKER_STALL_SECONDS"] = "10";
            }
        }
    }
};

class SubmasterStandbyLagBoundaryTest
    : public SubmasterFailoverTest,
      public ::testing::WithParamInterface<uint64_t> {};

class SubmasterOpLogFailpointTest : public SubmasterFailoverTest {
   protected:
    void ConfigureCluster(SubmasterClusterOptions& opts) override {
        opts.masterEnvs.resize(opts.numMasters);
        for (uint32_t i = 0; i < opts.numMasters; ++i) {
            opts.masterEnvs[i]["MOONCAKE_TEST_FAILPOINT_DIR"] =
                FailpointDirectory(i);
            opts.masterEnvs[i]["MOONCAKE_TEST_FAILPOINT_TIMEOUT_SEC"] = "120";
        }
    }

    std::string FailpointDirectory(uint32_t member) const {
        return GetTestCaseDataDir() + "/failpoints/" + std::to_string(member);
    }
};

class SubmasterDurableBoundaryTest
    : public SubmasterOpLogFailpointTest,
      public ::testing::WithParamInterface<bool> {};

class SubmasterReplayWorkerFailureTest
    : public SubmasterOpLogFailpointTest,
      public ::testing::WithParamInterface<bool> {
   protected:
    void ConfigureCluster(SubmasterClusterOptions& opts) override {
        SubmasterOpLogFailpointTest::ConfigureCluster(opts);
        opts.masterFlags["submaster_standby_max_lag_batches"] = "0";
        for (auto& env : opts.masterEnvs) {
            env["MOONCAKE_SUBMASTER_REPLAY_WORKER_STALL_SECONDS"] = "10";
        }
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

TEST_P(SubmasterLaggingStandbyTest, TakeoverUsesStandbyReplayState) {
    ASSERT_TRUE(EnsureClient()) << clientError();
    const auto key = NewKey("lagging-standby");
    ASSERT_EQ(Put(key, "before-failover"), ErrorCode::OK);
    const auto partition_id = PartitionOf(key);
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] { return DurableBatchId(partition_id).value_or(0) > 0; },
        kDefaultWaitMs));
    ASSERT_TRUE(WaitStandbyCaughtUp(partition_id))
        << DescribePartition(partition_id);
    const auto outcome = GetParam();
    if (outcome == LaggingStandbyOutcome::kProgressExtendsWait) {
        const auto first_batch = DurableBatchId(partition_id);
        ASSERT_TRUE(first_batch);
        const auto second_key = NewKeyOnPartition(partition_id);
        ASSERT_FALSE(second_key.empty());
        ASSERT_EQ(Put(second_key, "second-batch"), ErrorCode::OK);
        ASSERT_TRUE(cluster().WaitForExpectedResult(
            [&] {
                return DurableBatchId(partition_id).value_or(0) > *first_batch;
            },
            kDefaultWaitMs));
        ASSERT_TRUE(WaitStandbyCaughtUp(partition_id))
            << DescribePartition(partition_id);
    }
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

    const bool catches_up =
        outcome == LaggingStandbyOutcome::kCatchesUp ||
        outcome == LaggingStandbyOutcome::kProgressExtendsWait;
    std::string previous_progress = "0";
    const auto owner_changed = [&] {
        const auto current = LoadPartition(partition_id);
        return current && current->primary_id != before->primary_id;
    };
    if (outcome == LaggingStandbyOutcome::kProgressExtendsWait) {
        ASSERT_GE(std::stoull(applied), 2u);
        const auto heartbeat = cvm::PartitionReplayWorkerKey(cluster().ns(), standby);
        std::string registration;
        EtcdRevisionId heartbeat_before = 0;
        EtcdRevisionId read_revision = 0;
        ST_ASSERT_OK(EtcdHelper::GetRevisioned(heartbeat, false, registration,
                                               heartbeat_before, read_revision));
        // This advance still leaves the standby behind durable. The leader
        // must keep waiting past the original fixed takeover deadline.
        ASSERT_FALSE(cluster().WaitForExpectedResult(owner_changed, 10000));
        previous_progress = std::to_string(std::stoull(applied) - 1);
        ASSERT_EQ(EtcdHelper::TxnCompareAndPut(
                      {{progress, Compare::kValueEquals, "0"}},
                      {{progress, previous_progress, true}}),
                  ErrorCode::OK);
        ASSERT_FALSE(cluster().WaitForExpectedResult(owner_changed, 23000))
            << DescribePartition(partition_id);
        EtcdRevisionId heartbeat_after = 0;
        ST_ASSERT_OK(EtcdHelper::GetRevisioned(heartbeat, false, registration,
                                               heartbeat_after, read_revision));
        EXPECT_GT(heartbeat_after, heartbeat_before);
    }
    if (outcome == LaggingStandbyOutcome::kStalls) {
        const auto stalled =
            cvm::PartitionStandbyStalledKey(cluster().ns(), partition_id, standby);
        // A stale stall report cannot trigger takeover of this epoch.
        ASSERT_EQ(EtcdHelper::TxnCompareAndPut(
                      {{stalled, Compare::kKeyNotExists}},
                      {{stalled, std::to_string(before->epoch - 1)}}),
                  ErrorCode::OK);
        ASSERT_FALSE(cluster().WaitForExpectedResult(owner_changed, 3000));
        ASSERT_EQ(EtcdHelper::TxnCompareAndPut(
                      {{stalled, Compare::kValueEquals,
                        std::to_string(before->epoch - 1)}},
                      {{stalled, std::to_string(before->epoch)}}),
                  ErrorCode::OK);
    }
    if (outcome == LaggingStandbyOutcome::kHistoryLost) {
        const auto gap =
            cvm::PartitionSnapshotGapKey(cluster().ns(), partition_id, standby);
        // Inject a confirmed gap report while the durable history itself is
        // still available to whichever live member is chosen for replay.
        ASSERT_EQ(EtcdHelper::TxnCompareAndPut(
                      {{gap, Compare::kKeyNotExists}},
                      {{gap, std::to_string(before->epoch)}}),
                  ErrorCode::OK);
    }
    if (catches_up) {
        ASSERT_EQ(EtcdHelper::TxnCompareAndPut(
                      {{progress, Compare::kValueEquals, previous_progress}},
                      {{progress, applied, true}}),
                  ErrorCode::OK);
        ASSERT_TRUE(WaitPrimaryIs(partition_id, standby))
            << DescribePartition(partition_id);
    } else {
        ASSERT_TRUE(cluster().WaitForExpectedResult(
            [&] {
                const auto current = LoadPartition(partition_id);
                return current && current->primary_id != before->primary_id &&
                       current->state == kStable;
            },
            kDefaultWaitMs))
            << DescribePartition(partition_id);
    }
    const auto after = LoadPartition(partition_id);
    ASSERT_TRUE(after.has_value());
    EXPECT_EQ(after->epoch, before->epoch + 1);
    EXPECT_EQ(after->cold_epoch, before->cold_epoch);
    if (!catches_up) {
        EXPECT_NE(after->primary_id, standby);
    }
    EXPECT_EQ(FenceValue(partition_id),
              after->primary_id + "|" + std::to_string(after->epoch));
    EXPECT_TRUE(WaitGetEquals(key, "before-failover"));

    const char* path = "replay_standby_stalled";
    if (catches_up) {
        path = "warm_standby";
    } else if (outcome == LaggingStandbyOutcome::kHistoryLost) {
        path = "replay_standby_history_lost";
    }
    const auto event =
        "event=partition_takeover partition_id=" + std::to_string(partition_id) +
        " path=" + path + " ";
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

INSTANTIATE_TEST_SUITE_P(
    TakeoverPaths, SubmasterLaggingStandbyTest,
    ::testing::Values(LaggingStandbyOutcome::kCatchesUp,
                      LaggingStandbyOutcome::kStalls,
                      LaggingStandbyOutcome::kProgressExtendsWait,
                      LaggingStandbyOutcome::kHistoryLost),
    [](const ::testing::TestParamInfo<LaggingStandbyOutcome>& info) {
        switch (info.param) {
            case LaggingStandbyOutcome::kCatchesUp:
                return "StandbyCatchesUp";
            case LaggingStandbyOutcome::kStalls:
                return "StandbyReportsStall";
            case LaggingStandbyOutcome::kProgressExtendsWait:
                return "ProgressExtendsWait";
            case LaggingStandbyOutcome::kHistoryLost:
                return "StandbyHistoryLost";
        }
        return "Unknown";
    });

TEST_P(SubmasterStandbyLagBoundaryTest, DefaultWarmTakeoverThreshold) {
    ASSERT_TRUE(EnsureClient()) << clientError();
    const auto key = NewKey("standby-lag-boundary");
    const auto partition_id = PartitionOf(key);
    const auto before = LoadPartition(partition_id);
    ASSERT_TRUE(before);
    ASSERT_EQ(before->standby_ids.size(), 1u);
    const auto& standby = before->standby_ids.front();
    const int victim = MasterIndexOf(before->primary_id);
    ASSERT_GE(victim, 0);
    ASSERT_EQ(Put(key, "durable-before-takeover"), ErrorCode::OK);
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] { return DurableBatchId(partition_id).value_or(0) > 0; },
        kDefaultWaitMs));

    const uint64_t lag = GetParam();
    for (uint64_t i = 0; i < lag; ++i) {
        const auto previous = DurableBatchId(partition_id);
        ASSERT_TRUE(previous);
        const auto next_key = NewKeyOnPartition(partition_id);
        ASSERT_FALSE(next_key.empty());
        ASSERT_EQ(Put(next_key, "advance"), ErrorCode::OK);
        ASSERT_TRUE(cluster().WaitForExpectedResult(
            [&] { return DurableBatchId(partition_id).value_or(0) > *previous; },
            kDefaultWaitMs));
    }
    ASSERT_TRUE(WaitStandbyCaughtUp(partition_id));
    const auto durable = DurableBatchId(partition_id);
    ASSERT_TRUE(durable);
    const auto progress =
        cvm::PartitionStandbyProgressKey(cluster().ns(), partition_id, standby);
    const auto initial_progress = EtcdGet(progress);
    ASSERT_EQ(initial_progress, std::to_string(*durable));
    const auto lagging = std::to_string(*durable - lag);
    using Compare = EtcdHelper::TxnCompareKind;
    ST_ASSERT_OK(EtcdHelper::TxnCompareAndPut(
        {{progress, Compare::kValueEquals, initial_progress}},
        {{progress, lagging, true}}));
    cluster().KillMaster(victim);
    if (lag == 9) {
        ASSERT_TRUE(cluster().WaitForExpectedResult(
            [&] {
                const auto members = LoadMasters();
                return members.size() == 2 &&
                       !cvm::IsMemberAlive(members, before->primary_id);
            },
            15000));
        ASSERT_FALSE(cluster().WaitForExpectedResult(
            [&] {
                const auto current = LoadPartition(partition_id);
                return current && current->primary_id != before->primary_id;
            },
            3000));
        ST_ASSERT_OK(EtcdHelper::TxnCompareAndPut(
            {{progress, Compare::kValueEquals, lagging}},
            {{progress, std::to_string(*durable - 8), true}}));
    }
    ASSERT_TRUE(WaitPrimaryIs(partition_id, standby))
        << DescribePartition(partition_id);
    const auto after = LoadPartition(partition_id);
    ASSERT_TRUE(after);
    EXPECT_EQ(after->epoch, before->epoch + 1);
    EXPECT_EQ(after->cold_epoch, before->cold_epoch);
    EXPECT_TRUE(WaitGetEquals(key, "durable-before-takeover"));
    const auto event = "event=partition_takeover partition_id=" +
                       std::to_string(partition_id) + " path=warm_standby ";
    EXPECT_TRUE(cluster().WaitForExpectedResult(
        [&] {
            for (uint32_t i = 0; i < cluster().MasterCount(); ++i) {
                if (cluster().MasterLogContains(i, event)) return true;
            }
            return false;
        },
        10000)) << event;
}

INSTANTIATE_TEST_SUITE_P(DefaultLagBatches, SubmasterStandbyLagBoundaryTest,
                         ::testing::Values(uint64_t{7}, uint64_t{8}, uint64_t{9}));

TEST_P(SubmasterReplayWorkerFailureTest,
       TakeoverRecoversFromReplayWorkerStallWithRegistrationAlive) {
#ifndef MOONCAKE_ENABLE_TEST_FAILPOINTS
    GTEST_SKIP() << "requires MOONCAKE_ENABLE_TEST_FAILPOINTS";
#else
    ASSERT_TRUE(EnsureClient()) << clientError();
    constexpr uint32_t partition_id = 1;
    const auto key = NewKeyOnPartition(partition_id);
    ASSERT_FALSE(key.empty());
    ASSERT_EQ(Put(key, "before-stall"), ErrorCode::OK);
    ASSERT_TRUE(WaitStandbyCaughtUp(partition_id));
    const auto before = LoadPartition(partition_id);
    ASSERT_TRUE(before);
    ASSERT_EQ(before->standby_ids.size(), 1u);
    const auto standby = before->standby_ids.front();
    const auto standby_index = MasterIndexOf(standby);
    const auto victim = MasterIndexOf(before->primary_id);
    ASSERT_GE(victim, 0);
    ASSERT_GE(standby_index, 0);

    const auto members = LoadMasters();
    const auto standby_member = std::find_if(members.begin(), members.end(),
        [&](const auto& member) { return member.master_id == standby; });
    const auto alternate = std::find_if(members.begin(), members.end(),
        [&](const auto& member) {
            return member.master_id != standby && member.master_id != before->primary_id;
        });
    ASSERT_NE(standby_member, members.end());
    ASSERT_NE(alternate, members.end());
    for (const auto& member : members) {
        const auto heartbeat =
            cvm::PartitionReplayWorkerKey(cluster().ns(), member.master_id);
        ASSERT_TRUE(cluster().WaitForExpectedResult([&] {
            return EtcdGet(heartbeat) == std::to_string(member.create_revision);
        }, kDefaultWaitMs));
    }
    const auto progress_key =
        cvm::PartitionStandbyProgressKey(cluster().ns(), partition_id, standby);
    const auto durable = DurableBatchId(partition_id);
    ASSERT_TRUE(durable);
    ASSERT_EQ(EtcdGet(progress_key), std::to_string(*durable));

    TestFailpoint pause(FailpointDirectory(standby_index),
                       "partition_before_replay_" + std::to_string(partition_id));
    ASSERT_TRUE(pause.Arm());
    ASSERT_TRUE(cluster().WaitForExpectedResult([&] { return pause.Hit(); },
                                                kDefaultWaitMs));
    const bool warm_assignment = GetParam();
    const auto new_key = NewKeyOnPartition(partition_id);
    ASSERT_FALSE(new_key.empty());
    if (!warm_assignment) {
        ASSERT_EQ(Put(new_key, "while-worker-paused"), ErrorCode::OK);
        ASSERT_TRUE(cluster().WaitForExpectedResult([&] {
            return DurableBatchId(partition_id).value_or(0) > *durable;
        }, kDefaultWaitMs));
        EXPECT_EQ(EtcdGet(progress_key), std::to_string(*durable));
    }
    cluster().KillMaster(victim);

    if (warm_assignment) {
        ASSERT_TRUE(cluster().WaitForExpectedResult([&] {
            const auto assignment = LoadPartition(partition_id);
            return assignment && assignment->primary_id == standby &&
                   assignment->state ==
                       static_cast<int32_t>(cvm::PartitionState::kMigrating);
        }, kDefaultWaitMs)) << DescribePartition(partition_id);
    }
    ASSERT_TRUE(WaitPrimaryIs(partition_id, alternate->master_id))
        << DescribePartition(partition_id);
    const auto after = LoadPartition(partition_id);
    ASSERT_TRUE(after);
    EXPECT_EQ(after->epoch, before->epoch + (warm_assignment ? 2 : 1));
    EXPECT_EQ(after->cold_epoch, before->cold_epoch);
    EXPECT_TRUE(pause.Hit());
    EXPECT_TRUE(cluster().IsMasterAlive(standby_index));
    const auto survivors = LoadMasters();
    const auto same_registration = std::find_if(
        survivors.begin(), survivors.end(), [&](const auto& member) {
            return member.master_id == standby &&
                   member.create_revision == standby_member->create_revision;
        });
    EXPECT_NE(same_registration, survivors.end());

    const auto event = warm_assignment
        ? "event=partition_recovery_worker_stalled partition_id=" +
            std::to_string(partition_id) + " "
        : "event=partition_takeover partition_id=" +
            std::to_string(partition_id) + " path=replay_standby_stalled ";
    ASSERT_TRUE(cluster().WaitForExpectedResult([&] {
        for (const auto& member : survivors) {
            if (cluster().MasterLogContains(MasterIndexOf(member.master_id), event)) {
                return true;
            }
        }
        return false;
    }, kDefaultWaitMs));
    ASSERT_TRUE(pause.Release());
    EXPECT_TRUE(WaitGetEquals(key, "before-stall"));
    if (!warm_assignment) {
        EXPECT_TRUE(WaitGetEquals(new_key, "while-worker-paused"));
    }
#endif
}

INSTANTIATE_TEST_SUITE_P(
    WorkerStalled, SubmasterReplayWorkerFailureTest, ::testing::Bool(),
    [](const ::testing::TestParamInfo<bool>& info) {
        return info.param ? "DuringWarmAdoption" : "BeforeTakeover";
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

// TC-F10. An unprepared recovery owner cannot read the full stream, but an
// alternate has already applied its durable prefix and can preserve data.
TEST_F(SubmasterTwoStandbyFailoverTest, HistoryGapPromotesACaughtUpAlternate) {
    ASSERT_TRUE(EnsureClient()) << clientError();
    const auto key = NewKey("alternate-after-gap");
    const auto partition = PartitionOf(key);
    const std::string value = "retained-in-warm-replica";
    ASSERT_EQ(Put(key, value), ErrorCode::OK);
    auto before = LoadPartition(partition);
    ASSERT_TRUE(before);
    ASSERT_EQ(before->standby_ids.size(), 2u);
    ASSERT_TRUE(cluster().WaitForExpectedResult([&] {
        const auto durable = DurableBatchId(partition);
        return durable && *durable != 0 && std::all_of(
            before->standby_ids.begin(), before->standby_ids.end(), [&](const auto& id) {
                return StandbyProgress(partition, id).value_or(0) == *durable;
            });
    }, kDefaultWaitMs));

    const auto members = LoadMasters();
    ASSERT_EQ(members.size(), 5u);
    const auto unprepared = std::find_if(members.begin(), members.end(), [&](const auto& member) {
        return member.master_id != before->primary_id &&
               std::find(before->standby_ids.begin(), before->standby_ids.end(),
                         member.master_id) == before->standby_ids.end();
    });
    ASSERT_NE(unprepared, members.end());
    const auto original = *before;
    const auto& ns = cluster().ns();
    const auto durable = DurableBatchId(partition);
    ASSERT_TRUE(durable);
    const auto first_batch = BuildBatchRecordKey(ns, 1, PartitionOpLogSourceId(partition));
    const auto first_raw = EtcdGet(first_batch);
    ASSERT_FALSE(first_raw.empty());
    ST_ASSERT_OK(EtcdHelper::TxnCompareAndPut(
        {{first_batch, EtcdHelper::TxnCompareKind::kValueEquals, first_raw}}, {},
        {first_batch}));

    // Withhold the progress proofs while leaving both loaded replicas alive.
    const auto lagging = cvm::PartitionStandbyProgressKey(
        ns, partition, original.standby_ids.front());
    const auto unknown = cvm::PartitionStandbyProgressKey(
        ns, partition, original.standby_ids.back());
    const auto caught_up = std::to_string(*durable);
    using Compare = EtcdHelper::TxnCompareKind;
    ST_ASSERT_OK(EtcdHelper::TxnCompareAndPut(
        {{lagging, Compare::kValueEquals, caught_up},
         {unknown, Compare::kValueEquals, caught_up}},
        {{lagging, "0", true}}, {unknown}));

    before = LoadPartition(partition);
    ASSERT_TRUE(before);
    ASSERT_EQ(before->epoch, original.epoch);
    ASSERT_EQ(before->primary_id, original.primary_id);
    ASSERT_EQ(before->standby_ids, original.standby_ids);
    const cvm::CvmWriteFence fence{members.front().master_id, members.front().create_revision};
    cvm::PartitionAssign recovering;
    ST_ASSERT_OK(cvm::EtcdViewStore::CASSwitchPartitionOwner(
        ns, *before, unprepared->master_id, cvm::PartitionState::kMigrating,
        {}, recovering, &before->standby_ids, fence, before->primary_id, true));
    ASSERT_EQ(recovering.epoch, before->epoch + 1);

    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] { return ReadyValue(partition).ends_with("|cold"); }, kDefaultWaitMs))
        << DescribePartition(partition);
    EXPECT_EQ(EtcdGet(lagging), "0");
    EXPECT_TRUE(EtcdGet(unknown).empty());
    ASSERT_FALSE(cluster().WaitForExpectedResult([&] {
        const auto current = LoadPartition(partition);
        return !current || current->primary_id != unprepared->master_id ||
               current->epoch != recovering.epoch ||
               current->state != static_cast<int32_t>(cvm::PartitionState::kMigrating);
    }, 2500)) << DescribePartition(partition);
    EXPECT_TRUE(EtcdGet(BuildPartitionColdStartKey(ns, partition)).empty());
    ST_ASSERT_OK(EtcdHelper::TxnCompareAndPut(
        {{lagging, Compare::kValueEquals, "0"}}, {{lagging, caught_up, true}}));

    ASSERT_TRUE(cluster().WaitForExpectedResult([&] {
        const auto current = LoadPartition(partition);
        return current && current->state == kStable &&
               std::find(original.standby_ids.begin(), original.standby_ids.end(),
                         current->primary_id) != original.standby_ids.end();
    }, kDefaultWaitMs)) << DescribePartition(partition);
    const auto after = LoadPartition(partition);
    ASSERT_TRUE(after);
    EXPECT_EQ(after->epoch, before->epoch + 2);
    EXPECT_EQ(after->cold_epoch, before->cold_epoch);
    EXPECT_EQ(DurableBatchId(partition), durable);
    EXPECT_TRUE(EtcdGet(BuildPartitionColdStartKey(ns, partition)).empty());
    const int leader = MasterIndexOf(members.front().master_id);
    ASSERT_GE(leader, 0);
    EXPECT_TRUE(cluster().MasterLogContains(leader,
        "event=partition_recovery_alternate partition_id=" + std::to_string(partition) +
        " from=" + unprepared->master_id + " to=" + after->primary_id));
    EXPECT_TRUE(WaitGetEquals(key, value));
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

    // TC-F22. Segment mount records use the old owner's audit stream.
    // Remove one audit batch while preserving the authoritative segment
    // descriptor and both durable partition streams.
    const auto source = "global/" + original->primary_id;
    std::string mount_batch_key;
    std::string mount_batch;
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] {
            DurablePrefix audit;
            if (!DecodeDurablePrefix(
                    EtcdGet(BuildDurablePrefixKey(cluster().ns(), source)),
                    &audit)) {
                return false;
            }
            for (uint64_t i = 1; i <= audit.batch_id; ++i) {
                const auto candidate = BuildBatchRecordKey(cluster().ns(), i, source);
                const auto raw = EtcdGet(candidate);
                OpLogBatchRecord batch;
                if (DecodeOpLogBatchRecord(raw, &batch) &&
                    std::any_of(batch.entries.begin(), batch.entries.end(),
                        [](const auto& event) {
                            return event.op_type == OpType::SEGMENT_MOUNT;
                        })) {
                    mount_batch_key = candidate;
                    mount_batch = raw;
                    return true;
                }
            }
            return false;
        }, kDefaultWaitMs));
    std::vector<cvm::SegmentDescriptor> segments;
    ViewVersionId segment_revision = 0;
    ST_ASSERT_OK(cvm::EtcdViewStore::LoadAllSegmentDescriptors(
        cluster().ns(), segments, segment_revision));
    ASSERT_FALSE(segments.empty());
    ST_ASSERT_OK(EtcdHelper::TxnCompareAndPut(
        {{mount_batch_key, EtcdHelper::TxnCompareKind::kValueEquals, mount_batch}},
        {}, {mount_batch_key}));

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

// TC-F09 and TC-F19. Keep the writer online while
// one stream is damaged, and preserve the authoritative cursor for recovery.
TEST_F(SubmasterFailoverTest, InvalidPrefixQuarantinesOnlyItsPartition) {
    ASSERT_TRUE(EnsureClient()) << clientError();
    const auto key = NewKey("quarantined-stream");
    const auto partition = PartitionOf(key);
    const auto before = LoadPartition(partition);
    ASSERT_TRUE(before);
    ASSERT_FALSE(before->standby_ids.empty());
    const auto assignments = LoadPartitions();
    const auto peer = std::find_if(assignments.begin(), assignments.end(),
        [&](const auto& entry) {
            return entry.partition_id != partition &&
                   entry.primary_id == before->primary_id;
        });
    ASSERT_NE(peer, assignments.end());
    const auto unaffected = NewKeyOnPartition(peer->partition_id);
    const auto invalid_write = NewKeyOnPartition(partition);
    ASSERT_FALSE(unaffected.empty());
    ASSERT_FALSE(invalid_write.empty());
    ASSERT_EQ(Put(key, "protected"), ErrorCode::OK);
    ASSERT_EQ(Put(unaffected, "independent"), ErrorCode::OK);
    std::vector<cvm::SegmentDescriptor> sources;
    ViewVersionId revision = 0;
    ST_ASSERT_OK(cvm::EtcdViewStore::LoadAllSegmentDescriptors(
        cluster().ns(), sources, revision));
    ASSERT_EQ(sources.size(), 1u);
    const auto destination = AddWriteStore();
    ASSERT_TRUE(destination) << clientError();
    MasterClient metadata(generate_uuid());
    ST_ASSERT_OK(metadata.Connect(before->primary_id));
    Segment registration;
    registration.id = generate_uuid();
    registration.name = "copy-test-client-registration";
    registration.base = uintptr_t{1} << 32;
    registration.size = 16 * 1024 * 1024;
    registration.te_endpoint = before->primary_id;
    registration.protocol = "tcp";
    ASSERT_TRUE(metadata.MountSegment(registration));
    ASSERT_TRUE(metadata.UnmountSegment(registration.id));
    const auto copy = metadata.CopyStart(key, sources.front().segment_name,
                                          {destination->segment});
    ASSERT_TRUE(copy) << toString(copy.error());
    const auto source_only = metadata.GetReplicaList(key);
    ASSERT_TRUE(source_only);
    ASSERT_TRUE(WaitStandbyCaughtUp(partition));
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] { return DurableBatchId(peer->partition_id).value_or(0) > 0; },
        kDefaultWaitMs));
    const auto healthy_batch = DurableBatchId(peer->partition_id);
    const auto durable = BuildDurablePrefixKey(cluster().ns(),
                                                PartitionOpLogSourceId(partition));
    const auto raw = EtcdGet(durable);
    DurablePrefix baseline;
    ASSERT_TRUE(DecodeDurablePrefix(raw, &baseline));
    using Compare = EtcdHelper::TxnCompareKind;
    constexpr char corrupted[] = "invalid durable prefix";
    ST_ASSERT_OK(EtcdHelper::TxnCompareAndPut(
        {{durable, Compare::kValueEquals, raw}}, {{durable, corrupted}}));
    // The initial write can become locally visible before its failed flush
    // detects the corruption. A later mutation must observe the quarantine.
    (void)Put(invalid_write, "cannot-be-durable");
    const int owner = MasterIndexOf(before->primary_id);
    ASSERT_GE(owner, 0);
    const auto quarantined = " partition_id=" + std::to_string(partition) +
        " epoch=" + std::to_string(before->epoch) + " reason=invalid_durable_prefix";
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] { return cluster().MasterLogContains(owner, quarantined); },
        kDefaultWaitMs));
    const auto still_owned = LoadPartition(partition);
    ASSERT_TRUE(still_owned);
    EXPECT_EQ(still_owned->epoch, before->epoch);
    const auto copy_end = metadata.CopyEnd(key);
    ASSERT_FALSE(copy_end);
    EXPECT_EQ(copy_end.error(), ErrorCode::INCOMPLETE_OPLOG_CATCH_UP);
    const auto still_visible = metadata.GetReplicaList(key);
    ASSERT_TRUE(still_visible);
    EXPECT_EQ(still_visible->replicas.size(), source_only->replicas.size());
    const auto removed = metadata.BatchRemove({key, unaffected}, true);
    ASSERT_EQ(removed.size(), 2u);
    ASSERT_FALSE(removed[0]);
    EXPECT_EQ(removed[0].error(), ErrorCode::INCOMPLETE_OPLOG_CATCH_UP);
    EXPECT_TRUE(removed[1]);
    EXPECT_EQ(Get(key), "protected");
    EXPECT_EQ(Exists(unaffected), ErrorCode::OBJECT_NOT_FOUND);
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] { return DurableBatchId(peer->partition_id) > healthy_batch; },
        kDefaultWaitMs));
    EXPECT_EQ(EtcdGet(durable), corrupted);
    EXPECT_TRUE(EtcdGet(BuildBatchRecordKey(cluster().ns(), baseline.batch_id + 1,
                                             PartitionOpLogSourceId(partition))).empty());
    ST_ASSERT_OK(EtcdHelper::TxnCompareAndPut(
        {{durable, Compare::kValueEquals, corrupted}}, {{durable, raw}}));
    const auto same_epoch = metadata.Remove(key, true);
    ASSERT_FALSE(same_epoch);
    EXPECT_EQ(same_epoch.error(), ErrorCode::INCOMPLETE_OPLOG_CATCH_UP);
    const auto gap = cvm::PartitionSnapshotGapKey(cluster().ns(), partition,
                                                  before->standby_ids.front());
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] { return EtcdGet(gap).empty() && WaitStandbyCaughtUp(partition, 0); },
        kDefaultWaitMs));
    cluster().KillMaster(owner);
    ASSERT_TRUE(WaitPrimaryIs(partition, before->standby_ids.front()));
    const auto recovered = LoadPartition(partition);
    ASSERT_TRUE(recovered);
    EXPECT_EQ(recovered->cold_epoch, before->cold_epoch);
    EXPECT_TRUE(WaitGetEquals(key, "protected"));
    EXPECT_EQ(Exists(invalid_write), ErrorCode::OBJECT_NOT_FOUND);
}

// TC-D01. Repeat the same crash on opposite sides of etcd transaction success.
TEST_P(SubmasterDurableBoundaryTest, OnlyCommittedOpLogSurvivesCrash) {
#ifndef MOONCAKE_ENABLE_TEST_FAILPOINTS
    GTEST_SKIP() << "requires MOONCAKE_ENABLE_TEST_FAILPOINTS";
#else
    ASSERT_TRUE(EnsureClient()) << clientError();
    const auto control = NewKey("durable-control");
    const auto partition = PartitionOf(control);
    const auto key = NewKeyOnPartition(partition);
    ASSERT_FALSE(key.empty());
    ASSERT_EQ(Put(control, "control"), ErrorCode::OK);
    ASSERT_TRUE(WaitStandbyCaughtUp(partition));
    const auto before = LoadPartition(partition);
    ASSERT_TRUE(before);
    ASSERT_FALSE(before->standby_ids.empty());
    const auto baseline = DurableBatchId(partition);
    ASSERT_TRUE(baseline);
    const int victim = MasterIndexOf(before->primary_id);
    ASSERT_GE(victim, 0);
    const bool committed = GetParam();
    TestFailpoint gate(FailpointDirectory(victim),
                       committed ? "batch_txn_succeeded_before_callback"
                                 : "batch_before_txn");
    ASSERT_TRUE(gate.Arm());
    ASSERT_EQ(Put(key, "crash-boundary-payload"), ErrorCode::OK);
    ASSERT_TRUE(cluster().WaitForExpectedResult([&] { return gate.Hit(); },
                                                kDefaultWaitMs));
    ASSERT_EQ(Get(key), "crash-boundary-payload");
    ASSERT_EQ(DurableBatchId(partition), *baseline + (committed ? 1 : 0));
    cluster().KillMaster(victim);
    ASSERT_TRUE(WaitPrimaryIs(partition, before->standby_ids.front()));
    EXPECT_TRUE(WaitGetEquals(control, "control"));
    if (committed) {
        EXPECT_TRUE(WaitGetEquals(key, "crash-boundary-payload"));
    } else {
        EXPECT_EQ(Exists(key), ErrorCode::OBJECT_NOT_FOUND);
    }
#endif
}

INSTANTIATE_TEST_SUITE_P(
    DurableCommit, SubmasterDurableBoundaryTest, ::testing::Bool(),
    [](const ::testing::TestParamInfo<bool>& info) {
        return info.param ? "AfterTransaction" : "BeforeTransaction";
    });

// TC-D07. Hold a physically packed transaction with both partitions, switch
// only one fence, and let the writer split out the stale entry and retry.
TEST_F(SubmasterOpLogFailpointTest, MixedBatchDropsOnlyTheOldPartitionFence) {
#ifndef MOONCAKE_ENABLE_TEST_FAILPOINTS
    GTEST_SKIP() << "requires MOONCAKE_ENABLE_TEST_FAILPOINTS";
#else
    ASSERT_TRUE(EnsureClient()) << clientError();
    const auto old = NewKey("old-fence");
    const auto partition = PartitionOf(old);
    const auto before = LoadPartition(partition);
    ASSERT_TRUE(before);
    ASSERT_FALSE(before->standby_ids.empty());
    const auto assignments = LoadPartitions();
    const auto peer = std::find_if(assignments.begin(), assignments.end(),
        [&](const auto& entry) {
            return entry.partition_id != partition &&
                   entry.primary_id == before->primary_id;
        });
    ASSERT_NE(peer, assignments.end());
    const auto healthy = NewKeyOnPartition(peer->partition_id);
    const auto blocker = NewKeyOnPartition(peer->partition_id);
    ASSERT_FALSE(healthy.empty());
    ASSERT_FALSE(blocker.empty());
    ASSERT_EQ(Put(old, "must-survive"), ErrorCode::OK);
    ASSERT_EQ(Put(healthy, "must-be-removed"), ErrorCode::OK);
    ASSERT_TRUE(WaitStandbyCaughtUp(partition));
    ASSERT_TRUE(WaitStandbyCaughtUp(peer->partition_id));
    const auto original_batch = DurableBatchId(partition);
    const auto healthy_batch = DurableBatchId(peer->partition_id);
    ASSERT_TRUE(original_batch);
    ASSERT_TRUE(healthy_batch);
    const int owner = MasterIndexOf(before->primary_id);
    ASSERT_GE(owner, 0);
    TestFailpoint head(FailpointDirectory(owner), "batch_before_txn");
    TestFailpoint mixed(FailpointDirectory(owner), "partition_oplog_mixed_before_txn");
    ASSERT_TRUE(head.Arm());
    ASSERT_EQ(Put(blocker, "head-of-writer-queue"), ErrorCode::OK);
    ASSERT_TRUE(cluster().WaitForExpectedResult([&] { return head.Hit(); },
                                                kDefaultWaitMs));
    MasterClient rpc(generate_uuid());
    ST_ASSERT_OK(rpc.Connect(before->primary_id));
    const auto results = rpc.BatchRemove({old, healthy}, true);
    ASSERT_EQ(results.size(), 2u);
    ASSERT_TRUE(results[0]);
    ASSERT_TRUE(results[1]);
    ASSERT_TRUE(mixed.Arm());
    ASSERT_TRUE(head.Release());
    ASSERT_TRUE(cluster().WaitForExpectedResult([&] { return mixed.Hit(); },
                                                kDefaultWaitMs));

    const auto members = LoadMasters();
    const int leader = FindCvmLeader(cluster());
    ASSERT_GE(leader, 0);
    const auto leader_registration = std::find_if(
        members.begin(), members.end(), [&](const auto& member) {
            return member.master_id == MasterId(leader);
        });
    ASSERT_NE(leader_registration, members.end());
    const cvm::CvmWriteFence fence{leader_registration->master_id,
                                   leader_registration->create_revision};
    cvm::PartitionAssign switched;
    const auto target = before->standby_ids.front();
    const std::vector<std::string> new_standbys{before->primary_id};
    ST_ASSERT_OK(cvm::EtcdViewStore::CASSwitchPartitionOwner(
        cluster().ns(), *before, target, cvm::PartitionState::kMigrating,
        {}, switched, &new_standbys, fence, before->primary_id));
    ASSERT_EQ(switched.epoch, before->epoch + 1);
    ASSERT_TRUE(mixed.Release());

    ASSERT_TRUE(WaitPrimaryIs(partition, target));
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] {
            return DurableBatchId(peer->partition_id).value_or(0) >=
                   *healthy_batch + 2;
        }, kDefaultWaitMs));
    EXPECT_EQ(DurableBatchId(partition), original_batch);
    EXPECT_TRUE(WaitGetEquals(old, "must-survive"));
    EXPECT_EQ(Exists(healthy), ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_TRUE(WaitGetEquals(blocker, "head-of-writer-queue"));
    OpLogBatchRecord batch;
    ASSERT_TRUE(DecodeOpLogBatchRecord(
        EtcdGet(BuildBatchRecordKey(cluster().ns(), *healthy_batch + 2,
                                     PartitionOpLogSourceId(peer->partition_id))),
        &batch));
    EXPECT_TRUE(std::any_of(batch.entries.begin(), batch.entries.end(),
        [&](const auto& entry) {
            return entry.op_type == OpType::REMOVE && entry.object_key == healthy;
        }));
#endif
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
