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

// ST case of the standby-executed partition snapshots of the submaster
// architecture: with --enable_oplog_snapshot the CVM controller schedules a
// snapshot job for a stable partition that has a durable oplog, a standby of
// the partition executes it and the leader retires the job once the snapshot
// descriptor is published.

#include <algorithm>
#include <filesystem>
#include <fstream>
#include <string>

#include <glog/logging.h>

#include "cvm/cvm_types.h"
#include "etcd_helper.h"
#include "ha/oplog/oplog_batch_codec.h"
#include "ha/snapshot/batch_oplog/metadata.h"
#include "ha/snapshot/snapshot_maintenance_lease.h"
#include "submaster/submaster_test_base.h"

namespace mooncake {
namespace st {
namespace {

class SubmasterSnapshotTest : public SubmasterTestBase {
   protected:
    void ConfigureCluster(SubmasterClusterOptions &opts) override {
        opts.masterFlags["enable_oplog_snapshot"] = "true";
        opts.masterFlags["snapshot_object_store_type"] = "local";
        opts.masterFlags["snapshot_interval_seconds"] = "10";
        const auto dir = SnapshotDirectory();
        std::filesystem::create_directories(dir);
        opts.masterEnvs.resize(opts.numMasters);
        for (auto& env : opts.masterEnvs) {
            env["MOONCAKE_SNAPSHOT_LOCAL_PATH"] = dir.string();
        }
    }

    std::filesystem::path SnapshotDirectory() const {
        return std::filesystem::path(GetTestCaseDataDir()) / "snapshots";
    }

    std::string LatestKey(uint32_t partition_id) {
        return ha::BuildBatchOpLogSnapshotLatestKey(
            cluster().ns(), PartitionOpLogSourceId(partition_id));
    }

    bool SnapshotJobIsRetired(uint32_t partition_id) {
        const auto jobs = LoadSnapshotJobs();
        return std::none_of(jobs.begin(), jobs.end(), [partition_id](const auto& job) {
            return job.first.partition_id == partition_id;
        });
    }
};

class SubmasterSnapshotRecoveryTest
    : public SubmasterSnapshotTest,
      public ::testing::WithParamInterface<bool> {
   protected:
    void ConfigureCluster(SubmasterClusterOptions& opts) override {
        SubmasterSnapshotTest::ConfigureCluster(opts);
        for (auto& env : opts.masterEnvs) {
            env["MC_STANDBY_MUTUAL_PAIRING"] = "0";
        }
    }

    int GetTestCaseTimeoutSecs() const override { return 420; }
};

}  // namespace

TEST_F(SubmasterSnapshotTest, StandbyExecutesTheSnapshotJobOfItsPartition) {
    ASSERT_TRUE(EnsureClient()) << clientError();
    const std::string key = NewKey("snapshot");
    const std::string value = "snapshotted";
    ASSERT_EQ(Put(key, value), ErrorCode::OK);
    const uint32_t partition_id = PartitionOf(key);
    ASSERT_TRUE(WaitStandbyCaughtUp(partition_id)) << DescribePartition(partition_id);
    const auto assign = LoadPartition(partition_id);
    ASSERT_TRUE(assign.has_value()) << DescribePartition(partition_id);
    ASSERT_EQ(assign->standby_ids.size(), 1u) << DescribePartition(partition_id);
    ASSERT_TRUE(DurableBatchId(partition_id).has_value());

    const auto latest_key = LatestKey(partition_id);
    bool found = false;
    std::string raw;
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] {
            raw = EtcdGet(latest_key, &found);
            return found && SnapshotJobIsRetired(partition_id);
        },
        90000))
        << "snapshot did not publish and retire for "
        << DescribePartition(partition_id);

    const int standby = MasterIndexOf(assign->standby_ids.front());
    ASSERT_GE(standby, 0);
    const auto event = "event=partition_snapshot_published partition_id=" +
                       std::to_string(partition_id) +
                       " executor=" + assign->standby_ids.front() + " ";
    EXPECT_TRUE(cluster().WaitForExpectedResult(
        [&] { return cluster().MasterLogContains(standby, event); },
        kDefaultWaitMs))
        << cluster().MasterLog(standby);
    const auto latest = ha::DecodeBatchOpLogSnapshotDescriptor(raw);
    ASSERT_TRUE(latest.has_value()) << latest.error();
    EXPECT_EQ(static_cast<uint64_t>(latest->producer_view_version),
              assign->epoch);
    EXPECT_GE(latest->last_included_batch_id, 1u);

    EXPECT_TRUE(WaitGetEquals(key, value));
}

TEST_F(SubmasterSnapshotTest, FailedJobRetiresAndSnapshotRecovers) {
    ASSERT_TRUE(EnsureClient()) << clientError();
    const auto directory = SnapshotDirectory();
    const auto backup = directory.parent_path() / "snapshots_available";
    std::filesystem::rename(directory, backup);
    std::ofstream blocked(directory);
    ASSERT_TRUE(blocked.good());
    blocked.close();

    const auto key = NewKey("snapshot-retry");
    ASSERT_EQ(Put(key, "durable"), ErrorCode::OK);
    const auto partition_id = PartitionOf(key);
    const auto assign = LoadPartition(partition_id);
    ASSERT_TRUE(assign.has_value()) << DescribePartition(partition_id);
    ASSERT_EQ(assign->standby_ids.size(), 1u);
    const int standby = MasterIndexOf(assign->standby_ids.front());
    ASSERT_GE(standby, 0);
    const auto event =
        "Partition snapshot job exhausted, partition_id=" + std::to_string(partition_id) + ",";
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] {
            return cluster().MasterLogContains(standby, event) &&
                   SnapshotJobIsRetired(partition_id);
        },
        90000))
        << cluster().MasterLog(standby);
    const auto metrics = cluster().AdminGet(standby, "/metrics");
    ASSERT_EQ(metrics.status, 200) << metrics.error;
    EXPECT_NE(
        metrics.body.find("\nha_submaster_snapshot_retry_exhausted_total 1\n"),
        std::string::npos);
    bool found = false;
    (void)EtcdGet(LatestKey(partition_id), &found);
    EXPECT_FALSE(found);
    EXPECT_TRUE(WaitGetEquals(key, "durable"));

    ASSERT_TRUE(std::filesystem::remove(directory));
    std::filesystem::rename(backup, directory);
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] {
            (void)EtcdGet(LatestKey(partition_id), &found);
            return found && SnapshotJobIsRetired(partition_id);
        },
        110000))
        << cluster().MasterLog(standby);
    EXPECT_TRUE(WaitGetEquals(key, "durable"));
}

TEST_P(SubmasterSnapshotRecoveryTest,
       PrunedPartitionRecoversFromSnapshotAndSuffix) {
    ASSERT_TRUE(EnsureClient()) << clientError();
    constexpr uint32_t partition_id = 0;
    const auto first_key = NewKeyOnPartition(partition_id);
    ASSERT_FALSE(first_key.empty());
    ASSERT_EQ(Put(first_key, "baseline"), ErrorCode::OK);
    const auto before = LoadPartition(partition_id);
    ASSERT_TRUE(before.has_value());
    ASSERT_TRUE(before->standby_ids.empty());
    const int victim = MasterIndexOf(before->primary_id);
    ASSERT_GE(victim, 0);
    const auto& ns = cluster().ns();
    const auto source = PartitionOpLogSourceId(partition_id);
    const auto latest_key = LatestKey(partition_id);
    const auto fallback_key =
        ha::BuildBatchOpLogSnapshotFallbackKey(ns, source);
    const auto floor_key =
        ha::BuildBatchOpLogSnapshotCompactionFloorKey(ns, source);

    std::string first_raw;
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] {
            first_raw = EtcdGet(latest_key);
            return !first_raw.empty() && SnapshotJobIsRetired(partition_id);
        },
        90000))
        << DescribePartition(partition_id);
    const auto first = ha::DecodeBatchOpLogSnapshotDescriptor(first_raw);
    ASSERT_TRUE(first.has_value());
    ASSERT_GT(first->last_included_batch_id, 0u);
    const auto first_batch =
        BuildBatchRecordKey(ns, first->last_included_batch_id, source);
    bool found = false;
    (void)EtcdGet(floor_key, &found);
    EXPECT_FALSE(found);
    (void)EtcdGet(first_batch, &found);
    ASSERT_TRUE(found);

    const auto suffix_key = NewKeyOnPartition(partition_id);
    ASSERT_FALSE(suffix_key.empty());
    ASSERT_EQ(Put(suffix_key, "after-baseline"), ErrorCode::OK);

    std::string latest_raw;
    uint64_t latest_batch = 0;
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] {
            latest_raw = EtcdGet(latest_key);
            const auto latest =
                ha::DecodeBatchOpLogSnapshotDescriptor(latest_raw);
            if (!latest ||
                latest->last_included_batch_id <=
                    first->last_included_batch_id ||
                EtcdGet(fallback_key) != first_raw ||
                EtcdGet(floor_key) !=
                    std::to_string(first->last_included_batch_id)) {
                return false;
            }
            latest_batch = latest->last_included_batch_id;
            return SnapshotJobIsRetired(partition_id);
        },
        90000, 500))
        << DescribePartition(partition_id);
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] {
            (void)EtcdGet(first_batch, &found);
            return !found;
        },
        240000, 1000))
        << "committed compaction floor was not pruned";
    (void)EtcdGet(BuildBatchRecordKey(ns, latest_batch, source), &found);
    ASSERT_TRUE(found) << "pruning removed the suffix required by fallback";

    // Hold the maintenance lease so the tail remains OpLog-only until takeover.
    SnapshotMaintenanceLease hold_snapshot(ns, source);
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] { return hold_snapshot.Acquire() == ErrorCode::OK; }, 10000));
    ASSERT_EQ(EtcdGet(latest_key), latest_raw);
    const auto tail_key = NewKeyOnPartition(partition_id);
    ASSERT_FALSE(tail_key.empty());
    ASSERT_EQ(Put(tail_key, "after-latest"), ErrorCode::OK);
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] { return DurableBatchId(partition_id).value_or(0) > latest_batch; },
        kDefaultWaitMs));
    if (GetParam()) {
        ASSERT_EQ(EtcdHelper::TxnCompareAndPut(
                      {{latest_key, EtcdHelper::TxnCompareKind::kValueEquals,
                        latest_raw}},
                      {{latest_key, "invalid snapshot descriptor"}}),
                  ErrorCode::OK);
    }

    cluster().KillMaster(victim);
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] {
            const auto current = LoadPartition(partition_id);
            return current && current->primary_id != before->primary_id &&
                   current->state ==
                       static_cast<int32_t>(cvm::PartitionState::kStable);
        },
        kDefaultWaitMs))
        << DescribePartition(partition_id);
    const auto after = LoadPartition(partition_id);
    ASSERT_TRUE(after.has_value());
    EXPECT_EQ(after->epoch, before->epoch + 1);
    EXPECT_EQ(after->cold_epoch, before->cold_epoch);
    EXPECT_TRUE(WaitGetEquals(first_key, "baseline"));
    EXPECT_TRUE(WaitGetEquals(suffix_key, "after-baseline"));
    EXPECT_TRUE(WaitGetEquals(tail_key, "after-latest"));
    EXPECT_EQ(hold_snapshot.Release(), ErrorCode::OK);
}

INSTANTIATE_TEST_SUITE_P(SnapshotBaselines, SubmasterSnapshotRecoveryTest,
                         ::testing::Bool(),
                         [](const ::testing::TestParamInfo<bool>& info) {
                             return info.param ? "Fallback" : "Latest";
                         });

}  // namespace st
}  // namespace mooncake
