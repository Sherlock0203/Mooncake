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
#include <array>
#include <filesystem>
#include <fstream>
#include <optional>
#include <set>
#include <string>
#include <vector>

#include <glog/logging.h>

#include "cluster/test_failpoint.h"
#include "cluster/test_port_allocator.h"
#include "cvm/cvm_types.h"
#include "etcd_helper.h"
#include "cvm/cvm_keys.h"
#include "cvm/etcd_view_store.h"
#include "cvm/inter_master_rpc.h"
#include "ha/kv/etcd_ha_kv_backend.h"
#include "ha/oplog/oplog_batch_codec.h"
#include "ha/snapshot/batch_oplog/batch_oplog_pruning_coordinator.h"
#include "ha/snapshot/batch_oplog/batch_oplog_snapshot_publisher.h"
#include "ha/snapshot/batch_oplog/metadata.h"
#include "ha/snapshot/batch_oplog/writer.h"
#include "ha/snapshot/object/backends/local/local_file_snapshot_object_store.h"
#include "ha/snapshot/object/peer_snapshot_object_store.h"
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
            const auto port = TestPortAllocator::Instance().Reserve("snapshot_rpc");
            ASSERT_GT(port, 0);
            env["MOONCAKE_SUBMASTER_SNAPSHOT_RPC_PORT"] = std::to_string(port);
        }
    }

    std::filesystem::path SnapshotDirectory() const {
        return std::filesystem::path(GetTestCaseDataDir()) / "snapshots";
    }

    std::filesystem::path SnapshotDisk(uint32_t index) const {
        return SnapshotDirectory() / ("master-" + std::to_string(index));
    }

    void UseIndependentDisks(SubmasterClusterOptions& opts) const {
        for (uint32_t index = 0; index < opts.masterEnvs.size(); ++index) {
            auto& env = opts.masterEnvs[index];
            env["MOONCAKE_SNAPSHOT_LOCAL_PATH"] = SnapshotDisk(index).string();
            env["MOONCAKE_SUBMASTER_CHECKPOINT_DIR"] =
                (SnapshotDisk(index) / "checkpoints").string();
        }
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

enum class SnapshotBaseline {
    Latest, InvalidDescriptor, MissingManifest, ColdCursor, PeerLatest,
    PeerFallback, PeerCorruptChunk, PeerRetentionUnavailable, PeerRetentionRecovers,
    PeerRotationBlockedAfterPruning
};

class SubmasterSnapshotPeerRpcTest : public SubmasterSnapshotTest {
   protected:
    void ConfigureCluster(SubmasterClusterOptions& opts) override {
        SubmasterSnapshotTest::ConfigureCluster(opts);
        UseIndependentDisks(opts);
    }
};

class SubmasterSnapshotRestartTest : public SubmasterSnapshotPeerRpcTest {
   protected:
    int GetTestCaseTimeoutSecs() const override { return 480; }
};

class SubmasterSnapshotFloorFenceTest : public SubmasterSnapshotPeerRpcTest {
   protected:
    void ConfigureCluster(SubmasterClusterOptions& opts) override {
        SubmasterSnapshotPeerRpcTest::ConfigureCluster(opts);
        opts.standbyCopies = 2;
        for (uint32_t i = 0; i < opts.numMasters; ++i) {
            opts.masterEnvs[i]["MOONCAKE_TEST_FAILPOINT_DIR"] =
                FailpointDirectory(i);
            opts.masterEnvs[i]["MOONCAKE_TEST_FAILPOINT_TIMEOUT_SEC"] = "120";
        }
    }

    std::string FailpointDirectory(uint32_t member) const {
        return GetTestCaseDataDir() + "/failpoints/" + std::to_string(member);
    }

    int GetTestCaseTimeoutSecs() const override { return 420; }
};

class SubmasterSnapshotBudgetTest : public SubmasterSnapshotTest {
   protected:
    void ConfigureCluster(SubmasterClusterOptions& opts) override {
        SubmasterSnapshotTest::ConfigureCluster(opts);
        opts.masterFlags["snapshot_interval_seconds"] = "3600";
    }
    int GetTestCaseTimeoutSecs() const override { return 360; }
};

class SubmasterSnapshotRecoveryTest
    : public SubmasterSnapshotTest,
      public ::testing::WithParamInterface<SnapshotBaseline> {
   protected:
    bool UsesIndependentDisks() const {
        return GetParam() == SnapshotBaseline::PeerLatest ||
               GetParam() == SnapshotBaseline::PeerFallback ||
               GetParam() == SnapshotBaseline::PeerCorruptChunk ||
               GetParam() == SnapshotBaseline::PeerRetentionUnavailable ||
               GetParam() == SnapshotBaseline::PeerRetentionRecovers ||
               GetParam() == SnapshotBaseline::PeerRotationBlockedAfterPruning;
    }

    void HidePeerDisks(uint32_t publisher, std::vector<std::filesystem::path>& offline) {
        for (uint32_t index = 0; index < cluster().MasterCount(); ++index) {
            if (index == publisher) continue;
            const auto disk = SnapshotDisk(index);
            std::filesystem::rename(disk, disk.string() + ".offline");
            std::ofstream blocked(disk);
            ASSERT_TRUE(blocked.good());
            offline.push_back(disk);
        }
    }

    void RestorePeerDisks(const std::vector<std::filesystem::path>& offline) {
        for (const auto& disk : offline) {
            ASSERT_TRUE(std::filesystem::is_regular_file(disk));
            ASSERT_TRUE(std::filesystem::remove(disk));
            std::filesystem::rename(disk.string() + ".offline", disk);
        }
    }

    void ConfigureCluster(SubmasterClusterOptions& opts) override {
        SubmasterSnapshotTest::ConfigureCluster(opts);
        if (GetParam() == SnapshotBaseline::ColdCursor) {
            opts.masterFlags["put_start_discard_timeout_sec"] = "5";
            opts.masterFlags["put_start_release_timeout_sec"] = "12";
        }
        for (auto& env : opts.masterEnvs) {
            env["MC_STANDBY_MUTUAL_PAIRING"] = "0";
        }
        if (UsesIndependentDisks()) UseIndependentDisks(opts);
    }

    int GetTestCaseTimeoutSecs() const override {
        return GetParam() == SnapshotBaseline::PeerRotationBlockedAfterPruning ? 660 : 420;
    }
};

}  // namespace

TEST_F(SubmasterSnapshotPeerRpcTest, ReadsMultipleSlicesAndRejectsWrongArtifactScope) {
    constexpr uint32_t partition = cvm::kPartitionCount - 1;
    const auto& ns = cluster().ns();
    const auto root = ha::BuildBatchOpLogSnapshotRoot(ns, PartitionOpLogSourceId(partition));
    const auto key = ha::BuildBatchOpLogSnapshotObjectChunkKey(root, "1-7", 0);
    const auto source = MasterId(0);
    const auto other = MasterId(1);
    LocalFileSnapshotObjectStore disk(SnapshotDisk(0).string());
    std::vector<uint8_t> original(2 * kSnapshotPeerReadBytes + 31);
    for (size_t i = 0; i < original.size(); ++i) {
        original[i] = static_cast<uint8_t>((i + 31 * (i / kSnapshotPeerReadBytes)) % 251);
    }
    ASSERT_TRUE(disk.UploadBuffer(key, original));
    ASSERT_FALSE(std::filesystem::exists(SnapshotDisk(1) / key));

    cvm::InterMasterRpcClient rpc;
    rpc.UpdateMembers(LoadMasters());
    PeerSnapshotObjectStore peer(rpc, source, ns, partition);
    const auto inspection = peer.InspectObject(key);
    ASSERT_TRUE(inspection) << inspection.error();
    EXPECT_EQ(inspection->stored_size, original.size());
    std::vector<uint8_t> bytes;
    const auto downloaded = peer.DownloadBuffer(key, bytes);
    ASSERT_TRUE(downloaded) << downloaded.error();
    EXPECT_EQ(bytes, original);
    const auto empty = rpc.ReadPartitionSnapshot(source, ns, partition, key, original.size(), 1);
    ASSERT_TRUE(empty);
    EXPECT_TRUE(empty->second.empty());

    const auto expect_invalid = [&](const auto& result) {
        ASSERT_FALSE(result);
        EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
    };
    expect_invalid(rpc.ReadPartitionSnapshot(source, ns, cvm::kPartitionCount, key, 0, 1));
    expect_invalid(rpc.ReadPartitionSnapshot(source, ns, partition - 1, key, 0, 1));
    expect_invalid(rpc.ReadPartitionSnapshot(source, ns + "-other", partition, key, 0, 1));
    expect_invalid(rpc.ReadPartitionSnapshot(source, ns, partition, key, 0, kSnapshotPeerReadBytes + 1));
    expect_invalid(rpc.ReadPartitionSnapshot(source, ns, partition, root + "/1-7/objects/00.bin", 0, 1));
    const auto missing = rpc.ReadPartitionSnapshot(other, ns, partition, key, 0, 1);
    ASSERT_FALSE(missing);
    EXPECT_EQ(missing.error(), ErrorCode::OBJECT_NOT_FOUND);

    // Old member registrations contain no dedicated snapshot port.
    auto legacy_members = LoadMasters();
    for (auto& member : legacy_members) member.snapshot_rpc_port = 0;
    rpc.UpdateMembers(legacy_members);
    const auto legacy = rpc.ReadPartitionSnapshot(source, ns, partition, key, 0, 1);
    ASSERT_TRUE(legacy) << toString(legacy.error());
    EXPECT_EQ(legacy->second, (std::vector<uint8_t>{original.front()}));

    const auto unused = TestPortAllocator::Instance().Reserve("unreachable_snapshot_rpc");
    ASSERT_GT(unused, 0);
    for (auto& member : legacy_members) {
        if (member.master_id == source) member.snapshot_rpc_port = unused;
    }
    rpc.UpdateMembers(legacy_members);
    const auto fallback = rpc.ReadPartitionSnapshot(source, ns, partition, key, 0, 1);
    ASSERT_TRUE(fallback) << toString(fallback.error());
    EXPECT_EQ(fallback->second, legacy->second);
}

TEST_F(SubmasterSnapshotPeerRpcTest, RetentionRejectsExpiredLeaseAndChangedPointer) {
    constexpr uint32_t partition = 3;
    const auto& ns = cluster().ns();
    const auto stream = PartitionOpLogSourceId(partition);
    const auto root = ha::BuildBatchOpLogSnapshotRoot(ns, stream);
    const auto source = MasterId(0);
    const auto recipient = MasterId(1);

    SnapshotMaintenanceLease previous(ns, stream);
    ST_ASSERT_OK(previous.Acquire());
    const auto expired_token = previous.owner_token();
    const auto id = "1-" + expired_token;
    LocalFileSnapshotObjectStore disk(SnapshotDisk(0).string());
    StandbyMetadataStore metadata;
    const auto descriptor = BatchOpLogSnapshotWriter(disk).WriteMaterialized(
        metadata, {1, 1}, 1, {}, root, id, 4, 1);
    ASSERT_TRUE(descriptor) << descriptor.error();
    EtcdHaKvBackend backend;
    ST_ASSERT_OK(BatchOpLogSnapshotPublisher(backend, ns, stream)
                     .Publish(previous, *descriptor));
    ST_ASSERT_OK(previous.Release());

    SnapshotMaintenanceLease current(ns, stream);
    ST_ASSERT_OK(current.Acquire());
    ASSERT_NE(current.owner_token(), expired_token);
    cvm::InterMasterRpcClient rpc;
    rpc.UpdateMembers(LoadMasters());
    const auto peer_descriptor = SnapshotDisk(1) /
        ha::BuildBatchOpLogSnapshotDescriptorKey(root, id);
    ASSERT_FALSE(std::filesystem::exists(peer_descriptor));
    const auto expired = rpc.RetainPartitionSnapshots(
        recipient, ns, partition, source, expired_token, *descriptor, {});
    ASSERT_FALSE(expired);
    EXPECT_EQ(expired.error(), ErrorCode::ETCD_TRANSACTION_FAIL);

    const auto replacement_id = "2-" + current.owner_token();
    const auto replacement = BatchOpLogSnapshotWriter(disk).WriteMaterialized(
        metadata, {2, 2}, 1, {}, root, replacement_id, 4, 2);
    ASSERT_TRUE(replacement) << replacement.error();
    std::optional<std::string> fallback;
    ST_ASSERT_OK(BatchOpLogSnapshotPublisher(backend, ns, stream)
                     .Publish(current, *replacement, &fallback));
    ASSERT_EQ(fallback, *descriptor);
    const auto obsolete = rpc.RetainPartitionSnapshots(
        recipient, ns, partition, source, current.owner_token(), *descriptor, {});
    ASSERT_FALSE(obsolete);
    EXPECT_EQ(obsolete.error(), ErrorCode::ETCD_TRANSACTION_FAIL);
    EXPECT_FALSE(std::filesystem::exists(peer_descriptor));

    const auto retained = rpc.RetainPartitionSnapshots(
        recipient, ns, partition, source, current.owner_token(), *replacement, *fallback);
    ASSERT_TRUE(retained) << toString(retained.error());
    EXPECT_TRUE(*retained);
    EXPECT_TRUE(std::filesystem::is_regular_file(peer_descriptor));
    EXPECT_TRUE(std::filesystem::is_regular_file(SnapshotDisk(1) /
        ha::BuildBatchOpLogSnapshotDescriptorKey(root, replacement_id)));
    EXPECT_EQ(EtcdGet(LatestKey(partition)), *replacement);
    EXPECT_TRUE(EtcdGet(ha::BuildBatchOpLogSnapshotCompactionFloorKey(ns, stream)).empty());
    ST_ASSERT_OK(current.Release());
}

TEST_F(SubmasterSnapshotPeerRpcTest, StagedSnapshotLeavesPublishedPairIntact) {
    constexpr uint32_t partition = 3;
    const auto& ns = cluster().ns();
    const auto stream = PartitionOpLogSourceId(partition);
    const auto root = ha::BuildBatchOpLogSnapshotRoot(ns, stream);
    const auto fallback_key = ha::BuildBatchOpLogSnapshotFallbackKey(ns, stream);
    const auto floor_key = ha::BuildBatchOpLogSnapshotCompactionFloorKey(ns, stream);
    LocalFileSnapshotObjectStore disk(SnapshotDisk(0).string());
    StandbyMetadataStore metadata;
    BatchOpLogSnapshotWriter writer(disk);
    EtcdHaKvBackend backend;
    BatchOpLogSnapshotPublisher publisher(backend, ns, stream);
    cvm::InterMasterRpcClient rpc;
    rpc.UpdateMembers(LoadMasters());
    std::string published;
    for (uint64_t batch = 1; batch <= 2; ++batch) {
        SnapshotMaintenanceLease lease(ns, stream);
        ST_ASSERT_OK(lease.Acquire());
        const auto id = std::to_string(batch) + "-" + lease.owner_token();
        const auto descriptor = writer.WriteMaterialized(metadata, {batch, batch}, 1,
                                                         {}, root, id, 4, 1);
        ASSERT_TRUE(descriptor) << descriptor.error();
        ST_ASSERT_OK(publisher.Publish(lease, *descriptor));
        published = *descriptor;
        if (batch == 2) {
            const auto retained = rpc.RetainPartitionSnapshots(
                MasterId(1), ns, partition, MasterId(0), lease.owner_token(),
                published, EtcdGet(fallback_key));
            ASSERT_TRUE(retained) << toString(retained.error());
            ASSERT_TRUE(*retained);
            BatchOpLogPruningCoordinator pruner(backend, disk, ns, root, stream);
            ST_ASSERT_OK(pruner.Run(lease, {}, batch, {}, false));
        }
        ST_ASSERT_OK(lease.Release());
    }
    ASSERT_EQ(EtcdGet(floor_key), "1");
    const auto fallback = EtcdGet(fallback_key);
    const auto old_latest = ha::DecodeBatchOpLogSnapshotDescriptor(published);
    const auto old_fallback = ha::DecodeBatchOpLogSnapshotDescriptor(fallback);
    ASSERT_TRUE(old_latest && old_fallback);

    SnapshotMaintenanceLease lease(ns, stream);
    ST_ASSERT_OK(lease.Acquire());
    const auto id = "3-" + lease.owner_token();
    const auto pending = writer.WriteMaterialized(metadata, {3, 3}, 1, {}, root, id, 4, 2);
    ASSERT_TRUE(pending) << pending.error();
    const auto stage = [&](const std::string& pointer) {
        return rpc.StagePartitionSnapshot(MasterId(1), ns, partition, MasterId(0),
                                          lease.owner_token(), pointer);
    };
    const auto path = SnapshotDisk(1) / ha::BuildBatchOpLogSnapshotDescriptorKey(root, id);
    const auto belongs_to_old_lease = stage(published);
    ASSERT_FALSE(belongs_to_old_lease);
    EXPECT_EQ(belongs_to_old_lease.error(), ErrorCode::INVALID_PARAMS);
    EXPECT_FALSE(std::filesystem::exists(path));
    const auto staged = stage(*pending);
    ASSERT_TRUE(staged) << toString(staged.error());
    EXPECT_TRUE(*staged);
    EXPECT_TRUE(std::filesystem::is_regular_file(path));
    EXPECT_TRUE(std::filesystem::is_regular_file(SnapshotDisk(1) / old_latest->manifest_key));
    EXPECT_TRUE(std::filesystem::is_regular_file(SnapshotDisk(1) / old_fallback->manifest_key));
    EXPECT_EQ(EtcdGet(LatestKey(partition)), published);
    EXPECT_EQ(EtcdGet(fallback_key), fallback);
    EXPECT_EQ(EtcdGet(floor_key), "1");
    ST_ASSERT_OK(lease.Release());
}

TEST_F(SubmasterSnapshotFloorFenceTest,
       StandbyProgressChangeBlocksFloorAndRetiredJobDoesNot) {
#ifndef MOONCAKE_ENABLE_TEST_FAILPOINTS
    GTEST_SKIP() << "requires MOONCAKE_ENABLE_TEST_FAILPOINTS";
#else
    ASSERT_TRUE(EnsureClient()) << clientError();
    constexpr uint32_t partition = 0;
    const auto& ns = cluster().ns();
    const auto stream = PartitionOpLogSourceId(partition);
    const auto latest_key = LatestKey(partition);
    const auto fallback_key = ha::BuildBatchOpLogSnapshotFallbackKey(ns, stream);
    const auto floor_key = ha::BuildBatchOpLogSnapshotCompactionFloorKey(ns, stream);
    const auto first_key = NewKeyOnPartition(partition);
    ASSERT_EQ(Put(first_key, "first"), ErrorCode::OK);

    const auto assignment = LoadPartition(partition);
    ASSERT_TRUE(assignment);
    ASSERT_EQ(assignment->standby_ids.size(), 2u);
    const auto executor = MasterIndexOf(assignment->standby_ids.front());
    ASSERT_GE(executor, 0);
    const auto progress_key = cvm::PartitionStandbyProgressKey(
        ns, partition, assignment->standby_ids.back());
    std::string first;
    ASSERT_TRUE(cluster().WaitForExpectedResult([&] {
        first = EtcdGet(latest_key);
        const auto durable = DurableBatchId(partition);
        return !first.empty() && durable &&
               EtcdGet(progress_key) == std::to_string(*durable) &&
               SnapshotJobIsRetired(partition);
    }, 90000)) << DescribePartition(partition);
    EXPECT_TRUE(EtcdGet(floor_key).empty());

    TestFailpoint before_floor(FailpointDirectory(executor),
                               "partition_snapshot_before_floor_0");
    ASSERT_TRUE(before_floor.Arm());
    const auto second_key = NewKeyOnPartition(partition);
    ASSERT_EQ(Put(second_key, "second"), ErrorCode::OK);
    ASSERT_TRUE(cluster().WaitForExpectedResult([&] { return before_floor.Hit(); },
                                               90000))
        << DescribePartition(partition);
    const auto second = EtcdGet(latest_key);
    const auto second_descriptor = ha::DecodeBatchOpLogSnapshotDescriptor(second);
    ASSERT_TRUE(second_descriptor);
    ASSERT_NE(second, first);
    EXPECT_EQ(EtcdGet(fallback_key), first);
    ASSERT_TRUE(cluster().WaitForExpectedResult([&] {
        return EtcdGet(progress_key) ==
                   std::to_string(second_descriptor->last_included_batch_id) &&
               SnapshotJobIsRetired(partition);
    }, kDefaultWaitMs));

    const auto progress = EtcdGet(progress_key);
    using Compare = EtcdHelper::TxnCompareKind;
    ST_ASSERT_OK(EtcdHelper::TxnCompareAndPut(
        {{progress_key, Compare::kValueEquals, progress}},
        {{progress_key, "0", true}}));
    ASSERT_TRUE(before_floor.Release());
    const auto deferred = "event=partition_prune_floor_deferred namespace=" +
                          ns + " partition_id=0 ";
    ASSERT_TRUE(cluster().WaitForExpectedResult([&] {
        return cluster().MasterLogContains(executor, deferred);
    }, kDefaultWaitMs)) << cluster().MasterLog(executor);
    EXPECT_TRUE(EtcdGet(floor_key).empty());
    EXPECT_EQ(EtcdGet(latest_key), second);
    EXPECT_EQ(EtcdGet(fallback_key), first);
    const auto first_descriptor = ha::DecodeBatchOpLogSnapshotDescriptor(first);
    ASSERT_TRUE(first_descriptor);
    EXPECT_FALSE(EtcdGet(BuildBatchRecordKey(
        ns, first_descriptor->last_included_batch_id, stream)).empty());

    ST_ASSERT_OK(EtcdHelper::TxnCompareAndPut(
        {{progress_key, Compare::kValueEquals, "0"}},
        {{progress_key, progress, true}}));
    ASSERT_TRUE(before_floor.Arm());
    const auto third_key = NewKeyOnPartition(partition);
    ASSERT_EQ(Put(third_key, "third"), ErrorCode::OK);
    ASSERT_TRUE(cluster().WaitForExpectedResult([&] {
        return before_floor.Hit() && SnapshotJobIsRetired(partition);
    }, 90000)) << DescribePartition(partition);
    const auto third = EtcdGet(latest_key);
    ASSERT_NE(third, second);
    EXPECT_EQ(EtcdGet(fallback_key), second);
    EXPECT_TRUE(EtcdGet(floor_key).empty());
    ASSERT_TRUE(before_floor.Release());
    ASSERT_TRUE(cluster().WaitForExpectedResult([&] {
        return EtcdGet(floor_key) ==
               std::to_string(second_descriptor->last_included_batch_id);
    }, kDefaultWaitMs)) << cluster().MasterLog(executor);
    EXPECT_TRUE(WaitGetEquals(first_key, "first"));
    EXPECT_TRUE(WaitGetEquals(second_key, "second"));
    EXPECT_TRUE(WaitGetEquals(third_key, "third"));
#endif
}

TEST_F(SubmasterSnapshotRestartTest, RecoversPartitionsFromPeersBeforeBusinessRpcStarts) {
    ASSERT_TRUE(EnsureClient()) << clientError();
    ASSERT_EQ(cluster().CvmPost(0, "/rebalance/pause").status, 200);

    constexpr std::array<uint32_t, 2> partitions{0, 1};
    const auto& ns = cluster().ns();
    std::array<std::string, 2> keys;
    std::array<std::string, 2> manifests;
    std::array<cvm::PartitionAssign, 2> assignments;
    std::array<int, 2> owners;
    for (size_t i = 0; i < partitions.size(); ++i) {
        const auto partition = partitions[i];
        const auto assignment = LoadPartition(partition);
        ASSERT_TRUE(assignment);
        assignments[i] = *assignment;
        owners[i] = MasterIndexOf(assignment->primary_id);
        ASSERT_GE(owners[i], 0);
        keys[i] = NewKeyOnPartition(partition);
        ASSERT_FALSE(keys[i].empty());
        ASSERT_EQ(Put(keys[i], "restart-" + std::to_string(i)), ErrorCode::OK);
    }
    ASSERT_NE(owners[0], owners[1]);
    std::array<std::filesystem::path, 2> roots;
    for (size_t i = 0; i < partitions.size(); ++i) {
        const auto partition = partitions[i];
        const auto stream = PartitionOpLogSourceId(partition);
        const auto floor_key = ha::BuildBatchOpLogSnapshotCompactionFloorKey(ns, stream);
        roots[i] = ha::BuildBatchOpLogSnapshotRoot(ns, stream);
        std::string original;
        ASSERT_TRUE(cluster().WaitForExpectedResult([&] {
            original = EtcdGet(LatestKey(partition));
            return !original.empty() && SnapshotJobIsRetired(partition);
        }, 90000)) << DescribePartition(partition);
        const auto first = ha::DecodeBatchOpLogSnapshotDescriptor(original);
        ASSERT_TRUE(first);
        const auto first_batch = BuildBatchRecordKey(ns, first->last_included_batch_id, stream);
        const auto later = NewKeyOnPartition(partition);
        ASSERT_FALSE(later.empty());
        ASSERT_EQ(Put(later, "later"), ErrorCode::OK);
        ASSERT_TRUE(cluster().WaitForExpectedResult([&] {
            const auto latest = ha::DecodeBatchOpLogSnapshotDescriptor(EtcdGet(LatestKey(partition)));
            if (!latest || latest->last_included_batch_id <= first->last_included_batch_id ||
                EtcdGet(floor_key) != std::to_string(first->last_included_batch_id) ||
                !SnapshotJobIsRetired(partition)) return false;
            manifests[i] = latest->manifest_key;
            return true;
        }, 90000)) << DescribePartition(partition);
        // CVM has already committed this floor. Delete the exact eligible
        // batch if its background janitor has not yet visited the partition.
        ST_ASSERT_OK(EtcdHelper::TxnCompareAndPut(
            {{floor_key, EtcdHelper::TxnCompareKind::kValueEquals,
              std::to_string(first->last_included_batch_id)}}, {}, {first_batch}));
        EXPECT_TRUE(EtcdGet(first_batch).empty());
    }
    for (uint32_t index = 0; index < cluster().MasterCount(); ++index) {
        cluster().KillMaster(index);
    }
    ASSERT_TRUE(cluster().WaitForExpectedResult([&] { return LoadMasters().empty(); },
                                                kDefaultWaitMs));

    // Each owner can recover its partition only from the other owner's disk.
    for (size_t i = 0; i < partitions.size(); ++i) {
        std::filesystem::path source;
        for (uint32_t index = 0; index < cluster().MasterCount(); ++index) {
            const auto disk = SnapshotDisk(index);
            const auto root = disk / roots[i];
            const auto saved = root.string() + ".saved";
            if (std::filesystem::is_regular_file(disk / manifests[i])) source = saved;
            if (std::filesystem::exists(root)) std::filesystem::rename(root, saved);
            const auto checkpoints = disk / "checkpoints";
            if (std::filesystem::exists(checkpoints)) {
                std::filesystem::rename(checkpoints, checkpoints.string() + ".saved");
            }
        }
        ASSERT_FALSE(source.empty());
        const auto destination = SnapshotDisk(owners[1 - i]) / roots[i];
        std::filesystem::create_directories(destination.parent_path());
        std::filesystem::copy(source, destination, std::filesystem::copy_options::recursive);
        ASSERT_TRUE(std::filesystem::is_regular_file(
            SnapshotDisk(owners[1 - i]) / manifests[i]));
        EXPECT_FALSE(std::filesystem::exists(SnapshotDisk(owners[i]) / manifests[i]));
    }

    ASSERT_TRUE(cluster().RestartMaster(owners[0])) << cluster().LastFailure();
    ASSERT_TRUE(cluster().WaitForExpectedResult([&] {
        return cluster().MasterLogContains(
            owners[0], "event=partition_startup_recovery_pending");
    }, kDefaultWaitMs)) << cluster().MasterLog(owners[0]);
    EXPECT_TRUE(cluster().IsMasterAlive(owners[0]));
    EXPECT_FALSE(cluster().CheckPortListening("127.0.0.1", cluster().master(owners[0]).rpcPort));
    cvm::InterMasterRpcClient rpc;
    const auto first_member = LoadMasters();
    ASSERT_EQ(first_member.size(), 1u);
    ASSERT_GT(first_member.front().snapshot_rpc_port, 0u);
    rpc.UpdateMembers(first_member);
    EXPECT_TRUE(rpc.ReadPartitionSnapshot(MasterId(owners[0]), ns, partitions[1],
                                          manifests[1], 0, 64));

    ASSERT_TRUE(cluster().RestartMaster(owners[1])) << cluster().LastFailure();
    for (size_t i = 0; i < partitions.size(); ++i) {
        ASSERT_TRUE(cluster().WaitForExpectedResult([&] {
            const auto health = cluster().AdminHealthOf(owners[i]);
            return health.parsed && health.serviceReady;
        }, 90000)) << cluster().MasterLog(owners[i]);
        EXPECT_TRUE(cluster().MasterLogContains(
            owners[i], "stream=" + PartitionOpLogSourceId(partitions[i]) +
                           " peer=" + MasterId(owners[1 - i]) + " "));
        const auto after = LoadPartition(partitions[i]);
        ASSERT_TRUE(after);
        EXPECT_EQ(after->primary_id, assignments[i].primary_id);
        EXPECT_EQ(after->epoch, assignments[i].epoch);
        EXPECT_EQ(after->cold_epoch, assignments[i].cold_epoch);
        EXPECT_TRUE(WaitGetEquals(keys[i], "restart-" + std::to_string(i)));
    }
}

// TC-F15. With the periodic deadlines farther out, persist the same byte
// triggers the writer would emit. Hold the executors via a failing store
// until the controller has two pending jobs and a third eligible partition.
TEST_F(SubmasterSnapshotBudgetTest, UrgentSnapshotsRespectClusterAndExecutorBudgets) {
    ASSERT_TRUE(EnsureClient()) << clientError();
    std::set<std::string> executors;
    std::vector<uint32_t> partitions;
    std::vector<EtcdHelper::TxnPut> triggers;
    for (const auto& assignment : LoadPartitions()) {
        if (assignment.standby_ids.empty() ||
            (static_cast<uint64_t>(assignment.partition_id) * 2654435761u) %
                    3600 < 300 ||
            !executors.insert(assignment.standby_ids.front()).second) {
            continue;
        }
        const auto partition = assignment.partition_id;
        const auto key = NewKeyOnPartition(partition);
        ASSERT_FALSE(key.empty());
        ASSERT_EQ(Put(key, "snapshot-budget"), ErrorCode::OK);
        ASSERT_TRUE(WaitStandbyCaughtUp(partition));
        const auto batch = DurableBatchId(partition);
        ASSERT_TRUE(batch);
        EXPECT_TRUE(EtcdGet(LatestKey(partition)).empty());
        partitions.push_back(partition);
        triggers.push_back({cvm::PartitionSnapshotByteTriggerKey(cluster().ns(), partition),
                            std::to_string(*batch)});
    }
    ASSERT_EQ(partitions.size(), 3u);

    const auto directory = SnapshotDirectory();
    const auto available = directory.parent_path() / "available";
    std::filesystem::rename(directory, available);
    {
        std::ofstream blocked(directory);
        ASSERT_TRUE(blocked.good());
    }
    ST_ASSERT_OK(EtcdHelper::TxnCompareAndPut({}, triggers));
    std::vector<std::pair<cvm::PartitionSnapshotJob, std::string>> jobs;
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] {
            jobs = LoadSnapshotJobs();
            return jobs.size() >= 2;
        }, 20000));
    ASSERT_EQ(jobs.size(), 2u);
    EXPECT_NE(jobs[0].first.executor_id, jobs[1].first.executor_id);
    EXPECT_NE(jobs[0].first.partition_id, jobs[1].first.partition_id);
    for (const auto& part : partitions) {
        EXPECT_TRUE(EtcdGet(LatestKey(part)).empty());
    }
    ASSERT_TRUE(std::filesystem::remove(directory));
    std::filesystem::rename(available, directory);
    for (const auto& part : partitions) {
        ASSERT_TRUE(cluster().WaitForExpectedResult(
            [&] {
                const auto snapshot = ha::DecodeBatchOpLogSnapshotDescriptor(
                    EtcdGet(LatestKey(part)));
                return snapshot && snapshot->last_included_batch_id > 0 &&
                       SnapshotJobIsRetired(part);
            }, 90000));
    }
}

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

    const bool retention_recovers = GetParam() == SnapshotBaseline::PeerRetentionRecovers;
    const bool retention_unavailable = retention_recovers ||
        GetParam() == SnapshotBaseline::PeerRetentionUnavailable;
    std::vector<std::filesystem::path> offline_disks;
    if (retention_unavailable) {
        ASSERT_NO_FATAL_FAILURE(HidePeerDisks(victim, offline_disks));
    }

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
                (!retention_unavailable && EtcdGet(floor_key) !=
                    std::to_string(first->last_included_batch_id))) {
                return false;
            }
            latest_batch = latest->last_included_batch_id;
            return SnapshotJobIsRetired(partition_id);
        },
        90000, 500))
        << DescribePartition(partition_id);
    if (retention_unavailable) {
        EXPECT_TRUE(EtcdGet(floor_key).empty());
        EXPECT_FALSE(EtcdGet(first_batch).empty());
        EXPECT_TRUE(cluster().MasterLogContains(victim,
            "event=partition_snapshot_retention_deferred partition_id=0 reason=no_peer_copy"));
        if (retention_recovers) {
            ASSERT_NO_FATAL_FAILURE(RestorePeerDisks(offline_disks));
            const auto final_key = NewKeyOnPartition(partition_id);
            ASSERT_FALSE(final_key.empty());
            ASSERT_EQ(Put(final_key, "after-peer-disks-return"), ErrorCode::OK);
            const auto previous = ha::DecodeBatchOpLogSnapshotDescriptor(latest_raw);
            ASSERT_TRUE(previous);
            std::string retained_manifest;
            ASSERT_TRUE(cluster().WaitForExpectedResult([&] {
                const auto final = ha::DecodeBatchOpLogSnapshotDescriptor(EtcdGet(latest_key));
                if (!final || final->last_included_batch_id <= latest_batch ||
                    EtcdGet(fallback_key) != latest_raw ||
                    EtcdGet(floor_key) != std::to_string(latest_batch) ||
                    !SnapshotJobIsRetired(partition_id)) return false;
                retained_manifest = final->manifest_key;
                return true;
            }, 90000, 500)) << DescribePartition(partition_id);
            const auto has_pair = [&](const auto& disk) {
                return std::filesystem::is_regular_file(disk / retained_manifest) &&
                       std::filesystem::is_regular_file(disk / previous->manifest_key);
            };
            EXPECT_TRUE(has_pair(SnapshotDisk(victim)));
            EXPECT_TRUE(std::any_of(offline_disks.begin(), offline_disks.end(), has_pair));
            const auto after = LoadPartition(partition_id);
            ASSERT_TRUE(after);
            EXPECT_EQ(after->primary_id, before->primary_id);
            EXPECT_EQ(after->epoch, before->epoch);
            EXPECT_EQ(after->cold_epoch, before->cold_epoch);
            EXPECT_TRUE(WaitGetEquals(first_key, "baseline"));
            EXPECT_TRUE(WaitGetEquals(suffix_key, "after-baseline"));
            EXPECT_TRUE(WaitGetEquals(final_key, "after-peer-disks-return"));
            return;
        }
        cluster().KillMaster(victim);
        ASSERT_TRUE(cluster().WaitForExpectedResult([&] {
            const auto assignment = LoadPartition(partition_id);
            return assignment && assignment->primary_id != before->primary_id &&
                   assignment->state == static_cast<int32_t>(cvm::PartitionState::kStable);
        }, kDefaultWaitMs)) << DescribePartition(partition_id);
        const auto after = LoadPartition(partition_id);
        ASSERT_TRUE(after);
        EXPECT_EQ(after->cold_epoch, before->cold_epoch);
        EXPECT_TRUE(WaitGetEquals(first_key, "baseline"));
        EXPECT_TRUE(WaitGetEquals(suffix_key, "after-baseline"));
        return;
    }
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] {
            (void)EtcdGet(first_batch, &found);
            return !found;
        },
        240000, 1000))
        << "committed compaction floor was not pruned";
    (void)EtcdGet(BuildBatchRecordKey(ns, latest_batch, source), &found);
    ASSERT_TRUE(found) << "pruning removed the suffix required by fallback";

    if (GetParam() == SnapshotBaseline::PeerRotationBlockedAfterPruning) {
        const auto floor_before = EtcdGet(floor_key);
        ASSERT_EQ(floor_before, std::to_string(first->last_included_batch_id));
        ASSERT_NO_FATAL_FAILURE(HidePeerDisks(victim, offline_disks));
        const auto during_key = NewKeyOnPartition(partition_id);
        ASSERT_FALSE(during_key.empty());
        ASSERT_EQ(Put(during_key, "durable-during-peer-disk-outage"), ErrorCode::OK);
        ASSERT_TRUE(cluster().WaitForExpectedResult([&] {
            return cluster().MasterLogContains(victim,
                "event=partition_snapshot_publish_deferred partition_id=0 reason=peer_stage_failed") &&
                cluster().MasterLogContains(victim, "Partition snapshot job exhausted, partition_id=0");
        }, 90000, 500)) << DescribePartition(partition_id);
        EXPECT_GT(DurableBatchId(partition_id).value_or(0), latest_batch);
        EXPECT_EQ(EtcdGet(latest_key), latest_raw);
        EXPECT_EQ(EtcdGet(fallback_key), first_raw);
        EXPECT_EQ(EtcdGet(floor_key), floor_before);

        ASSERT_NO_FATAL_FAILURE(RestorePeerDisks(offline_disks));
        std::string next_manifest;
        ASSERT_TRUE(cluster().WaitForExpectedResult([&] {
            const auto next = ha::DecodeBatchOpLogSnapshotDescriptor(EtcdGet(latest_key));
            if (!next || next->last_included_batch_id <= latest_batch ||
                EtcdGet(fallback_key) != latest_raw ||
                EtcdGet(floor_key) != std::to_string(latest_batch) ||
                !SnapshotJobIsRetired(partition_id)) return false;
            next_manifest = next->manifest_key;
            return true;
        }, 120000, 500)) << DescribePartition(partition_id);
        EXPECT_TRUE(std::any_of(offline_disks.begin(), offline_disks.end(), [&](const auto& disk) {
            return std::filesystem::is_regular_file(disk / next_manifest);
        }));
        const auto after = LoadPartition(partition_id);
        ASSERT_TRUE(after);
        EXPECT_EQ(after->primary_id, before->primary_id);
        EXPECT_EQ(after->epoch, before->epoch);
        EXPECT_EQ(after->cold_epoch, before->cold_epoch);
        EXPECT_TRUE(WaitGetEquals(first_key, "baseline"));
        EXPECT_TRUE(WaitGetEquals(suffix_key, "after-baseline"));
        EXPECT_TRUE(WaitGetEquals(during_key, "durable-during-peer-disk-outage"));
        return;
    }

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
    auto expected_epoch = before->epoch + 1;
    auto expected_cold_epoch = before->cold_epoch;
    std::string cold_key;
    int receiver = -1;
    int snapshot_peer = -1;
    std::string expected_snapshot;
    if (UsesIndependentDisks()) {
        const auto latest = ha::DecodeBatchOpLogSnapshotDescriptor(latest_raw);
        ASSERT_TRUE(latest);
        ASSERT_TRUE(std::filesystem::is_regular_file(SnapshotDisk(victim) / latest->manifest_key));
        for (uint32_t index = 0; index < cluster().MasterCount(); ++index) {
            if (index == static_cast<uint32_t>(victim)) continue;
            const auto disk = SnapshotDisk(index);
            if (std::filesystem::is_regular_file(disk / latest->manifest_key)) {
                ASSERT_EQ(snapshot_peer, -1);
                snapshot_peer = index;
                ASSERT_TRUE(std::filesystem::is_regular_file(disk / first->manifest_key));
            } else {
                ASSERT_EQ(receiver, -1);
                receiver = index;
                EXPECT_FALSE(std::filesystem::exists(disk / first->manifest_key));
            }
        }
        ASSERT_GE(receiver, 0);
        ASSERT_GE(snapshot_peer, 0);
        expected_snapshot = latest->snapshot_id;
        if (GetParam() == SnapshotBaseline::PeerFallback) {
            const auto manifest = SnapshotDisk(snapshot_peer) / latest->manifest_key;
            auto corrupted = manifest;
            corrupted += ".unavailable";
            std::filesystem::rename(manifest, corrupted);
            expected_snapshot = first->snapshot_id;
        } else if (GetParam() == SnapshotBaseline::PeerCorruptChunk) {
            const auto disk = SnapshotDisk(snapshot_peer);
            std::string manifest_bytes;
            LocalFileSnapshotObjectStore store(disk.string());
            ASSERT_TRUE(store.DownloadString(latest->manifest_key, manifest_bytes));
            const auto manifest = ha::DecodeBatchOpLogSnapshotManifest(manifest_bytes);
            ASSERT_TRUE(manifest);
            ASSERT_FALSE(manifest->object_chunks.empty());
            const auto path = disk / manifest->object_chunks.front().key;
            const auto size = std::filesystem::file_size(path);
            ASSERT_EQ(size, manifest->object_chunks.front().stored_size);
            std::fstream chunk(path, std::ios::binary | std::ios::in | std::ios::out);
            char byte = 0;
            ASSERT_TRUE(chunk.get(byte));
            chunk.seekp(0);
            ASSERT_TRUE(chunk.put(static_cast<char>(byte ^ 1)));
            chunk.close();
            ASSERT_TRUE(chunk.good());
            EXPECT_EQ(std::filesystem::file_size(path), size);
            EXPECT_EQ(EtcdGet(latest_key), latest_raw);
            expected_snapshot = first->snapshot_id;
        }
    }
    if (GetParam() == SnapshotBaseline::InvalidDescriptor) {
        ASSERT_EQ(EtcdHelper::TxnCompareAndPut(
                      {{latest_key, EtcdHelper::TxnCompareKind::kValueEquals,
                        latest_raw}},
                      {{latest_key, "invalid snapshot descriptor"}}),
                  ErrorCode::OK);
    } else if (GetParam() == SnapshotBaseline::MissingManifest) {
        // TC-F14. Keep both pointers readable and damage only the physical
        // latest manifest, forcing the actual snapshot download to fail.
        const auto latest = ha::DecodeBatchOpLogSnapshotDescriptor(latest_raw);
        ASSERT_TRUE(latest);
        const auto newest_manifest = SnapshotDirectory() / latest->manifest_key;
        const auto fallback_manifest = SnapshotDirectory() / first->manifest_key;
        ASSERT_NE(newest_manifest, fallback_manifest);
        ASSERT_TRUE(std::filesystem::is_regular_file(newest_manifest));
        ASSERT_TRUE(std::filesystem::is_regular_file(fallback_manifest));
        auto hidden = newest_manifest;
        hidden += ".unavailable";
        std::filesystem::rename(newest_manifest, hidden);
        EXPECT_EQ(EtcdGet(latest_key), latest_raw);
        EXPECT_EQ(EtcdGet(fallback_key), first_raw);
    } else if (GetParam() == SnapshotBaseline::ColdCursor) {
        // TC-D14. Leave earlier artifacts and descriptors in place and
        // install a cold baseline past both before crashing the owner.
        const auto cursor_key = BuildDurablePrefixKey(ns, source);
        DurablePrefix decoded;
        cvm::PartitionAssign cold;
        ErrorCode reset_error = ErrorCode::STALE_ROUTE;
        // Other partitions can update the shared route table during the CAS.
        // Refresh the inputs on conflict while fencing the original owner epoch.
        ASSERT_TRUE(cluster().WaitForExpectedResult(
            [&] {
                const auto members = LoadMasters();
                const auto current = LoadPartition(partition_id);
                if (members.size() != 3 || !current ||
                    current->primary_id != before->primary_id ||
                    current->epoch != before->epoch ||
                    current->state !=
                        static_cast<int32_t>(cvm::PartitionState::kStable)) {
                    return false;
                }
                const auto cursor = EtcdGet(cursor_key);
                if (!DecodeDurablePrefix(cursor, &decoded) ||
                    decoded.batch_id <= latest_batch) {
                    return false;
                }
                const cvm::CvmWriteFence fence{members.front().master_id,
                                               members.front().create_revision};
                reset_error = cvm::EtcdViewStore::CASSwitchPartitionOwner(
                    ns, *current, current->primary_id,
                    cvm::PartitionState::kMigrating, {}, cold, nullptr, fence,
                    {}, true, &cursor);
                return reset_error != ErrorCode::STALE_ROUTE;
            },
            kDefaultWaitMs)) << DescribePartition(partition_id)
                             << ", cold reset: " << toString(reset_error);
        ST_ASSERT_OK(reset_error);
        ASSERT_TRUE(WaitPrimaryIs(partition_id, before->primary_id))
            << DescribePartition(partition_id);
        expected_epoch = cold.epoch + 1;
        expected_cold_epoch = cold.cold_epoch;
        EXPECT_EQ(EtcdGet(latest_key), latest_raw);
        EXPECT_EQ(EtcdGet(fallback_key), first_raw);
        cold_key = NewKeyOnPartition(partition_id);
        ASSERT_FALSE(cold_key.empty());
        ASSERT_EQ(Put(cold_key, "new-generation"), ErrorCode::OK);
        ASSERT_TRUE(cluster().WaitForExpectedResult(
            [&] { return DurableBatchId(partition_id).value_or(0) > decoded.batch_id; },
            kDefaultWaitMs));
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
    if (UsesIndependentDisks()) {
        ASSERT_EQ(after->primary_id, MasterId(receiver));
        EXPECT_TRUE(cluster().IsMasterAlive(snapshot_peer));
        EXPECT_TRUE(cluster().MasterLogContains(receiver,
            "event=partition_snapshot_pulled namespace=" + ns + " stream=" + source +
            " peer=" + MasterId(snapshot_peer) + " snapshot_id=" + expected_snapshot));
    }
    EXPECT_EQ(after->epoch, expected_epoch);
    EXPECT_EQ(after->cold_epoch, expected_cold_epoch);
    if (cold_key.empty()) {
        EXPECT_TRUE(WaitGetEquals(first_key, "baseline"));
        EXPECT_TRUE(WaitGetEquals(suffix_key, "after-baseline"));
        EXPECT_TRUE(WaitGetEquals(tail_key, "after-latest"));
    } else {
        ASSERT_TRUE(WaitGetEquals(cold_key, "new-generation"));
        EXPECT_EQ(Exists(first_key), ErrorCode::OBJECT_NOT_FOUND);
        EXPECT_EQ(Exists(suffix_key), ErrorCode::OBJECT_NOT_FOUND);
        EXPECT_EQ(Exists(tail_key), ErrorCode::OBJECT_NOT_FOUND);
    }
    if (GetParam() == SnapshotBaseline::PeerLatest) {
        const auto fresh = NewKeyOnPartition(partition_id);
        ASSERT_FALSE(fresh.empty());
        const auto store = AddWriteStore("default", after->primary_id);
        ASSERT_TRUE(store) << clientError();
        const auto durable_before = DurableBatchId(partition_id);
        ASSERT_TRUE(durable_before);
        ASSERT_TRUE(cluster().WaitForExpectedResult(
            [&] { return PutOnSegment(fresh, "after-peer-takeover",
                                      store->segment) == ErrorCode::OK; },
            kDefaultWaitMs, 500));
        EXPECT_TRUE(WaitGetEquals(fresh, "after-peer-takeover"));
        EXPECT_TRUE(cluster().WaitForExpectedResult(
            [&] { return DurableBatchId(partition_id) > durable_before; },
            kDefaultWaitMs));
    }
    EXPECT_EQ(hold_snapshot.Release(), ErrorCode::OK);
}

INSTANTIATE_TEST_SUITE_P(SnapshotBaselines, SubmasterSnapshotRecoveryTest,
                         ::testing::Values(SnapshotBaseline::Latest,
                                           SnapshotBaseline::InvalidDescriptor,
                                           SnapshotBaseline::MissingManifest,
                                           SnapshotBaseline::ColdCursor,
                                           SnapshotBaseline::PeerLatest,
                                           SnapshotBaseline::PeerFallback,
                                           SnapshotBaseline::PeerCorruptChunk,
                                           SnapshotBaseline::PeerRetentionUnavailable,
                                           SnapshotBaseline::PeerRetentionRecovers,
                                           SnapshotBaseline::PeerRotationBlockedAfterPruning),
                         [](const ::testing::TestParamInfo<SnapshotBaseline>& info) {
                             switch (info.param) {
                                 case SnapshotBaseline::Latest: return "Latest";
                                 case SnapshotBaseline::InvalidDescriptor:
                                     return "FallbackAfterInvalidDescriptor";
                                 case SnapshotBaseline::MissingManifest:
                                     return "FallbackAfterMissingManifest";
                                 case SnapshotBaseline::ColdCursor:
                                     return "ColdCursorRejectsEarlierSnapshots";
                                 case SnapshotBaseline::PeerLatest:
                                     return "IndependentDisksPullLatestAfterPublisherCrash";
                                 case SnapshotBaseline::PeerFallback:
                                     return "IndependentDisksPullFallbackAfterPublisherCrash";
                                 case SnapshotBaseline::PeerCorruptChunk:
                                     return "IndependentDisksRejectCorruptPeerChunk";
                                 case SnapshotBaseline::PeerRetentionUnavailable:
                                     return "PeerDisksUnavailablePreservesOpLog";
                                 case SnapshotBaseline::PeerRetentionRecovers:
                                     return "PeerDiskRecoveryResumesRetentionAndPruning";
                                 case SnapshotBaseline::PeerRotationBlockedAfterPruning:
                                     return "PeerOutageAfterPruningPreservesPublishedPair";
                             }
                             return "Unknown";
                         });

}  // namespace st
}  // namespace mooncake
