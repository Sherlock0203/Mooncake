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

// ST cases of request routing in the multi-submaster layout: a key is served
// by the primary of its partition, clients discover the primaries from etcd
// and a master that receives a request for a partition it does not own
// forwards it to the owner instead of answering SLOT_NOT_OWNED.

#include <algorithm>
#include <atomic>
#include <filesystem>
#include <fstream>
#include <future>
#include <map>
#include <set>
#include <string>
#include <vector>

#include <glog/logging.h>

#include "cluster/test_port_allocator.h"
#include "cluster/test_failpoint.h"
#include "cvm/cvm_types.h"
#include "cvm/cvm_keys.h"
#include "cvm/etcd_view_store.h"
#include "cvm/inter_master_rpc.h"
#include "cvm/partition_hash.h"
#include "etcd_helper.h"
#include "ha/oplog/oplog_batch_codec.h"
#include "ha/oplog/oplog_batch_types.h"
#include "master_client.h"
#include "submaster/submaster_test_base.h"
#include "tenant/quota_policy_store.h"
#include "vsegment/partition_quota_planner.h"

namespace mooncake {
namespace st {
namespace {

class SubmasterRoutingTest : public SubmasterTestBase {};

class SubmasterVSegmentRoutingTest : public SubmasterTestBase {
   protected:
    int GetTestCaseTimeoutSecs() const override { return 420; }
};

class SubmasterMutationRoutingTest : public SubmasterTestBase {
   protected:
    int GetTestCaseTimeoutSecs() const override { return 420; }
};

class SubmasterTenantRoutingTest : public SubmasterMutationRoutingTest {
   protected:
    void ConfigureCluster(SubmasterClusterOptions& opts) override {
        const auto partition = PartitionOf(kSharedKey);
        for (int i = 0; i < 20000; ++i) {
            const auto candidate = "tenant-" + std::to_string(i);
            if (cvm::KeyToPartitionId(TenantId(candidate), kSharedKey) ==
                partition) {
                tenant_ = candidate;
                break;
            }
        }
        ASSERT_FALSE(tenant_.empty());
        std::filesystem::create_directories(GetTestCaseDataDir());
        const auto file = GetTestCaseDataDir() + "/tenant-quotas.yaml";
        TenantQuotaPolicySnapshot policy;
        policy.tenant_quotas = {{"default", 64 * 1024 * 1024},
                                {tenant_, 64 * 1024 * 1024}};
        std::ofstream output(file);
        output << FormatTenantQuotaPolicyYaml(policy);
        ASSERT_TRUE(output.good());
        opts.masterFlags["enable_multi_tenants"] = "true";
        opts.masterFlags["tenant_quota_connector_uri"] = file;
    }

    static constexpr char kSharedKey[] = "tenant-collision-key";
    std::string tenant_;
};

class SubmasterColdAllocationTest : public SubmasterMutationRoutingTest {
   protected:
    void ConfigureCluster(SubmasterClusterOptions& opts) override {
        opts.masterFlags["put_start_discard_timeout_sec"] = "2";
        opts.masterFlags["put_start_release_timeout_sec"] = "12";
    }
};

class SubmasterAllocationWatchRecoveryTest : public SubmasterColdAllocationTest {
   protected:
    void ConfigureCluster(SubmasterClusterOptions& opts) override {
        SubmasterColdAllocationTest::ConfigureCluster(opts);
        opts.startClusterInSetUp = false;
        opts.masterEnvs.resize(opts.numMasters);
        opts.masterEnvs[0]["MOONCAKE_TEST_FAILPOINT_DIR"] = GetTestCaseDataDir();
        fast_reconcile_ = std::make_unique<TestFailpoint>(
            GetTestCaseDataDir(), "cvm_test_fast_assignment_reconcile");
        ASSERT_TRUE(fast_reconcile_->Arm());
    }

   private:
    std::unique_ptr<TestFailpoint> fast_reconcile_;
};

class SubmasterMemoryTransferTest : public SubmasterMutationRoutingTest {
   protected:
    void ConfigureCluster(SubmasterClusterOptions& opts) override {
        opts.masterFlags["root_fs_dir"] = "";
    }
};

std::string ReadBytes(RealClient& client, const std::string& key) {
    const auto buffer = client.get_buffer(key);
    if (!buffer || !buffer->ptr()) return {};
    return std::string(static_cast<const char*>(buffer->ptr()), buffer->size());
}

uint32_t ReferencePartition(std::string_view bytes) {
    uint32_t crc = UINT32_MAX;
    for (const unsigned char byte : bytes) {
        crc ^= byte;
        for (int bit = 0; bit < 8; ++bit) {
            crc = (crc >> 1) ^ ((crc & 1) ? 0x82f63b78u : 0u);
        }
    }
    return (~crc) % cvm::kPartitionCount;
}

}  // namespace

// A key is hashed to a partition, the partition is owned by one member and
// both the write and the read of the key are served by that layout.
TEST_F(SubmasterRoutingTest, KeyIsServedByThePrimaryOfItsPartition) {
    ASSERT_TRUE(EnsureClient()) << clientError();
    const auto route = LoadRoute();
    ASSERT_TRUE(route.has_value());
    ASSERT_EQ(route->entries.size(), cvm::kPartitionCount);

    std::set<std::string> owners;
    for (int i = 0; i < 16; ++i) {
        const std::string key = NewKey();
        const std::string value = "v-" + std::to_string(i);
        const uint32_t partition_id = PartitionOf(key);
        ASSERT_LT(partition_id, route->entries.size());
        const auto &entry = route->entries[partition_id];
        EXPECT_EQ(entry.partition_id, partition_id);
        EXPECT_EQ(entry.state,
                  static_cast<int32_t>(cvm::PartitionState::kStable));
        owners.insert(entry.owner_id);

        ASSERT_EQ(Put(key, value), ErrorCode::OK) << key;
        const auto got = Get(key);
        ASSERT_TRUE(got.has_value())
            << key << " is not readable through the layout";
        EXPECT_EQ(*got, value);
    }
    // 16 keys spread over 1024 partitions hit more than one owner.
    EXPECT_GE(owners.size(), 2u);
}

// The submaster entry ("etcd://host:port") makes a client resolve every
// primary from etcd instead of a single leader view.
TEST_F(SubmasterRoutingTest, ClientDiscoversEveryPrimaryFromEtcd) {
    MasterClient client(generate_uuid());
    ST_ASSERT_OK(
        client.LoadRoutingFromEtcd(cluster().EtcdEndpoints(), cluster().ns()));

    const auto primaries = client.GetSubmasterAddresses();
    std::set<std::string> expected;
    for (uint32_t i = 0; i < cluster().MasterCount(); ++i) {
        expected.insert(cluster().master(i).id);
    }
    EXPECT_EQ(std::set<std::string>(primaries.begin(), primaries.end()),
              expected);
    EXPECT_EQ(client.RoutingNamespace(), cluster().ns());
}

// A MasterClient without a loaded routing table always talks to the master it
// is connected to. Sent to a member that does not own the partition, the read
// is forwarded to the owner on the first hop and answered with the replicas
// of the object.
TEST_F(SubmasterRoutingTest, NonOwnerForwardsReadsToTheOwner) {
    ASSERT_TRUE(EnsureClient()) << clientError();
    const std::string key = NewKey("forwarded");
    const std::string value = "forward-me";
    ASSERT_EQ(Put(key, value), ErrorCode::OK);

    const int owner = PrimaryIndexOf(PartitionOf(key));
    ASSERT_GE(owner, 0);
    const int other = (owner + 1) % static_cast<int>(cluster().MasterCount());
    const auto assign = LoadPartition(PartitionOf(key));
    ASSERT_TRUE(assign.has_value());
    ASSERT_NE(assign->primary_id, cluster().master(other).id);

    MasterClient non_owner(generate_uuid());
    ST_ASSERT_OK(non_owner.Connect(cluster().master(other).id));
    EXPECT_EQ(non_owner.RouteRevision(), 0)
        << "the routing table must stay unloaded, otherwise the client would "
           "pick the owner itself and nothing would be forwarded";

    const auto forwarded = non_owner.GetReplicaList(key);
    ASSERT_TRUE(forwarded.has_value())
        << "non-owner " << cluster().master(other).id << " answered "
        << toString(forwarded.error());
    EXPECT_FALSE(forwarded->replicas.empty());

    // The answer is the one of the owner, not a local (empty) lookup.
    MasterClient owner_client(generate_uuid());
    ST_ASSERT_OK(owner_client.Connect(cluster().master(owner).id));
    const auto owned = owner_client.GetReplicaList(key);
    ASSERT_TRUE(owned.has_value()) << toString(owned.error());
    const auto find_memory = [](const auto& replicas) {
        return std::find_if(replicas.begin(), replicas.end(),
                            [](const auto& r) { return r.is_memory_replica(); });
    };
    const auto from_owner = find_memory(owned->replicas);
    const auto from_peer = find_memory(forwarded->replicas);
    ASSERT_NE(from_owner, owned->replicas.end());
    ASSERT_NE(from_peer, forwarded->replicas.end());
    EXPECT_EQ(from_owner->id, from_peer->id);
    EXPECT_EQ(from_owner->status, from_peer->status);
    const auto& direct = from_owner->get_memory_descriptor().buffer_descriptor;
    const auto& remote = from_peer->get_memory_descriptor().buffer_descriptor;
    EXPECT_EQ(direct.buffer_address_, remote.buffer_address_);
    EXPECT_EQ(direct.size_, remote.size_);
    EXPECT_EQ(direct.transport_endpoint_, remote.transport_endpoint_);
}

// TC-F02. A collision in the partition hash must not merge tenant metadata,
// and tenant-scoped mutations must survive replay on a different owner.
TEST_F(SubmasterTenantRoutingTest, SameNameInTwoTenantsSurvivesTakeover) {
    const std::string shared_key = kSharedKey;
    const auto partition = PartitionOf(shared_key);
    const auto before = LoadPartition(partition);
    ASSERT_TRUE(before);
    ASSERT_FALSE(before->standby_ids.empty());
    const auto other_key = NewKey("different-partition-and-length");
    ASSERT_NE(cvm::KeyToPartitionId(TenantId(tenant_), other_key),
              PartitionOf(other_key));
    // Tenant quotas depend on local capacity. Give each master its own
    // backing range so independent allocators never share the same memory.
    std::vector<WriteStore> stores;
    for (uint32_t index = 0; index < cluster().MasterCount(); ++index) {
        auto store = AddWriteStore("default", MasterId(index));
        ASSERT_TRUE(store) << clientError();
        stores.push_back(std::move(*store));
    }
    const auto default_client = CreateClientWithStore("default", {}, false);
    ASSERT_TRUE(default_client) << clientError();
    const auto private_client = CreateClientWithStore(tenant_, {}, false);
    ASSERT_TRUE(private_client) << clientError();

    const std::string default_value = "original-default";
    const std::string private_value = "alternate-tenant-value";
    for (const auto& key : {shared_key, other_key}) {
        ASSERT_EQ(default_client->put(key, std::span<const char>(default_value)),
                  0) << key;
        ASSERT_EQ(private_client->put(key, std::span<const char>(private_value)),
                  0) << key;
        EXPECT_EQ(ReadBytes(*default_client, key), default_value) << key;
        EXPECT_EQ(ReadBytes(*private_client, key), private_value) << key;
    }
    MasterClient primary(generate_uuid());
    ST_ASSERT_OK(primary.LoadRoutingFromEtcd(cluster().EtcdEndpoints(),
                                             cluster().ns()));
    ASSERT_TRUE(WaitStandbyCaughtUp(partition));
    const auto before_remove = DurableBatchId(partition);
    auto removed = primary.BatchRemove({shared_key, other_key}, true);
    ASSERT_EQ(removed.size(), 2u);
    ASSERT_TRUE(removed[0]);
    ASSERT_TRUE(removed[1]);
    EXPECT_EQ(default_client->isExist(shared_key), 0);
    EXPECT_EQ(default_client->isExist(other_key), 0);
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] { return DurableBatchId(partition) > before_remove; },
        kDefaultWaitMs));
    ASSERT_TRUE(WaitStandbyCaughtUp(partition));
    const int victim = MasterIndexOf(before->primary_id);
    ASSERT_GE(victim, 0);
    cluster().KillMaster(victim);
    ASSERT_TRUE(WaitPrimaryIs(partition, before->standby_ids.front()));
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] {
            return default_client->isExist(shared_key) == 0 &&
                   default_client->isExist(other_key) == 0 &&
                   ReadBytes(*private_client, shared_key) == private_value &&
                   ReadBytes(*private_client, other_key) == private_value;
        }, kDefaultWaitMs));
}

// TC-F05 and TC-F21's delayed token check. Send actual allocation RPCs to a
// third member, keeping its allocator alive while the partition owner changes.
TEST_F(SubmasterMutationRoutingTest, RemoteAllocationUsesCurrentEpochAndToken) {
    const auto store = AddWriteStore();
    ASSERT_TRUE(store) << clientError();
    const auto key = NewKey();
    const auto partition = PartitionOf(key);
    const auto before = LoadPartition(partition);
    ASSERT_TRUE(before);
    ASSERT_FALSE(before->standby_ids.empty());
    const auto target = before->standby_ids.front();
    const auto members = LoadMasters();
    const auto peer = std::find_if(members.begin(), members.end(),
                                   [&](const auto& member) {
        return member.master_id != before->primary_id && member.master_id != target;
    });
    ASSERT_NE(peer, members.end());
    cvm::InterMasterRpcClient rpc;
    rpc.UpdateMembers(members);
    const auto allocate = [&](uint64_t token, uint64_t epoch) {
        return rpc.AllocateReplicas(peer->master_id, "default", key, 4096, 1,
                                    {store->segment}, token, epoch);
    };
    const auto initial = allocate(100, before->epoch);
    ASSERT_TRUE(initial) << toString(initial.error());
    ASSERT_EQ(initial->size(), 1u);
    ASSERT_TRUE(initial->front().is_memory_replica());
    const auto rejected = allocate(101, 0);
    ASSERT_FALSE(rejected);
    EXPECT_EQ(rejected.error(), ErrorCode::STALE_ROUTE);
    const int victim = MasterIndexOf(before->primary_id);
    ASSERT_GE(victim, 0);
    cluster().KillMaster(victim);
    ASSERT_TRUE(WaitPrimaryIs(partition, target)) << DescribePartition(partition);
    const auto after = LoadPartition(partition);
    ASSERT_TRUE(after);
    EXPECT_EQ(after->epoch, before->epoch + 1);
    EXPECT_EQ(after->cold_epoch, before->cold_epoch);
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] {
            const auto old = allocate(102, before->epoch);
            return !old && old.error() == ErrorCode::STALE_ROUTE;
        }, kDefaultWaitMs));
    const auto current = allocate(103, after->epoch);
    ASSERT_TRUE(current) << toString(current.error());
    const auto late_free = rpc.FreeReplicas(peer->master_id, "default", key, 100);
    ASSERT_TRUE(late_free);
    EXPECT_FALSE(*late_free);
    const auto free = rpc.FreeReplicas(peer->master_id, "default", key, 103);
    ASSERT_TRUE(free);
    EXPECT_TRUE(*free);
}

// RT-09. The public write reaches the partition owner while the only mounted
// segment belongs to another member. Removal must release the remote handle.
TEST_F(SubmasterMutationRoutingTest, OrdinaryRemoveReleasesRemoteAllocation) {
    const auto layout = LoadPartitions();
    const auto allocator = MasterId(0);
    const auto owner = std::find_if(layout.begin(), layout.end(), [&](const auto& p) {
        return p.primary_id != allocator;
    });
    ASSERT_NE(owner, layout.end());
    const auto partition = owner->partition_id;
    const auto key = NewKeyOnPartition(partition);
    ASSERT_FALSE(key.empty());
    const auto store = AddWriteStore("default", allocator);
    ASSERT_TRUE(store) << clientError();
    const auto writer = CreateClientWithStore("default", {}, false);
    ASSERT_TRUE(writer) << clientError();
    ReplicateConfig config;
    config.preferred_segments = {store->segment};
    const std::string payload = "remote-allocator-data";
    ASSERT_EQ(writer->put(key, {payload.data(), payload.size()}, config), 0);
    ASSERT_TRUE(WaitStandbyCaughtUp(partition));
    const auto durable = DurableBatchId(partition);
    ASSERT_TRUE(durable);

    MasterClient metadata(generate_uuid());
    ST_ASSERT_OK(metadata.Connect(owner->primary_id));
    const auto replicas = metadata.GetReplicaList(key);
    ASSERT_TRUE(replicas);
    const auto memory = std::find_if(replicas->replicas.begin(), replicas->replicas.end(),
                                     [](const auto& replica) { return replica.is_memory_replica(); });
    ASSERT_NE(memory, replicas->replicas.end());
    EXPECT_NE(memory->get_memory_descriptor().buffer_descriptor.buffer_address_, 0u);
    EXPECT_EQ(ReadBytes(*store->client, key), payload);
    const auto scoped_key = TenantId("default").MakeScopedKey(key);
    EXPECT_TRUE(cluster().MasterLogContains(
        0, "InterMasterAllocateReplicas: allocated 1 replica(s) for scoped_key=" + scoped_key));

    const auto removed = metadata.Remove(key, true);
    ASSERT_TRUE(removed) << toString(removed.error());
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] { return DurableBatchId(partition) > durable; }, kDefaultWaitMs));
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] {
            return cluster().MasterLogContains(
                0, "InterMasterFreeReplicas: freed 1 replica(s) for scoped_key=" + scoped_key);
        }, kDefaultWaitMs));
    EXPECT_EQ(writer->isExist(key), 0);
}

// TC-F17/TC-F21. Use the real cold-epoch CAS and observe reclamation on the
// remote allocator. The old token must leave the new reservation intact.
TEST_F(SubmasterColdAllocationTest, ColdAllocationReclaimsAfterGrace) {
    ASSERT_TRUE(EnsureClient()) << clientError();
    const auto key = NewKey("remote-allocation");
    const auto partition = PartitionOf(key);
    const auto control = NewKeyOnPartition(partition);
    ASSERT_FALSE(control.empty());
    ASSERT_EQ(Put(control, "before-cold-reset"), ErrorCode::OK);
    ASSERT_TRUE(WaitStandbyCaughtUp(partition));
    const auto before = LoadPartition(partition);
    ASSERT_TRUE(before);
    const int owner = MasterIndexOf(before->primary_id);
    ASSERT_GE(owner, 0);
    const uint32_t allocator = (owner + 1) % cluster().MasterCount();
    const auto store = AddWriteStore("default", MasterId(allocator));
    ASSERT_TRUE(store) << clientError();
    cvm::InterMasterRpcClient rpc;
    const auto members = LoadMasters();
    ASSERT_EQ(members.size(), 3u);
    rpc.UpdateMembers(members);
    const auto allocate = [&](uint64_t token, uint64_t epoch) {
        return rpc.AllocateReplicas(MasterId(allocator), "default", key, 4096, 1,
                                    {store->segment}, token, epoch);
    };
    const auto old = allocate(100, before->epoch);
    ASSERT_TRUE(old) << toString(old.error());
    ASSERT_EQ(old->size(), 1u);
    ASSERT_TRUE(old->front().is_memory_replica());
    const auto old_address =
        old->front().get_memory_descriptor().buffer_descriptor.buffer_address_;
    const auto cursor = EtcdGet(BuildDurablePrefixKey(cluster().ns(),
                                                  PartitionOpLogSourceId(partition)));
    ASSERT_FALSE(cursor.empty());
    const cvm::CvmWriteFence fence{members.front().master_id,
                                   members.front().create_revision};
    cvm::PartitionAssign reset;
    const auto started = std::chrono::steady_clock::now();
    ST_ASSERT_OK(cvm::EtcdViewStore::CASSwitchPartitionOwner(
        cluster().ns(), *before, before->primary_id, cvm::PartitionState::kMigrating,
        {}, reset, nullptr, fence, {}, true, &cursor));
    ASSERT_EQ(reset.cold_epoch, before->epoch + 1);
    const auto reclaim = "cold_cache_allocation_reclaim partition_id=" +
                         std::to_string(partition) + " cold_epoch=" +
                         std::to_string(reset.cold_epoch);
    std::optional<uintptr_t> replacement_address;
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] {
            const auto next = allocate(101, reset.epoch);
            if (!next || next->size() != 1 || !next->front().is_memory_replica()) {
                return false;
            }
            replacement_address =
                next->front().get_memory_descriptor().buffer_descriptor.buffer_address_;
            return true;
        }, 10000));
    EXPECT_NE(*replacement_address, old_address);
    EXPECT_FALSE(cluster().MasterLogContains(allocator, reclaim));
    const auto late = rpc.FreeReplicas(MasterId(allocator), "default", key, 100);
    ASSERT_TRUE(late);
    EXPECT_FALSE(*late);
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] { return cluster().MasterLogContains(allocator, reclaim); },
        kDefaultWaitMs));
    EXPECT_GE(std::chrono::steady_clock::now() - started,
              std::chrono::seconds(12));
    const auto live = rpc.FreeReplicas(MasterId(allocator), "default", key, 101);
    ASSERT_TRUE(live);
    EXPECT_TRUE(*live);
    ASSERT_TRUE(WaitPrimaryIs(partition, before->primary_id));
    EXPECT_EQ(Exists(control), ErrorCode::OBJECT_NOT_FOUND);
}

// TC-D06. Drop every assignment event at the allocator, without interrupting
// its etcd lease. The periodic range refresh has to discover the cold epoch.
TEST_F(SubmasterAllocationWatchRecoveryTest, MissedEventsStillReclaimOldGeneration) {
#ifndef MOONCAKE_ENABLE_TEST_FAILPOINTS
    GTEST_SKIP() << "requires MOONCAKE_ENABLE_TEST_FAILPOINTS";
#else
    // Register master 1 first so the allocator does not run the leader's
    // assignment refresh in addition to its own periodic reconciliation.
    ASSERT_TRUE(cluster().StartMaster(1)) << cluster().LastFailure();
    ASSERT_TRUE(cluster().WaitMasterRegistered(1, 30));
    ASSERT_TRUE(cluster().StartMaster(0)) << cluster().LastFailure();
    ASSERT_TRUE(cluster().StartMaster(2)) << cluster().LastFailure();
    ASSERT_TRUE(WaitAllPartitionsStable(120)) << cluster().LastFailure();
    ASSERT_TRUE(EnsureClient()) << clientError();
    const auto allocator = MasterId(0);
    const auto assignments = LoadPartitions();
    const auto owner = std::find_if(assignments.begin(), assignments.end(), [&](const auto& p) {
        return p.primary_id != allocator && !p.standby_ids.empty();
    });
    ASSERT_NE(owner, assignments.end());
    const auto partition = owner->partition_id;
    const auto key = NewKeyOnPartition(partition);
    const auto seed = NewKeyOnPartition(partition);
    const auto control_partition = (partition + 1) % cvm::kPartitionCount;
    const auto control_key = NewKeyOnPartition(control_partition);
    ASSERT_FALSE(key.empty() || seed.empty() || control_key.empty());
    const auto store = AddWriteStore("default", allocator);
    ASSERT_TRUE(store) << clientError();
    ASSERT_EQ(PutOnSegment(seed, "before-watch-loss", store->segment), ErrorCode::OK);
    ASSERT_TRUE(WaitStandbyCaughtUp(partition));
    const auto members = LoadMasters();
    ASSERT_EQ(members.size(), 3u);
    cvm::InterMasterRpcClient rpc;
    rpc.UpdateMembers(members);
    const auto before = LoadPartition(partition);
    const auto control = LoadPartition(control_partition);
    ASSERT_TRUE(before && control);
    ASSERT_TRUE(rpc.AllocateReplicas(allocator, "default", key, 4096, 1,
                                     {store->segment}, 100, before->epoch));
    ASSERT_TRUE(rpc.AllocateReplicas(allocator, "default", control_key, 4096, 1,
                                     {store->segment}, 200, control->epoch));
    const auto cursor = EtcdGet(BuildDurablePrefixKey(cluster().ns(),
                                                  PartitionOpLogSourceId(partition)));
    ASSERT_FALSE(cursor.empty());

    TestFailpoint drop(GetTestCaseDataDir(), "cvm_test_drop_assignment_events");
    ASSERT_TRUE(drop.Arm());
    const cvm::CvmWriteFence fence{members.front().master_id, members.front().create_revision};
    cvm::PartitionAssign cold;
    ST_ASSERT_OK(cvm::EtcdViewStore::CASSwitchPartitionOwner(
        cluster().ns(), *before, before->primary_id, cvm::PartitionState::kMigrating,
        {}, cold, nullptr, fence, {}, true, &cursor));
    const auto dropped_event = "Test failpoint dropped assignment watch event, key=" +
        cvm::AssignmentKey(cluster().ns(), partition, true) + ", revision=";
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] { return cluster().MasterLogContains(0, dropped_event); }, kDefaultWaitMs));
    const auto reclaimed = "cold_cache_allocation_reclaim partition_id=" +
        std::to_string(partition) + " cold_epoch=" + std::to_string(cold.cold_epoch);
    // Neither an allocate nor a free for P is sent while waiting for repair.
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] { return cluster().MasterLogContains(0, reclaimed); }, kDefaultWaitMs));
    EXPECT_TRUE(WaitPrimaryIs(partition, before->primary_id));
    const auto rejected = rpc.AllocateReplicas(allocator, "default", key, 4096, 1,
                                               {store->segment}, 101, before->epoch);
    ASSERT_FALSE(rejected);
    EXPECT_EQ(rejected.error(), ErrorCode::STALE_ROUTE);
    const auto live = rpc.FreeReplicas(allocator, "default", control_key, 200);
    ASSERT_TRUE(live);
    EXPECT_TRUE(*live);
#endif
}

// TC-F01. The reservation can succeed despite the transfer target being
// unreachable. Exercise the real client revoke path before retrying the key.
TEST_F(SubmasterMemoryTransferTest, FailedTransferRevokesTheReservation) {
    const auto key = NewKey("transfer-failure");
    const auto owner = PrimaryIndexOf(PartitionOf(key));
    ASSERT_GE(owner, 0);
    const auto healthy = AddWriteStore("default", MasterId(owner));
    ASSERT_TRUE(healthy) << clientError();
    const auto writer = CreateClientWithStore("default", {}, false);
    ASSERT_TRUE(writer) << clientError();
    const auto port = TestPortAllocator::Instance().Reserve("unreachable_transfer");
    ASSERT_GT(port, 0);
    Segment unavailable;
    unavailable.id = generate_uuid();
    unavailable.name = "unreachable-segment";
    unavailable.base = uintptr_t{1} << 32;
    unavailable.size = 16 * 1024 * 1024;
    unavailable.te_endpoint = "127.0.0.1:" + std::to_string(port);
    unavailable.protocol = "tcp";
    MasterClient remote(generate_uuid());
    ST_ASSERT_OK(remote.Connect(MasterId(owner)));
    const auto mount = remote.MountSegment(unavailable);
    ASSERT_TRUE(mount) << toString(mount.error());
    const auto control = NewKeyOnPartition(PartitionOf(key));
    ASSERT_FALSE(control.empty());
    const std::string payload = "payload-must-be-complete-after-retry";
    const std::span<const char> data(payload.data(), payload.size());
    ReplicateConfig config;
    config.preferred_segments = {healthy->segment};
    ASSERT_EQ(writer->put(control, data, config), 0);
    const auto partition = PartitionOf(key);
    ASSERT_TRUE(WaitStandbyCaughtUp(partition));
    const auto before_revoke = DurableBatchId(partition);
    ASSERT_TRUE(before_revoke);
    config.preferred_segments = {unavailable.name};
    ASSERT_NE(writer->put(key, data, config), 0);
    const auto missing = remote.GetReplicaList(key);
    ASSERT_FALSE(missing);
    EXPECT_EQ(missing.error(), ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_EQ(ReadBytes(*writer, control), payload);
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] { return DurableBatchId(partition) > before_revoke; },
        kDefaultWaitMs));
    config.preferred_segments = {healthy->segment};
    // Revocation hides the replica first and frees the reservation in the
    // durable callback. A successful idempotent Put alone proves neither.
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] {
            return writer->put(key, data, config) == 0 &&
                   ReadBytes(*writer, key) == payload;
        }, kDefaultWaitMs));
    EXPECT_TRUE(remote.UnmountSegment(unavailable.id));
}

// RT-02. Check input order through the real grouped read and remove paths.
TEST_F(SubmasterMutationRoutingTest, BatchOperationsPreserveInputOrderAcrossOwners) {
    // A single physical range must be managed by a single allocator when
    // different metadata owners write distinct payloads concurrently.
    const auto store = AddWriteStore("default", MasterId(0));
    ASSERT_TRUE(store) << clientError();
    const auto client = CreateClientWithStore("default", {}, false);
    ASSERT_TRUE(client) << clientError();
    const auto route = LoadRoute();
    ASSERT_TRUE(route);
    std::set<std::string> owners;
    std::vector<std::string> first;
    std::vector<std::string> second;
    for (const auto& entry : route->entries) {
        if (owners.insert(entry.owner_address).second) {
            first.push_back(NewKeyOnPartition(entry.partition_id));
            second.push_back(NewKeyOnPartition(entry.partition_id));
        }
    }
    ASSERT_EQ(owners.size(), 3u);
    first.insert(first.end(), second.begin(), second.end());
    ASSERT_TRUE(std::none_of(first.begin(), first.end(),
                            [](const auto& key) { return key.empty(); }));
    std::vector<std::string> payloads;
    for (size_t i = 0; i < first.size(); ++i) {
        payloads.emplace_back(i + 16, static_cast<char>('a' + i));
    }
    std::vector<std::span<const char>> values;
    for (const auto& bytes : payloads) values.emplace_back(bytes.data(), bytes.size());
    ReplicateConfig config;
    config.preferred_segments = {store->segment};
    ASSERT_EQ(client->put_batch(first, values, config), 0);
    std::vector<std::string> keys{first[5], first[1], NewKey("absent"),
                                  first[0], first[3], first[1]};
    const auto read = client->batch_get_buffer(keys);
    ASSERT_EQ(read.size(), keys.size());
    EXPECT_FALSE(read[2]);
    for (const size_t i : {0u, 1u, 3u, 4u, 5u}) {
        ASSERT_TRUE(read[i]);
        const size_t src = std::find(first.begin(), first.end(), keys[i]) - first.begin();
        EXPECT_EQ(std::string(static_cast<const char*>(read[i]->ptr()), read[i]->size()),
                  payloads[src]);
    }
    MasterClient metadata(generate_uuid());
    ST_ASSERT_OK(metadata.LoadRoutingFromEtcd(cluster().EtcdEndpoints(),
                                              cluster().ns()));
    keys.pop_back();  // The read above exercises fan-out of a duplicate key.
    const auto removed = metadata.BatchRemove(keys, true);
    ASSERT_EQ(removed.size(), keys.size());
    ASSERT_FALSE(removed[2]);
    EXPECT_EQ(removed[2].error(), ErrorCode::OBJECT_NOT_FOUND);
    for (const size_t i : {0u, 1u, 3u, 4u}) {
        EXPECT_TRUE(removed[i]) << keys[i];
        const auto result = metadata.GetReplicaList(keys[i]);
        ASSERT_FALSE(result);
        EXPECT_EQ(result.error(), ErrorCode::OBJECT_NOT_FOUND);
    }
    EXPECT_EQ(ReadBytes(*client, first[2]), payloads[2]);
    EXPECT_EQ(ReadBytes(*client, first[4]), payloads[4]);
}

// TC-F07. Hold out the moving partition from three callers' local route
// tables. A successful Remove would become OBJECT_NOT_FOUND if replayed.
TEST_F(SubmasterMutationRoutingTest, BatchRetriesOnlyKeysMissingFromTheRoute) {
    const auto store = AddWriteStore("default", MasterId(0));
    ASSERT_TRUE(store) << clientError();
    const auto writer = CreateClientWithStore("default", {}, false);
    ASSERT_TRUE(writer) << clientError();
    ReplicateConfig config;
    config.preferred_segments = {store->segment};
    auto route = LoadRoute();
    ASSERT_TRUE(route);
    std::set<std::string> owners;
    std::vector<uint32_t> partitions;
    for (const auto& entry : route->entries) {
        if (owners.insert(entry.owner_id).second) {
            partitions.push_back(entry.partition_id);
        }
    }
    ASSERT_EQ(partitions.size(), 3u);
    const auto moving = LoadPartition(partitions[1]);
    ASSERT_TRUE(moving);
    ASSERT_FALSE(moving->standby_ids.empty());
    const int donor = MasterIndexOf(moving->primary_id);
    ASSERT_GE(donor, 0);
    const auto receiver = moving->standby_ids.front();
    MasterClient reader(generate_uuid());
    MasterClient allocator(generate_uuid());
    MasterClient remover(generate_uuid());
    MasterClient probe(generate_uuid());
    for (auto* caller : {&reader, &allocator, &remover, &probe}) {
        ST_ASSERT_OK(caller->LoadRoutingFromEtcd(cluster().EtcdEndpoints(),
                                                  cluster().ns()));
    }
    std::vector<std::string> keys;
    std::vector<std::string> new_keys;
    std::vector<std::string> values;
    for (const auto partition : {partitions[0], partitions[1], partitions[2],
                                 partitions[0], partitions[1], partitions[2]}) {
        keys.push_back(NewKeyOnPartition(partition));
        new_keys.push_back(NewKeyOnPartition(partition));
        ASSERT_FALSE(keys.back().empty() || new_keys.back().empty());
        const auto& value = values.emplace_back(16 + keys.size(), 'a' + keys.size());
        ASSERT_EQ(writer->put(keys.back(), {value.data(), value.size()}, config), 0);
    }
    for (size_t i = 0; i < keys.size(); ++i) {
        ASSERT_EQ(ReadBytes(*writer, keys[i]), values[i]) << i;
    }
    ASSERT_TRUE(WaitStandbyCaughtUp(moving->partition_id));
    std::erase_if(route->entries, [&](const auto& entry) {
        return entry.partition_id == moving->partition_id;
    });
    std::string partial_route;
    ST_ASSERT_OK(cvm::EtcdViewStore::SerializeRouteTable(*route, partial_route));
    const auto partial_revision = reader.RouteRevision() + 1;
    for (auto* caller : {&reader, &allocator, &remover}) {
        ST_ASSERT_OK(caller->ApplyRouteTable(partial_route, partial_revision));
        EXPECT_FALSE(caller->ResolveSubmaster(keys[1]));
        EXPECT_FALSE(caller->ResolveSubmaster(keys[4]));
    }

    const auto request = cluster().CvmPost(donor, "/reshard?partition_id=" +
        std::to_string(moving->partition_id) + "&target=" + receiver);
    ASSERT_EQ(request.status, 200) << request.body;
    ASSERT_TRUE(WaitPrimaryIs(moving->partition_id, receiver))
        << DescribePartition(moving->partition_id);
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] {
            EtcdRevisionId revision = 0;
            return probe.ReloadRouteTable(false, revision) == ErrorCode::OK &&
                   probe.RouteRevision() > partial_revision &&
                   probe.ResolveSubmaster(keys[1]) == receiver;
        }, kDefaultWaitMs));

    keys.push_back(NewKeyOnPartition(partitions[0]));
    ASSERT_FALSE(keys.back().empty());
    const auto read = reader.BatchGetReplicaList(keys);
    ASSERT_EQ(read.size(), keys.size());
    for (size_t i = 0; i + 1 < keys.size(); ++i) {
        SCOPED_TRACE(i);
        ASSERT_TRUE(read[i]) << toString(read[i].error());
        EXPECT_EQ(ReadBytes(*writer, keys[i]), values[i]);
    }
    ASSERT_FALSE(read.back());
    EXPECT_EQ(read.back().error(), ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_EQ(reader.ResolveSubmaster(keys[1]), receiver);

    const std::vector<std::vector<uint64_t>> sizes(new_keys.size(), {4096});
    const auto started = allocator.BatchPutStart(new_keys, sizes, config);
    ASSERT_EQ(started.size(), new_keys.size());
    for (size_t i = 0; i < started.size(); ++i) {
        SCOPED_TRACE(i);
        ASSERT_TRUE(started[i]) << toString(started[i].error());
        EXPECT_TRUE(std::any_of(started[i]->replicas.begin(), started[i]->replicas.end(),
            [](const auto& replica) { return replica.is_memory_replica(); }));
        EXPECT_TRUE(allocator.PutRevoke(new_keys[i], ReplicaType::MEMORY,
                                        started[i]->operation_id));
    }
    EXPECT_EQ(allocator.ResolveSubmaster(new_keys[1]), receiver);

    const auto removed = remover.BatchRemove(keys, true);
    ASSERT_EQ(removed.size(), keys.size());
    for (size_t i = 0; i + 1 < keys.size(); ++i) {
        SCOPED_TRACE(i);
        ASSERT_TRUE(removed[i]) << toString(removed[i].error());
        EXPECT_EQ(writer->isExist(keys[i]), 0);
    }
    ASSERT_FALSE(removed.back());
    EXPECT_EQ(removed.back().error(), ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_EQ(remover.ResolveSubmaster(keys[1]), receiver);
}

// RT-01. Exercise every fixed partition through the public single-key path.
TEST_F(SubmasterMutationRoutingTest, EveryFixedPartitionSupportsSingleKeyLifecycle) {
    const auto store = AddWriteStore("default", MasterId(0));
    ASSERT_TRUE(store) << clientError();
    const auto writer = CreateClientWithStore("default", {}, false);
    ASSERT_TRUE(writer) << clientError();
    MasterClient verifier(generate_uuid());
    ST_ASSERT_OK(verifier.LoadRoutingFromEtcd(cluster().EtcdEndpoints(),
                                               cluster().ns()));
    const auto route = LoadRoute();
    ASSERT_TRUE(route);
    ASSERT_EQ(route->entries.size(), cvm::kPartitionCount);
    ReplicateConfig config;
    config.preferred_segments = {store->segment};
    for (uint32_t i = 0; i < cvm::kPartitionCount; ++i) {
        SCOPED_TRACE(i);
        const auto key = NewKeyOnPartition(i);
        ASSERT_FALSE(key.empty());
        EXPECT_EQ(ReferencePartition(key), i);
        EXPECT_EQ(verifier.ResolveSubmaster(key), route->entries[i].owner_address);
        const auto value = "payload-for-partition-" + std::to_string(i);
        ASSERT_EQ(writer->put(key, {value.data(), value.size()}, config), 0);
        EXPECT_EQ(writer->isExist(key), 1);
        EXPECT_EQ(ReadBytes(*writer, key), value);
        ErrorCode remove_error = ErrorCode::OK;
        ASSERT_TRUE(cluster().WaitForExpectedResult(
            [&] {
                const auto remove = verifier.Remove(key, true);
                remove_error = remove ? ErrorCode::OK : remove.error();
                return remove_error != ErrorCode::REPLICA_IS_NOT_READY &&
                       remove_error != ErrorCode::TASK_PENDING_LIMIT_EXCEEDED;
            }, kDefaultWaitMs)) << key << " " << toString(remove_error);
        ASSERT_EQ(remove_error, ErrorCode::OK) << key << " " << toString(remove_error);
        EXPECT_EQ(writer->isExist(key), 0);
    }
}

// RT-03. Run independent keys concurrently and keep a separate ordered hot
// key history. Compare the durable order with the values after warm takeover.
TEST_F(SubmasterMemoryTransferTest, ConcurrentHistoriesSurviveOwnerFailover) {
    ASSERT_TRUE(EnsureClient()) << clientError();
    const auto layout = LoadPartitions();
    const auto assignment = std::find_if(layout.begin(), layout.end(), [](const auto& p) {
        return !p.standby_ids.empty();
    });
    ASSERT_NE(assignment, layout.end());
    const auto partition = assignment->partition_id;
    const auto victim = MasterIndexOf(assignment->primary_id);
    ASSERT_GE(victim, 0);
    const auto store = AddWriteStore("default", assignment->standby_ids.front());
    ASSERT_TRUE(store) << clientError();
    const auto baseline = DurableBatchId(partition).value_or(0);
    std::vector<std::shared_ptr<RealClient>> clients;
    std::vector<std::string> keys;
    for (int i = 0; i < 3; ++i) {
        clients.push_back(CreateClientWithStore("default", {}, false));
        ASSERT_TRUE(clients.back()) << clientError();
        keys.push_back(NewKeyOnPartition(partition));
        ASSERT_FALSE(keys.back().empty());
    }
    MasterClient metadata(generate_uuid());
    ST_ASSERT_OK(metadata.LoadRoutingFromEtcd(cluster().EtcdEndpoints(),
                                               cluster().ns()));
    ReplicateConfig config;
    config.preferred_segments = {store->segment};
    std::promise<void> start;
    const auto trigger = start.get_future().share();
    std::vector<std::future<void>> workers;
    const auto removed = [&](const auto& key) {
        ErrorCode error = ErrorCode::OK;
        const bool complete = cluster().WaitForExpectedResult(
            [&] {
                const auto result = metadata.Remove(key, true);
                error = result ? ErrorCode::OK : result.error();
                return error != ErrorCode::REPLICA_IS_NOT_READY &&
                       error != ErrorCode::TASK_PENDING_LIMIT_EXCEEDED;
            }, kDefaultWaitMs);
        return complete ? error : ErrorCode::INTERNAL_ERROR;
    };
    for (size_t i = 0; i < clients.size(); ++i) {
        workers.push_back(std::async(std::launch::async, [&, i] {
            trigger.wait();
            SCOPED_TRACE(i);
            auto& client = *clients[i];
            const auto& key = keys[i];
            const auto first = "version-one-" + std::to_string(i);
            ASSERT_EQ(client.put(key, {first.data(), first.size()}, config), 0);
            ASSERT_EQ(ReadBytes(client, key), first);
            if (i > 1) return;
            ASSERT_EQ(removed(key), ErrorCode::OK);
            EXPECT_EQ(client.isExist(key), 0);
            if (i == 1) return;
            const std::string replacement = "hot-key-version-two";
            ASSERT_TRUE(cluster().WaitForExpectedResult(
                [&] {
                    return client.put(key, {replacement.data(), replacement.size()},
                                      config) == 0 &&
                           ReadBytes(client, key) == replacement;
                }, kDefaultWaitMs));
        }));
    }
    start.set_value();
    for (auto& worker : workers) worker.get();
    ASSERT_FALSE(HasFailure());

    const auto source = PartitionOpLogSourceId(partition);
    std::map<std::string, std::vector<OpType>> history;
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] {
            history.clear();
            const auto durable = DurableBatchId(partition).value_or(0);
            for (uint64_t id = baseline + 1; id <= durable; ++id) {
                OpLogBatchRecord batch;
                if (!DecodeOpLogBatchRecord(EtcdGet(BuildBatchRecordKey(
                        cluster().ns(), id, source)), &batch)) return false;
                for (const auto& entry : batch.entries) {
                    if (entry.op_type == OpType::PUT_END || entry.op_type == OpType::REMOVE) {
                        history[entry.object_key].push_back(entry.op_type);
                    }
                }
            }
            return history[keys[0]].size() >= 3 && history[keys[1]].size() >= 2 &&
                   !history[keys[2]].empty();
        }, kDefaultWaitMs));
    EXPECT_EQ(history[keys[0]], (std::vector<OpType>{OpType::PUT_END, OpType::REMOVE,
                                                   OpType::PUT_END}));
    EXPECT_EQ(history[keys[1]], (std::vector<OpType>{OpType::PUT_END, OpType::REMOVE}));
    EXPECT_EQ(history[keys[2]], (std::vector<OpType>{OpType::PUT_END}));
    ASSERT_TRUE(WaitStandbyCaughtUp(partition));
    cluster().KillMaster(victim);
    ASSERT_TRUE(WaitPrimaryIs(partition, assignment->standby_ids.front()));
    const auto recovered = LoadPartition(partition);
    ASSERT_TRUE(recovered);
    EXPECT_EQ(recovered->epoch, assignment->epoch + 1);
    EXPECT_EQ(recovered->cold_epoch, assignment->cold_epoch);
    EXPECT_TRUE(WaitGetEquals(keys[0], "hot-key-version-two"));
    EXPECT_EQ(Exists(keys[1]), ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_TRUE(WaitGetEquals(keys[2], "version-one-2"));
}

// TC-F06/TC-F23. Run a late subscription from a real route revision, then
// restart a second subscription behind the etcd compaction boundary.
TEST_F(SubmasterMutationRoutingTest, RouteWatchReplaysUpdatesAndRecoversAfterCompaction) {
    ASSERT_TRUE(EnsureClient()) << clientError();
    const auto key = NewKey("route-watch");
    ASSERT_EQ(Put(key, "read-across-route-change"), ErrorCode::OK);
    const auto partition = PartitionOf(key);
    const auto original = LoadPartition(partition);
    ASSERT_TRUE(original);
    ASSERT_FALSE(original->standby_ids.empty());
    const auto target = original->standby_ids.front();
    const auto route_key = cvm::RouteTableKey(cluster().ns());
    const auto old_route = EtcdGet(route_key);
    ASSERT_FALSE(old_route.empty());
    MasterClient client(generate_uuid());
    ST_ASSERT_OK(client.LoadRoutingFromEtcd(cluster().EtcdEndpoints(),
                                            cluster().ns()));
    const auto first_revision = client.RouteRevision();
    MasterClient stale(generate_uuid());
    ST_ASSERT_OK(stale.LoadRoutingFromEtcd(cluster().EtcdEndpoints(),
                                            cluster().ns()));
    ASSERT_EQ(stale.RouteRevision(), first_revision);
    ASSERT_GT(first_revision, 0);
    EXPECT_EQ(client.ResolveSubmaster(key), original->primary_id);
    const int owner = MasterIndexOf(original->primary_id);
    ASSERT_GE(owner, 0);
    const auto request = cluster().CvmPost(owner, "/reshard?partition_id=" +
        std::to_string(partition) + "&target=" + target);
    ASSERT_EQ(request.status, 200) << request.body;
    ASSERT_TRUE(WaitPrimaryIs(partition, target));
    ASSERT_TRUE(WaitRouteOwnerIs(partition, target));
    ASSERT_TRUE(WaitGetEquals(key, "read-across-route-change"));

    struct WatchResult {
        MasterClient* client;
        std::atomic<bool> compacted{false};
    } result{&client};
    const auto callback = +[](void* ctx, const char*, size_t, const char* data,
                             size_t size, int event, int64_t revision) {
        auto& watch = *static_cast<WatchResult*>(ctx);
        if (event == 0) {
            (void)watch.client->ApplyRouteTable({data, size}, revision);
        } else if (event == 3) {
            watch.compacted.store(true);
        }
    };
    const auto delayed = route_key + "/late-subscription";
    ST_ASSERT_OK(EtcdHelper::WatchKeyFromRevision(
        route_key, delayed, first_revision + 1, &result, callback));
    const bool delivered = cluster().WaitForExpectedResult(
        [&] { return client.ResolveSubmaster(key) == target; }, kDefaultWaitMs);
    ST_ASSERT_OK(EtcdHelper::StopWatchWithPrefix(delayed, 1000));
    ASSERT_TRUE(delivered);
    const auto new_revision = client.RouteRevision();
    ASSERT_GT(new_revision, first_revision);

    const auto endpoints = cluster().EtcdEndpoints();
    const auto port = static_cast<uint16_t>(
        std::stoul(endpoints.substr(endpoints.rfind(':') + 1)));
    const auto compact = HttpPost(port, "/v3/kv/compaction",
        "{\"revision\":\"" + std::to_string(new_revision) + "\"}");
    ASSERT_EQ(compact.status, 200) << compact.error << " " << compact.body;
    const auto expired = route_key + "/compacted-subscription";
    result.client = &stale;
    const auto watch_error = EtcdHelper::WatchKeyFromRevision(
        route_key, expired, first_revision + 1, &result, callback);
    const bool compacted = cluster().WaitForExpectedResult(
        [&] { return result.compacted.load(); }, kDefaultWaitMs);
    (void)EtcdHelper::StopWatchWithPrefix(expired, 1000);
    ASSERT_TRUE(compacted) << toString(watch_error);
    EXPECT_EQ(stale.RouteRevision(), first_revision);
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] {
            EtcdRevisionId read_revision = 0;
            return stale.ReloadRouteTable(true, read_revision) == ErrorCode::OK &&
                   read_revision >= new_revision &&
                   stale.ResolveSubmaster(key) == target;
        }, kDefaultWaitMs));
    const auto recovered = stale.RouteRevision();
    EXPECT_GT(recovered, first_revision);
    EXPECT_EQ(stale.ApplyRouteTable(old_route, first_revision), ErrorCode::OK);
    EXPECT_NE(stale.ApplyRouteTable("invalid route", recovered + 1),
              ErrorCode::OK);
    EXPECT_EQ(stale.RouteRevision(), recovered);
    EXPECT_TRUE(WaitGetEquals(key, "read-across-route-change"));
}

TEST_F(SubmasterVSegmentRoutingTest, FixedPartitionRoutingAndEpochFence) {
    constexpr uint32_t first = 0;
    constexpr uint32_t last = cvm::kPartitionCount - 1;
    constexpr uint64_t stripe = 4096;
    constexpr uint64_t extent = 64 * 1024;
    ASSERT_TRUE(EnsureClient()) << clientError();
    const auto extra_store = AddWriteStore();
    ASSERT_TRUE(extra_store) << clientError();

    std::vector<cvm::SegmentDescriptor> segments;
    ViewVersionId revision = 0;
    ST_ASSERT_OK(cvm::EtcdViewStore::LoadAllSegmentDescriptors(
        cluster().ns(), segments, revision));
    ASSERT_EQ(segments.size(), 2u);
    ASSERT_FALSE(segments.front().medium.empty());
    ASSERT_EQ(segments.front().medium, segments.back().medium);
    const auto& medium = segments.front().medium;
    vsegment::PartitionPhysicalQuotaSnapshot quota;
    quota.config_generation = 1;
    quota.policy_digest = "f04-routing";
    quota.default_profile = "default";
    quota.profile_specs = {{.name = "default",
                            .member_count = 2,
                            .stripe_size = stripe,
                            .member_extent_size = extent,
                            .io_alignment = stripe,
                            .required_medium = medium,
                            .initial_vsegment_count = 1}};
    for (const auto partition_id : {first, last}) {
        const uint64_t offset = partition_id == first ? 0 : 2 * extent;
        vsegment::PartitionPhysicalQuota row{
            std::to_string(partition_id), "default", medium, {}};
        for (const auto& segment : segments) {
            ASSERT_GE(segment.capacity, offset + 2 * extent);
            row.extents.push_back({segment.segment_id, offset, 2 * extent});
        }
        quota.quotas.push_back(std::move(row));
    }
    vsegment::EtcdPartitionQuotaSnapshotStore quota_store(cluster().ns());
    std::string detail;
    ASSERT_EQ(quota_store.Create(quota, 1024 * 1024, &detail), ErrorCode::OK)
        << detail;

    const auto before = LoadPartition(first);
    const auto last_assign = LoadPartition(last);
    ASSERT_TRUE(before);
    ASSERT_TRUE(last_assign);
    ASSERT_FALSE(before->standby_ids.empty());
    const auto contains_entry = [&](uint32_t partition, uint64_t after_batch,
                                    OpType type, const std::string& object_key) {
        const auto durable = DurableBatchId(partition);
        if (!durable) return false;
        const auto source = PartitionOpLogSourceId(partition);
        for (uint64_t id = after_batch + 1; id <= *durable; ++id) {
            OpLogBatchRecord batch;
            if (!DecodeOpLogBatchRecord(
                    EtcdGet(BuildBatchRecordKey(cluster().ns(), id, source)),
                    &batch)) {
                continue;
            }
            for (const auto& entry : batch.entries) {
                if (entry.op_type == type && entry.object_key == object_key) {
                    return true;
                }
            }
        }
        return false;
    };
    const auto target = before->standby_ids.front();
    const int victim = MasterIndexOf(before->primary_id);
    ASSERT_GE(victim, 0);

    MasterClient routed(generate_uuid());
    ST_ASSERT_OK(routed.LoadRoutingFromEtcd(cluster().EtcdEndpoints(),
                                            cluster().ns()));
    ASSERT_GT(routed.RouteRevision(), 0);
    vsegment::VSegmentPutStartResult old_end, last_start;
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] {
            old_end = routed.VSegmentPutStart(
                "0", before->epoch, "before-cutover-end", stripe, "default");
            last_start = routed.VSegmentPutStart(
                std::to_string(last), last_assign->epoch, "last-partition",
                stripe, "default");
            return old_end && last_start;
        },
        kDefaultWaitMs))
        << old_end.detail << " / " << last_start.detail;
    EXPECT_EQ(old_end.replica.partition_id, "0");
    EXPECT_EQ(last_start.replica.partition_id, "1023");
    EXPECT_EQ(routed.VSegmentPutRevoke(
                  "1023", last_start.replica.vsegment_id, last_assign->epoch,
                  last_start.operation_id),
              ErrorCode::OK);

    MasterClient old_owner(generate_uuid());
    ST_ASSERT_OK(old_owner.Connect(before->primary_id));
    ASSERT_EQ(old_owner.RouteRevision(), 0);
    for (auto* endpoint : {&routed, &old_owner}) {
        SCOPED_TRACE(endpoint == &routed ? "routed client" : "direct RPC");
        for (const std::string invalid : {"1024", "00", "bad"}) {
            SCOPED_TRACE(invalid);
            auto descriptor = old_end.replica;
            descriptor.partition_id = invalid;
            EXPECT_EQ(endpoint->VSegmentPutStart(
                          invalid, before->epoch, "invalid", stripe, "default")
                          .error,
                      ErrorCode::INVALID_PARAMS);
            EXPECT_EQ(endpoint->VSegmentPutEnd(descriptor, before->epoch,
                                               "invalid", "invalid-object"),
                      ErrorCode::INVALID_PARAMS);
            EXPECT_EQ(endpoint->VSegmentPutRevoke(
                          invalid, descriptor.vsegment_id, before->epoch,
                          "invalid"),
                      ErrorCode::INVALID_PARAMS);
        }
    }

    auto old_revoke = routed.VSegmentPutStart(
        "0", before->epoch, "before-cutover-revoke", stripe, "default");
    ASSERT_TRUE(old_revoke) << old_revoke.detail;
    // A planned migration exports the source's VSegment state and isolates
    // the epoch fence from failures to recover the source's log.
    const auto move = cluster().CvmPost(
        victim, "/reshard?partition_id=0&target=" + target + "&force=true");
    ASSERT_EQ(move.status, 200) << move.body;
    ASSERT_TRUE(WaitPrimaryIs(first, target, 90000)) << DescribePartition(first);
    const auto after = LoadPartition(first);
    ASSERT_TRUE(after);
    ASSERT_EQ(after->epoch, before->epoch + 1);
    EXPECT_EQ(after->cold_epoch, before->cold_epoch);

    // Probe without touching either reservation until the old owner's local
    // view has applied the cutover.
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] {
            return old_owner.VSegmentPutRevoke(
                       "0", "missing-view", before->epoch, "unused") ==
                   ErrorCode::PARTITION_NOT_OWNED;
        },
        kDefaultWaitMs));
    EXPECT_EQ(old_owner.VSegmentPutEnd(old_end.replica, before->epoch,
                                       old_end.operation_id, "old-object"),
              ErrorCode::PARTITION_NOT_OWNED);
    EXPECT_EQ(old_owner.VSegmentPutRevoke("0", old_revoke.replica.vsegment_id,
                                          before->epoch, old_revoke.operation_id),
              ErrorCode::PARTITION_NOT_OWNED);

    const auto key = NewKeyOnPartition(first);
    ASSERT_FALSE(key.empty());
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] {
            EtcdRevisionId read_revision = 0;
            return routed.ReloadRouteTable(true, read_revision) == ErrorCode::OK &&
                   routed.ResolveSubmaster(key) == target;
        },
        kDefaultWaitMs));
    EXPECT_EQ(routed.VSegmentPutEnd(old_end.replica, before->epoch,
                                    old_end.operation_id, "old-object"),
              ErrorCode::STALE_ROUTE);
    EXPECT_EQ(routed.VSegmentPutRevoke("0", old_revoke.replica.vsegment_id,
                                       before->epoch, old_revoke.operation_id),
              ErrorCode::STALE_ROUTE);

    const auto new_epoch_baseline = DurableBatchId(first).value_or(0);
    auto new_start = routed.VSegmentPutStart(
        "0", after->epoch, "after-cutover", stripe, "default");
    ASSERT_TRUE(new_start) << new_start.detail;
    const auto allocator_only_key = NewKeyOnPartition(first);
    ASSERT_FALSE(allocator_only_key.empty());
    EXPECT_EQ(routed.VSegmentPutEnd(new_start.replica, after->epoch,
                                    new_start.operation_id, allocator_only_key),
              ErrorCode::OK);
    auto allocator_only = routed.GetReplicaList(allocator_only_key);
    ASSERT_FALSE(allocator_only);
    EXPECT_EQ(allocator_only.error(), ErrorCode::OBJECT_NOT_FOUND);

    // The normal object path must transfer and publish the data separately
    // from the allocator-only End above.
    const std::string payload = std::string(stripe, 'x') + std::string(stripe, 'y');
    ASSERT_EQ(Put(key, payload), ErrorCode::OK);
    ASSERT_TRUE(WaitGetEquals(key, payload));
    const auto replicas = routed.GetReplicaList(key);
    ASSERT_TRUE(replicas);
    ASSERT_EQ(replicas->replicas.size(), 1u);
    ASSERT_TRUE(replicas->replicas.front().is_vsegment_replica());
    EXPECT_EQ(replicas->replicas.front().get_vsegment_descriptor().partition_id,
              "0");
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] {
            return contains_entry(first, new_epoch_baseline,
                                  OpType::VSEGMENT_RESERVE, "0") &&
                   contains_entry(first, new_epoch_baseline, OpType::PUT_END,
                                  key) &&
                   contains_entry(last, 0, OpType::VSEGMENT_RELEASE, "1023");
        },
        kDefaultWaitMs));
}

}  // namespace st
}  // namespace mooncake
