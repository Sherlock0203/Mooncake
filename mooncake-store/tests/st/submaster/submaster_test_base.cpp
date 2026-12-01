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

#include "submaster/submaster_test_base.h"

#include <algorithm>
#include <charconv>
#include <thread>

#include <glog/logging.h>

#include "cluster/test_port_allocator.h"
#include "cvm/cvm_keys.h"
#include "cvm/etcd_view_store.h"
#include "cvm/partition_hash.h"
#include "etcd_helper.h"
#include "ha/oplog/oplog_batch_codec.h"
#include "tenant_id.h"

namespace mooncake {
namespace st {

namespace {

constexpr size_t kClientSegmentSize = 64 * 1024 * 1024;
constexpr size_t kClientBufferSize = 64 * 1024 * 1024;

std::optional<uint64_t> ParseUint(const std::string &text) {
    uint64_t value = 0;
    const auto result =
        std::from_chars(text.data(), text.data() + text.size(), value);
    if (result.ec != std::errc() || result.ptr != text.data() + text.size()) {
        return std::nullopt;
    }
    return value;
}

}  // namespace

void SubmasterTestBase::SetUp() { ClusterTest::SetUp(); }

void SubmasterTestBase::TearDown() {
    // Release the client while its cluster and etcd are still alive: the route
    // watch of the client and the process-wide etcd client are reset when the
    // next case starts its own etcd.
    client_.reset();
    ClusterTest::TearDown();
}

void SubmasterTestBase::SetClusterSetupOptions(SubmasterClusterOptions &opts) {
    opts.numEtcd = 1;
    opts.numMasters = 3;
    opts.standbyCopies = 1;
    opts.assignDistinctHostIds = true;
    ConfigureCluster(opts);
}

// ---- real client -----------------------------------------------------------

bool SubmasterTestBase::EnsureClient() {
    if (!client_) {
        client_ = CreateClientWithStore();
    }
    return client_ != nullptr;
}

std::shared_ptr<RealClient> SubmasterTestBase::CreateClientWithStore(
    const std::string& tenant_id, const std::string& master_address,
    bool mount_segment) {
    // P2PHANDSHAKE embeds the handshake port in the local hostname.
    const int handshakePort =
        TestPortAllocator::Instance().Reserve("client_handshake");
    if (handshakePort < 0) {
        clientError_ = "cannot reserve a handshake port for the client";
        return nullptr;
    }
    const std::string entry = master_address.empty()
        ? "etcd://" + cluster().EtcdEndpoints() : master_address;
    auto client = RealClient::create();
    if (!client) {
        clientError_ = "RealClient::create() returned null";
        return nullptr;
    }
    const int rc = client->setup_real(
        "127.0.0.1:" + std::to_string(handshakePort), "P2PHANDSHAKE",
        mount_segment ? kClientSegmentSize : 0, kClientBufferSize, /*protocol=*/"tcp",
        /*rdma_devices=*/"", entry, /*transfer_engine=*/nullptr,
        /*ipc_socket_path=*/"", /*enable_ssd_offload=*/false,
        /*ssd_offload_path=*/"", tenant_id);
    if (rc != 0) {
        clientError_ =
            "setup_real failed: " + toString(static_cast<ErrorCode>(rc));
        client->tearDownAll();
        return nullptr;
    }
    return client;
}

ErrorCode SubmasterTestBase::Put(const std::string &key,
                                 const std::string &value) {
    return Put(key, value, ReplicateConfig{});
}

ErrorCode SubmasterTestBase::Put(const std::string &key,
                                const std::string &value,
                                const ReplicateConfig &config) {
    const int rc = client_->put(
        key, std::span<const char>(value.data(), value.size()), config);
    return static_cast<ErrorCode>(rc);
}

std::optional<SubmasterTestBase::WriteStore> SubmasterTestBase::AddWriteStore(
    const std::string& tenant_id, const std::string& master_address) {
    std::vector<cvm::SegmentDescriptor> original;
    ViewVersionId revision = 0;
    if (cvm::EtcdViewStore::LoadAllSegmentDescriptors(
            cluster().ns(), original, revision) != ErrorCode::OK) {
        clientError_ = "cannot read Store segments before mounting";
        return std::nullopt;
    }
    auto store = CreateClientWithStore(tenant_id, master_address);
    if (!store) {
        return std::nullopt;
    }
    std::vector<cvm::SegmentDescriptor> mounted;
    if (cvm::EtcdViewStore::LoadAllSegmentDescriptors(
            cluster().ns(), mounted, revision) != ErrorCode::OK ||
        mounted.size() != original.size() + 1) {
        clientError_ = "mount did not publish exactly one new Store segment";
        return std::nullopt;
    }
    const auto added = std::find_if(
        mounted.begin(), mounted.end(), [&](const auto& segment) {
            return std::none_of(
                original.begin(), original.end(), [&](const auto& old) {
                    return segment.segment_id == old.segment_id;
                });
        });
    if (added == mounted.end()) {
        clientError_ = "cannot identify the new Store segment";
        return std::nullopt;
    }
    return WriteStore{std::move(store), added->segment_name};
}

ErrorCode SubmasterTestBase::PutOnSegment(const std::string& key,
                                         const std::string& value,
                                         const std::string& segment) {
    ReplicateConfig config;
    config.preferred_segments = {segment};
    return Put(key, value, config);
}

std::optional<std::string> SubmasterTestBase::Get(const std::string &key) {
    std::shared_ptr<BufferHandle> handle = client_->get_buffer(key);
    if (!handle || handle->ptr() == nullptr) {
        return std::nullopt;
    }
    return std::string(static_cast<const char *>(handle->ptr()),
                       handle->size());
}

ErrorCode SubmasterTestBase::Exists(const std::string &key) {
    const int result = client_->isExist(key);
    if (result == 0) {
        return ErrorCode::OBJECT_NOT_FOUND;
    }
    return result == 1 ? ErrorCode::OK : static_cast<ErrorCode>(result);
}

std::string SubmasterTestBase::NewKey(const char *tag) {
    return "st/" + GetCurTestName() + "/" + tag + "/" +
           std::to_string(++keySeq_);
}

uint16_t SubmasterTestBase::PartitionOf(const std::string &key) {
    return cvm::KeyToPartitionId(TenantId("default"), key);
}

std::string SubmasterTestBase::NewKeyOnPartition(uint32_t partition_id) {
    // One try out of 1024 hits the partition on average.
    for (int i = 0; i < 200000; ++i) {
        const std::string key = NewKey("p");
        if (PartitionOf(key) == partition_id) {
            return key;
        }
    }
    return std::string();
}

// ---- CVM view in etcd ------------------------------------------------------

std::string SubmasterTestBase::EtcdGet(const std::string &key, bool *found) {
    std::string value;
    EtcdRevisionId revision = 0;
    const ErrorCode err =
        EtcdHelper::Get(key.data(), key.size(), value, revision);
    if (found != nullptr) {
        *found = err == ErrorCode::OK;
    }
    return err == ErrorCode::OK ? value : std::string();
}

std::vector<cvm::MasterRegistration> SubmasterTestBase::LoadMasters() {
    std::vector<cvm::MasterRegistration> masters;
    ViewVersionId version = 0;
    const ErrorCode err =
        cvm::EtcdViewStore::LoadAllMasters(cluster().ns(), masters, version);
    if (err != ErrorCode::OK) {
        ADD_FAILURE() << "LoadAllMasters failed: " << toString(err);
        return {};
    }
    std::sort(masters.begin(), masters.end(), cvm::MasterRegistrationLess);
    return masters;
}

std::vector<cvm::PartitionAssign> SubmasterTestBase::LoadPartitions() {
    std::vector<cvm::PartitionAssign> assigns;
    ViewVersionId version = 0;
    const ErrorCode err = cvm::EtcdViewStore::LoadAllPartitionAssigns(
        cluster().ns(), assigns, version);
    if (err != ErrorCode::OK) {
        ADD_FAILURE() << "LoadAllPartitionAssigns failed: " << toString(err);
        return {};
    }
    return assigns;
}

std::optional<cvm::PartitionAssign> SubmasterTestBase::LoadPartition(
    uint32_t partition_id) {
    cvm::PartitionAssign assign;
    ViewVersionId version = 0;
    const ErrorCode err = cvm::EtcdViewStore::LoadPartitionAssign(
        cluster().ns(), partition_id, assign, version);
    if (err != ErrorCode::OK) {
        return std::nullopt;
    }
    return assign;
}

std::optional<cvm::RouteTable> SubmasterTestBase::LoadRoute() {
    cvm::RouteTable table;
    std::string raw;
    if (cvm::EtcdViewStore::LoadRouteTable(cluster().ns(), table, raw) !=
        ErrorCode::OK) {
        return std::nullopt;
    }
    return table;
}

std::optional<cvm::RebalanceControl> SubmasterTestBase::LoadRebalanceControl() {
    cvm::RebalanceControl control;
    std::string raw;
    if (cvm::EtcdViewStore::LoadRebalanceControl(cluster().ns(), control,
                                                 raw) != ErrorCode::OK) {
        return std::nullopt;
    }
    return control;
}

std::vector<cvm::ReshardIntent> SubmasterTestBase::LoadReshardIntents() {
    std::vector<cvm::ReshardIntent> intents;
    ViewVersionId version = 0;
    if (cvm::EtcdViewStore::LoadAllReshardIntents(cluster().ns(), intents,
                                                  version) != ErrorCode::OK) {
        ADD_FAILURE() << "LoadAllReshardIntents failed";
        return {};
    }
    return intents;
}

std::vector<std::pair<cvm::PartitionSnapshotJob, std::string>>
SubmasterTestBase::LoadSnapshotJobs() {
    std::vector<std::pair<cvm::PartitionSnapshotJob, std::string>> jobs;
    const ErrorCode err =
        cvm::EtcdViewStore::LoadPartitionSnapshotJobs(cluster().ns(), jobs);
    if (err != ErrorCode::OK) {
        ADD_FAILURE() << "LoadPartitionSnapshotJobs failed: " << toString(err);
        return {};
    }
    return jobs;
}

std::string SubmasterTestBase::FenceValue(uint32_t partition_id) {
    return EtcdGet(cvm::PartitionOpLogFenceKey(cluster().ns(), partition_id));
}

std::string SubmasterTestBase::ReadyValue(uint32_t partition_id) {
    return EtcdGet(cvm::PartitionReadyKey(cluster().ns(), partition_id));
}

std::optional<uint64_t> SubmasterTestBase::DurableBatchId(uint32_t partition_id) {
    const std::string key =
        BuildDurablePrefixKey(cluster().ns(), PartitionOpLogSourceId(partition_id));
    bool found = false;
    const std::string raw = EtcdGet(key, &found);
    DurablePrefix prefix;
    if (!found || !DecodeDurablePrefix(raw, &prefix)) {
        return std::nullopt;
    }
    return prefix.batch_id;
}

std::optional<uint64_t> SubmasterTestBase::StandbyProgress(
    uint32_t partition_id, const std::string &standbyId) {
    return ParseUint(EtcdGet(
        cvm::PartitionStandbyProgressKey(cluster().ns(), partition_id, standbyId)));
}

int SubmasterTestBase::MasterIndexOf(const std::string &masterId) const {
    for (uint32_t i = 0; i < cluster().MasterCount(); ++i) {
        if (cluster().master(i).id == masterId) {
            return static_cast<int>(i);
        }
    }
    return -1;
}

int SubmasterTestBase::PrimaryIndexOf(uint32_t partition_id) {
    const auto assign = LoadPartition(partition_id);
    if (!assign) {
        return -1;
    }
    return MasterIndexOf(assign->primary_id);
}

std::string SubmasterTestBase::DescribePartition(uint32_t partition_id) {
    const auto assign = LoadPartition(partition_id);
    if (!assign.has_value()) {
        return "partition " + std::to_string(partition_id) + " has no record";
    }
    std::string standbys;
    for (const auto &standby : assign->standby_ids) {
        standbys += standby + ",";
    }
    return "partition " + std::to_string(partition_id) +
           " primary=" + assign->primary_id + " standbys=" + standbys +
           " state=" + std::to_string(assign->state) +
           " epoch=" + std::to_string(assign->epoch);
}

// ---- waits -----------------------------------------------------------------

bool SubmasterTestBase::WaitStandbyCaughtUp(uint32_t partition_id, int timeoutMs) {
    return SubmasterCluster::WaitForExpectedResult(
        [&] {
            const auto assign = LoadPartition(partition_id);
            if (!assign || assign->standby_ids.empty()) {
                return false;
            }
            const auto durable = DurableBatchId(partition_id);
            const auto applied =
                StandbyProgress(partition_id, assign->standby_ids.front());
            return durable.has_value() && applied.has_value() &&
                   *applied >= *durable;
        },
        timeoutMs);
}

bool SubmasterTestBase::WaitPrimaryIs(uint32_t partition_id,
                                      const std::string &primaryId,
                                      int timeoutMs) {
    return SubmasterCluster::WaitForExpectedResult(
        [&] {
            const auto assign = LoadPartition(partition_id);
            return assign && assign->primary_id == primaryId &&
                   assign->state ==
                       static_cast<int32_t>(cvm::PartitionState::kStable);
        },
        timeoutMs);
}

bool SubmasterTestBase::WaitPartitionStable(uint32_t partition_id, int timeoutMs) {
    return SubmasterCluster::WaitForExpectedResult(
        [&] {
            const auto assign = LoadPartition(partition_id);
            if (!assign || assign->state != static_cast<int32_t>(
                                                cvm::PartitionState::kStable)) {
                return false;
            }
            const int owner = MasterIndexOf(assign->primary_id);
            return owner >= 0 &&
                   cluster().IsMasterAlive(static_cast<uint32_t>(owner));
        },
        timeoutMs);
}

bool SubmasterTestBase::WaitAllPartitionsStable(int timeoutSecs) {
    return cluster().WaitPartitionsStable(timeoutSecs);
}

bool SubmasterTestBase::WaitRouteOwnerIs(uint32_t partition_id,
                                         const std::string &ownerId,
                                         int timeoutMs) {
    return SubmasterCluster::WaitForExpectedResult(
        [&] {
            const auto route = LoadRoute();
            if (!route || route->entries.size() <= partition_id) {
                return false;
            }
            return route->entries[partition_id].partition_id == partition_id &&
                   route->entries[partition_id].owner_id == ownerId;
        },
        timeoutMs);
}

bool SubmasterTestBase::WaitGetEquals(const std::string &key,
                                      const std::string &value, int timeoutMs) {
    return SubmasterCluster::WaitForExpectedResult(
        [&] { return Get(key) == value; }, timeoutMs);
}

}  // namespace st
}  // namespace mooncake
