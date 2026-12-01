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

// Shared helper layer of the submaster ST cases, the counterpart of
// yuanrong's OCClientCommon: a cluster started from SetUp(), a lazily created
// real client and typed accessors over the CVM view keys in etcd.
//
//   ClusterTest -> SubmasterTestBase -> concrete cases
#pragma once

#include <chrono>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "st_common.h"
#include "cvm/cvm_types.h"
#include "real_client.h"
#include "types.h"

namespace mooncake {
namespace st {

class SubmasterTestBase : public ClusterTest {
   public:
    void SetUp() override;
    void TearDown() override;

   protected:
    static constexpr int kDefaultWaitMs = 60000;

    // etcd + 3 masters with one standby copy and one host per master. Three
    // masters matter: the CVM leader defers takeover in a minority membership,
    // so a 2-master cluster cannot fail over quickly.
    void SetClusterSetupOptions(SubmasterClusterOptions &opts) override;
    // Hook for cases that need another shape; invoked with the defaults above.
    virtual void ConfigureCluster(SubmasterClusterOptions &opts) {}

    // ---- real client -------------------------------------------------------
    // Creates the client on first use. Client::ConnectToMaster() first waits
    // for a leader view that submaster clusters never publish (30 s), so create
    // it once per case and never inside a polling loop.
    bool EnsureClient();
    std::shared_ptr<RealClient> CreateClientWithStore(
        const std::string& tenant_id = "default",
        const std::string& master_address = {}, bool mount_segment = true);
    const std::string &clientError() const { return clientError_; }
    ErrorCode Put(const std::string &key, const std::string &value);
    ErrorCode Put(const std::string &key, const std::string &value,
                  const ReplicateConfig &config);
    struct WriteStore {
        std::shared_ptr<RealClient> client;
        std::string segment;
    };
    // Supplies a separate backing range for writes by a different owner.
    std::optional<WriteStore> AddWriteStore(
        const std::string& tenant_id = "default",
        const std::string& master_address = {});
    ErrorCode PutOnSegment(const std::string& key, const std::string& value,
                           const std::string& segment);
    // nullopt when the key is absent or the read failed; use WaitGetEquals()
    // while the cluster is converging.
    std::optional<std::string> Get(const std::string &key);
    // Normalizes isExist() to OK, OBJECT_NOT_FOUND or the underlying error.
    ErrorCode Exists(const std::string &key);
    // Unique key of the case.
    std::string NewKey(const char *tag = "key");
    // Key of the case that hashes to the given partition, empty on give-up.
    std::string NewKeyOnPartition(uint32_t partition_id);
    // Partition a key hashes to, by the same function masters and clients use.
    static uint16_t PartitionOf(const std::string &key);

    // ---- CVM view in etcd --------------------------------------------------
    // Live members sorted by create_revision (MasterRegistrationLess).
    std::vector<cvm::MasterRegistration> LoadMasters();
    std::vector<cvm::PartitionAssign> LoadPartitions();
    std::optional<cvm::PartitionAssign> LoadPartition(uint32_t partition_id);
    std::optional<cvm::RouteTable> LoadRoute();
    std::optional<cvm::RebalanceControl> LoadRebalanceControl();
    std::vector<cvm::ReshardIntent> LoadReshardIntents();
    std::vector<std::pair<cvm::PartitionSnapshotJob, std::string>>
    LoadSnapshotJobs();
    // oplog_fence/<partition_id>, formatted "<owner_id>|<epoch>".
    std::string FenceValue(uint32_t partition_id);
    // partition_ready/<partition_id>, "<master_id>|<mod_rev>|<create_rev>[|cold]".
    std::string ReadyValue(uint32_t partition_id);
    // batch_id of the partition's durable prefix; nullopt while absent.
    std::optional<uint64_t> DurableBatchId(uint32_t partition_id);
    // Last batch id a standby reported as applied; nullopt while it has none.
    std::optional<uint64_t> StandbyProgress(uint32_t partition_id,
                                            const std::string &standbyId);
    // Raw etcd read of the case cluster; empty string when absent.
    std::string EtcdGet(const std::string &key, bool *found = nullptr);

    // Index of the master with this id, -1 when it is not a member.
    int MasterIndexOf(const std::string &masterId) const;
    std::string MasterId(uint32_t index) const {
        return cluster().master(index).id;
    }
    // Index of the current primary of the partition, -1 when unknown.
    int PrimaryIndexOf(uint32_t partition_id);
    // "primary=... standbys=... state=... epoch=..." for failure messages.
    std::string DescribePartition(uint32_t partition_id);

    // ---- waits -------------------------------------------------------------
    // The first standby of the partition has applied the durable prefix.
    bool WaitStandbyCaughtUp(uint32_t partition_id, int timeoutMs = kDefaultWaitMs);
    // Partition is kStable and owned by primaryId.
    bool WaitPrimaryIs(uint32_t partition_id, const std::string &primaryId,
                       int timeoutMs = kDefaultWaitMs);
    bool WaitPartitionStable(uint32_t partition_id, int timeoutMs = kDefaultWaitMs);
    bool WaitAllPartitionsStable(int timeoutSecs = 120);
    bool WaitRouteOwnerIs(uint32_t partition_id, const std::string &ownerId,
                          int timeoutMs = kDefaultWaitMs);
    // The client follows the route table watch, so reads issued while a
    // takeover is in flight only need to be retried.
    bool WaitGetEquals(const std::string &key, const std::string &value,
                       int timeoutMs = kDefaultWaitMs);

   private:
    std::shared_ptr<RealClient> client_;
    std::string clientError_;
    uint64_t keySeq_ = 0;
};

}  // namespace st
}  // namespace mooncake
