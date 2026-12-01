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

#include <set>
#include <string>

#include <glog/logging.h>

#include "cvm/cvm_types.h"
#include "master_client.h"
#include "submaster/submaster_test_base.h"

namespace mooncake {
namespace st {
namespace {

class SubmasterRoutingTest : public SubmasterTestBase {};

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
    EXPECT_EQ(forwarded->replicas.size(), owned->replicas.size());
}

}  // namespace st
}  // namespace mooncake
