#include "cvm/partition_hash.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <set>
#include <string>
#include <vector>

#include "crc32c.h"
#include "cvm/cvm_keys.h"
#include "cvm/cvm_types.h"
#include "cvm/legacy_partition_layout.h"
#include "partition/kv_hash_map.h"
#include "tenant_id.h"

namespace mooncake::test {
namespace {

TEST(PartitionHashTest, FixedPartitionsUseExactlyTenHashBits) {
    EXPECT_EQ(cvm::kPartitionCount, 1024u);
    const auto tenant = TenantId::Default();
    for (const auto* key : {"alpha", "beta", "key/with/prefix", "42"}) {
        EXPECT_EQ(cvm::KeyToPartitionId(tenant, key),
                  cvm::KeyHash(tenant, key) & 1023u);
    }
}

TEST(PartitionHashTest, RegistrationRevisionTakesPrecedenceOverMasterId) {
    cvm::MasterRegistration early;
    early.master_id = "z-early";
    early.create_revision = 10;
    cvm::MasterRegistration late;
    late.master_id = "a-late";
    late.create_revision = 20;
    EXPECT_TRUE(cvm::MasterRegistrationLess(early, late));
    late.create_revision = 10;
    EXPECT_TRUE(cvm::MasterRegistrationLess(late, early));
}

TEST(PartitionHashTest, HashMapUsesTenantScopedPartitionId) {
    for (const auto& tenant : {TenantId::Default(), TenantId("tenant-a")}) {
        for (const std::string key : {"alpha", "beta", "path/key"}) {
            EXPECT_EQ(partition::KvHashMap::Compute(tenant, key),
                      cvm::KeyToPartitionId(tenant, key));
        }
    }
}

TEST(PartitionHashTest, AssignmentKeysRequireTheFixedNamespaceAndBounds) {
    const auto prefix = cvm::AssignmentPrefix("cluster");
    uint32_t partition_id = UINT32_MAX;
    EXPECT_TRUE(cvm::ParsePartitionAssignmentKey(
        cvm::AssignmentKey("cluster", 0), prefix, partition_id));
    EXPECT_EQ(partition_id, 0u);
    EXPECT_TRUE(cvm::ParsePartitionAssignmentKey(
        cvm::AssignmentKey("cluster", cvm::kPartitionCount - 1), prefix,
        partition_id));
    EXPECT_EQ(partition_id, cvm::kPartitionCount - 1);
    EXPECT_FALSE(cvm::ParsePartitionAssignmentKey(
        cvm::AssignmentKey("cluster", cvm::kPartitionCount), prefix,
        partition_id));
    EXPECT_FALSE(cvm::ParsePartitionAssignmentKey(
        cvm::AssignmentKey("other", 0), prefix, partition_id));
}

TEST(PartitionHashTest, LegacyRankRangesAreInverseOfTheLegacyHashMapping) {
    constexpr uint32_t groups = 3;
    uint32_t next = 0;
    for (uint32_t rank = 0; rank < groups; ++rank) {
        const auto units = cvm::LegacyPartitionsForRank(rank, groups);
        ASSERT_FALSE(units.empty());
        for (const auto unit : units) {
            ASSERT_EQ(unit, next++);
            ASSERT_EQ(cvm::LegacyPartitionToRank(unit, groups), rank);
        }
    }
    EXPECT_EQ(next, cvm::LegacyPartitionCount());
    EXPECT_TRUE(
        cvm::ResolveLegacyPartitionsOnRing({"other"}, "missing").empty());
    const std::vector<std::string> primaries{"a", "b"};
    for (const auto& id : primaries) {
        const auto owned = cvm::ResolveLegacyPartitionsOnRing(primaries, id);
        ASSERT_FALSE(owned.empty());
        EXPECT_EQ(
            cvm::ResolveLegacyPartitionOwnerOnRing(primaries, owned.front()),
            id);
        EXPECT_EQ(
            cvm::ResolveLegacyPartitionOwnerOnRing(primaries, owned.back()),
            id);
    }
}

}  // namespace
}  // namespace mooncake::test
