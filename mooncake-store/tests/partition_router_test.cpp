#include "partition/partition_router.h"

#include <gtest/gtest.h>

#include "cvm/partition_hash.h"

namespace mooncake::test {
namespace {

cvm::RouteEntry RouteEntry(uint32_t id, const std::string& owner) {
    return {
        id, owner, owner, 1, static_cast<int32_t>(cvm::PartitionState::kStable),
        {}};
}

TEST(PartitionRouterTest, LoadsFixedPartitionsAndRoutesTenantKeys) {
    const TenantId tenant("tenant-a");
    const std::string key = "route-by-key";
    const auto id = cvm::KeyToPartitionId(tenant, key);
    cvm::RouteTable table;
    table.entries = {RouteEntry(id, "owner"), RouteEntry(id ^ 1u, "other")};
    partition::PartitionRouter router;
    ASSERT_EQ(router.LoadRouteTable(table), ErrorCode::OK);
    EXPECT_EQ(router.ResolveSubmaster(id), "owner");
    uint16_t routed_id = 0;
    EXPECT_EQ(router.Route(tenant, key, &routed_id), "owner");
    EXPECT_EQ(routed_id, id);
    EXPECT_FALSE(router.ResolveSubmaster(cvm::kPartitionCount).has_value());
    EXPECT_EQ(router.Size(), 2u);
    router.Clear();
    EXPECT_EQ(router.Size(), 0u);
    EXPECT_FALSE(router.Route(tenant, key).has_value());
}

TEST(PartitionRouterTest, ValidatesLayoutAndPreservesPreviousRoutesOnFailure) {
    cvm::RouteTable table;
    table.entries = {RouteEntry(0, "owner")};
    partition::PartitionRouter router;
    ASSERT_EQ(router.LoadRouteTable(table), ErrorCode::OK);

    auto invalid = table;
    invalid.partition_count = 1;
    EXPECT_EQ(router.LoadRouteTable(invalid), ErrorCode::INVALID_PARAMS);
    invalid = table;
    invalid.schema_version = 0;
    EXPECT_EQ(router.LoadRouteTable(invalid), ErrorCode::INVALID_PARAMS);
    invalid = table;
    invalid.entries.push_back(RouteEntry(0, "other"));
    EXPECT_EQ(router.LoadRouteTable(invalid), ErrorCode::INVALID_PARAMS);
    invalid.entries.back().partition_id = cvm::kPartitionCount;
    EXPECT_EQ(router.LoadRouteTable(invalid), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(router.ResolveSubmaster(0), "owner");
}

TEST(PartitionRouterTest, KeepsRoutingToOwnerDuringMigration) {
    auto migrating = RouteEntry(cvm::kPartitionCount - 1, "owner");
    migrating.state = static_cast<int32_t>(cvm::PartitionState::kMigrating);
    migrating.migrating_to_address = "target";
    cvm::RouteTable table;
    table.entries = {migrating, RouteEntry(0, "owner")};
    partition::PartitionRouter router;
    ASSERT_EQ(router.LoadRouteTable(table), ErrorCode::OK);
    EXPECT_EQ(router.ResolveSubmaster(migrating.partition_id), "owner");
    EXPECT_EQ(router.GetAllPrimaryAddresses(),
              (std::vector<std::string>{"owner", "target"}));

    table.entries.front() = RouteEntry(migrating.partition_id, "target");
    ASSERT_EQ(router.LoadRouteTable(table), ErrorCode::OK);
    EXPECT_EQ(router.ResolveSubmaster(migrating.partition_id), "target");
}

}  // namespace
}  // namespace mooncake::test
