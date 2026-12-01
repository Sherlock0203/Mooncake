#include "cvm/ha_policy.h"
#include "replica.h"

#include <gtest/gtest.h>

#include <string>
#include <vector>

namespace mooncake::test {
namespace {

cvm::PartitionAssign Assign(uint32_t partition_id, const std::string& primary,
                            std::vector<std::string> standbys = {},
                            uint64_t epoch = 1) {
    cvm::PartitionAssign a;
    a.partition_id = partition_id;
    a.primary_id = primary;
    a.standby_ids = std::move(standbys);
    a.epoch = epoch;
    a.state = static_cast<int32_t>(cvm::PartitionState::kStable);
    return a;
}

cvm::MasterRegistration Member(const std::string& id, int64_t rev) {
    cvm::MasterRegistration m;
    m.master_id = id;
    m.address = id;
    m.create_revision = rev;
    return m;
}

TEST(CvmHaPolicyTest, RouteTableSortedAndResolvesAddresses) {
    auto mig = Assign(0, "a");
    mig.state = static_cast<int32_t>(cvm::PartitionState::kMigrating);
    mig.migrating_to_id = "b";
    auto table = cvm::BuildRouteTable({Assign(1, "b"), mig},
                                      {Member("a", 1), Member("b", 2)});
    ASSERT_EQ(table.entries.size(), 2u);
    EXPECT_EQ(table.entries[0].partition_id, 0u);
    EXPECT_EQ(table.entries[0].owner_address, "a");
    EXPECT_EQ(table.entries[0].migrating_to_address, "b");
    EXPECT_EQ(table.entries[1].owner_id, "b");
    EXPECT_TRUE(table.entries[1].migrating_to_address.empty());
}

TEST(CvmHaPolicyTest, RouteTableDropsOutOfRangePartitions) {
    auto table = cvm::BuildRouteTable(
        {Assign(0, "a"), Assign(cvm::kPartitionCount, "a")}, {Member("a", 1)});
    ASSERT_EQ(table.entries.size(), 1u);
}

TEST(CvmHaPolicyTest, RouteTableMonotonicAcceptance) {
    EXPECT_TRUE(cvm::ShouldAcceptRouteRevision(4, 5));
    EXPECT_FALSE(cvm::ShouldAcceptRouteRevision(5, 5));
    EXPECT_FALSE(cvm::ShouldAcceptRouteRevision(6, 5));
}

TEST(CvmHaPolicyTest, FixedLayoutBalancesFourMembersWithOnlyReceiverMoves) {
    cvm::RebalanceInput input;
    input.members = {Member("a", 1), Member("b", 2), Member("c", 3),
                     Member("d", 4)};
    input.eligible_receivers = input.stable_members = {"a", "b", "c", "d"};
    for (uint32_t id = 0; id < cvm::kPartitionCount; ++id) {
        input.assigns.push_back(Assign(id, input.members[id % 3].master_id));
    }
    std::map<std::string, size_t> moved;
    while (const auto move = cvm::PlanPartitionRebalanceStep(input)) {
        ASSERT_EQ(move->receiver_id, "d");
        ASSERT_LT(moved["a"] + moved["b"] + moved["c"], 256u);
        ++moved[move->donor_id];
        input.assigns[move->partition_id].primary_id = move->receiver_id;
    }
    EXPECT_EQ(moved["a"], 86u);
    EXPECT_EQ(moved["b"], 85u);
    EXPECT_EQ(moved["c"], 85u);
}

TEST(CvmHaPolicyTest, RebalanceSkipsPinnedAndMigratingPartitions) {
    cvm::RebalanceInput in;
    in.members = {Member("a", 1), Member("b", 2)};
    in.stable_members = {"a", "b"};
    in.eligible_receivers = {"b"};
    for (uint32_t id = 0; id < cvm::kPartitionCount; ++id) {
        in.assigns.push_back(Assign(id, "a"));
    }
    in.pinned_partitions.insert(0);
    in.assigns[1].state = static_cast<int32_t>(cvm::PartitionState::kMigrating);
    in.assigns[2].standby_ids = {"b"};
    in.assigns[3].standby_ids = {"b"};
    in.standby_near_durable = [](uint32_t id, const std::string& receiver) {
        return id == 3 && receiver == "b";
    };
    const auto preheated = cvm::PlanPartitionRebalanceStep(in);
    ASSERT_TRUE(preheated);
    EXPECT_EQ(preheated->partition_id, 3u);
    in.pinned_partitions.insert(3);
    const auto move = cvm::PlanPartitionRebalanceStep(in);
    ASSERT_TRUE(move);
    EXPECT_EQ(move->partition_id, 2u);
}

TEST(CvmHaPolicyTest, ColdReclamationKeepsUnknownAndCurrentGenerations) {
    EXPECT_FALSE(cvm::IsColdAllocation(0, 12));
    EXPECT_TRUE(cvm::IsColdAllocation(11, 12));
    EXPECT_FALSE(cvm::IsColdAllocation(12, 12));
    EXPECT_FALSE(cvm::IsColdAllocation(13, 12));
}

TEST(CvmHaPolicyTest, TakeoverDistinguishesWarmStandbyFromReplay) {
    using cvm::ChooseTakeoverPath;
    using cvm::TakeoverPath;
    EXPECT_EQ(ChooseTakeoverPath(true, true, true, false),
              TakeoverPath::kWarmStandby);
    EXPECT_EQ(ChooseTakeoverPath(true, true, true, true),
              TakeoverPath::kWarmStandby);
    EXPECT_EQ(ChooseTakeoverPath(false, true, true, true),
              TakeoverPath::kWaitForStandby);
    EXPECT_EQ(ChooseTakeoverPath(false, true, true, false),
              TakeoverPath::kReplayStandbyStalled);
    EXPECT_EQ(ChooseTakeoverPath(false, true, false, false),
              TakeoverPath::kReplayStandbyHistoryLost);
    EXPECT_EQ(ChooseTakeoverPath(false, true, false, true),
              TakeoverPath::kWaitForStandby);
    EXPECT_EQ(ChooseTakeoverPath(false, false, false, false),
              TakeoverPath::kReplayNoStandby);
}

TEST(CvmHaPolicyTest, StandbyStallsOnlyAfterConfirmedAttempts) {
    cvm::StandbyReplayStallTracker tracker;
    EXPECT_FALSE(tracker.Observe(10, false, true));
    EXPECT_FALSE(tracker.Observe(10, false, true));
    EXPECT_FALSE(tracker.Observe(10, false, false));
    EXPECT_FALSE(tracker.Observe(10, false, true));
    EXPECT_TRUE(tracker.Observe(9, false, true));
    EXPECT_TRUE(tracker.Observe(10, false, true));
    EXPECT_FALSE(tracker.Observe(11, false, true));
    EXPECT_FALSE(tracker.Observe(11, false, true));
    EXPECT_FALSE(tracker.Observe(11, false, true));
    EXPECT_FALSE(tracker.Observe(11, true, true));
}

TEST(CvmHaPolicyTest, TakeoverPathNamesMatchDiagnostics) {
    using cvm::TakeoverPath;
    EXPECT_STREQ(cvm::TakeoverPathName(TakeoverPath::kWaitForStandby),
                 "waiting_for_standby");
    EXPECT_STREQ(cvm::TakeoverPathName(TakeoverPath::kWarmStandby),
                 "warm_standby");
    EXPECT_STREQ(cvm::TakeoverPathName(TakeoverPath::kReplayNoStandby),
                 "replay_no_standby");
    EXPECT_STREQ(cvm::TakeoverPathName(TakeoverPath::kReplayStandbyStalled),
                 "replay_standby_stalled");
    EXPECT_STREQ(cvm::TakeoverPathName(TakeoverPath::kReplayStandbyHistoryLost),
                 "replay_standby_history_lost");
}

TEST(CvmHaPolicyTest, ReadinessIsBoundToOwnerAssignmentAndRegistration) {
    using cvm::ClassifyPartitionReadiness;
    using cvm::PartitionReadiness;
    using cvm::PartitionReadyValue;
    EXPECT_EQ(PartitionReadyValue("submaster", 11, 17), "submaster|11|17");
    EXPECT_EQ(PartitionReadyValue("submaster", 11, 17, true),
              "submaster|11|17|cold");
    EXPECT_EQ(
        ClassifyPartitionReadiness("submaster|11|17", "submaster", 11, 17),
        PartitionReadiness::kReady);
    EXPECT_EQ(
        ClassifyPartitionReadiness("submaster|11|17|cold", "submaster", 11, 17),
        PartitionReadiness::kHistoryLost);
    for (const auto* stale :
         {"old-owner|11|17", "submaster|10|17", "submaster|11|16|cold",
          "submaster|11|17|cold|extra", ""}) {
        SCOPED_TRACE(stale);
        EXPECT_EQ(ClassifyPartitionReadiness(stale, "submaster", 11, 17),
                  PartitionReadiness::kPending);
    }
}

TEST(CvmHaPolicyTest, NoFSsdFallbackRequiresOptInAndNoPlacementConstraint) {
    ReplicateConfig config;
    EXPECT_FALSE(config.AllowsNofSsdFallback());
    config.allow_nof_ssd_fallback = true;
    EXPECT_TRUE(config.AllowsNofSsdFallback());
    config.replica_num = 2;
    EXPECT_FALSE(config.AllowsNofSsdFallback());
    config.replica_num = 1;
    config.prefer_alloc_in_same_node = true;
    EXPECT_FALSE(config.AllowsNofSsdFallback());
    config.prefer_alloc_in_same_node = false;
    config.preferred_segments = {"memory-on-requested-host"};
    EXPECT_FALSE(config.AllowsNofSsdFallback());
}

TEST(CvmHaPolicyTest, PruneChunkIsInclusiveAndBounded) {
    const auto full = cvm::PlanPartitionPruneChunk(7, 25, 10);
    EXPECT_EQ(full.pending_batches, 19u);
    EXPECT_EQ(full.delete_count, 10u);

    const auto last = cvm::PlanPartitionPruneChunk(25, 25, 10);
    EXPECT_EQ(last.pending_batches, 1u);
    EXPECT_EQ(last.delete_count, 1u);
    EXPECT_EQ(cvm::PlanPartitionPruneChunk(26, 25, 10).delete_count, 0u);
    EXPECT_EQ(cvm::PlanPartitionPruneChunk(0, 25, 10).pending_batches, 0u);
    EXPECT_EQ(cvm::PlanPartitionPruneChunk(UINT64_MAX - 1, UINT64_MAX, 10)
                  .delete_count,
              2u);
}

}  // namespace
}  // namespace mooncake::test
