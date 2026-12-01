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

// ST cases of the fixed partition layout ("partition" commit) and of the
// cross-host standby pairing ("Submaster Mutual-Ring Backup High
// Availability" commit): bootstrap of the 1024 partitions, first-registered
// round-robin ownership, standby coverage rules and the effect of a member
// joining after the bootstrap.
//
// The cases validate the layout from etcd and the admin endpoint only; no
// client is needed.

#include <algorithm>
#include <map>
#include <optional>
#include <set>
#include <string>
#include <vector>

#include <glog/logging.h>

#include "cvm/cvm_types.h"
#include "cvm/etcd_view_store.h"
#include "submaster/submaster_test_base.h"

namespace mooncake {
namespace st {
namespace {

class SubmasterTopologyTest : public SubmasterTestBase {};

bool IsStable(const cvm::PartitionAssign& assign) {
    return assign.state == static_cast<int32_t>(cvm::PartitionState::kStable);
}

bool AllStable(const std::vector<cvm::PartitionAssign>& assigns,
               size_t expected) {
    if (assigns.size() != expected) {
        return false;
    }
    for (const auto &assign : assigns) {
        if (!IsStable(assign)) {
            return false;
        }
    }
    return true;
}

// Checks the standby rule of every partition with `copies` standby copies:
// the standbys are distinct, never the primary and never on the host of
// another replica of the same partition.
void ExpectCrossHostStandbys(
    const std::vector<cvm::PartitionAssign>& assigns,
    const std::vector<cvm::MasterRegistration>& masters, size_t copies) {
    std::map<std::string, std::string> hostOf;
    for (const auto &master : masters) {
        hostOf[master.master_id] = master.host_id;
    }
    for (const auto &assign : assigns) {
        ASSERT_EQ(assign.standby_ids.size(), copies)
            << "partition " << assign.partition_id;
        ASSERT_NE(hostOf.count(assign.primary_id), 0u) << assign.primary_id;
        std::set<std::string> hosts{hostOf[assign.primary_id]};
        std::set<std::string> replicas{assign.primary_id};
        for (const auto &standby : assign.standby_ids) {
            ASSERT_NE(hostOf.count(standby), 0u) << standby;
            EXPECT_EQ(replicas.count(standby), 0u)
                << "partition " << assign.partition_id;
            EXPECT_EQ(hosts.count(hostOf[standby]), 0u)
                << "partition " << assign.partition_id << ": " << standby
                << " shares host " << hostOf[standby]
                << " with another replica";
            replicas.insert(standby);
            hosts.insert(hostOf[standby]);
        }
    }
}

}  // namespace

// Bootstrap of a 3-master cluster: 1024 kStable partitions, cluster_meta
// marked as the fixed layout, a route table that mirrors the assignments and
TEST_F(SubmasterTopologyTest, BootstrapCreatesFixedPartitionLayout) {
    const std::string ns = cluster().ns();
    const auto assigns = LoadPartitions();
    ASSERT_TRUE(AllStable(assigns, cvm::kPartitionCount));
    for (const auto &assign : assigns) {
        ASSERT_TRUE(assign.standby_ids.empty() ||
                    assign.standby_ids.size() == 1)
            << "partition " << assign.partition_id;
        EXPECT_TRUE(assign.migrating_to_id.empty())
            << "partition " << assign.partition_id;
        EXPECT_TRUE(assign.recovery_source_id.empty())
            << "partition " << assign.partition_id;
    }

    cvm::PartitionLayout meta;
    ViewVersionId version = 0;
    ST_ASSERT_OK(cvm::EtcdViewStore::LoadClusterMeta(ns, meta, version));
    EXPECT_EQ(meta.schema_version, cvm::kPartitionLayoutVersion);
    EXPECT_EQ(meta.partition_count, cvm::kPartitionCount);

    const auto route = LoadRoute();
    ASSERT_TRUE(route.has_value());
    EXPECT_EQ(route->partition_count, cvm::kPartitionCount);
    ASSERT_EQ(route->entries.size(), cvm::kPartitionCount);
    for (const auto &entry : route->entries) {
        const auto assign = LoadPartition(entry.partition_id);
        ASSERT_TRUE(assign.has_value()) << "partition " << entry.partition_id;
        EXPECT_EQ(entry.owner_id, assign->primary_id)
            << "partition " << entry.partition_id;
        EXPECT_EQ(entry.state, assign->state)
            << "partition " << entry.partition_id;
        // The client dials the owner with the registered address.
        const int index = MasterIndexOf(entry.owner_id);
        ASSERT_GE(index, 0) << entry.owner_id;
        EXPECT_EQ(entry.owner_address, cluster().master(index).id)
            << "partition " << entry.partition_id;
    }

    // All three members own partitions, so all of them serve.
    for (uint32_t i = 0; i < cluster().MasterCount(); ++i) {
        const auto health = cluster().AdminHealthOf(i);
        ASSERT_TRUE(health.parsed) << "master " << i;
        EXPECT_TRUE(health.serviceReady)
            << "master " << i << " role=" << health.role
            << " ha_state=" << health.haState;
    }
}

// Partition r is owned by members[r % n], members being ordered by
// registration time: every member is a primary and the spread is even.
TEST_F(SubmasterTopologyTest, PartitionOwnerFollowsRoundRobinAcrossMembers) {
    const auto masters = LoadMasters();
    ASSERT_EQ(masters.size(), cluster().MasterCount());
    for (size_t i = 1; i < masters.size(); ++i) {
        ASSERT_LE(masters[i - 1].create_revision, masters[i].create_revision);
    }
    const auto assigns = LoadPartitions();
    ASSERT_EQ(assigns.size(), cvm::kPartitionCount);
    std::map<std::string, size_t> owned;
    for (const auto &assign : assigns) {
        const auto& expected = masters[assign.partition_id % masters.size()];
        EXPECT_EQ(assign.primary_id, expected.master_id)
            << "partition " << assign.partition_id;
        ++owned[assign.primary_id];
    }
    size_t least = SIZE_MAX;
    size_t most = 0;
    for (const auto &master : masters) {
        EXPECT_GT(owned[master.master_id], 0u)
            << master.master_id << " owns no partition";
        EXPECT_EQ(master.role, static_cast<int32_t>(cvm::MasterRole::kPrimary))
            << master.master_id;
        least = std::min(least, owned[master.master_id]);
        most = std::max(most, owned[master.master_id]);
    }
    EXPECT_LE(most - least, 1u);
}

// --submaster_standby_copies=1: every partition has exactly one standby and
// it lives on another host than its primary.
TEST_F(SubmasterTopologyTest, EveryPartitionHasOneCrossHostStandby) {
    const auto masters = LoadMasters();
    ASSERT_EQ(masters.size(), 3u);
    const auto assigns = LoadPartitions();
    ASSERT_TRUE(AllStable(assigns, cvm::kPartitionCount));
    ExpectCrossHostStandbys(assigns, masters, 1);
}

// --submaster_standby_copies=2 with three members: the standbys of a partition
// are exactly the two other members.
class SubmasterStandbyCopiesTwoTest : public SubmasterTopologyTest {
   protected:
    void ConfigureCluster(SubmasterClusterOptions &opts) override {
        opts.standbyCopies = 2;
    }
};

TEST_F(SubmasterStandbyCopiesTwoTest,
       EveryPartitionHasTwoDistinctCrossHostStandbys) {
    const auto masters = LoadMasters();
    ASSERT_EQ(masters.size(), 3u);
    const auto assigns = LoadPartitions();
    ASSERT_TRUE(AllStable(assigns, cvm::kPartitionCount));
    ExpectCrossHostStandbys(assigns, masters, 2);
    for (const auto &assign : assigns) {
        std::set<std::string> replicas{assign.primary_id};
        for (const auto &standby : assign.standby_ids) {
            replicas.insert(standby);
        }
        EXPECT_EQ(replicas.size(), 3u) << "partition " << assign.partition_id;
    }
}

class SubmasterStandbyZoneTest : public SubmasterTopologyTest {
   protected:
    void ConfigureCluster(SubmasterClusterOptions& opts) override {
        opts.masterEnvs.resize(opts.numMasters);
        opts.masterEnvs[0]["MOONCAKE_AZ"] = "zone-a";
        opts.masterEnvs[1]["MOONCAKE_AZ"] = "zone-a";
        opts.masterEnvs[2]["MOONCAKE_AZ"] = "zone-b";
    }
};

TEST_F(SubmasterStandbyZoneTest, StandbyPrefersDifferentZoneAcrossHosts) {
    const auto members = LoadMasters();
    ASSERT_EQ(members.size(), 3u);
    std::map<std::string, cvm::MasterRegistration> registrations;
    for (const auto& member : members) {
        ASSERT_FALSE(member.availability_zone.empty());
        registrations.emplace(member.master_id, member);
    }
    const auto assignments = LoadPartitions();
    ASSERT_TRUE(AllStable(assignments, cvm::kPartitionCount));
    for (const auto& assignment : assignments) {
        SCOPED_TRACE(assignment.partition_id);
        ASSERT_EQ(assignment.standby_ids.size(), 1u);
        const auto primary = registrations.find(assignment.primary_id);
        const auto standby = registrations.find(assignment.standby_ids.front());
        ASSERT_NE(primary, registrations.end());
        ASSERT_NE(standby, registrations.end());
        EXPECT_NE(primary->second.host_id, standby->second.host_id);
        EXPECT_NE(primary->second.availability_zone,
                  standby->second.availability_zone);
    }
}

// Pairing is cross-host only. With MOONCAKE_HOST_ID unset and every master
// listening on 127.0.0.1, all members resolve to one host, so the bootstrap
// leaves the partitions without a standby (and the leader reports the gap).
class SubmasterSameHostTest : public SubmasterTopologyTest {
   protected:
    void ConfigureCluster(SubmasterClusterOptions &opts) override {
        opts.assignDistinctHostIds = false;
    }
};

TEST_F(SubmasterSameHostTest, NoStandbyWhenPrimariesShareAHost) {
    const auto assigns = LoadPartitions();
    ASSERT_TRUE(AllStable(assigns, cvm::kPartitionCount));
    for (const auto &assign : assigns) {
        ASSERT_TRUE(assign.standby_ids.empty())
            << "partition " << assign.partition_id;
    }
    const bool reported = cluster().WaitForExpectedResult(
        [&] {
            for (uint32_t i = 0; i < cluster().MasterCount(); ++i) {
                if (cluster().MasterLogContains(
                        i,
                        "Partitions without the requested cross-host standby "
                        "count")) {
                    return true;
                }
            }
            return false;
        },
        30000);
    EXPECT_TRUE(reported) << "no master logged the standby coverage gap";
    const auto leader = MasterIndexOf(assigns.front().primary_id);
    ASSERT_GE(leader, 0);
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] {
            const auto preview =
                cluster().CvmPost(leader, "/rebalance?dry_run=true");
            return preview.status == 200 && preview.body == "[]" &&
                   preview.Header("X-Mooncake-Rebalance-Status") ==
                       "insufficient_standby_coverage";
        },
        30000))
        << cluster().MasterLog(leader);
}

class SubmasterCoverageBoundaryTest
    : public SubmasterTopologyTest,
      public ::testing::WithParamInterface<uint32_t> {
   protected:
    void ConfigureCluster(SubmasterClusterOptions& opts) override {
        opts.assignDistinctHostIds = false;
        opts.standbyCopies = 2;
        opts.masterEnvs.resize(opts.numMasters);
        for (uint32_t i = 0; i < opts.numMasters; ++i) {
            opts.masterEnvs[i]["MOONCAKE_HOST_ID"] =
                "coverage-host-" + std::to_string(i % GetParam());
        }
    }
};

// TC-F12. Two distinct hosts give exactly one available copy per partition
// out of two expected. The automatic gate is strict below that boundary.
TEST_P(SubmasterCoverageBoundaryTest, OnlyBelowHalfBlocksAutomaticRebalance) {
    const auto assignments = LoadPartitions();
    ASSERT_EQ(assignments.size(), cvm::kPartitionCount);
    const auto members = LoadMasters();
    ASSERT_EQ(members.size(), 3u);
    const int leader = MasterIndexOf(members.front().master_id);
    ASSERT_GE(leader, 0);
    const auto hosts = GetParam();
    const auto status = hosts == 1 ? "insufficient_standby_coverage"
                                   : "no_eligible_move";
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] {
            const auto preview = cluster().CvmPost(leader, "/rebalance?dry_run=true");
            const auto metrics = cluster().AdminGet(leader, "/metrics");
            const auto live = std::to_string((hosts - 1) * cvm::kPartitionCount);
            return preview.status == 200 && preview.body == "[]" &&
                   preview.Header("X-Mooncake-Rebalance-Status") == status &&
                   metrics.status == 200 &&
                   metrics.body.find("\nha_submaster_live_standby_slots " + live +
                                     "\n") != std::string::npos &&
                   metrics.body.find("\nha_submaster_expected_standby_slots " +
                       std::to_string(2 * cvm::kPartitionCount) + "\n") !=
                       std::string::npos;
        }, 90000));
    if (hosts == 1) {
        const auto& row = assignments.front();
        const auto target = std::find_if(members.begin(), members.end(),
            [&](const auto& member) { return member.master_id != row.primary_id; });
        ASSERT_NE(target, members.end());
        const auto manual = cluster().CvmPost(leader, "/reshard?partition_id=" +
            std::to_string(row.partition_id) + "&target=" + target->master_id +
            "&force=true");
        ASSERT_EQ(manual.status, 200) << manual.body;
        EXPECT_TRUE(WaitPrimaryIs(row.partition_id, target->master_id));
    }
}

INSTANTIATE_TEST_SUITE_P(StandbyCoverage, SubmasterCoverageBoundaryTest,
                         ::testing::Values(1U, 2U, 3U));

// MC_STANDBY_MUTUAL_PAIRING=0 is the rollout gate of the mutual-ring backup:
// the layout is the same, but no partition is paired.
class SubmasterPairingDisabledTest : public SubmasterTopologyTest {
   protected:
    void ConfigureCluster(SubmasterClusterOptions &opts) override {
        const std::map<std::string, std::string> env{
            {"MC_STANDBY_MUTUAL_PAIRING", "0"}};
        opts.masterEnvs.assign(opts.numMasters, env);
    }
};

TEST_F(SubmasterPairingDisabledTest,
       PairingGateLeavesPartitionsWithoutStandby) {
    const auto masters = LoadMasters();
    ASSERT_EQ(masters.size(), 3u);
    for (const auto &master : masters) {
        EXPECT_NE(master.host_id, "127.0.0.1")
            << "members do have distinct hosts";
    }
    const auto assigns = LoadPartitions();
    ASSERT_TRUE(AllStable(assigns, cvm::kPartitionCount));
    for (const auto &assign : assigns) {
        ASSERT_TRUE(assign.standby_ids.empty())
            << "partition " << assign.partition_id;
    }
}

// The admin endpoint exposes the submaster HA gauges.
TEST_F(SubmasterTopologyTest, AdminMetricsExposeSubmasterGauges) {
    const auto metrics = cluster().AdminGet(0, "/metrics");
    ASSERT_EQ(metrics.status, 200) << metrics.error;
    for (const char *name :
         {"ha_submaster_assignments", "ha_submaster_expected_assignments",
          "ha_submaster_live_standby_slots",
          "ha_submaster_expected_standby_slots",
          "ha_submaster_under_replicated_partitions"}) {
        EXPECT_NE(metrics.body.find(name), std::string::npos)
            << name << " not exported";
    }
}

// A joiner starts with no assigned partitions. After the join grace period,
// automatic migration gives it partitions through normal epoch changes.
class SubmasterLateJoinerTest : public SubmasterTestBase {
   protected:
    void ConfigureCluster(SubmasterClusterOptions &opts) override {
        opts.numMasters = 4;
        // Bootstrap with three ring members before allowing the fourth to join.
        opts.expectedSubmasterCount = 4;
        opts.startClusterInSetUp = false;
    }

    int GetTestCaseTimeoutSecs() const override { return 900; }
};

// RT-04. The first migration proves the join gate. The final distribution
// checks all 256 transfers to the new member and the active intent budget.
TEST_F(SubmasterLateJoinerTest, LateJoinerWaitsThenReceivesPartitions) {
    ASSERT_EQ(cluster().MasterCount(), 4u);
    // SetUp() only started etcd; bootstrap with the first three members.
    for (uint32_t i = 0; i < 3; ++i) {
        ASSERT_TRUE(cluster().StartMaster(i)) << cluster().LastFailure();
    }
    ASSERT_TRUE(cluster().WaitAllMastersReady(120)) << cluster().LastFailure();
    ASSERT_TRUE(cluster().WaitPartitionsStable(120)) << cluster().LastFailure();

    const auto before = LoadPartitions();
    const auto members_before = LoadMasters();
    ASSERT_EQ(members_before.size(), 3u);

    ASSERT_TRUE(cluster().StartMaster(3)) << cluster().LastFailure();
    ASSERT_TRUE(cluster().WaitMasterRegistered(3, 60))
        << cluster().MasterLog(3);

    const auto masters = LoadMasters();
    ASSERT_EQ(masters.size(), 4u);
    ASSERT_FALSE(masters.empty());
    EXPECT_EQ(masters.back().master_id, MasterId(3))
        << "the joiner has the largest create_revision";

    // The leader may still be updating the registration of the joiner, so the
    // layout is compared right away and the role once it has settled.
    const auto after = LoadPartitions();
    ASSERT_EQ(after.size(), before.size());
    for (size_t i = 0; i < before.size(); ++i) {
        EXPECT_EQ(after[i].primary_id, before[i].primary_id)
            << "partition " << before[i].partition_id;
        EXPECT_EQ(after[i].epoch, before[i].epoch)
            << "partition " << before[i].partition_id;
    }

    const bool settled = cluster().WaitForExpectedResult(
        [&] {
            const auto health = cluster().AdminHealthOf(3);
            const auto current = LoadMasters();
            return health.parsed && health.haState != "starting" &&
                   health.role == "standby" && !current.empty() &&
                   current.back().master_id == MasterId(3) &&
                   current.back().role ==
                       static_cast<int32_t>(cvm::MasterRole::kStandby);
        },
        60000);
    ASSERT_TRUE(settled) << cluster().MasterLog(3) << cluster().LastFailure();
    const auto joiner = MasterId(3);
    std::optional<cvm::PartitionAssign> migrated;
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] {
            for (const auto& assignment : LoadPartitions()) {
                if (assignment.primary_id == joiner &&
                    assignment.state ==
                        static_cast<int32_t>(cvm::PartitionState::kStable)) {
                    migrated = assignment;
                    return true;
                }
            }
            return false;
        },
        120000))
        << cluster().MasterLog(3) << cluster().LastFailure();
    ASSERT_TRUE(migrated.has_value());
    ASSERT_LT(migrated->partition_id, before.size());
    EXPECT_EQ(migrated->epoch, before[migrated->partition_id].epoch + 1);
    EXPECT_EQ(migrated->cold_epoch, before[migrated->partition_id].cold_epoch);
    EXPECT_EQ(FenceValue(migrated->partition_id),
              joiner + "|" + std::to_string(migrated->epoch));

    std::map<std::string, size_t> counts;
    std::vector<cvm::PartitionAssign> balanced;
    bool exceeded_budget = false;
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] {
            const auto intents = LoadReshardIntents();
            exceeded_budget = intents.size() > 2;
            if (exceeded_budget) return true;
            balanced = LoadPartitions();
            counts.clear();
            for (const auto& assignment : balanced) {
                if (IsStable(assignment) && assignment.migrating_to_id.empty()) {
                    ++counts[assignment.primary_id];
                }
            }
            return balanced.size() == cvm::kPartitionCount && intents.empty() &&
                   std::all_of(masters.begin(), masters.end(), [&](const auto& member) {
                       return counts[member.master_id] == cvm::kPartitionCount / 4;
                   });
        }, 720000, 1000)) << "stable partitions on joiner: " << counts[joiner];
    ASSERT_FALSE(exceeded_budget);
    ASSERT_EQ(balanced.size(), before.size());
    for (size_t i = 0; i < balanced.size(); ++i) {
        SCOPED_TRACE(balanced[i].partition_id);
        ASSERT_EQ(balanced[i].partition_id, before[i].partition_id);
        EXPECT_EQ(balanced[i].cold_epoch, before[i].cold_epoch);
        if (balanced[i].primary_id == joiner) {
            EXPECT_EQ(balanced[i].epoch, before[i].epoch + 1);
        } else {
            EXPECT_EQ(balanced[i].primary_id, before[i].primary_id);
            EXPECT_EQ(balanced[i].epoch, before[i].epoch);
        }
    }
}

}  // namespace st
}  // namespace mooncake
