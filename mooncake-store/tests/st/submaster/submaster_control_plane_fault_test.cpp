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

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "cvm/cvm_keys.h"
#include "cvm/cvm_types.h"
#include "cvm/etcd_view_store.h"
#include "etcd_helper.h"
#include "master_client.h"
#include "submaster/submaster_test_base.h"

namespace mooncake::st {
namespace {

constexpr int32_t kStable = static_cast<int32_t>(cvm::PartitionState::kStable);

enum class MasterFault {
    kLeaderCrash,
    kFollowerCrash,
    kLeaderPause,
    kFollowerPause
};

class SubmasterControlPlaneFaultTest : public SubmasterTestBase {
   protected:
    int GetTestCaseTimeoutSecs() const override { return 420; }

    std::string RebalanceStatus(uint32_t index) {
        const auto response =
            cluster().CvmPost(index, "/rebalance?dry_run=true");
        return response.status == 200
                   ? response.Header("X-Mooncake-Rebalance-Status").value_or("")
                   : "";
    }

    bool WaitForLeader(const cvm::MasterRegistration& member) {
        const int index = MasterIndexOf(member.master_id);
        if (index < 0) return false;
        const auto event =
            "CvmController became leader: master_id=" + member.master_id +
            ", term=" + std::to_string(member.create_revision) + "\n";
        return cluster().WaitForExpectedResult(
            [&] {
                return RebalanceStatus(index) == "paused" &&
                       cluster().MasterLogContains(index, event);
            },
            kDefaultWaitMs, 500);
    }

    void PauseAutomaticMigration(const cvm::MasterRegistration& leader) {
        const auto index = MasterIndexOf(leader.master_id);
        ASSERT_GE(index, 0);
        const auto response = cluster().CvmPost(index, "/rebalance/pause");
        ASSERT_EQ(response.status, 200)
            << response.body << " " << response.error;
        ASSERT_TRUE(WaitForLeader(leader)) << cluster().MasterLog(index);
    }

    std::vector<cvm::MasterRegistration> WaitForMembership(
        size_t count, std::string_view missing = std::string_view{}) {
        std::vector<cvm::MasterRegistration> members;
        const bool seen = cluster().WaitForExpectedResult(
            [&] {
                ViewVersionId revision = 0;
                return cvm::EtcdViewStore::LoadAllMasters(cluster().ns(),
                                                          members, revision) ==
                           ErrorCode::OK &&
                       members.size() == count &&
                       std::none_of(members.begin(), members.end(),
                                    [&](const auto& member) {
                                        return member.master_id == missing;
                                    });
            },
            kDefaultWaitMs, 500);
        EXPECT_TRUE(seen) << "membership did not converge with " << count
                          << " registrations, missing=" << missing;
        if (!seen) return {};
        std::sort(members.begin(), members.end(),
                  cvm::MasterRegistrationLess);
        return members;
    }

    void ExpectOwnershipChanges(
        const std::vector<cvm::PartitionAssign>& before,
        std::string_view failed_owner = std::string_view{}) {
        const auto after = LoadPartitions();
        const auto route = LoadRoute();
        ASSERT_EQ(before.size(), cvm::kPartitionCount);
        ASSERT_EQ(after.size(), before.size());
        ASSERT_TRUE(route.has_value());
        ASSERT_EQ(route->entries.size(), after.size());
        size_t changed = 0;
        for (size_t i = 0; i < before.size(); ++i) {
            const auto& old = before[i];
            const auto& current = after[i];
            SCOPED_TRACE(old.partition_id);
            ASSERT_EQ(current.partition_id, old.partition_id);
            if (old.primary_id == failed_owner) {
                ++changed;
                EXPECT_NE(current.primary_id, old.primary_id);
                EXPECT_EQ(current.epoch, old.epoch + 1);
            } else {
                EXPECT_EQ(current.primary_id, old.primary_id);
                EXPECT_EQ(current.epoch, old.epoch);
            }
            EXPECT_EQ(current.cold_epoch, old.cold_epoch);
            EXPECT_EQ(current.state, kStable);
            EXPECT_TRUE(current.migrating_to_id.empty());
            EXPECT_EQ(route->entries[i].partition_id, current.partition_id);
            EXPECT_EQ(route->entries[i].epoch, current.epoch);
            EXPECT_EQ(route->entries[i].state, current.state);
            EXPECT_EQ(route->entries[i].owner_id, current.primary_id);
        }
        if (!failed_owner.empty()) EXPECT_GT(changed, 0u);
        EXPECT_TRUE(LoadReshardIntents().empty());
    }
};

class SubmasterElectionFaultTest
    : public SubmasterControlPlaneFaultTest,
      public ::testing::WithParamInterface<MasterFault> {};

class SubmasterIsolatedOwnerTest : public SubmasterControlPlaneFaultTest {
   protected:
    void ConfigureCluster(SubmasterClusterOptions& opts) override {
        opts.numEtcd = 3;
        opts.masterEtcdMembers = {{0, 0}};
    }
};

// TC-D02. Stop the old owner's sole etcd endpoint. Its RPC port and the
// other two etcd members remain available throughout the takeover.
TEST_F(SubmasterIsolatedOwnerTest, LosingOnlyEtcdFencesTheOldOwner) {
    const auto members = LoadMasters();
    ASSERT_EQ(members.size(), 3u);
    ASSERT_NO_FATAL_FAILURE(PauseAutomaticMigration(members.front()));
    const auto layout = LoadPartitions();
    const auto owner = MasterId(0);
    const auto assigned = std::find_if(layout.begin(), layout.end(), [&](const auto& p) {
        return p.primary_id == owner && !p.standby_ids.empty();
    });
    ASSERT_NE(assigned, layout.end());
    const auto healthy = std::find_if(layout.begin(), layout.end(), [&](const auto& p) {
        return p.primary_id != owner;
    });
    ASSERT_NE(healthy, layout.end());
    const auto partition = assigned->partition_id;
    const auto key = NewKeyOnPartition(partition);
    const auto inflight = NewKeyOnPartition(partition);
    const auto fresh = NewKeyOnPartition(partition);
    const auto control = NewKeyOnPartition(healthy->partition_id);
    ASSERT_FALSE(key.empty() || inflight.empty() || fresh.empty() || control.empty());
    ASSERT_TRUE(EnsureClient()) << clientError();
    ASSERT_EQ(Put(key, "durable-before-isolation"), ErrorCode::OK);
    ASSERT_TRUE(WaitStandbyCaughtUp(partition));
    const auto durable = DurableBatchId(partition);
    ASSERT_TRUE(durable);
    const auto store = AddWriteStore();
    ASSERT_TRUE(store) << clientError();
    ASSERT_EQ(PutOnSegment(control, "unaffected-partition", store->segment),
              ErrorCode::OK);

    MasterClient old_primary(generate_uuid());
    ST_ASSERT_OK(old_primary.Connect(owner));
    Segment registration;
    registration.id = generate_uuid();
    registration.name = "isolated-owner-client-registration";
    registration.base = uintptr_t{1} << 32;
    registration.size = 16 * 1024 * 1024;
    registration.te_endpoint = owner;
    registration.protocol = "tcp";
    ASSERT_TRUE(old_primary.MountSegment(registration));
    ASSERT_TRUE(old_primary.UnmountSegment(registration.id));
    const auto pending = old_primary.PutStart(inflight, {4096}, ReplicateConfig{});
    ASSERT_TRUE(pending) << toString(pending.error());
    ASSERT_TRUE(cluster().StopEtcdMember(0)) << cluster().LastFailure();
    ASSERT_EQ(WaitForMembership(2, owner).size(), 2u);
    ASSERT_TRUE(cluster().IsMasterAlive(0));
    EXPECT_TRUE(cluster().CheckPortListening("127.0.0.1", cluster().master(0).rpcPort));
    ASSERT_TRUE(WaitPrimaryIs(partition, assigned->standby_ids.front()));
    const auto after = LoadPartition(partition);
    ASSERT_TRUE(after);
    EXPECT_EQ(after->epoch, assigned->epoch + 1);
    EXPECT_EQ(after->cold_epoch, assigned->cold_epoch);
    EXPECT_EQ(FenceValue(partition), after->primary_id + "|" + std::to_string(after->epoch));
    // The setup mounts and unmounts a segment after recording the original
    // object cursor. Compare around the stale write once ownership is fenced.
    const auto fenced_durable = DurableBatchId(partition);
    ASSERT_TRUE(fenced_durable);
    EXPECT_GE(*fenced_durable, *durable);
    const auto stale_read = old_primary.ExistKey(key);
    ASSERT_FALSE(stale_read);
    EXPECT_TRUE(stale_read.error() == ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS ||
                stale_read.error() == ErrorCode::PARTITION_NOT_OWNED);
    const auto stale_end = old_primary.PutEnd(
        ObjectMeta{inflight, std::nullopt}, ReplicaType::MEMORY,
        pending->operation_id);
    ASSERT_FALSE(stale_end);
    EXPECT_TRUE(stale_end.error() == ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS ||
                stale_end.error() == ErrorCode::PARTITION_NOT_OWNED ||
                stale_end.error() == ErrorCode::STALE_ROUTE)
        << toString(stale_end.error());
    EXPECT_EQ(DurableBatchId(partition), fenced_durable);
    ASSERT_TRUE(WaitGetEquals(key, "durable-before-isolation"));
    EXPECT_EQ(Exists(inflight), ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_EQ(Get(control), "unaffected-partition");
    ASSERT_EQ(PutOnSegment(fresh, "write-from-new-owner", store->segment), ErrorCode::OK);
    ASSERT_TRUE(WaitGetEquals(fresh, "write-from-new-owner"));
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] { return DurableBatchId(partition) > fenced_durable; }, kDefaultWaitMs));

    cluster().ContEtcd();
    ASSERT_EQ(WaitForMembership(3).size(), 3u);
    ASSERT_TRUE(WaitPrimaryIs(partition, after->primary_id));
    const auto recovered = LoadPartition(partition);
    ASSERT_TRUE(recovered);
    EXPECT_EQ(recovered->epoch, after->epoch);
}

class SubmasterMinorityRecoveryTest : public SubmasterControlPlaneFaultTest {
   protected:
    void ConfigureCluster(SubmasterClusterOptions& opts) override {
        opts.numEtcd = 3;
        opts.numMasters = 5;
        opts.standbyCopies = 2;
        opts.masterEtcdMembers = {{0, 0}, {1, 0}, {2, 0}, {3, 1}, {4, 2}};
    }
};

TEST_F(SubmasterMinorityRecoveryTest, TwoConnectedMastersTakeOverFullKeyDomain) {
    const auto members = LoadMasters();
    ASSERT_EQ(members.size(), 5u);
    ASSERT_NO_FATAL_FAILURE(PauseAutomaticMigration(members.front()));
    const auto before = LoadPartitions();
    ASSERT_EQ(before.size(), cvm::kPartitionCount);
    const auto isolated = [&](const std::string& id) {
        return id == MasterId(0) || id == MasterId(1) || id == MasterId(2);
    };
    const auto healthy = std::find_if(before.begin(), before.end(), [&](const auto& p) {
        return !isolated(p.primary_id);
    });
    ASSERT_NE(healthy, before.end());
    ASSERT_TRUE(EnsureClient()) << clientError();
    const auto healthy_key = NewKeyOnPartition(healthy->partition_id);
    ASSERT_FALSE(healthy_key.empty());
    ASSERT_EQ(Put(healthy_key, "healthy"), ErrorCode::OK);

    std::vector<std::string> keys;
    for (uint32_t i = 0; i < 3; ++i) {
        const auto assignment = std::find_if(before.begin(), before.end(), [&](const auto& p) {
            return p.primary_id == MasterId(i);
        });
        ASSERT_NE(assignment, before.end());
        keys.push_back(NewKeyOnPartition(assignment->partition_id));
        ASSERT_FALSE(keys.back().empty());
        ASSERT_EQ(Put(keys.back(), "before"), ErrorCode::OK);
        ASSERT_TRUE(cluster().WaitForExpectedResult(
            [&] { return DurableBatchId(assignment->partition_id).value_or(0) > 0; },
            kDefaultWaitMs));
    }

    ASSERT_TRUE(cluster().StopEtcdMember(0));
    const auto remaining = WaitForMembership(2);
    ASSERT_EQ(remaining.size(), 2u);
    EXPECT_FALSE(isolated(remaining.front().master_id));
    EXPECT_FALSE(isolated(remaining.back().master_id));
    ASSERT_TRUE(WaitForLeader(remaining.front()));
    EXPECT_EQ(EtcdGet(cvm::CvmLeaderKey(cluster().ns())),
              cvm::CvmLeaderValue(remaining.front().master_id,
                                  remaining.front().create_revision));
    ASSERT_TRUE(WaitGetEquals(healthy_key, "healthy"));
    ASSERT_TRUE(WaitAllPartitionsStable(145)) << cluster().LastFailure();

    const auto after = LoadPartitions();
    const auto route = LoadRoute();
    ASSERT_EQ(after.size(), before.size());
    ASSERT_TRUE(route);
    ASSERT_EQ(route->entries.size(), after.size());
    for (size_t i = 0; i < before.size(); ++i) {
        SCOPED_TRACE(before[i].partition_id);
        EXPECT_FALSE(isolated(after[i].primary_id));
        EXPECT_EQ(after[i].partition_id, before[i].partition_id);
        EXPECT_EQ(after[i].epoch, before[i].epoch + (isolated(before[i].primary_id) ? 1 : 0));
        EXPECT_EQ(after[i].cold_epoch, before[i].cold_epoch);
        EXPECT_EQ(after[i].state, kStable);
        EXPECT_EQ(route->entries[i].owner_id, after[i].primary_id);
        EXPECT_EQ(route->entries[i].epoch, after[i].epoch);
        EXPECT_EQ(route->entries[i].state, kStable);
        if (!isolated(before[i].primary_id)) {
            EXPECT_EQ(after[i].primary_id, before[i].primary_id);
        }
    }

    // Mount write capacity through an endpoint that still reaches quorum.
    // The reads below still check original allocations across the takeover.
    const auto survivor_store = AddWriteStore("default", MasterId(3));
    ASSERT_TRUE(survivor_store) << clientError();
    for (size_t i = 0; i < keys.size(); ++i) {
        MasterClient old_owner(generate_uuid());
        ST_ASSERT_OK(old_owner.Connect(MasterId(i)));
        const auto stale_read = old_owner.ExistKey(keys[i]);
        ASSERT_FALSE(stale_read);
        EXPECT_TRUE(stale_read.error() == ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS ||
                    stale_read.error() == ErrorCode::PARTITION_NOT_OWNED);
        ASSERT_TRUE(WaitGetEquals(keys[i], "before"));
        const auto fresh = NewKeyOnPartition(PartitionOf(keys[i]));
        ASSERT_FALSE(fresh.empty());
        ASSERT_TRUE(cluster().WaitForExpectedResult(
            [&] { return PutOnSegment(fresh, "after", survivor_store->segment) ==
                         ErrorCode::OK; },
            kDefaultWaitMs, 500));
        ASSERT_TRUE(WaitGetEquals(fresh, "after"));
    }
    cluster().ContEtcd();
    ASSERT_EQ(WaitForMembership(5).size(), 5u);
    for (const auto& key : keys) {
        ASSERT_TRUE(WaitGetEquals(key, "before"));
    }
}

TEST_P(SubmasterElectionFaultTest, OnlyFailedOwnerMovesPartitions) {
    const auto members = LoadMasters();
    ASSERT_EQ(members.size(), 3u);
    ASSERT_NO_FATAL_FAILURE(PauseAutomaticMigration(members.front()));
    const auto before = LoadPartitions();

    const bool leader_fault = GetParam() == MasterFault::kLeaderCrash ||
                              GetParam() == MasterFault::kLeaderPause;
    const bool pause = GetParam() == MasterFault::kLeaderPause ||
                       GetParam() == MasterFault::kFollowerPause;
    const auto& victim = members[leader_fault ? 0 : 1];
    const auto& expected_leader = members[leader_fault ? 1 : 0];
    const int index = MasterIndexOf(victim.master_id);
    ASSERT_GE(index, 0);
    if (pause) {
        cluster().StopMaster(index);
    } else {
        cluster().KillMaster(index);
    }

    const auto survivors = WaitForMembership(2, victim.master_id);
    ASSERT_EQ(survivors.size(), 2u);
    EXPECT_EQ(survivors.front().master_id, expected_leader.master_id);
    EXPECT_EQ(survivors.front().create_revision,
              expected_leader.create_revision);
    ASSERT_TRUE(WaitForLeader(survivors.front()));
    ASSERT_TRUE(WaitAllPartitionsStable(120)) << cluster().LastFailure();
    ASSERT_NO_FATAL_FAILURE(ExpectOwnershipChanges(before, victim.master_id));

    if (pause) {
        cluster().ContMaster(index);
        const auto rejoined = WaitForMembership(3);
        ASSERT_EQ(rejoined.size(), 3u);
        EXPECT_EQ(rejoined.back().master_id, victim.master_id);
        EXPECT_GT(rejoined.back().create_revision, victim.create_revision);
        EXPECT_EQ(rejoined.front().master_id, expected_leader.master_id);
        EXPECT_EQ(rejoined.front().create_revision,
                  expected_leader.create_revision);
        EXPECT_TRUE(WaitForLeader(rejoined.front()));
        EXPECT_TRUE(cluster().WaitForExpectedResult(
            [&] { return RebalanceStatus(index) == "not_ready_as_leader"; },
            kDefaultWaitMs, 500));
        ExpectOwnershipChanges(before, victim.master_id);
    }
}

INSTANTIATE_TEST_SUITE_P(
    MasterFaults, SubmasterElectionFaultTest,
    ::testing::Values(MasterFault::kLeaderCrash, MasterFault::kFollowerCrash,
                      MasterFault::kLeaderPause, MasterFault::kFollowerPause),
    [](const ::testing::TestParamInfo<MasterFault>& info) -> std::string {
        switch (info.param) {
            case MasterFault::kLeaderCrash:
                return "LeaderCrash";
            case MasterFault::kFollowerCrash:
                return "FollowerCrash";
            case MasterFault::kLeaderPause:
                return "LeaderPause";
            case MasterFault::kFollowerPause:
                return "FollowerPause";
        }
        return "Unknown";
    });

TEST_F(SubmasterControlPlaneFaultTest,
       SurvivingCvmPublishesItsTermAndTakesOver) {
    const auto members = LoadMasters();
    ASSERT_EQ(members.size(), 3u);
    ASSERT_NO_FATAL_FAILURE(PauseAutomaticMigration(members.front()));
    const auto survivor = members.back().master_id;
    const auto layout = LoadPartitions();
    const auto lost = std::find_if(layout.begin(), layout.end(), [&](const auto& p) {
        return p.primary_id != survivor && !p.standby_ids.empty() &&
               p.standby_ids.front() == survivor;
    });
    ASSERT_NE(lost, layout.end());
    const auto key = NewKeyOnPartition(lost->partition_id);
    ASSERT_FALSE(key.empty());
    ASSERT_TRUE(EnsureClient()) << clientError();
    ASSERT_EQ(Put(key, "durable-before-minority"), ErrorCode::OK);
    ASSERT_TRUE(WaitStandbyCaughtUp(lost->partition_id));
    const auto durable = DurableBatchId(lost->partition_id);
    ASSERT_TRUE(durable);

    const auto started = std::chrono::steady_clock::now();
    for (size_t i = 0; i < 2; ++i) {
        const int index = MasterIndexOf(members[i].master_id);
        ASSERT_GE(index, 0);
        cluster().KillMaster(index);
    }
    const auto remaining = WaitForMembership(1);
    ASSERT_EQ(remaining.size(), 1u);
    ASSERT_EQ(remaining.front().master_id, survivor);
    const auto survivor_index = MasterIndexOf(survivor);
    ASSERT_GE(survivor_index, 0);
    const auto leader_key = cvm::CvmLeaderKey(cluster().ns());
    const auto current_leader = cvm::CvmLeaderValue(
        survivor, remaining.front().create_revision);
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] { return EtcdGet(leader_key) == current_leader; }, 15000, 100));
    ASSERT_TRUE(WaitPrimaryIs(lost->partition_id, survivor, 45000))
        << DescribePartition(lost->partition_id);
    EXPECT_LT(std::chrono::steady_clock::now() - started,
              std::chrono::seconds(61));
    const auto after = LoadPartition(lost->partition_id);
    ASSERT_TRUE(after);
    EXPECT_EQ(after->epoch, lost->epoch + 1);
    EXPECT_EQ(after->cold_epoch, lost->cold_epoch);
    EXPECT_EQ(DurableBatchId(lost->partition_id), durable);
    EXPECT_TRUE(WaitGetEquals(key, "durable-before-minority"));
    ASSERT_TRUE(WaitAllPartitionsStable(120)) << cluster().LastFailure();
    const auto complete = LoadPartitions();
    ASSERT_EQ(complete.size(), cvm::kPartitionCount);
    for (const auto& assignment : complete) {
        EXPECT_EQ(assignment.primary_id, survivor) << assignment.partition_id;
    }

    const int returning = MasterIndexOf(members.front().master_id);
    ASSERT_GE(returning, 0);
    ASSERT_TRUE(cluster().RestartMaster(returning)) << cluster().LastFailure();
    ASSERT_EQ(WaitForMembership(2).size(), 2u);
    EXPECT_EQ(EtcdGet(leader_key), current_leader);
    const auto after_rejoin = LoadPartition(lost->partition_id);
    ASSERT_TRUE(after_rejoin);
    EXPECT_EQ(after_rejoin->primary_id, survivor);
}

TEST_F(SubmasterControlPlaneFaultTest, RepairsStaleElectionRecord) {
    const auto members = LoadMasters();
    ASSERT_EQ(members.size(), 3u);
    const auto& elected = members.front();
    const auto leader_key = cvm::CvmLeaderKey(cluster().ns());
    const auto leader_value =
        cvm::CvmLeaderValue(elected.master_id, elected.create_revision);
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] { return EtcdGet(leader_key) == leader_value; }, kDefaultWaitMs));
    const auto partition = LoadPartition(0);
    ASSERT_TRUE(partition);
    const auto& follower = members[1];
    cvm::PartitionAssign ignored;
    EXPECT_EQ(cvm::EtcdViewStore::CASSwitchPartitionOwner(
                  cluster().ns(), *partition, partition->primary_id,
                  static_cast<cvm::PartitionState>(partition->state), {},
                  ignored, nullptr,
                  {follower.master_id, follower.create_revision}),
              ErrorCode::STALE_ROUTE);

    using Compare = EtcdHelper::TxnCompareKind;
    const auto stale = cvm::CvmLeaderValue(elected.master_id,
                                           elected.create_revision - 1);
    ASSERT_EQ(EtcdHelper::TxnCompareAndPut(
                  {{leader_key, Compare::kValueEquals, leader_value}},
                  {{leader_key, stale, true}}),
              ErrorCode::OK);
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] { return EtcdGet(leader_key) == leader_value; }, kDefaultWaitMs));
    EXPECT_EQ(LoadMasters().front().create_revision, elected.create_revision);
}

TEST_F(SubmasterControlPlaneFaultTest,
       FullSubmasterOutageKeepsLayoutUntilMembersReturn) {
    const auto members = LoadMasters();
    ASSERT_EQ(members.size(), 3u);
    ASSERT_NO_FATAL_FAILURE(PauseAutomaticMigration(members.front()));
    const auto before = LoadPartitions();
    for (uint32_t i = 0; i < cluster().MasterCount(); ++i) {
        cluster().KillMaster(i);
    }
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] {
            std::vector<cvm::MasterRegistration> registered;
            ViewVersionId revision = 0;
            return cvm::EtcdViewStore::LoadAllMasters(
                       cluster().ns(), registered, revision) == ErrorCode::OK &&
                   registered.empty();
        },
        kDefaultWaitMs, 500));
    ASSERT_NO_FATAL_FAILURE(ExpectOwnershipChanges(before));

    // Bring the former follower back first to verify that the election uses
    // the new registrations rather than the previous order.
    const int first = MasterIndexOf(members[1].master_id);
    const int second = MasterIndexOf(members[0].master_id);
    ASSERT_GE(first, 0);
    ASSERT_GE(second, 0);
    ASSERT_TRUE(cluster().RestartMaster(first)) << cluster().LastFailure();
    const auto alone = WaitForMembership(1);
    ASSERT_EQ(alone.size(), 1u);
    ASSERT_EQ(alone.front().master_id, members[1].master_id);
    EXPECT_GT(alone.front().create_revision, members.back().create_revision);
    ASSERT_NO_FATAL_FAILURE(ExpectOwnershipChanges(before));

    ASSERT_TRUE(cluster().RestartMaster(second)) << cluster().LastFailure();
    const auto recovered = WaitForMembership(2, members[2].master_id);
    ASSERT_EQ(recovered.size(), 2u);
    EXPECT_EQ(recovered.front().master_id, alone.front().master_id);
    EXPECT_EQ(recovered.front().create_revision, alone.front().create_revision);
    ASSERT_TRUE(WaitForLeader(recovered.front()));
    ASSERT_TRUE(WaitAllPartitionsStable(120)) << cluster().LastFailure();
    ExpectOwnershipChanges(before, members[2].master_id);
}

class SubmasterStandbyOnlyFaultTest : public SubmasterControlPlaneFaultTest {
   protected:
    void ConfigureCluster(SubmasterClusterOptions& opts) override {
        opts.numMasters = 4;
        opts.standbyCopies = 2;
        opts.startClusterInSetUp = false;
        opts.masterEnvs = {{{"MOONCAKE_HOST_ID", "host-a"}},
                           {{"MOONCAKE_HOST_ID", "host-a"}},
                           {{"MOONCAKE_HOST_ID", "host-b"}},
                           {{"MOONCAKE_HOST_ID", "host-c"}}};
    }
};

TEST_F(SubmasterStandbyOnlyFaultTest,
       AssignedStandbyFailureDoesNotElectOrMove) {
    for (uint32_t i = 0; i < 3; ++i) {
        ASSERT_TRUE(cluster().StartMaster(i)) << cluster().LastFailure();
    }
    ASSERT_TRUE(cluster().WaitAllMastersReady(120)) << cluster().LastFailure();
    ASSERT_TRUE(WaitAllPartitionsStable(120)) << cluster().LastFailure();
    const auto initial = LoadMasters();
    ASSERT_EQ(initial.size(), 3u);
    ASSERT_NO_FATAL_FAILURE(PauseAutomaticMigration(initial.front()));
    const auto before = LoadPartitions();

    ASSERT_TRUE(cluster().StartMaster(3)) << cluster().LastFailure();
    const auto with_joiner = WaitForMembership(4);
    ASSERT_EQ(with_joiner.size(), 4u);
    ASSERT_EQ(with_joiner.back().master_id, MasterId(3));
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] {
            const auto health = cluster().AdminHealthOf(3);
            return health.parsed && !health.serviceReady &&
                   health.role == "standby" && health.haState != "starting";
        },
        kDefaultWaitMs, 500));
    const auto standby = MasterId(3);
    const auto has_standby = [&](const auto& assignment) {
        return std::find(assignment.standby_ids.begin(),
                         assignment.standby_ids.end(),
                         standby) != assignment.standby_ids.end();
    };
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] {
            const auto assignments = LoadPartitions();
            return std::any_of(assignments.begin(), assignments.end(),
                               has_standby);
        },
        kDefaultWaitMs, 500));
    ASSERT_NO_FATAL_FAILURE(ExpectOwnershipChanges(before));

    cluster().KillMaster(3);
    const auto survivors = WaitForMembership(3, standby);
    ASSERT_EQ(survivors.size(), 3u);
    EXPECT_EQ(survivors.front().master_id, initial.front().master_id);
    EXPECT_EQ(survivors.front().create_revision,
              initial.front().create_revision);
    EXPECT_TRUE(WaitForLeader(survivors.front()));
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] {
            const auto assignments = LoadPartitions();
            return assignments.size() == cvm::kPartitionCount &&
                   std::none_of(assignments.begin(), assignments.end(),
                                has_standby);
        },
        kDefaultWaitMs, 500));
    EXPECT_TRUE(WaitAllPartitionsStable(120)) << cluster().LastFailure();
    ExpectOwnershipChanges(before);
}

class SubmasterEtcdQuorumFaultTest : public SubmasterControlPlaneFaultTest {
   protected:
    void ConfigureCluster(SubmasterClusterOptions& opts) override {
        opts.numEtcd = 3;
        opts.masterFlags["default_kv_lease_ttl"] = "60s";
    }

    bool ProbeEtcd() {
        return EtcdHelper::ProbeQuorum(cvm::ClusterMetaKey(cluster().ns()),
                                       800);
    }

    bool WaitForFrozenAssignment(const cvm::PartitionAssign& before) {
        const auto key =
            cvm::AssignmentKey(cluster().ns(), before.partition_id);
        return cluster().WaitForExpectedResult(
            [&] {
                std::string raw;
                EtcdRevisionId mod = 0;
                EtcdRevisionId read = 0;
                cvm::PartitionAssign observed;
                return EtcdHelper::GetRevisioned(key, true, raw, mod, read) ==
                           ErrorCode::OK &&
                       cvm::EtcdViewStore::DeserializePartitionAssign(
                           raw, observed) == ErrorCode::OK &&
                       mod == before.mod_revision &&
                       observed.primary_id == before.primary_id &&
                       observed.epoch == before.epoch &&
                       observed.state == before.state;
            },
            15000, 500);
    }

    bool WaitForControlFreeze(
        const std::vector<cvm::MasterRegistration>& members,
        std::string_view failed = std::string_view{}) {
        return cluster().WaitForExpectedResult(
            [&] {
                for (const auto& member : members) {
                    if (member.master_id == failed) continue;
                    const int index = MasterIndexOf(member.master_id);
                    if (index < 0) return false;
                    const auto status = RebalanceStatus(index);
                    if (status != "not_ready_as_leader" &&
                        status != "refreshing") {
                        return false;
                    }
                }
                return true;
            },
            20000, 500);
    }
};

TEST_F(SubmasterEtcdQuorumFaultTest,
       EtcdMemberCrashWithQuorumKeepsTermAndOwners) {
    if (!cluster().options().etcdEndpoints.empty()) {
        GTEST_SKIP() << "requires test-owned etcd processes";
    }
    const auto members = LoadMasters();
    ASSERT_EQ(members.size(), 3u);
    ASSERT_NO_FATAL_FAILURE(PauseAutomaticMigration(members.front()));
    ASSERT_TRUE(EnsureClient()) << clientError();
    const auto key = NewKey("etcd-minority");
    ASSERT_EQ(Put(key, "before"), ErrorCode::OK);
    const auto before = LoadPartitions();
    const auto partition_id = PartitionOf(key);
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] { return DurableBatchId(partition_id).value_or(0) > 0; }, kDefaultWaitMs))
        << DescribePartition(partition_id);
    const auto durable = DurableBatchId(partition_id);
    ASSERT_TRUE(durable.has_value());

    const auto fault_started = std::chrono::steady_clock::now();
    ASSERT_TRUE(cluster().KillEtcdMember(0)) << cluster().LastFailure();
    ASSERT_TRUE(cluster().WaitForExpectedResult([&] { return ProbeEtcd(); },
                                                15000, 500));
    const auto post_fault_key = NewKeyOnPartition(partition_id);
    ASSERT_FALSE(post_fault_key.empty());
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] { return Put(post_fault_key, "quorum-write") == ErrorCode::OK; },
        kDefaultWaitMs, 500));
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] {
            return std::chrono::steady_clock::now() - fault_started >=
                       std::chrono::seconds(4) &&
                   DurableBatchId(partition_id).value_or(0) > *durable;
        },
        kDefaultWaitMs, 500));

    const auto survivors = WaitForMembership(3);
    ASSERT_EQ(survivors.size(), 3u);
    EXPECT_EQ(survivors.front().master_id, members.front().master_id);
    EXPECT_EQ(survivors.front().create_revision,
              members.front().create_revision);
    EXPECT_TRUE(WaitForLeader(survivors.front()));
    ExpectOwnershipChanges(before);
    EXPECT_TRUE(WaitGetEquals(key, "before"));
    EXPECT_TRUE(WaitGetEquals(post_fault_key, "quorum-write"));
}

TEST_F(SubmasterEtcdQuorumFaultTest,
       LossOfEtcdQuorumFreezesLayoutUntilRecovery) {
    if (!cluster().options().etcdEndpoints.empty()) {
        GTEST_SKIP() << "requires test-owned etcd processes";
    }
    const auto members = LoadMasters();
    ASSERT_EQ(members.size(), 3u);
    ASSERT_NO_FATAL_FAILURE(PauseAutomaticMigration(members.front()));
    ASSERT_TRUE(EnsureClient()) << clientError();
    const auto key = NewKey("etcd-quorum");
    ASSERT_EQ(Put(key, "before"), ErrorCode::OK);
    const auto before = LoadPartitions();
    const auto route = LoadRoute();
    ASSERT_TRUE(route.has_value());
    const auto watched = LoadPartition(PartitionOf(key));
    ASSERT_TRUE(watched.has_value());
    ASSERT_GT(watched->mod_revision, 0);

    ASSERT_TRUE(cluster().StopEtcdMember(1)) << cluster().LastFailure();
    ASSERT_TRUE(cluster().StopEtcdMember(2)) << cluster().LastFailure();
    EXPECT_FALSE(ProbeEtcd());
    EXPECT_TRUE(WaitForControlFreeze(members));
    EXPECT_TRUE(WaitForFrozenAssignment(*watched))
        << "partition " << watched->partition_id;
    EXPECT_EQ(Exists(key), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);

    cluster().ContEtcd();
    ASSERT_TRUE(cluster().WaitForExpectedResult([&] { return ProbeEtcd(); },
                                                30000, 500));
    const auto recovered = WaitForMembership(3);
    ASSERT_EQ(recovered.size(), 3u);
    EXPECT_GE(recovered.front().create_revision,
              members.front().create_revision);
    ASSERT_TRUE(WaitForLeader(recovered.front()));
    ASSERT_TRUE(WaitAllPartitionsStable(120)) << cluster().LastFailure();
    ExpectOwnershipChanges(before);
    const auto restored_route = LoadRoute();
    ASSERT_TRUE(restored_route.has_value());
    EXPECT_EQ(restored_route->version, route->version);
    const auto after = NewKeyOnPartition(PartitionOf(key));
    ASSERT_FALSE(after.empty());
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] { return Put(after, "after-quorum") == ErrorCode::OK; },
        kDefaultWaitMs, 500));
    EXPECT_TRUE(WaitGetEquals(after, "after-quorum"));
}

class SubmasterCorrelatedFaultTest
    : public SubmasterEtcdQuorumFaultTest,
      public ::testing::WithParamInterface<bool> {};

TEST_P(SubmasterCorrelatedFaultTest,
       SubmasterCrashIsHandledAfterQuorumReturns) {
    if (!cluster().options().etcdEndpoints.empty()) {
        GTEST_SKIP() << "requires test-owned etcd processes";
    }
    const auto members = LoadMasters();
    ASSERT_EQ(members.size(), 3u);
    ASSERT_NO_FATAL_FAILURE(PauseAutomaticMigration(members.front()));
    const auto& victim = members[GetParam() ? 0 : 1];
    const int index = MasterIndexOf(victim.master_id);
    ASSERT_GE(index, 0);
    ASSERT_TRUE(EnsureClient()) << clientError();
    const auto before = LoadPartitions();
    const auto affected =
        std::find_if(before.begin(), before.end(), [&](const auto& assignment) {
            return assignment.primary_id == victim.master_id;
        });
    const auto unaffected =
        std::find_if(before.begin(), before.end(), [&](const auto& assignment) {
            return assignment.primary_id == members.back().master_id;
        });
    ASSERT_NE(affected, before.end());
    ASSERT_NE(unaffected, before.end());
    const auto affected_key = NewKeyOnPartition(affected->partition_id);
    const auto unaffected_key = NewKeyOnPartition(unaffected->partition_id);
    ASSERT_FALSE(affected_key.empty());
    ASSERT_FALSE(unaffected_key.empty());
    ASSERT_EQ(Put(affected_key, "affected"), ErrorCode::OK);
    const auto unaffected_store = AddWriteStore();
    ASSERT_TRUE(unaffected_store.has_value()) << clientError();
    ASSERT_EQ(PutOnSegment(unaffected_key, "unaffected",
                           unaffected_store->segment),
              ErrorCode::OK);
    ASSERT_TRUE(WaitStandbyCaughtUp(affected->partition_id));

    ASSERT_TRUE(cluster().StopEtcdMember(1)) << cluster().LastFailure();
    ASSERT_TRUE(cluster().StopEtcdMember(2)) << cluster().LastFailure();
    ASSERT_TRUE(WaitForControlFreeze(members));
    ASSERT_FALSE(ProbeEtcd());
    cluster().KillMaster(index);
    ASSERT_TRUE(cluster().MasterExitStatus(index, 5000).has_value());
    const auto crashed_at = std::chrono::steady_clock::now();
    // Hold the partition past the failed master's normal registration TTL.
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] {
            return std::chrono::steady_clock::now() - crashed_at >=
                   std::chrono::seconds(4);
        },
        8000, 200));
    EXPECT_TRUE(WaitForControlFreeze(members, victim.master_id));
    EXPECT_TRUE(WaitForFrozenAssignment(*affected))
        << "partition " << affected->partition_id;
    for (const auto& member : members) {
        if (member.master_id == victim.master_id ||
            member.master_id == members.front().master_id) {
            continue;
        }
        const int observer = MasterIndexOf(member.master_id);
        ASSERT_GE(observer, 0);
        EXPECT_FALSE(cluster().MasterLogContains(observer,
                                                 "CvmController became leader"))
            << cluster().MasterLog(observer);
    }
    // Use an RPC that needs SubMaster metadata even though this partition's
    // owner is still alive. Validate its bytes after quorum returns.
    EXPECT_EQ(Exists(unaffected_key), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);

    cluster().ContEtcd();
    ASSERT_TRUE(cluster().WaitForExpectedResult([&] { return ProbeEtcd(); },
                                                30000, 500));
    const auto recovered = WaitForMembership(2, victim.master_id);
    ASSERT_EQ(recovered.size(), 2u);
    EXPECT_GE(recovered.front().create_revision,
              members.front().create_revision);
    if (GetParam()) {
        EXPECT_GT(recovered.front().create_revision,
                  members.front().create_revision);
    }
    ASSERT_TRUE(WaitForLeader(recovered.front()));
    ASSERT_TRUE(WaitAllPartitionsStable(120)) << cluster().LastFailure();
    ExpectOwnershipChanges(before, victim.master_id);
    EXPECT_TRUE(WaitGetEquals(affected_key, "affected"));
    EXPECT_TRUE(WaitGetEquals(unaffected_key, "unaffected"));
}

INSTANTIATE_TEST_SUITE_P(DuringEtcdQuorumLoss, SubmasterCorrelatedFaultTest,
                         ::testing::Bool(),
                         [](const ::testing::TestParamInfo<bool>& info) {
                             return info.param ? "CvmLeaderCrashes"
                                               : "FollowerCrashes";
                         });

}  // namespace
}  // namespace mooncake::st
