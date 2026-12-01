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

// ST cases of the CVM controller HTTP API that drives partition placement:
// the dry-run preview, pause / resume of the automatic rebalance, pinning a
// partition to a member and the manual reshard. Pin and reshard move a
// partition to another member as a planned migration that keeps its data.

#include <algorithm>
#include <chrono>
#include <string>

#include <glog/logging.h>
#if __has_include(<jsoncpp/json/json.h>)
#include <jsoncpp/json/json.h>
#else
#include <json/json.h>
#endif

#include "cvm/cvm_keys.h"
#include "cvm/cvm_types.h"
#include "cvm/etcd_view_store.h"
#include "etcd_helper.h"
#include "master_client.h"
#include "submaster/submaster_test_base.h"

namespace mooncake {
namespace st {
namespace {

constexpr int32_t kStable = static_cast<int32_t>(cvm::PartitionState::kStable);
constexpr int kMigrationTimeoutMs = 180000;

class SubmasterRebalanceTest : public SubmasterTestBase {
   protected:
    struct Preview {
        int status = 0;
        std::string rebalanceStatus;  // X-Mooncake-Rebalance-Status
        std::string body;
        std::string error;
    };

    Preview DryRun() {
        std::vector<cvm::MasterRegistration> members;
        ViewVersionId revision = 0;
        const auto error = cvm::EtcdViewStore::LoadAllMasters(
            cluster().ns(), members, revision);
        if (error != ErrorCode::OK) {
            return {0, {}, {}, toString(error)};
        }
        if (members.empty()) {
            return {0, {}, {}, "no registered CVM members"};
        }
        const auto first = std::min_element(members.begin(), members.end(),
                                            cvm::MasterRegistrationLess);
        const int leader = MasterIndexOf(first->master_id);
        if (leader < 0) {
            return {0, {}, {}, "CVM leader is outside the test cluster"};
        }
        const auto resp = cluster().CvmPost(leader, "/rebalance?dry_run=true");
        return {resp.status,
                resp.Header("X-Mooncake-Rebalance-Status").value_or(""),
                resp.body, resp.error};
    }

    // "no_eligible_move" of a balanced cluster, tolerating the transient
    // statuses before the members are stable.
    bool WaitNoEligibleMove() {
        Preview last;
        const bool settled = cluster().WaitForExpectedResult(
            [&] {
                last = DryRun();
                return last.status == 200 &&
                       last.rebalanceStatus == "no_eligible_move" &&
                       last.body == "[]";
            },
            120000);
        if (!settled) {
            LOG(WARNING) << "Dry-run did not settle: http_status=" << last.status
                         << ", rebalance_status=" << last.rebalanceStatus
                         << ", body=" << last.body << ", error=" << last.error;
        }
        return settled;
    }

    // First member that does not own the partition.
    std::string OtherMember(uint32_t partition_id) {
        const auto assign = LoadPartition(partition_id);
        EXPECT_TRUE(assign.has_value());
        for (uint32_t i = 0; i < cluster().MasterCount(); ++i) {
            if (!assign || cluster().master(i).id != assign->primary_id) {
                return cluster().master(i).id;
            }
        }
        return std::string();
    }

    static bool HasPartitionTarget(const std::vector<cvm::PinnedPartition>& partitions,
                          uint32_t partition_id, const std::string& target) {
        return std::any_of(partitions.begin(), partitions.end(),
                           [&](const cvm::PinnedPartition& pinned) {
                               return pinned.partition_id == partition_id &&
                                      pinned.target_id == target;
                           });
    }

    // Common tail of the planned-migration cases: the partition is owned by
    // the target at epoch + 1, without cold reset, and its data survived.
    void ExpectPlannedMove(uint32_t partition_id, const std::string &source,
                           const std::string &target, uint64_t epoch,
                           uint64_t coldEpoch, const std::string &key,
                           const std::string &value) {
        const bool moved = WaitPrimaryIs(partition_id, target, kMigrationTimeoutMs);
        ASSERT_TRUE(moved) << "partition " << partition_id << " was not handed over to "
                           << target << ", " << DescribePartition(partition_id);
        const auto after = LoadPartition(partition_id);
        ASSERT_TRUE(after.has_value());
        EXPECT_EQ(after->epoch, epoch + 1);
        EXPECT_EQ(after->cold_epoch, coldEpoch)
            << "a planned migration must not cold reset";
        EXPECT_TRUE(after->migrating_to_id.empty()) << after->migrating_to_id;
        EXPECT_EQ(FenceValue(partition_id), target + "|" + std::to_string(epoch + 1));

        const auto intents = LoadReshardIntents();
        EXPECT_TRUE(std::none_of(
            intents.begin(), intents.end(),
            [&](const auto& intent) { return intent.partition_id == partition_id; }))
            << "stable transaction did not clear the reshard intent";
        const auto event = "event=partition_migration_intent partition_id=" +
                           std::to_string(partition_id) + " from=" + source +
                           " to=" + target + " ";
        EXPECT_TRUE(cluster().WaitForExpectedResult(
            [&] {
                for (uint32_t i = 0; i < cluster().MasterCount(); ++i) {
                    if (cluster().MasterLogContains(i, event)) {
                        return true;
                    }
                }
                return false;
            },
            kDefaultWaitMs))
            << event;

        ASSERT_TRUE(WaitRouteOwnerIs(partition_id, target))
            << "route table was not republished";
        ASSERT_TRUE(WaitGetEquals(key, value))
            << DescribePartition(partition_id) << " exists=" << toString(Exists(key))
            << " value=" << Get(key).value_or("<unreadable>");
        const auto write_store = AddWriteStore();
        ASSERT_TRUE(write_store.has_value()) << clientError();
        const auto fresh = NewKeyOnPartition(partition_id);
        ASSERT_FALSE(fresh.empty());
        ASSERT_EQ(PutOnSegment(fresh, "after-move", write_store->segment),
                  ErrorCode::OK);
        EXPECT_TRUE(WaitGetEquals(fresh, "after-move"));
        EXPECT_TRUE(WaitGetEquals(key, value));
    }
};

class SubmasterRebalanceBudgetTest : public SubmasterRebalanceTest {
   protected:
    void ConfigureCluster(SubmasterClusterOptions& opts) override {
        opts.numMasters = 4;
    }
};

// GET /partitions publishes the layout with the rebalance gate.
Json::Value GetRingSlots(SubmasterCluster &cluster) {
    const auto resp = cluster.CvmGet(0, "/partitions");
    EXPECT_EQ(resp.status, 200) << resp.error << " " << resp.body;
    Json::Value root;
    Json::CharReaderBuilder reader;
    std::string errors;
    std::istringstream stream(resp.body);
    EXPECT_TRUE(Json::parseFromStream(reader, stream, &root, &errors))
        << errors;
    return root;
}

}  // namespace

// A balanced cluster has nothing to move. The preview is served as 200 with
// the decision in X-Mooncake-Rebalance-Status and an empty plan as body.
TEST_F(SubmasterRebalanceTest, DryRunReportsNoEligibleMoveOnABalancedCluster) {
    EXPECT_TRUE(WaitNoEligibleMove())
        << "dry run never settled on no_eligible_move";
}

// pause / resume flip rebalance_paused in the control record; the gate is
// visible in the preview and in /partitions.
TEST_F(SubmasterRebalanceTest, PauseAndResumeGateTheAutomaticRebalance) {
    const auto pause = cluster().CvmPost(0, "/rebalance/pause");
    ASSERT_EQ(pause.status, 200) << pause.error << " " << pause.body;
    EXPECT_EQ(pause.body, R"({"status":"OK"})");
    EXPECT_TRUE(cluster().WaitForExpectedResult(
        [&] {
            const auto control = LoadRebalanceControl();
            return control.has_value() && control->paused;
        },
        10000))
        << "control record was not paused";

    EXPECT_TRUE(cluster().WaitForExpectedResult(
        [&] {
            const auto preview = DryRun();
            return preview.status == 200 && preview.rebalanceStatus == "paused";
        },
        10000))
        << "dry run does not report the gate";
    const auto slots = GetRingSlots(cluster());
    EXPECT_TRUE(slots["rebalance_paused"].asBool());
    EXPECT_EQ(slots["partition_count"].asUInt(),
              static_cast<uint32_t>(cvm::kPartitionCount));
    ASSERT_TRUE(slots["partitions"].isArray());
    ASSERT_EQ(slots["partitions"].size(), cvm::kPartitionCount);
    for (const auto &partition : slots["partitions"]) {
        ASSERT_TRUE(partition["primary"].isString())
            << partition.toStyledString();
        EXPECT_EQ(partition["state"].asString(), "kStable")
            << partition.toStyledString();
    }

    const auto resume = cluster().CvmPost(0, "/rebalance/resume");
    ASSERT_EQ(resume.status, 200) << resume.error << " " << resume.body;
    EXPECT_EQ(resume.body, R"({"status":"OK"})");
    EXPECT_TRUE(cluster().WaitForExpectedResult(
        [&] {
            const auto control = LoadRebalanceControl();
            return control.has_value() && !control->paused;
        },
        10000))
        << "control record was not resumed";
    EXPECT_TRUE(WaitNoEligibleMove()) << "dry run still gated after resume";
}

// Pinning a partition to a member moves it there as a planned migration; the
// partition keeps its data and stays pinned afterwards.
TEST_F(SubmasterRebalanceTest, PinMovesThePartitionAndKeepsData) {
    ASSERT_TRUE(EnsureClient()) << clientError();
    const std::string key = NewKey("pinned");
    const std::string value = "pin-me";
    ASSERT_EQ(Put(key, value), ErrorCode::OK);
    const uint32_t partition_id = PartitionOf(key);
    const auto before = LoadPartition(partition_id);
    ASSERT_TRUE(before.has_value());
    ASSERT_EQ(before->state, kStable);
    const std::string source = before->primary_id;
    const std::string target = OtherMember(partition_id);
    ASSERT_FALSE(target.empty());
    ASSERT_NE(source, target);

    const auto resp =
        cluster().CvmPost(0, "/partition/" + std::to_string(partition_id) +
                                 "/pin?target=" + target + "&force=true");
    ASSERT_EQ(resp.status, 200) << resp.error << " " << resp.body;
    EXPECT_EQ(resp.body, R"({"status":"OK"})");
    EXPECT_TRUE(cluster().WaitForExpectedResult(
        [&] {
            const auto control = LoadRebalanceControl();
            return control.has_value() &&
                   HasPartitionTarget(control->pinned, partition_id, target);
        },
        10000))
        << "pin was not recorded";

    ExpectPlannedMove(partition_id, source, target, before->epoch, before->cold_epoch,
                      key, value);

    // The pin outlives the migration, so the automatic rebalance leaves the
    // partition where the administrator put it.
    const auto control = LoadRebalanceControl();
    ASSERT_TRUE(control.has_value());
    EXPECT_TRUE(HasPartitionTarget(control->pinned, partition_id, target));
    EXPECT_FALSE(HasPartitionTarget(control->manual_queue, partition_id, target))
        << "the migration request was not consumed";
}

// POST /reshard moves a partition to another member without a pin.
TEST_F(SubmasterRebalanceTest, ManualReshardMovesThePartitionAndKeepsData) {
    ASSERT_TRUE(EnsureClient()) << clientError();
    const std::string key = NewKey("reshard");
    const std::string value = "reshard-me";
    ASSERT_EQ(Put(key, value), ErrorCode::OK);
    const uint32_t partition_id = PartitionOf(key);
    const auto before = LoadPartition(partition_id);
    ASSERT_TRUE(before.has_value());
    ASSERT_EQ(before->state, kStable);
    const std::string source = before->primary_id;
    const std::string target = OtherMember(partition_id);
    ASSERT_FALSE(target.empty());
    ASSERT_NE(source, target);

    const auto resp =
        cluster().CvmPost(0, "/reshard?partition_id=" + std::to_string(partition_id) +
                                 "&target=" + target);
    ASSERT_EQ(resp.status, 200) << resp.error << " " << resp.body;
    EXPECT_EQ(resp.body, R"({"status":"accepted"})");

    ExpectPlannedMove(partition_id, source, target, before->epoch, before->cold_epoch,
                      key, value);

    // Not a pin: nothing is pinned after a plain reshard.
    const auto control = LoadRebalanceControl();
    ASSERT_TRUE(control.has_value());
    EXPECT_FALSE(HasPartitionTarget(control->pinned, partition_id, target));
}

// Malformed and impossible requests are rejected without touching the
// control record.
TEST_F(SubmasterRebalanceBudgetTest, FaultTakeoverBypassesFullMigrationBudget) {
    const auto members = LoadMasters();
    ASSERT_EQ(members.size(), 4u);
    const auto& donor = members[0].master_id;
    const auto& receiver1 = members[1].master_id;
    const auto& receiver2 = members[2].master_id;
    const auto& old_owner = members[3].master_id;
    const int leader = MasterIndexOf(donor);
    const int victim = MasterIndexOf(old_owner);
    ASSERT_GE(leader, 0);
    ASSERT_GE(victim, 0);

    std::vector<cvm::PartitionAssign> plans;
    std::optional<cvm::PartitionAssign> failing;
    for (const auto& assignment : LoadPartitions()) {
        if (assignment.primary_id == donor && plans.size() < 3) {
            plans.push_back(assignment);
        } else if (!failing && assignment.primary_id == old_owner) {
            failing = assignment;
        }
    }
    ASSERT_EQ(plans.size(), 3u);
    ASSERT_TRUE(failing.has_value());
    ASSERT_FALSE(failing->standby_ids.empty());
    ASSERT_EQ(cluster().CvmPost(leader, "/rebalance/pause").status, 200);

    // Keep the receivers in prewarm while allowing the CVM to process intents.
    const auto mount_activity = cvm::VSegmentMountActivityKey(cluster().ns());
    const auto until =
        std::chrono::duration_cast<std::chrono::milliseconds>(
            (std::chrono::system_clock::now() + std::chrono::minutes(10))
                .time_since_epoch())
            .count();
    const auto marker = std::to_string(until);
    using Compare = EtcdHelper::TxnCompareKind;
    ASSERT_EQ(
        EtcdHelper::TxnCompareAndPut({{mount_activity, Compare::kKeyNotExists}},
                                     {{mount_activity, marker}}),
        ErrorCode::OK);

    Json::Value requests(Json::arrayValue);
    const std::vector<std::string> targets{receiver1, receiver2, receiver1};
    for (size_t i = 0; i < plans.size(); ++i) {
        Json::Value item(Json::objectValue);
        item["partition_id"] = Json::UInt(plans[i].partition_id);
        item["target"] = targets[i];
        requests.append(item);
    }
    Json::StreamWriterBuilder writer;
    const auto response = cluster().CvmPost(
        leader, "/reshard/batch", Json::writeString(writer, requests));
    ASSERT_EQ(response.status, 200) << response.body << " " << response.error;
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] {
            const auto intents = LoadReshardIntents();
            const auto control = LoadRebalanceControl();
            return intents.size() == 2 && control &&
                   control->manual_queue.size() == 1 &&
                   control->manual_queue.front().partition_id ==
                       plans.back().partition_id;
        },
        kDefaultWaitMs))
        << cluster().MasterLog(leader);

    cluster().KillMaster(victim);
    ASSERT_TRUE(
        WaitPrimaryIs(failing->partition_id, failing->standby_ids.front()))
        << DescribePartition(failing->partition_id);
    const auto recovered = LoadPartition(failing->partition_id);
    ASSERT_TRUE(recovered.has_value());
    EXPECT_EQ(recovered->epoch, failing->epoch + 1);
    EXPECT_EQ(recovered->cold_epoch, failing->cold_epoch);
    EXPECT_EQ(LoadReshardIntents().size(), 2u);
    const auto control = LoadRebalanceControl();
    ASSERT_TRUE(control.has_value());
    ASSERT_EQ(control->manual_queue.size(), 1u);
    EXPECT_EQ(control->manual_queue.front().partition_id,
              plans.back().partition_id);

    ASSERT_EQ(EtcdHelper::TxnCompareAndPut(
                  {{mount_activity, Compare::kValueEquals, marker}}, {},
                  {mount_activity}),
              ErrorCode::OK);
    for (size_t i = 0; i < plans.size(); ++i) {
        ASSERT_TRUE(WaitPrimaryIs(plans[i].partition_id, targets[i]))
            << DescribePartition(plans[i].partition_id);
        const auto after = LoadPartition(plans[i].partition_id);
        ASSERT_TRUE(after.has_value());
        EXPECT_EQ(after->epoch, plans[i].epoch + 1);
    }
    EXPECT_TRUE(LoadReshardIntents().empty());
}

enum class MigrationFault {
    kReceiverCrash,
    kDonorCrash,
    kLeaderCrash,
    kEtcdPause
};

class SubmasterMigrationFaultTest
    : public SubmasterRebalanceBudgetTest,
      public ::testing::WithParamInterface<MigrationFault> {
   protected:
    int GetTestCaseTimeoutSecs() const override { return 420; }

    void ConfigureCluster(SubmasterClusterOptions& opts) override {
        SubmasterRebalanceBudgetTest::ConfigureCluster(opts);
        opts.masterFlags["default_kv_lease_ttl"] = "60s";
    }
};

TEST_P(SubmasterMigrationFaultTest, RecoversPersistedMigrationFromPrewarm) {
    const auto fault = GetParam();
    if (fault == MigrationFault::kEtcdPause &&
        !cluster().options().etcdEndpoints.empty()) {
        GTEST_SKIP() << "requires test-owned etcd processes";
    }

    const auto members = LoadMasters();
    ASSERT_EQ(members.size(), 4u);
    const auto& original_leader = members[0];
    const auto& donor = members[1];
    const int leader = MasterIndexOf(original_leader.master_id);
    const int donor_index = MasterIndexOf(donor.master_id);
    ASSERT_GE(leader, 0);
    ASSERT_GE(donor_index, 0);
    ASSERT_EQ(cluster().CvmPost(leader, "/rebalance/pause").status, 200);

    const auto layout = LoadPartitions();
    const auto before =
        std::find_if(layout.begin(), layout.end(), [&](const auto& a) {
            return a.primary_id == donor.master_id &&
                   a.standby_ids.size() == 1 &&
                   a.standby_ids.front() != original_leader.master_id;
        });
    ASSERT_NE(before, layout.end());
    const auto partition_id = before->partition_id;
    const auto receiver = before->standby_ids.front();
    const int receiver_index = MasterIndexOf(receiver);
    ASSERT_GE(receiver_index, 0);
    ASSERT_TRUE(EnsureClient()) << clientError();
    const auto key = NewKeyOnPartition(partition_id);
    ASSERT_FALSE(key.empty());
    ASSERT_EQ(Put(key, "before-migration-fault"), ErrorCode::OK);
    ASSERT_TRUE(WaitStandbyCaughtUp(partition_id)) << DescribePartition(partition_id);

    // A donor-only mount holds the genuine prewarm gate. Remounts of real
    // Store segments can continue without releasing this barrier.
    cvm::MountEntry missing_on_receiver;
    missing_on_receiver.segment_id = "st-prewarm-donor-only";
    const auto mount_key = cvm::SnapshotSegmentMountKey(
        cluster().ns(), donor.master_id, missing_on_receiver.segment_id);
    std::string mount_record;
    ST_ASSERT_OK(cvm::EtcdViewStore::SerializeMountEntry(
        missing_on_receiver, mount_record));
    using Compare = EtcdHelper::TxnCompareKind;
    ASSERT_EQ(EtcdHelper::TxnCompareAndPut(
                  {{mount_key, Compare::kKeyNotExists}},
                  {{mount_key, mount_record}}),
              ErrorCode::OK);

    const auto response = cluster().CvmPost(
        leader, "/reshard?partition_id=" + std::to_string(partition_id) +
                    "&target=" + receiver);
    ASSERT_EQ(response.status, 200) << response.error << " " << response.body;
    const auto intent_key = cvm::ReshardIntentKey(cluster().ns(), partition_id);
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] {
            const auto assignment = LoadPartition(partition_id);
            return assignment && assignment->primary_id == donor.master_id &&
                   assignment->epoch == before->epoch &&
                   assignment->state == kStable &&
                   assignment->migrating_to_id == receiver &&
                   !EtcdGet(intent_key).empty();
        },
        kDefaultWaitMs, 500))
        << DescribePartition(partition_id);
    const auto accepted_intent = EtcdGet(intent_key);
    ASSERT_FALSE(accepted_intent.empty());

    int victim = -1;
    switch (fault) {
        case MigrationFault::kReceiverCrash:
            victim = receiver_index;
            break;
        case MigrationFault::kDonorCrash:
            victim = donor_index;
            break;
        case MigrationFault::kLeaderCrash:
            victim = leader;
            break;
        case MigrationFault::kEtcdPause:
            break;
    }
    if (victim >= 0) {
        cluster().KillMaster(victim);
    } else {
        cluster().StopEtcd();
        EXPECT_TRUE(cluster().WaitForExpectedResult(
            [&] {
                const auto state =
                    cluster().CvmPost(leader, "/rebalance?dry_run=true");
                const auto status = state.Header("X-Mooncake-Rebalance-Status");
                return state.status == 200 &&
                       (status == "not_ready_as_leader" ||
                        status == "refreshing") &&
                       !EtcdHelper::ProbeQuorum(mount_key, 800);
            },
            15000, 500));
        EXPECT_EQ(Get(key),
                  std::optional<std::string>("before-migration-fault"));
        cluster().ContEtcd();
        ASSERT_TRUE(cluster().WaitForExpectedResult(
            [&] { return EtcdHelper::ProbeQuorum(mount_key, 800); }, 30000,
            500));
    }

    if (fault == MigrationFault::kReceiverCrash) {
        ASSERT_TRUE(cluster().WaitForExpectedResult(
            [&] {
                const auto a = LoadPartition(partition_id);
                return a && a->state == kStable && a->migrating_to_id.empty() &&
                       a->migration_failures_ms.size() ==
                           before->migration_failures_ms.size() + 1;
            },
            kDefaultWaitMs, 500))
            << DescribePartition(partition_id);
    } else if (fault == MigrationFault::kDonorCrash) {
        ASSERT_TRUE(WaitPrimaryIs(partition_id, receiver)) << DescribePartition(partition_id);
    } else {
        if (fault == MigrationFault::kLeaderCrash) {
            const auto event =
                "CvmController became leader: master_id=" + donor.master_id +
                ", term=" + std::to_string(donor.create_revision) + "\n";
            ASSERT_TRUE(cluster().WaitForExpectedResult(
                [&] {
                    const auto response = cluster().CvmPost(
                        donor_index, "/rebalance?dry_run=true");
                    return response.status == 200 &&
                           response.Header("X-Mooncake-Rebalance-Status") ==
                               "paused" &&
                           cluster().MasterLogContains(donor_index, event);
                },
                kDefaultWaitMs, 500))
                << cluster().MasterLog(donor_index);
        }
        const auto frozen = LoadPartition(partition_id);
        ASSERT_TRUE(frozen.has_value());
        EXPECT_EQ(frozen->primary_id, donor.master_id);
        EXPECT_EQ(frozen->epoch, before->epoch);
        EXPECT_EQ(frozen->state, kStable);
        EXPECT_EQ(frozen->migrating_to_id, receiver);
        EXPECT_EQ(EtcdGet(intent_key), accepted_intent);
    }

    ASSERT_EQ(EtcdHelper::TxnCompareAndPut(
                  {{mount_key, Compare::kValueEquals, mount_record}}, {},
                  {mount_key}),
              ErrorCode::OK);
    const bool rolled_back = fault == MigrationFault::kReceiverCrash;
    ASSERT_TRUE(WaitPrimaryIs(partition_id, rolled_back ? donor.master_id : receiver))
        << DescribePartition(partition_id);
    const auto after = LoadPartition(partition_id);
    ASSERT_TRUE(after.has_value());
    EXPECT_EQ(after->epoch, before->epoch + (rolled_back ? 0 : 1));
    EXPECT_EQ(after->cold_epoch, before->cold_epoch);
    EXPECT_TRUE(after->migrating_to_id.empty());
    EXPECT_EQ(FenceValue(partition_id),
              after->primary_id + "|" + std::to_string(after->epoch));
    const auto intents = LoadReshardIntents();
    EXPECT_TRUE(std::none_of(
        intents.begin(), intents.end(),
        [partition_id](const auto& intent) { return intent.partition_id == partition_id; }));
    ASSERT_TRUE(WaitGetEquals(key, "before-migration-fault"))
        << DescribePartition(partition_id) << " exists=" << toString(Exists(key))
        << " value=" << Get(key).value_or("<unreadable>");
    const auto write_store = AddWriteStore();
    ASSERT_TRUE(write_store.has_value()) << clientError();
    const auto fresh = NewKeyOnPartition(partition_id);
    ASSERT_FALSE(fresh.empty());
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] {
            return PutOnSegment(fresh, "after-migration-fault",
                                write_store->segment) == ErrorCode::OK;
        },
        kDefaultWaitMs, 500));
    EXPECT_TRUE(WaitGetEquals(fresh, "after-migration-fault"));
    EXPECT_TRUE(WaitGetEquals(key, "before-migration-fault"));
}

INSTANTIATE_TEST_SUITE_P(
    FaultDuringPrewarm, SubmasterMigrationFaultTest,
    ::testing::Values(MigrationFault::kReceiverCrash,
                      MigrationFault::kDonorCrash, MigrationFault::kLeaderCrash,
                      MigrationFault::kEtcdPause),
    [](const ::testing::TestParamInfo<MigrationFault>& info) -> std::string {
        switch (info.param) {
            case MigrationFault::kReceiverCrash:
                return "ReceiverCrashes";
            case MigrationFault::kDonorCrash:
                return "DonorCrashes";
            case MigrationFault::kLeaderCrash:
                return "CvmLeaderCrashes";
            case MigrationFault::kEtcdPause:
                return "EtcdPauses";
        }
        return "Unknown";
    });

class SubmasterMigrationLagGateTest : public SubmasterRebalanceTest {
   protected:
    int GetTestCaseTimeoutSecs() const override { return 420; }

    void ConfigureCluster(SubmasterClusterOptions& opts) override {
        opts.masterFlags["submaster_standby_max_lag_batches"] = "0";
    }
};

// TC-F20. Both receiver mounts and independently reported replay progress
// are required before the donor is fenced for writes.
TEST_F(SubmasterMigrationLagGateTest, RemovingMountGateStillWaitsForReplay) {
    ASSERT_TRUE(EnsureClient()) << clientError();
    const auto key = NewKey("prewarm-lag");
    const auto partition = PartitionOf(key);
    ASSERT_EQ(Put(key, "before-prewarm"), ErrorCode::OK);
    ASSERT_TRUE(WaitStandbyCaughtUp(partition));
    const auto original = LoadPartition(partition);
    ASSERT_TRUE(original);
    ASSERT_FALSE(original->standby_ids.empty());
    const auto receiver = original->standby_ids.front();
    const auto owner = MasterIndexOf(original->primary_id);
    ASSERT_GE(owner, 0);
    const auto progress = cvm::PartitionStandbyProgressKey(
        cluster().ns(), partition, receiver);
    const auto applied = EtcdGet(progress);
    ASSERT_FALSE(applied.empty());
    ASSERT_NE(applied, "0");
    using Compare = EtcdHelper::TxnCompareKind;
    ST_ASSERT_OK(EtcdHelper::TxnCompareAndPut(
        {{progress, Compare::kValueEquals, applied}}, {{progress, "0", true}}));
    cvm::MountEntry donor_only;
    donor_only.segment_id = "st-prewarm-lag-donor-only";
    const auto mount = cvm::SnapshotSegmentMountKey(
        cluster().ns(), original->primary_id, donor_only.segment_id);
    std::string mounted;
    ST_ASSERT_OK(cvm::EtcdViewStore::SerializeMountEntry(donor_only, mounted));
    ST_ASSERT_OK(EtcdHelper::TxnCompareAndPut(
        {{mount, Compare::kKeyNotExists, {}}}, {{mount, mounted}}));
    const auto response = cluster().CvmPost(owner, "/reshard?partition_id=" +
        std::to_string(partition) + "&target=" + receiver);
    ASSERT_EQ(response.status, 200) << response.body;
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] {
            const auto a = LoadPartition(partition);
            return a && a->migrating_to_id == receiver && a->state == kStable;
        }, kDefaultWaitMs));
    ST_ASSERT_OK(EtcdHelper::TxnCompareAndPut(
        {{mount, Compare::kValueEquals, mounted}}, {}, {mount}));
    ASSERT_FALSE(cluster().WaitForExpectedResult(
        [&] {
            const auto a = LoadPartition(partition);
            return a && (a->state != kStable || a->primary_id != original->primary_id);
        }, 4000));
    EXPECT_EQ(Get(key), "before-prewarm");
    ST_ASSERT_OK(EtcdHelper::TxnCompareAndPut(
        {{progress, Compare::kValueEquals, "0"}}, {{progress, applied, true}}));
    ASSERT_TRUE(WaitPrimaryIs(partition, receiver));
    EXPECT_TRUE(WaitGetEquals(key, "before-prewarm"));
}

// TC-F11/TC-D08. Install both durable control-plane phases explicitly to
// keep the receiver from responding before the cutover fault is injected.
TEST_F(SubmasterRebalanceBudgetTest, ReceiverDeathAfterCutoverRecoversAgain) {
    ASSERT_TRUE(EnsureClient()) << clientError();
    const auto key = NewKey("cutover-receiver");
    const auto partition = PartitionOf(key);
    ASSERT_EQ(Put(key, "published-before-cutover"), ErrorCode::OK);
    ASSERT_TRUE(WaitStandbyCaughtUp(partition));
    const auto original = LoadPartition(partition);
    ASSERT_TRUE(original);
    ASSERT_FALSE(original->standby_ids.empty());
    const auto members = LoadMasters();
    ASSERT_EQ(members.size(), 4u);
    const auto receiver = original->standby_ids.front();
    const auto receiver_index = MasterIndexOf(receiver);
    ASSERT_GE(receiver_index, 0);
    const cvm::CvmWriteFence fence{members.front().master_id,
                                   members.front().create_revision};
    cvm::PartitionAssign outgoing;
    ST_ASSERT_OK(cvm::EtcdViewStore::CASSwitchPartitionOwner(
        cluster().ns(), *original, original->primary_id,
        cvm::PartitionState::kMigrating, receiver, outgoing, nullptr, fence));
    MasterClient donor(generate_uuid());
    ST_ASSERT_OK(donor.Connect(original->primary_id));
    const auto new_key = NewKeyOnPartition(partition);
    ASSERT_FALSE(new_key.empty());
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] {
            const auto write = donor.PutStart(new_key, {4096}, ReplicateConfig{});
            return !write && write.error() == ErrorCode::PARTITION_MIGRATING;
        }, kDefaultWaitMs));
    EXPECT_TRUE(donor.GetReplicaList(key));
    const auto barrier = LoadPartition(partition);
    ASSERT_TRUE(barrier);
    ASSERT_EQ(barrier->epoch, original->epoch);
    cluster().StopMaster(receiver_index);
    cvm::PartitionAssign cutover;
    const std::vector<std::string> backups{original->primary_id};
    ST_ASSERT_OK(cvm::EtcdViewStore::CASSwitchPartitionOwner(
        cluster().ns(), *barrier, receiver, cvm::PartitionState::kMigrating,
        {}, cutover, &backups, fence, original->primary_id));
    EXPECT_EQ(cutover.epoch, original->epoch + 1);
    EXPECT_EQ(FenceValue(partition), receiver + "|" + std::to_string(cutover.epoch));
    cluster().KillMaster(receiver_index);
    ASSERT_TRUE(WaitPrimaryIs(partition, original->primary_id));
    const auto recovered = LoadPartition(partition);
    ASSERT_TRUE(recovered);
    EXPECT_EQ(recovered->epoch, cutover.epoch + 1);
    EXPECT_EQ(recovered->cold_epoch, original->cold_epoch);
    EXPECT_TRUE(WaitGetEquals(key, "published-before-cutover"));
}

// TC-F13. Persist actual receiver-failure rollbacks across a CVM term change.
TEST_F(SubmasterRebalanceBudgetTest, MigrationFailuresSurviveLeaderChange) {
    const auto members = LoadMasters();
    ASSERT_EQ(members.size(), 4u);
    const auto initial_leader = MasterIndexOf(members.front().master_id);
    ASSERT_GE(initial_leader, 0);
    ASSERT_EQ(cluster().CvmPost(initial_leader, "/rebalance/pause").status, 200);
    const auto layout = LoadPartitions();
    const auto assignment = std::find_if(layout.begin(), layout.end(), [&](const auto& p) {
        return p.primary_id != members.front().master_id && !p.standby_ids.empty() &&
               p.standby_ids.front() != members.front().master_id;
    });
    ASSERT_NE(assignment, layout.end());
    const auto partition = assignment->partition_id;
    const auto receiver = assignment->standby_ids.front();
    const auto receiver_index = MasterIndexOf(receiver);
    ASSERT_GE(receiver_index, 0);
    const auto donor_index = MasterIndexOf(assignment->primary_id);
    ASSERT_GE(donor_index, 0);

    // Keep the donor in prewarm so the receiver can always be stopped before
    // the write barrier and cutover, even on a fast worker.
    cvm::MountEntry donor_only;
    donor_only.segment_id = "st-failure-history-donor-only";
    const auto mount = cvm::SnapshotSegmentMountKey(
        cluster().ns(), assignment->primary_id, donor_only.segment_id);
    std::string mounted;
    ST_ASSERT_OK(cvm::EtcdViewStore::SerializeMountEntry(donor_only, mounted));
    using Compare = EtcdHelper::TxnCompareKind;
    ST_ASSERT_OK(EtcdHelper::TxnCompareAndPut(
        {{mount, Compare::kKeyNotExists, {}}}, {{mount, mounted}}));

    std::vector<int64_t> recorded;
    for (size_t attempts = 1; attempts <= 3; ++attempts) {
        SCOPED_TRACE(attempts);
        const auto reshard = cluster().CvmPost(donor_index, "/reshard?partition_id=" +
            std::to_string(partition) + "&target=" + receiver);
        ASSERT_EQ(reshard.status, 200) << reshard.body;
        ASSERT_TRUE(cluster().WaitForExpectedResult(
            [&] {
                const auto p = LoadPartition(partition);
                return p && p->state == kStable && p->migrating_to_id == receiver;
            }, kDefaultWaitMs));
        cluster().KillMaster(receiver_index);
        ASSERT_TRUE(cluster().WaitForExpectedResult(
            [&] {
                const auto p = LoadPartition(partition);
                return p && p->state == kStable && p->migrating_to_id.empty() &&
                       p->migration_failures_ms.size() == attempts;
            }, kDefaultWaitMs)) << DescribePartition(partition);
        const auto rolled_back = LoadPartition(partition);
        ASSERT_TRUE(rolled_back);
        EXPECT_EQ(rolled_back->primary_id, assignment->primary_id);
        EXPECT_EQ(rolled_back->epoch, assignment->epoch);
        EXPECT_TRUE(std::equal(recorded.begin(), recorded.end(),
                               rolled_back->migration_failures_ms.begin()));
        recorded = rolled_back->migration_failures_ms;
        ASSERT_TRUE(cluster().RestartMaster(receiver_index)) << cluster().LastFailure();
        ASSERT_TRUE(cluster().WaitMasterRegistered(receiver_index, 30));

        if (attempts == 1) {
            cluster().KillMaster(initial_leader);
            ASSERT_TRUE(cluster().WaitForExpectedResult(
                [&] {
                    const auto current = LoadMasters();
                    return current.size() == 3 &&
                           current.front().create_revision > members.front().create_revision;
                }, kDefaultWaitMs));
            ASSERT_TRUE(WaitAllPartitionsStable(60));
            ASSERT_TRUE(cluster().RestartMaster(initial_leader)) << cluster().LastFailure();
            ASSERT_TRUE(cluster().WaitMasterRegistered(initial_leader, 30));
        }
    }
    const auto final_members = LoadMasters();
    ASSERT_FALSE(final_members.empty());
    const auto leader_index = MasterIndexOf(final_members.front().master_id);
    ASSERT_GE(leader_index, 0);
    EXPECT_TRUE(cluster().MasterLogContains(
        leader_index, "failures=3, auto_pinned=1")) << DescribePartition(partition);
}

TEST_F(SubmasterRebalanceTest, ReshardRejectsInvalidRequests) {
    const std::string member = MasterId(0);
    const auto control_key = cvm::RebalanceControlKey(cluster().ns());
    bool had_control = false;
    const auto before = EtcdGet(control_key, &had_control);
    struct Request {
        std::string path;
        int status;
        const char *needle;
    };
    const Request requests[] = {
        {"/reshard?target=" + member, 400, "invalid or missing partition_id"},
        {"/reshard?partition_id=abc&target=" + member, 400,
         "invalid or missing partition_id"},
        {"/reshard?partition_id=4096&target=" + member, 400, ""},
        {"/reshard?partition_id=0&target=not-a-master", 400, "INVALID_PARAMS"},
        {"/partition/x/pin?target=" + member, 400, "INVALID_PARAMS"},
    };
    for (const auto &request : requests) {
        const auto resp = cluster().CvmPost(0, request.path);
        EXPECT_EQ(resp.status, request.status)
            << request.path << " -> " << resp.body;
        if (request.needle[0] != '\0') {
            EXPECT_NE(resp.body.find(request.needle), std::string::npos)
                << request.path << " -> " << resp.body;
        }
    }
    bool has_control = false;
    EXPECT_EQ(EtcdGet(control_key, &has_control), before);
    EXPECT_EQ(has_control, had_control);
}

}  // namespace st
}  // namespace mooncake
