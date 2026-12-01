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

// ST cases of the startup contract of --ha_mode=submaster: the flag
// validation before anything is started, the refusal to fall back to a single
// leader when the CVM controller cannot be started, and the refusal to
// bootstrap a partition layout over unversioned assignments.
//
// Startup cases use separate namespaces. The routing case seeds etcd directly.

#include <cstdlib>
#include <algorithm>
#include <optional>
#include <string>
#include <tuple>

#include <glog/logging.h>

#include "cluster/test_port_allocator.h"
#include "cluster/test_failpoint.h"
#include "cvm/cvm_keys.h"
#include "cvm/cvm_types.h"
#include "cvm/etcd_view_store.h"
#include "cvm/legacy_partition_layout.h"
#include "etcd_helper.h"
#include "partition/partition_router.h"
#include "submaster/submaster_test_base.h"

namespace mooncake {
namespace st {
namespace {

class SubmasterBootstrapFailoverTest : public SubmasterTestBase {
   protected:
    void ConfigureCluster(SubmasterClusterOptions& opts) override {
        opts.startClusterInSetUp = false;
        opts.masterEnvs.resize(opts.numMasters);
        for (auto& env : opts.masterEnvs) {
            env["MOONCAKE_TEST_FAILPOINT_DIR"] = GetTestCaseDataDir();
            env["MOONCAKE_TEST_FAILPOINT_TIMEOUT_SEC"] = "120";
        }
    }
    int GetTestCaseTimeoutSecs() const override { return 300; }
};

class SubmasterStartupTest : public SubmasterTestBase {
   protected:
    void ConfigureCluster(SubmasterClusterOptions &opts) override {
        opts.numMasters = 1;
        opts.masterEnvs = {{{cvm::kLegacySubmasterLayoutEnv, "0"}}};
        // SetUp() only starts etcd; each case starts the single master itself.
        opts.startClusterInSetUp = false;
    }

    // Starts the only master and waits for it to exit. nullopt when it is
    // still running after the timeout (it is killed then).
    std::optional<int> StartAndWaitForExit(int timeoutSecs) {
        if (!cluster().StartMaster(0)) {
            ADD_FAILURE() << cluster().LastFailure();
            return std::nullopt;
        }
        std::optional<int> status;
        const bool exited = cluster().WaitForExpectedResult(
            [&] {
                status = cluster().MasterExitStatus(0, 1000);
                return status.has_value();
            },
            timeoutSecs * 1000, 500);
        if (!exited) {
            ADD_FAILURE() << "master is still running after " << timeoutSecs
                          << "s\n"
                          << cluster().MasterLog(0);
            cluster().KillMaster(0);
            return std::nullopt;
        }
        return status;
    }
};

// flag name, flag value, expected log fragment.
using StartupCase = std::tuple<const char *, const char *, const char *>;

// --ha_mode=submaster only starts with etcd HA, the oplog and a valid standby
// copy count; an unknown ha_mode is rejected as well.
class SubmasterStartupFlagTest
    : public SubmasterStartupTest,
      public ::testing::WithParamInterface<StartupCase> {
   protected:
    void ConfigureCluster(SubmasterClusterOptions &opts) override {
        SubmasterStartupTest::ConfigureCluster(opts);
        opts.masterFlags[std::get<0>(GetParam())] = std::get<1>(GetParam());
    }
};

TEST_P(SubmasterStartupFlagTest, MasterRefusesToStart) {
    const auto status = StartAndWaitForExit(60);
    ASSERT_TRUE(status.has_value()) << cluster().MasterLog(0);
    EXPECT_NE(*status, 0);
    EXPECT_TRUE(cluster().MasterLogContains(0, std::get<2>(GetParam())))
        << cluster().MasterLog(0);
}

INSTANTIATE_TEST_SUITE_P(
    FlagValidation, SubmasterStartupFlagTest,
    // Parenthesised: braces do not protect the commas from the preprocessor.
    ::testing::Values((StartupCase{"enable_ha", "false",
                                   "--ha_mode=submaster requires etcd HA"}),
                      (StartupCase{"enable_oplog", "false",
                                   "--ha_mode=submaster requires etcd HA"}),
                      (StartupCase{"submaster_standby_copies", "3",
                                   "--ha_mode=submaster requires etcd HA"}),
                      (StartupCase{
                          "ha_mode", "bogus",
                          "--ha_mode must be single_master or submaster"})));

// The master points at an endpoint nobody listens on.
class SubmasterStartupNoEtcdTest : public SubmasterStartupTest {
   protected:
    void ConfigureCluster(SubmasterClusterOptions &opts) override {
        SubmasterStartupTest::ConfigureCluster(opts);
        const int deadPort = TestPortAllocator::Instance().Reserve("dead_etcd");
        EXPECT_GE(deadPort, 0);
        opts.masterFlags["etcd_endpoints"] =
            "127.0.0.1:" + std::to_string(deadPort);
    }
};

// Without a CVM controller the master must not come up as a plain leader.
TEST_F(SubmasterStartupNoEtcdTest, MasterRefusesSingleLeaderFallback) {
    const auto status = StartAndWaitForExit(120);
    ASSERT_TRUE(status.has_value()) << cluster().MasterLog(0);
    EXPECT_NE(*status, 0);
    EXPECT_TRUE(
        cluster().MasterLogContains(0, "refusing single-leader fallback"))
        << cluster().MasterLog(0);
    EXPECT_FALSE(cluster().MasterLogContains(
        0, "Started supervisor-owned CvmController"));
}

class SubmasterStartupLegacyLayoutTest : public SubmasterStartupTest {
   protected:
    void ConfigureCluster(SubmasterClusterOptions& opts) override {
        SubmasterStartupTest::ConfigureCluster(opts);
        opts.masterEnvs[0][cvm::kLegacySubmasterLayoutEnv] = "1";
        opts.masterEnvs[0][cvm::kLegacyPartitionCountEnv] = "16384";
    }
};

ErrorCode SeedLegacyLayout(const std::string& cluster_namespace) {
    const auto key = cvm::ClusterMetaKey(cluster_namespace);
    const std::string value =
        R"({"submaster_count":1,"slot_group_count":2,"slot_count":16384})";
    return EtcdHelper::Put(key.data(), key.size(), value.data(), value.size());
}

TEST_F(SubmasterStartupTest, LegacyLayoutIsDisabledByDefault) {
    ST_ASSERT_OK(SeedLegacyLayout(cluster().ns()));
    const auto status = StartAndWaitForExit(120);
    ASSERT_TRUE(status.has_value()) << cluster().MasterLog(0);
    EXPECT_NE(*status, 0);
    EXPECT_TRUE(cluster().MasterLogContains(0, "legacy_layout_enabled=0"))
        << cluster().MasterLog(0);
}

TEST_F(SubmasterStartupLegacyLayoutTest, OpensPersistedRankNamespace) {
    ST_ASSERT_OK(SeedLegacyLayout(cluster().ns()));
    ASSERT_TRUE(cluster().StartMaster(0)) << cluster().LastFailure();
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] {
            const auto response = cluster().CvmGet(0, "/ring_slots");
            return response.status == 200 &&
                   response.body.find("\"slot_group_count\":2") !=
                       std::string::npos &&
                   cluster().AdminHealthOf(0).serviceReady;
        },
        120000, 200))
        << cluster().MasterLog(0);

    std::vector<cvm::PartitionAssign> assignments;
    ViewVersionId revision = 0;
    ST_ASSERT_OK(cvm::EtcdViewStore::LoadAllPartitionAssigns(
        cluster().ns(), assignments, revision, false));
    ASSERT_EQ(assignments.size(), 2u);
    EXPECT_EQ(assignments[0].partition_id, 0u);
    EXPECT_EQ(assignments[1].partition_id, 1u);
    EXPECT_EQ(assignments[0].primary_id, cluster().master(0).id);
    EXPECT_EQ(assignments[1].primary_id, cluster().master(0).id);
}

TEST_F(SubmasterStartupLegacyLayoutTest, NewNamespaceStillUsesFixedLayout) {
    ASSERT_TRUE(cluster().StartMaster(0)) << cluster().LastFailure();
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] {
            cvm::PartitionLayout layout;
            ViewVersionId revision = 0;
            return cvm::EtcdViewStore::LoadClusterMeta(
                       cluster().ns(), layout, revision) == ErrorCode::OK &&
                   layout.fixed_partitions() &&
                   layout.partition_count == cvm::kPartitionCount;
        },
        120000, 200))
        << cluster().MasterLog(0);
}

TEST_F(SubmasterStartupLegacyLayoutTest,
       LegacyRoutingPrefersPersistedRankAssignments) {
    const auto& ns = cluster().ns();
    const char* previous = std::getenv(cvm::kLegacySubmasterLayoutEnv);
    struct RestoreEnv {
        std::optional<std::string> value;
        ~RestoreEnv() {
            if (value) {
                ::setenv(cvm::kLegacySubmasterLayoutEnv, value->c_str(), 1);
            } else {
                ::unsetenv(cvm::kLegacySubmasterLayoutEnv);
            }
        }
    } restore{previous ? std::optional<std::string>(previous) : std::nullopt};

    partition::PartitionRouter router;
    ASSERT_EQ(::setenv(cvm::kLegacySubmasterLayoutEnv, "0", 1), 0);
    EXPECT_EQ(router.LoadLegacyRouteFallback(ns), ErrorCode::INVALID_VERSION);
    ASSERT_EQ(::setenv(cvm::kLegacySubmasterLayoutEnv, "1", 1), 0);

    const cvm::PartitionLayout layout{0, 0, 1, 2, cvm::LegacyPartitionCount()};
    const auto meta_key = cvm::ClusterMetaKey(ns);
    std::string raw;
    ST_ASSERT_OK(cvm::EtcdViewStore::SerializePartitionLayout(layout, raw));
    ST_ASSERT_OK(EtcdHelper::Put(meta_key.data(), meta_key.size(), raw.data(),
                                 raw.size()));
    for (const auto* id : {"z-first", "a-second"}) {
        cvm::MasterRegistration member;
        member.master_id = id;
        member.address = id;
        ST_ASSERT_OK(
            cvm::EtcdViewStore::SerializeMasterRegistration(member, raw));
        const auto key = cvm::MasterRegistrationKey(ns, id);
        ST_ASSERT_OK(
            EtcdHelper::Put(key.data(), key.size(), raw.data(), raw.size()));
    }
    ST_ASSERT_OK(router.LoadLegacyRouteFallback(ns));
    EXPECT_EQ(router.ResolveSubmaster(0), "z-first");

    cvm::PartitionAssign assign;
    assign.partition_id = 1;
    assign.primary_id = "a-second";
    assign.epoch = 1;
    ST_ASSERT_OK(
        cvm::EtcdViewStore::SerializePartitionAssign(assign, raw, false));
    const auto key = cvm::AssignmentKey(ns, 1, false);
    ST_ASSERT_OK(
        EtcdHelper::Put(key.data(), key.size(), raw.data(), raw.size()));
    ST_ASSERT_OK(router.LoadLegacyRouteFallback(ns));
    EXPECT_FALSE(router.ResolveSubmaster(0).has_value());
    EXPECT_EQ(router.ResolveSubmaster(layout.legacy_hash_partition_count - 1),
              "a-second");
}

// Inconsistent bootstrap state must never be overwritten.
TEST_F(SubmasterStartupTest, MasterRefusesAssignmentsWithoutLayoutMetadata) {
    const std::string key = cvm::AssignmentKey(cluster().ns(), 0);
    const std::string value = "{}";
    ST_ASSERT_OK(
        EtcdHelper::Put(key.c_str(), key.size(), value.c_str(), value.size()));

    const auto status = StartAndWaitForExit(120);
    ASSERT_TRUE(status.has_value()) << cluster().MasterLog(0);
    EXPECT_NE(*status, 0);
    EXPECT_TRUE(cluster().MasterLogContains(0, "CVM layout metadata missing"))
        << cluster().MasterLog(0);

    // No layout metadata was written over the assignment data.
    cvm::PartitionLayout meta;
    ViewVersionId version = 0;
    EXPECT_EQ(
        cvm::EtcdViewStore::LoadClusterMeta(cluster().ns(), meta, version),
        ErrorCode::ETCD_KEY_NOT_EXIST);
}

}  // namespace

// TC-F18. The first routing table must describe a complete fixed layout even
// when its initial CVM leader disappears between assignment transactions.
TEST_F(SubmasterBootstrapFailoverTest, LeaderChangeCompletesPartialBootstrap) {
#ifndef MOONCAKE_ENABLE_TEST_FAILPOINTS
    GTEST_SKIP() << "requires MOONCAKE_ENABLE_TEST_FAILPOINTS";
#else
    TestFailpoint first_batch(GetTestCaseDataDir(), "cvm_after_first_bootstrap_batch");
    ASSERT_TRUE(first_batch.Arm());
    for (uint32_t i = 0; i < cluster().MasterCount(); ++i) {
        ASSERT_TRUE(cluster().StartMaster(i)) << cluster().LastFailure();
    }
    ASSERT_TRUE(cluster().WaitForExpectedResult([&] { return first_batch.Hit(); },
                                                kDefaultWaitMs));
    const auto members = LoadMasters();
    ASSERT_EQ(members.size(), 3u);
    const auto initial = LoadPartitions();
    ASSERT_EQ(initial.size(), 32u);
    EXPECT_FALSE(LoadRoute());
    const auto leader = std::find_if(members.begin(), members.end(),
        [&](const auto& member) {
            return cluster().MasterLogContains(MasterIndexOf(member.master_id),
                                                 "CvmController became leader");
        });
    ASSERT_NE(leader, members.end());
    const int victim = MasterIndexOf(leader->master_id);
    ASSERT_GE(victim, 0);
    cluster().StopMaster(victim);
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] { return LoadMasters().size() == 2; }, 15000));
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] { return LoadRoute().has_value(); }, kDefaultWaitMs));
    const auto first = LoadRoute();
    ASSERT_TRUE(first);
    ASSERT_EQ(first->entries.size(), cvm::kPartitionCount);
    const auto complete = LoadPartitions();
    ASSERT_EQ(complete.size(), cvm::kPartitionCount);
    for (uint32_t i = 0; i < cvm::kPartitionCount; ++i) {
        SCOPED_TRACE(i);
        EXPECT_EQ(first->entries[i].partition_id, i);
        EXPECT_EQ(complete[i].partition_id, i);
        if (i < initial.size() && initial[i].primary_id != leader->master_id) {
            EXPECT_EQ(complete[i].primary_id, initial[i].primary_id);
            EXPECT_EQ(complete[i].epoch, initial[i].epoch);
        }
    }
    const auto survivor = std::find_if(complete.begin(), complete.end(),
        [&](const auto& row) { return row.primary_id != leader->master_id; });
    ASSERT_NE(survivor, complete.end());
    const cvm::CvmWriteFence stale_term{leader->master_id, leader->create_revision};
    cvm::PartitionAssign rejected;
    EXPECT_EQ(cvm::EtcdViewStore::CASSwitchPartitionOwner(
                  cluster().ns(), *survivor, survivor->primary_id,
                  static_cast<cvm::PartitionState>(survivor->state), {},
                  rejected, nullptr, stale_term), ErrorCode::STALE_ROUTE);
    ASSERT_TRUE(first_batch.Release());
    cluster().ContMaster(victim);
    ASSERT_TRUE(WaitAllPartitionsStable(120));
    const auto final = LoadPartitions();
    ASSERT_EQ(final.size(), cvm::kPartitionCount);
    for (const auto& entry : final) {
        EXPECT_EQ(FenceValue(entry.partition_id),
                  entry.primary_id + "|" + std::to_string(entry.epoch));
    }
#endif
}
}  // namespace st
}  // namespace mooncake
