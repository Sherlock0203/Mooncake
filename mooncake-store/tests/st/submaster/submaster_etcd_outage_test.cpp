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

// ST case of a full etcd outage of a submaster cluster. With etcd frozen the
// primaries keep serving the last known view, writes are admitted for the
// static write budget only and are fenced once the lease can no longer be
// proven; the cluster recovers by itself when etcd is back.
//
// The outage is a SIGSTOP of the etcd process, the StopWorker of yuanrong.

#include <chrono>
#include <optional>
#include <string>

#include <glog/logging.h>

#include "cvm/cvm_types.h"
#include "submaster/submaster_test_base.h"

namespace mooncake {
namespace st {
namespace {

class SubmasterEtcdOutageTest : public SubmasterTestBase {
   protected:
    // The write budget alone is 60 s.
    int GetTestCaseTimeoutSecs() const override { return 480; }
};

}  // namespace

TEST_F(SubmasterEtcdOutageTest, WritesAreFencedAfterTheStaticBudgetAndRecover) {
    ASSERT_TRUE(EnsureClient()) << clientError();
    const std::string key = NewKey("outage");
    ASSERT_EQ(Put(key, "before"), ErrorCode::OK);
    const uint32_t partition_id = PartitionOf(key);
    const int owner = PrimaryIndexOf(partition_id);
    ASSERT_GE(owner, 0);
    const auto before = LoadPartition(partition_id);
    ASSERT_TRUE(before.has_value());
    const auto during_key = NewKeyOnPartition(partition_id);
    const auto after_budget_key = NewKeyOnPartition(partition_id);
    const auto recovered_key = NewKeyOnPartition(partition_id);
    ASSERT_FALSE(during_key.empty());
    ASSERT_FALSE(after_budget_key.empty());
    ASSERT_FALSE(recovered_key.empty());

    const auto outage_started = std::chrono::steady_clock::now();
    cluster().StopEtcd();

    // Confirm a write is accepted while the majority's outage proof is valid.
    // Initial attempts can race with detection.
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] {
            return cluster().MasterLogContains(owner,
                                               "static_writes_allowed=1") &&
                   Put(during_key, "during-outage") == ErrorCode::OK;
        },
        30000, 500))
        << cluster().MasterLog(owner);
    EXPECT_TRUE(cluster().WaitForExpectedResult(
        [&] {
            return std::chrono::steady_clock::now() - outage_started >=
                       std::chrono::seconds(60) &&
                   Put(after_budget_key, "after-budget") ==
                       ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
        },
        100000, 500))
        << cluster().MasterLog(owner);
    EXPECT_TRUE(cluster().MasterLogContains(
        owner, "write rejected: submaster self-fenced"))
        << cluster().MasterLog(owner);

    // Reads keep being served from the cached view.
    EXPECT_EQ(Get(key), std::optional<std::string>("before"));
    EXPECT_EQ(Get(during_key), std::optional<std::string>("during-outage"));

    // etcd is back: the lease is renewed and writes are admitted again.
    cluster().ContEtcd();
    ASSERT_TRUE(cluster().WaitEtcdAlive(30)) << cluster().LastFailure();
    const bool recovered = cluster().WaitForExpectedResult(
        [&] { return Put(recovered_key, "recovered") == ErrorCode::OK; },
        120000);
    EXPECT_TRUE(recovered) << "writes did not recover after etcd came back";
    EXPECT_TRUE(WaitGetEquals(recovered_key, "recovered"));

    // Nobody moved the partition while the controller was blind.
    const auto after = LoadPartition(partition_id);
    ASSERT_TRUE(after.has_value());
    EXPECT_EQ(after->primary_id, before->primary_id);
    EXPECT_EQ(after->epoch, before->epoch);
    EXPECT_EQ(after->state, static_cast<int32_t>(cvm::PartitionState::kStable));
}

}  // namespace st
}  // namespace mooncake
