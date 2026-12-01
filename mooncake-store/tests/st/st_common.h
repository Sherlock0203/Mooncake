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

// Base fixture of the submaster ST suite, the counterpart of
// yuanrong-datasystem tests/st/common.h:
//
//   testing::Test -> ClusterTest -> SubmasterTestBase -> concrete cases
//
// A case declares the cluster it needs in SetClusterSetupOptions(); SetUp()
// builds the cluster, arms the kill timer and starts the processes, and
// TearDown() shuts everything down exactly once even when the kill timer
// fires. Every ST file has to include this header.
#pragma once

#include <atomic>
#include <cstdint>
#include <map>
#include <memory>
#include <string>
#include <vector>

#include <gtest/gtest.h>

#include "cluster/submaster_cluster.h"
#include "types.h"

namespace mooncake {
namespace st {

class KillTimer;

// Same contract as yuanrong DS_ASSERT_OK / DS_ASSERT_NOT_OK: log the failing
// expression and abort the test case.
#define ST_ASSERT_OK(expr)                                    \
    do {                                                      \
        const ::mooncake::ErrorCode rc__ = (expr);            \
        if (rc__ != ::mooncake::ErrorCode::OK) {              \
            FAIL() << #expr << " failed: " << toString(rc__); \
        }                                                     \
    } while (false)

#define ST_ASSERT_ERR(expr, expected)                                          \
    do {                                                                       \
        const ::mooncake::ErrorCode rc__ = (expr);                             \
        const ::mooncake::ErrorCode want__ = (expected);                       \
        if (rc__ != want__) {                                                  \
            FAIL() << #expr << " returned " << toString(rc__) << ", expected " \
                   << toString(want__);                                        \
        }                                                                      \
    } while (false)

class ClusterTest : public ::testing::Test {
   public:
    void SetUp() override;
    void TearDown() override;

   protected:
    // Both are defined in common.cpp: KillTimer is only forward declared here,
    // and the constructor needs it complete as well because its exception
    // cleanup destroys killTimer_ should the body throw.
    ClusterTest();
    ~ClusterTest() override;

    // Builds cluster_ from SetClusterSetupOptions() without launching anything
    // (yuanrong: ExternalClusterTest::Init). Skips the case when the node
    // binaries are not available.
    void Init();
    // Launches etcd plus every master and blocks until the 1024 partitions
    // are kStable (yuanrong: cluster_->Start()).
    void StartCluster();
    void StartEtcdCluster() {
        ASSERT_TRUE(cluster_->StartEtcd()) << cluster_->LastFailure();
    }

    SubmasterCluster &cluster() { return *cluster_; }
    const SubmasterCluster &cluster() const { return *cluster_; }

    // Declares the cluster shape of the case.
    virtual void SetClusterSetupOptions(SubmasterClusterOptions &opts) = 0;
    // Wall-clock budget of one case; exceeding it tears the cluster down and
    // aborts the process so a hung node can never wedge the suite.
    virtual int GetTestCaseTimeoutSecs() const {
        return kDefaultTestCaseTimeoutSecs;
    }

   private:
    static constexpr int kDefaultTestCaseTimeoutSecs = 300;

    std::unique_ptr<SubmasterCluster> cluster_;
    std::unique_ptr<KillTimer> killTimer_;
    std::atomic<bool> startShutdown_{false};
};

// "<suite>.<case>" of the running test.
std::string GetCurTestName();
// Per-case scratch directory (logs, etcd data, master stores), the
// counterpart of yuanrong GetTestCaseDataDir().
std::string GetTestCaseDataDir();

}  // namespace st
}  // namespace mooncake
