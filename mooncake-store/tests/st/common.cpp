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

#include "st_common.h"

#include <cctype>
#include <cstdlib>
#include <filesystem>
#include <unistd.h>

#include <glog/logging.h>

#include "cluster/test_port_allocator.h"
#include "kill_timer.h"

namespace fs = std::filesystem;

namespace mooncake {
namespace st {

std::string GetCurTestName() {
    const auto *test = ::testing::UnitTest::GetInstance()->current_test_info();
    return std::string(test->test_suite_name()) + "." + test->name();
}

std::string GetTestCaseDataDir() {
    // Same layout as yuanrong (LLT_BIN_PATH/ds/<Suite>.<Case>), rooted at
    // MOONCAKE_ST_ROOT when the environment provides one.
    std::string root = "/tmp/mooncake_st";
    if (const char *fromEnv = std::getenv("MOONCAKE_ST_ROOT");
        fromEnv != nullptr && *fromEnv != '\0') {
        root = fromEnv;
    }
    return root + "/" + GetCurTestName() + "." + std::to_string(getpid());
}

void ClusterTest::Init() {
    SubmasterClusterOptions opts;
    SetClusterSetupOptions(opts);
    if (opts.rootDir.empty()) {
        opts.rootDir = GetTestCaseDataDir();
    }
    std::error_code ec;
    fs::create_directories(opts.rootDir, ec);

    cluster_ = std::make_unique<SubmasterCluster>(std::move(opts));
    ASSERT_NE(cluster_, nullptr);

    // Same skip convention as cvm_controller_ha_test: an ST binary may be
    // built on a machine that has neither etcd nor a master binary.
    const auto executable = [](const std::string &path) {
        return !path.empty() && access(path.c_str(), X_OK) == 0;
    };
    if (!executable(cluster_->MasterBin())) {
        GTEST_SKIP() << "mooncake_master binary not found ("
                     << cluster_->MasterBin()
                     << "); set MOONCAKE_MASTER_BIN or --master_bin";
    }
    if (cluster_->options().etcdEndpoints.empty() &&
        !executable(cluster_->EtcdBin())) {
        GTEST_SKIP() << "etcd binary not found (" << cluster_->EtcdBin()
                     << "); set MOONCAKE_ETCD_BIN or --etcd_bin";
    }
}

namespace {
// Last maxLines lines of a node log, so a failed Start() is diagnosable from
// the gtest output alone.
std::string TailLines(const std::string &text, size_t maxLines) {
    if (text.empty()) {
        return "<empty>";
    }
    size_t pos = text.size();
    size_t lines = 0;
    while (pos > 0 && lines < maxLines) {
        pos = text.rfind('\n', pos - 1);
        if (pos == std::string::npos) {
            return text;
        }
        ++lines;
    }
    return text.substr(pos + 1);
}

// glog severities are a letter followed by the timestamp: E20261203..., etc.
// Repeated INFO chatter otherwise hides the reason a node stopped.
std::string SeverityLines(const std::string &text, size_t maxLines) {
    std::string out;
    size_t count = 0;
    size_t start = 0;
    while (start + 1 < text.size() && count < maxLines) {
        const size_t eol = text.find('\n', start);
        const size_t stop = eol == std::string::npos ? text.size() : eol;
        const char severity = text[start];
        if ((severity == 'E' || severity == 'W' || severity == 'F') &&
            std::isdigit(static_cast<unsigned char>(text[start + 1]))) {
            out.append(text, start, stop - start);
            out.push_back('\n');
            ++count;
        }
        start = stop + 1;
    }
    return out;
}
}  // namespace

void ClusterTest::StartCluster() {
    ASSERT_NE(cluster_, nullptr);
    if (cluster_->Start()) {
        return;
    }
    std::string detail = cluster_->LastFailure();
    for (uint32_t i = 0; i < cluster_->MasterCount(); ++i) {
        const std::string log = cluster_->MasterLog(i);
        detail += "\n--- master " + std::to_string(i) + " warnings/errors ---\n" +
                  SeverityLines(log, 25) + "--- master " + std::to_string(i) +
                  " log tail ---\n" + TailLines(log, 20);
    }
    FAIL() << detail;
}

void ClusterTest::SetUp() {
    Init();
    ASSERT_NE(cluster_, nullptr);
    killTimer_ = std::make_unique<KillTimer>(
        GetTestCaseTimeoutSecs(), [this]() { ClusterTest::TearDown(); });
    if (cluster_->options().startClusterInSetUp) {
        StartCluster();
    } else {
        // Node-by-node cases still need the etcd of this case up.
        StartEtcdCluster();
    }
}

// Out of line so that the KillTimer is complete where it is destroyed; the
// test translation units only see the forward declaration.
ClusterTest::ClusterTest() = default;

ClusterTest::~ClusterTest() = default;

void ClusterTest::TearDown() {
    if (startShutdown_.exchange(true)) {
        LOG(INFO) << "ClusterTest has already started TearDown";
        return;
    }
    LOG(INFO) << "ClusterTest start to TearDown";
    // Only disarm the watchdog here. Joining it would deadlock when TearDown
    // itself runs on the timer thread (case timeout); the join happens in the
    // KillTimer destructor once the fixture is destroyed.
    if (killTimer_) {
        killTimer_->Stop();
    }
    if (cluster_) {
        cluster_->Shutdown();
    }
    TestPortAllocator::Instance().ReleaseAll();
}

}  // namespace st
}  // namespace mooncake
