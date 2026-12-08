// Copyright (c) 2026 Mooncake Authors.
//
// S3 integration tests: RealClient setup/teardown drives the UB port watcher
// (docs/analyze/store-ub-link-watch-design.md §9.1 / §11.1).
//
// Uses the in-process embedded master + tcp protocol (no hardware needed) and
// a fake sysfs tree via MC_UB_PORT_WATCH_SYSFS_ROOT. xalarm subscription is
// disabled here (libxalarm is not present in CI); the subscription path itself
// is covered by ub_port_watcher_test with FakeXalarmClient.

#include <gtest/gtest.h>
#include <glog/logging.h>

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <memory>
#include <string>

#include "master_config.h"
#include "real_client.h"
#include "test_server_helpers.h"

namespace mooncake {
namespace {

namespace fs = std::filesystem;

class RealClientUbPortWatcherTest : public ::testing::Test {
   protected:
    void SetUp() override {
        static std::atomic<int> counter{0};
        root_ = fs::temp_directory_path() /
                ("rcubpw_test_" + std::to_string(::getpid()) + "_" +
                 std::to_string(counter++));
        const fs::path entity = root_ / "bus" / "ub" / "devices" / "00001";
        fs::create_directories(entity / "port0");
        WriteFile(entity / "entity_idx", "0\n");
        WriteFile(entity / "primary_cna", "0x000101\n");
        WriteFile(entity / "port0" / "linkup", "Phy State: 1, DL State: 1\n");
        ::setenv("MC_UB_PORT_WATCH_SYSFS_ROOT", root_.string().c_str(), 1);
        ::setenv("MC_UB_PORT_WATCH_XALARM", "false", 1);
        client_ = RealClient::create();
    }

    void TearDown() override {
        client_.reset();  // destructor must stop the watcher without hanging
        ::unsetenv("MC_UB_PORT_WATCH_SYSFS_ROOT");
        ::unsetenv("MC_UB_PORT_WATCH_XALARM");
        ::unsetenv("MC_UB_PORT_WATCH");
        std::error_code ec;
        fs::remove_all(root_, ec);
    }

    static void WriteFile(const fs::path& path, const std::string& content) {
        std::ofstream file(path);
        file << content;
    }

    int SetupClient() {
        if (!master_.Start(InProcMasterConfigBuilder().build())) {
            return -1;
        }
        return client_->setup_real("localhost:18971", "P2PHANDSHAKE",
                                   16 * 1024 * 1024, 16 * 1024 * 1024, "tcp",
                                   "", master_.master_address());
    }

    // Declared before client_: destroyed after it (client teardown first).
    testing::InProcMaster master_;
    std::shared_ptr<RealClient> client_;
    fs::path root_;
};

TEST_F(RealClientUbPortWatcherTest, SetupStartsWatcherAndTeardownStopsIt) {
    ASSERT_EQ(SetupClient(), 0) << "setup_real failed";
    EXPECT_TRUE(client_->UbPortWatcherRunningForTesting());
    EXPECT_EQ(client_->tearDownAll(), 0);
    EXPECT_FALSE(client_->UbPortWatcherRunningForTesting());
}

TEST_F(RealClientUbPortWatcherTest, FailedSetupDoesNotStartWatcher) {
    // Empty local_hostname fails validation early (no master needed).
    const int rc =
        client_->setup_real("", "P2PHANDSHAKE", 16 * 1024 * 1024,
                            16 * 1024 * 1024, "tcp", "", "127.0.0.1:1");
    EXPECT_NE(rc, 0);
    EXPECT_FALSE(client_->UbPortWatcherRunningForTesting());
}

TEST_F(RealClientUbPortWatcherTest, EnvDisabledKeepsSetupSuccessful) {
    ::setenv("MC_UB_PORT_WATCH", "false", 1);
    ASSERT_EQ(SetupClient(), 0);
    EXPECT_FALSE(client_->UbPortWatcherRunningForTesting());
}

TEST_F(RealClientUbPortWatcherTest, MissingSysfsDegradesWithoutFailingSetup) {
    ::setenv("MC_UB_PORT_WATCH_SYSFS_ROOT", (root_ / "absent").string().c_str(),
             1);
    ASSERT_EQ(SetupClient(), 0);
    // Watcher is a no-op without the UB bus; setup must still succeed.
    EXPECT_FALSE(client_->UbPortWatcherRunningForTesting());
}

}  // namespace
}  // namespace mooncake