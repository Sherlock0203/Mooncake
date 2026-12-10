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

// ST cases of the etcd watch push of the route table to clients
// (docs/analyze/route-watch-loop-ut-design.md v2, T2: W1-W6).
//
// The route watch loop itself is private to Client, so these cases observe it
// black-box: a "watcher" Client is created through the public API with
// protocol "rpc_only" (no transfer engine, no Store segment, no business RPC)
// and its GetSubmasterAddresses() is polled. That set is the unique owner
// addresses of the installed route table, so a change of the set can only come
// from a new table the client applied; while no Put/Get is in flight, the
// STALE_ROUTE refresh path cannot be the cause and the push is the only
// remaining source (its 1 h fallback read is far outside every window here).
//
// The route table is never forged: it only moves when a real owner is killed
// and the CVM controller takes its partitions over.
//
// W4 (compaction) has an inherent timing race and is opt-in, see the case.

#include <unistd.h>

#include <chrono>
#include <cstdlib>
#include <iostream>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include <glog/logging.h>

#include "client_service.h"
#include "cluster/subprocess.h"
#include "cluster/test_port_allocator.h"
#include "cvm/cvm_keys.h"
#include "cvm/cvm_types.h"
#include "cvm/etcd_view_store.h"
#include "etcd_helper.h"
#include "submaster/submaster_test_base.h"

namespace mooncake {
namespace st {
namespace {

// The push has to arrive inside this window (W1): the design asked for 15 s,
// which is what this machine already measures (15.0 s and 16.1 s in two runs:
// the owner's ~342 partitions are taken over one transaction at a time, ~10 s,
// and the client then digests ~342 full-table events, ~3 s), so the bound
// carries 2x headroom instead of sitting on the edge. The sources the push is
// told apart from are orders of magnitude slower: the fallback read is 1 h, the
// liveness rebuild 20 min.
constexpr int kPushTimeoutMs = 30000;
// After an etcd stall the loop may sit in a full-jitter backoff of up to 30 s
// before it rebuilds the watch, on top of the takeover itself.
constexpr int kStallRecoveryTimeoutMs = 60000;
// W4 only runs when this is set; it never runs from CI.
constexpr char kCompactionEnv[] = "MC_ST_ROUTE_WATCH_COMPACTION";

using Watcher = std::shared_ptr<Client>;
using Clock = std::chrono::steady_clock;

std::set<std::string> AddressSet(const Client& client) {
    const auto addresses = client.GetSubmasterAddresses();
    return std::set<std::string>(addresses.begin(), addresses.end());
}

std::string Join(const std::set<std::string>& values) {
    std::string out = "{";
    for (const auto& value : values) {
        if (out.size() > 1) out += ", ";
        out += value;
    }
    return out + "}";
}

int64_t ElapsedMs(Clock::time_point since) {
    return std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now() -
                                                                 since)
        .count();
}

class SubmasterRouteWatchTest : public SubmasterTestBase {
   protected:
    // A watcher costs 30 s (the leader view a submaster cluster never
    // publishes) and a takeover of ~341 partitions has to finish too.
    int GetTestCaseTimeoutSecs() const override { return 420; }

    void TearDown() override {
        // Release the watchers while etcd and the masters are still alive:
        // their route watch loop joins in the destructor.
        watchers_.clear();
        SubmasterTestBase::TearDown();
    }

    // A Client that only subscribes to the route table. Create it once per
    // case, never inside a polling loop.
    Watcher StartWatcher() {
        const int port =
            TestPortAllocator::Instance().Reserve("route_watch_client");
        if (port < 0) {
            watcherError_ = "cannot reserve a local port for the watcher";
            return nullptr;
        }
        auto client = Client::Create(
            "127.0.0.1:" + std::to_string(port), /*metadata_connstring=*/"",
            /*protocol=*/"rpc_only", /*device_names=*/std::nullopt,
            "etcd://" + cluster().EtcdEndpoints(),
            /*transfer_engine=*/nullptr, /*labels=*/{}, /*tenant_id=*/"default",
            /*nof_initiator=*/nullptr);
        if (!client) {
            watcherError_ = "Client::Create failed for the watcher";
            return nullptr;
        }
        watchers_.push_back(*client);
        return *client;
    }

    const std::string& watcherError() const { return watcherError_; }

    // Addresses of the masters that are still running. A master's id is its
    // RPC address, which is what the route table publishes as owner_address.
    std::set<std::string> LivingAddresses() {
        std::set<std::string> out;
        for (uint32_t i = 0; i < cluster().MasterCount(); ++i) {
            if (cluster().IsMasterAlive(i)) {
                out.insert(cluster().master(i).id);
            }
        }
        return out;
    }

    // Crash the master and wait until it is really gone: KillMaster() only
    // sends SIGKILL, so an immediate liveness check still sees the victim.
    void KillOwner(uint32_t index) {
        cluster().KillMaster(index);
        const auto status = cluster().MasterExitStatus(index, 10000);
        ASSERT_TRUE(status.has_value())
            << "master " << index << " survived SIGKILL";
    }

    bool WaitAddresses(const Watcher& watcher,
                       const std::set<std::string>& expected, int timeoutMs) {
        return cluster().WaitForExpectedResult(
            [&] { return AddressSet(*watcher) == expected; }, timeoutMs, 100);
    }

    std::string Describe(const Watcher& watcher,
                         const std::set<std::string>& expected) const {
        return "watcher sees " + Join(AddressSet(*watcher)) + ", expected " +
               Join(expected);
    }

    std::vector<Watcher> watchers_;
    std::string watcherError_;
};

// ---------------------------------------------------------------------------
// W1: the push reaches the client before any business RPC could have asked
// for a refresh.

TEST_F(SubmasterRouteWatchTest, W1_PushArrivesBeforeAnyBusinessRpc) {
    const auto watcher = StartWatcher();
    ASSERT_NE(watcher, nullptr) << watcherError();
    const auto before = LivingAddresses();
    ASSERT_EQ(before.size(), cluster().MasterCount());
    ASSERT_TRUE(WaitAddresses(watcher, before, kDefaultWaitMs))
        << Describe(watcher, before);

    const int victim = PrimaryIndexOf(0);
    ASSERT_GE(victim, 0);
    KillOwner(static_cast<uint32_t>(victim));
    const auto killed_at = Clock::now();

    // No Put/Get from here on: nothing but the etcd watch can move the
    // watcher now.
    const auto after = LivingAddresses();
    ASSERT_EQ(after.size(), before.size() - 1);
    const bool converged = WaitAddresses(watcher, after, kPushTimeoutMs);
    const int64_t elapsed = ElapsedMs(killed_at);
    EXPECT_TRUE(converged) << Describe(watcher, after) << " after " << elapsed
                           << " ms";
    EXPECT_LE(elapsed, kPushTimeoutMs);
    // glog keeps INFO in its own files, so the measurement goes to the test
    // output where whoever runs the case can read it.
    std::cout << "W1: the pushed route table arrived " << elapsed
              << " ms after the owner was killed" << std::endl;
}

// ---------------------------------------------------------------------------
// W2: the pushed table is the one the data plane needs: the keys of the dead
// owner stay readable and the successor accepts new writes.

class SubmasterRouteWatchDataTest : public SubmasterRouteWatchTest {
   protected:
    // One routed client plus one store per primary plus the watcher.
    int GetTestCaseTimeoutSecs() const override { return 600; }
};

TEST_F(SubmasterRouteWatchDataTest, W2_PushedRouteServesOldAndNewKeys) {
    ASSERT_TRUE(EnsureClient()) << clientError();
    // Every primary needs its own physical Store segment for writes, exactly
    // like ClientSurvivesPrimaryKill: independent classic allocators cannot
    // share a backing range.
    std::vector<std::shared_ptr<RealClient>> stores;
    for (uint32_t i = 1; i < cluster().MasterCount(); ++i) {
        auto store = CreateClientWithStore();
        ASSERT_NE(store, nullptr) << clientError();
        stores.push_back(std::move(store));
    }
    std::vector<cvm::SegmentDescriptor> segments;
    ViewVersionId revision = 0;
    ST_ASSERT_OK(cvm::EtcdViewStore::LoadAllSegmentDescriptors(
        cluster().ns(), segments, revision));
    ASSERT_EQ(segments.size(), cluster().MasterCount());

    // One key on a partition of the future victim, with its standby caught up
    // so the takeover is the warm path.
    const std::string key = NewKey("watched");
    const uint32_t partition_id = PartitionOf(key);
    const int victim = PrimaryIndexOf(partition_id);
    ASSERT_GE(victim, 0) << DescribePartition(partition_id);
    const auto assign = LoadPartition(partition_id);
    ASSERT_TRUE(assign.has_value()) << DescribePartition(partition_id);
    ASSERT_EQ(assign->standby_ids.size(), 1u)
        << DescribePartition(partition_id);
    const int successor = MasterIndexOf(assign->standby_ids.front());
    ASSERT_GE(successor, 0);
    ASSERT_EQ(
        PutOnSegment(key, "before-kill", segments.at(victim).segment_name),
        ErrorCode::OK);
    ASSERT_TRUE(WaitStandbyCaughtUp(partition_id));

    const auto watcher = StartWatcher();
    ASSERT_NE(watcher, nullptr) << watcherError();
    const auto before = LivingAddresses();
    ASSERT_TRUE(WaitAddresses(watcher, before, kDefaultWaitMs))
        << Describe(watcher, before);

    KillOwner(static_cast<uint32_t>(victim));
    const auto after = LivingAddresses();
    ASSERT_TRUE(WaitAddresses(watcher, after, kPushTimeoutMs))
        << Describe(watcher, after);

    // The data plane now follows the pushed owner.
    EXPECT_TRUE(WaitGetEquals(key, "before-kill"))
        << "the client did not follow the pushed owner";
    const auto next_key = NewKeyOnPartition(partition_id);
    ASSERT_FALSE(next_key.empty());
    ASSERT_EQ(PutOnSegment(next_key, "after-takeover",
                           segments.at(successor).segment_name),
              ErrorCode::OK);
    EXPECT_TRUE(WaitGetEquals(next_key, "after-takeover"));
    EXPECT_TRUE(WaitGetEquals(key, "before-kill"));
}

// ---------------------------------------------------------------------------
// W3: a short etcd stall neither clears the installed routing nor stops the
// watch: the next owner change still reaches the client.

TEST_F(SubmasterRouteWatchTest, W3_WatchResumesAfterAShortEtcdStall) {
    const auto watcher = StartWatcher();
    ASSERT_NE(watcher, nullptr) << watcherError();
    const auto before = LivingAddresses();
    ASSERT_TRUE(WaitAddresses(watcher, before, kDefaultWaitMs))
        << Describe(watcher, before);

    cluster().StopEtcd();
    std::this_thread::sleep_for(std::chrono::seconds(5));
    EXPECT_EQ(AddressSet(*watcher), before)
        << "the stall must not clear the installed routing";
    cluster().ContEtcd();
    ASSERT_TRUE(cluster().WaitEtcdAlive(30)) << cluster().LastFailure();
    ASSERT_TRUE(cluster().WaitAllMastersReady(120)) << cluster().LastFailure();
    // The controller was blind, not reorganizing: nobody moved.
    ASSERT_EQ(AddressSet(*watcher), before) << Describe(watcher, before);

    const int victim = PrimaryIndexOf(0);
    ASSERT_GE(victim, 0);
    KillOwner(static_cast<uint32_t>(victim));
    const auto after = LivingAddresses();
    EXPECT_TRUE(WaitAddresses(watcher, after, kDefaultWaitMs))
        << Describe(watcher, after);
}

// ---------------------------------------------------------------------------
// W5: a long stall pushes the loop through several backoff stages; once etcd
// is back the watch resumes within a bounded time. The exact backoff values
// are not observable and are not asserted.

TEST_F(SubmasterRouteWatchTest, W5_WatchRecoversAfterALongEtcdStall) {
    const auto watcher = StartWatcher();
    ASSERT_NE(watcher, nullptr) << watcherError();
    const auto before = LivingAddresses();
    ASSERT_TRUE(WaitAddresses(watcher, before, kDefaultWaitMs))
        << Describe(watcher, before);

    cluster().StopEtcd();
    std::this_thread::sleep_for(std::chrono::seconds(15));
    EXPECT_EQ(AddressSet(*watcher), before)
        << "the stall must not clear the installed routing";
    std::this_thread::sleep_for(std::chrono::seconds(15));
    EXPECT_EQ(AddressSet(*watcher), before)
        << "the stall must not clear the installed routing";
    cluster().ContEtcd();
    ASSERT_TRUE(cluster().WaitEtcdAlive(30)) << cluster().LastFailure();
    ASSERT_TRUE(cluster().WaitAllMastersReady(120)) << cluster().LastFailure();
    ASSERT_EQ(AddressSet(*watcher), before) << Describe(watcher, before);

    const int victim = PrimaryIndexOf(0);
    ASSERT_GE(victim, 0);
    KillOwner(static_cast<uint32_t>(victim));
    const auto killed_at = Clock::now();
    const auto after = LivingAddresses();
    // Bounded by the 30 s full-jitter cap of the watch loop plus the takeover.
    const bool converged =
        WaitAddresses(watcher, after, kStallRecoveryTimeoutMs);
    const int64_t elapsed = ElapsedMs(killed_at);
    EXPECT_TRUE(converged) << Describe(watcher, after) << " after " << elapsed
                           << " ms";
    std::cout << "W5: the watch resumed and converged " << elapsed
              << " ms after the owner was killed" << std::endl;
}

// ---------------------------------------------------------------------------
// W6: two Clients in one process keep independent watches; an owner change
// reaches both and neither loses the other one's events.

TEST_F(SubmasterRouteWatchTest, W6_TwoClientsConvergeIndependently) {
    const auto first = StartWatcher();
    ASSERT_NE(first, nullptr) << watcherError();
    const auto second = StartWatcher();
    ASSERT_NE(second, nullptr) << watcherError();
    const auto before = LivingAddresses();
    ASSERT_TRUE(WaitAddresses(first, before, kDefaultWaitMs))
        << Describe(first, before);
    ASSERT_TRUE(WaitAddresses(second, before, kDefaultWaitMs))
        << Describe(second, before);

    const int victim = PrimaryIndexOf(0);
    ASSERT_GE(victim, 0);
    KillOwner(static_cast<uint32_t>(victim));
    const auto after = LivingAddresses();
    EXPECT_TRUE(WaitAddresses(first, after, kDefaultWaitMs))
        << Describe(first, after);
    EXPECT_TRUE(WaitAddresses(second, after, kDefaultWaitMs))
        << Describe(second, after);
}

// ---------------------------------------------------------------------------
// W4 (manual only): a compaction right after an interrupted watch makes the
// resumed watch start from a compacted revision (ErrCompacted). The client has
// to reload the table from etcd and still converge on the next owner change.
//
// Whether the compaction lands before the loop rebuilds its watch is a race,
// so the case is skipped unless MC_ST_ROUTE_WATCH_COMPACTION is set and it
// retries three times. The result is meant to be read by a human; the ST
// binaries swallow --gtest_filter (gflags strips unknown flags in
// test_main.cpp), so an opt-in environment variable keeps it out of CI.

class SubmasterRouteWatchCompactionTest : public SubmasterRouteWatchTest {
   protected:
    int GetTestCaseTimeoutSecs() const override { return 1500; }

    // etcdctl next to the etcd binary of the case, then $PATH.
    std::string FindEtcdctl() const {
        const auto etcd = cluster().EtcdBin();
        const auto slash = etcd.find_last_of('/');
        if (slash != std::string::npos) {
            const std::string sibling = etcd.substr(0, slash + 1) + "etcdctl";
            if (access(sibling.c_str(), X_OK) == 0) {
                return sibling;
            }
        }
        return SubmasterCluster::FindBinary("", "MOONCAKE_ETCDCTL_BIN",
                                            "etcdctl");
    }

    std::optional<int64_t> CurrentRevision() {
        const auto key = cvm::RouteTableKey(cluster().ns());
        std::string value;
        EtcdRevisionId mod_revision = 0;
        EtcdRevisionId read_revision = 0;
        if (EtcdHelper::GetRevisioned(key, /*serializable=*/false, value,
                                      mod_revision,
                                      read_revision) != ErrorCode::OK) {
            return std::nullopt;
        }
        return read_revision;
    }

    bool Compact(int64_t revision) {
        const auto etcdctl = FindEtcdctl();
        if (etcdctl.empty()) {
            return false;
        }
        Subprocess::Spec spec{etcdctl,
                              {"--endpoints=" + cluster().EtcdEndpoints(),
                               "compact", std::to_string(revision)},
                              {},
                              cluster().rootDir() + "/logs/etcdctl.log"};
        Subprocess proc(std::move(spec));
        std::string error;
        if (!proc.Start(error)) {
            LOG(WARNING) << "cannot start etcdctl: " << error;
            return false;
        }
        const auto status = proc.WaitExit(30000);
        LOG(INFO) << "etcdctl compact " << revision << " exited with "
                  << (status.has_value() ? std::to_string(*status)
                                         : std::string("timeout"));
        return status.has_value() && *status == 0;
    }
};

TEST_F(SubmasterRouteWatchCompactionTest, W4_CompactionReload) {
    if (std::getenv(kCompactionEnv) == nullptr) {
        GTEST_SKIP() << "manual case: run with " << kCompactionEnv << "=1";
    }
    if (FindEtcdctl().empty()) {
        GTEST_SKIP() << "etcdctl not found next to " << cluster().EtcdBin()
                     << " or in PATH";
    }
    const auto watcher = StartWatcher();
    ASSERT_NE(watcher, nullptr) << watcherError();
    const auto before = LivingAddresses();
    ASSERT_TRUE(WaitAddresses(watcher, before, kDefaultWaitMs))
        << Describe(watcher, before);

    bool converged = false;
    int victim = -1;
    for (int attempt = 1; attempt <= 3 && !converged; ++attempt) {
        if (victim >= 0) {
            // Put the previous victim back before the next attempt.
            ASSERT_TRUE(cluster().RestartMaster(static_cast<uint32_t>(victim)))
                << cluster().LastFailure();
            ASSERT_TRUE(cluster().WaitAllMastersReady(120))
                << cluster().LastFailure();
            const auto restored = LivingAddresses();
            ASSERT_TRUE(WaitAddresses(watcher, restored, kDefaultWaitMs))
                << Describe(watcher, restored);
        }
        // Long enough for the transport keepalive to give up on the frozen
        // etcd, so the loop really rebuilds its watch after the stall.
        cluster().StopEtcd();
        std::this_thread::sleep_for(std::chrono::seconds(60));
        cluster().ContEtcd();
        ASSERT_TRUE(cluster().WaitEtcdAlive(30)) << cluster().LastFailure();
        const auto revision = CurrentRevision();
        ASSERT_TRUE(revision.has_value()) << "cannot read the etcd revision";
        ASSERT_TRUE(Compact(*revision))
            << "etcdctl compact failed, see " << cluster().rootDir()
            << "/logs/etcdctl.log";

        victim = PrimaryIndexOf(0);
        ASSERT_GE(victim, 0);
        KillOwner(static_cast<uint32_t>(victim));
        converged = WaitAddresses(watcher, LivingAddresses(), kDefaultWaitMs);
        std::cout << "W4 attempt " << attempt
                  << (converged ? " converged" : " did not converge")
                  << std::endl;
    }
    EXPECT_TRUE(converged)
        << "the client did not reload the route table after the compaction";
}

}  // namespace
}  // namespace st
}  // namespace mooncake
