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

// ST cases of the Store lease / segment isolation chain on a real submaster
// cluster (SubMaster HA chapter 9 test design, S track: S1-S7; S8 and S9
// come from the chapter 2 / 9 UT/ST design §4.4, which extends that track).
//
// A Store client registers stores/<transport endpoint> under a 10 s lease
// before it mounts its memory segment, so the masters publish a lease managed
// descriptor for it. The CVM leader reconciles those descriptors every 5 s:
// a registration that is gone or names another incarnation isolates the
// segment, the own incarnation back clears it. Every master then excludes the
// isolated segment from allocation (StoreIsolationWatchLoop).
//
// "Store death" is simulated without touching production code:
//   A  freeze etcd longer than the lease TTL, so the registration really
//      expires and the client's own lease thread re-registers it
//   B  overwrite the registration with a foreign incarnation under a lease of
//      the test
//
// The route table is never forged; the cases observe etcd (descriptors,
// registrations, mount entries) and the data plane.
//
// Three properties of the system shape the cases:
//   * a segment mounted on several submasters has one independent allocator per
//     master over the same physical range, so objects written through
//     different masters overlap. A case therefore writes only keys of one
//     master.
//   * the exclusion of an isolated segment reaches a master through its
//     StoreIsolationWatchLoop, which can still sit in a failed etcd call for
//     seconds after a stall. The cases poll a write until it is refused (or
//     accepted again) instead of sleeping.
//   * the inter-master remote allocation (MasterService::
//     InterMasterAllocateReplicas) does not consult the isolation / invalid
//     endpoint sets, so with peers that mount the same segment a write is
//     still served through a peer. The cases that assert "a write on the
//     isolated segment is refused" therefore run on a single submaster; S4
//     checks the per-master exclusion through the remote-allocation log line
//     of each master instead.
//   * a segment with no memory behind it may only be the target of a PutStart
//     (a range reservation). It has to be unmounted, and its descriptor gone,
//     before any real data write in the same cluster: a default-config PutOn
//     may pick it and memcpy into its unmapped base.

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <iostream>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include <glog/logging.h>

#include "cvm/cvm_keys.h"
#include "cvm/cvm_types.h"
#include "cvm/etcd_view_store.h"
#include "etcd_helper.h"
#include "master_client.h"
#include "submaster/submaster_test_base.h"

namespace mooncake {
namespace st {
namespace {

using Clock = std::chrono::steady_clock;

constexpr char kForeignIncarnation[] = "foreign-incarnation";
// The leader scans the store leases every 5 s.
constexpr int kLeaderScanTimeoutMs = 45000;
// The exclusion reaches a master through its isolation loop, which may still
// be in a failed etcd call after a stall.
constexpr int kConvergenceTimeoutMs = 60000;
// S8: the isolation watch delivers the decision as an event, so every master
// has to exclude the segment this soon after the flag was written (the 600 s
// reconcile of the loop is only a safety net).
constexpr int kIsolationPropagationTimeoutMs = 15000;
// S8: the client mounts its segment on every submaster; a mount that failed
// once is retried by the next heartbeat, so the baseline waits for it.
constexpr int kBaselineTimeoutMs = 30000;
// S9: a frozen master never answers, so a ping to it waits for the RPC
// request timeout (ylt default 30 s) instead of failing in one tick.
constexpr int kFrozenRecoveryTimeoutMs = 15000;
constexpr int kHeartbeatTimeoutMs = 120000;
constexpr int kHeartbeatRecoveryTimeoutMs = 180000;

int64_t ElapsedMs(Clock::time_point since) {
    return std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now() -
                                                                 since)
        .count();
}

// Value of a Prometheus gauge without labels, -1 when the body has no such
// sample.
int64_t ParseMetric(const std::string& body, const std::string& name) {
    std::istringstream stream(body);
    std::string line;
    while (std::getline(stream, line)) {
        if (!line.starts_with(name)) continue;
        const auto space = line.find(' ');
        if (space == std::string::npos || line.substr(0, space) != name) {
            continue;
        }
        try {
            return std::stoll(line.substr(space + 1));
        } catch (const std::exception&) {
            return -1;
        }
    }
    return -1;
}

class SubmasterStoreFaultTest : public SubmasterTestBase {
   protected:
    struct Store {
        std::shared_ptr<RealClient> client;
        cvm::SegmentDescriptor descriptor;
    };

    // A stall, a re-discovery and a leader scan each take their time.
    int GetTestCaseTimeoutSecs() const override { return 600; }

    void TearDown() override {
        lease_keeper_stop_.store(true);
        if (lease_keeper_.joinable()) {
            lease_keeper_.join();
        }
        // Release the stores while etcd and the masters are still alive: the
        // destructor revokes the lease and unmounts the segment.
        stores_.clear();
        SubmasterTestBase::TearDown();
    }

    // ---- etcd view ---------------------------------------------------------

    std::vector<cvm::SegmentDescriptor> Descriptors() {
        std::vector<cvm::SegmentDescriptor> out;
        ViewVersionId version = 0;
        if (cvm::EtcdViewStore::LoadAllSegmentDescriptors(
                cluster().ns(), out, version) != ErrorCode::OK) {
            return {};
        }
        return out;
    }

    std::optional<cvm::SegmentDescriptor> FindDescriptor(
        const std::string& endpoint) {
        for (const auto& descriptor : Descriptors()) {
            if (descriptor.te_endpoint == endpoint) {
                return descriptor;
            }
        }
        return std::nullopt;
    }

    // By segment id: a replacement Store may reuse the transport endpoint, so
    // the endpoint does not identify a descriptor.
    std::optional<cvm::SegmentDescriptor> FindDescriptorById(
        const std::string& segment_id) {
        for (const auto& descriptor : Descriptors()) {
            if (descriptor.segment_id == segment_id) {
                return descriptor;
            }
        }
        return std::nullopt;
    }

    std::map<std::string, std::string> Registrations() {
        std::map<std::string, std::string> out;
        if (cvm::EtcdViewStore::LoadActiveStoreRegistrations(
                cluster().ns(), out) != ErrorCode::OK) {
            return {};
        }
        return out;
    }

    // Modification revision of the registration key, 0 when it is absent.
    EtcdRevisionId RegistrationRevision(const std::string& endpoint) {
        const auto key = cvm::StoreRegistrationKey(cluster().ns(), endpoint);
        std::string value;
        EtcdRevisionId mod_revision = 0;
        EtcdRevisionId read_revision = 0;
        if (EtcdHelper::GetRevisioned(key, /*serializable=*/false, value,
                                      mod_revision,
                                      read_revision) != ErrorCode::OK) {
            return 0;
        }
        return mod_revision;
    }

    bool WaitIsolated(const std::string& endpoint, bool isolated,
                      int timeoutMs) {
        return cluster().WaitForExpectedResult(
            [&] {
                const auto descriptor = FindDescriptor(endpoint);
                return descriptor.has_value() &&
                       descriptor->isolated == isolated;
            },
            timeoutMs, 200);
    }

    bool WaitIsolatedById(const std::string& segment_id, bool isolated,
                          int timeoutMs) {
        return cluster().WaitForExpectedResult(
            [&] {
                const auto descriptor = FindDescriptorById(segment_id);
                return descriptor.has_value() &&
                       descriptor->isolated == isolated;
            },
            timeoutMs, 200);
    }

    bool WaitRegistration(const std::string& endpoint, const std::string& value,
                          int timeoutMs) {
        return cluster().WaitForExpectedResult(
            [&] {
                const auto registrations = Registrations();
                const auto it = registrations.find(endpoint);
                return it != registrations.end() && it->second == value;
            },
            timeoutMs, 100);
    }

    // The client writes the key again when it re-registers after its lease
    // broke, which moves the modification revision.
    bool WaitRegistrationRewritten(const std::string& endpoint,
                                   EtcdRevisionId before, int timeoutMs) {
        return cluster().WaitForExpectedResult(
            [&] { return RegistrationRevision(endpoint) > before; }, timeoutMs,
            100);
    }

    bool WaitRegistrationGone(const std::string& endpoint, int timeoutMs) {
        return cluster().WaitForExpectedResult(
            [&] { return Registrations().count(endpoint) == 0; }, timeoutMs,
            100);
    }

    // The masters that currently hold a mount of the segment.
    std::set<std::string> MountedOn(const std::string& segment_id) {
        std::vector<std::pair<std::string, cvm::MountEntry>> entries;
        ViewVersionId version = 0;
        std::set<std::string> masters;
        if (cvm::EtcdViewStore::LoadAllMountEntries(cluster().ns(), entries,
                                                    version) != ErrorCode::OK) {
            return masters;
        }
        for (const auto& [master_id, entry] : entries) {
            if (entry.segment_id == segment_id) {
                masters.insert(master_id);
            }
        }
        return masters;
    }

    // ---- stores ------------------------------------------------------------

    // A Store client with a TCP memory segment; waits until its lease managed
    // descriptor is published. Create it once per case, never in a loop.
    std::optional<Store> StartStore() {
        std::set<std::string> known;
        for (const auto& descriptor : Descriptors()) {
            known.insert(descriptor.te_endpoint);
        }
        auto client = CreateClientWithStore();
        if (!client) {
            return std::nullopt;
        }
        stores_.push_back(client);
        Store store;
        store.client = client;
        const bool published = cluster().WaitForExpectedResult(
            [&] {
                for (const auto& descriptor : Descriptors()) {
                    if (known.count(descriptor.te_endpoint) == 0) {
                        store.descriptor = descriptor;
                        return true;
                    }
                }
                return false;
            },
            30000, 200);
        if (!published) {
            return std::nullopt;
        }
        return store;
    }

    static ErrorCode PutOn(const std::shared_ptr<RealClient>& store,
                           const std::string& key, const std::string& value) {
        const ReplicateConfig config;
        const int rc = store->put(
            key, std::span<const char>(value.data(), value.size()), config);
        return static_cast<ErrorCode>(rc);
    }

    static std::optional<std::string> GetFrom(
        const std::shared_ptr<RealClient>& store, const std::string& key) {
        std::shared_ptr<BufferHandle> handle = store->get_buffer(key);
        if (!handle || handle->ptr() == nullptr) {
            return std::nullopt;
        }
        return std::string(static_cast<const char*>(handle->ptr()),
                           handle->size());
    }

    // A key whose partition is owned by the given master right now.
    std::string KeyOwnedBy(int master_index) {
        for (int attempt = 0; attempt < 5000; ++attempt) {
            const std::string key = NewKey("owned");
            if (PrimaryIndexOf(PartitionOf(key)) == master_index) {
                return key;
            }
        }
        return std::string();
    }

    // Polls a write of a key owned by `master_index` until it is refused. The
    // store writes one byte per attempt, so nothing overlaps on another
    // master's allocator.
    bool WaitWriteRefused(const std::shared_ptr<RealClient>& store,
                          int master_index, int timeoutMs) {
        return cluster().WaitForExpectedResult(
            [&] {
                const std::string key = KeyOwnedBy(master_index);
                return !key.empty() && PutOn(store, key, "x") != ErrorCode::OK;
            },
            timeoutMs, 200);
    }

    // Polls a write of a key owned by `master_index` until it is accepted.
    // Returns the key that was written, empty on timeout.
    std::string WaitWriteAccepted(const std::shared_ptr<RealClient>& store,
                                  int master_index, const std::string& value,
                                  int timeoutMs) {
        std::string written;
        cluster().WaitForExpectedResult(
            [&] {
                const std::string key = KeyOwnedBy(master_index);
                if (key.empty() || PutOn(store, key, value) != ErrorCode::OK) {
                    return false;
                }
                written = key;
                return true;
            },
            timeoutMs, 200);
        return written;
    }

    // ---- fault injection ---------------------------------------------------

    // Freezes etcd for `seconds`, resumes it and waits until every master is
    // registered again (the CVM leader may have changed).
    void StallEtcd(int seconds) {
        cluster().StopEtcd();
        std::this_thread::sleep_for(std::chrono::seconds(seconds));
        cluster().ContEtcd();
        ASSERT_TRUE(cluster().WaitEtcdAlive(30)) << cluster().LastFailure();
        ASSERT_TRUE(cluster().WaitAllMastersReady(120))
            << cluster().LastFailure();
    }

    // 手法 B: another incarnation owns the endpoint now. The lease of the test
    // is renewed by a helper thread until the case ends.
    void OverrideRegistration(const std::string& endpoint,
                              const std::string& value) {
        EtcdLeaseId lease = 0;
        ASSERT_EQ(EtcdHelper::GrantLease(60, lease), ErrorCode::OK);
        ASSERT_EQ(cvm::EtcdViewStore::RegisterStoreWithLease(
                      cluster().ns(), endpoint, value, lease),
                  ErrorCode::OK);
        override_leases_.push_back(lease);
        if (!lease_keeper_.joinable()) {
            lease_keeper_stop_.store(false);
            lease_keeper_ = std::thread([this] {
                while (!lease_keeper_stop_.load()) {
                    for (int i = 0; i < 200 && !lease_keeper_stop_.load();
                         ++i) {
                        std::this_thread::sleep_for(
                            std::chrono::milliseconds(100));
                    }
                    for (const auto lease : override_leases_) {
                        (void)EtcdHelper::KeepAliveOnce(lease, 2000);
                    }
                }
            });
        }
    }

    void DeleteRegistration(const std::string& endpoint) {
        const auto key = cvm::StoreRegistrationKey(cluster().ns(), endpoint);
        const auto end = cvm::PrefixEnd(key);
        (void)EtcdHelper::DeleteRange(key.data(), key.size(), end.data(),
                                      end.size());
    }

    std::string DescriptorRaw(const std::string& segment_id) {
        const auto key =
            cvm::SegmentNeutralEntityKey(cluster().ns(), segment_id);
        std::string value;
        EtcdRevisionId revision = 0;
        if (EtcdHelper::Get(key.data(), key.size(), value, revision) !=
            ErrorCode::OK) {
            return {};
        }
        return value;
    }

    int64_t TotalCapacityMetric(uint32_t master_index) {
        const auto response = cluster().AdminGet(master_index, "/metrics");
        if (!response.Ok()) {
            return -1;
        }
        return ParseMetric(response.body, "master_total_capacity_bytes");
    }

    std::vector<std::shared_ptr<RealClient>> stores_;
    std::vector<EtcdLeaseId> override_leases_;
    std::thread lease_keeper_;
    std::atomic<bool> lease_keeper_stop_{false};
};

// One submaster, so a refused allocation stays refused: there is no peer the
// inter-master remote allocation could fall back to.
class SubmasterStoreFaultSingleMasterTest : public SubmasterStoreFaultTest {
   protected:
    void ConfigureCluster(SubmasterClusterOptions& opts) override {
        opts.numMasters = 1;
    }
};

// ---------------------------------------------------------------------------
// S1: an expired Store lease isolates the segment and the client's own
// re-registration heals it.
//
// The client retries its registration every 3 s and the leader scans every
// 5 s, so a real expiry alone can slip through unnoticed. The case therefore
// (1) lets the lease really break (手法 A) and checks the client comes back
// with the same incarnation, (2) holds the registration absent until the
// leader isolated the segment, and (3) freezes etcd again so the client
// itself re-registers and the leader clears the isolation.

TEST_F(SubmasterStoreFaultSingleMasterTest,
       S1_ExpiredStoreLeaseIsolatesAndTheClientHeals) {
    const auto store = StartStore();
    ASSERT_TRUE(store.has_value()) << clientError();
    const auto& endpoint = store->descriptor.te_endpoint;
    const auto& instance = store->descriptor.store_instance_id;
    ASSERT_TRUE(store->descriptor.store_lease_managed);
    ASSERT_FALSE(instance.empty());
    ASSERT_EQ(Registrations()[endpoint], instance);

    // Only keys of one master, so every object shares one allocator.
    constexpr int kHome = 0;
    const std::string key = KeyOwnedBy(kHome);
    ASSERT_FALSE(key.empty());
    ASSERT_EQ(PutOn(store->client, key, "before"), ErrorCode::OK);
    ASSERT_EQ(GetFrom(store->client, key),
              std::optional<std::string>("before"));

    // 手法 A: the client's lease breaks while etcd is frozen. Its lease
    // thread then grants a new lease and writes the key again with the same
    // incarnation.
    const EtcdRevisionId revision_before = RegistrationRevision(endpoint);
    ASSERT_GT(revision_before, 0);
    cluster().StopEtcd();
    std::this_thread::sleep_for(std::chrono::seconds(15));
    cluster().ContEtcd();
    EXPECT_TRUE(WaitRegistrationRewritten(endpoint, revision_before, 30000))
        << "the client did not re-register after its lease broke";
    EXPECT_TRUE(WaitRegistration(endpoint, instance, 30000))
        << "the incarnation changed";
    ASSERT_TRUE(cluster().WaitEtcdAlive(30)) << cluster().LastFailure();
    ASSERT_TRUE(cluster().WaitAllMastersReady(120)) << cluster().LastFailure();

    // Hold the registration absent until the leader isolated the segment.
    const auto hold_started = Clock::now();
    bool isolated = false;
    while (ElapsedMs(hold_started) < kLeaderScanTimeoutMs && !isolated) {
        if (Registrations().count(endpoint) != 0) {
            DeleteRegistration(endpoint);
        }
        isolated = WaitIsolated(endpoint, true, 500);
    }
    ASSERT_TRUE(isolated) << "the leader did not isolate the segment";
    EXPECT_TRUE(WaitWriteRefused(store->client, kHome, kConvergenceTimeoutMs))
        << "the isolated segment still takes writes";

    // The client only re-registers when its own lease breaks: freeze etcd
    // again and let it heal itself.
    StallEtcd(15);
    EXPECT_TRUE(WaitRegistration(endpoint, instance, 30000))
        << "the client did not re-register after the second stall";
    EXPECT_TRUE(WaitIsolated(endpoint, false, kLeaderScanTimeoutMs))
        << "the leader did not clear the isolation";

    const std::string after =
        WaitWriteAccepted(store->client, kHome, "after", kConvergenceTimeoutMs);
    ASSERT_FALSE(after.empty()) << "the segment still refuses writes";
    EXPECT_EQ(GetFrom(store->client, after),
              std::optional<std::string>("after"));
    EXPECT_EQ(GetFrom(store->client, key),
              std::optional<std::string>("before"));
}

// ---------------------------------------------------------------------------
// S2: a foreign incarnation isolates the segment; a replacement that reuses
// the endpoint is not excluded; the own incarnation clears the isolation.

TEST_F(SubmasterStoreFaultSingleMasterTest,
       S2_ForeignIncarnationIsolatesAndOwnOneHeals) {
    const auto store = StartStore();
    ASSERT_TRUE(store.has_value()) << clientError();
    const auto& endpoint = store->descriptor.te_endpoint;
    const auto& instance = store->descriptor.store_instance_id;
    ASSERT_TRUE(store->descriptor.store_lease_managed);

    // 手法 B: another incarnation owns the endpoint.
    OverrideRegistration(endpoint, kForeignIncarnation);
    ASSERT_TRUE(WaitIsolated(endpoint, true, kLeaderScanTimeoutMs))
        << "the leader did not isolate the segment of the foreign incarnation";
    constexpr int kHome = 0;
    EXPECT_TRUE(WaitWriteRefused(store->client, kHome, kConvergenceTimeoutMs))
        << "the isolated segment still takes writes";

    // A replacement Store reuses the transport endpoint under a new segment
    // id. It is mounted through a raw MasterClient on the master that holds
    // the isolated segment, so the descriptor is a real, allocatable one.
    const auto mounted_on = MountedOn(store->descriptor.segment_id);
    ASSERT_FALSE(mounted_on.empty()) << "the store segment is not mounted";
    const int holder = MasterIndexOf(*mounted_on.begin());
    ASSERT_GE(holder, 0);
    MasterClient raw(generate_uuid());
    ASSERT_EQ(raw.Connect(cluster().master(holder).id), ErrorCode::OK);
    Segment replacement;
    replacement.id = generate_uuid();
    replacement.name = "s2_replacement_segment";
    replacement.base = 0x500000000;
    replacement.size = 16 * 1024 * 1024;
    replacement.te_endpoint = endpoint;
    replacement.protocol = "tcp";
    ASSERT_TRUE(raw.MountSegment(replacement).has_value());

    const std::string replacement_id = UuidToString(replacement.id);
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] {
            for (const auto& descriptor : Descriptors()) {
                if (descriptor.segment_id == replacement_id) {
                    return true;
                }
            }
            return false;
        },
        30000, 200))
        << "the replacement descriptor was not published";
    // The leader leaves the healthy incarnation alone and keeps the old one
    // isolated.
    EXPECT_TRUE(WaitIsolatedById(store->descriptor.segment_id, true, 10000));
    EXPECT_FALSE(FindDescriptorById(replacement_id)->isolated);
    const std::string replacement_key = KeyOwnedBy(holder);
    ASSERT_FALSE(replacement_key.empty());
    ReplicateConfig config;
    config.replica_num = 1;
    config.preferred_segments = {replacement.name};
    // PutStart only reserves a range on the replacement segment.
    const auto allocated = raw.PutStart(replacement_key, {1024}, config);
    ASSERT_TRUE(allocated.has_value())
        << "the replacement on the same endpoint was excluded too: "
        << toString(allocated.error());

    // The replacement has no memory backing: it proved the recovered-endpoint
    // rule via PutStart (range reservation only). Before any real data write it
    // must leave the allocator's candidate set, or the healing PutOn may land
    // on it and memcpy into the unmapped address 0x500000000 (SIGSEGV).
    ASSERT_TRUE(raw.UnmountSegment(replacement.id).has_value());
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] { return !FindDescriptorById(replacement_id).has_value(); }, 30000,
        200))
        << "the replacement descriptor did not go offline";
    EXPECT_TRUE(MountedOn(replacement_id).empty());

    // The own incarnation registers again: the isolation is cleared.
    ASSERT_EQ(cvm::EtcdViewStore::RegisterStoreWithLease(
                  cluster().ns(), endpoint, instance, override_leases_.front()),
              ErrorCode::OK);
    EXPECT_TRUE(WaitIsolatedById(store->descriptor.segment_id, false,
                                 kLeaderScanTimeoutMs))
        << "the leader did not clear the isolation";
    const std::string healed = WaitWriteAccepted(store->client, kHome, "healed",
                                                 kConvergenceTimeoutMs);
    ASSERT_FALSE(healed.empty()) << "the segment still refuses writes";
    EXPECT_EQ(GetFrom(store->client, healed),
              std::optional<std::string>("healed"));
}

// ---------------------------------------------------------------------------
// S3: a graceful exit is not an isolation: the registration and the descriptor
// go away, and the other Store keeps working.

TEST_F(SubmasterStoreFaultTest, S3_GracefulExitLeavesNoIsolatedDescriptor) {
    auto first = StartStore();
    ASSERT_TRUE(first.has_value()) << clientError();
    const auto second = StartStore();
    ASSERT_TRUE(second.has_value()) << clientError();
    constexpr int kHome = 0;
    const std::string second_key = KeyOwnedBy(kHome);
    ASSERT_FALSE(second_key.empty());
    ASSERT_EQ(PutOn(second->client, second_key, "second"), ErrorCode::OK);

    const std::string first_endpoint = first->descriptor.te_endpoint;
    const std::string first_segment = first->descriptor.segment_id;
    ASSERT_TRUE(Registrations().count(first_endpoint) != 0);

    // The destructor revokes the lease and unmounts the segment.
    auto first_client = first->client;
    first->client.reset();
    stores_.erase(std::find(stores_.begin(), stores_.end(), first_client));
    first_client.reset();

    EXPECT_TRUE(WaitRegistrationGone(first_endpoint, 15000))
        << "the registration outlived the client";
    EXPECT_TRUE(cluster().WaitForExpectedResult(
        [&] {
            for (const auto& descriptor : Descriptors()) {
                if (descriptor.segment_id == first_segment) {
                    return false;
                }
            }
            return true;
        },
        15000, 200))
        << "the descriptor of the exited store is still there";
    // Nothing isolated is left behind.
    for (const auto& descriptor : Descriptors()) {
        EXPECT_FALSE(descriptor.isolated) << descriptor.segment_id;
    }

    // The other Store is untouched.
    const auto registrations = Registrations();
    EXPECT_EQ(registrations.count(second->descriptor.te_endpoint), 1u);
    EXPECT_TRUE(FindDescriptor(second->descriptor.te_endpoint).has_value());
    EXPECT_EQ(GetFrom(second->client, second_key),
              std::optional<std::string>("second"));
    const std::string next = KeyOwnedBy(kHome);
    ASSERT_FALSE(next.empty());
    ASSERT_EQ(PutOn(second->client, next, "next"), ErrorCode::OK);
    EXPECT_EQ(GetFrom(second->client, next),
              std::optional<std::string>("next"));
}

// ---------------------------------------------------------------------------
// S4: every submaster converges on the isolation, not only the leader.
//
// The remote allocation path of a peer ignores the exclusion sets, so a write
// succeeds either way. What tells the masters apart is where the owner
// allocated: a master that excludes the segment has to ask a peer and logs
// "remote replica(s) for key=...", a master that has not converged allocates
// locally and logs nothing.

TEST_F(SubmasterStoreFaultTest, S4_EverySubmasterExcludesTheIsolatedSegment) {
    const auto store = StartStore();
    ASSERT_TRUE(store.has_value()) << clientError();
    const auto& endpoint = store->descriptor.te_endpoint;
    const auto& instance = store->descriptor.store_instance_id;

    OverrideRegistration(endpoint, kForeignIncarnation);
    ASSERT_TRUE(WaitIsolated(endpoint, true, kLeaderScanTimeoutMs));

    // One raw client per master, each writing keys that master owns.
    // PutStart only reserves a range, no data is written.
    std::vector<std::unique_ptr<MasterClient>> raw_clients;
    for (uint32_t i = 0; i < cluster().MasterCount(); ++i) {
        raw_clients.push_back(std::make_unique<MasterClient>(generate_uuid()));
        ASSERT_EQ(raw_clients.back()->Connect(cluster().master(i).id),
                  ErrorCode::OK);
    }
    const auto put = [&](uint32_t i, const std::string& key) {
        ReplicateConfig config;
        config.replica_num = 1;
        return raw_clients[i]->PutStart(key, {1024}, config);
    };
    const auto went_remote = [&](uint32_t i, const std::string& key) {
        return cluster().MasterLogContains(i,
                                           "remote replica(s) for key=" + key);
    };

    for (uint32_t i = 0; i < cluster().MasterCount(); ++i) {
        const bool excluded = cluster().WaitForExpectedResult(
            [&] {
                const std::string key = KeyOwnedBy(static_cast<int>(i));
                if (key.empty()) return false;
                // Refused outright is fine too; otherwise the owner must have
                // asked a peer.
                return !put(i, key).has_value() || went_remote(i, key);
            },
            kConvergenceTimeoutMs, 500);
        EXPECT_TRUE(excluded)
            << "master " << i << " allocated on the isolated segment itself";
    }

    // The own incarnation is back: every master allocates locally again.
    ASSERT_EQ(cvm::EtcdViewStore::RegisterStoreWithLease(
                  cluster().ns(), endpoint, instance, override_leases_.front()),
              ErrorCode::OK);
    ASSERT_TRUE(WaitIsolated(endpoint, false, kLeaderScanTimeoutMs));
    for (uint32_t i = 0; i < cluster().MasterCount(); ++i) {
        const bool local = cluster().WaitForExpectedResult(
            [&] {
                const std::string key = KeyOwnedBy(static_cast<int>(i));
                if (key.empty()) return false;
                return put(i, key).has_value() && !went_remote(i, key);
            },
            kConvergenceTimeoutMs, 500);
        EXPECT_TRUE(local) << "master " << i << " still excludes the segment";
    }
}

// ---------------------------------------------------------------------------
// S5: while etcd is frozen nothing can change the isolation decision; it only
// moves on after etcd is back.

TEST_F(SubmasterStoreFaultTest, S5_IsolationDecisionIsFrozenWhileEtcdIsDown) {
    const auto store = StartStore();
    ASSERT_TRUE(store.has_value()) << clientError();
    const auto& endpoint = store->descriptor.te_endpoint;
    const std::string raw_before = DescriptorRaw(store->descriptor.segment_id);
    ASSERT_FALSE(raw_before.empty());

    // Shorter than the 10 s store lease (the client renews it every 3 s): the
    // masters lose their 3 s registration leases, the Store keeps its key.
    cluster().StopEtcd();
    const auto frozen_at = Clock::now();
    const std::string probe_key =
        cvm::CvmNamespaceRoot(cluster().ns()) + "s5_probe";
    EXPECT_FALSE(EtcdHelper::ProbeQuorum(probe_key, 500))
        << "etcd answered while it was frozen";
    while (ElapsedMs(frozen_at) < 4000) {
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
    cluster().ContEtcd();
    ASSERT_TRUE(cluster().WaitEtcdAlive(30)) << cluster().LastFailure();
    ASSERT_TRUE(cluster().WaitAllMastersReady(120)) << cluster().LastFailure();

    // Nobody moved while the control plane was blind.
    EXPECT_EQ(DescriptorRaw(store->descriptor.segment_id), raw_before);
    EXPECT_TRUE(
        WaitRegistration(endpoint, store->descriptor.store_instance_id, 30000));

    // After etcd is back the decision moves on again.
    OverrideRegistration(endpoint, kForeignIncarnation);
    EXPECT_TRUE(WaitIsolated(endpoint, true, kLeaderScanTimeoutMs));
}

// ---------------------------------------------------------------------------
// S6: the client re-discovers the submasters when the one it talks to dies.
//
// The heartbeat pings the master the client currently talks to, which is the
// owner of the last routed key (a routed RPC switches the connection). The
// case therefore routes one read through the future victim first. The segment
// is mounted on every submaster, so a survivor already holds it: what the case
// observes is the heartbeat, the re-discovery behind it, the data of a
// surviving master and the mount entry that expires with the dead lease.
//
// The data of the dead owner is not asserted here: it is the takeover path of
// ClientSurvivesPrimaryKill, which waits for the standby to catch up before it
// kills.

TEST_F(SubmasterStoreFaultTest, S6_ClientRediscoversAfterItsMasterDies) {
    const auto store = StartStore();
    ASSERT_TRUE(store.has_value()) << clientError();
    constexpr int kVictim = 0;
    const std::string victim_id = cluster().master(kVictim).id;
    const int survivor = 1 % static_cast<int>(cluster().MasterCount());

    // A key of a surviving master, written before the fault.
    const std::string key = KeyOwnedBy(survivor);
    ASSERT_FALSE(key.empty());
    ASSERT_EQ(PutOn(store->client, key, "before"), ErrorCode::OK);
    // A routed read of a key of the victim switches the client over to it.
    const std::string victim_key = KeyOwnedBy(kVictim);
    ASSERT_FALSE(victim_key.empty());
    (void)GetFrom(store->client, victim_key);

    // RealClient::ping reports the last heartbeat result; it is not an RPC.
    const auto heartbeat_ok = [&] {
        const auto response = store->client->ping(generate_uuid());
        return response.has_value() &&
               response->client_status == ClientStatus::OK;
    };
    ASSERT_TRUE(heartbeat_ok()) << "the heartbeat is not healthy";

    const auto killed_at = Clock::now();
    cluster().KillMaster(kVictim);
    EXPECT_TRUE(cluster().WaitForExpectedResult([&] { return !heartbeat_ok(); },
                                                10000, 100))
        << "the client was not talking to the killed master";
    // Three failed pings later the client re-discovers the submasters from
    // etcd and connects to another one.
    const bool rediscovered = cluster().WaitForExpectedResult(
        [&] { return heartbeat_ok(); }, 60000, 200);
    const int64_t elapsed = ElapsedMs(killed_at);
    EXPECT_TRUE(rediscovered)
        << "the client did not re-discover a master after " << elapsed << " ms";
    std::cout << "S6: the client was back on a surviving master after "
              << elapsed << " ms" << std::endl;

    // Reads and writes of a surviving master work again.
    EXPECT_EQ(GetFrom(store->client, key),
              std::optional<std::string>("before"));
    const std::string next = KeyOwnedBy(survivor);
    ASSERT_FALSE(next.empty());
    ASSERT_EQ(PutOn(store->client, next, "after"), ErrorCode::OK);
    EXPECT_EQ(GetFrom(store->client, next),
              std::optional<std::string>("after"));

    // The mount entry of the dead master expires with its lease, the entries
    // of the surviving masters stay.
    EXPECT_TRUE(cluster().WaitForExpectedResult(
        [&] {
            const auto mounted = MountedOn(store->descriptor.segment_id);
            return mounted.count(victim_id) == 0 && !mounted.empty();
        },
        30000, 200));
}

// ---------------------------------------------------------------------------
// S7 (characterization): after a stall the Store side converges, and the
// memory capacity of the masters does not move. A lost Store lease isolates a
// memory segment, it never unmounts it, so nothing is released; releasing the
// resources of a client that really died is the master side liveness
// offboarding (U4/U5).

TEST_F(SubmasterStoreFaultTest, S7_StallConvergesWithoutReleasingCapacity) {
    const auto store = StartStore();
    ASSERT_TRUE(store.has_value()) << clientError();
    const auto& endpoint = store->descriptor.te_endpoint;
    const auto& instance = store->descriptor.store_instance_id;
    const auto mounted_on = MountedOn(store->descriptor.segment_id);
    ASSERT_FALSE(mounted_on.empty()) << "the store segment is not mounted";
    const int holder = MasterIndexOf(*mounted_on.begin());
    ASSERT_GE(holder, 0);
    const int64_t capacity_before =
        TotalCapacityMetric(static_cast<uint32_t>(holder));
    ASSERT_GT(capacity_before, 0) << "no capacity metric on the master";

    StallEtcd(15);

    // The Store side converges: the client re-registered, the segment is
    // healthy again.
    EXPECT_TRUE(WaitRegistration(endpoint, instance, 30000));
    EXPECT_TRUE(WaitIsolated(endpoint, false, kLeaderScanTimeoutMs));
    EXPECT_EQ(TotalCapacityMetric(static_cast<uint32_t>(holder)),
              capacity_before)
        << "characterization: the segment is still mounted, its capacity must "
           "not have been released";
    const std::string key = WaitWriteAccepted(store->client, /*master_index=*/0,
                                              "after", kConvergenceTimeoutMs);
    ASSERT_FALSE(key.empty()) << "the segment still refuses writes";
    EXPECT_EQ(GetFrom(store->client, key), std::optional<std::string>("after"));
}

// ---------------------------------------------------------------------------
// S8: the isolation reaches every submaster through its isolation watch, not
// only the leader, and it does so within seconds: the 600 s reconcile of
// StoreIsolationWatchLoop is a safety net, the watch event is the path. The
// case times the convergence of every master and records what the inter-master
// remote allocation does with an isolated segment (P-4).
//
// As in S4 one raw client per master writes keys that master owns; PutStart
// only reserves a range. A master that still allocates on the isolated
// segment itself has not converged; one that converged either refuses the
// write or has to ask a peer.

TEST_F(SubmasterStoreFaultTest, S8_IsolationPropagatesToEveryMasterLocally) {
    const auto store = StartStore();
    ASSERT_TRUE(store.has_value()) << clientError();
    const auto& endpoint = store->descriptor.te_endpoint;
    const auto& instance = store->descriptor.store_instance_id;
    const uint32_t master_count = cluster().MasterCount();

    std::vector<std::unique_ptr<MasterClient>> raw_clients;
    for (uint32_t i = 0; i < master_count; ++i) {
        raw_clients.push_back(std::make_unique<MasterClient>(generate_uuid()));
        ASSERT_EQ(raw_clients.back()->Connect(cluster().master(i).id),
                  ErrorCode::OK);
    }
    const auto put = [&](uint32_t i, const std::string& key) {
        ReplicateConfig config;
        config.replica_num = 1;
        return raw_clients[i]->PutStart(key, {1024}, config);
    };
    const auto went_remote = [&](uint32_t i, const std::string& key) {
        return cluster().MasterLogContains(i,
                                           "remote replica(s) for key=" + key);
    };

    // Baseline: every master allocates on its own copy of the segment, so a
    // later "not excluded" cannot be a failure that was there before. The
    // client mounts on every submaster and a mount that failed once is retried
    // by the next heartbeat (about a second), so wait for the local allocation
    // instead of asserting on the first attempt.
    for (uint32_t i = 0; i < master_count; ++i) {
        const bool local = cluster().WaitForExpectedResult(
            [&] {
                const std::string key = KeyOwnedBy(static_cast<int>(i));
                return !key.empty() && put(i, key).has_value() &&
                       !went_remote(i, key);
            },
            kBaselineTimeoutMs, 500);
        ASSERT_TRUE(local) << "master " << i
                           << " does not allocate on its own segment";
    }

    // 手法 B: another incarnation owns the endpoint.
    OverrideRegistration(endpoint, kForeignIncarnation);
    ASSERT_TRUE(WaitIsolated(endpoint, true, kLeaderScanTimeoutMs));
    const auto isolated_at = Clock::now();

    // ① Every master excludes the segment within seconds of the write. A
    // master counts as converged when its write went to a peer, or when it
    // was refused three times in a row (one refusal can be a transient).
    std::vector<int64_t> converged_at(master_count, -1);
    std::vector<std::string> outcome(master_count);
    std::vector<int> refusals(master_count, 0);
    const bool all_excluded = cluster().WaitForExpectedResult(
        [&] {
            bool done = true;
            for (uint32_t i = 0; i < master_count; ++i) {
                if (converged_at[i] >= 0) continue;
                const std::string key = KeyOwnedBy(static_cast<int>(i));
                if (key.empty()) {
                    done = false;
                    continue;
                }
                if (!put(i, key).has_value()) {
                    if (++refusals[i] >= 3) {
                        outcome[i] = "refused";
                        converged_at[i] = ElapsedMs(isolated_at);
                    } else {
                        done = false;
                    }
                    continue;
                }
                refusals[i] = 0;
                if (went_remote(i, key)) {
                    outcome[i] = "remote";
                    converged_at[i] = ElapsedMs(isolated_at);
                } else {
                    done = false;
                }
            }
            return done;
        },
        kIsolationPropagationTimeoutMs, 200);
    size_t remote_count = 0;
    for (uint32_t i = 0; i < master_count; ++i) {
        EXPECT_TRUE(all_excluded)
            << "master " << i << " allocated on the isolated segment itself";
        EXPECT_GE(converged_at[i], 0) << "master " << i;
        EXPECT_LE(converged_at[i], kIsolationPropagationTimeoutMs)
            << "master " << i;
        if (outcome[i] == "remote") ++remote_count;
        std::cout << "S8: master " << i << " excluded the segment "
                  << converged_at[i] << " ms after the isolation was written ("
                  << outcome[i] << ")" << std::endl;
    }

    // ③ (characterization, P-4): the remote allocation path does not consult
    // the isolation set, so the write of a master that excluded the segment
    // is still accepted: a peer allocates it on the isolated segment, the only
    // one of the cluster. When the remote path consults the set, every outcome
    // above becomes "refused"; flip this assertion then.
    std::cout << "S8: " << remote_count << " of " << master_count
              << " masters served their write through a peer on the isolated "
                 "segment"
              << std::endl;
    EXPECT_GT(remote_count, 0u)
        << "characterization: no master used the remote allocation path while "
           "the only segment was isolated";

    // ② The own incarnation is back: every master allocates locally again,
    // just as fast.
    ASSERT_EQ(cvm::EtcdViewStore::RegisterStoreWithLease(
                  cluster().ns(), endpoint, instance, override_leases_.front()),
              ErrorCode::OK);
    ASSERT_TRUE(WaitIsolated(endpoint, false, kLeaderScanTimeoutMs));
    const auto cleared_at = Clock::now();
    std::vector<int64_t> restored_at(master_count, -1);
    const bool all_local = cluster().WaitForExpectedResult(
        [&] {
            bool done = true;
            for (uint32_t i = 0; i < master_count; ++i) {
                if (restored_at[i] >= 0) continue;
                const std::string key = KeyOwnedBy(static_cast<int>(i));
                if (key.empty() || !put(i, key).has_value() ||
                    went_remote(i, key)) {
                    done = false;
                    continue;
                }
                restored_at[i] = ElapsedMs(cleared_at);
            }
            return done;
        },
        kIsolationPropagationTimeoutMs, 200);
    for (uint32_t i = 0; i < master_count; ++i) {
        EXPECT_TRUE(all_local)
            << "master " << i << " still excludes the segment";
        EXPECT_GE(restored_at[i], 0) << "master " << i;
        EXPECT_LE(restored_at[i], kIsolationPropagationTimeoutMs)
            << "master " << i;
        std::cout << "S8: master " << i << " allocated locally again "
                  << restored_at[i] << " ms after the isolation was cleared"
                  << std::endl;
    }
}

// ---------------------------------------------------------------------------
// S9: a frozen master (SIGSTOP: the process is alive but answers nothing) is
// the half-dead failure a kill does not cover. The client's heartbeat pings
// the master it talks to; a frozen process does not reset the connection, so
// each ping waits for the RPC request timeout (ylt default 30 s) instead of
// failing in one tick. What the case asserts is therefore the data plane: the
// pushed route moves the keys to the survivors, so reads and writes come back
// while the master is still frozen. The heartbeat is bounded generously and
// its recovery time printed.

class SubmasterStoreFaultFrozenMasterTest : public SubmasterStoreFaultTest {
   protected:
    // A 30 s ping timeout per attempt plus a rejoin.
    int GetTestCaseTimeoutSecs() const override { return 900; }
};

TEST_F(SubmasterStoreFaultFrozenMasterTest,
       S9_ClientReconnectsWhileItsMasterIsFrozen) {
    const auto store = StartStore();
    ASSERT_TRUE(store.has_value()) << clientError();
    constexpr int kVictim = 0;
    const std::string victim_id = cluster().master(kVictim).id;
    const int survivor = 1 % static_cast<int>(cluster().MasterCount());

    // A key of a surviving master, written before the fault.
    const std::string key = KeyOwnedBy(survivor);
    ASSERT_FALSE(key.empty());
    ASSERT_EQ(PutOn(store->client, key, "before"), ErrorCode::OK);
    // A routed read of a key of the victim switches the client over to it, so
    // the heartbeat talks to the master that is about to freeze.
    const std::string victim_key = KeyOwnedBy(kVictim);
    ASSERT_FALSE(victim_key.empty());
    (void)GetFrom(store->client, victim_key);

    // RealClient::ping reports the last heartbeat result; it is not an RPC.
    const auto heartbeat_ok = [&] {
        const auto response = store->client->ping(generate_uuid());
        return response.has_value() &&
               response->client_status == ClientStatus::OK;
    };
    ASSERT_TRUE(heartbeat_ok()) << "the heartbeat is not healthy";

    const auto frozen_at = Clock::now();
    cluster().StopMaster(kVictim);

    // The heartbeat while the master is frozen: the ping that was stuck on
    // the frozen process fails, and a later one is answered again. The
    // unhealthy window is short (one failed ping, then a routed RPC has
    // already moved the connection to a survivor), so a sampler thread
    // watches for it instead of a polling loop that could step over it.
    struct HeartbeatObservations {
        std::atomic<bool> saw_unhealthy{false};
        std::atomic<bool> healthy_again{false};
        std::atomic<int64_t> unhealthy_ms{-1};
        std::atomic<int64_t> healthy_ms{-1};
    } heartbeat;
    // Joins on every exit path: an ASSERT in the case body must not leave a
    // joinable thread behind.
    struct Sampler {
        std::atomic<bool> stop{false};
        std::thread thread;
        ~Sampler() {
            stop.store(true);
            if (thread.joinable()) thread.join();
        }
    } sampler;
    sampler.thread = std::thread([&] {
        while (!sampler.stop.load()) {
            const bool ok = heartbeat_ok();
            const int64_t ms = ElapsedMs(frozen_at);
            if (!ok && !heartbeat.saw_unhealthy.load()) {
                heartbeat.unhealthy_ms.store(ms);
                heartbeat.saw_unhealthy.store(true);
            }
            if (ok && heartbeat.saw_unhealthy.load() &&
                !heartbeat.healthy_again.load()) {
                heartbeat.healthy_ms.store(ms);
                heartbeat.healthy_again.store(true);
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
    });
    // Give the heartbeat time to start its next ping against the frozen
    // master before a routed write moves the client to a survivor.
    std::this_thread::sleep_for(std::chrono::milliseconds(1500));

    // ① The data plane recovers while the master is frozen: a routed write
    // and read of a survivor's key do not depend on the frozen process.
    const std::string during = WaitWriteAccepted(
        store->client, survivor, "during", kFrozenRecoveryTimeoutMs);
    const int64_t recovered_ms = ElapsedMs(frozen_at);
    ASSERT_FALSE(during.empty())
        << "the client could not write while its master was frozen";
    EXPECT_LE(recovered_ms, kFrozenRecoveryTimeoutMs);
    EXPECT_EQ(GetFrom(store->client, during),
              std::optional<std::string>("during"));
    EXPECT_EQ(GetFrom(store->client, key),
              std::optional<std::string>("before"));
    std::cout << "S9: reads and writes were back " << recovered_ms
              << " ms after the master froze" << std::endl;

    // ② The frozen master loses its registration lease, so the survivors take
    // its partitions over and the route table follows: no owner is left on
    // the frozen process.
    const bool taken_over = cluster().WaitForExpectedResult(
        [&] {
            const auto assigns = LoadPartitions();
            if (assigns.size() != cvm::kPartitionCount) return false;
            for (const auto& assign : assigns) {
                if (assign.primary_id == victim_id) return false;
            }
            const auto route = LoadRoute();
            if (!route.has_value()) return false;
            for (const auto& entry : route->entries) {
                if (entry.owner_id == victim_id) return false;
            }
            return true;
        },
        120000, 500);
    EXPECT_TRUE(taken_over)
        << "the partitions of the frozen master were not taken over";
    std::cout << "S9: the frozen master owned nothing " << ElapsedMs(frozen_at)
              << " ms after it froze" << std::endl;

    // The client noticed the frozen master and got back to a healthy one (it
    // re-discovered the submasters, or a routed RPC already moved its
    // connection to a survivor).
    const bool healthy_again = cluster().WaitForExpectedResult(
        [&] { return heartbeat.healthy_again.load(); },
        kHeartbeatRecoveryTimeoutMs, 200);
    sampler.stop.store(true);
    sampler.thread.join();
    EXPECT_TRUE(heartbeat.saw_unhealthy.load())
        << "the heartbeat kept reporting the frozen master as healthy";
    EXPECT_LE(heartbeat.unhealthy_ms.load(), kHeartbeatTimeoutMs);
    EXPECT_TRUE(healthy_again)
        << "the client did not get back to a healthy master";
    std::cout << "S9: the heartbeat reported the frozen master as unhealthy "
              << heartbeat.unhealthy_ms.load() << " ms and healthy again "
              << heartbeat.healthy_ms.load() << " ms after it froze"
              << std::endl;

    // ③ The frozen master resumes: it registers again with a new term, the
    // cluster is stable, and the client keeps working.
    cluster().ContMaster(kVictim);
    ASSERT_TRUE(cluster().WaitAllMastersReady(120)) << cluster().LastFailure();
    EXPECT_EQ(LoadMasters().size(), cluster().MasterCount());
    ASSERT_TRUE(cluster().WaitPartitionsStable(120)) << cluster().LastFailure();

    // A rejoined master that owns partitions again needs the client's segment
    // (the mount entry went away with its lease): the client mounts there
    // when the route makes it an owner again.
    const auto route = LoadRoute();
    ASSERT_TRUE(route.has_value());
    const bool victim_owns = std::any_of(
        route->entries.begin(), route->entries.end(),
        [&](const auto& entry) { return entry.owner_id == victim_id; });
    if (victim_owns) {
        EXPECT_TRUE(cluster().WaitForExpectedResult(
            [&] {
                return MountedOn(store->descriptor.segment_id)
                           .count(victim_id) != 0;
            },
            kConvergenceTimeoutMs, 200))
            << "the rejoined master owns partitions but the client did not "
               "mount its segment there";
    } else {
        std::cout << "S9: the rejoined master owns no partition, nothing to "
                     "mount"
                  << std::endl;
    }

    const std::string after = WaitWriteAccepted(store->client, survivor,
                                                "after", kConvergenceTimeoutMs);
    ASSERT_FALSE(after.empty())
        << "the client stopped writing after the rejoin";
    EXPECT_EQ(GetFrom(store->client, after),
              std::optional<std::string>("after"));
    EXPECT_EQ(GetFrom(store->client, key),
              std::optional<std::string>("before"));
}

}  // namespace
}  // namespace st
}  // namespace mooncake
