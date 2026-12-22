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

// Store lease / segment isolation contracts of EtcdViewStore against a real
// etcd, driven only through its public static API (no master, no client, no
// production change).
//
//   SetSegmentIsolation     refuse a live Store, isolate a lost or foreign
//                           incarnation, clear only on the own incarnation,
//                           CAS against the descriptor and the leader term,
//                           repeat a verdict without rewriting anything
//   SaveSegmentDescriptor   merge rules of a remount (isolation survives,
//                           incarnation cannot change)
//   RegisterStoreWithLease  the registration key lives and dies with its lease,
//                           and the active view spans every Store
//
// Scenario ids E1-E10 are the E track of the SubMaster HA chapter 9 test
// design. E11 and E12 come from the chapter 2 / 9 UT/ST design (§4.2),
// which extends that track. Every case owns its namespace; the leader
// registration the
// isolation fence refers to is created by the fixture.
//
// The suite is skipped as a whole when etcd is not reachable (same pattern as
// cvm_controller_ha_test.cpp). E8 and E9 wait for a lease to expire, so the
// binary needs a few seconds.

#include <gflags/gflags.h>
#include <glog/logging.h>
#include <gtest/gtest.h>

#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cctype>
#include <chrono>
#include <map>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include "cvm/cvm_keys.h"
#include "cvm/cvm_types.h"
#include "cvm/etcd_view_store.h"
#include "etcd_helper.h"
#include "types.h"

DEFINE_string(etcd_endpoints, "127.0.0.1:12379",
              "Etcd endpoints for the store lease tests");

namespace mooncake::test {
namespace {

using cvm::EtcdViewStore;
using cvm::SegmentDescriptor;
using mooncake::ErrorCode;

using Clock = std::chrono::steady_clock;

constexpr char kLeaderId[] = "leader-1";
constexpr char kEndpoint[] = "127.0.0.1:19000";
constexpr char kInstance[] = "incarnation-a";
constexpr char kForeign[] = "incarnation-b";
constexpr char kSegment[] = "seg-1";

// ---------------------------------------------------------------------------
// etcd availability (the whole suite is skipped when it is unreachable).

#ifdef STORE_USE_ETCD
std::once_flag g_etcd_probe_once;
bool g_etcd_available = false;

void ProbeEtcdAvailability() {
    if (EtcdHelper::ConnectToEtcdStoreClient(FLAGS_etcd_endpoints) !=
        ErrorCode::OK) {
        LOG(WARNING) << "Failed to initialize etcd client, skipping tests.";
        g_etcd_available = false;
        return;
    }
    const std::string probe_key = "store_lease_probe_connection_key";
    std::string value;
    EtcdRevisionId revision = 0;
    if (EtcdHelper::Get(probe_key.data(), probe_key.size(), value, revision) ==
        ErrorCode::ETCD_OPERATION_ERROR) {
        LOG(WARNING) << "Etcd not reachable at " << FLAGS_etcd_endpoints
                     << ", skipping store lease tests.";
        g_etcd_available = false;
        return;
    }
    g_etcd_available = true;
}

std::optional<std::string> GetEtcdSkipReason() {
    std::call_once(g_etcd_probe_once, ProbeEtcdAvailability);
    if (!g_etcd_available) {
        return "Etcd server not reachable at " + FLAGS_etcd_endpoints;
    }
    return std::nullopt;
}
#else
std::optional<std::string> GetEtcdSkipReason() {
    return "Etcd HA backend is not enabled in this build";
}
#endif

// ---------------------------------------------------------------------------
// Helpers.

std::string Sanitize(const std::string& text) {
    std::string out;
    out.reserve(text.size());
    for (const char c : text) {
        out.push_back(std::isalnum(static_cast<unsigned char>(c)) ? c : '_');
    }
    return out;
}

// A lease managed segment: the leader may isolate it once the Store
// registration of its endpoint is gone or belongs to another incarnation.
SegmentDescriptor ManagedDescriptor(const std::string& segment_id,
                                    const std::string& instance) {
    SegmentDescriptor desc;
    desc.segment_id = segment_id;
    desc.segment_name = "name-" + segment_id;
    desc.capacity = 64 * 1024 * 1024;
    desc.te_endpoint = kEndpoint;
    desc.protocol = "tcp";
    desc.host_id = "host-a";
    desc.medium = "REGISTERED_MEMORY";
    desc.store_lease_managed = true;
    desc.store_instance_id = instance;
    return desc;
}

class StoreLeaseEtcdTest : public ::testing::Test {
   protected:
    void SetUp() override {
        if (const auto reason = GetEtcdSkipReason()) {
            GTEST_SKIP() << *reason;
        }
        const auto* info =
            ::testing::UnitTest::GetInstance()->current_test_info();
        ns_ = "store_lease_" + Sanitize(info->test_suite_name()) + "_" +
              Sanitize(info->name()) + "_" + std::to_string(::getpid());
        // gtest calls TearDown() even when SetUp() skipped, and the etcd
        // helpers abort in a build without etcd: clean up only once armed.
        armed_ = true;

        // The isolation fence is the create_revision of the leader's
        // registration key, exactly what the CVM controller passes.
        cvm::MasterRegistration leader;
        leader.master_id = kLeaderId;
        leader.address = "127.0.0.1:1";
        std::string raw;
        ASSERT_EQ(EtcdViewStore::SerializeMasterRegistration(leader, raw),
                  ErrorCode::OK);
        const auto key = cvm::MasterRegistrationKey(ns_, kLeaderId);
        ASSERT_EQ(
            EtcdHelper::Put(key.data(), key.size(), raw.data(), raw.size()),
            ErrorCode::OK);
        std::vector<cvm::MasterRegistration> members;
        ViewVersionId version = 0;
        ASSERT_EQ(EtcdViewStore::LoadAllMasters(ns_, members, version),
                  ErrorCode::OK);
        const auto found = std::find_if(
            members.begin(), members.end(),
            [](const auto& member) { return member.master_id == kLeaderId; });
        ASSERT_NE(found, members.end());
        ASSERT_GT(found->create_revision, 0);
        fence_.master_id = kLeaderId;
        fence_.term = found->create_revision;
        fence_.fixed_partitions = true;
    }

    void TearDown() override {
        if (!armed_) return;
        for (const auto lease : leases_) {
            (void)EtcdHelper::RevokeLease(lease);
        }
        const auto root = cvm::CvmNamespaceRoot(ns_);
        const auto end = cvm::PrefixEnd(root);
        (void)EtcdHelper::DeleteRange(root.data(), root.size(), end.data(),
                                      end.size());
    }

    EtcdLeaseId GrantLease(int ttlSecs) {
        EtcdLeaseId lease = 0;
        EXPECT_EQ(EtcdHelper::GrantLease(ttlSecs, lease), ErrorCode::OK);
        EXPECT_NE(lease, 0);
        leases_.push_back(lease);
        return lease;
    }

    ErrorCode Register(const std::string& store_id, EtcdLeaseId lease) {
        return EtcdViewStore::RegisterStoreWithLease(ns_, kEndpoint, store_id,
                                                     lease);
    }

    std::map<std::string, std::string> Registrations() {
        std::map<std::string, std::string> out;
        EXPECT_EQ(EtcdViewStore::LoadActiveStoreRegistrations(ns_, out),
                  ErrorCode::OK);
        return out;
    }

    std::optional<SegmentDescriptor> LoadDescriptor(
        const std::string& segment_id) {
        const auto key = cvm::SegmentNeutralEntityKey(ns_, segment_id);
        std::string raw;
        EtcdRevisionId revision = 0;
        if (EtcdHelper::Get(key.data(), key.size(), raw, revision) !=
            ErrorCode::OK) {
            return std::nullopt;
        }
        SegmentDescriptor desc;
        if (EtcdViewStore::DeserializeSegmentDescriptor(raw, desc) !=
            ErrorCode::OK) {
            return std::nullopt;
        }
        return desc;
    }

    // Modification revision of segments/<id>, 0 when it is absent.
    EtcdRevisionId DescriptorRevision(const std::string& segment_id) {
        const auto key = cvm::SegmentNeutralEntityKey(ns_, segment_id);
        std::string raw;
        EtcdRevisionId mod_revision = 0;
        EtcdRevisionId read_revision = 0;
        if (EtcdHelper::GetRevisioned(key, /*serializable=*/false, raw,
                                      mod_revision,
                                      read_revision) != ErrorCode::OK) {
            return 0;
        }
        return mod_revision;
    }

    // Waits until the registration of the endpoint is gone.
    bool WaitRegistrationGoneFor(const std::string& endpoint, int timeoutMs) {
        const auto deadline =
            Clock::now() + std::chrono::milliseconds(timeoutMs);
        while (Clock::now() < deadline) {
            const auto registrations = Registrations();
            if (registrations.find(endpoint) == registrations.end()) {
                return true;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(200));
        }
        const auto registrations = Registrations();
        return registrations.find(endpoint) == registrations.end();
    }

    bool WaitRegistrationGone(int timeoutMs) {
        return WaitRegistrationGoneFor(kEndpoint, timeoutMs);
    }

    std::string ns_;
    cvm::CvmWriteFence fence_;
    std::vector<EtcdLeaseId> leases_;
    bool armed_{false};
};

// ---------------------------------------------------------------------------
// E1: a Store whose registration still names the descriptor's incarnation is
// alive; the leader must not isolate it.

TEST_F(StoreLeaseEtcdTest, E1_IsolationRefusesALiveStore) {
    ASSERT_EQ(EtcdViewStore::SaveSegmentDescriptor(
                  ns_, ManagedDescriptor(kSegment, kInstance)),
              ErrorCode::OK);
    const auto lease = GrantLease(60);
    ASSERT_EQ(Register(kInstance, lease), ErrorCode::OK);

    EXPECT_EQ(EtcdViewStore::SetSegmentIsolation(ns_, kSegment, true, fence_),
              ErrorCode::ETCD_TRANSACTION_FAIL);
    const auto after = LoadDescriptor(kSegment);
    ASSERT_TRUE(after.has_value());
    EXPECT_FALSE(after->isolated);
}

// ---------------------------------------------------------------------------
// E2: a registration of another incarnation (or none at all) is a lost Store.

TEST_F(StoreLeaseEtcdTest, E2_IsolationAcceptsAForeignOrMissingIncarnation) {
    ASSERT_EQ(EtcdViewStore::SaveSegmentDescriptor(
                  ns_, ManagedDescriptor(kSegment, kInstance)),
              ErrorCode::OK);
    const auto lease = GrantLease(60);

    // Another incarnation owns the endpoint.
    ASSERT_EQ(Register(kForeign, lease), ErrorCode::OK);
    EXPECT_EQ(EtcdViewStore::SetSegmentIsolation(ns_, kSegment, true, fence_),
              ErrorCode::OK);
    auto after = LoadDescriptor(kSegment);
    ASSERT_TRUE(after.has_value());
    EXPECT_TRUE(after->isolated);
    // Repeating the decision is a no-op.
    EXPECT_EQ(EtcdViewStore::SetSegmentIsolation(ns_, kSegment, true, fence_),
              ErrorCode::OK);

    // No registration at all.
    const auto fresh = ManagedDescriptor("seg-2", kInstance);
    ASSERT_EQ(EtcdViewStore::SaveSegmentDescriptor(ns_, fresh), ErrorCode::OK);
    EXPECT_EQ(EtcdViewStore::SetSegmentIsolation(ns_, "seg-2", true, fence_),
              ErrorCode::OK);
    after = LoadDescriptor("seg-2");
    ASSERT_TRUE(after.has_value());
    EXPECT_TRUE(after->isolated);
}

// ---------------------------------------------------------------------------
// E3: clearing the isolation requires the descriptor's own incarnation back.

TEST_F(StoreLeaseEtcdTest, E3_ClearingNeedsTheOwnIncarnation) {
    ASSERT_EQ(EtcdViewStore::SaveSegmentDescriptor(
                  ns_, ManagedDescriptor(kSegment, kInstance)),
              ErrorCode::OK);
    const auto lease = GrantLease(60);
    ASSERT_EQ(Register(kForeign, lease), ErrorCode::OK);
    ASSERT_EQ(EtcdViewStore::SetSegmentIsolation(ns_, kSegment, true, fence_),
              ErrorCode::OK);

    // The foreign incarnation is still there: the old segment stays isolated.
    EXPECT_EQ(EtcdViewStore::SetSegmentIsolation(ns_, kSegment, false, fence_),
              ErrorCode::INVALID_VERSION);
    auto after = LoadDescriptor(kSegment);
    ASSERT_TRUE(after.has_value());
    EXPECT_TRUE(after->isolated);

    // The own incarnation re-registered: the leader may clear it.
    ASSERT_EQ(Register(kInstance, lease), ErrorCode::OK);
    EXPECT_EQ(EtcdViewStore::SetSegmentIsolation(ns_, kSegment, false, fence_),
              ErrorCode::OK);
    after = LoadDescriptor(kSegment);
    ASSERT_TRUE(after.has_value());
    EXPECT_FALSE(after->isolated);
}

// ---------------------------------------------------------------------------
// E4: a request without a valid fence never writes.

TEST_F(StoreLeaseEtcdTest, E4_InvalidFenceWritesNothing) {
    ASSERT_EQ(EtcdViewStore::SaveSegmentDescriptor(
                  ns_, ManagedDescriptor(kSegment, kInstance)),
              ErrorCode::OK);

    // No term, no leader, no segment: rejected before any etcd write.
    cvm::CvmWriteFence no_term = fence_;
    no_term.term = 0;
    EXPECT_EQ(EtcdViewStore::SetSegmentIsolation(ns_, kSegment, true, no_term),
              ErrorCode::INVALID_PARAMS);
    cvm::CvmWriteFence no_leader = fence_;
    no_leader.master_id.clear();
    EXPECT_EQ(
        EtcdViewStore::SetSegmentIsolation(ns_, kSegment, true, no_leader),
        ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(EtcdViewStore::SetSegmentIsolation(ns_, "", true, fence_),
              ErrorCode::INVALID_PARAMS);

    // A leader nobody registered: the registration compare of the
    // transaction fails.
    cvm::CvmWriteFence ghost{"ghost-leader", fence_.term + 1000, true};
    EXPECT_EQ(EtcdViewStore::SetSegmentIsolation(ns_, kSegment, true, ghost),
              ErrorCode::ETCD_TRANSACTION_FAIL);

    // A segment that is not lease managed cannot be isolated either.
    auto unmanaged = ManagedDescriptor("seg-unmanaged", kInstance);
    unmanaged.store_lease_managed = false;
    ASSERT_EQ(EtcdViewStore::SaveSegmentDescriptor(ns_, unmanaged),
              ErrorCode::OK);
    EXPECT_EQ(
        EtcdViewStore::SetSegmentIsolation(ns_, "seg-unmanaged", true, fence_),
        ErrorCode::INVALID_PARAMS);

    const auto after = LoadDescriptor(kSegment);
    ASSERT_TRUE(after.has_value());
    EXPECT_FALSE(after->isolated);
    const auto unmanaged_after = LoadDescriptor("seg-unmanaged");
    ASSERT_TRUE(unmanaged_after.has_value());
    EXPECT_FALSE(unmanaged_after->isolated);
}

// ---------------------------------------------------------------------------
// E5: the isolation write is a CAS on the descriptor revision. With a third
// party rewriting the descriptor, the transaction fails and the flag keeps
// the value of the last committed write (no dirty write).

TEST_F(StoreLeaseEtcdTest, E5_DescriptorCasFailsUnderConcurrentWrites) {
    ASSERT_EQ(EtcdViewStore::SaveSegmentDescriptor(
                  ns_, ManagedDescriptor(kSegment, kInstance)),
              ErrorCode::OK);
    const auto lease = GrantLease(60);

    std::atomic<bool> stop{false};
    std::thread hammer([&] {
        while (!stop.load()) {
            // Same content every time: only the revision moves. The merge
            // rule keeps the isolation flag, so the hammer never changes it.
            (void)EtcdViewStore::SaveSegmentDescriptor(
                ns_, ManagedDescriptor(kSegment, kInstance));
        }
    });

    int cas_failures = 0;
    int committed = 0;
    bool unexpected = false;
    // The flag the last call that returned OK asked for. A call that failed
    // its CAS must not have changed the flag.
    bool last_ok_target = false;
    const auto deadline = Clock::now() + std::chrono::seconds(20);
    for (int round = 0; round < 200 && Clock::now() < deadline; ++round) {
        // A foreign registration allows isolating, the own one allows
        // clearing: both go through the descriptor CAS. Both outcomes are
        // counted instead of stopping at the first conflict, which the
        // hammer provokes almost immediately.
        for (const bool isolate : {true, false}) {
            if (Register(isolate ? kForeign : kInstance, lease) !=
                ErrorCode::OK) {
                unexpected = true;
                break;
            }
            const auto result = EtcdViewStore::SetSegmentIsolation(
                ns_, kSegment, isolate, fence_);
            if (result == ErrorCode::ETCD_TRANSACTION_FAIL) {
                ++cas_failures;
            } else if (result == ErrorCode::OK) {
                ++committed;
                last_ok_target = isolate;
            } else {
                unexpected = true;
                break;
            }
        }
        if (unexpected) break;
    }
    stop.store(true);
    hammer.join();

    EXPECT_FALSE(unexpected) << "an isolation call failed for another reason";
    EXPECT_GT(committed, 0) << "no isolation write ever committed";
    EXPECT_GT(cas_failures, 0)
        << "the descriptor was rewritten all the time but no CAS ever failed";

    // No dirty write: the flag is the one of the last call that returned OK,
    // and the rest of the descriptor is intact.
    const auto after = LoadDescriptor(kSegment);
    ASSERT_TRUE(after.has_value());
    EXPECT_EQ(after->isolated, last_ok_target);
    EXPECT_EQ(after->segment_id, kSegment);
    EXPECT_EQ(after->te_endpoint, kEndpoint);
    EXPECT_TRUE(after->store_lease_managed);
    EXPECT_EQ(after->store_instance_id, kInstance);
}

// ---------------------------------------------------------------------------
// E6: a remount overwrites the descriptor but must not erase the leader's
// isolation decision, nor the lease facts it learned.

TEST_F(StoreLeaseEtcdTest, E6_RemountKeepsTheIsolationDecision) {
    ASSERT_EQ(EtcdViewStore::SaveSegmentDescriptor(
                  ns_, ManagedDescriptor(kSegment, kInstance)),
              ErrorCode::OK);
    const auto lease = GrantLease(60);
    ASSERT_EQ(Register(kForeign, lease), ErrorCode::OK);
    ASSERT_EQ(EtcdViewStore::SetSegmentIsolation(ns_, kSegment, true, fence_),
              ErrorCode::OK);

    // What a remounting Store reports: healthy, no lease facts, new capacity.
    auto remount = ManagedDescriptor(kSegment, kInstance);
    remount.isolated = false;
    remount.store_lease_managed = false;
    remount.store_instance_id.clear();
    remount.capacity = 128 * 1024 * 1024;
    ASSERT_EQ(EtcdViewStore::SaveSegmentDescriptor(ns_, remount),
              ErrorCode::OK);

    const auto after = LoadDescriptor(kSegment);
    ASSERT_TRUE(after.has_value());
    EXPECT_TRUE(after->isolated);
    EXPECT_TRUE(after->store_lease_managed);
    EXPECT_EQ(after->store_instance_id, kInstance);
    EXPECT_EQ(after->capacity, remount.capacity);
}

// ---------------------------------------------------------------------------
// E7: a segment id belongs to one Store incarnation.

TEST_F(StoreLeaseEtcdTest, E7_SameSegmentIdCannotChangeIncarnation) {
    ASSERT_EQ(EtcdViewStore::SaveSegmentDescriptor(
                  ns_, ManagedDescriptor(kSegment, kInstance)),
              ErrorCode::OK);

    EXPECT_EQ(EtcdViewStore::SaveSegmentDescriptor(
                  ns_, ManagedDescriptor(kSegment, kForeign)),
              ErrorCode::INVALID_VERSION);
    auto after = LoadDescriptor(kSegment);
    ASSERT_TRUE(after.has_value());
    EXPECT_EQ(after->store_instance_id, kInstance);

    // The same incarnation may save again.
    EXPECT_EQ(EtcdViewStore::SaveSegmentDescriptor(
                  ns_, ManagedDescriptor(kSegment, kInstance)),
              ErrorCode::OK);

    // A descriptor that never had an incarnation (legacy, not lease managed)
    // can still adopt one.
    auto legacy = ManagedDescriptor("seg-legacy", "");
    legacy.store_lease_managed = false;
    ASSERT_EQ(EtcdViewStore::SaveSegmentDescriptor(ns_, legacy), ErrorCode::OK);
    EXPECT_EQ(EtcdViewStore::SaveSegmentDescriptor(
                  ns_, ManagedDescriptor("seg-legacy", kForeign)),
              ErrorCode::OK);
    after = LoadDescriptor("seg-legacy");
    ASSERT_TRUE(after.has_value());
    EXPECT_EQ(after->store_instance_id, kForeign);

    // An empty segment id is rejected.
    EXPECT_EQ(EtcdViewStore::SaveSegmentDescriptor(
                  ns_, ManagedDescriptor("", kInstance)),
              ErrorCode::INVALID_PARAMS);
}

// ---------------------------------------------------------------------------
// E8 (characterization): when the registration key disappears and nobody
// writes it again, the isolation stands and cannot be cleared: clearing
// requires a live registration of the descriptor's own incarnation. A Store
// whose own lease is alive does not rewrite the key (it only watches its
// keepalive), so nothing self-heals until the Store re-registers. Flip the
// marked assertions when a lost key is detected and repaired.

TEST_F(StoreLeaseEtcdTest, E8_LostRegistrationDoesNotClearIsolation) {
    ASSERT_EQ(EtcdViewStore::SaveSegmentDescriptor(
                  ns_, ManagedDescriptor(kSegment, kInstance)),
              ErrorCode::OK);
    const auto foreign_lease = GrantLease(2);
    ASSERT_EQ(Register(kForeign, foreign_lease), ErrorCode::OK);
    ASSERT_EQ(EtcdViewStore::SetSegmentIsolation(ns_, kSegment, true, fence_),
              ErrorCode::OK);

    // The foreign lease expires and nobody re-registers.
    ASSERT_TRUE(WaitRegistrationGone(15000))
        << "the short lease did not expire";
    auto after = LoadDescriptor(kSegment);
    ASSERT_TRUE(after.has_value());
    EXPECT_TRUE(after->isolated)
        << "characterization: the isolation stays without a registration";
    EXPECT_EQ(EtcdViewStore::SetSegmentIsolation(ns_, kSegment, false, fence_),
              ErrorCode::ETCD_KEY_NOT_EXIST)
        << "characterization: clearing is refused while the key is missing";
    after = LoadDescriptor(kSegment);
    ASSERT_TRUE(after.has_value());
    EXPECT_TRUE(after->isolated);

    // Only the Store itself brings the registration back.
    const auto lease = GrantLease(60);
    ASSERT_EQ(Register(kInstance, lease), ErrorCode::OK);
    EXPECT_EQ(EtcdViewStore::SetSegmentIsolation(ns_, kSegment, false, fence_),
              ErrorCode::OK);
    after = LoadDescriptor(kSegment);
    ASSERT_TRUE(after.has_value());
    EXPECT_FALSE(after->isolated);
}

// ---------------------------------------------------------------------------
// E9: a registration lives and dies with its lease; only live keys are
// reported.

TEST_F(StoreLeaseEtcdTest, E9_RegistrationLivesAndDiesWithItsLease) {
    const auto short_lease = GrantLease(2);
    const auto long_lease = GrantLease(60);
    ASSERT_EQ(Register(kForeign, short_lease), ErrorCode::OK);
    ASSERT_EQ(EtcdViewStore::RegisterStoreWithLease(ns_, "127.0.0.1:19001",
                                                    kInstance, long_lease),
              ErrorCode::OK);

    auto registrations = Registrations();
    EXPECT_EQ(registrations.size(), 2u);
    EXPECT_EQ(registrations[kEndpoint], kForeign);

    // The long lease is renewed, the short one is not.
    EXPECT_EQ(EtcdHelper::KeepAliveOnce(long_lease, 2000), ErrorCode::OK);
    ASSERT_TRUE(WaitRegistrationGone(15000))
        << "the short lease did not expire";

    registrations = Registrations();
    EXPECT_EQ(registrations.size(), 1u);
    EXPECT_EQ(registrations["127.0.0.1:19001"], kInstance);

    // Invalid registrations never reach etcd.
    EXPECT_EQ(
        EtcdViewStore::RegisterStoreWithLease(ns_, "", kInstance, long_lease),
        ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(
        EtcdViewStore::RegisterStoreWithLease(ns_, kEndpoint, "", long_lease),
        ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(
        EtcdViewStore::RegisterStoreWithLease(ns_, kEndpoint, kInstance, 0),
        ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(Registrations().size(), 1u);
}

// ---------------------------------------------------------------------------
// E10: a Store that keeps re-registering (own / foreign incarnation) while
// the leader keeps reconciling never corrupts the state: once the Store stops,
// the leader converges on "isolated <=> the registration is missing or
// foreign". Run this one under TSAN as well.

TEST_F(StoreLeaseEtcdTest, E10_ConcurrentRegistrationAndReconcileConverge) {
    ASSERT_EQ(EtcdViewStore::SaveSegmentDescriptor(
                  ns_, ManagedDescriptor(kSegment, kInstance)),
              ErrorCode::OK);
    const auto lease = GrantLease(60);

    std::atomic<bool> stop_registrar{false};
    std::atomic<bool> stop_reconciler{false};
    std::thread registrar([&] {
        int round = 0;
        while (!stop_registrar.load()) {
            (void)Register(round % 2 == 0 ? kInstance : kForeign, lease);
            ++round;
        }
    });
    // The reconciler does what the leader's ReconcileStoreLeases does.
    std::thread reconciler([&] {
        while (!stop_reconciler.load()) {
            const auto registrations = Registrations();
            const auto desc = LoadDescriptor(kSegment);
            if (!desc.has_value()) continue;
            const auto it = registrations.find(kEndpoint);
            const bool should_isolate = it == registrations.end() ||
                                        it->second != desc->store_instance_id;
            (void)EtcdViewStore::SetSegmentIsolation(ns_, kSegment,
                                                     should_isolate, fence_);
        }
    });

    std::this_thread::sleep_for(std::chrono::seconds(3));
    stop_registrar.store(true);
    registrar.join();
    // With the registration frozen, the reconciler settles.
    std::this_thread::sleep_for(std::chrono::seconds(1));
    stop_reconciler.store(true);
    reconciler.join();

    const auto registrations = Registrations();
    const auto desc = LoadDescriptor(kSegment);
    ASSERT_TRUE(desc.has_value());
    const auto it = registrations.find(kEndpoint);
    const bool lost_or_foreign =
        it == registrations.end() || it->second != desc->store_instance_id;
    EXPECT_EQ(desc->isolated, lost_or_foreign)
        << "registration="
        << (it == registrations.end() ? "<missing>" : it->second)
        << " descriptor incarnation=" << desc->store_instance_id;
}

// ---------------------------------------------------------------------------
// E11 (characterization): the leader reaches its verdict every 5 s, so the
// same call comes again and again. Repeating a verdict is a no-op: the
// descriptor is read, the flag already has the wanted value, nothing is
// written. No repeated etcd write means no repeated push to every submaster.
// Flip the marked assertions when a repeated verdict starts rewriting the
// descriptor.

TEST_F(StoreLeaseEtcdTest, E11_IsolationIsIdempotentForTheReconcileLoop) {
    ASSERT_EQ(EtcdViewStore::SaveSegmentDescriptor(
                  ns_, ManagedDescriptor(kSegment, kInstance)),
              ErrorCode::OK);
    const auto lease = GrantLease(60);
    ASSERT_EQ(Register(kForeign, lease), ErrorCode::OK);
    const auto created = DescriptorRevision(kSegment);
    ASSERT_GT(created, 0);

    ASSERT_EQ(EtcdViewStore::SetSegmentIsolation(ns_, kSegment, true, fence_),
              ErrorCode::OK);
    const auto isolated = DescriptorRevision(kSegment);
    ASSERT_GT(isolated, created);
    for (int round = 0; round < 3; ++round) {
        EXPECT_EQ(
            EtcdViewStore::SetSegmentIsolation(ns_, kSegment, true, fence_),
            ErrorCode::OK);
        // The revision is the count of writes: it must not move.
        EXPECT_EQ(DescriptorRevision(kSegment), isolated)
            << "characterization: a repeated isolate(true) rewrote the "
               "descriptor";
        const auto desc = LoadDescriptor(kSegment);
        ASSERT_TRUE(desc.has_value());
        EXPECT_TRUE(desc->isolated);
        EXPECT_EQ(desc->store_instance_id, kInstance);
    }

    // The own incarnation is back and the leader clears the flag, again and
    // again.
    ASSERT_EQ(Register(kInstance, lease), ErrorCode::OK);
    ASSERT_EQ(EtcdViewStore::SetSegmentIsolation(ns_, kSegment, false, fence_),
              ErrorCode::OK);
    const auto cleared = DescriptorRevision(kSegment);
    ASSERT_GT(cleared, isolated);
    for (int round = 0; round < 3; ++round) {
        EXPECT_EQ(
            EtcdViewStore::SetSegmentIsolation(ns_, kSegment, false, fence_),
            ErrorCode::OK);
        EXPECT_EQ(DescriptorRevision(kSegment), cleared)
            << "characterization: a repeated isolate(false) rewrote the "
               "descriptor";
        const auto desc = LoadDescriptor(kSegment);
        ASSERT_TRUE(desc.has_value());
        EXPECT_FALSE(desc->isolated);
    }
}

// ---------------------------------------------------------------------------
// E12: the active registration view the leader's liveness check reads spans
// every Store of the namespace: a live key is there with its current value, an
// expired one is absent.

TEST_F(StoreLeaseEtcdTest, E12_ActiveRegistrationsViewAcrossStores) {
    constexpr char kEndpoint2[] = "127.0.0.1:19002";
    constexpr char kEndpoint3[] = "127.0.0.1:19003";
    constexpr char kThird[] = "incarnation-c";
    const auto long_lease = GrantLease(60);
    const auto short_lease = GrantLease(2);
    ASSERT_EQ(Register(kInstance, long_lease), ErrorCode::OK);
    ASSERT_EQ(EtcdViewStore::RegisterStoreWithLease(ns_, kEndpoint2, kForeign,
                                                    short_lease),
              ErrorCode::OK);
    ASSERT_EQ(EtcdViewStore::RegisterStoreWithLease(ns_, kEndpoint3, kThird,
                                                    long_lease),
              ErrorCode::OK);

    auto registrations = Registrations();
    EXPECT_EQ(registrations.size(), 3u);
    EXPECT_EQ(registrations[kEndpoint], kInstance);
    EXPECT_EQ(registrations[kEndpoint2], kForeign);
    EXPECT_EQ(registrations[kEndpoint3], kThird);

    // The first endpoint is taken over by another incarnation (手法 B) and the
    // short lease of the second one expires.
    ASSERT_EQ(Register(kForeign, long_lease), ErrorCode::OK);
    ASSERT_TRUE(WaitRegistrationGoneFor(kEndpoint2, 15000))
        << "the short lease did not expire";

    registrations = Registrations();
    EXPECT_EQ(registrations.size(), 2u);
    EXPECT_EQ(registrations.count(kEndpoint2), 0u);
    // The value is the current one, not the one of the first registration.
    EXPECT_EQ(registrations[kEndpoint], kForeign);
    EXPECT_EQ(registrations[kEndpoint3], kThird);
}

}  // namespace
}  // namespace mooncake::test

// The binary defines --etcd_endpoints; gtest_main would never parse it and the
// flag would stay at its default, so the test provides its own entry point
// (same as cvm_controller_ha_test). gtest goes first and strips its own flags
// from argv, so --gtest_filter and --etcd_endpoints both work.
int main(int argc, char** argv) {
    google::InitGoogleLogging(argv[0]);
    ::testing::InitGoogleTest(&argc, argv);
    gflags::ParseCommandLineFlags(&argc, &argv, /*remove_flags=*/true);
    return RUN_ALL_TESTS();
}
