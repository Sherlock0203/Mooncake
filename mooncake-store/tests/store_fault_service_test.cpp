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

// Store / client fault handling of an in-process MasterService, on top of the
// existing MasterServiceTest fixture and the existing MasterServiceTestPeer
// (no production change).
//
//   U1-U3  ReportInvalidReplicaEndpoints: allocation exclusion, the three
//          reported forms, self-healing by a remount
//   U4-U6  client offboarding: the real-time monitor path with one-second
//          TTLs, waiting for unfinished replicas, recovery by a Ping
//   U7     NoF heartbeat unmount is gated by time, not by the failure count
//          (USE_NOF builds only)
//
// Scenario ids are the U track of
// docs/analyze/store-client-fault-test-design.md. ReportInvalidReplicaEndpoints
// resolves segment descriptors through etcd when the Store is built with
// etcd, so the suite needs a reachable etcd and is skipped without one. The
// endpoint comes from MOONCAKE_TEST_ETCD_ENDPOINTS (default 127.0.0.1:2379).

#include "master_service.h"
#include "master_service_test_fixture.h"

#include <glog/logging.h>
#include <gtest/gtest.h>

#include <chrono>
#include <cstdlib>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include "client_liveness.h"
#include "client_offboarding.h"
#include "etcd_helper.h"
#include "types.h"

namespace mooncake::test {
namespace {

using namespace std::chrono_literals;

// ---------------------------------------------------------------------------
// etcd availability (the whole suite is skipped when it is unreachable).

#ifdef STORE_USE_ETCD
std::once_flag g_etcd_probe_once;
bool g_etcd_available = false;

std::string EtcdEndpoints() {
    const char* from_env = std::getenv("MOONCAKE_TEST_ETCD_ENDPOINTS");
    return from_env != nullptr && *from_env != '\0' ? from_env
                                                    : "127.0.0.1:2379";
}

void ProbeEtcdAvailability() {
    if (EtcdHelper::ConnectToEtcdStoreClient(EtcdEndpoints()) !=
        ErrorCode::OK) {
        LOG(WARNING) << "Failed to initialize etcd client, skipping tests.";
        g_etcd_available = false;
        return;
    }
    const std::string probe_key = "store_fault_service_probe_connection_key";
    std::string value;
    EtcdRevisionId revision = 0;
    if (EtcdHelper::Get(probe_key.data(), probe_key.size(), value, revision) ==
        ErrorCode::ETCD_OPERATION_ERROR) {
        LOG(WARNING) << "Etcd not reachable at " << EtcdEndpoints()
                     << ", skipping store fault service tests.";
        g_etcd_available = false;
        return;
    }
    g_etcd_available = true;
}

std::optional<std::string> GetEtcdSkipReason() {
    std::call_once(g_etcd_probe_once, ProbeEtcdAvailability);
    if (!g_etcd_available) {
        return "Etcd server not reachable at " + EtcdEndpoints();
    }
    return std::nullopt;
}
#else
std::optional<std::string> GetEtcdSkipReason() {
    return "Etcd HA backend is not enabled in this build";
}
#endif

// Injects a completed LOCAL_DISK replica for `key` owned by `client_id`
// without running the offload pipeline (same shortcut as
// master_service_test.cpp).
bool InjectLocalDiskReplica(MasterService& service, const UUID& client_id,
                            const std::string& key, int64_t size,
                            const std::string& transport_endpoint) {
    std::vector<OffloadTaskItem> tasks{
        OffloadTaskItem{.tenant_id = "default", .key = key, .size = size}};
    StorageObjectMetadata metadata;
    metadata.bucket_id = 0;
    metadata.offset = 0;
    metadata.key_size = static_cast<int64_t>(key.size());
    metadata.data_size = size;
    metadata.transport_endpoint = transport_endpoint;
    std::vector<StorageObjectMetadata> metas{metadata};
    // NotifyOffloadSuccess only accepts a client with a liveness record and a
    // LOCAL_DISK segment; a repeated mount of the same client is harmless.
    (void)service.MountLocalDiskSegment(client_id, true);
    return service.NotifyOffloadSuccess(client_id, tasks, metas).has_value();
}

class StoreFaultServiceTest : public MasterServiceTest {
   protected:
    void SetUp() override {
        MasterServiceTest::SetUp();
        if (const auto reason = GetEtcdSkipReason()) {
            GTEST_SKIP() << *reason;
        }
    }

    // The client monitor wakes up every second; one-second TTLs make the
    // suspicion and the retirement happen within a few seconds.
    static MasterServiceConfig FastLivenessConfig(bool offload = false) {
        auto builder = MasterServiceConfig::builder()
                           .set_client_active_ttl_sec(1)
                           .set_client_suspicion_ttl_sec(1);
        if (offload) {
            builder.set_enable_offload(true);
        }
        return builder.build();
    }

    // Puts `count` completed objects with one replica each and no preferred
    // segment, so the allocator picks the segment.
    std::vector<std::string> PutSpread(MasterService& service,
                                       const UUID& client_id,
                                       const std::string& prefix, int count) {
        std::vector<std::string> keys;
        keys.reserve(count);
        ReplicateConfig config;
        config.replica_num = 1;
        for (int i = 0; i < count; ++i) {
            std::string key = prefix + "_" + std::to_string(i);
            PutCompletedObject(service, client_id, key, config);
            keys.push_back(std::move(key));
        }
        return keys;
    }

    // A segment whose transport endpoint is not its name, so the endpoint and
    // the name form of a report can be told apart.
    Segment MakeEndpointSegment(const std::string& name,
                                const std::string& endpoint,
                                size_t base = kDefaultSegmentBase) const {
        auto segment = MakeSegment(name, base);
        segment.te_endpoint = endpoint;
        return segment;
    }

    // Whether the client still has a LOCAL_DISK segment registered
    // (MasterService::HasMountedLocalDiskSegment is private; the peer exposes
    // the manager it asks).
    static bool HasLocalDiskSegment(MasterService& service,
                                    const UUID& client_id) {
        return MasterServiceTestPeer::LocalSsdManager(service)
            .GetUsage(client_id)
            .has_value();
    }

    // How many of the keys have a replica on the named segment.
    size_t CountOnSegment(MasterService& service,
                          const std::vector<std::string>& keys,
                          const std::string& segment_name) {
        size_t count = 0;
        for (const auto& key : keys) {
            if (GetReplicaRefcntBySegmentName(service, key, segment_name)
                    .has_value()) {
                ++count;
            }
        }
        return count;
    }
};

// ---------------------------------------------------------------------------
// U1: a reported endpoint is excluded from new allocations.

TEST_F(StoreFaultServiceTest, U1_ReportedEndpointIsExcludedFromAllocation) {
    MasterService service;
    const UUID client_id = generate_uuid();
    auto segment_a = MakeSegment("u1_segment_a");
    auto segment_b =
        MakeSegment("u1_segment_b", kDefaultSegmentBase + kDefaultSegmentSize);
    ASSERT_TRUE(service.MountSegment(segment_a, client_id).has_value());
    ASSERT_TRUE(service.MountSegment(segment_b, client_id).has_value());

    // Baseline: both segments take replicas.
    const auto baseline = PutSpread(service, client_id, "u1_base", 16);
    EXPECT_GT(CountOnSegment(service, baseline, segment_a.name), 0u);
    EXPECT_GT(CountOnSegment(service, baseline, segment_b.name), 0u);

    // The client reports a transport failure on A's endpoint.
    ASSERT_TRUE(service.ReportInvalidReplicaEndpoints({segment_a.te_endpoint})
                    .has_value());

    // Every new replica lands on B.
    const auto after = PutSpread(service, client_id, "u1_after", 16);
    EXPECT_EQ(CountOnSegment(service, after, segment_a.name), 0u);
    EXPECT_EQ(CountOnSegment(service, after, segment_b.name), after.size());
}

// ---------------------------------------------------------------------------
// U2: the exclusion heals when the worker mounts the segment again.

TEST_F(StoreFaultServiceTest, U2_RemountHealsTheReportedEndpoint) {
    MasterService service;
    const UUID client_id = generate_uuid();
    auto segment_a = MakeSegment("u2_segment_a");
    auto segment_b =
        MakeSegment("u2_segment_b", kDefaultSegmentBase + kDefaultSegmentSize);
    ASSERT_TRUE(service.MountSegment(segment_a, client_id).has_value());
    ASSERT_TRUE(service.MountSegment(segment_b, client_id).has_value());

    // A key whose only replica is on A.
    const std::string key_on_a =
        PutObjectOnSegment(service, client_id, segment_a.name);
    ASSERT_TRUE(
        service.GetReplicaList(key_on_a, TenantId::Default()).has_value());

    ASSERT_TRUE(service.ReportInvalidReplicaEndpoints({segment_a.te_endpoint})
                    .has_value());
    // The read path skips the reported endpoint as well.
    ExpectKeyHiddenFromReadApis(service, key_on_a);
    const auto excluded = PutSpread(service, client_id, "u2_excluded", 16);
    EXPECT_EQ(CountOnSegment(service, excluded, segment_a.name), 0u);

    // The worker mounts the segment again: an idempotent remount is enough.
    ASSERT_TRUE(service.MountSegment(segment_a, client_id).has_value());

    const auto readable = service.GetReplicaList(key_on_a, TenantId::Default());
    ASSERT_TRUE(readable.has_value()) << toString(readable.error());
    EXPECT_EQ(readable->replicas.size(), 1u);
    const auto healed = PutSpread(service, client_id, "u2_healed", 32);
    EXPECT_GT(CountOnSegment(service, healed, segment_a.name), 0u);
    EXPECT_GT(CountOnSegment(service, healed, segment_b.name), 0u);
}

// ---------------------------------------------------------------------------
// U3: the three reported forms. Each one feeds a different consumer:
//   endpoint      the read path (IsAwaitingRemount) and, through the name it
//                 resolves, the allocator
//   segment_name  the allocator (the exclusion set is matched by name)
//   segment_id    the vsegment quota allocator, which matches quota.segment_id
//                 (vsegment.cpp); the classic allocator is name-keyed and does
//                 not look at it. The last block is a characterization.

TEST_F(StoreFaultServiceTest, U3_TheThreeReportedForms) {
    // endpoint: allocation avoids A and the replicas already on A are hidden.
    {
        MasterService service;
        const UUID client_id = generate_uuid();
        auto segment_a = MakeEndpointSegment("u3_endpoint_a", "10.0.0.1:13001");
        auto segment_b =
            MakeEndpointSegment("u3_endpoint_b", "10.0.0.1:13002",
                                kDefaultSegmentBase + kDefaultSegmentSize);
        ASSERT_TRUE(service.MountSegment(segment_a, client_id).has_value());
        ASSERT_TRUE(service.MountSegment(segment_b, client_id).has_value());
        const std::string key_on_a =
            PutObjectOnSegment(service, client_id, segment_a.name);

        ASSERT_TRUE(
            service.ReportInvalidReplicaEndpoints({segment_a.te_endpoint})
                .has_value());
        ExpectKeyHiddenFromReadApis(service, key_on_a);
        const auto keys = PutSpread(service, client_id, "u3_endpoint", 16);
        EXPECT_EQ(CountOnSegment(service, keys, segment_a.name), 0u);
    }

    // segment_name: allocation avoids A, the read path is untouched.
    {
        MasterService service;
        const UUID client_id = generate_uuid();
        auto segment_a = MakeEndpointSegment("u3_name_a", "10.0.0.1:13011");
        auto segment_b =
            MakeEndpointSegment("u3_name_b", "10.0.0.1:13012",
                                kDefaultSegmentBase + kDefaultSegmentSize);
        ASSERT_TRUE(service.MountSegment(segment_a, client_id).has_value());
        ASSERT_TRUE(service.MountSegment(segment_b, client_id).has_value());
        const std::string key_on_a =
            PutObjectOnSegment(service, client_id, segment_a.name);

        ASSERT_TRUE(service.ReportInvalidReplicaEndpoints({segment_a.name})
                        .has_value());
        EXPECT_TRUE(
            service.GetReplicaList(key_on_a, TenantId::Default()).has_value());
        const auto keys = PutSpread(service, client_id, "u3_name", 16);
        EXPECT_EQ(CountOnSegment(service, keys, segment_a.name), 0u);
        EXPECT_EQ(CountOnSegment(service, keys, segment_b.name), keys.size());
    }

    // segment_id: the classic allocator keeps using A.
    {
        MasterService service;
        const UUID client_id = generate_uuid();
        auto segment_a = MakeEndpointSegment("u3_id_a", "10.0.0.1:13021");
        auto segment_b =
            MakeEndpointSegment("u3_id_b", "10.0.0.1:13022",
                                kDefaultSegmentBase + kDefaultSegmentSize);
        ASSERT_TRUE(service.MountSegment(segment_a, client_id).has_value());
        ASSERT_TRUE(service.MountSegment(segment_b, client_id).has_value());
        const std::string key_on_a =
            PutObjectOnSegment(service, client_id, segment_a.name);

        ASSERT_TRUE(
            service.ReportInvalidReplicaEndpoints({UuidToString(segment_a.id)})
                .has_value());
        EXPECT_TRUE(
            service.GetReplicaList(key_on_a, TenantId::Default()).has_value());
        const auto keys = PutSpread(service, client_id, "u3_id", 32);
        EXPECT_GT(CountOnSegment(service, keys, segment_a.name), 0u)
            << "characterization: the classic allocator matches the exclusion "
               "set by segment name, the id form is for the vsegment quota "
               "allocator";
    }
}

// ---------------------------------------------------------------------------
// U4: the whole offboarding flow on the real-time path. The client stops
// pinging; the monitor suspects and then retires it, and the offboarding job
// releases the segment, the handles and the local SSD registration.

TEST_F(StoreFaultServiceTest, U4_OffboardingReleasesEverythingWhenPingStops) {
    MasterService service(FastLivenessConfig(/*offload=*/true));
    const UUID client_id = generate_uuid();
    auto segment = MakeSegment("u4_segment");
    ASSERT_TRUE(service.MountSegment(segment, client_id).has_value());
    const std::string memory_key =
        PutObjectOnSegment(service, client_id, segment.name);
    const std::string disk_key = "u4_disk_key";
    ASSERT_TRUE(InjectLocalDiskReplica(service, client_id, disk_key, 1024,
                                       "u4-disk-endpoint"));
    ASSERT_TRUE(HasLocalDiskSegment(service, client_id));
    const auto liveness = FindClientLivenessForTest(service, client_id);
    ASSERT_TRUE(liveness);

    // No Ping from here on.
    WaitUntil(
        [&] { return liveness->state() == ClientLivenessState::SUSPECTED; },
        10s);
    // A suspected client stops serving its replicas but keeps them: the
    // objects and the segment are still there, only not readable.
    EXPECT_EQ(service.GetKeyCount(), 2u);
    EXPECT_FALSE(service.ExistKey(memory_key, TenantId::Default()).value());
    EXPECT_FALSE(service.ExistKey(disk_key, TenantId::Default()).value());
    EXPECT_TRUE(service.QuerySegmentStatusById(segment.id).has_value());
    EXPECT_TRUE(HasLocalDiskSegment(service, client_id));
    EXPECT_TRUE(FindClientLivenessForTest(service, client_id));

    // Offline: the job runs and the liveness record goes away with it.
    WaitUntil(
        [&] {
            return FindClientLivenessForTest(service, client_id) == nullptr;
        },
        30s);

    EXPECT_FALSE(service.QuerySegmentStatusById(segment.id).has_value());
    EXPECT_EQ(service.GetKeyCount(), 0u);
    EXPECT_FALSE(service.ExistKey(memory_key, TenantId::Default()).value());
    EXPECT_FALSE(service.ExistKey(disk_key, TenantId::Default()).value());
    EXPECT_FALSE(HasLocalDiskSegment(service, client_id));
}

// ---------------------------------------------------------------------------
// U5: offboarding waits for the unfinished replicas of the client.
//
// The job first prepares the client's segments, which invalidates every buffer
// carved from them. An object whose replicas are all such memory handles is
// invalid and is swept right away, so the wait only happens for an object that
// another replica keeps valid: here a LOCAL_DISK replica another client
// offloaded earlier.

TEST_F(StoreFaultServiceTest, U5_OffboardingWaitsForProcessingReplicas) {
    // Default TTLs: the monitor must not retire the client under the test.
    MasterService service(
        MasterServiceConfig::builder().set_enable_offload(true).build());
    const UUID client_id = generate_uuid();
    const UUID other_id = generate_uuid();
    auto segment = MakeSegment("u5_segment");
    ASSERT_TRUE(service.MountSegment(segment, client_id).has_value());

    // A write of the client that never ends ...
    ReplicateConfig config;
    config.replica_num = 1;
    config.preferred_segment = segment.name;
    const std::string key = "u5_inflight_key";
    ASSERT_TRUE(
        service.PutStart(client_id, key, TenantId::Default(), 1024, config)
            .has_value());
    // ... on a key another client already offloaded to its local disk.
    ASSERT_TRUE(InjectLocalDiskReplica(service, other_id, key, 1024,
                                       "u5-disk-endpoint"));

    const auto liveness = FindClientLivenessForTest(service, client_id);
    ASSERT_TRUE(liveness);
    // The job the retire callback of the monitor builds.
    ClientOffboardingJob job;
    job.client_id = client_id;
    job.liveness = liveness;
    job.pending_prepare_segments.push_back(
        {.segment_id = segment.id,
         .segment_name = segment.name,
         .transport_endpoint = segment.te_endpoint});

    // The job prepares the segment but refuses to clean up yet.
    EXPECT_FALSE(ProcessClientOffboardingForTest(service, job));
    EXPECT_FALSE(job.metadata_cleanup_accepted);
    EXPECT_EQ(job.prepared_segments.size(), 1u);
    EXPECT_TRUE(FindClientLivenessForTest(service, client_id));
    EXPECT_TRUE(service.QuerySegmentStatusById(segment.id).has_value());
    // The object is still there, on the other client's disk replica.
    EXPECT_TRUE(service.ExistKey(key, TenantId::Default()).value());

    // The client finishes the write; the next attempt releases everything of
    // the client and leaves the other client's replica alone.
    ASSERT_TRUE(
        service.PutEnd(client_id, key, TenantId::Default(), ReplicaType::MEMORY)
            .has_value());
    EXPECT_TRUE(ProcessClientOffboardingForTest(service, job));
    EXPECT_TRUE(job.metadata_cleanup_accepted);
    EXPECT_TRUE(job.local_ssd_unregistered);
    EXPECT_TRUE(job.prepared_segments.empty());
    EXPECT_FALSE(FindClientLivenessForTest(service, client_id));
    EXPECT_FALSE(service.QuerySegmentStatusById(segment.id).has_value());
    EXPECT_TRUE(service.ExistKey(key, TenantId::Default()).value());
}

// ---------------------------------------------------------------------------
// U6: a Ping brings a suspected client back and nothing of it is released.

TEST_F(StoreFaultServiceTest, U6_PingRecoversASuspectedClient) {
    MasterService service(FastLivenessConfig());
    const UUID client_id = generate_uuid();
    auto segment = MakeSegment("u6_segment");
    ASSERT_TRUE(service.MountSegment(segment, client_id).has_value());
    const std::string key =
        PutObjectOnSegment(service, client_id, segment.name);
    const auto liveness = FindClientLivenessForTest(service, client_id);
    ASSERT_TRUE(liveness);

    WaitUntil(
        [&] { return liveness->state() == ClientLivenessState::SUSPECTED; },
        10s);

    // One Ping is enough.
    ASSERT_TRUE(service.Ping(client_id).has_value());
    EXPECT_EQ(liveness->state(), ClientLivenessState::ACTIVE);

    // While it keeps pinging it is not retired, and it still owns everything.
    for (int i = 0; i < 6; ++i) {
        std::this_thread::sleep_for(500ms);
        ASSERT_TRUE(service.Ping(client_id).has_value());
        ASSERT_NE(liveness->state(), ClientLivenessState::OFFLINE);
    }
    EXPECT_EQ(liveness->state(), ClientLivenessState::ACTIVE);
    EXPECT_TRUE(service.QuerySegmentStatusById(segment.id).has_value());
    EXPECT_TRUE(service.ExistKey(key, TenantId::Default()).value());
}

#ifdef USE_NOF
// ---------------------------------------------------------------------------
// U7 (USE_NOF builds only): the NoF heartbeat unmount is gated by time, not by
// the number of failures. Three failures in a row within a few seconds reach
// the threshold but not the interval * threshold window since the last
// successful probe, so the segment stays mounted; it goes with the first
// failing probe after that window. Flip the marked assertion when the decision
// becomes count based.

TEST_F(StoreFaultServiceTest, U7_NoFUnmountIsGatedByTimeNotByCount) {
    MasterService service(MasterServiceConfig::builder()
                              .set_nof_heartbeat_interval_sec(10)
                              .set_nof_heartbeat_failures_threshold(3)
                              .build());
    MasterServiceTestPeer peer(service);
    peer.SetNoFProbeFnForTesting(
        [](const std::string&, uint32_t, std::string* reason) {
            if (reason != nullptr) *reason = "injected";
            return false;
        });
    const UUID client_id = generate_uuid();
    const NoFSegment segment =
        MakeNoFSegment("u7_nof_segment", "u7-nof-endpoint");
    ASSERT_TRUE(service.MountNoFSegment(segment, client_id).has_value());
    ASSERT_TRUE(peer.IsNoFSegmentMountedForTesting(segment.id));

    const auto started = std::chrono::steady_clock::now();
    const auto elapsed_ms = [&] {
        return std::chrono::duration_cast<std::chrono::milliseconds>(
                   std::chrono::steady_clock::now() - started)
            .count();
    };

    // A reported endpoint is probed at once, throttled to one probe per
    // second: three failures a second apart.
    for (uint32_t expected = 1; expected <= 3; ++expected) {
        if (expected > 1) {
            std::this_thread::sleep_for(1100ms);
        }
        ASSERT_TRUE(service.ReportInvalidReplicaEndpoints({segment.te_endpoint})
                        .has_value());
        WaitUntil(
            [&] {
                return peer.GetNoFHeartbeatFailureCountForTesting(segment.id)
                           .value_or(0) >= expected;
            },
            5000ms);
    }
    EXPECT_LT(elapsed_ms(), 30000);
    EXPECT_GE(
        peer.GetNoFHeartbeatFailureCountForTesting(segment.id).value_or(0), 3u);
    // The count threshold is reached, the 30 s window since the last
    // successful probe is not: the segment stays mounted.
    EXPECT_TRUE(peer.IsNoFSegmentMountedForTesting(segment.id))
        << "characterization: the unmount waits for interval * threshold "
           "since the last successful probe";

    // Once the window has passed, the next failing probe unmounts it.
    WaitUntil([&] { return !peer.IsNoFSegmentMountedForTesting(segment.id); },
              60000ms);
    EXPECT_GE(elapsed_ms(), 30000);
}
#endif  // USE_NOF

}  // namespace
}  // namespace mooncake::test
