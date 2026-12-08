// Copyright (c) 2026 Mooncake Authors.
//
// UbPortWatcher: store-client (storage node) UB port state observer.
//
//   G1  startup snapshot of all local UB physical ports (sysfs linkup)
//   G2  realtime link up/down via xalarm ALARM_LINK_EVENT (1016) subscription
//   G3  periodic (default 3s) sysfs reconcile + state log
//
// Observation only: this component never drives the TENT UB fault chain and
// never changes data-path behavior. Any internal failure degrades to logging.
//
// Design: docs/analyze/store-ub-link-watch-design.md (S1 + S2).
//
// Facts it relies on (verified against OLK-6.6, see design doc §1):
//   - /sys/bus/ub/devices/<uent>/port<N>/linkup emits
//     "Phy State: %u, DL State: %u" (bit0 phy, bit1 dl); virtual ports emit a
//     fixed string; read failure is -EIO. Each read is a synchronous config
//     space round-trip: never poll faster than ~100ms (default period 3s).
//   - port dirs exist only on primary entities (entity_idx == 0).
//   - primary_cna ("%#06x") equals the event's scna (ue->cna); port<N>'s N is
//     the event's port_id. (scna, port_id) is the mapping key.
//   - xalarm link payload: "<msgid>_{port_id:%u,scna:%u,event:up|down}".
//     Events may be lost (no replay): sysfs reconcile is the authority.

#pragma once

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "ub/ub_xalarm_client.h"

namespace mooncake {

enum class UbPortState { kUp, kDown, kDegraded, kUnknown };

const char* UbPortStateName(UbPortState state);

struct UbPortRecord {
    std::string entity;        // ubus entity name, e.g. "00001" (uent_num)
    uint32_t scna = 0;         // primary_cna; matches event scna
    uint16_t port_id = 0;      // port<N> index; matches event port_id
    std::string sysfs_linkup;  // cached .../port<N>/linkup path
    bool phy_up = false;
    bool dl_up = false;
    UbPortState state = UbPortState::kUnknown;
    bool pending_up = false;    // up event seen, awaiting sysfs confirmation
    bool read_error = false;    // last sysfs read failed
    int64_t changed_at_ms = 0;  // last state change (steady clock)
    uint64_t state_seq = 0;     // ++ on every state change
    std::string last_source;  // "startup" | "event" | "reconcile" | "discovery"
};

struct UbPortWatcherConfig {
    bool enabled = true;
    int interval_sec = 3;        // tick period; clamped to >= 1
    bool xalarm_enabled = true;  // false = force sysfs-only mode
    std::string sysfs_root = "/sys";
    std::string instance_tag;  // optional "client=<tag>" log field

    // Advanced/test seams (never set from environment):
    int tick_interval_ms = 0;       // 0 -> interval_sec * 1000
    int backoff_initial_ms = 1000;  // xalarm register retry backoff
    int backoff_max_ms = 30000;
    int discovery_interval_ms = 60000;  // full rescan cadence (hotplug)

    // Environment-driven configuration (client-side MC_UB_* convention):
    //   MC_UB_PORT_WATCH               bool, default true
    //   MC_UB_PORT_WATCH_INTERVAL_SEC  int,  default 3, clamped >= 1
    //   MC_UB_PORT_WATCH_XALARM        bool, default true
    //   MC_UB_PORT_WATCH_SYSFS_ROOT    path, default /sys (UT injection)
    // Invalid values fall back to defaults with a WARNING (never fail startup).
    static UbPortWatcherConfig FromEnvironment();
};

class UbPortWatcher {
   public:
    // xalarm_client: injection seam for tests. nullptr -> create the real
    // libxalarm client when enabled and compiled in (may still be nullptr).
    explicit UbPortWatcher(
        UbPortWatcherConfig config,
        std::unique_ptr<XalarmClient> xalarm_client = nullptr);
    ~UbPortWatcher();

    UbPortWatcher(const UbPortWatcher&) = delete;
    UbPortWatcher& operator=(const UbPortWatcher&) = delete;

    // Synchronous startup snapshot, then spawn tick (+ xalarm receive) thread.
    // No-op when disabled or when the UB bus is absent. Never throws/returns
    // an error to the caller: observation must not affect client setup.
    void Start();

    // Idempotent. Wakes the blocked receiver, joins both threads.
    void Stop();

    // ---- test seams ----
    // One reconcile + discovery-if-requested + log cycle (what the tick does).
    void TickOnce();
    // Parse and apply one link-event payload (what the receiver does).
    // Returns true when a known port was updated.
    bool ApplyEventPayload(const std::string& payload);
    std::vector<UbPortRecord> SnapshotRecords() const;
    bool IsRunning() const { return running_.load(std::memory_order_acquire); }
    bool XalarmConnected() const {
        return xalarm_connected_.load(std::memory_order_acquire);
    }

   private:
    struct LinkupReading {
        enum class Kind { kOk, kVirtual, kError };
        Kind kind = Kind::kError;
        bool phy = false;
        bool dl = false;
        int err = 0;
    };
    struct PendingLog {
        int severity;  // google::INFO / WARNING / ERROR
        std::string line;
    };

    static int64_t NowMs();
    static LinkupReading ReadLinkup(const std::string& path);
    static bool ReadSmallFile(const std::string& path, std::string* out);

    void DiscoverPorts(bool initial);
    void ReconcileAndLog();
    void TickLoop();
    void XalarmLoop();
    bool InterruptibleSleep(int ms);
    void FlushLogs(std::vector<PendingLog>& logs);
    std::string Tagged(const std::string& line) const;

    // Apply one sysfs reading to a record under mu_; appends edge logs.
    void ApplySysfsReading(UbPortRecord& rec, const LinkupReading& reading,
                           const char* source, int64_t now,
                           std::vector<PendingLog>& logs);

    const UbPortWatcherConfig cfg_;
    std::unique_ptr<XalarmClient> xalarm_;

    mutable std::mutex mu_;
    std::vector<UbPortRecord> ports_;
    std::map<std::pair<uint32_t, uint16_t>, size_t> index_;
    bool rescan_requested_ = false;
    int64_t last_discovery_ms_ = 0;

    std::atomic<bool> stop_{false};
    std::atomic<bool> running_{false};
    std::atomic<bool> xalarm_connected_{false};
    std::thread tick_thread_;
    std::thread recv_thread_;
    std::mutex sleep_mu_;
    std::condition_variable sleep_cv_;
};

}  // namespace mooncake