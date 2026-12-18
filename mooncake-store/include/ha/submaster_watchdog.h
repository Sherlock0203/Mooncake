#pragma once

#include <atomic>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <thread>

#include "types.h"

namespace mooncake::watchdog {

struct WorkProgress {
    std::atomic<uint64_t> probe{0};
    std::atomic<uint64_t> completed{0};
    std::atomic<uint64_t> running{0};
    std::atomic<bool> probe_pending{false};
};

// One local listener per SubMaster process. Disabled when no socket is set.
class HealthSocket {
   public:
    HealthSocket() = default;
    ~HealthSocket();
    HealthSocket(const HealthSocket&) = delete;
    HealthSocket& operator=(const HealthSocket&) = delete;

    bool Start();
    static void SetBusinessProbe(std::function<void()> submit,
                                 std::shared_ptr<WorkProgress> progress = {});
    static void ReportCvm(bool leader, int64_t registration_revision);
    static void ReportCvmProgress();
    static void ReportEtcd(bool reachable);
    static void ReportReplay();

   private:
    int listener_{-1};
    int lock_{-1};
    std::string path_;
    std::atomic<bool> stop_{false};
    std::thread thread_;
};

std::string AdmissionKey(const std::string& ns, const std::string& id);

// Atomically admits this launch (or re-registers the same launch) and writes
// the member key under its lease.
ErrorCode RegisterMember(const std::string& ns, const std::string& id,
                         const std::string& member_key,
                         const std::string& value, int64_t lease,
                         int64_t& revision);

}  // namespace mooncake::watchdog
