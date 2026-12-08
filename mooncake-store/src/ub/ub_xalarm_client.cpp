// Copyright (c) 2026 Mooncake Authors.
//
// libxalarm-backed XalarmClient. Compiled only when MC_STORE_HAVE_XALARM is
// defined (CMake STORE_USE_XALARM=ON and libxalarm found); otherwise
// CreateRealXalarmClient() returns nullptr and the watcher runs sysfs-only.
//
// Design: docs/analyze/store-ub-link-watch-design.md §5 (S2).

#include "ub/ub_xalarm_client.h"

#include <sys/socket.h>

#include <cerrno>
#include <cstring>
#include <mutex>

#include <glog/logging.h>

#ifdef MC_STORE_HAVE_XALARM
#include <xalarm/register_xalarm.h>
#endif

namespace mooncake {

#ifdef MC_STORE_HAVE_XALARM

namespace {

class RealXalarmClient final : public XalarmClient {
   public:
    RealXalarmClient() = default;

    ~RealXalarmClient() override { Unregister(); }

    int Register(const std::vector<uint16_t>& alarm_ids) override {
        if (alarm_ids.empty() || alarm_ids.size() > MAX_NUM_OF_ALARM_ID) {
            return -EINVAL;
        }
        struct alarm_subscription_info filter{};
        filter.len = static_cast<unsigned int>(alarm_ids.size());
        for (size_t i = 0; i < alarm_ids.size(); ++i) {
            if (alarm_ids[i] < MIN_ALARM_ID ||
                alarm_ids[i] > MIN_ALARM_ID + MAX_NUM_OF_ALARM_ID - 1) {
                return -EINVAL;
            }
            filter.id_list[i] = alarm_ids[i];
        }
        std::lock_guard<std::mutex> lock(mu_);
        if (reg_ != nullptr) {
            // Contract violation: Register is receive-thread-only and must be
            // paired with Unregister. Refuse instead of leaking a connection.
            return -EALREADY;
        }
        return xalarm_register_event(&reg_, filter);
    }

    int GetEvent(XalarmEvent* out) override {
        if (out == nullptr) {
            return -EINVAL;
        }
        struct alarm_register* reg = nullptr;
        {
            std::lock_guard<std::mutex> lock(mu_);
            reg = reg_;
        }
        if (reg == nullptr) {
            return -EOPNOTSUPP;
        }
        struct alarm_msg msg{};
        int ret = xalarm_get_event(&msg, reg);
        if (ret < 0) {
            // xalarm_get_event already close()d the fd on error but leaves the
            // stale number in the struct; a later Unregister would close it
            // again (double-close may hit a recycled fd). Neutralize it here;
            // we own the struct and this runs on the receive thread.
            std::lock_guard<std::mutex> lock(mu_);
            if (reg_ == reg) {
                reg_->register_fd = -1;
            }
            return ret;
        }
        out->alarm_id = msg.usAlarmId;
        out->payload = msg.pucParas;
        return 0;
    }

    void Unregister() override {
        std::lock_guard<std::mutex> lock(mu_);
        if (reg_ != nullptr) {
            xalarm_unregister_event(&reg_);
        }
    }

    void Wake() override {
        std::lock_guard<std::mutex> lock(mu_);
        if (reg_ != nullptr && reg_->register_fd >= 0) {
            // shutdown(2) wakes the blocked recv (EOF -> -ENOTCONN) WITHOUT
            // releasing the fd number, so no close/recv race with the receive
            // thread. The receive thread still owns Unregister().
            ::shutdown(reg_->register_fd, SHUT_RDWR);
        }
    }

   private:
    std::mutex mu_;
    struct alarm_register* reg_ = nullptr;
};

}  // namespace

std::unique_ptr<XalarmClient> CreateRealXalarmClient() {
    return std::make_unique<RealXalarmClient>();
}

#else  // !MC_STORE_HAVE_XALARM

std::unique_ptr<XalarmClient> CreateRealXalarmClient() { return nullptr; }

#endif  // MC_STORE_HAVE_XALARM

}  // namespace mooncake