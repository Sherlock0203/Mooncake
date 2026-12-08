// Copyright (c) 2026 Mooncake Authors.
//
// Thin seam over libxalarm's blocking bidirectional alarm API
// (xalarm_register_event / xalarm_get_event / xalarm_unregister_event).
//
// Design: docs/analyze/store-ub-link-watch-design.md (S2).
//
// Why the bidirectional API only: the callback-style xalarm_Register does NOT
// send the "register_events" JSON, so xalarmd never enables the kernel
// /proc/sentry_reporter/link_event switch for us. Registering through
// xalarm_register_event makes xalarmd open the switch automatically (refcounted
// per subscriber) and close it when the last subscriber disconnects.
//
// Threading contract:
//   - Register / GetEvent / Unregister are called ONLY from the owning
//     receive thread (libxalarm's alarm_register is not thread-safe).
//   - Wake() may be called from ANY thread: it interrupts a blocked GetEvent
//     without freeing the registration (shutdown(2), not close(2), so the fd
//     number cannot be recycled under a concurrent recv). The receive thread
//     still owns the actual Unregister.
//
// Error codes mirror libxalarm: 0 on success, negative errno on failure
// (-ENOTCONN / -EBADF / -ECONNRESET mean "connection lost, re-register").

#pragma once

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

namespace mooncake {

// ALARM_LINK_EVENT from <xalarm/register_xalarm.h>; duplicated here so the
// watcher does not need the libxalarm header at compile time.
constexpr uint16_t kUbLinkAlarmId = 1016;

struct XalarmEvent {
    uint16_t alarm_id = 0;
    std::string payload;
};

class XalarmClient {
   public:
    virtual ~XalarmClient() = default;

    // Subscribe to the given alarm ids (1001..1128). Returns 0 on success,
    // negative errno on failure (-ENOTCONN: xalarmd not reachable).
    virtual int Register(const std::vector<uint16_t>& alarm_ids) = 0;

    // Block until one subscribed alarm arrives. Returns 0 and fills *out, or
    // a negative errno. There is NO timeout: interrupt with Wake().
    virtual int GetEvent(XalarmEvent* out) = 0;

    // Release the subscription (close fd + free). Receive thread only.
    virtual void Unregister() = 0;

    // Thread-safe interrupt of a blocked GetEvent (makes it return an error).
    virtual void Wake() = 0;
};

// Returns nullptr when built without MC_STORE_HAVE_XALARM (libxalarm not
// found / STORE_USE_XALARM=OFF); callers fall back to sysfs-only mode.
std::unique_ptr<XalarmClient> CreateRealXalarmClient();

}  // namespace mooncake