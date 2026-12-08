// Copyright (c) 2026 Mooncake Authors.
//
// UbPortWatcher implementation. See ub_port_watcher.h and
// docs/analyze/store-ub-link-watch-design.md (S1 + S2).
//
// Threading:
//   - Start() runs the startup snapshot on the caller thread.
//   - tick thread: periodic sysfs reconcile + discovery + state logs (G3).
//   - xalarm receive thread: blocking GetEvent loop; ONLY parses and applies
//     events (no sysfs reads, no heavy work: xalarmd drops subscribers that
//     stall a single 8216-byte frame for >0.1s).
//   - mu_ protects ports_/index_; sysfs reads and log emission happen outside
//     the lock. sleep_mu_/sleep_cv_ make backoff sleeps interruptible.

#include "ub/ub_port_watcher.h"

#include <sys/stat.h>

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <set>

#include <glog/logging.h>

namespace mooncake {

namespace fs = std::filesystem;

namespace {

constexpr int kMinIntervalSec = 1;

bool ParseBoolEnv(const char* name, bool fallback) {
    const char* raw = std::getenv(name);
    if (raw == nullptr || raw[0] == '\0') {
        return fallback;
    }
    std::string value(raw);
    std::transform(value.begin(), value.end(), value.begin(),
                   [](unsigned char c) { return std::tolower(c); });
    if (value == "true" || value == "1" || value == "on" || value == "yes") {
        return true;
    }
    if (value == "false" || value == "0" || value == "off" || value == "no") {
        return false;
    }
    LOG(WARNING) << "event=ub_port_watch_config_invalid env=" << name
                 << " value=" << raw << " fallback=" << fallback;
    return fallback;
}

int ParseIntEnv(const char* name, int fallback) {
    const char* raw = std::getenv(name);
    if (raw == nullptr || raw[0] == '\0') {
        return fallback;
    }
    char* end = nullptr;
    long parsed = std::strtol(raw, &end, 10);
    if (end == raw || *end != '\0') {
        LOG(WARNING) << "event=ub_port_watch_config_invalid env=" << name
                     << " value=" << raw << " fallback=" << fallback;
        return fallback;
    }
    return static_cast<int>(parsed);
}

std::string Trim(const std::string& s) {
    const auto begin = s.find_first_not_of(" \t\r\n");
    if (begin == std::string::npos) {
        return "";
    }
    const auto end = s.find_last_not_of(" \t\r\n");
    return s.substr(begin, end - begin + 1);
}

}  // namespace

const char* UbPortStateName(UbPortState state) {
    switch (state) {
        case UbPortState::kUp:
            return "up";
        case UbPortState::kDown:
            return "down";
        case UbPortState::kDegraded:
            return "degraded";
        case UbPortState::kUnknown:
            return "unknown";
    }
    return "unknown";
}

UbPortWatcherConfig UbPortWatcherConfig::FromEnvironment() {
    UbPortWatcherConfig cfg;
    cfg.enabled = ParseBoolEnv("MC_UB_PORT_WATCH", true);
    cfg.interval_sec = ParseIntEnv("MC_UB_PORT_WATCH_INTERVAL_SEC", 3);
    if (cfg.interval_sec < kMinIntervalSec) {
        LOG(WARNING) << "event=ub_port_watch_config_invalid"
                     << " env=MC_UB_PORT_WATCH_INTERVAL_SEC"
                     << " value=" << cfg.interval_sec
                     << " clamped_to=" << kMinIntervalSec;
        cfg.interval_sec = kMinIntervalSec;
    }
    cfg.xalarm_enabled = ParseBoolEnv("MC_UB_PORT_WATCH_XALARM", true);
    const char* root = std::getenv("MC_UB_PORT_WATCH_SYSFS_ROOT");
    if (root != nullptr && root[0] != '\0') {
        cfg.sysfs_root = root;
    }
    return cfg;
}

int64_t UbPortWatcher::NowMs() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::steady_clock::now().time_since_epoch())
        .count();
}

bool UbPortWatcher::ReadSmallFile(const std::string& path, std::string* out) {
    std::ifstream file(path);
    if (!file.is_open()) {
        return false;
    }
    std::string content((std::istreambuf_iterator<char>(file)),
                        std::istreambuf_iterator<char>());
    if (file.bad()) {
        return false;
    }
    *out = Trim(content);
    return true;
}

UbPortWatcher::LinkupReading UbPortWatcher::ReadLinkup(
    const std::string& path) {
    LinkupReading reading;
    std::string content;
    if (!ReadSmallFile(path, &content)) {
        reading.kind = LinkupReading::Kind::kError;
        reading.err = errno;
        return reading;
    }
    // Virtual ports have no real link status (fixed kernel string).
    if (content.rfind("Virtual port", 0) == 0) {
        reading.kind = LinkupReading::Kind::kVirtual;
        return reading;
    }
    unsigned int phy = 0;
    unsigned int dl = 0;
    if (std::sscanf(content.c_str(), "Phy State: %u, DL State: %u", &phy,
                    &dl) == 2) {
        reading.kind = LinkupReading::Kind::kOk;
        reading.phy = phy != 0;
        reading.dl = dl != 0;
        return reading;
    }
    reading.kind = LinkupReading::Kind::kError;
    reading.err = EINVAL;
    return reading;
}

UbPortWatcher::UbPortWatcher(UbPortWatcherConfig config,
                             std::unique_ptr<XalarmClient> xalarm_client)
    : cfg_(std::move(config)), xalarm_(std::move(xalarm_client)) {}

UbPortWatcher::~UbPortWatcher() { Stop(); }

std::string UbPortWatcher::Tagged(const std::string& line) const {
    if (cfg_.instance_tag.empty()) {
        return line;
    }
    return line + " client=" + cfg_.instance_tag;
}

void UbPortWatcher::FlushLogs(std::vector<PendingLog>& logs) {
    for (const auto& entry : logs) {
        switch (entry.severity) {
            case google::WARNING:
                LOG(WARNING) << entry.line;
                break;
            case google::ERROR:
                LOG(ERROR) << entry.line;
                break;
            default:
                LOG(INFO) << entry.line;
                break;
        }
    }
    logs.clear();
}

void UbPortWatcher::Start() {
    if (running_.load(std::memory_order_acquire)) {
        return;
    }
    if (!cfg_.enabled) {
        LOG(INFO) << Tagged("event=ub_port_watch_disabled reason=env_off");
        return;
    }
    const fs::path bus = fs::path(cfg_.sysfs_root) / "bus" / "ub" / "devices";
    std::error_code ec;
    if (!fs::is_directory(bus, ec)) {
        LOG(INFO) << Tagged("event=ub_port_watch_disabled reason=no_ub_bus");
        return;
    }

    stop_.store(false, std::memory_order_release);
    DiscoverPorts(/*initial=*/true);

    size_t port_count = 0;
    {
        std::lock_guard<std::mutex> lock(mu_);
        port_count = ports_.size();
    }

    if (cfg_.xalarm_enabled) {
        if (!xalarm_) {
            xalarm_ = CreateRealXalarmClient();
        }
        if (!xalarm_) {
            LOG(INFO) << Tagged(
                "event=ub_xalarm_unavailable reason=compiled_out");
        }
    } else {
        LOG(INFO) << Tagged("event=ub_xalarm_unavailable reason=env_off");
    }

    // Thread creation may throw std::system_error under resource pressure;
    // degrade instead of propagating (observation must never fail setup).
    try {
        tick_thread_ = std::thread(&UbPortWatcher::TickLoop, this);
    } catch (const std::system_error& e) {
        LOG(ERROR) << Tagged(
            std::string("event=ub_port_watch_tick_thread_failed error=") +
            e.what());
        return;
    }
    if (cfg_.xalarm_enabled && xalarm_) {
        try {
            recv_thread_ = std::thread(&UbPortWatcher::XalarmLoop, this);
        } catch (const std::system_error& e) {
            LOG(ERROR) << Tagged(
                std::string("event=ub_port_watch_recv_thread_failed error=") +
                e.what());
        }
    }
    running_.store(true, std::memory_order_release);
    LOG(INFO) << Tagged(
        "event=ub_port_watch_started ports=" + std::to_string(port_count) +
        " xalarm=" + (recv_thread_.joinable() ? "on" : "off") +
        " interval_sec=" + std::to_string(cfg_.interval_sec));
}

void UbPortWatcher::Stop() {
    if (!running_.exchange(false, std::memory_order_acq_rel)) {
        return;
    }
    stop_.store(true, std::memory_order_release);
    sleep_cv_.notify_all();
    if (xalarm_) {
        // Interrupt a blocked GetEvent; the receive thread owns Unregister().
        xalarm_->Wake();
    }
    if (recv_thread_.joinable()) {
        recv_thread_.join();
    }
    if (tick_thread_.joinable()) {
        tick_thread_.join();
    }
    LOG(INFO) << Tagged("event=ub_port_watch_stopped");
}

void UbPortWatcher::DiscoverPorts(bool initial) {
    const fs::path bus = fs::path(cfg_.sysfs_root) / "bus" / "ub" / "devices";
    std::error_code ec;

    struct Candidate {
        std::pair<uint32_t, uint16_t> key;
        UbPortRecord record;
        LinkupReading reading;
    };
    std::vector<Candidate> candidates;
    std::vector<PendingLog> logs;

    for (const auto& entity_entry : fs::directory_iterator(bus, ec)) {
        if (ec) {
            break;
        }
        if (!entity_entry.is_directory(ec)) {
            continue;
        }
        const fs::path entity_path = entity_entry.path();
        const std::string entity_name = entity_path.filename().string();

        std::string idx_text;
        if (!ReadSmallFile((entity_path / "entity_idx").string(), &idx_text)) {
            continue;
        }
        if (std::strtol(idx_text.c_str(), nullptr, 10) != 0) {
            continue;  // port dirs exist only on primary entities anyway
        }
        std::string cna_text;
        if (!ReadSmallFile((entity_path / "primary_cna").string(), &cna_text)) {
            LOG(WARNING) << Tagged("event=ub_port_discovery_skip entity=" +
                                   entity_name + " reason=cna_read_failed");
            continue;
        }
        const uint32_t scna =
            static_cast<uint32_t>(std::strtoul(cna_text.c_str(), nullptr, 16));

        std::error_code port_ec;
        for (const auto& port_entry :
             fs::directory_iterator(entity_path, port_ec)) {
            if (port_ec) {
                break;
            }
            const std::string port_name = port_entry.path().filename().string();
            if (port_name.rfind("port", 0) != 0 || port_name.size() <= 4) {
                continue;
            }
            const std::string digits = port_name.substr(4);
            if (!std::all_of(digits.begin(), digits.end(),
                             [](unsigned char c) { return std::isdigit(c); })) {
                continue;
            }
            const uint16_t port_id = static_cast<uint16_t>(
                std::strtoul(digits.c_str(), nullptr, 10));
            const std::string linkup_path =
                (port_entry.path() / "linkup").string();
            LinkupReading reading = ReadLinkup(linkup_path);
            if (reading.kind == LinkupReading::Kind::kVirtual) {
                if (initial) {
                    LOG(INFO) << Tagged(
                        "event=ub_port_virtual_skip entity=" + entity_name +
                        " port=" + std::to_string(port_id));
                }
                continue;
            }
            Candidate candidate;
            candidate.key = {scna, port_id};
            candidate.record.entity = entity_name;
            candidate.record.scna = scna;
            candidate.record.port_id = port_id;
            candidate.record.sysfs_linkup = linkup_path;
            candidate.reading = reading;
            candidates.push_back(std::move(candidate));
        }
    }
    if (ec) {
        LOG(WARNING) << Tagged("event=ub_port_discovery_failed path=" +
                               bus.string() + " error=" + ec.message());
    }

    const int64_t now = NowMs();
    std::set<std::pair<uint32_t, uint16_t>> seen;
    {
        std::lock_guard<std::mutex> lock(mu_);
        for (auto& candidate : candidates) {
            seen.insert(candidate.key);
            auto it = index_.find(candidate.key);
            if (it != index_.end()) {
                // Keep existing state; refresh identity/path fields only.
                UbPortRecord& rec = ports_[it->second];
                rec.entity = candidate.record.entity;
                rec.sysfs_linkup = candidate.record.sysfs_linkup;
                continue;
            }
            UbPortRecord rec = std::move(candidate.record);
            rec.changed_at_ms = now;
            if (initial) {
                rec.last_source = "startup";
                rec.state_seq = 1;
                if (candidate.reading.kind == LinkupReading::Kind::kOk) {
                    rec.phy_up = candidate.reading.phy;
                    rec.dl_up = candidate.reading.dl;
                    rec.state = (rec.phy_up && rec.dl_up)
                                    ? UbPortState::kUp
                                    : (!rec.phy_up ? UbPortState::kDown
                                                   : UbPortState::kDegraded);
                } else {
                    rec.read_error = true;
                    rec.state = UbPortState::kUnknown;
                    logs.push_back(
                        {google::WARNING,
                         Tagged(
                             "event=ub_port_read_error entity=" + rec.entity +
                             " port=" + std::to_string(rec.port_id) +
                             " errno=" + std::to_string(candidate.reading.err) +
                             " state=unknown source=startup")});
                }
            } else {
                rec.last_source = "discovery";
                ApplySysfsReading(rec, candidate.reading, "discovery", now,
                                  logs);
                logs.push_back(
                    {google::INFO,
                     Tagged("event=ub_port_discovered entity=" + rec.entity +
                            " port=" + std::to_string(rec.port_id) +
                            " state=" + UbPortStateName(rec.state))});
            }
            index_[candidate.key] = ports_.size();
            ports_.push_back(std::move(rec));
        }
        // Drop records whose port dir vanished (hot-unplug).
        for (size_t i = 0; i < ports_.size();) {
            const auto key = std::make_pair(ports_[i].scna, ports_[i].port_id);
            if (seen.count(key) == 0) {
                logs.push_back(
                    {google::INFO,
                     Tagged("event=ub_port_removed entity=" + ports_[i].entity +
                            " port=" + std::to_string(ports_[i].port_id))});
                ports_.erase(ports_.begin() + static_cast<long>(i));
            } else {
                ++i;
            }
        }
        index_.clear();
        for (size_t i = 0; i < ports_.size(); ++i) {
            index_[{ports_[i].scna, ports_[i].port_id}] = i;
        }
        last_discovery_ms_ = now;
        rescan_requested_ = false;
    }
    FlushLogs(logs);
}

void UbPortWatcher::ApplySysfsReading(UbPortRecord& rec,
                                      const LinkupReading& reading,
                                      const char* source, int64_t now,
                                      std::vector<PendingLog>& logs) {
    if (reading.kind != LinkupReading::Kind::kOk) {
        if (!rec.read_error) {
            rec.read_error = true;
            logs.push_back(
                {google::WARNING,
                 Tagged("event=ub_port_read_error entity=" + rec.entity +
                        " port=" + std::to_string(rec.port_id) +
                        " errno=" + std::to_string(reading.err) +
                        " state=unknown source=" + source)});
        }
        if (rec.state != UbPortState::kUnknown) {
            rec.state = UbPortState::kUnknown;
            rec.state_seq++;
            rec.changed_at_ms = now;
            rec.last_source = source;
        }
        return;
    }
    rec.read_error = false;
    rec.phy_up = reading.phy;
    rec.dl_up = reading.dl;
    const UbPortState next =
        (reading.phy && reading.dl)
            ? UbPortState::kUp
            : (!reading.phy ? UbPortState::kDown : UbPortState::kDegraded);
    if (next == UbPortState::kUp) {
        rec.pending_up = false;
    }
    if (next != rec.state) {
        rec.state = next;
        rec.state_seq++;
        rec.changed_at_ms = now;
        rec.last_source = source;
        const std::string base = Tagged(
            "entity=" + rec.entity + " port=" + std::to_string(rec.port_id) +
            " phy=" + (rec.phy_up ? "1" : "0") +
            " dl=" + (rec.dl_up ? "1" : "0") + " source=" + source +
            " seq=" + std::to_string(rec.state_seq));
        if (next == UbPortState::kUp) {
            logs.push_back(
                {google::INFO, "event=ub_port_up_confirmed " + base});
        } else if (next == UbPortState::kDegraded) {
            logs.push_back({google::WARNING, "event=ub_port_degraded " + base});
        } else {
            logs.push_back({google::WARNING, "event=ub_port_down " + base});
        }
    } else {
        rec.last_source = source;
    }
}

void UbPortWatcher::ReconcileAndLog() {
    // Snapshot (key, path) jobs under the lock; read sysfs outside the lock
    // (each read is a config-space round-trip and must not block the receiver).
    std::vector<std::pair<std::pair<uint32_t, uint16_t>, std::string>> jobs;
    {
        std::lock_guard<std::mutex> lock(mu_);
        jobs.reserve(ports_.size());
        for (const auto& rec : ports_) {
            jobs.push_back({{rec.scna, rec.port_id}, rec.sysfs_linkup});
        }
    }
    std::vector<LinkupReading> readings;
    readings.reserve(jobs.size());
    for (const auto& job : jobs) {
        readings.push_back(ReadLinkup(job.second));
    }

    const int64_t now = NowMs();
    std::vector<PendingLog> logs;
    size_t up = 0;
    size_t down = 0;
    size_t degraded = 0;
    size_t unknown = 0;
    uint64_t seq_max = 0;
    std::vector<std::string> port_lines;
    {
        std::lock_guard<std::mutex> lock(mu_);
        for (size_t i = 0; i < jobs.size(); ++i) {
            auto it = index_.find(jobs[i].first);
            if (it == index_.end()) {
                continue;  // removed by a concurrent discovery
            }
            UbPortRecord& rec = ports_[it->second];
            ApplySysfsReading(rec, readings[i], "reconcile", now, logs);
            switch (rec.state) {
                case UbPortState::kUp:
                    ++up;
                    break;
                case UbPortState::kDown:
                    ++down;
                    break;
                case UbPortState::kDegraded:
                    ++degraded;
                    break;
                case UbPortState::kUnknown:
                    ++unknown;
                    break;
            }
            seq_max = std::max(seq_max, rec.state_seq);
            char scna_hex[16];
            std::snprintf(scna_hex, sizeof(scna_hex), "0x%06x", rec.scna);
            port_lines.push_back(Tagged(
                "event=ub_port_state entity=" + rec.entity +
                " scna=" + scna_hex + " port=" + std::to_string(rec.port_id) +
                " phy=" + (rec.phy_up ? "1" : "0") +
                " dl=" + (rec.dl_up ? "1" : "0") + " state=" +
                UbPortStateName(rec.state) + " source=" + rec.last_source +
                " pending_up=" + (rec.pending_up ? "1" : "0") + " read_error=" +
                (rec.read_error ? "1" : "0") + " changed_ms_ago=" +
                std::to_string(rec.changed_at_ms > 0 ? now - rec.changed_at_ms
                                                     : 0) +
                " seq=" + std::to_string(rec.state_seq)));
        }
        const char* xalarm_status =
            (!cfg_.xalarm_enabled || !xalarm_)
                ? "off"
                : (xalarm_connected_.load(std::memory_order_acquire)
                       ? "connected"
                       : "disconnected");
        logs.push_back(
            {google::INFO,
             Tagged("event=ub_port_state_summary ports=" +
                    std::to_string(ports_.size()) + " up=" +
                    std::to_string(up) + " down=" + std::to_string(down) +
                    " degraded=" + std::to_string(degraded) + " unknown=" +
                    std::to_string(unknown) + " xalarm=" + xalarm_status +
                    " seq_max=" + std::to_string(seq_max))});
        for (auto& line : port_lines) {
            logs.push_back({google::INFO, std::move(line)});
        }
    }
    FlushLogs(logs);
}

void UbPortWatcher::TickOnce() {
    const int64_t now = NowMs();
    bool need_discovery = false;
    {
        std::lock_guard<std::mutex> lock(mu_);
        need_discovery = rescan_requested_ ||
                         now - last_discovery_ms_ >= cfg_.discovery_interval_ms;
    }
    if (need_discovery) {
        DiscoverPorts(/*initial=*/false);
    }
    ReconcileAndLog();
}

void UbPortWatcher::TickLoop() {
    const auto interval = std::chrono::milliseconds(
        cfg_.tick_interval_ms > 0 ? cfg_.tick_interval_ms
                                  : cfg_.interval_sec * 1000);
    auto next = std::chrono::steady_clock::now() + interval;
    while (!stop_.load(std::memory_order_acquire)) {
        {
            std::unique_lock<std::mutex> lock(sleep_mu_);
            sleep_cv_.wait_until(lock, next, [this] {
                return stop_.load(std::memory_order_acquire);
            });
        }
        if (stop_.load(std::memory_order_acquire)) {
            break;
        }
        try {
            TickOnce();
        } catch (const std::exception& e) {
            LOG(ERROR) << Tagged(
                std::string("event=ub_port_tick_failed error=") + e.what());
        }
        // Reads count into the period; no drift compensation (design §6).
        next = std::chrono::steady_clock::now() + interval;
    }
}

bool UbPortWatcher::ApplyEventPayload(const std::string& payload) {
    unsigned long long msgid = 0;
    unsigned int port = 0;
    unsigned int scna = 0;
    char event[16] = {0};
    int consumed = 0;
    // Exact plugin format (sentry_msg_monitor.c): no spaces.
    const int matched = std::sscanf(payload.c_str(),
                                    "%llu_{port_id:%u,scna:%u,event:%15[^}]}%n",
                                    &msgid, &port, &scna, event, &consumed);
    if (matched != 4 || consumed != static_cast<int>(payload.size()) ||
        (std::strcmp(event, "up") != 0 && std::strcmp(event, "down") != 0)) {
        LOG(WARNING) << Tagged("event=ub_xalarm_payload_invalid payload=" +
                               payload);
        return false;
    }

    const int64_t now = NowMs();
    std::vector<PendingLog> logs;
    bool applied = false;
    {
        std::lock_guard<std::mutex> lock(mu_);
        const auto key = std::make_pair(static_cast<uint32_t>(scna),
                                        static_cast<uint16_t>(port));
        auto it = index_.find(key);
        if (it == index_.end()) {
            rescan_requested_ = true;
            logs.push_back(
                {google::WARNING,
                 Tagged("event=ub_xalarm_unknown_port scna=" +
                        std::to_string(scna) + " port=" + std::to_string(port) +
                        " msgid=" + std::to_string(msgid))});
        } else {
            UbPortRecord& rec = ports_[it->second];
            if (std::strcmp(event, "down") == 0) {
                // Event-inferred phy/dl; the next reconcile refines them.
                rec.phy_up = false;
                rec.dl_up = false;
                rec.pending_up = false;
                rec.last_source = "event";
                if (rec.state != UbPortState::kDown) {
                    rec.state = UbPortState::kDown;
                    rec.state_seq++;
                    rec.changed_at_ms = now;
                    logs.push_back(
                        {google::WARNING,
                         Tagged("event=ub_port_down entity=" + rec.entity +
                                " port=" + std::to_string(rec.port_id) +
                                " source=event seq=" +
                                std::to_string(rec.state_seq))});
                }
                applied = true;
            } else {
                // Up is only a hint: tick confirms via sysfs before kUp.
                if (!rec.pending_up) {
                    rec.pending_up = true;
                    logs.push_back({google::INFO,
                                    Tagged("event=ub_port_up_pending entity=" +
                                           rec.entity + " port=" +
                                           std::to_string(rec.port_id) +
                                           " source=event seq=" +
                                           std::to_string(rec.state_seq))});
                }
                applied = true;
            }
        }
    }
    FlushLogs(logs);
    return applied;
}

bool UbPortWatcher::InterruptibleSleep(int ms) {
    std::unique_lock<std::mutex> lock(sleep_mu_);
    return sleep_cv_.wait_for(lock, std::chrono::milliseconds(ms), [this] {
        return stop_.load(std::memory_order_acquire);
    });
}

void UbPortWatcher::XalarmLoop() {
    int backoff_ms = cfg_.backoff_initial_ms;
    int register_failures = 0;
    while (!stop_.load(std::memory_order_acquire)) {
        const int ret = xalarm_->Register({kUbLinkAlarmId});
        if (ret < 0) {
            ++register_failures;
            if (register_failures == 1 || register_failures % 10 == 0) {
                LOG(WARNING)
                    << Tagged("event=ub_xalarm_register_failed ret=" +
                              std::to_string(ret) +
                              " failures=" + std::to_string(register_failures));
            }
            if (InterruptibleSleep(backoff_ms)) {
                break;
            }
            backoff_ms = std::min(backoff_ms * 2, cfg_.backoff_max_ms);
            continue;
        }
        register_failures = 0;
        backoff_ms = cfg_.backoff_initial_ms;
        xalarm_connected_.store(true, std::memory_order_release);
        LOG(INFO) << Tagged("event=ub_xalarm_registered");
        while (!stop_.load(std::memory_order_acquire)) {
            XalarmEvent event;
            const int get_ret = xalarm_->GetEvent(&event);
            if (stop_.load(std::memory_order_acquire)) {
                break;
            }
            if (get_ret == 0) {
                if (event.alarm_id == kUbLinkAlarmId) {
                    ApplyEventPayload(event.payload);
                }
                continue;
            }
            if (get_ret == -ENOTCONN || get_ret == -EBADF ||
                get_ret == -ECONNRESET) {
                // Includes the 1128 sysSentry-down notification (-EBADF).
                LOG(WARNING) << Tagged("event=ub_xalarm_disconnected ret=" +
                                       std::to_string(get_ret));
            } else {
                LOG(ERROR) << Tagged("event=ub_xalarm_get_failed ret=" +
                                     std::to_string(get_ret));
            }
            break;
        }
        xalarm_connected_.store(false, std::memory_order_release);
        xalarm_->Unregister();
    }
}

std::vector<UbPortRecord> UbPortWatcher::SnapshotRecords() const {
    std::lock_guard<std::mutex> lock(mu_);
    return ports_;
}

}  // namespace mooncake