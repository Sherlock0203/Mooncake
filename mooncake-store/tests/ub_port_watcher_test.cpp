// Copyright (c) 2026 Mooncake Authors.
//
// Unit tests for UbPortWatcher (design S1+S2,
// docs/analyze/store-ub-link-watch-design.md §11.1).
//
// No hardware / sysSentry needed: a fake sysfs tree drives G1/G3 and a
// FakeXalarmClient drives G2. The tick interval is stretched to 60s in most
// tests so TickOnce() can be invoked deterministically by the test itself.

#include "ub/ub_port_watcher.h"

#include <unistd.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <deque>
#include <filesystem>
#include <fstream>
#include <functional>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include <gtest/gtest.h>
#include <glog/logging.h>

namespace mooncake {
namespace {

namespace fs = std::filesystem;

// ---------------------------------------------------------------------------
// FakeXalarmClient: scripted events/errors, blocking GetEvent, Wake support.
// ---------------------------------------------------------------------------
class FakeXalarmClient final : public XalarmClient {
   public:
    int Register(const std::vector<uint16_t>& alarm_ids) override {
        std::lock_guard<std::mutex> lock(mu_);
        last_ids_ = alarm_ids;
        ++register_calls_;
        return register_ret_;
    }

    int GetEvent(XalarmEvent* out) override {
        std::unique_lock<std::mutex> lock(mu_);
        cv_.wait(lock, [this] { return woken_ || !queue_.empty(); });
        if (woken_) {
            woken_ = false;
            return -EBADF;
        }
        auto item = queue_.front();
        queue_.pop_front();
        if (item.first < 0) {
            return item.first;
        }
        *out = item.second;
        return 0;
    }

    void Unregister() override {
        std::lock_guard<std::mutex> lock(mu_);
        ++unregister_calls_;
    }

    void Wake() override {
        std::lock_guard<std::mutex> lock(mu_);
        woken_ = true;
        cv_.notify_all();
    }

    void PushEvent(const std::string& payload, uint16_t id = kUbLinkAlarmId) {
        std::lock_guard<std::mutex> lock(mu_);
        queue_.push_back({0, XalarmEvent{id, payload}});
        cv_.notify_all();
    }

    void PushError(int ret) {
        std::lock_guard<std::mutex> lock(mu_);
        queue_.push_back({ret, XalarmEvent{}});
        cv_.notify_all();
    }

    void SetRegisterResult(int ret) {
        std::lock_guard<std::mutex> lock(mu_);
        register_ret_ = ret;
    }

    int register_calls() const { return register_calls_.load(); }
    int unregister_calls() const { return unregister_calls_.load(); }
    std::vector<uint16_t> last_ids() const {
        std::lock_guard<std::mutex> lock(mu_);
        return last_ids_;
    }

   private:
    mutable std::mutex mu_;
    std::condition_variable cv_;
    std::deque<std::pair<int, XalarmEvent>> queue_;
    bool woken_ = false;
    int register_ret_ = 0;
    std::atomic<int> register_calls_{0};
    std::atomic<int> unregister_calls_{0};
    std::vector<uint16_t> last_ids_;
};

// ---------------------------------------------------------------------------
// Fixture: fake sysfs tree helpers.
// ---------------------------------------------------------------------------
class UbPortWatcherTest : public ::testing::Test {
   protected:
    void SetUp() override {
        static std::atomic<int> counter{0};
        root_ = fs::temp_directory_path() /
                ("ubpw_test_" + std::to_string(::getpid()) + "_" +
                 std::to_string(counter++));
        fs::create_directories(root_ / "bus" / "ub" / "devices");
    }

    void TearDown() override {
        watcher_.reset();  // Stop() joins threads before the tree disappears
        std::error_code ec;
        fs::remove_all(root_, ec);
        ::unsetenv("MC_UB_PORT_WATCH");
        ::unsetenv("MC_UB_PORT_WATCH_INTERVAL_SEC");
        ::unsetenv("MC_UB_PORT_WATCH_XALARM");
        ::unsetenv("MC_UB_PORT_WATCH_SYSFS_ROOT");
    }

    fs::path MakeEntity(const std::string& name, int entity_idx,
                        const std::string& cna_hex) {
        const fs::path entity = root_ / "bus" / "ub" / "devices" / name;
        fs::create_directories(entity);
        WriteFile(entity / "entity_idx", std::to_string(entity_idx) + "\n");
        WriteFile(entity / "primary_cna", cna_hex + "\n");
        return entity;
    }

    void MakePort(const fs::path& entity, int n, const std::string& linkup) {
        const fs::path port = entity / ("port" + std::to_string(n));
        fs::create_directories(port);
        WriteFile(port / "linkup", linkup);
    }

    void SetLinkup(const fs::path& entity, int n, const std::string& linkup) {
        WriteFile(entity / ("port" + std::to_string(n)) / "linkup", linkup);
    }

    static void WriteFile(const fs::path& path, const std::string& content) {
        std::ofstream file(path);
        file << content;
    }

    UbPortWatcherConfig BaseConfig() {
        UbPortWatcherConfig cfg;
        cfg.sysfs_root = root_.string();
        // Stretch the tick so manual TickOnce() is deterministic; tests that
        // exercise the real tick thread override this.
        cfg.tick_interval_ms = 60000;
        cfg.backoff_initial_ms = 10;
        cfg.backoff_max_ms = 50;
        return cfg;
    }

    void StartWithFake(UbPortWatcherConfig cfg) {
        auto fake = std::make_unique<FakeXalarmClient>();
        fake_ = fake.get();
        watcher_ =
            std::make_unique<UbPortWatcher>(std::move(cfg), std::move(fake));
        watcher_->Start();
    }

    static bool WaitFor(
        const std::function<bool()>& pred,
        std::chrono::milliseconds timeout = std::chrono::milliseconds(3000)) {
        const auto deadline = std::chrono::steady_clock::now() + timeout;
        while (std::chrono::steady_clock::now() < deadline) {
            if (pred()) {
                return true;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
        return pred();
    }

    UbPortRecord FindPort(uint32_t scna, uint16_t port_id) const {
        for (const auto& rec : watcher_->SnapshotRecords()) {
            if (rec.scna == scna && rec.port_id == port_id) {
                return rec;
            }
        }
        return UbPortRecord{};
    }

    fs::path root_;
    FakeXalarmClient* fake_ = nullptr;
    std::unique_ptr<UbPortWatcher> watcher_;
};

constexpr const char* kLinkUp = "Phy State: 1, DL State: 1\n";
constexpr const char* kLinkDown = "Phy State: 0, DL State: 0\n";
constexpr const char* kLinkDegraded = "Phy State: 1, DL State: 0\n";
constexpr const char* kVirtual =
    "Virtual port does not have real link status\n";

// ---------------------------------------------------------------------------
// G1: startup snapshot
// ---------------------------------------------------------------------------
TEST_F(UbPortWatcherTest, SnapshotParsesAllPortKinds) {
    const auto e1 = MakeEntity("00001", 0, "0x000101");  // scna = 257
    MakePort(e1, 0, kLinkUp);
    MakePort(e1, 1, kLinkDown);
    MakePort(e1, 2, kLinkDegraded);
    MakePort(e1, 3, kVirtual);             // skipped
    MakePort(e1, 4, "bogus text\n");       // parse error -> unknown
    fs::create_directories(e1 / "port5");  // missing linkup -> unknown
    // Non-primary entity must be ignored even if it has port dirs.
    const auto e2 = MakeEntity("00002", 1, "0x000102");
    MakePort(e2, 0, kLinkUp);

    auto cfg = BaseConfig();
    cfg.xalarm_enabled = false;
    watcher_ = std::make_unique<UbPortWatcher>(cfg);
    watcher_->Start();
    ASSERT_TRUE(watcher_->IsRunning());

    const auto records = watcher_->SnapshotRecords();
    ASSERT_EQ(records.size(), 5u);
    EXPECT_EQ(FindPort(257, 0).state, UbPortState::kUp);
    EXPECT_EQ(FindPort(257, 1).state, UbPortState::kDown);
    EXPECT_EQ(FindPort(257, 2).state, UbPortState::kDegraded);
    EXPECT_EQ(FindPort(257, 4).state, UbPortState::kUnknown);
    EXPECT_TRUE(FindPort(257, 4).read_error);
    EXPECT_EQ(FindPort(257, 5).state, UbPortState::kUnknown);
    EXPECT_TRUE(FindPort(257, 5).read_error);
    EXPECT_EQ(FindPort(257, 0).last_source, "startup");
    EXPECT_EQ(FindPort(257, 0).entity, "00001");
    EXPECT_EQ(FindPort(257, 0).state_seq, 1u);
    EXPECT_EQ(FindPort(258, 0).state, UbPortState::kUnknown);  // not present
    watcher_->Stop();
    EXPECT_FALSE(watcher_->IsRunning());
}

// ---------------------------------------------------------------------------
// G2: events
// ---------------------------------------------------------------------------
TEST_F(UbPortWatcherTest, EventDownAppliesImmediately) {
    const auto e1 = MakeEntity("00001", 0, "0x000101");
    MakePort(e1, 0, kLinkUp);
    StartWithFake(BaseConfig());
    ASSERT_TRUE(WaitFor([&] { return fake_->register_calls() >= 1; }));
    EXPECT_EQ(fake_->last_ids(), std::vector<uint16_t>{kUbLinkAlarmId});
    ASSERT_TRUE(WaitFor([&] { return watcher_->XalarmConnected(); }));

    fake_->PushEvent("1_{port_id:0,scna:257,event:down}");
    ASSERT_TRUE(WaitFor([&] {
        const auto rec = FindPort(257, 0);
        return rec.state == UbPortState::kDown && rec.last_source == "event";
    }));
    const auto rec = FindPort(257, 0);
    EXPECT_GE(rec.state_seq, 2u);
    EXPECT_FALSE(rec.pending_up);
}

TEST_F(UbPortWatcherTest, EventUpRequiresSysfsConfirmation) {
    const auto e1 = MakeEntity("00001", 0, "0x000101");
    MakePort(e1, 0, kLinkDown);
    StartWithFake(BaseConfig());
    ASSERT_TRUE(WaitFor([&] { return watcher_->XalarmConnected(); }));

    fake_->PushEvent("2_{port_id:0,scna:257,event:up}");
    ASSERT_TRUE(WaitFor([&] { return FindPort(257, 0).pending_up; }));
    EXPECT_EQ(FindPort(257, 0).state, UbPortState::kDown);

    // sysfs still down: reconcile must NOT promote to up.
    watcher_->TickOnce();
    EXPECT_EQ(FindPort(257, 0).state, UbPortState::kDown);
    EXPECT_TRUE(FindPort(257, 0).pending_up);

    // Link physically recovers: next reconcile confirms.
    SetLinkup(e1, 0, kLinkUp);
    watcher_->TickOnce();
    const auto rec = FindPort(257, 0);
    EXPECT_EQ(rec.state, UbPortState::kUp);
    EXPECT_FALSE(rec.pending_up);
    EXPECT_EQ(rec.last_source, "reconcile");
}

TEST_F(UbPortWatcherTest, UnknownPortTriggersRescan) {
    const auto e1 = MakeEntity("00001", 0, "0x000101");
    MakePort(e1, 0, kLinkUp);
    StartWithFake(BaseConfig());
    ASSERT_TRUE(WaitFor([&] { return watcher_->XalarmConnected(); }));

    // Event for a port that does not exist yet (scna 999 = 0x3e7).
    fake_->PushEvent("3_{port_id:0,scna:999,event:down}");
    ASSERT_TRUE(WaitFor([&] { return fake_->register_calls() >= 1; }));
    // Give the receiver a moment to process the unknown-port event.
    std::this_thread::sleep_for(std::chrono::milliseconds(50));

    // Hotplug the entity; the requested rescan must pick it up on next tick
    // (periodic discovery is stretched to 60s, so only the rescan flag can
    // trigger this).
    const auto e3 = MakeEntity("00003", 0, "0x0003e7");
    MakePort(e3, 0, kLinkDown);
    watcher_->TickOnce();
    EXPECT_EQ(FindPort(999, 0).state, UbPortState::kDown);
}

TEST_F(UbPortWatcherTest, ReconnectsAfterDisconnect) {
    const auto e1 = MakeEntity("00001", 0, "0x000101");
    MakePort(e1, 0, kLinkUp);
    StartWithFake(BaseConfig());
    ASSERT_TRUE(WaitFor([&] { return watcher_->XalarmConnected(); }));

    fake_->PushError(-ENOTCONN);
    ASSERT_TRUE(WaitFor([&] {
        return fake_->register_calls() >= 2 && watcher_->XalarmConnected();
    }));
    EXPECT_GE(fake_->unregister_calls(), 1);
}

TEST_F(UbPortWatcherTest, RegisterFailureBackoffThenSuccess) {
    const auto e1 = MakeEntity("00001", 0, "0x000101");
    MakePort(e1, 0, kLinkUp);
    auto cfg = BaseConfig();
    auto fake = std::make_unique<FakeXalarmClient>();
    fake_ = fake.get();
    fake_->SetRegisterResult(-ENOTCONN);
    watcher_ = std::make_unique<UbPortWatcher>(std::move(cfg), std::move(fake));
    watcher_->Start();

    ASSERT_TRUE(WaitFor([&] { return fake_->register_calls() >= 2; }));
    EXPECT_FALSE(watcher_->XalarmConnected());
    fake_->SetRegisterResult(0);
    ASSERT_TRUE(WaitFor([&] { return watcher_->XalarmConnected(); }));
}

TEST_F(UbPortWatcherTest, PayloadParsing) {
    const auto e1 = MakeEntity("00001", 0, "0x000101");
    MakePort(e1, 0, kLinkUp);
    auto cfg = BaseConfig();
    cfg.xalarm_enabled = false;
    watcher_ = std::make_unique<UbPortWatcher>(cfg);
    watcher_->Start();

    EXPECT_TRUE(
        watcher_->ApplyEventPayload("1_{port_id:0,scna:257,event:down}"));
    EXPECT_EQ(FindPort(257, 0).state, UbPortState::kDown);
    EXPECT_TRUE(watcher_->ApplyEventPayload("2_{port_id:0,scna:257,event:up}"));
    EXPECT_TRUE(FindPort(257, 0).pending_up);

    EXPECT_FALSE(watcher_->ApplyEventPayload(""));
    EXPECT_FALSE(
        watcher_->ApplyEventPayload("1_{port_id:0,scna:257,event:bogus}"));
    EXPECT_FALSE(
        watcher_->ApplyEventPayload("1_{port_id:0,scna:257,event:down"));
    EXPECT_FALSE(
        watcher_->ApplyEventPayload("1_{port_id:0,scna:257,event:down}xyz"));
    EXPECT_FALSE(watcher_->ApplyEventPayload("not a payload"));
    // Unknown port: rejected, but must not crash or corrupt known records.
    EXPECT_FALSE(
        watcher_->ApplyEventPayload("9_{port_id:7,scna:4242,event:down}"));
    EXPECT_TRUE(FindPort(257, 0).pending_up);
}

// ---------------------------------------------------------------------------
// G3: reconcile + tick
// ---------------------------------------------------------------------------
TEST_F(UbPortWatcherTest, ReconcileRecoversMissedEvent) {
    const auto e1 = MakeEntity("00001", 0, "0x000101");
    MakePort(e1, 0, kLinkUp);
    auto cfg = BaseConfig();
    cfg.xalarm_enabled = false;
    watcher_ = std::make_unique<UbPortWatcher>(cfg);
    watcher_->Start();
    ASSERT_EQ(FindPort(257, 0).state, UbPortState::kUp);

    // Link goes down with NO event (lost / register-force injection).
    SetLinkup(e1, 0, kLinkDown);
    watcher_->TickOnce();
    const auto rec = FindPort(257, 0);
    EXPECT_EQ(rec.state, UbPortState::kDown);
    EXPECT_EQ(rec.last_source, "reconcile");
    EXPECT_GE(rec.state_seq, 2u);
}

TEST_F(UbPortWatcherTest, TickThreadReconcilesPeriodically) {
    const auto e1 = MakeEntity("00001", 0, "0x000101");
    MakePort(e1, 0, kLinkUp);
    auto cfg = BaseConfig();
    cfg.xalarm_enabled = false;
    cfg.tick_interval_ms = 20;  // real tick thread, fast period
    watcher_ = std::make_unique<UbPortWatcher>(cfg);
    watcher_->Start();

    SetLinkup(e1, 0, kLinkDown);
    EXPECT_TRUE(
        WaitFor([&] { return FindPort(257, 0).state == UbPortState::kDown; }));
}

TEST_F(UbPortWatcherTest, ReadErrorBecomesUnknownAndRecovers) {
    const auto e1 = MakeEntity("00001", 0, "0x000101");
    MakePort(e1, 0, kLinkUp);
    auto cfg = BaseConfig();
    cfg.xalarm_enabled = false;
    watcher_ = std::make_unique<UbPortWatcher>(cfg);
    watcher_->Start();

    fs::remove(e1 / "port0" / "linkup");
    watcher_->TickOnce();
    EXPECT_EQ(FindPort(257, 0).state, UbPortState::kUnknown);
    EXPECT_TRUE(FindPort(257, 0).read_error);

    SetLinkup(e1, 0, kLinkUp);
    watcher_->TickOnce();
    EXPECT_EQ(FindPort(257, 0).state, UbPortState::kUp);
    EXPECT_FALSE(FindPort(257, 0).read_error);
}

// ---------------------------------------------------------------------------
// Degradation & lifecycle
// ---------------------------------------------------------------------------
TEST_F(UbPortWatcherTest, NoUbBusIsNoOp) {
    auto cfg = BaseConfig();
    cfg.sysfs_root = (root_ / "absent").string();
    watcher_ = std::make_unique<UbPortWatcher>(cfg);
    watcher_->Start();
    EXPECT_FALSE(watcher_->IsRunning());
    watcher_->Stop();  // idempotent, must not hang
}

TEST_F(UbPortWatcherTest, DisabledByConfigIsNoOp) {
    auto cfg = BaseConfig();
    cfg.enabled = false;
    watcher_ = std::make_unique<UbPortWatcher>(cfg);
    watcher_->Start();
    EXPECT_FALSE(watcher_->IsRunning());
}

TEST_F(UbPortWatcherTest, StopWakesBlockedReceiver) {
    const auto e1 = MakeEntity("00001", 0, "0x000101");
    MakePort(e1, 0, kLinkUp);
    StartWithFake(BaseConfig());
    ASSERT_TRUE(WaitFor([&] { return watcher_->XalarmConnected(); }));

    // GetEvent is blocked on an empty queue; Stop must wake and join it.
    const auto begin = std::chrono::steady_clock::now();
    watcher_->Stop();
    const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - begin);
    EXPECT_LT(elapsed.count(), 2000);
    EXPECT_FALSE(watcher_->IsRunning());
    EXPECT_GE(fake_->unregister_calls(), 1);
}

TEST_F(UbPortWatcherTest, DoubleStartAndDoubleStopAreSafe) {
    const auto e1 = MakeEntity("00001", 0, "0x000101");
    MakePort(e1, 0, kLinkUp);
    auto cfg = BaseConfig();
    cfg.xalarm_enabled = false;
    watcher_ = std::make_unique<UbPortWatcher>(cfg);
    watcher_->Start();
    watcher_->Start();  // no-op
    EXPECT_TRUE(watcher_->IsRunning());
    watcher_->Stop();
    watcher_->Stop();  // no-op
    EXPECT_FALSE(watcher_->IsRunning());
}

// ---------------------------------------------------------------------------
// Config from environment
// ---------------------------------------------------------------------------
TEST(UbPortWatcherConfigTest, FromEnvironmentDefaultsAndClamps) {
    ::unsetenv("MC_UB_PORT_WATCH");
    ::unsetenv("MC_UB_PORT_WATCH_INTERVAL_SEC");
    ::unsetenv("MC_UB_PORT_WATCH_XALARM");
    ::unsetenv("MC_UB_PORT_WATCH_SYSFS_ROOT");
    const auto defaults = UbPortWatcherConfig::FromEnvironment();
    EXPECT_TRUE(defaults.enabled);
    EXPECT_EQ(defaults.interval_sec, 3);
    EXPECT_TRUE(defaults.xalarm_enabled);
    EXPECT_EQ(defaults.sysfs_root, "/sys");

    ::setenv("MC_UB_PORT_WATCH", "false", 1);
    ::setenv("MC_UB_PORT_WATCH_INTERVAL_SEC", "0", 1);
    ::setenv("MC_UB_PORT_WATCH_XALARM", "off", 1);
    ::setenv("MC_UB_PORT_WATCH_SYSFS_ROOT", "/tmp/fake_sysfs", 1);
    const auto parsed = UbPortWatcherConfig::FromEnvironment();
    EXPECT_FALSE(parsed.enabled);
    EXPECT_EQ(parsed.interval_sec, 1);  // clamped
    EXPECT_FALSE(parsed.xalarm_enabled);
    EXPECT_EQ(parsed.sysfs_root, "/tmp/fake_sysfs");

    ::setenv("MC_UB_PORT_WATCH", "garbage", 1);
    ::setenv("MC_UB_PORT_WATCH_INTERVAL_SEC", "abc", 1);
    const auto fallback = UbPortWatcherConfig::FromEnvironment();
    EXPECT_TRUE(fallback.enabled);  // invalid -> default
    EXPECT_EQ(fallback.interval_sec, 3);

    ::unsetenv("MC_UB_PORT_WATCH");
    ::unsetenv("MC_UB_PORT_WATCH_INTERVAL_SEC");
    ::unsetenv("MC_UB_PORT_WATCH_XALARM");
    ::unsetenv("MC_UB_PORT_WATCH_SYSFS_ROOT");
}

}  // namespace
}  // namespace mooncake

int main(int argc, char** argv) {
    ::testing::InitGoogleTest(&argc, argv);
    google::InitGoogleLogging(argv[0]);
    FLAGS_logtostderr = true;
    FLAGS_minloglevel = google::WARNING;  // keep test output readable
    return RUN_ALL_TESTS();
}