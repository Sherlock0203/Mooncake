#include "ha/leadership/master_service_supervisor.h"

#include "ha/submaster_watchdog.h"

#include <algorithm>
#include <atomic>
#include <charconv>
#include <chrono>
#include <cstdlib>
#include <condition_variable>
#include <csignal>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <utility>

#include <glog/logging.h>
#include <ylt/coro_rpc/coro_rpc_server.hpp>

#include "config/rpc_protocol_config.h"
#include "ha/leadership/leader_coordinator_factory.h"
#include "ha/leadership/leader_label_reconciler.h"
#include "ha/kv/ha_kv_backend_factory.h"
#include "ha/oplog/oplog_batch_codec.h"
#include "ha/oplog/oplog_batch_storage.h"
#include "ha/snapshot/batch_oplog/metadata.h"
#include "ha/oplog/partition_oplog_replica.h"
#include "ha/snapshot/object/backends/local/local_file_snapshot_object_store.h"
#include "ha/snapshot/object/snapshot_object_store.h"
#include "ha/oplog/oplog_test_failpoint.h"
#include "ha/standby_controller.h"
#include "k8s_lease_helper.h"
#include "ha/master_metrics_reporter.h"
#include "ha_metric_manager.h"
#include "master_admin_service.h"
#include "rpc_service.h"
#include "rpc_worker_pool.h"
#include "shutdown_request.h"

#include "types.h"
#include "cvm/cvm_controller.h"
#include "cvm/cvm_keys.h"
#include "cvm/cvm_service_delegate.h"
#include "cvm/etcd_view_store.h"
#include "cvm/ha_policy.h"
#include "etcd_helper.h"

namespace mooncake {
namespace ha {

namespace {

constexpr auto kLabelReconcileRetryInterval = std::chrono::seconds(1);
constexpr auto kShutdownPollInterval = std::chrono::milliseconds(100);
constexpr auto kWarmAdoptionRefreshInterval = std::chrono::milliseconds(50);
constexpr auto kSupervisorRetryInterval = std::chrono::seconds(1);
constexpr auto kRenewCheckInterval = std::chrono::seconds(1);
constexpr auto kAcquireRetryInterval = std::chrono::seconds(1);
constexpr char kLeaderLabelKey[] = "mooncake.io/store-role";
constexpr char kLeaderLabelValue[] = "leader";

class PartitionSnapshotRpcServer {
   public:
    PartitionSnapshotRpcServer(const MasterServiceSupervisorConfig& config,
                               uint16_t port)
        : service_(config.cluster_id, config.local_hostname, &store_),
          server_(1, port, config.rpc_address, config.rpc_conn_timeout,
                  config.rpc_enable_tcp_no_delay) {}

    uint16_t Start() {
#ifdef YLT_ENABLE_IBV
        if (RpcProtocolConfig::FromEnvironment().use_rdma) {
            server_.init_ibv();
        }
#endif
        // Retention pulls from a peer and must not block incoming reads, even
        // when both peers are retaining snapshots at the same time.
        server_.register_handler<&PartitionSnapshotRpcService::Read>(&service_);
        workers_.Register<&PartitionSnapshotRpcService::Retain>(server_, service_);
        workers_.Register<&PartitionSnapshotRpcService::Stage>(server_, service_);
        auto result = server_.async_start();
        if (result.hasResult()) {
            LOG(ERROR) << "Cannot start partition snapshot RPC: "
                       << result.result().value().message();
            return 0;
        }
        return server_.port();
    }

   private:
    LocalFileSnapshotObjectStore store_;
    PartitionSnapshotRpcService service_;
    RpcWorkerPool workers_{1};
    coro_rpc::coro_rpc_server server_;
};

std::unique_ptr<PartitionSnapshotRpcServer> StartPartitionSnapshotRpc(
    const MasterServiceSupervisorConfig& config, uint32_t& bound_port) {
    if (!config.enable_oplog_snapshot) return nullptr;
    try {
        if (ParseSnapshotObjectStoreType(config.snapshot_object_store_type) !=
            SnapshotObjectStoreType::LOCAL_FILE) {
            return nullptr;
        }
        uint16_t port = 0;
        if (const char* env = std::getenv("MOONCAKE_SUBMASTER_SNAPSHOT_RPC_PORT");
            env && *env) {
            const std::string_view text(env);
            const auto end = text.data() + text.size();
            const auto parsed = std::from_chars(text.data(), end, port);
            if (parsed.ec != std::errc{} || parsed.ptr != end ||
                (port != 0 && port == config.rpc_port)) {
                LOG(ERROR) << "Invalid MOONCAKE_SUBMASTER_SNAPSHOT_RPC_PORT: "
                           << text;
                return nullptr;
            }
        }
        // An automatically assigned port must not occupy the business
        // listener we will bind after recovering the local partitions.
        for (int attempt = 0; attempt < 3; ++attempt) {
            auto server = std::make_unique<PartitionSnapshotRpcServer>(config, port);
            const auto actual = server->Start();
            if (actual == 0) return nullptr;
            if (actual != config.rpc_port) {
                bound_port = actual;
                LOG(INFO) << "event=partition_snapshot_rpc_listening port="
                          << bound_port;
                return server;
            }
        }
        LOG(ERROR) << "Cannot allocate snapshot RPC separately from business RPC";
    } catch (const std::exception& e) {
        LOG(ERROR) << "Cannot open snapshot RPC store: " << e.what();
    }
    return nullptr;
}

std::chrono::seconds ReplayWorkerStallTimeout(
    std::chrono::seconds default_timeout) {
    const char* env = std::getenv("MOONCAKE_SUBMASTER_REPLAY_WORKER_STALL_SECONDS");
    if (!env || !*env) return default_timeout;
    const std::string_view text(env);
    int seconds = 0;
    const auto end = text.data() + text.size();
    const auto parsed = std::from_chars(text.data(), end, seconds);
    if (parsed.ec != std::errc{} || parsed.ptr != end ||
        seconds < 5 || seconds > 3600) {
        LOG(WARNING) << "Invalid MOONCAKE_SUBMASTER_REPLAY_WORKER_STALL_SECONDS: "
                     << text << ", using " << default_timeout.count();
        return default_timeout;
    }
    return std::chrono::seconds(seconds);
}

bool HasPodIdentity(const MasterServiceSupervisorConfig& config) {
    return !config.pod_name.empty() && !config.pod_namespace.empty() &&
           config.ha_backend_type == "k8s";
}

LeaderLabelReconciler MakeLeaderLabelReconciler(
    const MasterServiceSupervisorConfig& config) {
    return LeaderLabelReconciler(
        HasPodIdentity(config),
        [ns = config.pod_namespace, pod = config.pod_name](bool desired) {
            return desired ? K8sLeaseHelper::SetPodLabel(
                                 ns, pod, kLeaderLabelKey, kLeaderLabelValue)
                           : K8sLeaseHelper::ClearPodLabel(ns, pod,
                                                           kLeaderLabelKey);
        },
        kLabelReconcileRetryInterval);
}

std::string ResolveHABackendConnstring(
    const MasterServiceSupervisorConfig& config) {
    return ResolveConfiguredHABackendConnstring(config.ha_backend_type,
                                                config.ha_backend_connstring,
                                                config.etcd_endpoints);
}

tl::expected<HABackendSpec, ErrorCode> BuildHABackendSpec(
    const MasterServiceSupervisorConfig& config) {
    auto backend_type = ParseHABackendType(config.ha_backend_type);
    if (!backend_type.has_value()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    auto availability = ValidateHABackendAvailability(backend_type.value());
    if (availability != ErrorCode::OK) {
        return tl::make_unexpected(availability);
    }

    auto connstring = ResolveHABackendConnstring(config);
    if (connstring.empty()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    return HABackendSpec{
        .type = backend_type.value(),
        .connstring = connstring,
        .cluster_namespace = config.cluster_id,
        .leader_lease_ttl_sec = config.ha_leader_lease_ttl_sec,
        // SP930 alias: an explicit --master_view_lease_ttl_sec overrides the
        // shared leader lease TTL; otherwise master.cpp resolves it to the
        // same value, so the default behavior is unchanged.
        .master_view_lease_ttl_sec = config.master_view_lease_ttl_sec,
    };
}

bool IsFatalHABackendError(ErrorCode err) {
    return err == ErrorCode::INVALID_PARAMS ||
           err == ErrorCode::UNAVAILABLE_IN_CURRENT_MODE;
}

// Polls RenewLeadership on a side thread so a long Oplog catch-up cannot
// outlive the lease. Etcd keepalive starts on the first successful renew and
// keeps running after this guard stops; the guard only stops polling.
class LeadershipRenewalGuard {
   public:
    LeadershipRenewalGuard(LeaderCoordinator& coordinator,
                           const LeadershipSession& session)
        : coordinator_(coordinator) {
        worker_ = std::thread([this, &session] {
            bool logged_start = false;
            while (!stop_.load(std::memory_order_acquire)) {
                auto renewed = coordinator_.RenewLeadership(session);
                if (!renewed) {
                    LOG(WARNING)
                        << "Leadership renewal failed during recovery: "
                        << toString(renewed.error());
                    lost_.store(true, std::memory_order_release);
                    return;
                }
                if (!renewed.value()) {
                    LOG(WARNING) << "Leadership lease lost during recovery";
                    lost_.store(true, std::memory_order_release);
                    return;
                }
                if (!logged_start) {
                    logged_start = true;
                    LOG(INFO) << "Leadership keepalive covers oplog catch-up, "
                              << "lease_ttl_sec=" << session.lease_ttl.count();
                }
                std::unique_lock<std::mutex> lock(mutex_);
                cv_.wait_for(lock, kRenewCheckInterval, [this] {
                    return stop_.load(std::memory_order_acquire);
                });
            }
        });
    }

    ~LeadershipRenewalGuard() { Stop(); }

    LeadershipRenewalGuard(const LeadershipRenewalGuard&) = delete;
    LeadershipRenewalGuard& operator=(const LeadershipRenewalGuard&) = delete;

    void Stop() {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            stop_.store(true, std::memory_order_release);
        }
        cv_.notify_all();
        if (worker_.joinable()) {
            worker_.join();
        }
    }

    bool Lost() const { return lost_.load(std::memory_order_acquire); }

   private:
    LeaderCoordinator& coordinator_;
    std::thread worker_;
    std::mutex mutex_;
    std::condition_variable cv_;
    std::atomic<bool> stop_{false};
    std::atomic<bool> lost_{false};
};

// Every shutdown check goes through here. The first true observation
// latches the request, which starts the watchdog deadline before any
// shutdown work, and keeps later checks true even if an injected predicate
// turns false.
bool ShutdownObserved(const std::function<bool()>& shutdown_requested) {
    if (ShutdownLatched()) {
        return true;
    }
    if (!shutdown_requested()) {
        return false;
    }
    LatchShutdownRequest();
    return true;
}

// What the supervisor holds when a shutdown ends the process. session and
// coordinator are set together, only where the term's lease is acquired.
struct ShutdownLease {
    // Set while this process holds the lease; shutdown releases it once.
    const LeadershipSession* session = nullptr;
    LeaderCoordinator* coordinator = nullptr;
    // The term's renewal polling guard, once it exists. It stops before the
    // release so that a poll cannot race the revoke.
    LeadershipRenewalGuard* renewal = nullptr;
    // Result of an ordinary release that already ran for the session.
    std::optional<ErrorCode> prior_release{};
};

// Last step before the terminal exit, after the admin drain. Releases a
// held lease once and returns the exit status: 0 when no lease is left to
// TTL expiry, kHaShutdownReleaseFailedStatus when a release was not
// confirmed.
int FinishShutdown(const ShutdownLease& lease) {
    // An ordinary release already ran for this term. Never repeat it; a
    // second revoke is not a no-op (it costs a round trip of up to 5 s).
    if (lease.prior_release.has_value()) {
        if (*lease.prior_release == ErrorCode::OK) {
            LOG(INFO)
                << "Shutdown complete after leadership release, result=OK";
            return 0;
        }
        LOG(WARNING) << "Shutdown complete after leadership release, result="
                     << toString(*lease.prior_release);
        return kHaShutdownReleaseFailedStatus;
    }
    if (lease.session != nullptr) {
        if (lease.renewal != nullptr) {
            lease.renewal->Stop();
        }
        LOG(INFO) << "Shutdown releasing leadership, view_version="
                  << lease.session->view.view_version << ", renewal_lost="
                  << (lease.renewal != nullptr && lease.renewal->Lost());
        TestFailPoint::Wait("supervisor_before_shutdown_release");
        const ErrorCode err =
            lease.coordinator->ReleaseLeadership(*lease.session);
        if (err == ErrorCode::OK) {
            LOG(INFO) << "Shutdown complete, leadership released, view_version="
                      << lease.session->view.view_version;
            return 0;
        }
        LOG(WARNING) << "Shutdown complete, leadership release failed, result="
                     << toString(err)
                     << "; release not confirmed, any remaining lease expires "
                        "by TTL, view_version="
                     << lease.session->view.view_version;
        return kHaShutdownReleaseFailedStatus;
    }
    LOG(INFO) << "Shutdown complete, no lease held";
    return 0;
}

// Polls the shutdown request while the listener may run and fences the
// serving session through the gate, like a leadership loss.
class ServingShutdownTrigger {
   public:
    ServingShutdownTrigger(const std::function<bool()>& shutdown_requested,
                           std::function<void()> on_shutdown)
        : shutdown_requested_(shutdown_requested),
          on_shutdown_(std::move(on_shutdown)) {
        worker_ = std::thread([this] { Run(); });
    }

    ~ServingShutdownTrigger() { Stop(); }

    ServingShutdownTrigger(const ServingShutdownTrigger&) = delete;
    ServingShutdownTrigger& operator=(const ServingShutdownTrigger&) = delete;

    void Stop() {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            stop_.store(true, std::memory_order_release);
        }
        cv_.notify_all();
        if (worker_.joinable()) {
            worker_.join();
        }
    }

   private:
    void Run() {
        std::unique_lock<std::mutex> lock(mutex_);
        while (!stop_.load(std::memory_order_acquire)) {
            if (ShutdownObserved(shutdown_requested_)) {
                // on_shutdown_ runs with the mutex unlocked on purpose:
                // Stop() must be able to signal and join while the callback
                // is inside server.stop(). If that callback blocks, the
                // join in Stop() waits, and the watchdog is what bounds the
                // whole process, not this interlock.
                lock.unlock();
                on_shutdown_();
                return;
            }
            cv_.wait_for(lock, kShutdownPollInterval, [this] {
                return stop_.load(std::memory_order_acquire);
            });
        }
    }

    const std::function<bool()>& shutdown_requested_;
    std::function<void()> on_shutdown_;
    std::thread worker_;
    std::mutex mutex_;
    std::condition_variable cv_;
    std::atomic<bool> stop_{false};
};

void LogLeadershipReleaseWarning(std::string_view context, ErrorCode err) {
    if (err == ErrorCode::OK) {
        return;
    }
    LOG(WARNING) << "Failed to release leadership after " << context << ": "
                 << toString(err);
}

bool HandleSupervisorError(std::string_view action, ErrorCode err,
                           HABackendType backend_type) {
    if (IsFatalHABackendError(err)) {
        LOG(ERROR) << "Failed to " << action << ": " << toString(err)
                   << ", backend_type=" << HABackendTypeToString(backend_type);
        return true;
    }

    LOG(WARNING) << "Failed to " << action << ": " << toString(err)
                 << ", backend_type=" << HABackendTypeToString(backend_type)
                 << ", retrying in " << kSupervisorRetryInterval.count() << "s";
    std::this_thread::sleep_for(kSupervisorRetryInterval);
    return false;
}

bool HandleLeadershipPhaseError(std::string_view release_context,
                                std::string_view action, ErrorCode release_err,
                                ErrorCode err, HABackendType backend_type) {
    LogLeadershipReleaseWarning(release_context, release_err);
    return HandleSupervisorError(action, err, backend_type);
}

tl::expected<bool, ErrorCode> WarmupLeadership(
    LeaderCoordinator& coordinator, const LeadershipSession& session,
    const std::function<bool()>& shutdown_requested) {
    const auto deadline = std::chrono::steady_clock::now() + session.lease_ttl;
    const auto max_sleep_interval =
        std::chrono::duration_cast<std::chrono::milliseconds>(
            kRenewCheckInterval);

    while (true) {
        // The caller checks the request first and exits on a shutdown.
        if (ShutdownObserved(shutdown_requested)) {
            return true;
        }
        auto renewed = coordinator.RenewLeadership(session);
        if (!renewed) {
            return tl::make_unexpected(renewed.error());
        }
        if (!renewed.value()) {
            return false;
        }

        const auto now = std::chrono::steady_clock::now();
        if (now >= deadline) {
            return true;
        }

        const auto remaining =
            std::chrono::duration_cast<std::chrono::milliseconds>(deadline -
                                                                  now);
        const auto sleep_interval =
            remaining < max_sleep_interval ? remaining : max_sleep_interval;
        std::this_thread::sleep_for(sleep_interval);
    }
}

void SetRuntimeState(MasterAdminServer& admin_server,
                     MasterRuntimeState state) {
    admin_server.SetRuntimeState(state);
    LOG(INFO) << "Master runtime state -> " << MasterRuntimeStateToString(state)
              << ", role=" << MasterRuntimeRoleToString(state);
}

void ActivateServingState(MasterAdminServer& admin_server,
                          const std::shared_ptr<WrappedMasterService>& service,
                          LeaderLabelReconciler& label_reconciler) {
    admin_server.SetServiceDelegate(service);
    admin_server.SetServiceAvailable(true);
    SetRuntimeState(admin_server, MasterRuntimeState::kServing);
    label_reconciler.SetLeader(true);
    // RFC #4700 slice 1: the promotion restore already moved the service
    // Constructed -> Recovering -> Ready; this is the Ready -> Serving
    // edge, taken only after readiness is published.
    service->ActivateServing();
}

void DeactivateServingState(MasterAdminServer& admin_server,
                            LeaderLabelReconciler& label_reconciler) {
    admin_server.SetServiceAvailable(false);
    admin_server.SetServiceDelegate(nullptr);
    label_reconciler.SetLeader(false);
}

void StopLeadershipMonitor(
    std::unique_ptr<LeadershipMonitorHandle>& monitor) {
    if (!monitor) {
        return;
    }
    monitor->Stop();
    monitor.reset();
}

void UpdateObservedLeader(MasterAdminServer& admin_server,
                          StandbyController& standby_controller,
                          const std::optional<MasterView>& leader_view,
                          const MasterSources& sources) {
    admin_server.SetObservedLeader(leader_view);
    standby_controller.UpdateObservedLeader(sources);
}

// Single-leader form: derive the source set from the observed view.
void UpdateObservedLeader(MasterAdminServer& admin_server,
                          StandbyController& standby_controller,
                          const std::optional<MasterView>& leader_view) {
    UpdateObservedLeader(admin_server, standby_controller, leader_view,
                         ha::SingleLeaderSources(leader_view));
}

void ApplyCurrentView(MasterAdminServer& admin_server,
                      StandbyController& standby_controller,
                      const ViewChangeResult& wait_result) {
    if (!wait_result.current_view.has_value() &&
        (wait_result.changed || wait_result.timed_out)) {
        return;
    }
    UpdateObservedLeader(admin_server, standby_controller,
                         wait_result.current_view);
}

// Forward declarations: definitions live below the CVM membership bridge.
std::optional<MasterView> BuildCvmObservedLeader(
    const std::unique_ptr<cvm::CvmController>& cvm_controller);

ErrorCode ClaimProducerViewForServing(
    const HABackendSpec& spec, const MasterServiceSupervisorConfig& config,
    ViewVersionId view_version) {
    if (!config.enable_oplog || config.cluster_id.empty()) {
        return ErrorCode::OK;
    }
    if (!HaBackendSupportsOpLog(spec.type)) {
        return ErrorCode::INVALID_PARAMS;
    }
    if (view_version == 0) {
        return ErrorCode::INVALID_PARAMS;
    }

    // Fence the previous producer through the backend selected by spec, not
    // etcd alone. Redis already implements the transactional compare-and-swap
    // ClaimProducerView needs, so an old Redis primary must be fenced too.
    auto backend = CreateHaKvBackend(spec);
    if (!backend) {
        return backend.error();
    }
    OpLogBatchStorage storage(config.cluster_id, *backend.value());
    return storage.ClaimProducerView(view_version);
}

void EnterStandbyMode(
    MasterAdminServer& admin_server, StandbyController& standby_controller,
    std::atomic<bool>& accept_runtime_updates,
    const std::optional<MasterView>& leader_view,
    const std::unique_ptr<cvm::CvmController>& cvm_controller = {});

void EnterStandbyMode(
    MasterAdminServer& admin_server, StandbyController& standby_controller,
    std::atomic<bool>& accept_runtime_updates,
    const std::optional<MasterView>& leader_view,
    const std::unique_ptr<cvm::CvmController>& cvm_controller) {
    accept_runtime_updates.store(true, std::memory_order_release);
    const MasterSources sources =
        cvm_controller ? MasterSources{} : ha::SingleLeaderSources(leader_view);
    // CVM has no single leader view; the admin surface shows the earliest
    // primary instead.
    UpdateObservedLeader(
        admin_server, standby_controller,
        cvm_controller ? BuildCvmObservedLeader(cvm_controller) : leader_view,
        sources);
    if (cvm_controller) {
        SetRuntimeState(admin_server, MasterRuntimeState::kStandby);
        return;
    }
    auto err = standby_controller.StartStandby(sources);
    if (err != ErrorCode::OK) {
        LOG(WARNING) << "Failed to start standby replication: "
                     << toString(err);
        SetRuntimeState(admin_server, MasterRuntimeState::kStandby);
        return;
    }
    SetRuntimeState(admin_server, standby_controller.GetStandbyRuntimeState());
}

// Bridges CvmController's membership role decisions to the supervisor's
// serving/standby state machine. CvmController::MembershipLoop runs on its own
// thread and calls OnRoleChanged; this class persists the role back to etcd
// (so slot partitioning immediately excludes demoted nodes) and publishes the
// change to the supervisor main loop. It never mutates the supervisor state
// machine directly: on demotion it only invokes a lightweight stop-server
// signal installed by the serve phase, and the main loop performs the full
// downgrade sequence serially after the server unblocks.
class CvmMembershipCoordinator : public cvm::CvmServiceDelegate {
   public:
    // Installed by the serve phase; cleared (empty) when not serving. The
    // signal only stops the coro_rpc server so the serve phase unblocks; the
    // main loop then reads CvmController::GetCurrentRole() and performs the
    // full downgrade sequence.
    void SetServeStopSignal(std::function<void()> signal) {
        std::lock_guard<std::mutex> lock(mutex_);
        stop_serve_signal_ = std::move(signal);
    }

    // Blocks until either a role change or a membership (member set) change is
    // pending, then clears both so each change is consumed exactly once. The
    // caller re-reads CvmController::GetCurrentRole() as the source of truth
    // after waking; a standby uses the wake-up to re-bind its replay sources.
    void WaitForRoleOrMembershipChange() {
        std::unique_lock<std::mutex> lock(mutex_);
        cv_.wait_for(lock, kShutdownPollInterval, [this] {
            return has_pending_role_ || has_pending_membership_;
        });
        has_pending_role_ = false;
        has_pending_membership_ = false;
    }

    void OnPartitionAcquired(uint16_t /*slot*/) override {}
    void OnPartitionReleased(uint16_t /*slot*/) override {}

    void OnMembershipChanged() override {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            has_pending_membership_ = true;
        }
        cv_.notify_all();
    }

    void OnRoleChanged(cvm::MasterRole new_role) override {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            has_pending_role_ = true;
        }
        cv_.notify_all();

        if (new_role == cvm::MasterRole::kStandby) {
            std::function<void()> signal;
            {
                std::lock_guard<std::mutex> lock(mutex_);
                signal = stop_serve_signal_;
            }
            if (signal) {
                signal();
            }
        }
    }

   private:
    std::mutex mutex_;
    std::condition_variable cv_;
    bool has_pending_role_{false};
    bool has_pending_membership_{false};
    std::function<void()> stop_serve_signal_;
};

// Builds the representative single-leader view for the admin surface. In the
// multi-submaster model there is no single "leader"; this reports the earliest
// primary for display only. Returns nullopt when no primary is available yet
// (or this node is the first primary itself, so there is no upstream).
std::optional<MasterView> BuildCvmObservedLeader(
    const std::unique_ptr<cvm::CvmController>& cvm_controller) {
    if (!cvm_controller) {
        return std::nullopt;
    }
    const std::string primary = cvm_controller->GetPrimaryAddress();
    if (primary.empty()) {
        return std::nullopt;
    }
    MasterView view;
    view.leader_address = primary;
    view.view_version = 0;  // 无持久化 kv_view；版本不再用于路由。
    return view;
}

// Follows the partition streams assigned to this node, including when it
// owns no partition. The serving wrapper is only needed to install an adoption.
class PartitionStandbyRuntime {
   public:
    PartitionStandbyRuntime(const HABackendSpec& spec,
                            const MasterServiceSupervisorConfig& config,
                            cvm::CvmController* controller)
        : spec_(spec), config_(config), controller_(controller) {}

    ~PartitionStandbyRuntime() {
        stop_.store(true);
        cv_.notify_all();
        if (thread_.joinable()) {
            thread_.join();
        }
    }

    void Start() {
        if (controller_ && !thread_.joinable()) {
            thread_ = std::thread(&PartitionStandbyRuntime::Loop, this);
        }
    }

    void SetWrappedMasterService(WrappedMasterService* service) {
        std::lock_guard<std::mutex> lock(service_mutex_);
        service_ = service;
    }

   private:
    struct ReplicaState {
        std::unique_ptr<PartitionOpLogReplica> replica;
        std::chrono::steady_clock::time_point checkpoint_due;
        uint64_t progress{0};
        EtcdLeaseId progress_lease{0};
        cvm::StandbyReplayStallTracker replay_stall;
        uint64_t replay_stall_epoch{0};
        uint64_t reported_stall_epoch{0};
        uint64_t reported_stall_progress{0};
        EtcdLeaseId reported_stall_lease{0};
        EtcdLeaseId snapshot_gap_lease{0};
        uint64_t snapshot_gap_epoch{0};
        uint64_t reported_epoch{0};
        std::optional<size_t> last_object_estimate;
        uint64_t replica_epoch{0};
        uint64_t replica_cold_epoch{0};
        std::chrono::steady_clock::time_point restore_after;
        std::chrono::steady_clock::time_point snapshot_after;
        std::string snapshot_job;
        size_t snapshot_attempts{0};
        bool snapshot_done{false};
        bool snapshot_degraded{false};
    };

    bool ReplayCancelled() {
        if (stop_.load()) return true;
        watchdog::HealthSocket::ReportReplay();
        // Keep this on the replay thread so a renewed registration cannot
        // hide a blocked replay loop.
        const auto now = std::chrono::steady_clock::now();
        if (now >= next_replay_activity_) {
            next_replay_activity_ = now + std::chrono::seconds(2);
            if (!controller_->IsSelfFenced()) {
                const auto lease = controller_->GetLeaseId();
                const auto term = controller_->RegistrationRevision();
                if (lease != 0 && term > 0) {
                    const auto key = cvm::PartitionReplayWorkerKey(
                        config_.cluster_id, config_.local_hostname);
                    const auto value = std::to_string(term);
                    (void)EtcdHelper::PutWithLease(
                        key.data(), key.size(), value.data(), value.size(), lease);
                }
            }
        }
        return false;
    }

    void ReportStandbyReplayAttempt(const cvm::PartitionAssign& assignment,
                                    ReplicaState& state, uint64_t applied_batch,
                                    bool caught_up, bool confirmed_attempt) {
        if (controller_->IsSelfFenced()) return;
        if (state.replay_stall_epoch != assignment.epoch) {
            state.replay_stall_epoch = assignment.epoch;
            state.replay_stall = {};
        }
        const bool stalled = state.replay_stall.Observe(
            applied_batch, caught_up, confirmed_attempt);
        const uint64_t report_epoch = stalled ? assignment.epoch : 0;
        const auto lease = controller_->GetLeaseId();
        if (state.reported_stall_epoch == report_epoch &&
            (!stalled || (state.reported_stall_lease == lease &&
                          state.reported_stall_progress == state.progress))) {
            return;
        }
        const auto key = cvm::PartitionStandbyStalledKey(
            config_.cluster_id, assignment.partition_id, config_.local_hostname);
        const auto value = std::to_string(report_epoch);
        if (EtcdHelper::PutWithLease(key.data(), key.size(), value.data(),
                                     value.size(), lease) != ErrorCode::OK) {
            return;
        }
        if (stalled && state.reported_stall_epoch != report_epoch) {
            LOG(WARNING) << "event=partition_standby_replay_stalled"
                         << " partition_id=" << assignment.partition_id
                         << " epoch=" << report_epoch
                         << " standby=" << config_.local_hostname
                         << " applied_batch=" << state.progress;
        }
        state.reported_stall_epoch = report_epoch;
        state.reported_stall_progress = state.progress;
        state.reported_stall_lease = lease;
    }

    void ReportSnapshotReplayGap(const cvm::PartitionAssign& assignment,
                                 ReplicaState& state) {
        if (controller_->IsSelfFenced()) {
            return;
        }
        const auto lease = controller_->GetLeaseId();
        if (state.snapshot_gap_lease == lease &&
            state.snapshot_gap_epoch >= assignment.cold_epoch &&
            state.snapshot_gap_epoch > 0 &&
            state.snapshot_gap_epoch <= assignment.epoch) {
            return;
        }
        const auto key = cvm::PartitionSnapshotGapKey(
            config_.cluster_id, assignment.partition_id, config_.local_hostname);
        const auto value = std::to_string(assignment.epoch);
        if (EtcdHelper::PutWithLease(key.data(), key.size(), value.data(),
                                    value.size(), lease) == ErrorCode::OK) {
            state.snapshot_gap_lease = lease;
            state.snapshot_gap_epoch = assignment.epoch;
            LOG(WARNING) << "event=partition_snapshot_requested reason=oplog_gap"
                         << " partition_id=" << assignment.partition_id
                         << " epoch=" << assignment.epoch
                         << " master=" << config_.local_hostname;
        }
    }

    void ClearSnapshotReplayGap(uint32_t partition_id, ReplicaState& state) {
        const auto lease = controller_->GetLeaseId();
        if (state.snapshot_gap_lease == 0) return;
        if (state.snapshot_gap_lease != lease) {
            state.snapshot_gap_lease = 0;
            return;
        }
        if (controller_->IsSelfFenced()) return;
        const auto key = cvm::PartitionSnapshotGapKey(
            config_.cluster_id, partition_id, config_.local_hostname);
        using Compare = EtcdHelper::TxnCompareKind;
        if (EtcdHelper::TxnCompareAndPut(
                {{cvm::MasterRegistrationKey(config_.cluster_id,
                                             config_.local_hostname),
                  Compare::kCreateRevisionEquals, {},
                  controller_->RegistrationRevision()},
                 {key, Compare::kValueEquals,
                  std::to_string(state.snapshot_gap_epoch)}},
                {}, {key}) == ErrorCode::OK) {
            state.snapshot_gap_lease = 0;
        }
    }

    void RunSnapshotJob(const cvm::PartitionAssign& assignment,
                        const cvm::PartitionSnapshotJob& job,
                        const std::string& raw, ReplicaState& state,
                        std::chrono::steady_clock::time_point now) {
        constexpr size_t kMaxAttempts = 3;
        if (job.failed || controller_->IsSelfFenced()) {
            return;
        }
        if (state.snapshot_job != raw) {
            state.snapshot_job = raw;
            state.snapshot_attempts = 0;
            state.snapshot_after = {};
            state.snapshot_done = false;
        }
        if (state.snapshot_done || now < state.snapshot_after) {
            return;
        }
        state.snapshot_after = now + std::chrono::seconds(5);
        if (state.snapshot_attempts < kMaxAttempts) {
            const auto executor_revision = controller_->RegistrationRevision();
            const auto error = state.replica->PublishSnapshot(
                assignment, config_.local_hostname, job, raw,
                executor_revision, config_.snapshot_chunk_object_count,
                [this] { return ReplayCancelled(); });
            if (error == ErrorCode::OK) {
                state.snapshot_done = true;
                state.snapshot_degraded = false;
                return;
            }
            if (++state.snapshot_attempts < kMaxAttempts) {
                return;
            }
            state.snapshot_degraded = true;
            LOG(ERROR) << "Partition snapshot job exhausted, partition_id="
                       << job.partition_id << ", epoch=" << job.owner_epoch
                       << ", attempts=" << state.snapshot_attempts
                       << ", error=" << error;
            HAMetricManager::instance().update_submaster_runtime(
                [](auto& metrics) { ++metrics.snapshot_retry_exhausted; });
        }
        state.snapshot_done =
            cvm::EtcdViewStore::MarkPartitionSnapshotJobFailed(
                config_.cluster_id, job, raw,
                controller_->RegistrationRevision()) == ErrorCode::OK;
    }

    bool MaterializeAdoption(
        const cvm::PartitionAssign& assignment, ReplicaState& state,
        const std::vector<cvm::SegmentDescriptor>* descriptors = nullptr) {
        std::lock_guard<std::mutex> lock(service_mutex_);
        if (!service_) return false;
        std::vector<StandbyObjectEntry> objects;
        state.replica->SnapshotObjects(objects);
        const auto error = service_->MaterializeCvmPartition(
            assignment.partition_id, assignment.epoch, objects,
            state.replica->VSegments(), descriptors);
        if (error != ErrorCode::OK) {
            LOG_EVERY_N(WARNING, 100)
                << "event=partition_install_failed namespace="
                << config_.cluster_id
                << " partition_id=" << assignment.partition_id
                << " master=" << config_.local_hostname
                << " epoch=" << assignment.epoch
                << " assignment_rev=" << assignment.mod_revision
                << " batch=" << state.replica->cursor().batch_id
                << " error=" << error;
        }
        return error == ErrorCode::OK;
    }

    void InstallAdoption(const cvm::PartitionAssign& assignment,
                         ReplicaState& state) {
        if (state.reported_epoch == assignment.epoch || !state.replica ||
            !state.replica->caught_up()) {
            return;
        }
        if (MaterializeAdoption(assignment, state) &&
            controller_->ReportPartitionReady(assignment.partition_id,
                                              assignment.epoch) == ErrorCode::OK) {
            state.reported_epoch = assignment.epoch;
        }
    }

    void InstallWarmAdoptions(const cvm::PartitionAssignmentsView& view,
                              std::map<uint32_t, ReplicaState>& replicas) {
        const auto& cluster = config_.cluster_id;
        const auto& self = config_.local_hostname;
        struct WarmAdoption {
            const cvm::PartitionAssign* assignment;
            ReplicaState* state;
            std::string fence;
            std::string durable;
            std::string floor;
        };
        std::vector<WarmAdoption> candidates;
        std::vector<std::string> keys;
        for (const auto& a : view.assigns()) {
            if (a.primary_id != self || a.cold_epoch == a.epoch ||
                a.state != static_cast<int32_t>(cvm::PartitionState::kMigrating) ||
                !a.migrating_to_id.empty() || a.recovery_source_id.empty()) {
                continue;
            }
            const auto found = replicas.find(a.partition_id);
            if (found == replicas.end()) continue;
            auto& state = found->second;
            if (state.reported_epoch == a.epoch || !state.replica ||
                !state.replica->caught_up() ||
                state.replica_cold_epoch != a.cold_epoch) {
                continue;
            }
            const auto source = PartitionOpLogSourceId(a.partition_id);
            auto& candidate = candidates.emplace_back(
                &a, &state, cvm::PartitionOpLogFenceKey(cluster, a.partition_id),
                BuildDurablePrefixKey(cluster, source),
                BuildBatchOpLogSnapshotCompactionFloorKey(cluster, source));
            keys.push_back(candidate.fence);
            keys.push_back(candidate.durable);
            keys.push_back(candidate.floor);
        }
        if (candidates.empty()) return;
        std::map<std::string, cvm::EtcdViewStore::RevisionedValue> values;
        if (cvm::EtcdViewStore::LoadExactValues(keys, values) != ErrorCode::OK) {
            return;
        }
        std::vector<cvm::SegmentDescriptor> descriptors;
        ViewVersionId revision = 0;
        if (cvm::EtcdViewStore::LoadAllSegmentDescriptors(
                cluster, descriptors, revision) != ErrorCode::OK) {
            return;
        }
        std::vector<cvm::PartitionAssign> ready;
        const auto publish = [&] {
            if (!ready.empty() &&
                controller_->ReportAdoptedPartitionsReady(ready) == ErrorCode::OK) {
                for (const auto& a : ready) {
                    replicas.at(a.partition_id).reported_epoch = a.epoch;
                }
            }
            ready.clear();
        };
        for (const auto& candidate : candidates) {
            if (ReplayCancelled()) return;
            const auto& a = *candidate.assignment;
            auto& replica = *candidate.state->replica;
            const auto fence = values.find(candidate.fence);
            if (fence == values.end() ||
                fence->second.value != cvm::PartitionOpLogFenceValue(self, a.epoch)) {
                continue;
            }
            // The fenced owner cannot advance the old stream. Only reuse the
            // in-memory state when its cursor matches this fenced read exactly.
            DurablePrefix durable;
            const auto prefix = values.find(candidate.durable);
            if (prefix == values.end()) {
                if (replica.stream_present()) continue;
            } else if (!DecodeDurablePrefix(prefix->second.value, &durable)) {
                continue;
            }
            if (replica.cursor() != durable) continue;
            const auto floor = values.find(candidate.floor);
            if (floor != values.end()) {
                uint64_t batch = 0;
                const auto& value = floor->second.value;
                const auto* end = value.data() + value.size();
                const auto parsed = std::from_chars(value.data(), end, batch);
                if (parsed.ec != std::errc{} || parsed.ptr != end ||
                    batch > durable.batch_id) {
                    continue;
                }
            }
#ifdef MOONCAKE_ENABLE_TEST_FAILPOINTS
            TestFailPoint::Wait("partition_before_replay_" +
                                std::to_string(a.partition_id));
#endif
            if (MaterializeAdoption(a, *candidate.state, &descriptors)) {
                ready.push_back(a);
                if (ready.size() == cvm::EtcdViewStore::kPartitionRecoveryBatchSize) {
                    publish();
                }
            }
        }
        publish();
    }

    void Loop() {
        std::shared_ptr<HaKvBackend> backend;
        std::unique_ptr<SnapshotObjectStore> store;
        if (config_.enable_oplog) {
            auto open = CreateHaKvBackend(spec_);
            if (!open) {
                LOG(ERROR) << "Failed to open partition OpLog backend: "
                           << toString(open.error());
                return;
            }
            backend = std::move(*open);
            if (config_.enable_oplog_snapshot) {
                try {
                    store = SnapshotObjectStore::Create(
                        ParseSnapshotObjectStoreType(
                            config_.snapshot_object_store_type));
                } catch (const std::exception& e) {
                    LOG(ERROR)
                        << "Cannot open partition snapshot store: " << e.what();
                }
            }
        }

        std::map<uint32_t, ReplicaState> replicas;
        const auto& cluster = config_.cluster_id;
        const auto& self = config_.local_hostname;
        std::unique_ptr<cvm::InterMasterRpcClient> snapshot_rpc;
        if (controller_->Layout().fixed_partitions() &&
            dynamic_cast<LocalFileSnapshotObjectStore*>(store.get())) {
            snapshot_rpc = std::make_unique<cvm::InterMasterRpcClient>();
            std::vector<cvm::MasterRegistration> members;
            ViewVersionId revision = 0;
            if (cvm::EtcdViewStore::LoadAllMasters(cluster, members, revision) == ErrorCode::OK) {
                snapshot_rpc->UpdateMembers(members);
            }
            (void)snapshot_rpc->Start(cluster, self);
        }
        const std::function<bool()> cancelled = [this] { return ReplayCancelled(); };
        const bool warm_adoptions = backend && controller_->Layout().fixed_partitions();
        while (!cancelled()) {
            const auto scan_generation = controller_->GetCachedAssignmentGeneration();
            auto adoption_generation = scan_generation;
            const auto view = controller_->BuildPartitionAssignmentsView();
            if (warm_adoptions) {
                InstallWarmAdoptions(view, replicas);
            }
            std::set<uint32_t> active;
            std::vector<std::pair<cvm::PartitionSnapshotJob, std::string>> jobs;
            if (store) {
                (void)cvm::EtcdViewStore::LoadPartitionSnapshotJobs(
                    cluster, jobs, controller_->Layout().fixed_partitions());
            }
            const auto now = std::chrono::steady_clock::now();
            auto refresh_adoptions_at = now + kWarmAdoptionRefreshInterval;
            for (const auto& assignment : view.assigns()) {
                if (cancelled()) {
                    break;
                }
                if (warm_adoptions && std::chrono::steady_clock::now() >=
                                          refresh_adoptions_at) {
                    // A long replay scan must not delay adoptions published
                    // after its assignment snapshot was taken.
                    const auto generation = controller_->GetCachedAssignmentGeneration();
                    if (generation != adoption_generation) {
                        adoption_generation = generation;
                        InstallWarmAdoptions(
                            controller_->BuildPartitionAssignmentsView(), replicas);
                    }
                    refresh_adoptions_at = std::chrono::steady_clock::now() +
                                           kWarmAdoptionRefreshInterval;
                }
                const auto partition_id = assignment.partition_id;
                const bool owner = assignment.primary_id == self;
                const bool standby =
                    std::find(assignment.standby_ids.begin(),
                              assignment.standby_ids.end(),
                              self) != assignment.standby_ids.end();
                if (!owner && !standby) {
                    continue;
                }
                active.insert(partition_id);
                auto [it, fresh] = replicas.try_emplace(partition_id);
                auto& state = it->second;
                if (fresh) {
                    state.checkpoint_due =
                        now + std::chrono::seconds(partition_id % 600);
                }
                const bool adopting =
                    owner &&
                    assignment.state ==
                        static_cast<int32_t>(cvm::PartitionState::kMigrating) &&
                    assignment.migrating_to_id.empty();
                if (adopting && state.reported_epoch == assignment.epoch) {
                    continue;
                }
                if (backend) {
                    if (state.replica &&
                        (state.replica_cold_epoch != assignment.cold_epoch ||
                         (state.replica->history_lost() &&
                          state.replica_epoch != assignment.epoch))) {
                        state.replica.reset();
                        state.restore_after = {};
                        state.progress_lease = 0;
                    }
                    if (!state.replica && now < state.restore_after) {
                        continue;
                    }
                    if (!state.replica) {
                        auto replica = std::make_unique<PartitionOpLogReplica>(
                            cluster, partition_id, *backend, store.get(),
                            controller_->Layout().fixed_partitions(), snapshot_rpc.get());
                        const auto err = replica->Restore(self, cancelled);
                        if (err != ErrorCode::OK) {
                            if (replica->history_lost()) {
                                ReportSnapshotReplayGap(assignment, state);
                                if (adopting) {
                                    (void)controller_->ReportPartitionReady(
                                        partition_id, assignment.epoch, true);
                                }
                            } else if (standby) {
                                ReportStandbyReplayAttempt(
                                    assignment, state, 0, false, true);
                            }
                            state.restore_after = now + std::chrono::seconds(5);
                            continue;
                        }
                        state.replica_epoch = assignment.epoch;
                        state.replica_cold_epoch = assignment.cold_epoch;
                        state.replica = std::move(replica);
                    }
#ifdef MOONCAKE_ENABLE_TEST_FAILPOINTS
                    TestFailPoint::Wait("partition_before_replay_" +
                                        std::to_string(partition_id));
#endif
                    const auto err = state.replica->Poll(64, cancelled);
                    if (err == ErrorCode::ETCD_CTX_CANCELLED && stop_.load()) {
                        return;
                    }
                    if (err != ErrorCode::OK) {
                        if (state.replica->history_lost()) {
                            ReportSnapshotReplayGap(assignment, state);
                            if (adopting) {
                                (void)controller_->ReportPartitionReady(
                                    partition_id, assignment.epoch, true);
                            }
                        } else if (standby) {
                            ReportStandbyReplayAttempt(
                                assignment, state, 0, false, true);
                        }
                        state.replica.reset();
                        state.restore_after = now + std::chrono::seconds(5);
                        continue;
                    }
                    const auto lease = controller_->GetLeaseId();
                    // The leader needs partial replay progress during takeover.
                    const auto applied_batch = state.replica->applied_batch_id();
                    if (standby && !controller_->IsSelfFenced() &&
                        (state.progress != applied_batch ||
                         state.progress_lease != lease)) {
                        const auto key = cvm::PartitionStandbyProgressKey(
                            cluster, partition_id, self);
                        const auto value = std::to_string(applied_batch);
                        if (EtcdHelper::PutWithLease(key.data(), key.size(),
                                                     value.data(), value.size(),
                                                     lease) == ErrorCode::OK) {
                            state.progress = applied_batch;
                            state.progress_lease = lease;
                        }
                    }
                    const bool caught_up = state.replica->caught_up();
                    if (standby) {
                        ReportStandbyReplayAttempt(
                            assignment, state, applied_batch, caught_up,
                            !state.replica->waiting_for_suffix());
                    }
                    if (!caught_up) continue;
                    ClearSnapshotReplayGap(partition_id, state);
                    if (owner && now >= state.checkpoint_due) {
                        state.checkpoint_due = now + std::chrono::minutes(10);
                        if (assignment.state ==
                                static_cast<int32_t>(
                                    cvm::PartitionState::kStable) &&
                            !controller_->IsSelfFenced()) {
                            const auto objects = state.replica->ObjectCount();
                            if (state.last_object_estimate != objects &&
                                EtcdHelper::TxnCompareAndPut(
                                    {{cvm::PartitionOpLogFenceKey(cluster,
                                                                  partition_id),
                                      EtcdHelper::TxnCompareKind::kValueEquals,
                                      cvm::PartitionOpLogFenceValue(
                                          self, assignment.epoch)},
                                     {cvm::MasterRegistrationKey(cluster, self),
                                      EtcdHelper::TxnCompareKind::
                                          kCreateRevisionEquals,
                                      {},
                                      controller_->RegistrationRevision()}},
                                    {{cvm::PartitionObjectEstimateKey(
                                          cluster, partition_id,
                                          controller_->Layout()
                                              .fixed_partitions()),
                                      std::to_string(objects)}}) ==
                                    ErrorCode::OK) {
                                state.last_object_estimate = objects;
                            }
                        }
                        if (state.replica->SaveCheckpoint(self) !=
                            ErrorCode::OK) {
                            LOG(WARNING)
                                << "Partition checkpoint failed partition_id="
                                << partition_id;
                        }
                    }
                    const auto job = std::find_if(
                        jobs.begin(), jobs.end(), [&](const auto& row) {
                            return row.first.partition_id == partition_id &&
                                   row.first.executor_id == self &&
                                   row.first.owner_epoch == assignment.epoch;
                        });
                    if (job != jobs.end()) {
                        RunSnapshotJob(assignment, job->first, job->second,
                                       state, now);
                    }
                }
                if (adopting) {
                    InstallAdoption(assignment, state);
                }
            }
            // If the scan observed a newer assignment snapshot, let the
            // next pass retire replicas against that snapshot.
            if (!warm_adoptions || adoption_generation == scan_generation) {
                for (auto it = replicas.begin(); it != replicas.end();) {
                    if (active.count(it->first)) {
                        ++it;
                        continue;
                    }
                    ClearSnapshotReplayGap(it->first, it->second);
                    it = replicas.erase(it);
                }
            }
            if (store) {
                const auto degraded = std::count_if(
                    replicas.begin(), replicas.end(), [](const auto& item) {
                        return item.second.snapshot_degraded;
                    });
                HAMetricManager::instance().update_submaster_runtime(
                    [&](auto& metrics) {
                        metrics.snapshot_degraded_partitions = degraded;
                    });
            }
            std::unique_lock<std::mutex> lock(mutex_);
            cv_.wait_for(lock, std::chrono::milliseconds(500), [&] {
                return stop_.load() ||
                       (warm_adoptions &&
                        controller_->GetCachedAssignmentGeneration() !=
                            adoption_generation);
            });
        }
        HAMetricManager::instance().update_submaster_runtime(
            [](auto& metrics) { metrics.snapshot_degraded_partitions = 0; });
    }

    const HABackendSpec& spec_;
    const MasterServiceSupervisorConfig& config_;
    cvm::CvmController* controller_;
    std::chrono::steady_clock::time_point next_replay_activity_;
    std::atomic<bool> stop_{false};
    std::mutex mutex_;
    std::condition_variable cv_;
    std::thread thread_;
    std::mutex service_mutex_;
    WrappedMasterService* service_{nullptr};
};

int RunSupervisorLoop(const HABackendSpec& spec,
                      const MasterServiceSupervisorConfig& config,
                      MasterAdminServer& admin_server,
                      std::unique_ptr<StandbyController> standby_controller,
                      const std::function<bool()>& shutdown_requested) {
                          // ── Metrics reporter (writes master capacity/usage
                          // to HA backend) ──
                          MasterMetricsReporter::Config reporter_config;
                          reporter_config.enabled =
                              config.enable_metrics_report_to_backend;
                          reporter_config.report_interval_sec =
                              config.metrics_report_interval_sec;
                          reporter_config.lease_ttl_sec =
                              config.metrics_report_lease_ttl_sec;
                          reporter_config.master_id =
                              UuidToString(generate_uuid());
                          reporter_config.local_hostname =
                              config.local_hostname;
                          reporter_config.cluster_namespace = config.cluster_id;
                          reporter_config.ha_backend_connstring =
                              ResolveHABackendConnstring(config);
                          MasterMetricsReporter metrics_reporter(
                              reporter_config);

                          auto label_reconciler =
                              MakeLeaderLabelReconciler(config);
                          label_reconciler.SetLeader(false);
                          SetRuntimeState(admin_server,
                                          MasterRuntimeState::kStarting);
                          std::atomic<bool> accept_standby_runtime_updates{
                              false};
                          standby_controller->SetStandbyRuntimeStateCallback(
                              [&](MasterRuntimeState state) {
                                  if (!accept_standby_runtime_updates.load(
                                          std::memory_order_acquire)) {
                                      return;
                                  }
                                  SetRuntimeState(admin_server, state);
                              });

                          // Every supervisor-selected shutdown ends here
                          // without unwinding. Returning would destroy the
                          // per-iteration coordinator, and the etcd
                          // coordinator's destructor revokes a held lease.
                          auto shutdown_exit =
                              [&](std::string_view phase,
                                  const ShutdownLease& lease) -> int {
                              LOG(INFO)
                                  << "Shutdown requested, finishing from phase="
                                  << phase;
                              admin_server.Stop();
                              accept_standby_runtime_updates.store(
                                  false, std::memory_order_release);
                              standby_controller->StopStandby();
                              ExitAfterShutdown(FinishShutdown(lease));
                          };
                          // Result of the ordinary release that ended the
                          // previous term, for a request observed before the
                          // next standby check.
                          std::optional<ErrorCode> released_last_term;

                          if (ShutdownObserved(shutdown_requested)) {
                              return shutdown_exit("starting", ShutdownLease{});
                          }
                          // ── CVM membership (quota coordination) ──
                          // The CvmController owns the etcd lease, master
                          // registration, view snapshot aggregation and the
                          // membership loop that decides this node's role
                          // (primary vs standby) via first-come-first-served
                          // ranking. It lives here (supervisor layer) so
                          // membership keeps running whether or not this node
                          // is currently serving; MasterService only publishes
                          // slot ownership. NOTE: the coordinator is declared
                          // before the controller so it is destroyed after it —
                          // the controller's Stop() joins the membership
                          // thread, guaranteeing no OnRoleChanged callback is
                          // in flight when the coordinator is torn down.
                          CvmMembershipCoordinator cvm_membership_coordinator;
                          std::unique_ptr<PartitionSnapshotRpcServer> snapshot_rpc_server;
                          std::unique_ptr<cvm::CvmController> cvm_controller;
                          const bool cvm_required =
                              config.ha_mode == "submaster";
                          if (cvm_required &&
                              (spec.type != HABackendType::ETCD ||
                               !config.enable_oplog ||
                               config.local_hostname.empty() ||
                               config.cluster_id.empty())) {
                              LOG(ERROR)
                                  << "Invalid submaster HA configuration: "
                                     "etcd HA and enable_oplog=true are "
                                     "required";
                              return -1;
                          }
                          watchdog::HealthSocket health_socket;
                          if (cvm_required && !health_socket.Start()) {
                              LOG(ERROR) << "Failed to bind SubMaster health socket";
                              return -1;
                          }
                          if (cvm_required) {
                              if (!config.enable_oplog_snapshot) {
                                  LOG(WARNING)
                                      << "Submaster HA snapshots are disabled. "
                                         "Recovery uses OpLog and local "
                                         "checkpoints";
                              }
                              ErrorCode connect_err =
                                  EtcdHelper::ConnectToEtcdStoreClient(
                                      ResolveHABackendConnstring(config));
                              if (connect_err != ErrorCode::OK) {
                                  LOG(WARNING) << "CVM membership disabled: "
                                                  "failed to connect etcd: "
                                               << connect_err;
                              } else {
                                  cvm::CvmController::Config cc_config;
                                  cc_config.cluster_namespace =
                                      config.cluster_id;
                                  cc_config.master_id = config.local_hostname;
                                  cc_config.address = config.local_hostname;
                                  snapshot_rpc_server = StartPartitionSnapshotRpc(
                                      config, cc_config.snapshot_rpc_port);
                                  // Ownership is established by CVM
                                  // assignments.
                                  cc_config.role = cvm::MasterRole::kStandby;
                                  cc_config.http_port = config.cvm_http_port;
                                  cc_config.http_host = config.cvm_http_host;
                                  if (const char* zone =
                                          std::getenv("MOONCAKE_AZ")) {
                                      cc_config.availability_zone = zone;
                                  }
                                  cc_config.enable_snapshots =
                                      config.enable_oplog &&
                                      config.enable_oplog_snapshot;
                                  cc_config.enable_partition_oplog =
                                      config.enable_oplog;
                                  cc_config.standby_copies =
                                      config.submaster_standby_copies;
                                  cc_config.standby_max_lag_batches =
                                      config.submaster_standby_max_lag_batches;
                                  cc_config.replay_worker_stall_timeout =
                                      ReplayWorkerStallTimeout(
                                          cc_config.replay_worker_stall_timeout);
                                  cc_config.snapshot_interval_seconds =
                                      config.snapshot_interval_seconds;
                                  cc_config.etcd_backend_quota_bytes =
                                      config.submaster_etcd_backend_quota_bytes;
                                  cvm_controller =
                                      std::make_unique<cvm::CvmController>(
                                          std::move(cc_config));
                                  cvm_controller->SetDelegate(
                                      &cvm_membership_coordinator);
                                  ErrorCode cc_err = cvm_controller->Start();
                                  if (cc_err != ErrorCode::OK) {
                                      LOG(WARNING)
                                          << "Failed to start CvmController: "
                                          << cc_err;
                                      cvm_controller.reset();
                                  } else {
                                      LOG(INFO)
                                          << "Started supervisor-owned "
                                             "CvmController: master_id="
                                          << config.local_hostname
                                          << ", cluster_namespace="
                                          << config.cluster_id << ", lease_id="
                                          << cvm_controller->GetLeaseId();
                                  }
                              }
                          }

                          // 环互备双角色回放运行时（互备 1.3.2）：serve phase
                          // 内跟随被指派 partition 的流。声明序在 cvm_controller
                          // 之后 → 析构先于它（裸指针 安全）；开关 OFF / 无 CVM
                          // 时 Start/Stop 均为 no-op。
                          if (cvm_required && !cvm_controller) {
                              LOG(ERROR) << "CVM mode requires a running CVM "
                                            "controller; refusing single-leader "
                                            "fallback";
                              return -1;
                          }

                          PartitionStandbyRuntime partition_standby_runtime(
                              spec, config, cvm_controller.get());

                          // standby 覆盖率 provider 的共享生命周期状态：metric
                          // 线程（拷贝的 provider 闭包）与退出路径（guard
                          // 析构）经互斥互达——provider 要么 先于 guard 完成
                          // live etcd 调用，要么看到 alive=false 直接返回
                          // unavailable，消除 cvm_controller
                          // 悬垂窗口（admin_server 生命周期
                          // 长于本函数作用域，RunSupervisorLoop 不调用其
                          // Stop）。
                          struct StandbyCoverageSharedState {
                              std::mutex mutex;
                              bool alive = false;
                              cvm::CvmController* controller = nullptr;
                          };
                          std::shared_ptr<StandbyCoverageSharedState>
                              coverage_state;
                          if (cvm_controller) {
                              coverage_state = std::make_shared<
                                  StandbyCoverageSharedState>();
                              coverage_state->controller = cvm_controller.get();
                              coverage_state->alive = true;
                              const auto state_ptr = coverage_state;
                              // P2-7-C（§16.18.2 满配缺口可观测化）：admin
                              // metrics 线程按
                              // kMetricReportIntervalSeconds（10s）低频拉取，不走心跳路径。
                              admin_server.SetStandbyCoverageProvider(
                                  [state_ptr]() -> std::string {
                                      std::lock_guard<std::mutex> lock(
                                          state_ptr->mutex);
                                      if (!state_ptr->alive ||
                                          !state_ptr->controller) {
                                          return "unavailable";
                                      }
                                      return state_ptr->controller
                                          ->GetStandbyCoverageSummary();
                                  });
                          }
                          // RAII guard 声明于 cvm_controller 与 coverage_state
                          // 之后 → 析构先于 二者：任意 return 路径都先摘
                          // provider、置 alive=false，再销毁 controller，杜绝
                          // metric 线程在 controller 析构期间/之后解引用。
                          struct StandbyCoverageProviderGuard {
                              MasterAdminServer& admin;
                              std::shared_ptr<StandbyCoverageSharedState> state;
                              ~StandbyCoverageProviderGuard() {
                                  if (state) {
                                      {
                                          std::lock_guard<std::mutex> lock(
                                              state->mutex);
                                          state->alive = false;
                                          state->controller = nullptr;
                                      }
                                      admin.SetStandbyCoverageProvider(nullptr);
                                  }
                              }
                          } standby_coverage_guard{admin_server,
                                                   coverage_state};

                          partition_standby_runtime.Start();
                          EnterStandbyMode(admin_server, *standby_controller,
                                           accept_standby_runtime_updates,
                                           std::nullopt, cvm_controller);

                          while (true) {
                              if (ShutdownObserved(shutdown_requested)) {
                                  return shutdown_exit(
                                      "standby",
                                      ShutdownLease{.prior_release =
                                                        released_last_term});
                              }
                              released_last_term.reset();

                              // ── CVM mode (multi-submaster / CVM 名额协调)：
                              // CVM 的角色决定取代下方的主选举路径（角色
                              // 决定优先于 leadership lease，生产部署即此
                              // 模式）。非 CVM（cvm_controller 为空）回落到
                              // main 的单主选举 + 任期 serve。
                              if (cvm_controller) {
                                  const cvm::MasterRole target_role =
                                      cvm_controller->GetCurrentRole();
                                  if (target_role !=
                                      cvm::MasterRole::kPrimary) {
                                      // ── Standby (kStandby): keep
                                      // replicating, wait for promotion ──
                                      EnterStandbyMode(
                                          admin_server,
                                          *standby_controller,
                                          accept_standby_runtime_updates,
                                          std::nullopt, cvm_controller);
                                      cvm_membership_coordinator
                                          .WaitForRoleOrMembershipChange();
                                      continue;
                                  }

                                  accept_standby_runtime_updates.store(
                                      false, std::memory_order_release);

                                  LOG(INFO) << "Starting serve phase (CVM "
                                               "role=kPrimary)...";
                                  coro_rpc::coro_rpc_server server(
                                      config.rpc_thread_num, config.rpc_port,
                                      config.rpc_address,
                                      config.rpc_conn_timeout,
                                      config.rpc_enable_tcp_no_delay);
                                  if (RpcProtocolConfig::FromEnvironment()
                                          .use_rdma) {
#ifdef YLT_ENABLE_IBV
                                      server.init_ibv();
#else
                                      LOG(WARNING)
                                          << "RDMA RPC is disabled at "
                                             "compile time; using TCP RPC";
#endif
                                  }

                                  const ViewVersionId view_version =
                                      0;  // 无持久化 kv_view 版本。
                                  mooncake::WrappedMasterServiceConfig
                                      wrapped_config(config, view_version);
                                  // In HA serving-primary mode, snapshot
                                  // bootstrap belongs to standby. The new
                                  // primary must restore from PromotionContext
                                  // only.
                                  wrapped_config.enable_snapshot_restore =
                                      false;
                                  // The writer callback captures this gate;
                                  // the service and writer are destroyed first.
                                  detail::ServingStateGate serving_state;
                                  auto wrapped_master_service =
                                      std::make_shared<WrappedMasterService>(
                                          wrapped_config,
                                          config.http_metadata_server,
                                          config.http_metadata_remote_url);
                                  wrapped_master_service->SetBatchOpLogTerminalCallback(
                                      [&](const OrderedOpLogWriterTerminalState& state) {
                                          serving_state.RequestShutdown([&]() {
                                              LOG(ERROR) << "CVM OpLog writer terminal: "
                                                         << toString(state.error);
                                              DeactivateServingState(admin_server,
                                                                     label_reconciler);
                                              SetRuntimeState(admin_server,
                                                              MasterRuntimeState::kStandby);
                                              server.stop();
                                          });
                                      });

                                  // Inject the supervisor-owned CvmController
                                  // lease so the slot/segment ownership records
                                  // share this master's registration lifecycle.
                                  if (cvm_controller) {
                                      wrapped_master_service->SetCvmLeaseId(
                                          cvm_controller->GetLeaseId());
                                      // partition assignments
                                      // 缓存读取（§16.15.5）：slot
                                      // 归属解析走缓存优先
                                      // （miss 回退环推导），supervisor 与
                                      // service 同进程直连。
                                      wrapped_master_service->SetCvmController(
                                          cvm_controller.get());
                                  }

                                  // vsegment auto-plan
                                  // 发布侧重试策略（--vsegment_auto_plan flags
                                  // 经 MasterServiceSupervisorConfig
                                  // 传入）：serve phase 前注入一次，
                                  // 供心跳/mount
                                  // 触发点在配额快照缺失期间节流重试发布（修复
                                  // submaster 先于 client 启动时一次性
                                  // bootstrap 永久失败的死锁）。
                                  if (config.vsegment_auto_plan &&
                                      config.vsegment_auto_plan_member_count !=
                                          0) {
                                      vsegment::VSegmentUserPolicy policy;
                                      policy.member_count =
                                          config
                                              .vsegment_auto_plan_member_count;
                                      policy.stripe_size =
                                          config.vsegment_auto_plan_stripe_size;
                                      policy.member_extent_size =
                                          config
                                              .vsegment_auto_plan_member_extent_size;
                                      policy.reserved_ratio =
                                          config
                                              .vsegment_auto_plan_reserved_ratio;
                                      policy.initial_vsegment_count =
                                          config
                                              .vsegment_auto_plan_initial_count;
                                      wrapped_master_service
                                          ->SetVSegmentAutoPlanPolicy(policy);
                                  }

                                  auto self_recovered =
                                      wrapped_master_service
                                          ->TrySelfRecoverFromOpLog();
                                  while (!self_recovered &&
                                         !ShutdownObserved(shutdown_requested) &&
                                         cvm_controller->GetCurrentRole() ==
                                             cvm::MasterRole::kPrimary) {
                                      LOG_EVERY_N(WARNING, 5)
                                          << "event=partition_startup_recovery_pending error="
                                          << toString(self_recovered.error());
                                      std::this_thread::sleep_for(kSupervisorRetryInterval);
                                      if (!ShutdownObserved(shutdown_requested) &&
                                          cvm_controller->GetCurrentRole() ==
                                              cvm::MasterRole::kPrimary) {
                                          self_recovered = wrapped_master_service
                                              ->TrySelfRecoverFromOpLog();
                                      }
                                  }
                                  if (ShutdownObserved(shutdown_requested)) {
                                      return shutdown_exit("cvm_recovery", ShutdownLease{});
                                  }
                                  if (!self_recovered ||
                                      cvm_controller->GetCurrentRole() !=
                                      cvm::MasterRole::kPrimary) {
                                      continue;
                                  }
                                  if (!*self_recovered) {
                                      auto empty_restore =
                                          wrapped_master_service
                                              ->RestoreFromStandby({}, 0, {});
                                      if (!empty_restore) {
                                          LOG(ERROR)
                                              << "Empty startup restore "
                                                 "failed: "
                                              << toString(
                                                     empty_restore.error());
                                          return -1;
                                      }
                                  }

                                  // Same serving-exit order as the
                                  // single-leader term: drain the handler
                                  // workers first, then the CVM runtimes, the
                                  // OpLog writer, the serving state and finally
                                  // the HTTP metadata cleanup. Every step is a
                                  // no-op on a resource that was never started
                                  // or is already stopped.
                                  std::unique_ptr<RpcWorkerPool> worker_pool;
                                  auto stop_serve_resources = [&]() {
                                      worker_pool.reset();
                                      partition_standby_runtime
                                          .SetWrappedMasterService(nullptr);
                                      metrics_reporter.Stop();
                                      metrics_reporter.SetRole("standby");
                                      wrapped_master_service
                                          ->StopPartitionOwnerHeartbeat();
                                      wrapped_master_service
                                          ->StopInterMasterRpc();
                                      wrapped_master_service
                                          ->StopBatchOpLogWriter();
                                      cvm_membership_coordinator
                                          .SetServeStopSignal(nullptr);
                                      DeactivateServingState(admin_server,
                                                             label_reconciler);
                                      wrapped_master_service
                                          ->StopHttpMetadataCleanup();
                                  };

                                  const char* health_socket_path =
                                      std::getenv("MOONCAKE_SUBMASTER_HEALTH_SOCKET");
                                  worker_pool = std::make_unique<RpcWorkerPool>(
                                      config.handler_worker_thread_num != 0
                                          ? config.handler_worker_thread_num
                                          : config.rpc_thread_num,
                                      cvm_required && health_socket_path &&
                                          *health_socket_path);
                                  worker_pool->PublishWatchdogProbe();
                                  mooncake::RegisterRpcService(
                                      server, *wrapped_master_service,
                                      worker_pool.get());
                                  ServingShutdownTrigger shutdown_trigger(
                                      shutdown_requested, [&]() {
                                          serving_state.RequestShutdown([&]() {
                                              server.stop();
                                          });
                                      });
                                  std::optional<async_simple::Future<coro_rpc::err_code>> ec;
                                  serving_state.RunIfActive([&]() {
                                      if (!ShutdownObserved(shutdown_requested)) {
                                          ec.emplace(server.async_start());
                                      }
                                  });
                                  if (!ec) {
                                      // Shutdown, or a terminal OpLog writer,
                                      // closed the gate before the listener
                                      // started.
                                      shutdown_trigger.Stop();
                                      stop_serve_resources();
                                      if (ShutdownObserved(
                                              shutdown_requested)) {
                                          return shutdown_exit(
                                              "cvm_serve_start",
                                              ShutdownLease{});
                                      }
                                      EnterStandbyMode(
                                          admin_server, *standby_controller,
                                          accept_standby_runtime_updates,
                                          std::nullopt, cvm_controller);
                                      continue;
                                  }
                                  if (ec->hasResult()) {
                                      const coro_rpc::err_code& start_err =
                                          ec->result().value();
                                      LOG(ERROR)
                                          << "Failed to start master service: "
                                             "code="
                                          << start_err.val() << ", reason="
                                          << std::string(
                                                 start_err.message());
                                      shutdown_trigger.Stop();
                                      stop_serve_resources();
                                      if (ShutdownObserved(
                                              shutdown_requested)) {
                                          return shutdown_exit(
                                              "cvm_serve_start_failure",
                                              ShutdownLease{});
                                      }
                                      EnterStandbyMode(
                                          admin_server,
                                          *standby_controller,
                                          accept_standby_runtime_updates,
                                          std::nullopt, cvm_controller);
                                      return -1;
                                  }

                                  // Lightweight demotion signal: only stops
                                  // the coro_rpc server so the blocking get()
                                  // below unblocks; the main loop then
                                  // performs the full downgrade sequence
                                  // serially.
                                  cvm_membership_coordinator
                                      .SetServeStopSignal([&]() {
                                          serving_state.RequestShutdown([&]() {
                                              LOG(INFO) << "CVM quota demotion: stopping server";
                                              server.stop();
                                          });
                                      });

                                  // A demotion may have been decided while the
                                  // server was starting up (before the stop
                                  // signal was installed). If our role is no
                                  // longer primary, stop the server now so the
                                  // get() below returns promptly instead of
                                  // blocking forever.
                                  const bool demoted_during_startup =
                                      cvm_controller->GetCurrentRole() ==
                                      cvm::MasterRole::kStandby;

                                  const bool activated =
                                      !demoted_during_startup &&
                                      serving_state.RunIfActive([&]() {
                                          if (!ShutdownObserved(shutdown_requested) &&
                                              cvm_controller->GetCurrentRole() ==
                                                  cvm::MasterRole::kPrimary) {
                                              ActivateServingState(
                                                  admin_server,
                                                  wrapped_master_service,
                                                  label_reconciler);
                                          }
                                      }) &&
                                      !ShutdownObserved(shutdown_requested) &&
                                      cvm_controller->GetCurrentRole() ==
                                          cvm::MasterRole::kPrimary;
                                  if (activated) {
                                      metrics_reporter.SetRole("primary");
                                      metrics_reporter.Start();
                                      if (wrapped_master_service
                                              ->StartPartitionOwnerHeartbeat() !=
                                          ErrorCode::OK) {
                                          LOG(WARNING) << "Failed to start "
                                                          "PartitionOwnerHeartb"
                                                          "eat during "
                                                          "serve phase";
                                      }
                                      // Inter-master RPC channel: etcd-driven
                                      // peer discovery + cached peer
                                      // connections for the CVM
                                      // multi-submaster coordination
                                      // (handshake now, allocation forwarding
                                      // later).
                                      if (wrapped_master_service
                                              ->StartInterMasterRpc() !=
                                          ErrorCode::OK) {
                                          LOG(WARNING)
                                              << "Failed to start "
                                                 "InterMasterRpcClient during "
                                                 "serve phase";
                                      }
                                      // 环互备双角色回放（互备 1.3.2）：
                                      // serve 就绪后开始跟随被指派的 partition 流
                                      // （开关 OFF / 无 CVM 时内部 no-op）。
                                      // 互备 1.4：注入当前 serve 实例供领养
                                      // 编排物化调用（Start 前注入；Stop 后
                                      // 在降级序列清空）。
                                      partition_standby_runtime
                                          .SetWrappedMasterService(
                                              wrapped_master_service.get());
                                      partition_standby_runtime.Start();
                                  } else {
                                      LOG(INFO)
                                          << "Demoted during serve startup; "
                                             "stopping server";
                                      server.stop();
                                  }

                                  auto server_err = std::move(*ec).get();
                                  shutdown_trigger.Stop();
                                  LOG(INFO) << "Master service stopped: "
                                            << server_err;

                                  // ── Downgrade sequence (kPrimary → kStandby)
                                  // ── 先停 handler workers 与环跟随（join 线程
                                  // +
                                  // StopStandby），保证降级到待命池模式时同一时刻
                                  // 只有一条跟随路径活跃，再按社区顺序停 OpLog
                                  // writer、serving 状态和 HTTP 元数据清理。
                                  stop_serve_resources();
                                  if (ShutdownObserved(shutdown_requested)) {
                                      return shutdown_exit("cvm_serving",
                                                           ShutdownLease{});
                                  }
                                  EnterStandbyMode(
                                      admin_server, *standby_controller,
                                      accept_standby_runtime_updates,
                                      std::nullopt, cvm_controller);
                                  continue;
                              }


                              auto coordinator = CreateLeaderCoordinator(spec);
                              if (!coordinator) {
                                  if (HandleSupervisorError(
                                          "create leader coordinator",
                                          coordinator.error(), spec.type)) {
                                      return -1;
                                  }
                                  continue;
                              }

                              auto& leader_coordinator = *coordinator.value();
                              std::optional<LeadershipSession>
                                  leadership_session;

                              while (!leadership_session.has_value()) {
                                  if (ShutdownObserved(shutdown_requested)) {
                                      return shutdown_exit("candidate",
                                                           ShutdownLease{});
                                  }
                                  SetRuntimeState(
                                      admin_server,
                                      MasterRuntimeState::kCandidate);

                                  auto current_view =
                                      leader_coordinator.ReadCurrentView();
                                  if (ShutdownObserved(shutdown_requested)) {
                                      return shutdown_exit("candidate",
                                                           ShutdownLease{});
                                  }
                                  if (!current_view) {
                                      EnterStandbyMode(
                                          admin_server, *standby_controller,
                                          accept_standby_runtime_updates,
                                          std::nullopt);
                                      if (HandleSupervisorError(
                                              "read current leader view",
                                              current_view.error(),
                                              spec.type)) {
                                          return -1;
                                      }
                                      break;
                                  }

                                  UpdateObservedLeader(admin_server,
                                                       *standby_controller,
                                                       current_view.value());
                                  if (!current_view.value().has_value()) {
                                      if (ShutdownObserved(
                                              shutdown_requested)) {
                                          return shutdown_exit("candidate",
                                                               ShutdownLease{});
                                      }
                                      auto acquire =
                                          leader_coordinator
                                              .TryAcquireLeadership(
                                                  config.local_hostname);
                                      if (!acquire) {
                                          if (ShutdownObserved(
                                                  shutdown_requested)) {
                                              return shutdown_exit(
                                                  "candidate", ShutdownLease{});
                                          }
                                          EnterStandbyMode(
                                              admin_server, *standby_controller,
                                              accept_standby_runtime_updates,
                                              std::nullopt,
                                              cvm_controller);
                                          if (HandleSupervisorError(
                                                  "acquire leadership",
                                                  acquire.error(), spec.type)) {
                                              return -1;
                                          }
                                          break;
                                      }

                                      if (acquire->observed_view.has_value()) {
                                          UpdateObservedLeader(
                                              admin_server,
                                              *standby_controller,
                                              acquire->observed_view);
                                      }

                                      if (acquire->status ==
                                              AcquireLeadershipStatus::
                                                  ACQUIRED &&
                                          acquire->session.has_value()) {
                                          leadership_session =
                                              *acquire->session;
                                          admin_server.SetObservedLeader(
                                              leadership_session->view);
                                          break;
                                      }

                                  if (ShutdownObserved(shutdown_requested)) {
                                      return shutdown_exit("candidate",
                                                           ShutdownLease{});
                                  }
                                  EnterStandbyMode(
                                      admin_server, *standby_controller,
                                      accept_standby_runtime_updates,
                                      acquire->observed_view);
                                  std::optional<ViewVersionId>
                                      observed_version = std::nullopt;
                                  if (acquire->observed_view.has_value()) {
                                      observed_version =
                                          acquire->observed_view->view_version;
                                  }
                                  auto wait =
                                      leader_coordinator.WaitForViewChange(
                                          observed_version,
                                          kAcquireRetryInterval);
                                  if (!wait) {
                                      if (HandleSupervisorError(
                                              "wait for leader view change",
                                              wait.error(), spec.type)) {
                                          return -1;
                                      }
                                      break;
                                  }
                                  ApplyCurrentView(admin_server,
                                                   *standby_controller, *wait);
                                  continue;
                              }

                              EnterStandbyMode(admin_server,
                                               *standby_controller,
                                               accept_standby_runtime_updates,
                                               current_view.value());
                              const auto& known_view =
                                  current_view.value().value();
                              auto wait = leader_coordinator.WaitForViewChange(
                                  known_view.view_version,
                                  kAcquireRetryInterval);
                              if (!wait) {
                                  if (HandleSupervisorError(
                                          "wait for leader view change",
                                          wait.error(), spec.type)) {
                                      return -1;
                                  }
                                  break;
                              }
                              ApplyCurrentView(admin_server,
                                               *standby_controller, *wait);
                          }

                          if (!leadership_session.has_value()) {
                              continue;
                          }

                          ShutdownLease term_lease{
                              .session = &*leadership_session,
                              .coordinator = &leader_coordinator};
                          if (ShutdownObserved(shutdown_requested)) {
                              return shutdown_exit("acquired", term_lease);
                          }
                          // The ordinary release that ends a failed or lost
                          // term. A request observed before it skips the
                          // release; one observed after it keeps the result, so
                          // shutdown neither repeats it nor reports no lease.
                          auto release_term =
                              [&](std::string_view phase) -> ErrorCode {
                              if (ShutdownObserved(shutdown_requested)) {
                                  shutdown_exit(
                                      phase, term_lease);  // Does not return.
                              }
                              const ErrorCode err =
                                  leader_coordinator.ReleaseLeadership(
                                      *leadership_session);
                              term_lease = ShutdownLease{.prior_release = err};
                              released_last_term = err;
                              TestFailPoint::Wait(
                                  "supervisor_after_term_release");
                              if (ShutdownObserved(shutdown_requested)) {
                                  shutdown_exit(
                                      phase, term_lease);  // Does not return.
                              }
                              return err;
                          };

                          // Start the lease keepalive before catch-up. The
                          // grant happens in TryAcquireLeadership, but etcd
                          // KeepAlive previously started only in the warmup
                          // phase, so a large Oplog replay expired the lease
                          // first.
                          LeadershipRenewalGuard renewal(leader_coordinator,
                                                         *leadership_session);
                          term_lease.renewal = &renewal;

                          auto claim_error = ClaimProducerViewForServing(
                              spec, config,
                              leadership_session->view.view_version);
                          if (ShutdownObserved(shutdown_requested)) {
                              return shutdown_exit("claim", term_lease);
                          }
                          if (claim_error != ErrorCode::OK) {
                              EnterStandbyMode(admin_server,
                                               *standby_controller,
                                               accept_standby_runtime_updates,
                                               leadership_session->view);
                              if (HandleLeadershipPhaseError(
                                      "producer view claim failure",
                                      "claim producer view",
                                      release_term("claim"), claim_error,
                                      spec.type)) {
                                  return -1;
                              }
                              continue;
                          }

                          accept_standby_runtime_updates.store(
                                  false, std::memory_order_release);
                              auto promotion_ctx =
                                  standby_controller->PromoteStandbyAndExport();
                              if (ShutdownObserved(shutdown_requested)) {
                                  return shutdown_exit("promotion", term_lease);
                              }
                              if (!promotion_ctx) {
                                  EnterStandbyMode(
                                      admin_server, *standby_controller,
                                      accept_standby_runtime_updates,
                                      leadership_session->view);
                                  if (HandleLeadershipPhaseError(
                                          "standby promotion failure",
                                          "promote standby for serve",
                                          release_term("promotion"),
                                          promotion_ctx.error(), spec.type)) {
                                      return -1;
                                  }
                                  continue;
                              }

                              auto return_to_standby = [&](const std::optional<
                                                           MasterView>&
                                                               leader_view) {
                                  if (ShutdownObserved(shutdown_requested)) {
                                      shutdown_exit(
                                          "standby_reentry",
                                          term_lease);  // Does not return.
                                  }
                                  if (promotion_ctx->metadata_store &&
                                      promotion_ctx->applied_cursor.last_seq !=
                                          0) {
                                      const uint64_t applied_seq =
                                          promotion_ctx->applied_cursor
                                              .last_seq;
                                      auto restore_err =
                                          standby_controller
                                              ->RestorePromotionBaseline(
                                                  std::move(*promotion_ctx));
                                      if (restore_err != ErrorCode::OK) {
                                          LOG(ERROR) << "Failed to preserve "
                                                        "catch-up cursor seq="
                                                     << applied_seq << ": "
                                                     << toString(restore_err);
                                      } else {
                                          LOG(INFO)
                                              << "Preserved catch-up cursor "
                                                 "for retry, "
                                              << "applied_seq=" << applied_seq;
                                      }
                                  }
                                  EnterStandbyMode(
                                      admin_server, *standby_controller,
                                      accept_standby_runtime_updates,
                                      leader_view);
                              };

                              if (renewal.Lost()) {
                                  LOG(WARNING)
                                      << "Leadership expired during oplog "
                                         "catch-up, "
                                      << "applied_seq="
                                      << promotion_ctx->applied_cursor.last_seq;
                                  return_to_standby(std::nullopt);
                                  LogLeadershipReleaseWarning(
                                      "catch-up lease loss",
                                      release_term("catch_up_loss"));
                                  admin_server.SetObservedLeader(std::nullopt);
                                  continue;
                              }

                              LOG(INFO) << "Entering warmup phase...";
                              SetRuntimeState(
                                  admin_server,
                                  MasterRuntimeState::kLeaderWarmup);
                              auto warmup_result = WarmupLeadership(
                                  leader_coordinator, *leadership_session,
                                  shutdown_requested);
                              if (ShutdownObserved(shutdown_requested)) {
                                  return shutdown_exit("warmup", term_lease);
                              }
                              if (!warmup_result) {
                                  return_to_standby(leadership_session->view);
                                  if (HandleLeadershipPhaseError(
                                          "renewal startup failure",
                                          "start leadership renewal",
                                          release_term("warmup"),
                                          warmup_result.error(), spec.type)) {
                                      return -1;
                                  }
                                  continue;
                              }
                              if (!warmup_result.value()) {
                                  return_to_standby(std::nullopt);
                                  LogLeadershipReleaseWarning(
                                      "warmup expiration",
                                      release_term("warmup_expiry"));
                                  LOG(WARNING) << "Leadership expired during "
                                                  "warmup phase";
                                  admin_server.SetObservedLeader(std::nullopt);
                                  continue;
                              }

                              LOG(INFO) << "Starting serve phase...";
                              coro_rpc::coro_rpc_server server(
                                  config.rpc_thread_num, config.rpc_port,
                                  config.rpc_address, config.rpc_conn_timeout,
                                  config.rpc_enable_tcp_no_delay);
                              if (RpcProtocolConfig::FromEnvironment()
                                      .use_rdma) {
#ifdef YLT_ENABLE_IBV
                                  server.init_ibv();
#else
                                  LOG(WARNING) << "RDMA RPC is disabled at "
                                                  "compile time; using TCP RPC";
#endif
                              }

                              mooncake::WrappedMasterServiceConfig
                                  wrapped_config(
                                      config,
                                      leadership_session->view.view_version);
                              // The serving primary handles
                              // heartbeats/unmounts, so forward the metadata
                              // cleanup config here like the non-HA path does.
                              // Keep the gate alive until after the service is
                              // destroyed because the OpLog writer owned by the
                              // service invokes a callback that uses it.
                              detail::ServingStateGate serving_state;
                              auto wrapped_master_service =
                                  std::make_shared<WrappedMasterService>(
                                      wrapped_config,
                                      config.http_metadata_server,
                                      config.http_metadata_remote_url);
                              // Runs the term's handlers once they are
                              // registered. It drains before the service goes,
                              // so release the service through release_service.
                              std::unique_ptr<RpcWorkerPool> worker_pool;
                              // Stops the term's resources that exist, in the
                              // serving-exit order, and keeps the service, the
                              // index and the gate alive through the exit. Each
                              // step is a no-op on a resource not yet created
                              // or already stopped.
                              auto stop_term_resources =
                                  [&](std::unique_ptr<LeadershipMonitorHandle>&
                                          monitor) {
                                      worker_pool.reset();
                                      StopLeadershipMonitor(monitor);
                                      wrapped_master_service
                                          ->StopBatchOpLogWriter();
                                      DeactivateServingState(admin_server,
                                                             label_reconciler);
                                      // Local cleanup requests finish or time
                                      // out before the lease release; a server
                                      // that accepted a request whose reply was
                                      // lost may still apply it afterwards.
                                      wrapped_master_service
                                          ->StopHttpMetadataCleanup();
                                      LOG(INFO) << "Shutdown stopped the "
                                                   "term's workers, monitor "
                                                   "and OpLog writer";
                                  };
                              auto release_service = [&]() {
                                  if (ShutdownObserved(shutdown_requested)) {
                                      std::unique_ptr<LeadershipMonitorHandle>
                                          no_monitor;
                                      stop_term_resources(no_monitor);
                                      shutdown_exit(
                                          "service_release",
                                          term_lease);  // Does not return.
                                  }
                                  worker_pool.reset();
                                  wrapped_master_service.reset();
                              };
                              wrapped_master_service
                                  ->SetBatchOpLogTerminalCallback(
                                      [&](const OrderedOpLogWriterTerminalState&
                                              state) {
                                          serving_state.RequestShutdown([&]() {
                                              LOG(ERROR)
                                                  << "Batch OpLog writer "
                                                     "terminal: "
                                                  << toString(state.error);
                                              DeactivateServingState(
                                                  admin_server,
                                                  label_reconciler);
                                              SetRuntimeState(
                                                  admin_server,
                                                  MasterRuntimeState::kStandby);
                                              server.stop();
                                          });
                                      });

                              // Restore is the serving gate: do not register or
                              // expose a candidate service until the complete
                              // promotion context has been applied. Keep the
                              // handoff until serving is established so restore
                              // failure or a later lease loss can still resume
                              // from the applied cursor.
                              SetRuntimeState(admin_server,
                                              MasterRuntimeState::kRecovering);
                              // This review unit can replay and snapshot
                              // obligations but cannot yet resume their Master
                              // lifecycle. Never serve after dropping that
                              // state.
                              auto restore_result =
                                  promotion_ctx->HasObjectReplicaState()
                                      ? tl::expected<void, ErrorCode>(
                                            tl::unexpected(
                                                ErrorCode::NOT_SUPPORTED))
                                  : promotion_ctx->metadata_store
                                      ? wrapped_master_service
                                            ->RestoreFromBatchOpLogPromotion(
                                                *promotion_ctx->metadata_store,
                                                promotion_ctx->applied_cursor,
                                                promotion_ctx->segments,
                                                promotion_ctx->max_replica_id,
                                                static_cast<size_t>(
                                                    config
                                                        .snapshot_chunk_object_count),
                                                promotion_ctx->vsegment_partitions)
                                      : wrapped_master_service
                                            ->RestoreFromStandby(
                                                promotion_ctx->objects,
                                                promotion_ctx->applied_seq_id,
                                                promotion_ctx->segments,
                                                promotion_ctx->weight_metadata,
                                                promotion_ctx->vsegment_partitions);
                              if (ShutdownObserved(shutdown_requested)) {
                                  std::unique_ptr<LeadershipMonitorHandle>
                                      no_monitor;
                                  stop_term_resources(no_monitor);
                                  return shutdown_exit("restore", term_lease);
                              }
                              if (!restore_result) {
                                  LOG(ERROR)
                                      << "Standby restore failed: "
                                      << toString(restore_result.error());
                                  release_service();
                                  DeactivateServingState(admin_server,
                                                         label_reconciler);
                                  return_to_standby(leadership_session->view);
                                  SetRuntimeState(
                                      admin_server,
                                      MasterRuntimeState::kRecovering);
                                  if (HandleLeadershipPhaseError(
                                          "standby restore failure",
                                          "restore standby state",
                                          release_term("restore"),
                                          restore_result.error(), spec.type)) {
                                      return -1;
                                  }
                                  continue;
                              }

                              // Restore can outlast catch-up. Recheck the
                              // side-thread guard and renew once more before
                              // registering RPC or publishing a serving
                              // endpoint, otherwise a lease lost mid-restore
                              // keeps recovering.
                              if (renewal.Lost()) {
                                  LOG(WARNING)
                                      << "Leadership expired during restore, "
                                         "applied_seq="
                                      << promotion_ctx->applied_cursor.last_seq;
                                  release_service();
                                  DeactivateServingState(admin_server,
                                                         label_reconciler);
                                  return_to_standby(std::nullopt);
                                  LogLeadershipReleaseWarning(
                                      "restore lease loss",
                                      release_term("restore_loss"));
                                  admin_server.SetObservedLeader(std::nullopt);
                                  continue;
                              }

                              SetRuntimeState(
                                  admin_server,
                                  MasterRuntimeState::kLeaderWarmup);

                              auto serve_preflight =
                                  leader_coordinator.RenewLeadership(
                                      *leadership_session);
                              if (ShutdownObserved(shutdown_requested)) {
                                  std::unique_ptr<LeadershipMonitorHandle>
                                      no_monitor;
                                  stop_term_resources(no_monitor);
                                  return shutdown_exit("preflight", term_lease);
                              }
                              if (!serve_preflight) {
                                  release_service();
                                  DeactivateServingState(admin_server,
                                                         label_reconciler);
                                  return_to_standby(leadership_session->view);
                                  if (HandleLeadershipPhaseError(
                                          "serve preflight failure",
                                          "validate leadership before serving",
                                          release_term("preflight"),
                                          serve_preflight.error(), spec.type)) {
                                      return -1;
                                  }
                                  continue;
                              }
                              if (!serve_preflight.value()) {
                                  release_service();
                                  DeactivateServingState(admin_server,
                                                         label_reconciler);
                                  return_to_standby(std::nullopt);
                                  LogLeadershipReleaseWarning(
                                      "serve preflight expiration",
                                      release_term("preflight_expiry"));
                                  LOG(WARNING) << "Leadership expired before "
                                                  "entering serve phase";
                                  admin_server.SetObservedLeader(std::nullopt);
                                  continue;
                              }

                              worker_pool = std::make_unique<RpcWorkerPool>(
                                  config.handler_worker_thread_num != 0
                                      ? config.handler_worker_thread_num
                                      : config.rpc_thread_num);
                              mooncake::RegisterRpcService(
                                  server, *wrapped_master_service,
                                  worker_pool.get());

                              auto leadership_monitor =
                                  leader_coordinator.StartLeadershipMonitor(
                                      *leadership_session,
                                      [&server, &admin_server, &serving_state,
                                       &label_reconciler](auto reason) {
                                          serving_state.RequestShutdown([&]() {
                                              admin_server.SetServiceAvailable(
                                                  false);
                                              label_reconciler.SetLeader(false);
                                              SetRuntimeState(
                                                  admin_server,
                                                  MasterRuntimeState::kStandby);
                                              LOG(INFO)
                                                  << "Trying to stop server, "
                                                     "reason="
                                                  << LeadershipLossReasonToString(
                                                         reason);
                                              server.stop();
                                          });
                                      });
                              if (ShutdownObserved(shutdown_requested)) {
                                  std::unique_ptr<LeadershipMonitorHandle>
                                      started_monitor;
                                  if (leadership_monitor) {
                                      started_monitor =
                                          std::move(leadership_monitor.value());
                                  }
                                  stop_term_resources(started_monitor);
                                  return shutdown_exit("monitor_start",
                                                       term_lease);
                              }
                              if (!leadership_monitor) {
                                  release_service();
                                  DeactivateServingState(admin_server,
                                                         label_reconciler);
                                  return_to_standby(leadership_session->view);
                                  if (HandleLeadershipPhaseError(
                                          "serve monitor startup failure",
                                          "start leadership monitor",
                                          release_term("monitor_start"),
                                          leadership_monitor.error(),
                                          spec.type)) {
                                      return -1;
                                  }
                                  continue;
                              }
                              auto leadership_monitor_handle =
                                  std::move(leadership_monitor.value());

                              ServingShutdownTrigger shutdown_trigger(
                                  shutdown_requested, [&]() {
                                      serving_state.RequestShutdown([&]() {
                                          admin_server.SetServiceAvailable(
                                              false);
                                          label_reconciler.SetLeader(false);
                                          SetRuntimeState(
                                              admin_server,
                                              MasterRuntimeState::kStandby);
                                          LOG(INFO)
                                              << "Trying to stop server, "
                                                 "reason=shutdown requested";
                                          server.stop();
                                      });
                                  });

                              std::optional<
                                  async_simple::Future<coro_rpc::err_code>>
                                  ec;
                              TestFailPoint::Wait(
                                  "supervisor_before_serve_start");
                              serving_state.RunIfActive([&]() {
                                  if (!ShutdownObserved(shutdown_requested)) {
                                      ec.emplace(server.async_start());
                                  }
                              });
                              if (!ec.has_value()) {
                                  shutdown_trigger.Stop();
                                  if (ShutdownObserved(shutdown_requested)) {
                                      stop_term_resources(
                                          leadership_monitor_handle);
                                      return shutdown_exit("serve_start",
                                                           term_lease);
                                  }
                                  StopLeadershipMonitor(
                                      leadership_monitor_handle);
                                  release_service();
                                  DeactivateServingState(admin_server,
                                                         label_reconciler);
                                  return_to_standby(std::nullopt);
                                  LogLeadershipReleaseWarning(
                                      "serve startup cancellation",
                                      release_term("serve_start_cancel"));
                                  continue;
                              }
                              if (ec->hasResult()) {
                                  shutdown_trigger.Stop();
                                  LOG(ERROR)
                                      << "Failed to start master service: "
                                      << ec->result().value();
                                  if (ShutdownObserved(shutdown_requested)) {
                                      stop_term_resources(
                                          leadership_monitor_handle);
                                      return shutdown_exit(
                                          "serve_start_failure", term_lease);
                                  }
                                  StopLeadershipMonitor(
                                      leadership_monitor_handle);
                                  release_service();
                                  DeactivateServingState(admin_server,
                                                         label_reconciler);
                                  return_to_standby(leadership_session->view);
                                  auto err =
                                      release_term("serve_start_failure");
                                  if (err != ErrorCode::OK) {
                                      LOG(ERROR)
                                          << "Failed to release leadership: "
                                          << toString(err);
                                  }
                                  return -1;
                              }

                              ErrorCode publish_ready_err = ErrorCode::OK;
                              if (serving_state.IsActive() &&
                                  !ShutdownObserved(shutdown_requested)) {
                                  // The backend call can take several seconds.
                                  // Keep it outside the transition gate so
                                  // leadership loss can stop the listener
                                  // promptly.
                                  publish_ready_err =
                                      leader_coordinator.PublishServiceReady(
                                          *leadership_session);
                                  if (publish_ready_err == ErrorCode::OK) {
                                      TestFailPoint::Wait(
                                          "supervisor_before_serve_activation");
                                      serving_state.RunIfActive([&]() {
                                          if (ShutdownObserved(
                                                  shutdown_requested)) {
                                              return;
                                          }
                                          ActivateServingState(
                                              admin_server,
                                              wrapped_master_service,
                                              label_reconciler);
                                          // Serving owns the restored index
                                          // now; drop the handoff so the
                                          // standby copy is not held for the
                                          // whole term.
                                          promotion_ctx->metadata_store.reset();
                                          promotion_ctx->objects.clear();
                                          promotion_ctx->segments.clear();
                                      });
                                  } else {
                                      serving_state.RequestShutdown([&]() {
                                          DeactivateServingState(
                                              admin_server, label_reconciler);
                                          server.stop();
                                      });
                                  }
                              }

                              if (publish_ready_err != ErrorCode::OK) {
                                  LOG(ERROR) << "Failed to publish master "
                                                "service readiness: "
                                             << toString(publish_ready_err);
                                  StopLeadershipMonitor(
                                      leadership_monitor_handle);
                                  auto server_err = std::move(ec.value()).get();
                                  shutdown_trigger.Stop();
                                  LOG(ERROR) << "Master service stopped after "
                                                "readiness failure: "
                                             << server_err;
                                  if (ShutdownObserved(shutdown_requested)) {
                                      stop_term_resources(
                                          leadership_monitor_handle);
                                      return shutdown_exit("readiness_failure",
                                                           term_lease);
                                  }
                                  release_service();
                                  return_to_standby(leadership_session->view);
                                  if (HandleLeadershipPhaseError(
                                          "service readiness publication "
                                          "failure",
                                          "publish master service readiness",
                                          release_term("readiness_failure"),
                                          publish_ready_err, spec.type)) {
                                      return -1;
                                  }
                                  continue;
                              }

                              auto server_err = std::move(ec.value()).get();
                              shutdown_trigger.Stop();
                              // Finish the calls the workers still hold before
                              // the term's OpLog writer and leadership go, as
                              // inline handlers would have.
                              worker_pool.reset();
                              LOG(ERROR)
                                  << "Master service stopped: " << server_err;

                              StopLeadershipMonitor(leadership_monitor_handle);
                              wrapped_master_service->StopBatchOpLogWriter();
                              DeactivateServingState(admin_server,
                                                     label_reconciler);
                              wrapped_master_service->StopHttpMetadataCleanup();
                              auto err = release_term("serving");
                              LOG(INFO)
                                  << "Release leadership: " << toString(err);
                              auto current_view =
                                  leader_coordinator.ReadCurrentView();
                              release_service();
                              if (ShutdownObserved(shutdown_requested)) {
                                  return shutdown_exit("standby_reentry",
                                                       term_lease);
                              }
                              // Serving drops the handoff in
                              // ActivateServingState. If the listener stopped
                              // before that, preserve the still-populated
                              // catch-up cursor.
                              if (promotion_ctx->metadata_store) {
                                  return_to_standby(current_view
                                                        ? current_view.value()
                                                        : std::nullopt);
                              } else if (current_view) {
                                  EnterStandbyMode(
                                      admin_server, *standby_controller,
                                      accept_standby_runtime_updates,
                                      current_view.value());
                              } else {
                                  // ── Standby (kStandby): keep replicating,
                                  // wait for promotion ──
                                  EnterStandbyMode(
                                      admin_server, *standby_controller,
                                      accept_standby_runtime_updates,
                                      std::nullopt, cvm_controller);
                                  if (cvm_controller) {
                                      cvm_membership_coordinator
                                          .WaitForRoleOrMembershipChange();
                                  } else {
                                      // Unreachable: target_role is kPrimary
                                      // when cvm_controller is null. Sleep
                                      // defensively to avoid a tight loop.
                                      std::this_thread::sleep_for(
                                          kSupervisorRetryInterval);
                                  }
                              }
                          }

                          return 0;
                      }

}  // namespace

MasterServiceSupervisor::MasterServiceSupervisor(
    const MasterServiceSupervisorConfig& config,
    std::function<bool()> shutdown_requested)
    : config_(config), shutdown_requested_(std::move(shutdown_requested)) {}

int MasterServiceSupervisor::Start() {
    auto spec = BuildHABackendSpec(config_);
    if (!spec) {
        LOG(ERROR) << "Failed to parse HA backend config: "
                   << toString(spec.error())
                   << ", backend_type=" << config_.ha_backend_type;
        return -1;
    }

    std::unique_ptr<StandbyController> standby_controller;
    try {
        auto standby_config = config_;
        if (config_.ha_mode == "submaster") {
            standby_config.enable_oplog = false;
            standby_config.enable_oplog_snapshot = false;
        }
        standby_controller = CreateStandbyController(*spec, standby_config);
    } catch (const std::exception& error) {
        LOG(ERROR) << "Standby dependency initialization failed: "
                   << error.what();
        return -1;
    }

    const auto metrics = config_.metrics.Get();
    mooncake::MasterAdminServer admin_server(
        static_cast<uint16_t>(metrics.port), metrics.enabled, metrics.host);
    if (!admin_server.Start()) {
        LOG(ERROR) << "Failed to start master admin server, metrics_port="
                   << metrics.port;
        return -1;
    }
    return RunSupervisorLoop(*spec, config_, admin_server,
                             std::move(standby_controller),
                             shutdown_requested_);
}

}  // namespace ha
}  // namespace mooncake
