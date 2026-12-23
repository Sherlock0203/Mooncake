#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <map>
#include <set>
#include <memory>
#include <mutex>
#include <span>
#include <string>
#include <thread>
#include <vector>

#include "cvm/cvm_types.h"
#include "cvm/ha_policy.h"
#include "types.h"

namespace mooncake {
namespace cvm {

class CvmServiceDelegate;
class CvmHttpServer;

// Read-only snapshot of CVM ownership and layout readiness.
class PartitionAssignmentsView {
   public:
    PartitionAssignmentsView() = default;
    PartitionAssignmentsView(std::vector<PartitionAssign> assigns,
                             bool layout_loaded)
        : assigns_(std::move(assigns)), layout_loaded_(layout_loaded) {}

    bool active() const { return !assigns_.empty(); }
    bool layout_loaded() const { return layout_loaded_; }

    // id 是否是某 partition 的 primary（含兼管持有的多个 partition）。
    bool is_primary(const std::string& id) const;

    // id 是否是某 partition 的迁移目标（仅 kMigrating 状态认 migrating_to，
    // 与原散落谓词的状态门控一致）。原生认领 / 扩容热迁移的目标在
    // owner CAS 完成前不持有 primary_id，仍需判 kPrimary 拉起 driver
    //（§16.15.3）。
    bool is_migration_target(const std::string& id) const;

    // id 是否是某 partition 的配对 standby。out_partition_id 非空时回填首个配对
    //（1:1 配对下唯一）。
    bool is_standby(const std::string& id,
                    uint32_t* out_partition_id = nullptr) const;

    // id 是否已被任何归属记录覆盖（primary / standby / 迁移目标）。
    // 补位门控与兼管自愈门控共用。
    bool is_assigned(const std::string& id) const;

    // 原始快照（partition 升序）。需要逐 partition 遍历的消费者（晋升扫描/
    // 补位扫描/自愈扫描）直接使用，避免类接口为每个遍历场景膨胀。
    const std::vector<PartitionAssign>& assigns() const { return assigns_; }

   private:
    std::vector<PartitionAssign> assigns_;
    bool layout_loaded_{false};
};

// CVM membership, fenced control-plane writes, and the local ownership view.
class CvmController {
   public:
    struct Config {
        std::string cluster_namespace;
        std::string master_id;
        std::string address;  // RPC endpoint of this master.
        MasterRole role = MasterRole::kPrimary;
        int64_t registration_lease_ttl_sec = 2;

        // CvmHttpServer（外部 HTTP 接口）配置；http_port == 0 表示不启动。
        std::string http_host = "0.0.0.0";
        uint16_t http_port = 0;

        // 集群中允许同时 serving 的 submaster 上限（名额协调，先到先得）。
        std::string availability_zone;
        uint32_t snapshot_rpc_port = 0;
        std::chrono::milliseconds bootstrap_quiet_period{10000};
        std::chrono::milliseconds self_fence_margin{1000};
        std::chrono::milliseconds rebalance_join_stable{60000};
        uint32_t rebalance_max_inflight = 2;  // Automatic and manual moves.
        uint32_t standby_copies = 1;
        uint32_t standby_max_lag_batches = 8;
        std::chrono::seconds replay_worker_stall_timeout{120};
        bool enable_snapshots = false;
        uint64_t snapshot_interval_seconds = 600;
        uint64_t etcd_backend_quota_bytes = 2ULL * 1024 * 1024 * 1024;
        uint32_t snapshot_max_inflight = 2;
        bool enable_partition_oplog = false;

        // 成员协调（ReconcileRole）的调度周期。slot 归属为本地确定性推导，
        // 不再周期性回写视图快照。
        std::chrono::milliseconds sync_interval{5000};
    };

    explicit CvmController(Config config);
    ~CvmController();

    CvmController(const CvmController&) = delete;
    CvmController& operator=(const CvmController&) = delete;

    void SetDelegate(CvmServiceDelegate* delegate);
    // Called outside cache locks; clearing waits for an in-flight callback.
    void SetPartitionsChangedCallback(std::function<void()> callback);

    // 当前角色（随名额协调动态变化）。
    MasterRole GetCurrentRole() const { return current_role_.load(); }

    // 排名第一（先到先得）的 primary 的 RPC 地址，作为 standby 的单源回放
    // 目标。当成员列表为空或本机即为排名第一的 primary 时返回空字符串。
    std::string GetPrimaryAddress();

    // MC_STANDBY_MUTUAL_PAIRING defaults on in submaster mode.
    static bool StandbyMutualPairingEnabled();

    // Admin Metrics 专用低频只读视图（§16.18.2 满配缺口的可观测化）：
    // 统计各 partition 的存活 standby 覆盖情况。live etcd 读，仅由 admin
    // metrics 线程周期调用（10s 量级），不走心跳路径。uncovered 即
    // 「primary 存活但零存活 standby」的稳态缺口（N 满配部署的已知
    // 架构缺口，见 JoinAsStandby 注释）；kMigrating 与 primary 死亡的
    // partition 单列，不计入 uncovered。
    std::string GetStandbyCoverageSummary();

    // ---- Partition assignment 缓存读取（步骤 2-4 消费接口，§16.14.6）----
    // Copies a cached assignment for the given partition.
    bool GetCachedPartitionAssign(uint32_t partition_id, PartitionAssign& out);
    bool HasCachedPartitionLayout();
    const PartitionLayout& Layout() const { return layout_; }
    // 缓存对应的 etcd revision（0 = 尚未成功刷新）。route_epoch 语义与
    // §15 masters revision 一致：归属 CAS 推进 → 递增 → 客户端 STALE_ROUTE
    // 比对可感知归属变化。
    int64_t GetCachedAssignmentRevision();
    // Also advances when reconciliation repairs the cache at the same revision.
    uint64_t GetCachedAssignmentGeneration();
    bool HasCachedPartitionAssigns();
    PartitionAssignmentsView BuildPartitionAssignmentsView();

    // Becomes true after the first partition assignment is observed.
    bool HasSeenPartitionAssignments() const {
        return partition_assignments_seen_.load(std::memory_order_relaxed);
    }

    ErrorCode Start();
    void Stop();

    bool IsLeader() const { return is_leader_.load() && HasValidRegistration(); }
    EtcdRevisionId RegistrationRevision() const {
        return registration_revision_.load();
    }
    std::string GetLeaderId() const;
    bool IsSelfFenced() const;
    bool CanServe() const;
    bool IsEtcdUnavailable() const { return etcd_unavailable_.load(); }
    int64_t GetMillisSinceLastKeepalive() const;
    ErrorCode PublishRouteTableIfMissing(
        const std::vector<MasterRegistration>& members);
    ErrorCode ReportPartitionReady(uint32_t partition_id, uint64_t epoch,
                                   bool history_lost = false);
    ErrorCode ReportAdoptedPartitionsReady(
        std::span<const PartitionAssign> assignments);
    void NotifyRebalanceControlChanged();

    // etcd lease id backing this master's registration. Callers may reuse it
    // for their own records (segment mounts) so they share the same lifecycle
    // and are auto-removed on master death. 0 until Start() succeeds.
    EtcdLeaseId GetLeaseId() const { return lease_id_.load(); }

   private:
    struct WatchState {
        std::mutex mutex;
        std::condition_variable cv;
        bool dirty = false;
        bool broken = false;
    };

    Config config_;
    void NotifyPartitionsChanged();
    std::mutex partitions_changed_mutex_;
    std::function<void()> partitions_changed_callback_;
    CvmServiceDelegate* delegate_ = nullptr;
    // Selected in Start before any control-plane or data-plane work begins.

    std::atomic<EtcdLeaseId> lease_id_{0};
    std::atomic<bool> running_{false};

    // 当前角色（随名额协调动态变化）；初始为启动配置的 role。
    std::atomic<MasterRole> current_role_{MasterRole::kPrimary};

    // 上次观测到的成员集（master_id 排序去重后），MastersWatchLoop 据此探测
    // 成员增删并打 membership change 日志（joined/left + 当前 primaries）。
    // 仅 MastersWatchLoop 线程访问，无需加锁。
    std::vector<std::string> last_member_ids_;

    std::unique_ptr<WatchState> masters_watch_state_;
    std::thread masters_watch_thread_;
    std::thread keepalive_thread_;
    std::thread membership_thread_;

    // ---- Partition assignment 归属缓存与 watch（§16.14.6 / §16.19.4）----
    // Guards the persisted partition layout, assignments, and their revision.
    std::mutex partition_assignments_mutex_;
    bool partition_layout_loaded_{false};
    PartitionLayout layout_;
    std::map<uint32_t, PartitionAssign> partition_assignments_cache_;
    // Revision of the latest applied partition assignment update.
    int64_t assignment_revision_{0};
    EtcdRevisionId ring_snapshot_revision_{0};
    uint64_t assignment_generation_{0};
    // 本进程曾观测到 partition assignments 记录（模型启用标记，只置位不回落）。
    // 幽灵写告警门控（见 HasSeenPartitionAssignments）。
    std::atomic<bool> partition_assignments_seen_{false};
    // 「模型已启用但 refresh 失败」节流告警的上次时刻（steady_clock ms）。
    // etcd 持续抖动时 watch 重连反复刷新，不节流会刷屏。
    std::atomic<int64_t> last_stale_cache_warn_ms_{0};
    std::vector<std::pair<std::string, EtcdRevisionId>> bootstrap_members_;
    std::chrono::steady_clock::time_point bootstrap_members_since_{};
    std::map<std::pair<std::string, uint32_t>,
             std::chrono::steady_clock::time_point>
        dead_primary_since_;
    struct ReplayWorkerObservation {
        EtcdRevisionId registration{0};
        EtcdRevisionId revision{0};
        std::chrono::steady_clock::time_point unchanged_since;
        std::chrono::steady_clock::time_point last_observed;
    };
    std::map<std::string, ReplayWorkerObservation> replay_workers_;
    std::map<uint32_t, std::string> reported_partition_ready_;
    std::mutex partition_ready_mutex_;
    std::unique_ptr<WatchState> partition_watch_state_;
    std::thread partition_watch_thread_;

    std::mutex membership_mutex_;
    std::condition_variable membership_cv_;

    std::unique_ptr<CvmHttpServer> http_server_;

    std::atomic<bool> is_leader_{false};
    mutable std::mutex leader_mutex_;
    std::string leader_id_;
    EtcdRevisionId leader_create_revision_{0};
    EtcdRevisionId leader_key_revision_{0};
    std::thread leader_thread_;
    std::thread prune_thread_;
    std::mutex prune_mutex_;
    std::condition_variable prune_cv_;
    std::mutex leader_cv_mutex_;
    std::condition_variable leader_cv_;
    bool leader_wake_{false};
    std::atomic<EtcdRevisionId> registration_revision_{0};
    std::atomic<int64_t> last_keepalive_ok_ms_{0};
    std::atomic<bool> keepalive_lost_{false};
    std::atomic<bool> registration_reconciled_{false};
    std::atomic<bool> etcd_unavailable_{false};
    std::thread health_thread_;
    std::map<std::pair<std::string, EtcdRevisionId>,
             std::chrono::steady_clock::time_point>
        member_first_seen_;
    bool rebalance_requested_{false};
    bool oplog_fences_initialized_{false};
    std::atomic<uint64_t> leader_inputs_generation_{1};
    uint64_t applied_leader_inputs_generation_{0};
    std::chrono::steady_clock::time_point next_leader_inputs_refresh_{};
    std::vector<ReshardIntent> leader_intents_;
    std::map<uint32_t, std::string> leader_readiness_;
    RebalanceControl leader_control_;
    std::string leader_control_raw_;
    bool leader_control_absent_{true};
    bool route_table_checked_{false};
    std::chrono::steady_clock::time_point next_store_lease_scan_{};
    void ReconcileStoreLeases();
    bool leader_ring_refresh_pending_{false};
    std::chrono::steady_clock::time_point next_snapshot_scan_{};
    std::chrono::steady_clock::time_point next_etcd_alarm_probe_{};
    std::chrono::steady_clock::time_point snapshot_pressure_until_{};
    int64_t snapshot_pressure_started_ms_{0};
    bool etcd_no_space_{false};
    bool etcd_near_quota_{false};
    std::map<uint32_t, std::chrono::steady_clock::time_point> snapshot_retry_at_;
    struct ObservedSnapshot {
        uint64_t batch{0};
        ViewVersionId revision{0};
        int64_t created_at_ms{0};
    };
    std::map<uint32_t, ObservedSnapshot> observed_snapshots_;
    std::map<uint32_t, std::chrono::steady_clock::time_point>
        next_snapshot_check_;
    std::map<uint32_t, std::chrono::steady_clock::time_point> no_backup_since_;
    std::set<uint32_t> no_backup_alerted_;
    size_t last_over_capacity_members_{0};
    size_t last_under_replicated_{0};
    uint64_t last_rebalance_request_seq_{0};
    std::map<uint32_t, std::chrono::steady_clock::time_point>
        rebalance_inflight_;
    std::mutex rebalance_preview_mutex_;
    RebalancePreview rebalance_preview_;
    EtcdRevisionId rebalance_preview_term_{0};
    uint64_t rebalance_preview_generation_{0};
    bool rebalance_paused_for_coverage_{false};
    std::chrono::steady_clock::time_point next_rebalance_progress_refresh_{};
    std::map<std::pair<uint32_t, std::string>, bool> rebalance_standby_progress_;
    struct PendingHandoff {
        std::string owner;
        std::chrono::steady_clock::time_point since;
        bool overdue{false};
    };
    std::map<uint32_t, PendingHandoff> pending_handoffs_;
    std::map<uint32_t, std::chrono::steady_clock::time_point>
        next_cold_start_warning_;
    std::chrono::steady_clock::time_point next_assignment_warning_;
    RebalancePreview GetRebalancePreview();
    void SetRebalancePreview(EtcdRevisionId term, const char* status,
                             std::optional<RebalanceMove> move = std::nullopt);

    void MastersWatchLoop();
    void KeepaliveLoop();
    void LeaderLoop();
    void PruneLoop();
    void HealthLoop();
    bool HasValidRegistration() const;
    bool RefreshLeadership(const MasterRegistration* leader,
                           EtcdRevisionId key_revision);
    void LeaderTick(const std::vector<MasterRegistration>& members);
    void TryRebalance(const std::vector<MasterRegistration>& members);
    void ScheduleSnapshots(const std::vector<MasterRegistration>& members);
    bool ReRegister();
    void MembershipLoop();
    bool RefreshLeaderInputs();
    ErrorCode StartPartitionMigration(
        const PartitionAssign& assignment,
        const std::vector<MasterRegistration>& members,
        const std::string& target_id, bool force, std::string& detail);
    static void PartitionAssignmentWatchCallback(
        void* ctx, const char* key, size_t key_size, const char* value,
        size_t value_size, int event_type, int64_t mod_revision);
    // Full snapshot at startup, after a watch break, and periodically.
    // Incremental events are applied between snapshots.
    void PartitionAssignmentsWatchLoop();
    // 全量重拉 partition assignments + cluster_meta(G) 并在锁内整体替换缓存。
    // watch 事件与周期兜底共用；失败保留旧缓存（宁可旧，不可无）。
    bool RefreshPartitionAssignmentsCache();
    // 重算并回写角色（先到先得排名）；membership 轮询与 masters watch 回调
    // 共用，用 CAS 去重，保证并发下仅一次迁移与通知。
    void ReconcileRole();
    CvmWriteFence WriteFence() const;
    bool ReconcileAssignments(const std::vector<MasterRegistration>& members);
    MasterRole ComputeDesiredRole();
    // 加载所有存活 master 并按 master_id 稳定排序（tie 一致）。失败返回 false。
    bool LoadOrderedMembers(std::vector<MasterRegistration>& out,
                           ViewVersionId* read_revision = nullptr);
    // 对比成员集相对上次是否变化，变化时记录一条 membership change 日志
    // （joined/left/当前 primaries）。仅 MastersWatchLoop 调用。
    void LogMembershipChange(const std::vector<MasterRegistration>& members);

    static void WatchCallback(void* ctx, const char* key, size_t key_size,
                              const char* value, size_t value_size,
                              int event_type, int64_t mod_revision);
};

}  // namespace cvm
}  // namespace mooncake
