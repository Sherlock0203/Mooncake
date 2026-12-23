#include "cvm/cvm_controller.h"

#include "ha/submaster_watchdog.h"

#include <algorithm>
#include <array>
#include <charconv>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <iterator>
#include <limits>
#include <map>
#include <mutex>
#include <queue>
#include <set>
#include <string_view>
#include <thread>
#include <tuple>
#include <utility>

#include <glog/logging.h>

#include "config/client_host_identity_config.h"
#include "cvm/cvm_http_server.h"
#include "cvm/cvm_keys.h"
#include "cvm/cvm_service_delegate.h"
#include "cvm/etcd_view_store.h"
#include "cvm/ha_policy.h"
#include "cvm/inter_master_rpc.h"
#include "cvm/legacy_partition_layout.h"
#include "etcd_helper.h"
#include "ha/oplog/oplog_batch_codec.h"
#include "ha/oplog/oplog_test_failpoint.h"
#include "ha_metric_manager.h"
#include "ha/snapshot/batch_oplog/metadata.h"

namespace mooncake {
namespace cvm {

namespace {

constexpr int kWatchEventBroken = 2;
constexpr int kWatchEventCompacted = 3;
constexpr int kWatchEventProgress = 4;
constexpr int kWatchStopTimeoutMs = 1000;
constexpr auto kPartitionAssignmentsReconcileInterval =
    std::chrono::minutes(10);

constexpr auto kPartitionHandoffWarningDelay = std::chrono::seconds(30);
constexpr auto kLeaderProbeInterval = std::chrono::milliseconds(500);
constexpr auto kOwnerAbsenceConfirmation = std::chrono::seconds(1);
constexpr auto kRegistrationKeepaliveInterval = std::chrono::milliseconds(250);
constexpr auto kElectionStartupDelay = std::chrono::seconds(3);
constexpr auto kElectionAuditInterval = std::chrono::minutes(1);
constexpr auto kRebalanceInflightTimeout = std::chrono::minutes(10);
constexpr auto kRebalanceFailureWindow = std::chrono::hours(1);
constexpr size_t kRebalanceMaxFailures = 3;

using CvmCompare = EtcdHelper::TxnCompareKind;

EtcdHelper::TxnCompare RegistrationCompare(const std::string& ns,
                                           const std::string& id,
                                           EtcdRevisionId term) {
    return {MasterRegistrationKey(ns, id),
            term > 0 ? CvmCompare::kCreateRevisionEquals
                     : CvmCompare::kKeyNotExists,
            {}, term};
}

// A replay gap remains relevant across ordinary owner changes. A cold reset
// changes the history generation and old reports no longer describe it.
bool IsCurrentReplayGap(const PartitionAssign& assignment, uint64_t epoch) {
    return epoch > 0 && epoch >= assignment.cold_epoch &&
           epoch <= assignment.epoch;
}

using RecoveryValues = std::map<std::string, EtcdViewStore::RevisionedValue>;

ErrorCode ReadRecoveryValue(const std::string& key, std::string& value,
                            EtcdRevisionId& revision,
                            const RecoveryValues* snapshot) {
    if (snapshot) {
        const auto found = snapshot->find(key);
        if (found == snapshot->end()) return ErrorCode::ETCD_KEY_NOT_EXIST;
        value = found->second.value;
        revision = found->second.revision;
        return ErrorCode::OK;
    }
    EtcdRevisionId read_revision = 0;
    return EtcdHelper::GetRevisioned(key, false, value, revision, read_revision);
}

struct StandbyGapState {
    bool history_lost{false};
    EtcdHelper::TxnCompare compare;
};

tl::expected<StandbyGapState, ErrorCode> ReadStandbyGap(
    const std::string& ns, const PartitionAssign& assignment,
    const std::string& standby, const RecoveryValues* snapshot = nullptr) {
    const auto key = PartitionSnapshotGapKey(ns, assignment.partition_id, standby);
    std::string raw;
    EtcdRevisionId mod_revision = 0;
    const auto error = ReadRecoveryValue(key, raw, mod_revision, snapshot);
    if (error == ErrorCode::ETCD_KEY_NOT_EXIST) {
        return StandbyGapState{false, {key, CvmCompare::kKeyNotExists}};
    }
    if (error != ErrorCode::OK) return tl::unexpected(error);
    uint64_t epoch = 0;
    const auto last = raw.data() + raw.size();
    const auto parsed = std::from_chars(raw.data(), last, epoch);
    if (parsed.ec != std::errc{} || parsed.ptr != last || mod_revision <= 0) {
        return tl::unexpected(ErrorCode::DESERIALIZE_FAIL);
    }
    return StandbyGapState{
        IsCurrentReplayGap(assignment, epoch),
        {key, CvmCompare::kModRevisionEquals, {}, mod_revision}};
}

struct StandbyReplayValue {
    std::optional<uint64_t> value;
    EtcdHelper::TxnCompare compare;
};

tl::expected<StandbyReplayValue, ErrorCode> ReadStandbyReplayValue(
    const std::string& key, const RecoveryValues* snapshot = nullptr) {
    std::string raw;
    EtcdRevisionId mod_revision = 0;
    const auto error = ReadRecoveryValue(key, raw, mod_revision, snapshot);
    if (error == ErrorCode::ETCD_KEY_NOT_EXIST) {
        return StandbyReplayValue{std::nullopt,
                                  {key, CvmCompare::kKeyNotExists}};
    }
    if (error != ErrorCode::OK) return tl::unexpected(error);
    uint64_t applied = 0;
    const auto* end = raw.data() + raw.size();
    const auto parsed = std::from_chars(raw.data(), end, applied);
    const bool valid = parsed.ec == std::errc() && parsed.ptr == end;
    return StandbyReplayValue{
        valid ? std::optional<uint64_t>(applied) : std::nullopt,
        {key, CvmCompare::kModRevisionEquals, {}, mod_revision}};
}

bool StandbyNearDurable(
    const std::string& ns, const PartitionAssign& assignment,
    const std::string& standby, uint64_t max_lag,
    EtcdHelper::TxnCompare* recovery_prefix = nullptr,
    const StandbyGapState* observed_gap = nullptr,
    const StandbyReplayValue* observed_progress = nullptr,
    const RecoveryValues* snapshot = nullptr) {
    if (observed_gap) {
        if (observed_gap->history_lost) return false;
    } else {
        const auto gap = ReadStandbyGap(ns, assignment, standby);
        if (!gap || gap->history_lost) return false;
    }
    const auto partition_id = assignment.partition_id;
    std::string raw;
    EtcdRevisionId revision = 0;
    const auto durable =
        BuildDurablePrefixKey(ns, PartitionOpLogSourceId(partition_id));
    const auto err = ReadRecoveryValue(durable, raw, revision, snapshot);
    if (err == ErrorCode::ETCD_KEY_NOT_EXIST) {
        return recovery_prefix == nullptr;
    }
    DurablePrefix prefix;
    if (err != ErrorCode::OK || !DecodeDurablePrefix(raw, &prefix) ||
        ((prefix.batch_id == 0) != (prefix.last_seq == 0)) ||
        prefix.batch_id > prefix.last_seq) {
        return false;
    }
    if (recovery_prefix) {
        if (prefix.batch_id == 0) return false;
        *recovery_prefix = {durable, CvmCompare::kValueEquals, raw};
    }
    const auto near = [&](const StandbyReplayValue& progress) {
        if (!progress.value) {
            return prefix.batch_id == 0 &&
                   progress.compare.kind == CvmCompare::kKeyNotExists;
        }
        return *progress.value >= prefix.batch_id ||
               prefix.batch_id - *progress.value <= max_lag;
    };
    if (observed_progress) return near(*observed_progress);
    const auto progress = ReadStandbyReplayValue(
        PartitionStandbyProgressKey(ns, partition_id, standby));
    return progress ? near(*progress) : prefix.batch_id == 0;
}

bool ReceiverMountReady(const std::string& ns, const std::string& donor,
                        const std::string& receiver) {
    std::vector<std::pair<std::string, MountEntry>> mounts;
    ViewVersionId revision = 0;
    if (EtcdViewStore::LoadAllMountEntries(ns, mounts, revision) !=
        ErrorCode::OK) {
        return false;
    }
    std::set<std::string> have;
    for (const auto& [id, entry] : mounts) {
        if (id == receiver) {
            have.insert(entry.segment_id);
        }
    }
    if (std::any_of(mounts.begin(), mounts.end(), [&](const auto& item) {
            return item.first == donor && !have.count(item.second.segment_id);
        })) {
        return false;
    }
    std::string activity;
    const auto key = VSegmentMountActivityKey(ns);
    const auto err =
        EtcdHelper::Get(key.data(), key.size(), activity, revision);
    if (err == ErrorCode::ETCD_KEY_NOT_EXIST) {
        return true;
    }
    int64_t last = 0;
    const auto parsed = std::from_chars(
        activity.data(), activity.data() + activity.size(), last);
    const auto now = std::chrono::duration_cast<std::chrono::milliseconds>(
                         std::chrono::system_clock::now().time_since_epoch())
                         .count();
    return err == ErrorCode::OK && parsed.ec == std::errc() &&
           parsed.ptr == activity.data() + activity.size() &&
           now - last >= 1000;
}

int64_t SteadyNowMs() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::steady_clock::now().time_since_epoch())
        .count();
}

// 逗号拼接 id 列表，空时返回 "[]"，用于 membership change 日志字段。
std::string JoinIds(const std::vector<std::string>& ids) {
    std::string out;
    for (size_t i = 0; i < ids.size(); ++i) {
        if (i != 0) {
            out += ",";
        }
        out += ids[i];
    }
    return out.empty() ? "[]" : out;
}

// 环互备配对总开关实现（MC_STANDBY_MUTUAL_PAIRING，互备分步交付的灰度
// 闸门）：OFF 时已归属成员保持现状（不配对、不回放），与未启用本特性
// 行为等价。必须在互备回放运行时（1.3）部署后才可开启——否则空
// standby_ids 记录会被晋升路径优先采纳而导出空元数据（TryPromote 让位
// 规则）。首次读取后进程内缓存（周期判定热路径零 getenv 开销）。
// 公有门面：CvmController::StandbyMutualPairingEnabled（供 1.1 门控与
// 1.3.2 supervisor 运行时共用同一缓存值）。
bool MutualPairingToggleEnabled() {
    static const bool enabled = [] {
        const char* value = std::getenv("MC_STANDBY_MUTUAL_PAIRING");
        if (value == nullptr) {
            return true;
        }
        const std::string v(value);
        return v != "0" && v != "false" && v != "off";
    }();
    return enabled;
}

// address（"host:port"）提取 host：按末个 ':' 切分（兼容 IPv6 字面量，
// port 段在最后一个 ':' 之后）。
// 提取失败返回空串，调用方按保守语义处理（无法判定跨机即不配对）。
std::string HostOfAddress(const std::string& address) {
    const size_t pos = address.rfind(':');
    if (pos == std::string::npos || pos == 0) {
        return "";
    }
    return address.substr(0, pos);
}

// 跨机判定（环互备配对用）：两个 master_id 的 address host 是否相同。
// 任一地址缺失或 host 提取失败时保守返回 true（按同机处理 → 顺延候选），
// 宁可不配对也不冒双 partition 同故障域的风险。已知局限：同节点以不同别名
//（hostname vs IP）注册会绕过判定，跨机约束按注册 address 字面一致性
// 生效。
bool SamePrimaryHost(const std::string& lhs, const std::string& rhs,
                     const std::map<std::string, std::string>& address_by_master) {
    const auto lit = address_by_master.find(lhs);
    const auto rit = address_by_master.find(rhs);
    if (lit == address_by_master.end() || rit == address_by_master.end()) {
        return true;  // 地址缺失：保守按同机
    }
    return lit->second.empty() || rit->second.empty() ||
           lit->second == rit->second;
}

}  // namespace

CvmController::CvmController(Config config) : config_(std::move(config)) {
    current_role_.store(config_.role);
}

CvmController::~CvmController() { Stop(); }

void CvmController::SetPartitionsChangedCallback(
    std::function<void()> callback) {
    std::lock_guard<std::mutex> lock(partitions_changed_mutex_);
    partitions_changed_callback_ = std::move(callback);
}

void CvmController::NotifyPartitionsChanged() {
    std::lock_guard<std::mutex> lock(partitions_changed_mutex_);
    if (partitions_changed_callback_) partitions_changed_callback_();
}

void CvmController::SetDelegate(CvmServiceDelegate* delegate) {
    delegate_ = delegate;
}

ErrorCode CvmController::Start() {
    if (running_.load()) {
        return ErrorCode::OK;
    }

    LOG(INFO) << "CvmController::Start begin: cluster_namespace="
              << config_.cluster_namespace << ", master_id="
              << config_.master_id << ", address=" << config_.address
              << ", role=" << static_cast<int32_t>(config_.role)
              << ", registration_lease_ttl_sec="
              << config_.registration_lease_ttl_sec << ", http_host="
              << config_.http_host << ", http_port=" << config_.http_port
              << ", sync_interval_ms=" << config_.sync_interval.count();

    PartitionLayout existing;
    ViewVersionId meta_version = 0;
    const auto meta_err = EtcdViewStore::LoadClusterMeta(
        config_.cluster_namespace, existing, meta_version);
    if (meta_err != ErrorCode::OK &&
        meta_err != ErrorCode::ETCD_KEY_NOT_EXIST) {
        LOG(ERROR) << "CVM cannot open persisted partition layout: " << meta_err
                   << ", legacy_layout_enabled="
                   << LegacySubmasterLayoutEnabled();
        return meta_err;
    }
    if (meta_err == ErrorCode::ETCD_KEY_NOT_EXIST) {
        // An interrupted or unversioned namespace must not be initialized over
        // existing placement or OpLog data.
        const std::string prefixes[] = {
            AssignmentPrefix(config_.cluster_namespace),
            AssignmentPrefix(config_.cluster_namespace, false),
            "/oplog/" + config_.cluster_namespace + "/"};
        for (const auto& prefix : prefixes) {
            std::string first;
            const auto err = EtcdHelper::GetFirstKeyWithPrefix(
                prefix.data(), prefix.size(), first);
            if (err == ErrorCode::OK) {
                const auto latest = EtcdViewStore::LoadClusterMeta(
                    config_.cluster_namespace, existing, meta_version);
                if (latest == ErrorCode::OK) break;
                if (latest != ErrorCode::ETCD_KEY_NOT_EXIST) return latest;
                LOG(ERROR) << "CVM layout metadata missing for " << prefix;
                return ErrorCode::INVALID_VERSION;
            }
            if (err != ErrorCode::ETCD_KEY_NOT_EXIST) {
                return err;
            }
        }
    }

    if (!existing.fixed_partitions() &&
        existing.legacy_hash_partition_count != LegacyPartitionCount()) {
        LOG(ERROR) << "Legacy CVM hash partition count does not match cluster "
                      "metadata";
        return ErrorCode::INVALID_PARAMS;
    }
    layout_ = existing;
    LOG(INFO) << "CVM partition layout, master_id=" << config_.master_id
              << ", fixed=" << layout_.fixed_partitions()
              << ", assignment_count=" << layout_.assignment_count();

    // NOTE: the etcd client is a process-global singleton (EtcdHelper); the
    // embedding master is responsible for connecting it before Start().
    EtcdLeaseId granted_lease = 0;
    ErrorCode err = EtcdHelper::GrantLease(config_.registration_lease_ttl_sec,
                                           granted_lease);
    lease_id_.store(granted_lease);
    if (err != ErrorCode::OK) {
        LOG(ERROR) << "CvmController::Start GrantLease failed: err=" << err
                   << ", cluster_namespace=" << config_.cluster_namespace
                   << ", master_id=" << config_.master_id
                   << ", registration_lease_ttl_sec="
                   << config_.registration_lease_ttl_sec
                   << " (etcd client may not be connected yet)";
        return err;
    }
    LOG(INFO) << "CvmController::Start GrantLease ok: lease_id=" << lease_id_.load();

    MasterRegistration reg;
    reg.master_id = config_.master_id;
    reg.address = config_.address;
    reg.host_id =
        ClientHostIdentityConfig::FromEnvironment(config_.address).host_id;
    reg.availability_zone = config_.availability_zone;
    reg.snapshot_rpc_port = config_.snapshot_rpc_port;
    reg.role = static_cast<int32_t>(config_.role);
    reg.registered_at_ms =
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch())
            .count();
    LOG(INFO) << "CvmController::Start registering master: master_id="
              << reg.master_id << ", address=" << reg.address << ", role="
              << reg.role << ", cluster_namespace=" << config_.cluster_namespace
              << ", lease_id=" << lease_id_.load();
    EtcdRevisionId revision = 0;
    const auto registration_sent = SteadyNowMs();
    err = EtcdViewStore::RegisterMaster(config_.cluster_namespace, reg,
                                        lease_id_.load(), &revision);
    if (err != ErrorCode::OK) {
        LOG(ERROR) << "CvmController::Start RegisterMaster failed: err=" << err
                   << ", master_id=" << reg.master_id << ", address="
                   << reg.address << ", role=" << reg.role
                   << ", cluster_namespace=" << config_.cluster_namespace
                   << ", lease_id=" << lease_id_.load();
        (void)EtcdHelper::RevokeLease(lease_id_.load());
        return err;
    }
    LOG(INFO) << "CvmController::Start RegisterMaster ok: master_id="
              << reg.master_id;

    masters_watch_state_ = std::make_unique<WatchState>();
    partition_watch_state_ = std::make_unique<WatchState>();
    // 初始缓存先于 watch 建立：watch 只关注未来变更（start_revision=0），
    // 没有初始 Load 会漏掉启动前已存在的归属状态。
    registration_revision_.store(revision);
    last_keepalive_ok_ms_.store(registration_sent);
    registration_reconciled_.store(false);
    running_.store(true);
    keepalive_thread_ = std::thread([this]() { KeepaliveLoop(); });
    if (RefreshPartitionAssignmentsCache() && !etcd_unavailable_.load()) {
        registration_reconciled_.store(true);
    }
    masters_watch_thread_ = std::thread([this]() { MastersWatchLoop(); });
    partition_watch_thread_ =
        std::thread([this]() { PartitionAssignmentsWatchLoop(); });
    HAMetricManager::instance().update_submaster_runtime(
        [](auto& metrics) { metrics.enabled = true; });
    membership_thread_ = std::thread([this]() { MembershipLoop(); });
    leader_thread_ = std::thread([this]() { LeaderLoop(); });
    if (layout_.fixed_partitions() && config_.enable_snapshots) {
        prune_thread_ = std::thread([this]() { PruneLoop(); });
    }
    health_thread_ = std::thread([this]() { HealthLoop(); });
    LOG(INFO) << "CvmController::Start started "
                 "keepalive/masters_watch/partition_watch/membership/leader "
                 "threads";

    if (config_.http_port != 0) {
        CvmHttpServer::Config http_cfg;
        http_cfg.host = config_.http_host;
        http_cfg.port = config_.http_port;
        http_cfg.cluster_namespace = config_.cluster_namespace;
        http_cfg.fixed_partitions = layout_.fixed_partitions();
        http_cfg.preview_rebalance = [this] { return GetRebalancePreview(); };
        LOG(INFO) << "CvmController::Start starting CvmHttpServer: host="
                  << http_cfg.host << ", port=" << http_cfg.port;
        http_server_ = std::make_unique<CvmHttpServer>(http_cfg);
        err = http_server_->Start();
        if (err != ErrorCode::OK) {
            LOG(ERROR) << "CvmController start http server failed: " << err
                       << ", host=" << http_cfg.host << ", port="
                       << http_cfg.port;
            http_server_.reset();
        } else {
            LOG(INFO) << "CvmController CvmHttpServer started";
        }
    }

    LOG(INFO) << "CvmController::Start ok";
    return ErrorCode::OK;
}

void CvmController::Stop() {
    if (!running_.load() && !masters_watch_thread_.joinable() &&
        !keepalive_thread_.joinable() && !membership_thread_.joinable()) {
        return;
    }

    running_.store(false);

    if (masters_watch_state_) {
        std::lock_guard<std::mutex> lock(masters_watch_state_->mutex);
        masters_watch_state_->cv.notify_all();
    }
    if (partition_watch_state_) {
        std::lock_guard<std::mutex> lock(partition_watch_state_->mutex);
        partition_watch_state_->cv.notify_all();
    }

    {
        std::lock_guard<std::mutex> lock(membership_mutex_);
        membership_cv_.notify_all();
    }
    {
        std::lock_guard<std::mutex> lock(leader_cv_mutex_);
        leader_wake_ = true;
    }
    leader_cv_.notify_all();
    {
        std::lock_guard<std::mutex> lock(prune_mutex_);
        prune_cv_.notify_all();
    }

    if (masters_watch_thread_.joinable()) {
        masters_watch_thread_.join();
    }
    if (partition_watch_thread_.joinable()) {
        partition_watch_thread_.join();
    }
    if (membership_thread_.joinable()) {
        membership_thread_.join();
    }
    if (leader_thread_.joinable()) {
        leader_thread_.join();
    }
    if (prune_thread_.joinable()) {
        prune_thread_.join();
    }
    if (keepalive_thread_.joinable()) {
        keepalive_thread_.join();
    }
    if (health_thread_.joinable()) {
        health_thread_.join();
    }
    is_leader_.store(false);

    if (http_server_) {
        http_server_->Stop();
        http_server_.reset();
    }

    (void)EtcdHelper::RevokeLease(lease_id_.load());
    masters_watch_state_.reset();
    partition_watch_state_.reset();
    LOG(INFO) << "CvmController::Stop ok: master_id=" << config_.master_id
              << ", lease_id=" << lease_id_.load();
}

void CvmController::MastersWatchLoop() {
    while (running_.load()) {
        {
            std::lock_guard<std::mutex> lock(masters_watch_state_->mutex);
            masters_watch_state_->dirty = false;
            masters_watch_state_->broken = false;
        }

        // start_revision=0 → 从当前开始 watch，只关注未来的成员增删（lease
        // 过期删除 / 新节点注册）。
        ErrorCode err = EtcdViewStore::WatchMasters(
            config_.cluster_namespace, /*start_revision=*/0,
            masters_watch_state_.get(), &CvmController::WatchCallback);
        if (err != ErrorCode::OK) {
            LOG(WARNING) << "CvmController arm masters watch failed: " << err;
            std::this_thread::sleep_for(std::chrono::seconds(1));
            continue;
        }

        // Go 侧 watch 是持久 watch（一次注册，持续派发事件），普通事件后
        // 不会自动注销；仅在真正断开（broken）时才需要重新 arm。因此用内层
        // 循环等待事件：普通事件清 dirty 后继续等，绝不重复注册同前缀——
        // 否则会命中 "already being watched" 并以 1s 间隔刷屏。
        while (running_.load()) {
            std::unique_lock<std::mutex> lock(masters_watch_state_->mutex);
            masters_watch_state_->cv.wait(lock, [this] {
                return masters_watch_state_->dirty || !running_.load();
            });
            if (!running_.load()) {
                break;
            }

            const bool broken = masters_watch_state_->broken;
            masters_watch_state_->dirty = false;
            masters_watch_state_->broken = false;
            lock.unlock();

            NotifyRebalanceControlChanged();
            // 成员集变化：即使本机角色不变（仍是 standby），也要通知 delegate
            // 重新从最新成员列表本地推导回放源（替代已删除的 kv_view watch）。
            if (delegate_) {
                delegate_->OnMembershipChanged();
            }
            NotifyPartitionsChanged();

            if (broken) {
                // 清理已断开的 watch 后重新注册。
                break;
            }
        }
        (void)EtcdViewStore::StopWatchMasters(config_.cluster_namespace,
                                             kWatchStopTimeoutMs);
    }
}

void CvmController::PartitionAssignmentsWatchLoop() {
    const auto reconcile_interval =
        TestFailPoint::Armed("cvm_test_fast_assignment_reconcile")
            ? std::chrono::seconds(8) : kPartitionAssignmentsReconcileInterval;
    while (running_.load()) {
        if (!RefreshPartitionAssignmentsCache()) {
            std::this_thread::sleep_for(std::chrono::seconds(1));
            continue;
        }
        if (!running_.load()) {
            break;
        }
        ReconcileRole();
        NotifyPartitionsChanged();
        NotifyRebalanceControlChanged();
        {
            std::lock_guard<std::mutex> lock(partition_watch_state_->mutex);
            partition_watch_state_->dirty = false;
            partition_watch_state_->broken = false;
        }
        const auto err = EtcdViewStore::WatchPartitionAssignments(
            config_.cluster_namespace, GetCachedAssignmentRevision() + 1, this,
            &CvmController::PartitionAssignmentWatchCallback,
            layout_.fixed_partitions());
        if (err != ErrorCode::OK) {
            std::this_thread::sleep_for(std::chrono::seconds(1));
            continue;
        }
        // Rebuild from a fresh range snapshot even if the watch stays quiet
        // or continuously delivers events. The next watch resumes after that
        // snapshot, and a failed snapshot leaves the previous cache in place.
        const auto reconcile_at = std::chrono::steady_clock::now() + reconcile_interval;
        while (running_.load()) {
            std::unique_lock<std::mutex> lock(partition_watch_state_->mutex);
            partition_watch_state_->cv.wait_until(lock, reconcile_at, [this] {
                return partition_watch_state_->dirty || !running_.load();
            });
            if (!running_.load() || partition_watch_state_->broken ||
                std::chrono::steady_clock::now() >= reconcile_at) {
                break;
            }
            partition_watch_state_->dirty = false;
            lock.unlock();
            ReconcileRole();
            NotifyPartitionsChanged();
            NotifyRebalanceControlChanged();
        }
        (void)EtcdViewStore::StopWatchPartitionAssignments(
            config_.cluster_namespace, kWatchStopTimeoutMs,
            layout_.fixed_partitions());
    }
}

void CvmController::PartitionAssignmentWatchCallback(
    void* ctx, const char* key, size_t key_size, const char* value,
    size_t value_size, int event_type, int64_t mod_revision) {
    auto& self = *static_cast<CvmController*>(ctx);
    if ((event_type == 0 || event_type == 1) &&
        TestFailPoint::Armed("cvm_test_drop_assignment_events")) {
        LOG(INFO) << "Test failpoint dropped assignment watch event"
                  << ", key=" << std::string_view(key, key_size)
                  << ", revision=" << mod_revision;
        return;
    }
    const bool fixed = self.layout_.fixed_partitions();
    if (event_type == 0 || event_type == 1) {
        uint32_t partition_id = 0;
        PartitionAssign assignment;
        if (mod_revision > 0 &&
            ParsePartitionAssignmentKey(
                std::string_view(key, key_size),
                AssignmentPrefix(self.config_.cluster_namespace, fixed), partition_id,
                fixed) &&
            std::string_view(key, key_size) ==
                AssignmentKey(self.config_.cluster_namespace, partition_id, fixed) &&
            (event_type == 1 || (EtcdViewStore::DeserializePartitionAssign(
                                     std::string(value, value_size), assignment,
                                     fixed) == ErrorCode::OK &&
                                 assignment.partition_id == partition_id))) {
            {
                std::lock_guard<std::mutex> lock(
                    self.partition_assignments_mutex_);
                if (!self.partition_layout_loaded_) {
                    WatchCallback(self.partition_watch_state_.get(), nullptr, 0,
                                  nullptr, 0, kWatchEventBroken, mod_revision);
                    return;
                }
                if (mod_revision <= self.ring_snapshot_revision_ ||
                    mod_revision < self.assignment_revision_) {
                    return;
                }
                if (event_type == 1) {
                    self.partition_assignments_cache_.erase(partition_id);
                } else {
                    assignment.mod_revision = mod_revision;
                    self.partition_assignments_cache_.insert_or_assign(
                        partition_id, std::move(assignment));
                    self.partition_assignments_seen_.store(
                        true, std::memory_order_relaxed);
                }
                self.assignment_revision_ = mod_revision;
                ++self.assignment_generation_;
            }
            WatchCallback(self.partition_watch_state_.get(), key, key_size,
                          value, value_size, event_type, mod_revision);
            return;
        }
    }
    WatchCallback(self.partition_watch_state_.get(), nullptr, 0, nullptr, 0,
                  kWatchEventBroken, mod_revision);
}

bool CvmController::RefreshPartitionAssignmentsCache() {
    // G 与归属记录分两次读，非原子；G 创建后恒不变（§16.8 前提），读到
    // 旧值 G' 也只是短暂用旧段界，下一轮兜底刷新收敛。
    // 模型已启用（曾 seen）但本轮 refresh 失败：数据面正在用旧视图服务，
    // 是幽灵写风险的直接前置信号——节流 WARNING（30s 一条，防 etcd 持续
    // 抖动时 watch 重连反复刷新导致刷屏）。
    const auto warn_stale_if_seen = [this] {
        if (!partition_assignments_seen_.load(std::memory_order_relaxed)) {
            return;
        }
        const int64_t now_ms = std::chrono::duration_cast<
            std::chrono::milliseconds>(
            std::chrono::steady_clock::now().time_since_epoch())
            .count();
        const int64_t last =
            last_stale_cache_warn_ms_.load(std::memory_order_relaxed);
        if (now_ms - last < 30000) {
            return;
        }
        int64_t expected = last;  // compare_exchange 需可变引用
        if (last_stale_cache_warn_ms_.compare_exchange_strong(
                expected, now_ms, std::memory_order_relaxed)) {
            LOG(WARNING) << "CvmController partition assignments cache stale "
                            "(etcd unreachable), serving with old view: "
                            "master_id="
                         << config_.master_id << ", cached_partitions=" << [this] {
                                std::lock_guard<std::mutex> lock(
                                    partition_assignments_mutex_);
                                return partition_assignments_cache_.size();
                            }();
        }
    };
    PartitionLayout meta;
    ViewVersionId version = 0;
    ErrorCode err = EtcdViewStore::LoadClusterMeta(
        config_.cluster_namespace, meta, version);
    if (err != ErrorCode::OK || meta != layout_) {
        // Preserve the last known assignments on read failures.
        warn_stale_if_seen();
        return false;
    }
    std::vector<PartitionAssign> assigns;
    if (EtcdViewStore::LoadAllPartitionAssigns(
            config_.cluster_namespace, assigns, version,
            layout_.fixed_partitions()) != ErrorCode::OK) {
        warn_stale_if_seen();
        return false;
    }
    if (!assigns.empty()) {
        // 模型启用标记（只置位不回落）：数据面幽灵写告警的门控依据。
        partition_assignments_seen_.store(true, std::memory_order_relaxed);
    }

    std::map<uint32_t, PartitionAssign> next;
    for (auto& a : assigns) {
        next.emplace(a.partition_id, std::move(a));
    }

    std::lock_guard<std::mutex> lock(partition_assignments_mutex_);
    if (version < assignment_revision_) {
        return true;
    }
    // 归属变更可见性（仅变化时打印，锁内 diff 防并发交错误报）：
    //   模型启用 / 记录消失 → 单行事件日志；
    //   两者皆非空 → 聚合 partition 级 old→new（晋升 CAS / reshard / 人工改
    //   写的唯一观测点，G 条一行汇总，不逐 slot、不随 5s 周期刷屏）。
    if (!next.empty() && partition_assignments_cache_.empty()) {
        LOG(INFO)
            << "CvmController partition assignments model active: master_id="
            << config_.master_id << ", groups=" << layout_.assignment_count()
            << ", partitions=" << next.size();
    } else if (next.empty() && !partition_assignments_cache_.empty()) {
        LOG(WARNING) << "CvmController partition assignments records vanished "
                        "(rollback or cleanup): master_id="
                     << config_.master_id << ", previous_partitions="
                     << partition_assignments_cache_.size();
    } else {
        std::vector<std::string> changes;
        for (const auto& [partition_id, a] : next) {
            const auto it = partition_assignments_cache_.find(partition_id);
            if (it == partition_assignments_cache_.end()) {
                changes.push_back(std::to_string(partition_id) + ":+" +
                                  a.primary_id);
            } else if (it->second.primary_id != a.primary_id) {
                changes.push_back(std::to_string(partition_id) + ":" +
                                  it->second.primary_id + "->" +
                                  a.primary_id);
            }
        }
        for (const auto& [partition_id, a] : partition_assignments_cache_) {
            if (!next.count(partition_id)) {
                changes.push_back(std::to_string(partition_id) + ":" +
                                  a.primary_id + "->(removed)");
            }
        }
        if (!changes.empty()) {
            LOG(INFO)
                << "CvmController partition assignments ownership change: "
                   "master_id="
                << config_.master_id
                << ", groups=" << layout_.assignment_count() << ", ["
                << JoinIds(changes) << "]";
        }
    }
    partition_layout_loaded_ = true;
    partition_assignments_cache_ = std::move(next);
    assignment_revision_ = version;
    ring_snapshot_revision_ = version;
    ++assignment_generation_;
    return true;
}

int64_t CvmController::GetCachedAssignmentRevision() {
    std::lock_guard<std::mutex> lock(partition_assignments_mutex_);
    return assignment_revision_;
}

uint64_t CvmController::GetCachedAssignmentGeneration() {
    std::lock_guard<std::mutex> lock(partition_assignments_mutex_);
    return assignment_generation_;
}

bool CvmController::GetCachedPartitionAssign(uint32_t partition_id,
                                             PartitionAssign& out) {
    std::lock_guard<std::mutex> lock(partition_assignments_mutex_);
    const auto it = partition_assignments_cache_.find(partition_id);
    if (it == partition_assignments_cache_.end()) {
        return false;
    }
    out = it->second;
    return true;
}

bool CvmController::HasCachedPartitionLayout() {
    std::lock_guard<std::mutex> lock(partition_assignments_mutex_);
    return partition_layout_loaded_;
}

bool CvmController::HasCachedPartitionAssigns() {
    std::lock_guard<std::mutex> lock(partition_assignments_mutex_);
    return !partition_assignments_cache_.empty();
}

// ---- PartitionAssignmentsView（关系查询实现，语义与原散落谓词逐一对照）----

bool PartitionAssignmentsView::is_primary(const std::string& id) const {
    for (const auto& a : assigns_) {
        if (a.primary_id == id) return true;
    }
    return false;
}

bool PartitionAssignmentsView::is_migration_target(
    const std::string& id) const {
    // 仅 kMigrating 状态认 migrating_to（与原散落谓词的状态门控一致，
    // 防 kStable 残留值误判——当前 CAS 切 kStable 时强制清空该字段，
    // 门控为防御性保留）。
    for (const auto& a : assigns_) {
        if (!a.migrating_to_id.empty() && a.migrating_to_id == id) {
            return true;
        }
    }
    return false;
}

bool PartitionAssignmentsView::is_standby(const std::string& id,
                                          uint32_t* out_partition_id) const {
    for (const auto& a : assigns_) {
        for (const auto& s : a.standby_ids) {
            if (s == id) {
                if (out_partition_id) *out_partition_id = a.partition_id;
                return true;
            }
        }
    }
    return false;
}

bool PartitionAssignmentsView::is_assigned(const std::string& id) const {
    for (const auto& a : assigns_) {
        if (a.primary_id == id) return true;
        for (const auto& s : a.standby_ids) {
            if (s == id) return true;
        }
    }
    return is_migration_target(id);  // 含 kMigrating 状态门控
}

PartitionAssignmentsView CvmController::BuildPartitionAssignmentsView() {
    std::lock_guard<std::mutex> lock(partition_assignments_mutex_);
    std::vector<PartitionAssign> snapshot;
    snapshot.reserve(partition_assignments_cache_.size());
    for (const auto& [partition_id, assign] : partition_assignments_cache_) {
        snapshot.push_back(assign);  // map 按序遍历 = partition 升序
    }
    return PartitionAssignmentsView(std::move(snapshot),
                                    partition_layout_loaded_);
}

void CvmController::KeepaliveLoop() {
    const auto lease = lease_id_.load();
    while (running_.load() && lease == lease_id_.load()) {
        const auto sent = SteadyNowMs();
        if (EtcdHelper::KeepAliveOnce(lease, 800) == ErrorCode::OK &&
            lease == lease_id_.load()) {
            last_keepalive_ok_ms_.store(sent);
        }
        std::this_thread::sleep_for(kRegistrationKeepaliveInterval);
    }
}

bool CvmController::LoadOrderedMembers(std::vector<MasterRegistration>& out,
                                      ViewVersionId* read_revision) {
    std::vector<MasterRegistration> masters;
    ViewVersionId version = 0;
    ErrorCode err = EtcdViewStore::LoadAllMasters(config_.cluster_namespace,
                                                  masters, version);
    if (err != ErrorCode::OK) {
        LOG(WARNING) << "CvmController load masters failed: " << err
                     << ", master_id=" << config_.master_id;
        return false;
    }

    // 收集所有存活 master（含本机）作为候选，按「先到先得」排序：etcd
    // create_revision 升序（谁先注册谁排前），revision 缺失时回退 master_id。
    // create_revision 由 etcd 全局单调分配，不存在本地时钟偏差，节点/客户端
    // 可字节级一致地推导出相同 primary 序列（见 MasterRegistrationLess）。
    out.clear();
    out.reserve(masters.size());
    for (const auto& m : masters) {
        if (!m.master_id.empty()) {
            out.push_back(m);
        }
    }

    std::sort(out.begin(), out.end(), MasterRegistrationLess);
    if (read_revision) {
        *read_revision = version;
    }
    return true;
}

void CvmController::LogMembershipChange(
    const std::vector<MasterRegistration>& members) {
    std::vector<std::string> ids;
    ids.reserve(members.size());
    for (const auto& m : members) {
        if (!m.master_id.empty()) {
            ids.push_back(m.master_id);
        }
    }
    // LoadOrderedMembers 已按 create_revision 排序，ids 继承该顺序。成员集未变则不打
    // 日志（watch 可能因等值事件重复唤醒）。
    if (ids == last_member_ids_) {
        return;
    }

    std::set<std::string> prev(last_member_ids_.begin(), last_member_ids_.end());
    std::set<std::string> cur(ids.begin(), ids.end());
    std::vector<std::string> joined;
    std::vector<std::string> left;
    for (const auto& id : ids) {
        if (!prev.count(id)) {
            joined.push_back(id);
        }
    }
    for (const auto& id : last_member_ids_) {
        if (!cur.count(id)) {
            left.push_back(id);
        }
    }

    LOG(INFO) << "CvmController membership change: master_id="
              << config_.master_id << ", joined=" << JoinIds(joined)
              << ", left=" << JoinIds(left);

    last_member_ids_ = std::move(ids);
}

MasterRole CvmController::ComputeDesiredRole() {
    const auto view = BuildPartitionAssignmentsView();
    return view.is_primary(config_.master_id) ||
                   view.is_migration_target(config_.master_id)
               ? MasterRole::kPrimary
               : MasterRole::kStandby;
}

// Admin Metrics 拉取式低频只读视图：计数口径与 JoinAsStandby 一致
//（standby_ids 中任一成员存活即视为已配对）。uncovered 只度量
// 「primary 存活但零存活 standby」的稳态缺口；primary 死亡与迁移中
// 的 partition 属瞬态，单列不计入。
std::string CvmController::GetStandbyCoverageSummary() {
    std::vector<MasterRegistration> members;
    if (!LoadOrderedMembers(members) || members.empty()) {
        return "unavailable";
    }
    const PartitionAssignmentsView view = BuildPartitionAssignmentsView();
    if (!view.active()) {
        return "inactive";
    }
    int total = 0, covered = 0, primary_dead = 0, migrating = 0;
    for (const auto& a : view.assigns()) {
        ++total;
        if (a.primary_id.empty() || !IsMemberAlive(members, a.primary_id)) {
            ++primary_dead;
            continue;
        }
        if (static_cast<PartitionState>(a.state) ==
            PartitionState::kMigrating) {
            ++migrating;
            continue;
        }
        bool has_live_standby = false;
        for (const auto& sid : a.standby_ids) {
            if (IsMemberAlive(members, sid)) {
                has_live_standby = true;
                break;
            }
        }
        if (has_live_standby) {
            ++covered;
        }
    }
    return "partitions=" + std::to_string(total) + ", covered=" +
           std::to_string(covered) + ", uncovered=" +
           std::to_string(total - covered - primary_dead - migrating) +
           ", primary_dead=" + std::to_string(primary_dead) +
           ", migrating=" + std::to_string(migrating);
}

std::string CvmController::GetPrimaryAddress() {
    std::vector<MasterRegistration> members;
    if (!LoadOrderedMembers(members) || members.empty()) {
        return "";
    }
    // 排名第一的成员是集群中最早的 primary。若本机就是它，则无需（也不能）
    // 把自己当作回放源，返回空字符串让调用方保持纯 standby。
    if (members.front().master_id == config_.master_id) {
        return "";
    }
    return members.front().address;
}

ErrorCode CvmController::ReportPartitionReady(uint32_t partition_id, uint64_t epoch,
                                              bool history_lost) {
    if (IsSelfFenced()) {
        return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }
    PartitionAssign assign;
    if (!GetCachedPartitionAssign(partition_id, assign) ||
        assign.mod_revision <= 0 ||
        assign.epoch != epoch ||
        assign.state != static_cast<int32_t>(PartitionState::kMigrating) ||
        (assign.migrating_to_id.empty()
             ? assign.primary_id
             : assign.migrating_to_id) != config_.master_id) {
        return ErrorCode::STALE_ROUTE;
    }
    const auto key = PartitionReadyKey(config_.cluster_namespace, partition_id,
                                       layout_.fixed_partitions());
    const auto registration = registration_revision_.load();
    const auto value = PartitionReadyValue(
        config_.master_id, assign.mod_revision, registration, history_lost);
    const auto lease = lease_id_.load();
    std::lock_guard<std::mutex> lock(partition_ready_mutex_);
    const auto prior = reported_partition_ready_.find(partition_id);
    if (prior != reported_partition_ready_.end() && prior->second == value) {
        return ErrorCode::OK;
    }
    const auto err = EtcdHelper::PutWithLease(
        key.data(), key.size(), value.data(), value.size(), lease);
    if (err == ErrorCode::OK) {
        LOG(INFO) << "event=partition_ready_report partition_id=" << partition_id
                  << " status=" << (history_lost ? "history_lost" : "ready")
                  << " namespace=" << config_.cluster_namespace
                  << " master=" << config_.master_id << " epoch=" << epoch
                  << " assignment_rev=" << assign.mod_revision
                  << " registration_rev=" << registration;
        reported_partition_ready_.insert_or_assign(partition_id, value);
        leader_inputs_generation_.fetch_add(1);
        NotifyRebalanceControlChanged();
    }
    return err;
}

ErrorCode CvmController::ReportAdoptedPartitionsReady(
    std::span<const PartitionAssign> assignments) {
    if (IsSelfFenced()) return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    if (assignments.empty() ||
        assignments.size() > EtcdViewStore::kPartitionRecoveryBatchSize) {
        return ErrorCode::INVALID_PARAMS;
    }
    const auto& ns = config_.cluster_namespace;
    const auto registration = registration_revision_.load();
    const auto lease = lease_id_.load();
    if (registration <= 0 || lease == 0) {
        return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }
    std::vector<EtcdHelper::TxnCompare> compares{
        RegistrationCompare(ns, config_.master_id, registration)};
    std::vector<EtcdHelper::TxnPut> puts;
    std::vector<const PartitionAssign*> published;
    std::lock_guard<std::mutex> lock(partition_ready_mutex_);
    for (const auto& a : assignments) {
        if (a.primary_id != config_.master_id || a.mod_revision <= 0 ||
            a.state != static_cast<int32_t>(PartitionState::kMigrating) ||
            !a.migrating_to_id.empty()) {
            return ErrorCode::INVALID_PARAMS;
        }
        auto value = PartitionReadyValue(config_.master_id, a.mod_revision,
                                         registration, false);
        const auto prior = reported_partition_ready_.find(a.partition_id);
        if (prior != reported_partition_ready_.end() && prior->second == value) {
            continue;
        }
        compares.push_back({AssignmentKey(ns, a.partition_id, layout_.fixed_partitions()),
                            CvmCompare::kModRevisionEquals, {}, a.mod_revision});
        puts.push_back({PartitionReadyKey(ns, a.partition_id, layout_.fixed_partitions()),
                        std::move(value), false, lease});
        published.push_back(&a);
    }
    if (puts.empty()) return ErrorCode::OK;
    const auto error = EtcdHelper::TxnCompareAndPut(compares, puts);
    if (error != ErrorCode::OK) return error;
    for (size_t i = 0; i < published.size(); ++i) {
        const auto& a = *published[i];
        reported_partition_ready_.insert_or_assign(a.partition_id,
                                                  std::move(puts[i].value));
        LOG(INFO) << "event=partition_ready_report partition_id=" << a.partition_id
                  << " status=ready namespace=" << ns
                  << " master=" << config_.master_id << " epoch=" << a.epoch
                  << " assignment_rev=" << a.mod_revision
                  << " registration_rev=" << registration;
    }
    leader_inputs_generation_.fetch_add(1);
    NotifyRebalanceControlChanged();
    return ErrorCode::OK;
}

bool CvmController::StandbyMutualPairingEnabled() {
    return MutualPairingToggleEnabled();
}

CvmWriteFence CvmController::WriteFence() const {
    std::lock_guard<std::mutex> lock(leader_mutex_);
    if (!IsLeader() || leader_id_ != config_.master_id ||
        leader_create_revision_ != registration_revision_.load()) {
        return {};
    }
    return {leader_id_, leader_create_revision_, layout_.fixed_partitions(),
            leader_key_revision_};
}

bool CvmController::ReconcileAssignments(
    const std::vector<MasterRegistration>& members) {
    const auto fence = WriteFence();
    if (fence.term <= 0 || members.empty()) {
        return false;
    }
    const auto& ns = config_.cluster_namespace;
    const auto now = std::chrono::steady_clock::now();
    auto view = BuildPartitionAssignmentsView();
    const auto assignment_count = layout_.assignment_count();
    if (!view.layout_loaded()) {
        std::vector<std::pair<std::string, EtcdRevisionId>> identities;
        for (const auto& m : members) {
            identities.emplace_back(m.master_id, m.create_revision);
        }
        if (identities != bootstrap_members_) {
            bootstrap_members_ = std::move(identities);
            bootstrap_members_since_ = now;
        }
        if (now - bootstrap_members_since_ < config_.bootstrap_quiet_period) {
            return false;
        }
        if (EtcdViewStore::SaveClusterMeta(ns, layout_, fence) !=
                ErrorCode::OK ||
            !RefreshPartitionAssignmentsCache()) {
            return false;
        }
        view = BuildPartitionAssignmentsView();
    }
    if (members.size() > assignment_count &&
        members.size() != last_over_capacity_members_) {
        LOG(WARNING) << members.size() << " submasters for " << assignment_count
                     << " fixed partitions";
    }
    last_over_capacity_members_ = members.size();

    const auto& assignments = view.assigns();
    HAMetricManager::instance().update_submaster_runtime([&](auto& metrics) {
        metrics.assignments = assignments.size();
        metrics.expected_assignments = assignment_count;
    });
    if (assignments.size() != assignment_count &&
        now >= next_assignment_warning_) {
        LOG(WARNING) << "Partition assignment view incomplete, loaded="
                     << assignments.size() << ", expected=" << assignment_count;
        next_assignment_warning_ = now + std::chrono::seconds(30);
    }
    std::map<std::string, EtcdRevisionId> live;
    std::map<std::string, std::string> addresses;
    std::map<std::string, size_t> owner_load;
    for (const auto& m : members) {
        live[m.master_id] = m.create_revision;
        addresses[m.master_id] =
            m.host_id.empty() ? HostOfAddress(m.address) : m.host_id;
        owner_load[m.master_id] = 0;
    }
    std::set<uint32_t> existing;
    for (const auto& a : assignments) {
        existing.insert(a.partition_id);
        if (live.count(a.primary_id)) {
            ++owner_load[a.primary_id];
        }
    }
    std::map<std::pair<std::string, std::string>, size_t> host_pair_load;
    std::map<std::string, size_t> standby_host_load;
    std::map<std::string, size_t> standby_node_load;
    std::map<std::string, std::string> zones;
    const auto count_standby = [&](const std::string& owner,
                                   const std::string& standby) {
        ++host_pair_load[{addresses.at(owner), addresses.at(standby)}];
        ++standby_host_load[addresses.at(standby)];
        ++standby_node_load[standby];
    };
    for (const auto& member : members) {
        zones.emplace(member.master_id, member.availability_zone);
    }
    for (const auto& assignment : assignments) {
        if (!live.count(assignment.primary_id)) {
            continue;
        }
        for (const auto& standby : assignment.standby_ids) {
            if (live.count(standby) &&
                !SamePrimaryHost(assignment.primary_id, standby, addresses)) {
                count_standby(assignment.primary_id, standby);
            }
        }
    }
    const auto standby_for = [&](uint32_t partition_id,
                                 const std::string& owner) {
        std::vector<std::string> candidates;
        if (!StandbyMutualPairingEnabled() || members.size() <= 1) {
            return candidates;
        }
        const auto current = std::find_if(
            members.begin(), members.end(),
            [&](const MasterRegistration& m) { return m.master_id == owner; });
        if (current == members.end()) {
            return candidates;
        }
        std::set<std::string> used_hosts{addresses.at(owner)};
        std::set<std::string> used_zones{current->availability_zone};
        const auto select = [&](const std::string& id) {
            candidates.push_back(id);
            used_hosts.insert(addresses.at(id));
            used_zones.insert(zones.at(id));
        };
        const auto previous = std::lower_bound(
            assignments.begin(), assignments.end(), partition_id,
            [](const auto& assignment, uint32_t id) {
                return assignment.partition_id < id;
            });
        if (previous != assignments.end() &&
            previous->partition_id == partition_id) {
            for (const auto& id : previous->standby_ids) {
                if (candidates.size() == config_.standby_copies) {
                    break;
                }
                if (live.count(id) && !used_hosts.count(addresses.at(id))) {
                    select(id);
                    if (previous->primary_id != owner) {
                        count_standby(owner, id);
                    }
                }
            }
        }
        while (candidates.size() < config_.standby_copies) {
            const auto score = [&](const MasterRegistration& member) {
                const auto& host = addresses.at(member.master_id);
                const bool distinct_zone =
                    !current->availability_zone.empty() &&
                    !member.availability_zone.empty() &&
                    !used_zones.count(member.availability_zone);
                return std::tuple(!distinct_zone,
                                  host_pair_load[{addresses.at(owner), host}],
                                  standby_host_load[host],
                                  standby_node_load[member.master_id],
                                  member.create_revision, member.master_id);
            };
            const MasterRegistration* best = nullptr;
            for (const auto& member : members) {
                if (!used_hosts.count(addresses.at(member.master_id)) &&
                    (!best || score(member) < score(*best))) {
                    best = &member;
                }
            }
            if (!best) {
                break;
            }
            select(best->master_id);
            count_standby(owner, best->master_id);
        }
        return candidates;
    };
    size_t under_replicated = 0;
    const auto check_coverage = [&](const std::vector<std::string>& standbys) {
        if (StandbyMutualPairingEnabled() &&
            standbys.size() < config_.standby_copies) {
            ++under_replicated;
        }
    };
    const auto report_coverage = [&] {
        if (under_replicated != last_under_replicated_) {
            if (under_replicated != 0) {
                LOG(WARNING)
                    << "Partitions without the requested cross-host standby "
                       "count"
                    << ", partitions=" << under_replicated
                    << ", configured_standbys=" << config_.standby_copies;
            }
            last_under_replicated_ = under_replicated;
        }
    };
    bool changed = false;
    bool bootstrap_batch = false;
    if (layout_.fixed_partitions() && existing.size() < assignment_count) {
        RouteTable table;
        std::string raw;
        const auto err = EtcdViewStore::LoadRouteTable(ns, table, raw);
        if (err != ErrorCode::OK && err != ErrorCode::ETCD_KEY_NOT_EXIST) {
            return false;
        }
        bootstrap_batch = err == ErrorCode::ETCD_KEY_NOT_EXIST;
    }
    std::vector<PartitionAssign> initial_batch;
    for (uint32_t partition_id = 0;
         partition_id < assignment_count && running_.load();
         ++partition_id) {
        if (existing.count(partition_id)) {
            continue;
        }
        PartitionAssign initial;
        initial.partition_id = partition_id;
        initial.primary_id = members[partition_id % members.size()].master_id;
        initial.standby_ids = standby_for(partition_id, initial.primary_id);
        check_coverage(initial.standby_ids);
        initial.epoch = 1;
        if (bootstrap_batch) {
            initial_batch.push_back(std::move(initial));
            if (initial_batch.size() == 32) {
                if (EtcdViewStore::CreatePartitionAssignments(
                        ns, initial_batch, fence) != ErrorCode::OK) {
                    return changed;
                }
                changed = true;
                watchdog::HealthSocket::ReportCvmProgress();
                if (partition_id == 31 && existing.empty()) {
                    TestFailPoint::Wait("cvm_after_first_bootstrap_batch");
                }
                initial_batch.clear();
            }
            continue;
        }
        if (EtcdViewStore::CreatePartitionAssign(ns, initial, fence) !=
            ErrorCode::OK) {
            return changed;
        }
        changed = true;
        watchdog::HealthSocket::ReportCvmProgress();
    }
    if (!initial_batch.empty() && running_.load()) {
        if (EtcdViewStore::CreatePartitionAssignments(ns, initial_batch,
                                                      fence) != ErrorCode::OK) {
            return changed;
        }
        changed = true;
    }
    if (changed || bootstrap_batch) {
        report_coverage();
        return changed;
    }
    if (!oplog_fences_initialized_) {
        std::map<uint32_t, std::string> fences;
        if (EtcdViewStore::LoadPartitionOpLogFences(ns, fences) !=
            ErrorCode::OK) {
            return false;
        }
        for (const auto& a : assignments) {
            const auto current = fences.find(a.partition_id);
            if (current != fences.end() &&
                current->second ==
                    PartitionOpLogFenceValue(a.primary_id, a.epoch)) {
                continue;
            }
            PartitionAssign persisted;
            if (EtcdViewStore::CASSwitchPartitionOwner(
                    ns, a, a.primary_id, static_cast<PartitionState>(a.state),
                    a.migrating_to_id, persisted, nullptr, fence,
                    a.recovery_source_id) != ErrorCode::OK) {
                return changed;
            }
            changed = true;
        }
        oplog_fences_initialized_ = true;
    }
    std::set<uint32_t> reshard_partitions;
    for (const auto& intent : leader_intents_) {
        reshard_partitions.insert(intent.partition_id);
    }
    const auto ready = [&](const PartitionAssign& a, const std::string& id) {
        const auto term = live.find(id);
        if (term == live.end()) {
            return PartitionReadiness::kPending;
        }
        const auto report = leader_readiness_.find(a.partition_id);
        if (report == leader_readiness_.end() || a.mod_revision <= 0) {
            return PartitionReadiness::kPending;
        }
        return ClassifyPartitionReadiness(report->second, id, a.mod_revision,
                                          term->second);
    };
    const auto readiness_compare = [&](const PartitionAssign& assignment) {
        const auto report = leader_readiness_.find(assignment.partition_id);
        return EtcdHelper::TxnCompare{
            PartitionReadyKey(ns, assignment.partition_id,
                              layout_.fixed_partitions()),
            report == leader_readiness_.end() ? CvmCompare::kKeyNotExists
                                              : CvmCompare::kValueEquals,
            report == leader_readiness_.end() ? std::string{} : report->second};
    };
    const auto record_takeover = [&](const PartitionAssign& next,
                                     const std::string& previous_owner,
                                     TakeoverPath path, bool stalled_worker) {
        const auto record = std::make_pair(previous_owner, next.partition_id);
        const auto since = dead_primary_since_.find(record);
        LOG(INFO) << "event=partition_takeover partition_id=" << next.partition_id
                  << " path=" << TakeoverPathName(path) << " namespace=" << ns
                  << " from=" << previous_owner << " to=" << next.primary_id
                  << " old_epoch=" << next.epoch - 1 << " epoch=" << next.epoch
                  << " assignment_rev=" << next.mod_revision
                  << " leader_term=" << fence.term
                  << " replay_worker_stalled=" << stalled_worker
                  << " standby_count=" << next.standby_ids.size()
                  << " max_lag_batches=" << config_.standby_max_lag_batches
                  << " owner_absent_ms="
                  << std::chrono::duration_cast<std::chrono::milliseconds>(
                         now - since->second)
                         .count();
        ++owner_load[next.primary_id];
        leader_inputs_generation_.fetch_add(1);
        dead_primary_since_.erase(since);
        next_snapshot_check_[next.partition_id] = now;
    };

    std::vector<EtcdViewStore::PartitionRecoveryUpdate> recovery_updates;
    const auto commit_recovery_updates = [&] {
        if (recovery_updates.empty()) {
            return false;
        }
        const auto batch_result =
            EtcdViewStore::CASPartitionRecoveryBatch(ns, recovery_updates, fence);
        bool committed = false;
        for (const auto& update : recovery_updates) {
            auto result = batch_result;
            // A changed assignment or readiness report must not prevent
            // other partitions in the batch from making progress.
            if (result == ErrorCode::STALE_ROUTE && recovery_updates.size() > 1) {
                result = EtcdViewStore::CASPartitionRecoveryBatch(
                    ns, {&update, 1}, fence);
            }
            if (result == ErrorCode::OK) {
                committed = true;
                const auto& assignment = update.assignment;
                if (assignment.state ==
                    static_cast<int32_t>(PartitionState::kMigrating)) {
                    record_takeover(assignment, assignment.recovery_source_id,
                                    TakeoverPath::kWarmStandby, false);
                }
            } else if (result != ErrorCode::STALE_ROUTE) {
                LOG_EVERY_N(WARNING, 100)
                    << "Cannot commit partition recovery partition_id="
                    << update.assignment.partition_id << " error=" << result;
            }
        }
        recovery_updates.clear();
        if (committed) {
            // Yield to LeaderTick so it can reload membership, assignments and
            // Ready reports before the next bounded batch.
            NotifyRebalanceControlChanged();
        }
        return committed;
    };

    if (layout_.fixed_partitions()) {
        bool finalized = false;
        for (const auto& a : assignments) {
            if (a.state != static_cast<int32_t>(PartitionState::kMigrating) ||
                !a.migrating_to_id.empty() ||
                ready(a, a.primary_id) != PartitionReadiness::kReady) {
                continue;
            }
            PartitionAssign stable = a;
            stable.state = static_cast<int32_t>(PartitionState::kStable);
            stable.recovery_source_id.clear();
            recovery_updates.push_back(
                {std::move(stable),
                 {readiness_compare(a),
                  RegistrationCompare(ns, a.primary_id, live.at(a.primary_id))}});
            if (recovery_updates.size() ==
                EtcdViewStore::kPartitionRecoveryBatchSize) {
                finalized = commit_recovery_updates() || finalized;
            }
        }
        if (commit_recovery_updates() || finalized) {
            return true;
        }
    }

    RecoveryValues recovery_values;
    const RecoveryValues* recovery_snapshot = nullptr;
    bool confirming_failure = false;
    if (layout_.fixed_partitions()) {
        std::vector<std::string> keys;
        for (const auto& a : assignments) {
            if (live.count(a.primary_id)) continue;
            const auto record = std::make_pair(a.primary_id, a.partition_id);
            const auto since = dead_primary_since_.try_emplace(record, now).first;
            if (now - since->second < kOwnerAbsenceConfirmation) {
                confirming_failure = true;
            }
            if (!config_.enable_partition_oplog) continue;
            keys.push_back(BuildDurablePrefixKey(
                ns, PartitionOpLogSourceId(a.partition_id)));
            for (const auto& id : a.standby_ids) {
                if (!live.count(id)) continue;
                keys.push_back(PartitionSnapshotGapKey(ns, a.partition_id, id));
                keys.push_back(PartitionStandbyProgressKey(ns, a.partition_id, id));
                keys.push_back(PartitionStandbyStalledKey(ns, a.partition_id, id));
            }
        }
        if (!keys.empty() &&
            EtcdViewStore::LoadExactValues(keys, recovery_values) == ErrorCode::OK) {
            recovery_snapshot = &recovery_values;
        }
    }

    std::erase_if(replay_workers_, [&](const auto& entry) {
        return !live.contains(entry.first);
    });
    // At most one strong read per affected member in a reconciliation pass.
    // The registration lease alone does not say whether its replay loop ran.
    std::map<std::string, std::optional<EtcdHelper::TxnCompare>> worker_checks;
    const auto stalled_worker = [&](const std::string& id)
        -> const std::optional<EtcdHelper::TxnCompare>& {
        auto [check, first] = worker_checks.try_emplace(id);
        if (!first) return check->second;
        const auto term = live.at(id);
        const auto beat = ReadStandbyReplayValue(PartitionReplayWorkerKey(ns, id));
        if (!beat || !beat->value || *beat->value != static_cast<uint64_t>(term) ||
            beat->compare.expected_revision < term) {
            replay_workers_.erase(id);
            return check->second;
        }
        auto& observed = replay_workers_[id];
        const auto observed_at = std::chrono::steady_clock::now();
        const auto timeout = config_.replay_worker_stall_timeout;
        if (observed.registration != term ||
            observed.revision != beat->compare.expected_revision ||
            observed_at - observed.last_observed >= timeout) {
            observed = {term, beat->compare.expected_revision, observed_at,
                        observed_at};
        } else {
            observed.last_observed = observed_at;
        }
        if (observed_at - observed.unchanged_since >= timeout) {
            check->second = beat->compare;
        }
        return check->second;
    };
    std::map<std::string, bool> unmanaged_owner;
    const auto unmanaged_registration = [&](const std::string& id) {
        auto [it, inserted] = unmanaged_owner.try_emplace(id, false);
        if (inserted) {
            std::string value;
            EtcdRevisionId revision = 0, read_revision = 0;
            it->second = EtcdHelper::GetRevisioned(
                             watchdog::AdmissionKey(ns, id), false, value,
                             revision, read_revision) == ErrorCode::ETCD_KEY_NOT_EXIST;
        }
        return it->second;
    };
    std::vector<std::pair<const PartitionAssign*, std::vector<std::string>>>
        standby_repairs;
    for (const auto& a : assignments) {
        watchdog::HealthSocket::ReportCvmProgress();
        PartitionAssign result;
        const auto record = std::make_pair(a.primary_id, a.partition_id);
        const bool migrating =
            a.state == static_cast<int32_t>(PartitionState::kMigrating);
        const bool staging = migrating && (a.migrating_to_id.empty() ||
                                           a.migrating_to_id == a.primary_id);
        auto handoff = pending_handoffs_.find(a.partition_id);
        if (staging) {
            if (handoff == pending_handoffs_.end() ||
                handoff->second.owner != a.primary_id) {
                pending_handoffs_.insert_or_assign(
                    a.partition_id, PendingHandoff{a.primary_id, now});
            } else if (!handoff->second.overdue &&
                       now - handoff->second.since >
                           kPartitionHandoffWarningDelay) {
                handoff->second.overdue = true;
                const auto report = ready(a, a.primary_id);
                LOG(WARNING)
                    << "event=partition_handoff_overdue namespace=" << ns
                    << " partition_id=" << a.partition_id
                    << " owner=" << a.primary_id << " epoch=" << a.epoch
                    << " assignment_rev=" << a.mod_revision
                    << " leader_term=" << fence.term << " readiness="
                    << (report == PartitionReadiness::kReady ? "received"
                        : report == PartitionReadiness::kHistoryLost
                            ? "history_lost"
                            : "pending")
                    << " elapsed_ms="
                    << std::chrono::duration_cast<std::chrono::milliseconds>(
                           now - handoff->second.since)
                           .count();
                HAMetricManager::instance().update_submaster_runtime(
                    [](auto& metrics) { ++metrics.handoffs_overdue; });
            }
        } else {
            next_cold_start_warning_.erase(a.partition_id);
            if (handoff != pending_handoffs_.end()) {
                if (!migrating && handoff->second.owner == a.primary_id) {
                    const auto elapsed =
                        std::chrono::duration_cast<std::chrono::milliseconds>(
                            now - handoff->second.since);
                    HAMetricManager::instance().update_submaster_runtime(
                        [&](auto& metrics) {
                            ++metrics.handoffs_ready;
                            metrics.handoff_duration_ms += elapsed.count();
                        });
                }
                pending_handoffs_.erase(handoff);
            }
        }
        if (!live.count(a.primary_id)) {
            const auto since = dead_primary_since_.try_emplace(record, now).first;
            const auto elapsed = now - since->second;
            const bool confirming = elapsed < kOwnerAbsenceConfirmation;
            if (confirming &&
                (!layout_.fixed_partitions() || !config_.enable_partition_oplog ||
                 migrating || !a.migrating_to_id.empty())) {
                continue;
            }
            std::string next;
            bool has_live_standby = false;
            bool has_stalled_standby = false;
            bool has_stalled_worker = false;
            bool should_wait = false;
            std::set<std::string> failed_standbys;
            std::vector<EtcdHelper::TxnCompare> replay_compares;
            std::vector<EtcdHelper::TxnCompare> warm_compares;
            for (const auto& id : a.standby_ids) {
                const auto member = live.find(id);
                replay_compares.push_back(RegistrationCompare(
                    ns, id, member == live.end() ? 0 : member->second));
                if (member == live.end()) continue;
                has_live_standby = true;
                if (!config_.enable_partition_oplog) {
                    next = id;
                    break;
                }
                const auto gap = ReadStandbyGap(ns, a, id, recovery_snapshot);
                const auto progress = ReadStandbyReplayValue(
                    PartitionStandbyProgressKey(ns, a.partition_id, id),
                    recovery_snapshot);
                if ((!gap && gap.error() != ErrorCode::DESERIALIZE_FAIL) ||
                    !progress) {
                    // An unavailable read cannot prove the standby is stalled.
                    should_wait = true;
                    continue;
                }
                // A progress report or gap change racing the fallback must
                // be considered before choosing a different replay owner.
                if (gap) replay_compares.push_back(gap->compare);
                replay_compares.push_back(progress->compare);
                if (gap && gap->history_lost &&
                    (!progress->value ||
                     progress->compare.expected_revision <=
                         gap->compare.expected_revision)) {
                    failed_standbys.insert(id);
                    continue;
                }
                const auto stalled = ReadStandbyReplayValue(
                    PartitionStandbyStalledKey(ns, a.partition_id, id),
                    recovery_snapshot);
                if (!stalled) {
                    should_wait = true;
                    continue;
                }
                replay_compares.push_back(stalled->compare);
                if (stalled->value == a.epoch &&
                    stalled->compare.expected_revision >= member->second &&
                    stalled->compare.expected_revision >=
                        progress->compare.expected_revision) {
                    has_stalled_standby = true;
                    failed_standbys.insert(id);
                    continue;
                }
                if (const auto& worker = stalled_worker(id)) {
                    replay_compares.push_back(*worker);
                    has_stalled_worker = true;
                    has_stalled_standby = true;
                    failed_standbys.insert(id);
                    continue;
                }
                if (gap && !gap->history_lost &&
                    StandbyNearDurable(
                        ns, a, id, confirming ? 0 : config_.standby_max_lag_batches,
                        nullptr, &*gap, &*progress,
                                       recovery_snapshot)) {
                    next = id;
                    warm_compares.push_back(gap->compare);
                    warm_compares.push_back(stalled->compare);
                    break;
                }
                // A live standby without a confirmed stall can still catch up.
                should_wait = true;
            }
            const auto path = ChooseTakeoverPath(
                !next.empty(), has_live_standby, has_stalled_standby,
                should_wait);
            if (path == TakeoverPath::kWaitForStandby) {
                continue;
            }
            if (confirming) {
                // The unmanaged registration is removed on lease expiry or
                // shutdown. A watchdog may delete a managed registration before
                // the worker exits, so that path keeps the confirmation delay.
                if (path != TakeoverPath::kWarmStandby ||
                    !unmanaged_registration(a.primary_id)) {
                    continue;
                }
                warm_compares.push_back({watchdog::AdmissionKey(ns, a.primary_id),
                                         CvmCompare::kKeyNotExists, {}, 0});
            }
            if (path != TakeoverPath::kWarmStandby) {
                // Prefer a different live node when a standby has already
                // confirmed failure. Keep a last resort if every survivor
                // was a failed standby, so recovery can still report a gap.
                const auto replay_priority = [&](const auto& member) {
                    return std::make_pair(
                        failed_standbys.count(member.master_id) != 0 ||
                            (config_.enable_partition_oplog &&
                             stalled_worker(member.master_id).has_value()),
                        owner_load.at(member.master_id));
                };
                const auto least = std::min_element(
                    members.begin(), members.end(),
                    [&](const auto& left, const auto& right) {
                        return replay_priority(left) < replay_priority(right);
                    });
                next = least->master_id;
            }
            auto& takeover_compares = path == TakeoverPath::kWarmStandby
                                          ? warm_compares
                                          : replay_compares;
            takeover_compares.push_back(
                RegistrationCompare(ns, a.primary_id, 0));
            takeover_compares.push_back(
                RegistrationCompare(ns, next, live.at(next)));
            auto backups = standby_for(a.partition_id, next);
            if (layout_.fixed_partitions() && path == TakeoverPath::kWarmStandby) {
                PartitionAssign adoption = a;
                adoption.primary_id = next;
                adoption.standby_ids = std::move(backups);
                adoption.state = static_cast<int32_t>(PartitionState::kMigrating);
                adoption.migrating_to_id.clear();
                adoption.recovery_source_id = a.primary_id;
                ++adoption.epoch;
                recovery_updates.push_back(
                    {std::move(adoption), std::move(takeover_compares)});
                if (recovery_updates.size() ==
                    EtcdViewStore::kPartitionRecoveryBatchSize) {
                    changed = commit_recovery_updates() || changed;
                }
                continue;
            }
            const auto err = EtcdViewStore::CASSwitchPartitionOwner(
                ns, a, next, PartitionState::kMigrating, {}, result, &backups,
                fence, a.primary_id, true, nullptr, nullptr,
                std::move(takeover_compares));
            if (err == ErrorCode::OK) {
                record_takeover(result, a.primary_id, path, has_stalled_worker);
                changed = true;
            } else if (err != ErrorCode::STALE_ROUTE) {
                LOG_EVERY_N(WARNING, 100)
                    << "event=partition_takeover_failed namespace=" << ns
                    << " partition_id=" << a.partition_id
                    << " from=" << a.primary_id << " to=" << next
                    << " epoch=" << a.epoch
                    << " assignment_rev=" << a.mod_revision
                    << " leader_term=" << fence.term << " error=" << err;
            }
            continue;
        }
        dead_primary_since_.erase(record);
        if (migrating) {
            if (!a.migrating_to_id.empty()) {
                const bool installed = a.primary_id == a.migrating_to_id;
                if (ready(a, a.migrating_to_id) == PartitionReadiness::kReady &&
                    (installed || !config_.enable_partition_oplog ||
                     StandbyNearDurable(ns, a, a.migrating_to_id, 0))) {
                    auto backups =
                        standby_for(a.partition_id, a.migrating_to_id);
                    const std::vector<int64_t> no_failures;
                    std::vector<EtcdHelper::TxnCompare> compares{
                        readiness_compare(a),
                        RegistrationCompare(ns, a.migrating_to_id,
                                            live.at(a.migrating_to_id))};
                    if (!installed) {
                        compares.push_back(RegistrationCompare(
                            ns, a.primary_id, live.at(a.primary_id)));
                    }
                    if (EtcdViewStore::CASSwitchPartitionOwner(
                            ns, a, a.migrating_to_id,
                            installed ? PartitionState::kStable
                                      : PartitionState::kMigrating,
                            installed ? std::string{} : a.migrating_to_id,
                            result, &backups, fence, {}, installed, nullptr,
                            installed ? &no_failures : nullptr,
                            std::move(compares)) ==
                        ErrorCode::OK) {
                        LOG(INFO)
                            << "event=partition_migration "
                            << "partition_id=" << a.partition_id
                            << " phase=" << (installed ? "stable" : "cutover")
                            << " namespace=" << ns
                            << " target=" << a.migrating_to_id
                            << " epoch=" << result.epoch
                            << " leader_term=" << fence.term;
                        next_snapshot_check_[a.partition_id] = now;
                        changed = true;
                    }
                }
            } else {
                const auto status = ready(a, a.primary_id);
                if (status == PartitionReadiness::kReady) {
                    if (layout_.fixed_partitions()) {
                        continue;  // Ready recovery is handled before new takeovers.
                    }
                    const auto error = EtcdViewStore::CASSwitchPartitionOwner(
                        ns, a, a.primary_id, PartitionState::kStable,
                        {}, result, nullptr, fence, {}, true, nullptr, nullptr,
                        {readiness_compare(a), RegistrationCompare(
                            ns, a.primary_id, live.at(a.primary_id))});
                    changed = changed || error == ErrorCode::OK;
                } else if (status == PartitionReadiness::kPending &&
                           config_.enable_partition_oplog) {
                    const auto& worker = stalled_worker(a.primary_id);
                    if (!worker) continue;
                    const MasterRegistration* replacement = nullptr;
                    for (const auto& member : members) {
                        if (member.master_id == a.primary_id ||
                            stalled_worker(member.master_id)) {
                            continue;
                        }
                        if (!replacement ||
                            owner_load.at(member.master_id) <
                                owner_load.at(replacement->master_id)) {
                            replacement = &member;
                        }
                    }
                    if (!replacement) continue;
                    const auto& next = replacement->master_id;
                    auto backups = standby_for(a.partition_id, next);
                    const auto error = EtcdViewStore::CASSwitchPartitionOwner(
                        ns, a, next, PartitionState::kMigrating, {}, result,
                        &backups, fence, a.recovery_source_id, true, nullptr,
                        nullptr,
                        {readiness_compare(a), *worker,
                         RegistrationCompare(ns, a.primary_id,
                                             live.at(a.primary_id)),
                         RegistrationCompare(ns, next, replacement->create_revision)});
                    if (error == ErrorCode::OK) {
                        --owner_load[a.primary_id];
                        ++owner_load[next];
                        changed = true;
                        LOG(WARNING) << "event=partition_recovery_worker_stalled"
                                     << " partition_id=" << a.partition_id
                                     << " from=" << a.primary_id
                                     << " to=" << next << " epoch=" << result.epoch;
                    }
                } else if (status == PartitionReadiness::kHistoryLost) {
                    std::vector<EtcdHelper::TxnCompare> recovery_compares{
                        readiness_compare(a), RegistrationCompare(
                            ns, a.primary_id, live.at(a.primary_id))};
                    bool all_standbys_lost = true;
                    bool attempted_alternate = false;
                    for (const auto& sid : a.standby_ids) {
                        if (sid == a.primary_id) continue;
                        const auto member = live.find(sid);
                        if (member == live.end()) {
                            recovery_compares.push_back(
                                RegistrationCompare(ns, sid, 0));
                            continue;
                        }
                        const auto gap = ReadStandbyGap(ns, a, sid);
                        if (gap && gap->history_lost) {
                            recovery_compares.push_back(RegistrationCompare(
                                ns, sid, member->second));
                            recovery_compares.push_back(gap->compare);
                            continue;
                        }
                        all_standbys_lost = false;
                        EtcdHelper::TxnCompare durable_compare;
                        if (gap && StandbyNearDurable(ns, a, sid, 0,
                                                     &durable_compare,
                                                     &*gap)) {
                            auto backups = standby_for(a.partition_id, sid);
                            const auto error = EtcdViewStore::CASSwitchPartitionOwner(
                                ns, a, sid, PartitionState::kMigrating, {}, result,
                                &backups, fence, a.recovery_source_id, true,
                                nullptr, nullptr,
                                {readiness_compare(a), RegistrationCompare(
                                     ns, a.primary_id, live.at(a.primary_id)),
                                 RegistrationCompare(ns, sid, member->second),
                                 gap->compare, std::move(durable_compare)});
                            if (error == ErrorCode::OK) {
                                changed = true;
                                LOG(INFO) << "event=partition_recovery_alternate"
                                          << " partition_id=" << a.partition_id
                                          << " from=" << a.primary_id << " to=" << sid
                                          << " epoch=" << result.epoch;
                            }
                            attempted_alternate = true;
                            break;
                        }
                    }
                    // A live standby with unknown or incomplete replay can
                    // still recover. Require a gap report from each before
                    // discarding history, and compare them in the same CAS.
                    if (attempted_alternate || !all_standbys_lost) continue;
                    const auto key = BuildDurablePrefixKey(
                        ns, PartitionOpLogSourceId(a.partition_id));
                    std::string raw;
                    EtcdRevisionId revision = 0;
                    DurablePrefix cursor;
                    auto error =
                        EtcdHelper::Get(key.data(), key.size(), raw, revision);
                    const char* step = "read durable prefix";
                    if (error == ErrorCode::OK) {
                        step = "decode durable prefix";
                        if (!DecodeDurablePrefix(raw, &cursor) ||
                            cursor.batch_id == 0 || cursor.last_seq == 0 ||
                            cursor.batch_id == UINT64_MAX ||
                            cursor.last_seq == UINT64_MAX) {
                            error = ErrorCode::DESERIALIZE_FAIL;
                        }
                    }
                    if (error == ErrorCode::OK) {
                        step = "validate compaction floor";
                        const auto floor_key =
                            ha::BuildBatchOpLogSnapshotCompactionFloorKey(
                                ns, PartitionOpLogSourceId(a.partition_id));
                        std::string floor_raw;
                        const auto read =
                            EtcdHelper::Get(floor_key.data(), floor_key.size(),
                                            floor_raw, revision);
                        if (read == ErrorCode::OK) {
                            uint64_t floor = 0;
                            const auto end =
                                floor_raw.data() + floor_raw.size();
                            const auto parsed =
                                std::from_chars(floor_raw.data(), end, floor);
                            if (parsed.ec != std::errc{} || parsed.ptr != end ||
                                floor > cursor.batch_id) {
                                error = ErrorCode::DESERIALIZE_FAIL;
                            }
                        } else if (read != ErrorCode::ETCD_KEY_NOT_EXIST) {
                            error = read;
                        }
                    }
                    if (error == ErrorCode::OK) {
                        step = "commit cold start";
                        error = EtcdViewStore::CASSwitchPartitionOwner(
                            ns, a, a.primary_id, PartitionState::kMigrating, {},
                            result, nullptr, fence, a.recovery_source_id, true,
                            &raw, nullptr, std::move(recovery_compares));
                    }
                    if (error == ErrorCode::STALE_ROUTE) {
                        leader_inputs_generation_.fetch_add(1);
                        leader_ring_refresh_pending_ = true;
                    }
                    if (error == ErrorCode::OK) {
                        next_cold_start_warning_.erase(a.partition_id);
                        HAMetricManager::instance().update_submaster_runtime(
                            [](auto& metrics) { ++metrics.cold_starts; });
                        std::string estimate;
                        const auto estimate_key = PartitionObjectEstimateKey(
                            ns, a.partition_id, layout_.fixed_partitions());
                        if (EtcdHelper::Get(estimate_key.data(),
                                            estimate_key.size(), estimate,
                                            revision) != ErrorCode::OK) {
                            estimate = "unavailable";
                        }
                        LOG(ERROR)
                            << "Cold cache after missing partition history"
                            << " partition_id=" << a.partition_id
                            << ", owner=" << a.primary_id
                            << ", old_epoch=" << a.epoch
                            << ", new_epoch=" << result.epoch
                            << ", durable_batch=" << cursor.batch_id
                            << ", estimated_lost_objects=" << estimate;
                        next_snapshot_check_[a.partition_id] = now;
                        changed = true;
                    } else if (auto& next_warning =
                                   next_cold_start_warning_[a.partition_id];
                               now >= next_warning) {
                        // Keep the route fenced until a consistent cursor is
                        // available. Old records still use this stream.
                        next_warning = now + std::chrono::seconds(30);
                        LOG(ERROR)
                            << "Partition cold start blocked, partition_id="
                            << a.partition_id << ", owner=" << a.primary_id
                            << ", epoch=" << a.epoch << ", step=" << step
                            << ", error=" << error;
                        HAMetricManager::instance().update_submaster_runtime(
                            [](auto& metrics) {
                                ++metrics.cold_start_blocked;
                            });
                    }
                }
            }
            continue;
        }
        if (a.migrating_to_id.empty() &&
            !reshard_partitions.count(a.partition_id)) {
            auto backups = standby_for(a.partition_id, a.primary_id);
            check_coverage(backups);
            if (backups != a.standby_ids) {
                standby_repairs.emplace_back(&a, std::move(backups));
            }
        }
    }
    changed = commit_recovery_updates() || changed;
    // Repair standby placement after the owner changes have been published.
    // Existing healthy owners can continue serving during this work.
    if (!changed && !confirming_failure) {
        const auto limit = layout_.fixed_partitions()
                               ? std::min(standby_repairs.size(),
                                          EtcdViewStore::kPartitionRecoveryBatchSize)
                               : standby_repairs.size();
        // A standby-only repair burst must yield to incoming Ready reports.
        for (const auto& [assignment, backups] :
             std::span{standby_repairs}.first(limit)) {
            watchdog::HealthSocket::ReportCvmProgress();
            PartitionAssign result;
            changed = EtcdViewStore::CASSwitchPartitionOwner(
                          ns, *assignment, assignment->primary_id,
                          PartitionState::kStable, {}, result, &backups,
                          fence) == ErrorCode::OK ||
                      changed;
        }
        if (changed && limit < standby_repairs.size()) {
            NotifyRebalanceControlChanged();
        }
    }
    report_coverage();
    return changed;
}

void CvmController::ReconcileRole() {
    const MasterRole desired = ComputeDesiredRole();
    MasterRole current = current_role_.load();
    if (desired == current) {
        return;
    }
    // CAS：membership_thread_ 与 masters_watch_thread_ 并发调用时，仅一个
    // 线程执行角色迁移与通知，避免重复 OnRoleChanged。
    if (!current_role_.compare_exchange_strong(current, desired)) {
        return;
    }
    LOG(INFO) << "CvmController role decision: master_id=" << config_.master_id
              << ", current=" << static_cast<int32_t>(current)
              << ", desired=" << static_cast<int32_t>(desired);
    (void)EtcdViewStore::UpdateMasterRole(config_.cluster_namespace,
                                          config_.master_id, desired,
                                          registration_revision_.load());
    if (delegate_) {
        delegate_->OnRoleChanged(desired);
    }
}

void CvmController::MembershipLoop() {
    // Each producer still owns its existing key. Watch changes to the small
    // control inputs so a leader can reload them once per change or reconnect.
    const std::string keys[] = {
        PartitionReadyPrefix(config_.cluster_namespace,
                             layout_.fixed_partitions()),
        ReshardIntentPrefix(config_.cluster_namespace),
        RebalanceControlKey(config_.cluster_namespace),
        CvmLeaderKey(config_.cluster_namespace)};
    const auto election_watch_handle =
        keys[std::size(keys) - 1] + ":" + config_.master_id;
    struct Subscription {
        CvmController* controller{nullptr};
        std::atomic<bool> broken{true};
        bool armed{false};
        bool election{false};
    };
    Subscription subscriptions[std::size(keys)];
    const auto callback = [](void* ctx, const char*, size_t, const char*,
                             size_t, int event, int64_t) {
        auto& subscription = *static_cast<Subscription*>(ctx);
        if (event == kWatchEventBroken ||
            (subscription.election && event == kWatchEventCompacted)) {
            subscription.broken.store(true);
        }
        if (subscription.election) {
            if (event != kWatchEventProgress) {
                subscription.controller->NotifyRebalanceControlChanged();
            }
        } else {
            subscription.controller->leader_inputs_generation_.fetch_add(1);
            if (subscription.controller->IsLeader()) {
                subscription.controller->NotifyRebalanceControlChanged();
            }
        }
    };
    for (auto& subscription : subscriptions) {
        subscription.controller = this;
    }
    subscriptions[std::size(keys) - 1].election = true;
    while (running_.load()) {
        ReconcileRole();
        for (size_t i = 0; i < std::size(keys) && running_.load(); ++i) {
            auto& subscription = subscriptions[i];
            if (!subscription.broken.exchange(false)) {
                continue;
            }
            const auto& key = keys[i];
            const auto& handle = subscription.election ? election_watch_handle : key;
            if (subscription.armed) {
                (void)EtcdHelper::StopWatchWithPrefix(handle, kWatchStopTimeoutMs);
                subscription.armed = false;
                subscription.broken.store(false);
            }
            const auto error = subscription.election
                ? EtcdHelper::WatchKeyFromRevision(key, handle, 0,
                                                  &subscription, callback)
                : EtcdHelper::WatchWithPrefixFromRevision(
                      key.data(), key.size(), 0, &subscription, callback);
            if (error != ErrorCode::OK) {
                subscription.broken.store(true);
                continue;
            }
            subscription.armed = true;
            if (subscription.election) {
                NotifyRebalanceControlChanged();
            } else {
                leader_inputs_generation_.fetch_add(1);
                if (IsLeader()) {
                    NotifyRebalanceControlChanged();
                }
            }
        }
        std::unique_lock<std::mutex> lock(membership_mutex_);
        membership_cv_.wait_for(lock, config_.sync_interval,
                                [this] { return !running_.load(); });
    }
    for (size_t i = 0; i < std::size(keys); ++i) {
        if (subscriptions[i].armed) {
            const auto& handle =
                subscriptions[i].election ? election_watch_handle : keys[i];
            (void)EtcdHelper::StopWatchWithPrefix(handle, kWatchStopTimeoutMs);
        }
    }
}

bool CvmController::RefreshLeaderInputs() {
    const auto generation = leader_inputs_generation_.load();
    const auto now = std::chrono::steady_clock::now();
    if (generation == applied_leader_inputs_generation_ &&
        now < next_leader_inputs_refresh_) {
        return true;
    }
    const auto& ns = config_.cluster_namespace;
    ViewVersionId revision = 0;
    RebalanceControl control;
    std::string raw;
    std::vector<ReshardIntent> intents;
    std::map<uint32_t, std::string> readiness;
    const auto control_err = EtcdViewStore::LoadRebalanceControl(
        ns, control, raw, layout_.fixed_partitions());
    auto err = control_err;
    const char* stage = "rebalance_control";
    if (err == ErrorCode::OK || err == ErrorCode::ETCD_KEY_NOT_EXIST) {
        stage = "reshard_intents";
        err = EtcdViewStore::LoadAllReshardIntents(ns, intents, revision,
                                                   layout_.fixed_partitions());
    }
    if (err == ErrorCode::OK) {
        stage = "partition_readiness";
        err = EtcdViewStore::LoadPartitionReadiness(ns, readiness,
                                                    layout_.fixed_partitions());
    }
    if (err != ErrorCode::OK) {
        LOG_EVERY_N(WARNING, 120)
            << "event=cvm_control_read_failed namespace=" << ns
            << " master=" << config_.master_id << " stage=" << stage
            << " error=" << err;
        return false;
    }
    leader_control_ = std::move(control);
    leader_control_raw_ = std::move(raw);
    leader_control_absent_ = control_err == ErrorCode::ETCD_KEY_NOT_EXIST;
    leader_intents_ = std::move(intents);
    leader_readiness_ = std::move(readiness);
    applied_leader_inputs_generation_ = generation;
    next_leader_inputs_refresh_ = now + config_.sync_interval;
    return true;
}

std::string CvmController::GetLeaderId() const {
    std::lock_guard<std::mutex> lock(leader_mutex_);
    return leader_id_;
}

int64_t CvmController::GetMillisSinceLastKeepalive() const {
    return SteadyNowMs() - last_keepalive_ok_ms_.load();
}

bool CvmController::HasValidRegistration() const {
    const int64_t ttl_ms = config_.registration_lease_ttl_sec * 1000;
    const int64_t limit_ms =
        std::max<int64_t>(ttl_ms - config_.self_fence_margin.count(), 500);
    return running_.load() && !etcd_unavailable_.load() &&
           !keepalive_lost_.load() && GetMillisSinceLastKeepalive() < limit_ms;
}

bool CvmController::IsSelfFenced() const {
    return running_.load() &&
           (!HasValidRegistration() || !registration_reconciled_.load());
}

bool CvmController::CanServe() const {
    return running_.load() && !IsSelfFenced();
}

void CvmController::HealthLoop() {
    const auto key =
        MasterRegistrationKey(config_.cluster_namespace, config_.master_id);
    while (running_.load()) {
        const bool etcd_down = GetMillisSinceLastKeepalive() >= 1000 &&
                               !EtcdHelper::ProbeQuorum(key, 500);
        if (etcd_down) {
            registration_reconciled_.store(false);
        }
        watchdog::HealthSocket::ReportEtcd(!etcd_down);
        if (etcd_unavailable_.exchange(etcd_down) != etcd_down) {
            LOG(WARNING) << "event=cvm_etcd_health namespace="
                         << config_.cluster_namespace
                         << " master=" << config_.master_id
                         << " etcd_reachable=" << !etcd_down;
            NotifyRebalanceControlChanged();
        }
        std::this_thread::sleep_for(kLeaderProbeInterval);
    }
}

bool CvmController::ReRegister() {
    EtcdLeaseId new_lease = 0;
    ErrorCode err = EtcdHelper::GrantLease(config_.registration_lease_ttl_sec,
                                           new_lease);
    if (err != ErrorCode::OK) {
        return false;
    }
    MasterRegistration reg;
    reg.master_id = config_.master_id;
    reg.address = config_.address;
    reg.host_id =
        ClientHostIdentityConfig::FromEnvironment(config_.address).host_id;
    reg.availability_zone = config_.availability_zone;
    reg.snapshot_rpc_port = config_.snapshot_rpc_port;
    reg.role = static_cast<int32_t>(current_role_.load());
    reg.registered_at_ms =
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch())
            .count();
    EtcdRevisionId revision = 0;
    err = EtcdViewStore::RegisterMaster(config_.cluster_namespace, reg,
                                        new_lease, &revision);
    if (err != ErrorCode::OK) {
        (void)EtcdHelper::RevokeLease(new_lease);
        return false;
    }
    const auto old_lease = lease_id_.exchange(new_lease);
    if (keepalive_thread_.joinable()) {
        keepalive_thread_.join();
    }
    if (old_lease != 0) {
        (void)EtcdHelper::RevokeLease(old_lease);
    }
    registration_reconciled_.store(false);
    registration_revision_.store(revision);
    last_keepalive_ok_ms_.store(0);
    keepalive_thread_ = std::thread([this]() { KeepaliveLoop(); });
    if (RefreshPartitionAssignmentsCache()) {
        ReconcileRole();
        registration_reconciled_.store(true);
    }
    if (delegate_) {
        delegate_->OnMembershipChanged();
    }
    LOG(WARNING) << "CvmController re-registered after lease loss: master_id="
                 << config_.master_id << ", lease_id=" << lease_id_.load();
    return true;
}

bool CvmController::RefreshLeadership(const MasterRegistration* elected,
                                      EtcdRevisionId key_revision) {
    const std::string leader = elected ? elected->master_id : std::string{};
    const auto leader_rev = elected ? elected->create_revision : 0;
    const bool now_leader = elected && leader == config_.master_id &&
                            leader_rev == registration_revision_.load() &&
                            HasValidRegistration();
    bool same_election;
    {
        std::lock_guard<std::mutex> lock(leader_mutex_);
        same_election = key_revision == leader_key_revision_;
        if (leader != leader_id_ || !same_election) {
            LOG(INFO) << "CvmController leader changed: " << leader_id_
                      << " -> " << leader << " (term=" << leader_rev
                      << ", leader_revision=" << key_revision
                      << "), self=" << config_.master_id;
        }
        leader_id_ = leader;
        leader_create_revision_ = leader_rev;
        leader_key_revision_ = key_revision;
    }
    const bool was_leader = is_leader_.exchange(now_leader);
    if (now_leader && (!was_leader || !same_election)) {
        member_first_seen_.clear();
        rebalance_inflight_.clear();
        rebalance_standby_progress_.clear();
        observed_snapshots_.clear();
        bootstrap_members_.clear();
        dead_primary_since_.clear();
        replay_workers_.clear();
        pending_handoffs_.clear();
        next_cold_start_warning_.clear();
        next_assignment_warning_ = {};
        rebalance_paused_for_coverage_ = false;
        rebalance_requested_ = true;
        oplog_fences_initialized_ = false;
        route_table_checked_ = false;
        leader_inputs_generation_.fetch_add(1);
        // On an existing ring, wait for an authoritative image in the new term.
        leader_ring_refresh_pending_ = HasCachedPartitionLayout();
        LOG(INFO) << "CvmController became leader: master_id="
                  << config_.master_id << ", term=" << leader_rev;
    } else if (!now_leader && was_leader) {
        HAMetricManager::instance().update_submaster_runtime([](auto& metrics) {
            metrics.live_standby_copies = 0;
            metrics.expected_standby_copies = 0;
            metrics.under_replicated_partitions = 0;
            metrics.rebalance_paused_for_coverage = false;
            metrics.assignments = 0;
            metrics.expected_assignments = 0;
        });
        LOG(WARNING) << "CvmController lost leadership: master_id="
                     << config_.master_id;
    }
    return now_leader;
}

ErrorCode CvmController::PublishRouteTableIfMissing(
    const std::vector<MasterRegistration>& members) {
    const auto fence = WriteFence();
    if (fence.term <= 0) {
        return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }
    const auto& ns = config_.cluster_namespace;
    RouteTable current;
    std::string raw;
    const auto err = EtcdViewStore::LoadRouteTable(ns, current, raw);
    if (err == ErrorCode::OK) {
        return current.fixed_partitions() == layout_.fixed_partitions()
                   ? ErrorCode::OK
                   : ErrorCode::INVALID_VERSION;
    }
    if (err != ErrorCode::ETCD_KEY_NOT_EXIST) return err;
    PartitionLayout meta;
    ViewVersionId revision = 0;
    std::vector<PartitionAssign> assignments;
    if (EtcdViewStore::LoadClusterMeta(ns, meta, revision) != ErrorCode::OK ||
        meta != layout_ ||
        EtcdViewStore::LoadAllPartitionAssigns(ns, assignments, revision,
                                               layout_.fixed_partitions()) !=
            ErrorCode::OK ||
        assignments.size() != layout_.assignment_count()) {
        return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }
    auto next = BuildRouteTable(assignments, members, layout_);
    next.version = 1;
    return EtcdViewStore::PublishRouteTable(ns, next, {}, true, fence);
}

void CvmController::NotifyRebalanceControlChanged() {
    {
        std::lock_guard<std::mutex> lock(leader_cv_mutex_);
        leader_wake_ = true;
    }
    leader_cv_.notify_all();
}

RebalancePreview CvmController::GetRebalancePreview() {
    const auto fence = WriteFence();
    if (fence.term <= 0 || IsSelfFenced()) {
        return {"not_ready_as_leader", {}};
    }
    std::lock_guard<std::mutex> lock(rebalance_preview_mutex_);
    if (etcd_unavailable_.load() || rebalance_preview_term_ != fence.term ||
        rebalance_preview_generation_ != leader_inputs_generation_.load()) {
        return {};
    }
    return rebalance_preview_;
}

void CvmController::SetRebalancePreview(EtcdRevisionId term, const char* status,
                                        std::optional<RebalanceMove> move) {
    if (config_.http_port == 0) {
        return;
    }
    std::lock_guard<std::mutex> lock(rebalance_preview_mutex_);
    rebalance_preview_ = {status, std::move(move)};
    rebalance_preview_term_ = term;
    rebalance_preview_generation_ = applied_leader_inputs_generation_;
}

void CvmController::TryRebalance(
    const std::vector<MasterRegistration>& members) {
    const auto fence = WriteFence();
    const auto view = BuildPartitionAssignmentsView();
    if (fence.term <= 0 || members.empty()) {
        return;
    }
    if (!view.active()) {
        SetRebalancePreview(fence.term, "assignments_incomplete");
        return;
    }
    const auto& ns = config_.cluster_namespace;
    const auto& control = leader_control_;
    const auto& intents = leader_intents_;
    const auto now = std::chrono::steady_clock::now();
    const auto now_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                            std::chrono::system_clock::now().time_since_epoch())
                            .count();
    const auto failure_cutoff_ms =
        now_ms - std::chrono::duration_cast<std::chrono::milliseconds>(
                     kRebalanceFailureWindow)
                     .count();
    const auto recent_failure = [failure_cutoff_ms](int64_t timestamp_ms) {
        return timestamp_ms > 0 && timestamp_ms > failure_cutoff_ms;
    };
    std::set<std::pair<std::string, EtcdRevisionId>> live;
    std::map<std::string, std::string> live_hosts;
    for (const auto& m : members) {
        const auto identity = std::make_pair(m.master_id, m.create_revision);
        live.insert(identity);
        live_hosts.emplace(m.master_id, m.host_id.empty()
                                            ? HostOfAddress(m.address)
                                            : m.host_id);
        if (member_first_seen_.try_emplace(identity, now).second) {
            rebalance_requested_ = true;
        }
    }
    std::erase_if(member_first_seen_,
                  [&](const auto& item) { return !live.count(item.first); });

    std::set<uint32_t> inflight;
    std::set<std::string> receiving;
    std::map<uint32_t, std::string> planned_targets;
    bool recovering = false;
    for (const auto& assignment : view.assigns()) {
        // Takeover stages the new owner without a migration target. Only
        // planned moves reserve the rebalance budget and a receiver slot.
        if (!assignment.migrating_to_id.empty()) {
            inflight.insert(assignment.partition_id);
            receiving.insert(assignment.migrating_to_id);
            planned_targets.emplace(assignment.partition_id,
                                    assignment.migrating_to_id);
        } else if (assignment.state ==
                   static_cast<int32_t>(PartitionState::kMigrating)) {
            recovering = true;
        }
    }
    const auto find_assignment = [&](uint32_t id) -> const PartitionAssign* {
        const auto& assignments = view.assigns();
        const auto it =
            std::lower_bound(assignments.begin(), assignments.end(), id,
                             [](const auto& assignment, uint32_t value) {
                                 return assignment.partition_id < value;
                             });
        return it != assignments.end() && it->partition_id == id ? &*it
                                                                  : nullptr;
    };
    for (const auto& intent : intents) {
        inflight.insert(intent.partition_id);
        receiving.insert(intent.target_primary_id);
        planned_targets.insert_or_assign(intent.partition_id,
                                         intent.target_primary_id);
        const auto since =
            rebalance_inflight_.try_emplace(intent.partition_id, now).first;
        const auto* assignment = find_assignment(intent.partition_id);
        if (!assignment) {
            continue;
        }
        const auto& current = *assignment;
        if (current.primary_id == intent.target_primary_id &&
            current.migrating_to_id == current.primary_id &&
            (!IsMemberAlive(members, intent.source_primary_id) ||
             now - since->second > kRebalanceInflightTimeout)) {
            PartitionAssign adoption;
            if (EtcdViewStore::CASSwitchPartitionOwner(
                    ns, current, current.primary_id, PartitionState::kMigrating,
                    std::string{}, adoption, nullptr, fence,
                    intent.source_primary_id, true) == ErrorCode::OK) {
                LOG(WARNING) << "Recovering interrupted post-cutover migration "
                             << "from the partition OpLog, partition_id="
                             << current.partition_id;
            }
            continue;
        }
        if (current.primary_id != intent.source_primary_id) {
            continue;
        }
        const bool failed = !IsMemberAlive(members, intent.target_primary_id) ||
                            now - since->second > kRebalanceInflightTimeout;
        if (failed) {
            auto failures = current.migration_failures_ms;
            std::erase_if(failures, [&](int64_t timestamp_ms) {
                return !recent_failure(timestamp_ms);
            });
            failures.push_back(now_ms);
            std::sort(failures.begin(), failures.end());
            if (failures.size() > kRebalanceMaxFailures) {
                failures.erase(failures.begin(),
                               failures.end() - kRebalanceMaxFailures);
            }
            PartitionAssign rollback;
            if (EtcdViewStore::CASSwitchPartitionOwner(
                    ns, current, current.primary_id, PartitionState::kStable,
                    {}, rollback, nullptr, fence, {}, true, nullptr,
                    &failures) == ErrorCode::OK) {
                leader_inputs_generation_.fetch_add(1);
                rebalance_requested_ = true;
                LOG(WARNING)
                    << "Partition migration rolled back partition_id="
                    << intent.partition_id
                    << ", failures=" << failures.size() << ", auto_pinned="
                    << (failures.size() >= kRebalanceMaxFailures);
            }
        } else if (current.state ==
                   static_cast<int32_t>(PartitionState::kStable)) {
            PartitionAssign updated;
            auto backups = current.standby_ids;
            const auto& target = intent.target_primary_id;
            if (current.migrating_to_id != target) {
                if (std::find(backups.begin(), backups.end(), target) ==
                    backups.end()) {
                    backups.push_back(target);
                }
                (void)EtcdViewStore::CASSwitchPartitionOwner(
                    ns, current, current.primary_id, PartitionState::kStable,
                    target, updated, &backups, fence);
            } else if ((!config_.enable_partition_oplog ||
                        StandbyNearDurable(ns, current, target,
                                           config_.standby_max_lag_batches)) &&
                       ReceiverMountReady(ns, current.primary_id, target)) {
                (void)EtcdViewStore::CASSwitchPartitionOwner(
                    ns, current, current.primary_id, PartitionState::kMigrating,
                    target, updated, nullptr, fence);
            }
        }
    }
    std::erase_if(rebalance_inflight_, [&](const auto& item) {
        return !inflight.count(item.first);
    });
    const bool forced = control.request_seq != last_rebalance_request_seq_;
    last_rebalance_request_seq_ = control.request_seq;
    rebalance_requested_ = rebalance_requested_ || forced;

    RebalanceControl next = control;
    std::erase_if(next.manual_queue, [&](const auto& request) {
        if (inflight.size() >= config_.rebalance_max_inflight ||
            receiving.count(request.target_id)) {
            return false;
        }
        if (inflight.count(request.partition_id)) {
            return std::any_of(
                intents.begin(), intents.end(), [&](const auto& intent) {
                    return intent.partition_id == request.partition_id &&
                           intent.target_primary_id == request.target_id;
                });
        }
        std::string detail;
        const auto* assignment = find_assignment(request.partition_id);
        if (assignment &&
            assignment->state ==
                static_cast<int32_t>(PartitionState::kMigrating)) {
            return false;
        }
        const auto err = assignment
                             ? StartPartitionMigration(*assignment, members,
                                                       request.target_id,
                                                       request.force, detail)
                             : ErrorCode::ETCD_KEY_NOT_EXIST;
        if (err == ErrorCode::OK &&
            detail != "target already owns this partition") {
            inflight.insert(request.partition_id);
            receiving.insert(request.target_id);
            planned_targets.insert_or_assign(request.partition_id,
                                             request.target_id);
        }
        if (err == ErrorCode::INVALID_PARAMS ||
            err == ErrorCode::ETCD_KEY_NOT_EXIST) {
            LOG(WARNING) << "Cannot execute queued migration partition_id="
                         << request.partition_id
                         << " target=" << request.target_id
                         << " detail=" << detail;
            return true;
        }
        return err == ErrorCode::OK;
    });
    if (next.manual_queue.size() != control.manual_queue.size()) {
        (void)EtcdViewStore::CASRebalanceControl(
            ns, next, leader_control_raw_, leader_control_absent_, &fence);
        leader_inputs_generation_.fetch_add(1);
    }

    size_t live_standbys = 0;
    size_t expected_standbys = 0;
    size_t under_replicated = 0;
    if (config_.standby_copies > 0 && StandbyMutualPairingEnabled()) {
        expected_standbys = static_cast<size_t>(layout_.assignment_count()) *
                            config_.standby_copies;
        std::vector<std::string_view> hosts;
        hosts.reserve(config_.standby_copies);
        for (const auto& assignment : view.assigns()) {
            hosts.clear();
            const auto primary = live_hosts.find(assignment.primary_id);
            for (const auto& id : assignment.standby_ids) {
                const auto standby = live_hosts.find(id);
                if (standby != live_hosts.end() &&
                    id != assignment.primary_id &&
                    (primary == live_hosts.end() ||
                     standby->second != primary->second) &&
                    std::find(hosts.begin(), hosts.end(), standby->second) ==
                        hosts.end()) {
                    hosts.emplace_back(standby->second);
                    if (hosts.size() == config_.standby_copies) {
                        break;
                    }
                }
            }
            live_standbys += hosts.size();
            under_replicated += hosts.size() < config_.standby_copies;
        }
    }
    const bool low_coverage = live_standbys * 2 < expected_standbys;
    HAMetricManager::instance().update_submaster_runtime([&](auto& metrics) {
        metrics.live_standby_copies = live_standbys;
        metrics.expected_standby_copies = expected_standbys;
        metrics.under_replicated_partitions = under_replicated;
        metrics.rebalance_paused_for_coverage = low_coverage;
    });
    if (low_coverage != rebalance_paused_for_coverage_) {
        LOG(WARNING) << "Automatic rebalance standby coverage "
                     << (low_coverage ? "below threshold" : "restored")
                     << ", live=" << live_standbys
                     << ", expected=" << expected_standbys;
        rebalance_paused_for_coverage_ = low_coverage;
        rebalance_requested_ = true;
    }

    const char* blocked = nullptr;
    if (control.paused) {
        blocked = "paused";
    } else if (view.assigns().size() != layout_.assignment_count()) {
        blocked = "assignments_incomplete";
    } else if (low_coverage) {
        blocked = "insufficient_standby_coverage";
    } else if (inflight.size() >= config_.rebalance_max_inflight) {
        blocked = "migration_budget_full";
    }
    if (blocked) {
        SetRebalancePreview(fence.term, blocked);
        return;
    }
    if (!rebalance_requested_ && config_.http_port == 0) {
        return;
    }
    RebalanceInput input;
    input.assigns = view.assigns();
    input.members = members;
    input.pinned_partitions = inflight;
    input.planned_targets = std::move(planned_targets);
    input.host_of = std::move(live_hosts);
    if (layout_.fixed_partitions()) {
        if (now >= next_rebalance_progress_refresh_) {
            rebalance_standby_progress_.clear();
            next_rebalance_progress_refresh_ = now + config_.sync_interval;
        }
        input.standby_near_durable = [&](uint32_t id, const std::string& sid) {
            auto [progress, inserted] =
                rebalance_standby_progress_.try_emplace(
                    std::make_pair(id, sid), false);
            if (inserted) {
                const auto* assignment = find_assignment(id);
                progress->second = assignment && StandbyNearDurable(
                    ns, *assignment, sid, config_.standby_max_lag_batches);
            }
            return progress->second;
        };
    }
    for (const auto& p : control.pinned)
        input.pinned_partitions.insert(p.partition_id);
    bool awaiting_failure_expiry = false;
    for (const auto& assignment : input.assigns) {
        const auto& failures = assignment.migration_failures_ms;
        if (std::count_if(failures.begin(), failures.end(), recent_failure) >=
            kRebalanceMaxFailures) {
            input.pinned_partitions.insert(assignment.partition_id);
            awaiting_failure_expiry = true;
        }
    }
    bool awaiting_member = false;
    for (const auto& m : members) {
        if (now - member_first_seen_.at({m.master_id, m.create_revision}) >=
            config_.rebalance_join_stable) {
            input.stable_members.insert(m.master_id);
            if (!receiving.count(m.master_id)) {
                input.eligible_receivers.insert(m.master_id);
            }
        } else {
            awaiting_member = true;
        }
    }
    if (input.eligible_receivers.empty()) {
        SetRebalancePreview(fence.term, "no_eligible_receiver");
        return;
    }
    const auto move = layout_.fixed_partitions()
                          ? PlanPartitionRebalanceStep(input)
                          : PlanLegacyRebalanceStep(input);
    SetRebalancePreview(fence.term, move ? "eligible" : "no_eligible_move",
                        move);
    if (!rebalance_requested_) {
        return;
    }
    if (!move) {
        rebalance_requested_ = awaiting_member || !inflight.empty() ||
                               recovering || awaiting_failure_expiry;
        if (!rebalance_requested_) {
            std::map<std::string, size_t> owners;
            for (const auto& id : input.stable_members) {
                owners.emplace(id, 0);
            }
            for (const auto& assignment : input.assigns) {
                if (auto it = owners.find(assignment.primary_id);
                    it != owners.end()) {
                    ++it->second;
                }
            }
            const auto counts = std::minmax_element(
                owners.begin(), owners.end(), [](const auto& a, const auto& b) {
                    return a.second < b.second;
                });
            if (!owners.empty() &&
                counts.second->second - counts.first->second > 1) {
                LOG(WARNING) << "Partition rebalance has no eligible move"
                             << ", least_loaded=" << counts.first->first
                             << ", least_partitions=" << counts.first->second
                             << ", most_loaded=" << counts.second->first
                             << ", most_partitions=" << counts.second->second;
            }
        }
        return;
    }
    std::string detail;
    const auto* assignment = find_assignment(move->partition_id);
    if (!assignment) {
        return;
    }
    const auto err = StartPartitionMigration(*assignment, members,
                                             move->receiver_id, false, detail);
    if (err != ErrorCode::OK) {
        LOG(WARNING) << "Cannot start rebalance partition_id="
                     << move->partition_id
                     << " detail=" << detail;
    }
}

ErrorCode CvmController::StartPartitionMigration(
    const PartitionAssign& assign,
    const std::vector<MasterRegistration>& members,
    const std::string& target_id, bool force, std::string& detail) {
    detail.clear();
    if (target_id.empty() || assign.mod_revision <= 0) {
        detail = "missing target or assignment revision";
        return ErrorCode::INVALID_PARAMS;
    }
    if (assign.primary_id == target_id) {
        detail = "target already owns this partition";
        return ErrorCode::OK;
    }
    if (static_cast<PartitionState>(assign.state) ==
        PartitionState::kMigrating) {
        if (assign.migrating_to_id == target_id) {
            detail = "migration in progress";
            return ErrorCode::OK;
        }
        detail = "another migration in progress on this partition";
        return ErrorCode::ETCD_TRANSACTION_FAIL;
    }
    if (!IsMemberAlive(members, target_id)) {
        detail = "target not a live master";
        return ErrorCode::INVALID_PARAMS;
    }
    if (!IsMemberAlive(members, assign.primary_id)) {
        detail = "source primary not alive (handled by recovery paths)";
        return ErrorCode::INVALID_PARAMS;
    }
    if (!force) {
        std::map<std::string, std::string> address_by_master;
        for (const auto& m : members) {
            address_by_master.emplace(
                m.master_id,
                m.host_id.empty() ? HostOfAddress(m.address) : m.host_id);
        }
        for (const auto& sid : assign.standby_ids) {
            if (sid != target_id &&
                SamePrimaryHost(sid, target_id, address_by_master)) {
                detail = "target shares host with a standby of this partition";
                return ErrorCode::INVALID_PARAMS;
            }
        }
    }

    const ReshardIntent intent{assign.partition_id, assign.primary_id,
                               target_id};
    const auto fence = WriteFence();
    const auto err = EtcdViewStore::CreateReshardIntent(
        config_.cluster_namespace, intent, fence, assign.mod_revision);
    if (err == ErrorCode::OK) {
        LOG(INFO) << "event=partition_migration_intent partition_id="
                  << assign.partition_id << " from=" << assign.primary_id
                  << " to=" << target_id
                  << " namespace=" << config_.cluster_namespace
                  << " epoch=" << assign.epoch
                  << " assignment_rev=" << assign.mod_revision
                  << " leader_term=" << fence.term;
        leader_inputs_generation_.fetch_add(1);
        detail = "migration queued";
    } else {
        detail = "could not persist migration intent";
    }
    return err;
}

void CvmController::ScheduleSnapshots(
    const std::vector<MasterRegistration>& members) {
    using namespace std::chrono;
    const auto now = steady_clock::now();
    if (now < next_snapshot_scan_) {
        return;
    }
    next_snapshot_scan_ = now + seconds(5);
    const auto fence = WriteFence();
    if (fence.term <= 0) {
        return;
    }
    const auto& ns = config_.cluster_namespace;
    const auto wall_ms =
        duration_cast<milliseconds>(system_clock::now().time_since_epoch())
            .count();
    const auto interval =
        seconds(std::max<uint64_t>(1, config_.snapshot_interval_seconds));
    if (layout_.fixed_partitions() && now >= next_etcd_alarm_probe_) {
        next_etcd_alarm_probe_ = now + seconds(30);
        bool pressure_observed = false;
        if (const auto quota = config_.etcd_backend_quota_bytes; quota > 0) {
            const auto bytes = EtcdHelper::MaxBackendBytes(500);
            if (bytes) {
                const auto threshold = quota - quota / 5;
                const bool near_quota = *bytes >= threshold;
                if (near_quota && !etcd_near_quota_) {
                    LOG(WARNING) << "event=cvm_etcd_near_quota namespace=" << ns
                                 << " backend_bytes=" << *bytes
                                 << " quota_bytes=" << quota
                                 << " leader_term=" << fence.term;
                }
                etcd_near_quota_ = near_quota;
                pressure_observed = near_quota;
            }
        }
        const auto alarm = EtcdHelper::HasNoSpaceAlarm(500);
        if (alarm) {
            if (*alarm && !etcd_no_space_) {
                LOG(ERROR) << "event=cvm_etcd_no_space namespace=" << ns
                           << " leader_term=" << fence.term
                           << " snapshots_enabled=" << config_.enable_snapshots;
            }
            etcd_no_space_ = *alarm;
            pressure_observed = pressure_observed || *alarm;
        }
        if (pressure_observed) {
            if (now >= snapshot_pressure_until_) {
                snapshot_pressure_started_ms_ = wall_ms;
            }
            // Retain pending work after the alarm clears. etcd can reject
            // snapshot job writes while its hard alarm is active.
            snapshot_pressure_until_ = now + std::max(interval, seconds(60));
        }
    }
    const bool pressure = now < snapshot_pressure_until_;
    const auto view = BuildPartitionAssignmentsView();
    std::vector<std::pair<PartitionSnapshotJob, std::string>> jobs;
    if (config_.enable_snapshots &&
        EtcdViewStore::LoadPartitionSnapshotJobs(
            ns, jobs, layout_.fixed_partitions()) != ErrorCode::OK) {
        return;
    }
    std::map<uint32_t, PartitionSnapshotTrigger> triggers;
    if (config_.enable_snapshots && layout_.fixed_partitions() &&
        EtcdViewStore::LoadPartitionSnapshotTriggers(ns, triggers) !=
            ErrorCode::OK) {
        LOG_EVERY_N(WARNING, 12)
            << "event=partition_snapshot_triggers_unavailable namespace=" << ns;
    }
    const auto replay_gap = [&](const PartitionAssign& assignment,
                                const std::string& master_id) -> ViewVersionId {
        const auto trigger = triggers.find(assignment.partition_id);
        if (trigger == triggers.end()) return 0;
        const auto entry = trigger->second.gaps.find(master_id);
        return entry != trigger->second.gaps.end() &&
                       IsCurrentReplayGap(assignment, entry->second.owner_epoch)
                   ? entry->second.revision
                   : 0;
    };
    std::set<uint32_t> inflight;
    std::set<std::string> executors;
    for (const auto& [job, raw] : jobs) {
        PartitionAssign assignment;
        const bool valid =
            GetCachedPartitionAssign(job.partition_id, assignment) &&
            assignment.epoch == job.owner_epoch &&
            job.leader_term == fence.term &&
            IsMemberAlive(members, job.executor_id) &&
            replay_gap(assignment, job.executor_id) == 0;
        std::string latest_raw;
        EtcdRevisionId revision = 0;
        const auto source = PartitionOpLogSourceId(job.partition_id);
        const auto key = ha::BuildBatchOpLogSnapshotLatestKey(ns, source);
        if (valid) {
            (void)EtcdHelper::Get(key.data(), key.size(), latest_raw, revision);
        }
        const auto latest = ha::DecodeBatchOpLogSnapshotDescriptor(latest_raw);
        const bool complete = latest &&
                              latest->producer_view_version ==
                                  static_cast<ViewVersionId>(job.owner_epoch) &&
                              latest->created_at_ms >= job.created_at_ms;
        const bool expired = wall_ms - job.created_at_ms >
                             duration_cast<milliseconds>(minutes(10)).count();
        if ((!valid || complete || expired || job.failed) &&
            EtcdViewStore::UpdatePartitionSnapshotJob(ns, job, fence, &raw) ==
                ErrorCode::OK) {
            const auto retry = now + (job.failed ? seconds(60) : seconds(30));
            next_snapshot_check_[job.partition_id] = retry;
            if (job.failed || (expired && !complete)) {
                snapshot_retry_at_[job.partition_id] = retry;
            }
            if (valid && expired && !complete && !job.failed) {
                LOG(ERROR) << "Partition snapshot job expired, partition_id="
                           << job.partition_id
                           << ", executor=" << job.executor_id;
                HAMetricManager::instance().update_submaster_runtime(
                    [](auto& metrics) { ++metrics.snapshot_jobs_expired; });
            }
            continue;
        }
        inflight.insert(job.partition_id);
        executors.insert(job.executor_id);
    }

    for (const auto& assignment : view.assigns()) {
        const bool stable = assignment.state ==
                            static_cast<int32_t>(PartitionState::kStable);
        if (!stable && (!assignment.migrating_to_id.empty() ||
                        replay_gap(assignment, assignment.primary_id) == 0)) {
            continue;
        }
        std::vector<std::string> standbys;
        for (const auto& id : assignment.standby_ids) {
            if (IsMemberAlive(members, id)) {
                standbys.push_back(id);
            }
        }
        const auto initial =
            now + seconds((static_cast<uint64_t>(assignment.partition_id) *
                           2654435761u) %
                          interval.count());
        auto [due, first] =
            next_snapshot_check_.try_emplace(assignment.partition_id, initial);
        if (standbys.empty()) {
            no_backup_since_.try_emplace(assignment.partition_id, now);
        } else {
            no_backup_since_.erase(assignment.partition_id);
            no_backup_alerted_.erase(assignment.partition_id);
        }
        const auto id = assignment.partition_id;
        const auto trigger = triggers.find(id);
        const auto byte_batch = trigger == triggers.end()
                                    ? 0
                                    : trigger->second.byte_threshold_batch;
        const auto gap_of = [&](const std::string& reporter) {
            return replay_gap(assignment, reporter);
        };
        auto gap_revision = gap_of(assignment.primary_id);
        for (const auto& sid : standbys) {
            gap_revision = std::max(gap_revision, gap_of(sid));
        }
        auto& observed = observed_snapshots_[id];
        const bool urgent = byte_batch > observed.batch ||
                            gap_revision > observed.revision ||
                            (pressure && observed.created_at_ms <
                                             snapshot_pressure_started_ms_);
        const auto retry = snapshot_retry_at_.find(id);
        const bool periodic_check = now >= due->second;
        if (inflight.count(id) ||
            (retry != snapshot_retry_at_.end() && now < retry->second) ||
            (!periodic_check &&
             (!urgent || !config_.enable_snapshots ||
              inflight.size() >= config_.snapshot_max_inflight))) {
            continue;
        }
        if (retry != snapshot_retry_at_.end()) snapshot_retry_at_.erase(retry);
        if (periodic_check) due->second = now + std::min(interval, seconds(30));
        const auto source = PartitionOpLogSourceId(assignment.partition_id);
        const auto key = ha::BuildBatchOpLogSnapshotLatestKey(ns, source);
        std::string raw;
        EtcdRevisionId revision = 0;
        EtcdRevisionId latest_mod = 0;
        const auto load =
            config_.enable_snapshots
                ? EtcdHelper::GetRevisioned(key, false, raw, latest_mod, revision)
                : ErrorCode::ETCD_KEY_NOT_EXIST;
        if (load != ErrorCode::OK && load != ErrorCode::ETCD_KEY_NOT_EXIST) {
            continue;
        }
        const auto latest = ha::DecodeBatchOpLogSnapshotDescriptor(raw);
        observed = latest ? ObservedSnapshot{latest->last_included_batch_id,
                                              latest_mod, latest->created_at_ms}
                          : ObservedSnapshot{};
        if (standbys.empty() && !latest &&
            now - no_backup_since_.at(assignment.partition_id) >= interval &&
            no_backup_alerted_.insert(assignment.partition_id).second) {
            LOG(ERROR) << "P1 partition has no live standby or snapshot: "
                          "partition_id="
                       << assignment.partition_id
                       << ", owner=" << assignment.primary_id;
        }
        if (!config_.enable_snapshots ||
            inflight.size() >= config_.snapshot_max_inflight) {
            continue;
        }
        const bool gap_needs_snapshot = gap_revision > observed.revision;
        const bool byte_threshold = byte_batch > observed.batch;
        const bool space_pressure =
            pressure && observed.created_at_ms < snapshot_pressure_started_ms_;
        if (!periodic_check && !gap_needs_snapshot && !byte_threshold &&
            !space_pressure) {
            continue;
        }
        std::erase_if(standbys, [&](const auto& sid) { return gap_of(sid) > 0; });
        if (standbys.empty() && gap_of(assignment.primary_id) == 0 &&
            IsMemberAlive(members, assignment.primary_id)) {
            standbys.push_back(assignment.primary_id);
        }
        const auto executor =
            std::find_if(standbys.begin(), standbys.end(),
                         [&](const auto& id) { return !executors.count(id); });
        if (executor == standbys.end()) {
            if (standbys.empty() && gap_needs_snapshot) {
                LOG_EVERY_N(WARNING, 120)
                    << "event=partition_snapshot_deferred reason=no_replay_baseline"
                    << " partition_id=" << id << " epoch=" << assignment.epoch;
            }
            continue;
        }
        raw.clear();
        const auto durable_key = BuildDurablePrefixKey(ns, source);
        if (EtcdHelper::Get(durable_key.data(), durable_key.size(), raw,
                            revision) != ErrorCode::OK) {
            continue;
        }
        DurablePrefix prefix;
        if (!DecodeDurablePrefix(raw, &prefix) || prefix.batch_id == 0) {
            continue;
        }
        if (latest &&
            latest->producer_view_version ==
                static_cast<ViewVersionId>(assignment.epoch) &&
            (prefix.batch_id <= latest->last_included_batch_id ||
             (!gap_needs_snapshot && !byte_threshold && !space_pressure &&
              prefix.batch_id - latest->last_included_batch_id < 1024 &&
              wall_ms - latest->created_at_ms <
                  duration_cast<milliseconds>(interval).count()))) {
            continue;
        }
        const PartitionSnapshotJob job{
            assignment.partition_id, assignment.epoch, *executor, wall_ms,
            fence.master_id,         fence.term};
        if (EtcdViewStore::UpdatePartitionSnapshotJob(ns, job, fence) ==
            ErrorCode::OK) {
            inflight.insert(job.partition_id);
            executors.insert(job.executor_id);
            VLOG(1) << "event=partition_snapshot_scheduled namespace=" << ns
                    << " partition_id=" << job.partition_id
                    << " executor=" << job.executor_id
                    << " oplog_gap=" << gap_needs_snapshot
                    << " byte_threshold=" << byte_threshold
                    << " etcd_space_pressure=" << space_pressure;
        }
    }
}

void CvmController::PruneLoop() {
    using Clock = std::chrono::steady_clock;
    using Work = std::pair<Clock::time_point, uint32_t>;
    constexpr auto kChunkInterval = std::chrono::milliseconds(200);
    constexpr auto kIdleInterval = std::chrono::seconds(60);
    constexpr uint64_t kBatchesPerChunk = 10;
    const auto& ns = config_.cluster_namespace;
    std::array<uint64_t, kPartitionCount> backlog_by_partition{};
    uint64_t backlog = 0;
    EtcdRevisionId backlog_term = 0;
    const auto publish_backlog = [&] {
        HAMetricManager::instance().update_submaster_runtime(
            [&](auto& metrics) { metrics.prune_backlog_batches = backlog; });
    };
    const auto observe_backlog = [&](uint32_t partition_id, uint64_t batches) {
        auto& previous = backlog_by_partition[partition_id];
        backlog -= previous;
        backlog += batches;
        previous = batches;
        publish_backlog();
    };

    const auto prune = [&](uint32_t partition_id, const CvmWriteFence& fence) {
        const auto source = PartitionOpLogSourceId(partition_id);
        const auto floor_key =
            ha::BuildBatchOpLogSnapshotCompactionFloorKey(ns, source);
        std::string raw_floor;
        ViewVersionId revision = 0;
        const auto floor_read = EtcdHelper::Get(
            floor_key.data(), floor_key.size(), raw_floor, revision);
        if (floor_read == ErrorCode::ETCD_KEY_NOT_EXIST) {
            observe_backlog(partition_id, 0);
        }
        if (floor_read != ErrorCode::OK) {
            return false;
        }
        uint64_t floor = 0;
        const auto floor_end = raw_floor.data() + raw_floor.size();
        const auto parsed = std::from_chars(raw_floor.data(), floor_end, floor);
        if (parsed.ec != std::errc{} || parsed.ptr != floor_end) {
            return false;
        }
        if (floor == 0) {
            observe_backlog(partition_id, 0);
            return false;
        }
        auto prefix = BuildBatchRecordKey(ns, 0, source);
        const auto width = FormatOpLogBatchId(0).size();
        if (prefix.size() <= width) {
            return false;
        }
        prefix.resize(prefix.size() - width);
        std::string first;
        const auto first_read = EtcdHelper::GetFirstKeyWithPrefix(
            prefix.data(), prefix.size(), first);
        if (first_read == ErrorCode::ETCD_KEY_NOT_EXIST) {
            observe_backlog(partition_id, 0);
        }
        if (first_read != ErrorCode::OK || !first.starts_with(prefix) ||
            first.size() != prefix.size() + width) {
            return false;
        }
        uint64_t batch = 0;
        const auto first_end = first.data() + first.size();
        const auto first_batch =
            std::from_chars(first.data() + prefix.size(), first_end, batch);
        if (first_batch.ec != std::errc{} || first_batch.ptr != first_end ||
            batch == 0) {
            return false;
        }
        const auto [batches, count] =
            PlanPartitionPruneChunk(batch, floor, kBatchesPerChunk);
        if (count == 0) {
            observe_backlog(partition_id, 0);
            return false;
        }
        std::vector<std::string> keys;
        keys.reserve(count);
        for (uint64_t offset = 0; offset < count; ++offset) {
            keys.push_back(BuildBatchRecordKey(ns, batch + offset, source));
        }
        using Compare = EtcdHelper::TxnCompareKind;
        auto compares = EtcdViewStore::LeaderCompares(ns, fence);
        compares.push_back({floor_key, Compare::kValueEquals, raw_floor});
        const auto result = EtcdHelper::TxnCompareAndPut(compares, {}, keys);
        const bool committed = result == ErrorCode::OK;
        observe_backlog(partition_id, committed ? batches - count : batches);
        if (!committed) {
            LOG_EVERY_N(WARNING, 100)
                << "event=partition_prune_deferred namespace=" << ns
                << " partition_id=" << partition_id << " floor=" << floor
                << " first_batch=" << batch << " count=" << count
                << " leader_term=" << fence.term << " error=" << result;
        }
        return committed && count < batches;
    };

    std::priority_queue<Work, std::vector<Work>, std::greater<Work>> pending;
    const auto now = Clock::now();
    for (uint32_t partition_id = 0; partition_id < kPartitionCount;
         ++partition_id) {
        pending.emplace(now, partition_id);
    }
    while (running_.load()) {
        const auto fence = WriteFence();
        const auto term = IsSelfFenced() ? 0 : fence.term;
        if (backlog_term != term) {
            backlog_term = term;
            backlog_by_partition.fill(0);
            backlog = 0;
            publish_backlog();
        }
        if (term > 0 && !etcd_unavailable_.load() &&
            pending.top().first <= Clock::now()) {
            const auto partition_id = pending.top().second;
            pending.pop();
            const bool more = prune(partition_id, fence);
            pending.emplace(
                Clock::now() + (more ? kChunkInterval : kIdleInterval),
                partition_id);
        }
        std::unique_lock<std::mutex> lock(prune_mutex_);
        prune_cv_.wait_for(lock, kChunkInterval,
                           [this] { return !running_.load(); });
    }
    backlog = 0;
    publish_backlog();
}

void CvmController::ReconcileStoreLeases() {
    const auto& ns = config_.cluster_namespace;
    std::vector<SegmentDescriptor> descriptors;
    ViewVersionId revision = 0;
    auto err = EtcdViewStore::LoadAllSegmentDescriptors(ns, descriptors,
                                                         revision);
    if (err != ErrorCode::OK) return;
    std::map<std::string, std::string> active;
    err = EtcdViewStore::LoadActiveStoreRegistrations(ns, active);
    if (err != ErrorCode::OK) return;
    const auto fence = WriteFence();
    for (const auto& descriptor : descriptors) {
        if (!running_.load() || IsSelfFenced()) return;
        if (!descriptor.store_lease_managed) continue;
        const auto it = active.find(descriptor.te_endpoint);
        const bool live = it != active.end() &&
                          it->second == descriptor.store_instance_id;
        if (descriptor.isolated == !live) continue;
        const auto result = EtcdViewStore::SetSegmentIsolation(
            ns, descriptor.segment_id, !live, fence);
        if (result == ErrorCode::OK) {
            LOG(WARNING) << "Store segment " << descriptor.segment_id
                         << (live ? " recovered" : " isolated")
                         << " after lease reconciliation";
        } else if (result != ErrorCode::ETCD_TRANSACTION_FAIL) {
            LOG(WARNING) << "Store isolation update deferred: segment="
                         << descriptor.segment_id << " error=" << result;
        }
    }
}

void CvmController::LeaderTick(
    const std::vector<MasterRegistration>& members) {
    if (!IsLeader()) {
        replay_workers_.clear();
        return;
    }
    if (leader_ring_refresh_pending_) {
        if (!RefreshPartitionAssignmentsCache()) {
            return;
        }
        leader_ring_refresh_pending_ = false;
        ReconcileRole();
    }
    if (!RefreshLeaderInputs()) {
        return;
    }
    if (std::chrono::steady_clock::now() >= next_store_lease_scan_) {
        ReconcileStoreLeases();
        next_store_lease_scan_ = std::chrono::steady_clock::now() +
                                 std::chrono::seconds(5);
    }
    if (ReconcileAssignments(members)) {
        leader_inputs_generation_.fetch_add(1);
        // Resolve the new migration budget before the next scheduling tick.
        leader_ring_refresh_pending_ = true;
        return;
    }
    if (leader_ring_refresh_pending_) {
        return;
    }
    if (!route_table_checked_ &&
        PublishRouteTableIfMissing(members) == ErrorCode::OK) {
        route_table_checked_ = true;
    }
    TryRebalance(members);
    ScheduleSnapshots(members);
}

void CvmController::LeaderLoop() {
    {
        std::unique_lock<std::mutex> lock(leader_cv_mutex_);
        leader_cv_.wait_for(lock, kElectionStartupDelay,
                            [this] { return !running_.load(); });
    }
    const auto& ns = config_.cluster_namespace;
    const auto key = CvmLeaderKey(ns);
    while (running_.load()) {
        const auto tick_started = std::chrono::steady_clock::now();
        std::string value;
        EtcdRevisionId key_revision = 0, read_revision = 0;
        const auto read = EtcdHelper::GetRevisioned(
            key, false, value, key_revision, read_revision);
        std::vector<MasterRegistration> members;
        const bool valid_read = read == ErrorCode::OK ||
                                read == ErrorCode::ETCD_KEY_NOT_EXIST;
        bool retry = true;
        if (valid_read && LoadOrderedMembers(members)) {
            const auto self = std::find_if(
                members.begin(), members.end(), [&](const auto& m) {
                    return m.master_id == config_.master_id &&
                           m.create_revision == registration_revision_.load();
                });
            if (self == members.end()) {
                keepalive_lost_.store(true);
                registration_reconciled_.store(false);
                if (!IsMemberAlive(members, config_.master_id)) {
                    (void)ReRegister();
                }
            } else if (!etcd_unavailable_.load()) {
                if (!registration_reconciled_.load() &&
                    RefreshPartitionAssignmentsCache()) {
                    ReconcileRole();
                    registration_reconciled_.store(true);
                }
                if (GetMillisSinceLastKeepalive() < 1000) {
                    keepalive_lost_.store(false);
                }
            }

            // Read the leader before the member list so a new registration
            // cannot be mistaken for a stale leader from a newer snapshot.
            const auto elected = std::find_if(
                members.begin(), members.end(), [&](const auto& m) {
                    return read == ErrorCode::OK &&
                           value == CvmLeaderValue(m.master_id,
                                                   m.create_revision);
                });
            if (elected != members.end()) {
                if (RefreshLeadership(&*elected, key_revision)) {
                    (void)TestFailPoint::Wait("cvm_watchdog_control_loop");
                    LeaderTick(members);
                } else {
                    retry = !CanServe();
                }
            } else {
                RefreshLeadership(nullptr, 0);
                // On a fresh namespace the elected CVM creates the layout.
                // Only the data path waits for the assignment cache to load.
                if (self != members.end() && self == members.begin() &&
                    HasValidRegistration()) {
                    const auto ownership = read == ErrorCode::OK
                        ? EtcdHelper::TxnCompare{key, CvmCompare::kModRevisionEquals,
                                                 {}, key_revision}
                        : EtcdHelper::TxnCompare{key, CvmCompare::kKeyNotExists,
                                                 {}, 0};
                    const auto claimed = EtcdHelper::TxnCompareAndPut(
                        {ownership, RegistrationCompare(ns, self->master_id,
                                                        self->create_revision)},
                        {{key, CvmLeaderValue(self->master_id, self->create_revision),
                          false, lease_id_.load()}});
                    if (claimed == ErrorCode::OK) {
                        // Verify the published record before taking authority,
                        // including after a retry with an ambiguous outcome.
                        continue;
                    }
                } else if (CanServe()) {
                    retry = false;
                }
            }
        } else {
            RefreshLeadership(nullptr, 0);
            replay_workers_.clear();
        }
        const bool leader = IsLeader();
        auto wake_at = std::chrono::steady_clock::now() +
                       (retry ? kLeaderProbeInterval : kElectionAuditInterval);
        if (leader) {
            // A confirmation that became due during this pass also needs
            // another pass. Past deadlines for a lagging standby should not
            // keep the leader loop running continuously.
            for (const auto& entry : dead_primary_since_) {
                const auto deadline = entry.second + kOwnerAbsenceConfirmation;
                if (deadline > tick_started) {
                    wake_at = std::min(wake_at, deadline);
                }
            }
        }
        std::unique_lock<std::mutex> lock(leader_cv_mutex_);
        watchdog::HealthSocket::ReportCvm(leader, registration_revision_.load());
        leader_cv_.wait_until(lock, wake_at,
                              [this] { return leader_wake_ || !running_.load(); });
        leader_wake_ = false;
    }
}

void CvmController::WatchCallback(void* ctx, const char* /*key*/,
                                  size_t /*key_size*/, const char* /*value*/,
                                  size_t /*value_size*/, int event_type,
                                  int64_t /*mod_revision*/) {
    auto* state = static_cast<WatchState*>(ctx);
    if (state == nullptr) {
        return;
    }
    {
        std::lock_guard<std::mutex> lock(state->mutex);
        state->dirty = true;
        if (event_type == kWatchEventBroken) {
            state->broken = true;
        }
    }
    state->cv.notify_all();
}

}  // namespace cvm
}  // namespace mooncake
