#include "cvm/partition_owner_heartbeat.h"

#include <algorithm>
#include <iterator>
#include <utility>

#include <glog/logging.h>

#include "cvm/etcd_view_store.h"
#include "cvm/partition_hash.h"

namespace mooncake {
namespace cvm {

namespace {

// Resolves the owned partition_id list from config. An empty `owned_partitions`
// means the submaster owns every logical partition_id (single-master mode).
std::vector<uint16_t> ResolveOwnedPartitions(
    const PartitionOwnerHeartbeat::Config& cfg) {
    if (!cfg.owned_partitions.empty()) {
        return cfg.owned_partitions;
    }
    std::vector<uint16_t> partitions;
    partitions.reserve(kPartitionCount);
    for (uint16_t partition_id = 0; partition_id < kPartitionCount;
         ++partition_id) {
        partitions.push_back(partition_id);
    }
    return partitions;
}

}  // namespace

PartitionOwnerHeartbeat::PartitionOwnerHeartbeat(Config config)
    : config_(std::move(config)),
      owned_partitions_(ResolveOwnedPartitions(config_)),
      migrator_(PartitionMigrator::Config{
          config_.cluster_namespace, config_.master_id, config_.lease_id}) {
    migrator_.SetOnAcquire(config_.on_partition_acquired);
    migrator_.SetOnRelease(config_.on_partition_released);
    migrator_.SetOnReleaseRange(config_.on_partition_range_released);
    migrator_.SetOnAcquireRange(config_.on_partition_range_acquired);
}

PartitionOwnerHeartbeat::~PartitionOwnerHeartbeat() { Stop(); }

ErrorCode PartitionOwnerHeartbeat::Start() {
    if (running_.load()) {
        return ErrorCode::OK;
    }
    running_.store(true);
    thread_ = std::thread([this]() { RunLoop(); });
    return ErrorCode::OK;
}

void PartitionOwnerHeartbeat::Stop() {
    if (!running_.exchange(false)) {
        return;
    }
    {
        // 空临界区仅作 happens-before 屏障：若 RunLoop 正处于「谓词检查完、
        // 尚未阻塞」的窗口（该窗口内持有 stop_mutex_），Stop 等它阻塞后再
        // notify，保证通知不落空——否则 notify 可能在等待线程睡下前发出，
        // join 最多空等一个 heartbeat_interval（5s）才等到超时唤醒。
        std::lock_guard<std::mutex> lock(stop_mutex_);
    }
    stop_cv_.notify_all();
    if (thread_.joinable()) {
        thread_.join();
    }
}

ErrorCode PartitionOwnerHeartbeat::PublishOnce() {
    // Under dynamic partition the owned partition_id set is recomputed every
    // publish so it follows cluster membership changes; otherwise use the
    // static set.
    std::vector<uint16_t> partitions = owned_partitions_;
    if (config_.dynamic_partition_resolver) {
        partitions = config_.dynamic_partition_resolver();
    }

    // Hand the owned-partition_id diff to the PartitionMigrator: it computes
    // gained/ released and drives the acquire/release hooks (object-metadata
    // RPC handoff). No etcd publish occurs — ownership is derived, not
    // persisted.
    ErrorCode err = migrator_.Reconcile(partitions);
    if (err != ErrorCode::OK) {
        // Reconcile 内部已有逐 partition_id
        // 失败日志；这里补一条周期级汇总，便于从 心跳线程视角确认本轮
        // partition_id 交接未完全成功。
        LOG(WARNING)
            << "PartitionOwnerHeartbeat reconcile incomplete: master_id="
            << config_.master_id << " owned_partitions=" << partitions.size()
            << " err=" << err;
        last_publish_failed_ = true;
    } else if (last_publish_failed_) {
        // 失败→成功转变（vsegment 发布成功 / 门控解除后心跳恢复收口）：
        // 明确观测点，与「All owned partitions ready」衔接成「可写入」信号链。
        last_publish_failed_ = false;
        LOG(INFO) << "PartitionOwnerHeartbeat reconcile recovered: master_id="
                  << config_.master_id
                  << " owned_partitions=" << partitions.size()
                  << " (partition_id handoff healthy again)";
    }
    return err;
}

void PartitionOwnerHeartbeat::Kick() {
    {
        std::lock_guard<std::mutex> lock(stop_mutex_);
        kick_pending_ = true;
    }
    stop_cv_.notify_all();
}

void PartitionOwnerHeartbeat::RunLoop() {
    const auto minimum_retry = std::min(config_.heartbeat_interval,
                                         std::chrono::milliseconds(100));
    auto retry_delay = minimum_retry;
    while (running_.load()) {
        const auto error = PublishOnce();
        std::unique_lock<std::mutex> lock(stop_mutex_);
        const auto delay = error == ErrorCode::OK
                               ? config_.heartbeat_interval : retry_delay;
        stop_cv_.wait_for(lock, delay,
                          [this] { return !running_.load() || kick_pending_; });
        retry_delay = error == ErrorCode::OK || kick_pending_
                          ? minimum_retry
                          : std::min(retry_delay * 2, config_.heartbeat_interval);
        kick_pending_ = false;
    }
}

}  // namespace cvm
}  // namespace mooncake
