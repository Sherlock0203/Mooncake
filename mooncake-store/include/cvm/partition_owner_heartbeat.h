#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "cvm/cvm_types.h"
#include "cvm/partition_migrator.h"
#include "types.h"

namespace mooncake {
namespace cvm {

// Applies changes in local CVM partition ownership and retries initialization
// while a partition is waiting for metadata or its VSegment state.
class PartitionOwnerHeartbeat {
   public:
    struct Config {
        std::string cluster_namespace;
        std::string master_id;
        std::chrono::milliseconds heartbeat_interval{5000};

        // Slots owned by this submaster. When empty, the submaster owns every
        // logical partition_id (single-master mode).
        std::vector<uint16_t> owned_partitions;

        // Optional resolver that recomputes the owned partition_id set on every
        // publish. When set, it overrides `owned_partitions` and is invoked
        // before each PublishOnce so ownership tracks cluster membership
        // changes (dynamic partition). An empty result means the submaster owns
        // no partition_id. The callback must be safe to invoke from the
        // heartbeat thread.
        std::function<std::vector<uint16_t>()> dynamic_partition_resolver;

        // Retained for diagnostics only: the supervisor-granted member lease
        // (member-level fence). No per-partition_id record is written with this
        // lease anymore — partition_id ownership is derived, not published.
        EtcdLeaseId lease_id{0};

        // Optional hooks fired on partition_id ownership change (确定性哈希方案
        // §15.7). on_partition_acquired pulls object metadata for a newly-owned
        // partition_id from the previous owner and returns ErrorCode: OK marks
        // it ready, any other code keeps the partition_id pending for a retry
        // next cycle. on_partition_released stages the export for the new owner
        // to pull. Leave empty for derive-only behavior.
        std::function<ErrorCode(uint16_t)> on_partition_acquired;
        std::function<void(uint16_t)> on_partition_released;

        // 段级批量 acquire（partition_id 就绪加速）：gained
        // 聚成连续区间后整段回调， results 为逐 partition_id 结果（语义同
        // on_partition_acquired）。留空则全部走逐 partition_id
        // 路径。实现内部对不可批量化的 partition_id 回退单 partition_id 路径。
        PartitionMigrator::RangeAcquireCallback on_partition_range_acquired;
        PartitionMigrator::RangeReleaseCallback on_partition_range_released;
    };

    explicit PartitionOwnerHeartbeat(Config config);
    ~PartitionOwnerHeartbeat();

    PartitionOwnerHeartbeat(const PartitionOwnerHeartbeat&) = delete;
    PartitionOwnerHeartbeat& operator=(const PartitionOwnerHeartbeat&) = delete;

    ErrorCode Start();
    void Stop();

    // Recomputes the owned partition_id set and drives the PartitionMigrator
    // diff/hooks once. Idempotent; safe to call from the heartbeat thread or
    // externally.
    ErrorCode PublishOnce();

    // 立即触发下一轮 PublishOnce（短路 heartbeat_interval 等待）。线程安全：
    // 仅置位标志并 notify；RunLoop 单线程消费，重入语义退化为「当前周期结束
    // 后立刻再跑一轮」。用于事件驱动的重试加速（vsegment 后台首建完成 /
    // auto-plan 发布成功等），替代固定 5s 周期粒度的干等。
    void Kick();

   private:
    void RunLoop();

    Config config_;
    std::vector<uint16_t> owned_partitions_;
    // Owns the partition_id handoff state machine (kMigrating -> kStable /
    // release).
    PartitionMigrator migrator_;

    std::atomic<bool> running_{false};
    std::mutex stop_mutex_;
    std::condition_variable stop_cv_;
    // Kick 置位标志（与 stop_cv_ 共用 stop_mutex_，notify/kick 双方都覆盖）。
    bool kick_pending_ = false;
    std::thread thread_;
    // 上一轮 reconcile 是否失败（仅 RunLoop 心跳线程访问，无需加锁）：
    // 失败→成功的转变点打一条 INFO（reconcile incomplete 长期刷屏后恢复
    // 的明确观测点），稳态成功静默。
    bool last_publish_failed_ = false;
};

}  // namespace cvm
}  // namespace mooncake
