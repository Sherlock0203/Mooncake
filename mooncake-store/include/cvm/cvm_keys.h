#pragma once

#include <cstdint>
#include <cstdio>
#include <string>
#include <string_view>

#include "cvm/cvm_types.h"

namespace mooncake {
namespace cvm {

// Root prefix for all CVM keys in etcd.
inline constexpr std::string_view kCvmRootPrefix = "/cvm/";

// End key for an etcd range scan over [prefix, PrefixEnd(prefix)).
inline std::string PrefixEnd(std::string prefix) {
    for (int i = static_cast<int>(prefix.size()) - 1; i >= 0; --i) {
        unsigned char c = static_cast<unsigned char>(prefix[i]);
        if (c < 0xFF) {
            prefix[i] = static_cast<char>(c + 1);
            prefix.resize(i + 1);
            return prefix;
        }
    }
    return std::string(1, '\0');
}

// "/cvm/<namespace>/"
inline std::string CvmNamespaceRoot(const std::string& cluster_namespace) {
    return std::string(kCvmRootPrefix) + cluster_namespace + "/";
}

// "/cvm/<namespace>/masters/"
inline std::string CvmLeaderKey(const std::string& cluster_namespace) {
    return CvmNamespaceRoot(cluster_namespace) + "leader";
}

inline std::string CvmLeaderValue(const std::string& master_id,
                                  int64_t registration_revision) {
    return master_id + "|" + std::to_string(registration_revision);
}

inline std::string MasterRegistrationPrefix(
    const std::string& cluster_namespace) {
    return CvmNamespaceRoot(cluster_namespace) + "masters/";
}

// "/cvm/<namespace>/masters/<master_id>"
inline std::string MasterRegistrationKey(const std::string& cluster_namespace,
                                         const std::string& master_id) {
    return MasterRegistrationPrefix(cluster_namespace) + master_id;
}

// "/cvm/<namespace>/cluster_meta" — cluster-wide PartitionLayout (§15.3).
// Cluster-wide ring configuration read by clients to locally derive the same
// primary ring as the masters.
inline std::string ClusterMetaKey(const std::string& cluster_namespace) {
    return CvmNamespaceRoot(cluster_namespace) + "cluster_meta";
}

// "/cvm/<namespace>/snapshot/"
inline std::string SnapshotPrefix(const std::string& cluster_namespace) {
    return CvmNamespaceRoot(cluster_namespace) + "snapshot/";
}

// "/cvm/<namespace>/snapshot/kv_view"
inline std::string KvViewSnapshotKey(const std::string& cluster_namespace) {
    return SnapshotPrefix(cluster_namespace) + "kv_view";
}

// "/cvm/<namespace>/snapshot/segment_view"
inline std::string SegmentViewSnapshotKey(const std::string& cluster_namespace) {
    return SnapshotPrefix(cluster_namespace) + "segment_view";
}

// "/cvm/<namespace>/snapshot/vsegment_partition_quota"
inline std::string VSegmentPartitionQuotaSnapshotKey(
    const std::string& cluster_namespace) {
    return SnapshotPrefix(cluster_namespace) + "vsegment_partition_quota";
}

// 集群级 mount 活动时间戳（墙钟毫秒，十进制串）：任意 submaster 的
// mount/remount 处理器刷新；PlanAndPublishDiscoveredQuota 发布前读取并
// 等待静默（W6：防滚动部署中段发布覆盖不完整拓扑的一次性快照）。
inline std::string VSegmentMountActivityKey(
    const std::string& cluster_namespace) {
    return SnapshotPrefix(cluster_namespace) + "vsegment_mount_activity";
}

// ---- Segment neutral entity + per-master mount keys (§3 view layout) ----

// "/cvm/<namespace>/segments/"
inline std::string SegmentNeutralEntityPrefix(
    const std::string& cluster_namespace) {
    return CvmNamespaceRoot(cluster_namespace) + "segments/";
}

// "/cvm/<namespace>/segments/<segment_id>"
inline std::string SegmentNeutralEntityKey(const std::string& cluster_namespace,
                                           const std::string& segment_id) {
    return SegmentNeutralEntityPrefix(cluster_namespace) + segment_id;
}

// A Store process holds this key under a short lease while its transfer
// endpoint is serving. The endpoint is kept verbatim, including punctuation.
inline std::string StoreRegistrationPrefix(
    const std::string& cluster_namespace) {
    return CvmNamespaceRoot(cluster_namespace) + "stores/";
}

inline std::string StoreRegistrationKey(
    const std::string& cluster_namespace, const std::string& te_endpoint) {
    return StoreRegistrationPrefix(cluster_namespace) + te_endpoint;
}

// "/cvm/<namespace>/snapshot/<master_id>/segments/"
inline std::string SnapshotSegmentsPrefix(
    const std::string& cluster_namespace, const std::string& master_id) {
    return SnapshotPrefix(cluster_namespace) + master_id + "/segments/";
}

// "/cvm/<namespace>/snapshot/<master_id>/segments/<segment_id>"
inline std::string SnapshotSegmentMountKey(
    const std::string& cluster_namespace, const std::string& master_id,
    const std::string& segment_id) {
    return SnapshotSegmentsPrefix(cluster_namespace, master_id) + segment_id;
}

// ---- Partition 路由（§5.2 vsegment 预留接口，仅存 owner + epoch）----

// "/cvm/<namespace>/partition_route/"
inline std::string PartitionRoutePrefix(const std::string& cluster_namespace) {
    return CvmNamespaceRoot(cluster_namespace) + "partition_route/";
}

// "/cvm/<namespace>/partition_route/<partition_id>"
// 保存 Partition owner + route_epoch（迁移期另存 state 与 target）。迁移完成
// 后键仍保留，仅内容随 owner 切换更新。
inline std::string PartitionRouteKey(const std::string& cluster_namespace,
                                     const std::string& partition_id) {
    return PartitionRoutePrefix(cluster_namespace) + partition_id;
}

// ---- Partition assignments（§16.4 / §16.14.3，P2）----

inline std::string AssignmentPrefix(const std::string& cluster_namespace,
                                    bool fixed_partitions = true) {
    return CvmNamespaceRoot(cluster_namespace) +
           (fixed_partitions ? "partitions/" : "ring_slots/");
}

inline std::string AssignmentKey(const std::string& cluster_namespace,
                                 uint32_t partition_id,
                                 bool fixed_partitions = true) {
    char suffix[16];
    std::snprintf(suffix, sizeof(suffix), fixed_partitions ? "%04u" : "%05u",
                  partition_id);
    return AssignmentPrefix(cluster_namespace, fixed_partitions) + suffix;
}

// Other partition records share this parser and may use unpadded keys.
inline bool ParsePartitionAssignmentKey(std::string_view key,
                                        std::string_view prefix,
                                        uint32_t& partition_id,
                                        bool fixed_partitions = true) {
    if (!key.starts_with(prefix) || key.size() == prefix.size()) {
        return false;
    }
    const std::string_view digits = key.substr(prefix.size());
    if (digits.size() > 5 ||
        digits.find_first_not_of("0123456789") != std::string_view::npos) {
        return false;
    }
    uint32_t value = 0;
    for (const char c : digits) {
        value = value * 10u + static_cast<uint32_t>(c - '0');
    }
    if (value >=
        (fixed_partitions ? kPartitionCount : kLegacyHashPartitionCount))
        return false;
    partition_id = value;
    return true;
}

inline std::string RouteTableKey(const std::string& cluster_namespace) {
    return CvmNamespaceRoot(cluster_namespace) + "route_table";
}

inline std::string RebalanceControlKey(const std::string& cluster_namespace) {
    return CvmNamespaceRoot(cluster_namespace) + "rebalance_control";
}

// ---- reshard 意图键（§16.19.1，P4）----

// "/cvm/<namespace>/reshard_intent/"
inline std::string ReshardIntentPrefix(
    const std::string& cluster_namespace) {
    return CvmNamespaceRoot(cluster_namespace) + "reshard_intent/";
}

inline std::string PartitionOpLogFencePrefix(
    const std::string& cluster_namespace) {
    return CvmNamespaceRoot(cluster_namespace) + "oplog_fence/";
}

inline std::string PartitionOpLogFenceKey(const std::string& cluster_namespace,
                                         uint32_t partition_id) {
    return PartitionOpLogFencePrefix(cluster_namespace) +
           std::to_string(partition_id);
}

inline std::string PartitionOpLogFenceValue(std::string_view owner_id,
                                            uint64_t epoch) {
    return std::string(owner_id) + "|" + std::to_string(epoch);
}

inline std::string PartitionStandbyProgressKey(
    const std::string& cluster_namespace, uint32_t partition_id,
    const std::string& master_id) {
    return CvmNamespaceRoot(cluster_namespace) + "standby_progress/" +
           std::to_string(partition_id) + "/" + master_id;
}

inline std::string PartitionStandbyStalledKey(
    const std::string& cluster_namespace, uint32_t partition_id,
    const std::string& master_id) {
    return CvmNamespaceRoot(cluster_namespace) + "standby_stalled/" +
           std::to_string(partition_id) + "/" + master_id;
}

inline std::string PartitionReplayWorkerKey(
    const std::string& cluster_namespace, const std::string& master_id) {
    return CvmNamespaceRoot(cluster_namespace) + "replay_workers/" + master_id;
}

inline std::string PartitionSnapshotTriggerPrefix(
    const std::string& cluster_namespace) {
    return CvmNamespaceRoot(cluster_namespace) + "snapshot_triggers/";
}

inline std::string PartitionSnapshotByteTriggerKey(
    const std::string& cluster_namespace, uint32_t partition_id) {
    return PartitionSnapshotTriggerPrefix(cluster_namespace) +
           std::to_string(partition_id) + "/bytes";
}

inline std::string PartitionSnapshotGapKey(
    const std::string& cluster_namespace, uint32_t partition_id,
    const std::string& reporter) {
    return PartitionSnapshotTriggerPrefix(cluster_namespace) +
           std::to_string(partition_id) + "/gap/" + reporter;
}

inline std::string PartitionSnapshotJobPrefix(
    const std::string& cluster_namespace) {
    return CvmNamespaceRoot(cluster_namespace) + "snapshot_jobs/";
}

inline std::string PartitionSnapshotJobKey(const std::string& cluster_namespace,
                                           uint32_t partition_id) {
    return PartitionSnapshotJobPrefix(cluster_namespace) +
           std::to_string(partition_id);
}

inline std::string PartitionObjectEstimateKey(
    const std::string& cluster_namespace, uint32_t partition_id,
    bool fixed_partitions = true) {
    return CvmNamespaceRoot(cluster_namespace) +
           (fixed_partitions ? "partition_object_estimate/"
                             : "rank_object_estimate/") +
           std::to_string(partition_id);
}

inline std::string PartitionReadyPrefix(const std::string& cluster_namespace,
                                        bool fixed_partitions = true) {
    return CvmNamespaceRoot(cluster_namespace) +
           (fixed_partitions ? "partition_ready/" : "rank_ready/");
}

inline std::string PartitionReadyKey(const std::string& cluster_namespace,
                                     uint32_t partition_id,
                                     bool fixed_partitions = true) {
    return PartitionReadyPrefix(cluster_namespace, fixed_partitions) +
           std::to_string(partition_id);
}

inline std::string ReshardIntentKey(const std::string& cluster_namespace,
                                     uint32_t partition_id) {
    char buf[16];
    std::snprintf(buf, sizeof(buf), "%05u", partition_id);
    return ReshardIntentPrefix(cluster_namespace) + buf;
}

}  // namespace cvm
}  // namespace mooncake
