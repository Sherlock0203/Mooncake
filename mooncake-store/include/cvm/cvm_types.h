#pragma once

#include <cstdint>
#include <map>
#include <string>
#include <vector>

#include "types.h"

namespace mooncake {
namespace cvm {

inline constexpr uint16_t kPartitionCount = 1024;
inline constexpr uint16_t kLegacyHashPartitionCount = 16384;
inline constexpr uint32_t kPartitionLayoutVersion = 1;

// ---------------------------------------------------------------------------
// Enumerations
// ---------------------------------------------------------------------------

// Ownership state of a logical KV slot.
enum class PartitionState : int32_t {
    kStable = 0,     // Served by primary_master_id.
    kMigrating = 1,  // Handing off to migrating_to_master_id.
};

// Role of a master within the CVM topology.
enum class MasterRole : int32_t {
    kPrimary = 0,
    kStandby = 1,
};

// ---------------------------------------------------------------------------
// KV slot ownership record
// ---------------------------------------------------------------------------

// NOTE: enum fields are stored as int32_t so the records serialize/deserialize
// identically across languages and compiler settings.

// ---------------------------------------------------------------------------
// Segment neutral entity (one per segment, no owner) — replaces the old
// single-owner SegmentView model.  Stored under segments/{segment_id}.
// ---------------------------------------------------------------------------

// Lightweight per-master mount record.  key = (master_id, segment_id) naturally
// supports one-segment-multi-master mounting without overwrite conflicts.
struct MountEntry {
    std::string segment_id;
    int64_t mounted_at_ms{0};
    // Future: partition_slot_starts for psegment/vsegment partial mount
    std::vector<uint16_t> partition_slot_starts;
};
YLT_REFL(MountEntry, segment_id, mounted_at_ms, partition_slot_starts);

// Neutral descriptor of a segment — authoritative copy lives under
// segments/{segment_id} and is written once per segment (idempotent).
//
// 资源事实字段（medium / io_alignment / supports_unaligned_io /
// failure_domain / vsegment_exclusive）由 Store 在 mount 注册时上报，供
// PartitionQuotaPlanner 自动发现使用，不应由用户在配额文件中手写。旧
// JSON 缺这些字段时反序列化为默认值，向后兼容。
struct SegmentDescriptor {
    std::string segment_id;
    std::string segment_name;
    size_t capacity{0};
    std::string te_endpoint;  // transport endpoint, e.g. "host:port"
    std::string protocol;
    std::string host_id;
    // Future: partitions for psegment/vsegment split
    struct Partition {
        uint16_t slot_start{0};
        uint16_t slot_end{0};
        uint64_t offset{0};
        uint64_t length{0};
    };
    std::vector<Partition> partitions;

    // ---- 资源事实（Store 注册时上报，供自动发现使用）----
    // 物理介质标识，与 VSegmentProfile.required_medium 匹配，例如
    // "REGISTERED_MEMORY"、"DRAM"、"NVMe"。空表示未上报，自动发现会拒绝。
    std::string medium;
    // I/O 对齐字节数。Planner 取 max(profile.io_alignment, segment.io_alignment)。
    uint64_t io_alignment{1};
    // 是否支持非对齐 I/O。false 时该 psegment 不参与 vsegment 条带化。
    bool supports_unaligned_io{true};
    // 故障域标识，缺省由 host_id 兜底，可由部署标签补充。
    std::string failure_domain;
    // 当前已分配字节数（由 allocator 实时维护）。自动发现按
    // [used_bytes, capacity) 作为 vsegment 可切分范围，避免与其他
    // 分配器占用范围重叠。旧 JSON 缺该字段时反序列化为 0，等同
    // exclusive 空集群，向后兼容。
    uint64_t used_bytes{0};
    // 可选 hint：是否为「vsegment 专用且当前为空」的 psegment。true 时
    // 自动发现要求 used_bytes==0，快路径直接按 capacity 切分；false 时
    // 自动发现按 [used_bytes, capacity) 切分。不再强制声明。
    bool vsegment_exclusive{false};
    // Set by the leader after the Store's registration lease expires.
    // Older descriptors deserialize as healthy for rolling upgrades.
    bool isolated{false};
    // Set only after a live Store registration was observed. Legacy segments
    // without a Store lease retain the existing local heartbeat behavior.
    bool store_lease_managed{false};
    std::string store_instance_id;
};
YLT_REFL(SegmentDescriptor, segment_id, segment_name, capacity, te_endpoint,
         protocol, host_id, partitions, medium, io_alignment,
         supports_unaligned_io, failure_domain, used_bytes,
         vsegment_exclusive, isolated, store_lease_managed,
         store_instance_id);

// ---------------------------------------------------------------------------
// Master registration: liveness + role, persisted under an etcd lease
// ---------------------------------------------------------------------------

struct MasterRegistration {
    std::string master_id;
    std::string address;  // RPC endpoint, e.g. "host:port"
    int32_t role{0};      // MasterRole
    int64_t registered_at_ms{0};
    // etcd key create_revision（全局单调）。用于「先到先得」的 primary 推导：
    // 谁先注册 revision 越小。NOT 序列化进 value（YLT_REFL 不含此字段），
    // 由 LoadAllMasters 从 key 元数据填充。
    int64_t create_revision{0};
    std::string host_id;
    std::string availability_zone;
    uint32_t snapshot_rpc_port{0};
};
YLT_REFL(MasterRegistration, master_id, address, role, registered_at_ms,
         host_id, availability_zone, snapshot_rpc_port);

// 确定性 primary 排序键（先到先得）：按 etcd create_revision 升序，谁先注册
// 谁排前；revision 缺失或相等的退化时按 master_id 稳定排序，保证节点/客户端
// 推导结果字节级一致。所有建环路径（服务端角色、slot 归属、客户端路由）必须
// 使用同一比较器，否则环不一致会导致转发/震荡。
inline bool MasterRegistrationLess(const MasterRegistration& a,
                                   const MasterRegistration& b) {
    if (a.create_revision != b.create_revision) {
        return a.create_revision < b.create_revision;
    }
    return a.master_id < b.master_id;
}

// 成员存活判定（lease 仍持有 = 存活）：控制面（晋升/补位/自愈）与数据面
//（reshard driver）、HTTP 入口的共用谓词。单一实现防止各处判定漂移
//（如误用 role 字段、误排序）。
inline bool IsMemberAlive(const std::vector<MasterRegistration>& members,
                          const std::string& master_id) {
    for (const auto& m : members) {
        if (m.master_id == master_id) {
            return true;
        }
    }
    return false;
}

// The persisted layout identifies the partition format and hash domain.
struct PartitionLayout {
    uint32_t schema_version{kPartitionLayoutVersion};
    uint32_t partition_count{kPartitionCount};
    uint32_t legacy_primary_count{0};
    uint32_t legacy_rank_count{0};
    uint32_t legacy_hash_partition_count{0};

    bool fixed_partitions() const {
        return schema_version == kPartitionLayoutVersion;
    }
    friend bool operator==(const PartitionLayout&,
                           const PartitionLayout&) = default;

    uint32_t assignment_count() const {
        return fixed_partitions() ? partition_count : legacy_rank_count;
    }
    bool valid() const {
        if (fixed_partitions()) return partition_count == kPartitionCount;
        return schema_version == 0 && partition_count == 0 &&
               legacy_primary_count > 0 && legacy_rank_count > 0 &&
               legacy_rank_count <= legacy_hash_partition_count &&
               legacy_hash_partition_count <= kLegacyHashPartitionCount &&
               (legacy_hash_partition_count &
                (legacy_hash_partition_count - 1)) == 0;
    }
};

// Fences ownership changes against the published CVM leader and its registration.
struct CvmWriteFence {
    std::string master_id;
    EtcdRevisionId term{0};
    bool fixed_partitions{true};
    EtcdRevisionId leader_revision{0};
};

// A fixed partition's assignment, or a group assignment in the legacy layout.
// The ID is present in both the key and value for validation. Assignments
// are persistent, while member liveness comes from the registration lease.
struct PartitionAssign {
    uint32_t partition_id{0};
    std::string primary_id;  // The same master can own multiple partitions.
    std::vector<std::string> standby_ids; // 配对 standby（按晋升优先级升序，1:1 配对时仅 1 个元素，§16.18.1）
    int32_t state{0};  // PartitionState: kStable=0 / kMigrating=1（P2 恒
                       // kStable，为 P4 reshard 预留）
    std::string migrating_to_id;          // reshard 目标 primary（kStable 时为空）
    uint64_t epoch{0};                    // 乐观锁版本号，owner 每次切换 +1（跨代 fencing）
    std::string recovery_source_id;
    EtcdRevisionId mod_revision{0};  // etcd metadata, excluded from JSON.
    uint64_t cold_epoch{0};  // Last cold reset, retained across handoffs.
    std::vector<int64_t> migration_failures_ms;  // Unix ms, newest last.
};
YLT_REFL(PartitionAssign, partition_id, primary_id, standby_ids, state,
         migrating_to_id, epoch, recovery_source_id, cold_epoch,
         migration_failures_ms);

struct RouteEntry {
    uint32_t partition_id{0};
    std::string owner_id;
    std::string owner_address;
    uint64_t epoch{0};
    int32_t state{0};
    std::string migrating_to_address;

    friend bool operator==(const RouteEntry&, const RouteEntry&) = default;
};
YLT_REFL(RouteEntry, partition_id, owner_id, owner_address, epoch, state,
         migrating_to_address);

struct RouteTable {
    uint64_t version{0};
    uint32_t partition_count{kPartitionCount};
    std::vector<RouteEntry> entries;
    uint32_t schema_version{kPartitionLayoutVersion};

    uint32_t legacy_hash_partition_count{0};

    bool fixed_partitions() const {
        return schema_version == kPartitionLayoutVersion;
    }
    bool valid_layout() const {
        if (fixed_partitions()) {
            return partition_count == kPartitionCount &&
                   legacy_hash_partition_count == 0;
        }
        return PartitionLayout{schema_version, 0, 1, partition_count,
                               legacy_hash_partition_count}
            .valid();
    }
};
YLT_REFL(RouteTable, version, partition_count, entries, schema_version,
         legacy_hash_partition_count);

inline bool SameRouteContent(const RouteTable& a, const RouteTable& b) {
    return a.partition_count == b.partition_count &&
           a.legacy_hash_partition_count == b.legacy_hash_partition_count &&
           a.schema_version == b.schema_version && a.entries == b.entries;
}

struct PinnedPartition {
    uint32_t partition_id{0};
    std::string target_id;
    bool force{false};
};
YLT_REFL(PinnedPartition, partition_id, target_id, force);

struct PartitionSnapshotTrigger {
    uint64_t byte_threshold_batch{0};
    struct Gap {
        uint64_t owner_epoch;
        ViewVersionId revision;
    };
    std::map<std::string, Gap> gaps;
};

struct PartitionSnapshotJob {
    uint32_t partition_id{0};
    uint64_t owner_epoch{0};
    std::string executor_id;
    int64_t created_at_ms{0};
    std::string leader_id;
    EtcdRevisionId leader_term{0};
    bool failed{false};
};
YLT_REFL(PartitionSnapshotJob, partition_id, owner_epoch, executor_id,
         created_at_ms, leader_id, leader_term, failed);

struct RebalanceControl {
    bool paused{false};
    std::vector<PinnedPartition> pinned;
    std::vector<PinnedPartition> manual_queue;
    uint64_t request_seq{0};
};
YLT_REFL(RebalanceControl, paused, pinned, manual_queue, request_seq);

// ---------------------------------------------------------------------------
// reshard 意图（§16.19.1），持久化于 /cvm/{ns}/reshard_intent/{partition_id}。
// ---------------------------------------------------------------------------

// 显式迁移意图：管理员（扩缩容）或原生认领者写入；目标 primary 的
// reshard driver 消费（断点续传：节点重启后意图仍在），完成后删除。
// 与 partition assignments 一样是「持久化状态 = 唯一真相」的延续。
struct ReshardIntent {
    uint32_t partition_id{0};      // 目标槽位组
    std::string source_primary_id; // 迁出方（快照仍由其持有，ack 前不删）
    std::string target_primary_id; // 迁入方（driver 持有者）
};
YLT_REFL(ReshardIntent, partition_id, source_primary_id, target_primary_id);

}  // namespace cvm
}  // namespace mooncake
