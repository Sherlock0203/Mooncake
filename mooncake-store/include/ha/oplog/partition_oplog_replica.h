#pragma once

#include <chrono>
#include <filesystem>
#include <optional>
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>

#include "cvm/cvm_types.h"
#include "ha/oplog/oplog_applier.h"
#include "ha/oplog/oplog_batch_standby_reader.h"
#include "ha/standby_metadata_store.h"
#include "vsegment/vsegment_manager.h"

namespace mooncake {

class HaKvBackend;
class SnapshotObjectStore;

class PartitionOpLogReplica {
   public:
    PartitionOpLogReplica(std::string cluster, uint32_t partition_id,
                          HaKvBackend& backend, SnapshotObjectStore* store,
                          bool fixed_partitions = true);
    ErrorCode Restore(const std::string& master_id);
    ErrorCode Poll(size_t max_batches = 64);
    ErrorCode CatchUp();
    bool caught_up() const { return caught_up_; }
    bool history_lost() const { return history_lost_; }
    bool stream_present() const { return stream_present_; }
    DurablePrefix cursor() const { return cursor_; }
    size_t ObjectCount() const { return metadata_.GetKeyCount(); }
    void SnapshotObjects(std::vector<StandbyObjectEntry>& out) const;
    std::vector<vsegment::PartitionVSegmentSnapshot> VSegments() const;

    ErrorCode SaveCheckpoint(const std::string& master_id) const;
    ErrorCode PublishSnapshot(const cvm::PartitionAssign& assignment,
                              const std::string& master_id,
                              const cvm::PartitionSnapshotJob& job,
                              const std::string& job_value,
                              size_t chunk_objects);

   private:
    std::filesystem::path CheckpointPath(const std::string& master_id) const;
    bool LoadCheckpoint(const std::string& master_id,
                        const DurablePrefix& durable, uint64_t floor);
    ErrorCode SetCursor(const DurablePrefix& cursor);

    std::string cluster_;
    uint32_t partition_id_;
    bool fixed_partitions_;
    std::string source_;
    std::string snapshot_root_;
    HaKvBackend& backend_;
    SnapshotObjectStore* store_;
    StandbyMetadataStore metadata_;
    OpLogApplier applier_;
    std::unique_ptr<OpLogBatchStandbyReader> reader_;
    std::unordered_map<std::string, vsegment::PartitionVSegmentSnapshot>
        vsegments_;
    DurablePrefix cursor_{};
    std::optional<std::chrono::steady_clock::time_point> suffix_wait_since_;
    bool caught_up_{false};
    bool history_lost_{false};
    bool stream_present_{false};
};

}  // namespace mooncake
