#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>

#include "ha/snapshot/batch_oplog/capture.h"
#include "ha/oplog/oplog_batch_types.h"
#include <string>

#include <ylt/util/tl/expected.hpp>

namespace mooncake {

class BatchOpLogSnapshotCapture;
class HotStandbyService;
class SnapshotObjectStore;

class BatchOpLogSnapshotWriter {
   public:
    explicit BatchOpLogSnapshotWriter(SnapshotObjectStore& object_store)
        : object_store_(object_store) {}

    tl::expected<std::string, std::string> Write(
        HotStandbyService& standby, BatchOpLogSnapshotCapture& capture,
        const std::string& snapshot_root, const std::string& snapshot_id,
        size_t chunk_object_count, int64_t created_at_ms);

    tl::expected<std::string, std::string> WriteMaterialized(
        const StandbyMetadataStore& metadata, const DurablePrefix& cursor,
        ViewVersionId owner_epoch,
        std::vector<vsegment::PartitionVSegmentSnapshot> vsegments,
        const std::string& snapshot_root, const std::string& snapshot_id,
        size_t chunk_object_count, int64_t created_at_ms,
        const std::function<bool()>& cancelled = {});

   private:
    tl::expected<std::string, std::string> WriteCapture(
        BatchOpLogSnapshotCapture& capture, const std::string& snapshot_root,
        const std::string& snapshot_id, size_t chunk_object_count,
        int64_t created_at_ms,
        const std::function<bool(std::vector<StandbyObjectEntry>&)>& copy_next,
        const std::function<void()>& release,
        const std::function<bool()>& cancelled = {});

    SnapshotObjectStore& object_store_;
};

}  // namespace mooncake
