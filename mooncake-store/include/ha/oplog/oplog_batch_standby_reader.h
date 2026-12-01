#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>
#include <optional>
#include <string>

#include "ha/oplog/oplog_batch_storage.h"
#include "types.h"

namespace mooncake {

class HaKvBackend;
class OpLogApplier;

enum class OpLogBatchStandbyPollDisposition {
    OK,
    RETRYABLE,
    REBOOTSTRAP_REQUIRED,
    FATAL,
    WAITING_FOR_SUFFIX,
};

struct OpLogBatchStandbyPollResult {
    OpLogBatchStandbyPollDisposition disposition{
        OpLogBatchStandbyPollDisposition::OK};
    ErrorCode error{ErrorCode::OK};
    bool durable_prefix_present{false};
    size_t applied_entries{0};
    // Complete batches processed in this poll, including before a later error.
    size_t applied_batches{0};
    DurablePrefix durable_prefix{};
    uint64_t compaction_floor{0};
};

class OpLogBatchStandbyReader {
   public:
    OpLogBatchStandbyReader(std::string cluster_id, HaKvBackend& backend,
                            OpLogApplier& applier,
                            std::string source_id = std::string());

    OpLogBatchStandbyPollResult PollOnce(
        size_t max_batches = 1024, bool serializable = false,
        const std::function<bool()>& cancelled = {});
    // Seed the reader after a materialized snapshot. The next poll starts at
    // cursor.batch_id + 1 and validates the complete suffix. A partition
    // without its first write can seed an empty cursor before a prefix exists.
    ErrorCode SetBaselineCursor(const DurablePrefix& cursor,
                                bool durable_prefix_present = true);
    ErrorCode ReadProducerView(ViewVersionId& producer_view_version) const {
        return storage_.ReadProducerView(producer_view_version);
    }
    // A complete batch in a partial page can precede the durable prefix.
    uint64_t LastFullyAppliedBatchId() const;
    std::optional<DurablePrefix> GetLastAppliedDurablePrefix() const {
        return last_applied_durable_prefix_;
    }

   private:
    OpLogBatchStandbyPollResult PollBatches(
        size_t max_batches, uint64_t floor, bool serializable,
        const std::function<bool()>& cancelled);
    OpLogBatchStorage storage_;
    OpLogApplier& applier_;
    bool batch_format_seen_{false};
    std::optional<DurablePrefix> last_observed_prefix_;
    std::optional<DurablePrefix> last_applied_durable_prefix_;
    std::optional<uint64_t> last_scanned_batch_last_seq_;
    uint64_t last_applied_batch_id_{0};
    bool require_complete_history_{false};
};

}  // namespace mooncake
