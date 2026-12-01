#include "ha/oplog/partition_oplog_replica.h"

#include <algorithm>
#include <charconv>
#include <chrono>
#include <thread>
#include <cstdlib>
#include <fstream>
#include <iterator>

#include <glog/logging.h>
#include <ylt/struct_pack.hpp>

#include "ha/oplog/oplog_batch_codec.h"
#include "crc32c.h"
#include "cvm/cvm_keys.h"
#include "cvm/etcd_view_store.h"
#include "etcd_helper.h"
#include "ha/kv/ha_kv_backend.h"
#include "ha/oplog/oplog_batch_storage.h"
#include "ha/snapshot/batch_oplog/batch_oplog_pruning_coordinator.h"
#include "ha/snapshot/batch_oplog/batch_oplog_snapshot_gc.h"
#include "ha/snapshot/batch_oplog/batch_oplog_snapshot_provider.h"
#include "ha/snapshot/batch_oplog/batch_oplog_snapshot_publisher.h"
#include "ha/snapshot/batch_oplog/metadata.h"
#include "ha/snapshot/batch_oplog/writer.h"
#include "ha/snapshot/object/snapshot_object_store.h"
#include "ha/snapshot/snapshot_maintenance_lease.h"
#include "vsegment/vsegment_ha.h"

namespace mooncake {
namespace {

struct Checkpoint {
    uint32_t version{1};
    uint64_t batch{0};
    uint64_t seq{0};
    std::vector<StandbyObjectEntry> objects;
    std::vector<vsegment::PartitionVSegmentSnapshot> vsegments;
};
YLT_REFL(Checkpoint, version, batch, seq, objects, vsegments);

int64_t NowMs() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::system_clock::now().time_since_epoch())
        .count();
}

}  // namespace

PartitionOpLogReplica::PartitionOpLogReplica(std::string cluster,
                                             uint32_t partition_id,
                                             HaKvBackend& backend,
                                             SnapshotObjectStore* store,
                                             bool fixed_partitions)
    : cluster_(std::move(cluster)),
      partition_id_(partition_id),
      fixed_partitions_(fixed_partitions),
      source_(PartitionOpLogSourceId(partition_id)),
      snapshot_root_(ha::BuildBatchOpLogSnapshotRoot(cluster_, source_)),
      backend_(backend),
      store_(store),
      applier_(&metadata_, cluster_) {}

ErrorCode PartitionOpLogReplica::SetCursor(const DurablePrefix& cursor) {
    cursor_ = cursor;
    suffix_wait_since_.reset();
    applier_.Recover(cursor.last_seq);
    applier_.SetVSegmentStateHandler([this](const OpLogEntry& entry) {
        std::string detail;
        const auto error =
            vsegment::ApplyVSegmentStateEntry(entry, vsegments_, &detail);
        if (error != ErrorCode::OK) {
            LOG(ERROR) << "Partition OpLog vsegment replay failed partition_id="
                       << partition_id_ << " detail=" << detail;
        }
        return error == ErrorCode::OK;
    });
    reader_ = std::make_unique<OpLogBatchStandbyReader>(cluster_, backend_,
                                                        applier_, source_);
    return stream_present_ || fixed_partitions_
               ? reader_->SetBaselineCursor(cursor, stream_present_)
               : ErrorCode::OK;
}

ErrorCode PartitionOpLogReplica::Restore(const std::string& master_id) {
    caught_up_ = false;
    history_lost_ = false;
    reader_.reset();
    OpLogBatchStorage storage(cluster_, backend_, source_);
    DurablePrefix durable;
    auto read = storage.ReadDurablePrefix(durable);
    if (read == ErrorCode::ETCD_KEY_NOT_EXIST) {
        const auto range = BuildBatchRecordRange(cluster_, 0, source_);
        std::vector<KvPair> batches;
        const auto scan =
            backend_.Range(range.begin_key, range.end_key, 1, batches);
        if (scan != ErrorCode::OK) {
            return scan;
        }
        bool has_history = !batches.empty();
        if (!has_history && store_) {
            std::string latest;
            const auto snapshot = backend_.Get(
                ha::BuildBatchOpLogSnapshotLatestKey(cluster_, source_),
                latest);
            if (snapshot != ErrorCode::OK &&
                snapshot != ErrorCode::ETCD_KEY_NOT_EXIST) {
                return snapshot;
            }
            has_history = snapshot == ErrorCode::OK;
        }
        if (has_history) {
            // The first writer can initialize the stream between these reads.
            read = storage.ReadDurablePrefix(durable);
            if (read == ErrorCode::ETCD_KEY_NOT_EXIST) {
                history_lost_ = true;
                return ErrorCode::INCOMPLETE_OPLOG_CATCH_UP;
            }
        }
    }
    if (read != ErrorCode::OK && read != ErrorCode::ETCD_KEY_NOT_EXIST) {
        history_lost_ = read == ErrorCode::DESERIALIZE_FAIL;
        return read;
    }
    stream_present_ = read == ErrorCode::OK;
    uint64_t floor = 0;
    const auto floor_error = storage.ReadCompactionFloor(floor);
    if (floor_error != ErrorCode::OK &&
        floor_error != ErrorCode::ETCD_KEY_NOT_EXIST) {
        history_lost_ = floor_error == ErrorCode::INCOMPLETE_OPLOG_CATCH_UP;
        return floor_error;
    }
    if (floor > durable.batch_id ||
        ((durable.batch_id == 0) != (durable.last_seq == 0))) {
        history_lost_ = true;
        return ErrorCode::INCOMPLETE_OPLOG_CATCH_UP;
    }
    metadata_.Clear();
    vsegments_.clear();
    std::string cold_raw;
    const auto cold_error = backend_.Get(
        BuildPartitionColdStartKey(cluster_, partition_id_), cold_raw);
    DurablePrefix cold_cursor;
    if (cold_error == ErrorCode::OK) {
        if (!DecodeDurablePrefix(cold_raw, &cold_cursor) ||
            cold_cursor.batch_id > durable.batch_id ||
            cold_cursor.last_seq > durable.last_seq) {
            history_lost_ = true;
            return ErrorCode::DESERIALIZE_FAIL;
        }
    } else if (cold_error != ErrorCode::ETCD_KEY_NOT_EXIST) {
        return cold_error;
    }
    const auto install_baseline = [&](const DurablePrefix& cursor,
                                      const char* source) {
        const auto error = SetCursor(cursor);
        VLOG(1) << "event=partition_replay_baseline namespace=" << cluster_
                << " partition_id=" << partition_id_ << " master=" << master_id
                << " source=" << source << " batch=" << cursor.batch_id
                << " seq=" << cursor.last_seq << " floor=" << floor
                << " durable_batch=" << durable.batch_id << " error=" << error;
        return error;
    };
    const auto min_checkpoint =
        cold_error == ErrorCode::OK && cold_cursor.batch_id != UINT64_MAX
            ? std::max(floor, cold_cursor.batch_id + 1)
            : floor;
    ErrorCode snapshot_error = ErrorCode::OK;
    if (stream_present_ && store_) {
        BatchOpLogSnapshotProvider provider(cluster_, backend_, *store_,
                                            snapshot_root_, source_);
        StandbySegmentRegistry registry;
        auto baseline = provider.RestoreBaseline(metadata_, registry, &applier_,
                                                 min_checkpoint);
        if (baseline) {
            for (auto& state : baseline->vsegment_partitions) {
                const auto id = state.partition_id;
                vsegments_.emplace(id, std::move(state));
            }
            return install_baseline(
                {baseline->last_applied_batch_id, baseline->last_applied_seq},
                "snapshot");
        }
        metadata_.Clear();
        vsegments_.clear();
        snapshot_error = baseline.error();
    }
    if (stream_present_ && LoadCheckpoint(master_id, durable, min_checkpoint)) {
        return install_baseline(cursor_, "checkpoint");
    }
    // A temporary remote error remains retryable without another baseline.
    if (snapshot_error != ErrorCode::OK &&
        snapshot_error != ErrorCode::INCOMPLETE_OPLOG_CATCH_UP &&
        snapshot_error != ErrorCode::DESERIALIZE_FAIL) {
        return snapshot_error;
    }
    if (cold_error == ErrorCode::OK && cold_cursor.batch_id >= floor) {
        return install_baseline(cold_cursor, "cold_start");
    }
    if (floor != 0) {
        history_lost_ = true;
        return ErrorCode::INCOMPLETE_OPLOG_CATCH_UP;
    }
    return install_baseline({},
                            stream_present_ ? "oplog_start" : "empty_stream");
}

ErrorCode PartitionOpLogReplica::Poll(size_t max_batches) {
    if (!reader_) {
        return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }
    const auto now = std::chrono::steady_clock::now();
    const bool serializable =
        fixed_partitions_ &&
        (!suffix_wait_since_ ||
         now - *suffix_wait_since_ < std::chrono::seconds(2));
    auto result = reader_->PollOnce(max_batches, serializable);
    stream_present_ = stream_present_ || result.durable_prefix_present;
    if (auto cursor = reader_->GetLastAppliedDurablePrefix()) {
        cursor_ = *cursor;
    }
    if (result.disposition ==
        OpLogBatchStandbyPollDisposition::WAITING_FOR_SUFFIX) {
        if (!suffix_wait_since_) {
            suffix_wait_since_ = now;
        }
        caught_up_ = false;
        return ErrorCode::OK;
    }
    if (cursor_ == result.durable_prefix) {
        suffix_wait_since_.reset();
    }
    history_lost_ =
        result.disposition == OpLogBatchStandbyPollDisposition::FATAL &&
        (result.error == ErrorCode::INCOMPLETE_OPLOG_CATCH_UP ||
         result.error == ErrorCode::ETCD_KEY_NOT_EXIST ||
         result.error == ErrorCode::DESERIALIZE_FAIL);
    caught_up_ =
        result.disposition == OpLogBatchStandbyPollDisposition::OK &&
        (!result.durable_prefix_present || cursor_ == result.durable_prefix);
    return result.disposition == OpLogBatchStandbyPollDisposition::OK
               ? ErrorCode::OK
               : result.error;
}

ErrorCode PartitionOpLogReplica::CatchUp() {
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(30);
    while (std::chrono::steady_clock::now() < deadline) {
        const auto err = Poll(256);
        if (err != ErrorCode::OK || caught_up_) {
            return err;
        }
        if (suffix_wait_since_) {
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
    }
    return ErrorCode::INCOMPLETE_OPLOG_CATCH_UP;
}

void PartitionOpLogReplica::SnapshotObjects(
    std::vector<StandbyObjectEntry>& out) const {
    metadata_.Snapshot(out);
}

std::vector<vsegment::PartitionVSegmentSnapshot>
PartitionOpLogReplica::VSegments() const {
    std::vector<vsegment::PartitionVSegmentSnapshot> out;
    out.reserve(vsegments_.size());
    for (const auto& [id, state] : vsegments_) {
        out.push_back(state);
    }
    return out;
}

std::filesystem::path PartitionOpLogReplica::CheckpointPath(
    const std::string& master_id) const {
    const char* dir = std::getenv("MOONCAKE_SUBMASTER_CHECKPOINT_DIR");
    std::string node;
    for (unsigned char c : master_id) {
        constexpr char kHex[] = "0123456789abcdef";
        node += kHex[c >> 4];
        node += kHex[c & 15];
    }
    return std::filesystem::path(
               dir && *dir ? dir : "mooncake-submaster-checkpoints") /
           cluster_ / node / (std::to_string(partition_id_) + ".bin");
}

bool PartitionOpLogReplica::LoadCheckpoint(const std::string& master_id,
                                           const DurablePrefix& durable,
                                           uint64_t floor) {
    std::ifstream file(CheckpointPath(master_id), std::ios::binary);
    if (!file) {
        return false;
    }
    uint32_t checksum = 0;
    file.read(reinterpret_cast<char*>(&checksum), sizeof(checksum));
    const std::string data((std::istreambuf_iterator<char>(file)),
                           std::istreambuf_iterator<char>());
    if (data.empty() || Crc32cValue(data.data(), data.size()) != checksum) {
        return false;
    }
    Checkpoint checkpoint;
    if (struct_pack::deserialize_to(checkpoint, data) ||
        checkpoint.version != 1 || checkpoint.batch < floor ||
        checkpoint.batch > durable.batch_id ||
        checkpoint.seq > durable.last_seq ||
        (checkpoint.batch == durable.batch_id &&
         checkpoint.seq != durable.last_seq) ||
        (checkpoint.batch == 0) != (checkpoint.seq == 0)) {
        return false;
    }
    for (const auto& object : checkpoint.objects) {
        if (!metadata_.RestoreMetadata(object.tenant_id, object.key,
                                       object.metadata)) {
            metadata_.Clear();
            return false;
        }
    }
    for (auto& state : checkpoint.vsegments) {
        const auto id = state.partition_id;
        vsegments_.emplace(id, std::move(state));
    }
    cursor_ = {checkpoint.batch, checkpoint.seq};
    return true;
}

ErrorCode PartitionOpLogReplica::SaveCheckpoint(
    const std::string& master_id) const {
    if (!stream_present_ || !caught_up_ || cursor_.batch_id == 0) {
        return ErrorCode::OK;
    }
    Checkpoint checkpoint;
    checkpoint.batch = cursor_.batch_id;
    checkpoint.seq = cursor_.last_seq;
    SnapshotObjects(checkpoint.objects);
    checkpoint.vsegments = VSegments();
    auto bytes = struct_pack::serialize(checkpoint);
    const uint32_t checksum = Crc32cValue(bytes.data(), bytes.size());
    const auto path = CheckpointPath(master_id);
    auto temp = path;
    temp += ".tmp";
    std::error_code ec;
    std::filesystem::create_directories(path.parent_path(), ec);
    if (ec) {
        return ErrorCode::INTERNAL_ERROR;
    }
    std::ofstream output(temp, std::ios::binary | std::ios::trunc);
    output.write(reinterpret_cast<const char*>(&checksum), sizeof(checksum));
    output.write(bytes.data(), bytes.size());
    output.close();
    if (!output) {
        return ErrorCode::INTERNAL_ERROR;
    }
    std::filesystem::rename(temp, path, ec);
    return ec ? ErrorCode::INTERNAL_ERROR : ErrorCode::OK;
}

ErrorCode PartitionOpLogReplica::PublishSnapshot(
    const cvm::PartitionAssign& assignment, const std::string& master_id,
    const cvm::PartitionSnapshotJob& job, const std::string& job_value,
    size_t chunk_objects) {
    if (!store_ || !caught_up_ || cursor_.batch_id == 0) {
        return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }
    const auto assignment_key =
        cvm::AssignmentKey(cluster_, partition_id_, fixed_partitions_);
    std::string raw_assignment;
    EtcdRevisionId revision = 0;
    EtcdRevisionId read_revision = 0;
    auto err =
        EtcdHelper::GetRevisioned(assignment_key, /*serializable=*/false,
                                  raw_assignment, revision, read_revision);
    if (err != ErrorCode::OK) {
        return err;
    }
    if (revision != assignment.mod_revision) {
        return ErrorCode::ETCD_TRANSACTION_FAIL;
    }
    SnapshotMaintenanceLease lease(cluster_, source_);
    err = lease.Acquire();
    if (err != ErrorCode::OK) {
        return err;
    }
    const auto id =
        std::to_string(cursor_.batch_id) + "-" + lease.owner_token();
    BatchOpLogSnapshotWriter writer(*store_);
    const auto descriptor = writer.WriteMaterialized(
        metadata_, cursor_, assignment.epoch, VSegments(), snapshot_root_, id,
        chunk_objects, NowMs());
    if (!descriptor) {
        LOG(ERROR) << "Partition snapshot upload failed partition_id="
                   << partition_id_
                   << " detail=" << descriptor.error();
        return ErrorCode::INTERNAL_ERROR;
    }

    const std::vector<KvCompare> fences{
        {assignment_key, KvCompareKind::kValueEquals, raw_assignment},
        {cvm::PartitionSnapshotJobKey(cluster_, partition_id_),
         KvCompareKind::kValueEquals, job_value},
        {cvm::MasterRegistrationKey(cluster_, job.leader_id),
         KvCompareKind::kCreateRevisionEquals,
         {},
         job.leader_term}};
    std::optional<std::string> fallback;
    err = BatchOpLogSnapshotPublisher(backend_, cluster_, source_)
              .Publish(lease, *descriptor, &fallback, fences);
    if (err != ErrorCode::OK) {
        // Preserve artifacts after an ambiguous transaction result. A later GC
        // can reclaim them after checking the committed latest/fallback keys.
        if (err == ErrorCode::ETCD_TRANSACTION_FAIL) {
            (void)store_->DeleteObjectsWithPrefix(
                ha::BuildBatchOpLogSnapshotArtifactPrefix(snapshot_root_, id));
        }
        return err;
    }

    LOG(INFO) << "event=partition_snapshot_published partition_id="
              << partition_id_ << " executor=" << master_id
              << " namespace=" << cluster_ << " epoch=" << assignment.epoch
              << " assignment_rev=" << assignment.mod_revision
              << " leader_term=" << job.leader_term << " snapshot_id=" << id
              << " batch=" << cursor_.batch_id << " seq=" << cursor_.last_seq;

    uint64_t max_floor = cursor_.batch_id;
    std::vector<cvm::MasterRegistration> members;
    if (cvm::EtcdViewStore::LoadAllMasters(cluster_, members, revision) !=
        ErrorCode::OK) {
        return ErrorCode::OK;
    }
    for (const auto& sid : assignment.standby_ids) {
        if (!cvm::IsMemberAlive(members, sid) || sid == master_id) {
            continue;
        }
        std::string value;
        uint64_t batch = 0;
        if (backend_.Get(
                cvm::PartitionStandbyProgressKey(cluster_, partition_id_, sid),
                value) != ErrorCode::OK) {
            max_floor = 0;
            break;
        }
        const auto parsed =
            std::from_chars(value.data(), value.data() + value.size(), batch);
        if (parsed.ec != std::errc() ||
            parsed.ptr != value.data() + value.size()) {
            max_floor = 0;
            break;
        }
        max_floor = std::min(max_floor, batch);
    }
    BatchOpLogPruningCoordinator pruner(backend_, *store_, cluster_,
                                        snapshot_root_, source_);
    if (const auto prune_error =
            pruner.Run(lease, {}, max_floor, fences, !fixed_partitions_);
        prune_error != ErrorCode::OK) {
        LOG(WARNING) << "event=partition_prune_floor_deferred namespace="
                     << cluster_ << " partition_id=" << partition_id_
                     << " epoch=" << assignment.epoch << " snapshot_id=" << id
                     << " max_floor=" << max_floor << " error=" << prune_error;
    }
    BatchOpLogSnapshotGc gc(backend_, *store_, cluster_, snapshot_root_,
                            source_);
    if (gc.Run(lease, *descriptor, fallback) != ErrorCode::OK) {
        LOG(WARNING) << "Partition snapshot GC deferred partition_id="
                     << partition_id_;
    }
    return ErrorCode::OK;
}

}  // namespace mooncake
