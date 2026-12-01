#include "ha/oplog/oplog_batch_standby_reader.h"

#include <gtest/gtest.h>
#include <xxhash.h>

#include <map>
#include <functional>
#include <string_view>
#include <string>
#include <utility>
#include <vector>

#include "ha/kv/ha_kv_backend.h"
#include "ha/oplog/oplog_applier.h"
#include "ha/oplog/oplog_batch_codec.h"
#include "mock_metadata_store.h"

namespace mooncake::test {
namespace {

class FakeHaKvBackend : public HaKvBackend {
   public:
    ErrorCode DeleteRange(std::string_view, std::string_view) override {
        return ErrorCode::INVALID_PARAMS;
    }

    ErrorCode Get(std::string_view key, std::string& value) override {
        if (next_get_error_ != ErrorCode::OK) {
            auto error = next_get_error_;
            next_get_error_ = ErrorCode::OK;
            return error;
        }
        auto it = values_.find(std::string(key));
        if (it == values_.end()) {
            return ErrorCode::ETCD_KEY_NOT_EXIST;
        }
        value = it->second;
        return ErrorCode::OK;
    }
    ErrorCode Put(std::string_view key, std::string_view value) override {
        values_[std::string(key)] = std::string(value);
        return ErrorCode::OK;
    }
    ErrorCode Range(std::string_view begin_key, std::string_view end_key,
                    size_t limit, std::vector<KvPair>& kvs) override {
        if (before_range) {
            auto callback = std::move(before_range);
            callback();
        }
        if (next_range_error_ != ErrorCode::OK) {
            auto error = next_range_error_;
            next_range_error_ = ErrorCode::OK;
            return error;
        }
        kvs.clear();
        ++range_calls_;
        for (const auto& [key, value] : values_) {
            if (key >= begin_key && key < end_key) {
                kvs.push_back({.key = key, .value = value});
                if (limit != 0 && kvs.size() >= limit) break;
            }
        }
        return ErrorCode::OK;
    }
    ErrorCode RangeSerializable(std::string_view begin_key,
                                std::string_view end_key, size_t limit,
                                std::vector<KvPair>& kvs) override {
        const auto error = Range(begin_key, end_key, limit, kvs);
        if (hide_serializable_suffix && !kvs.empty()) {
            kvs.pop_back();
        }
        return error;
    }

    bool hide_serializable_suffix{false};
    bool SupportsTxn() const override { return true; }
    ErrorCode Txn(const KvTxn&) override { return ErrorCode::OK; }

    int range_calls() const { return range_calls_; }
    std::function<void()> before_range;
    void Erase(std::string_view key) { values_.erase(std::string(key)); }
    void FailNextGet(ErrorCode error) { next_get_error_ = error; }
    void FailNextRange(ErrorCode error) { next_range_error_ = error; }

   private:
    std::map<std::string, std::string> values_;
    int range_calls_{0};
    ErrorCode next_get_error_{ErrorCode::OK};
    ErrorCode next_range_error_{ErrorCode::OK};
};

OpLogEntry MakeEntry(uint64_t sequence_id) {
    OpLogEntry entry;
    entry.sequence_id = sequence_id;
    entry.op_type = OpType::REMOVE;
    entry.tenant_id = "tenant";
    entry.object_key = "key" + std::to_string(sequence_id);
    entry.checksum = static_cast<uint32_t>(
        XXH32(entry.payload.data(), entry.payload.size(), 0));
    entry.prefix_hash = static_cast<uint32_t>(
        XXH32(entry.object_key.data(), entry.object_key.size(), 0));
    return entry;
}

OpLogBatchRecord MakeBatch(uint64_t batch_id, uint64_t first_seq,
                           uint64_t last_seq) {
    OpLogBatchRecord batch;
    batch.batch_id = batch_id;
    batch.first_seq = first_seq;
    batch.last_seq = last_seq;
    for (uint64_t seq = first_seq; seq <= last_seq; ++seq) {
        batch.entries.push_back(MakeEntry(seq));
    }
    return batch;
}

}  // namespace

TEST(OpLogBatchStandbyReaderTest, LaggingRangeKeepsCursorUntilStrongRead) {
    FakeHaKvBackend backend;
    const auto source = PartitionOpLogSourceId(7);
    backend.Put(BuildDurablePrefixKey("clusterA", source),
                EncodeDurablePrefix({.batch_id = 2, .last_seq = 2}));
    for (uint64_t id = 1; id <= 2; ++id) {
        backend.Put(BuildBatchRecordKey("clusterA", id, source),
                    EncodeOpLogBatchRecord(MakeBatch(id, id, id)));
    }
    backend.hide_serializable_suffix = true;
    MockMetadataStore metadata;
    OpLogApplier applier(&metadata, "clusterA");
    OpLogBatchStandbyReader reader("clusterA", backend, applier, source);
    ASSERT_EQ(reader.SetBaselineCursor({}), ErrorCode::OK);

    const auto first = reader.PollOnce(64, true);
    EXPECT_EQ(first.disposition,
              OpLogBatchStandbyPollDisposition::WAITING_FOR_SUFFIX);
    ASSERT_TRUE(reader.GetLastAppliedDurablePrefix());
    EXPECT_EQ(reader.GetLastAppliedDurablePrefix()->batch_id, 1u);

    const auto rechecked = reader.PollOnce(64);
    ASSERT_EQ(rechecked.disposition, OpLogBatchStandbyPollDisposition::OK);
    ASSERT_TRUE(reader.GetLastAppliedDurablePrefix());
    EXPECT_EQ(reader.GetLastAppliedDurablePrefix()->batch_id, 2u);
}

TEST(OpLogBatchStandbyReaderTest, CancelsBetweenBatchesAndResumesAtNextBatch) {
    FakeHaKvBackend backend;
    const auto source = PartitionOpLogSourceId(7);
    backend.Put(BuildDurablePrefixKey("clusterA", source),
                EncodeDurablePrefix({.batch_id = 2, .last_seq = 2}));
    for (uint64_t id = 1; id <= 2; ++id) {
        backend.Put(BuildBatchRecordKey("clusterA", id, source),
                    EncodeOpLogBatchRecord(MakeBatch(id, id, id)));
    }
    MockMetadataStore metadata;
    OpLogApplier applier(&metadata, "clusterA");
    OpLogBatchStandbyReader reader("clusterA", backend, applier, source);
    ASSERT_EQ(reader.SetBaselineCursor({}), ErrorCode::OK);

    int checks = 0;
    const auto partial = reader.PollOnce(64, false, [&] { return ++checks == 2; });
    EXPECT_EQ(partial.error, ErrorCode::ETCD_CTX_CANCELLED);
    EXPECT_EQ(partial.disposition, OpLogBatchStandbyPollDisposition::RETRYABLE);
    EXPECT_EQ(partial.applied_batches, 1u);
    EXPECT_EQ(reader.LastFullyAppliedBatchId(), 1u);
    EXPECT_EQ(applier.GetExpectedSequenceId(), 2u);

    const auto resumed = reader.PollOnce();
    EXPECT_EQ(resumed.error, ErrorCode::OK);
    EXPECT_EQ(resumed.applied_batches, 1u);
    EXPECT_EQ(applier.GetExpectedSequenceId(), 3u);
    ASSERT_TRUE(reader.GetLastAppliedDurablePrefix());
    EXPECT_EQ(reader.GetLastAppliedDurablePrefix()->batch_id, 2u);
}

TEST(OpLogBatchStandbyReaderTest, CompactionFloorBoundariesAndDeletion) {
    FakeHaKvBackend backend;
    const std::string floor_key = "/oplog/clusterA/snapshot/compaction_floor";
    backend.Put(BuildDurablePrefixKey("clusterA"),
                EncodeDurablePrefix({.batch_id = 2, .last_seq = 2}));
    backend.Put(BuildBatchRecordKey("clusterA", 2),
                EncodeOpLogBatchRecord(MakeBatch(2, 2, 2)));
    MockMetadataStore metadata;
    OpLogApplier applier(&metadata, "clusterA");
    applier.Recover(2);
    OpLogBatchStandbyReader reader("clusterA", backend, applier);
    ASSERT_EQ(ErrorCode::OK,
              reader.SetBaselineCursor({.batch_id = 2, .last_seq = 2}));
    EXPECT_EQ(ErrorCode::OK, reader.PollOnce().error);
    for (const auto* value : {"1", "2", "3", "18446744073709551615"}) {
        backend.Put(floor_key, value);
        if (std::string(value) == "2") {
            backend.Erase(BuildBatchRecordKey("clusterA", 2));
        }
        const auto poll = reader.PollOnce();
        if (std::string(value) == "1" || std::string(value) == "2") {
            EXPECT_EQ(OpLogBatchStandbyPollDisposition::OK, poll.disposition);
        } else {
            EXPECT_EQ(OpLogBatchStandbyPollDisposition::REBOOTSTRAP_REQUIRED,
                      poll.disposition);
            EXPECT_EQ(0u, poll.applied_entries);
        }
        EXPECT_EQ(3u, applier.GetExpectedSequenceId());
    }
    backend.Erase(floor_key);
    backend.Put(BuildBatchRecordKey("clusterA", 2),
                EncodeOpLogBatchRecord(MakeBatch(2, 2, 2)));
    EXPECT_EQ(ErrorCode::OK, reader.PollOnce().error);
}

TEST(OpLogBatchStandbyReaderTest, InvalidFloorFailsClosed) {
    for (const auto* value :
         {"", "-1", "+1", " 1", "1 ", "1x", "18446744073709551616"}) {
        SCOPED_TRACE(value);
        FakeHaKvBackend backend;
        backend.Put("/oplog/clusterA/snapshot/compaction_floor", value);
        MockMetadataStore metadata;
        OpLogApplier applier(&metadata, "clusterA");
        OpLogBatchStandbyReader reader("clusterA", backend, applier);
        EXPECT_EQ(OpLogBatchStandbyPollDisposition::FATAL,
                  reader.PollOnce().disposition);
    }
}

TEST(OpLogBatchStandbyReaderTest, FloorAdvancingDuringPollRequiresRebootstrap) {
    FakeHaKvBackend backend;
    backend.Put(BuildDurablePrefixKey("clusterA"),
                EncodeDurablePrefix({.batch_id = 3, .last_seq = 3}));
    backend.Put(BuildBatchRecordKey("clusterA", 3),
                EncodeOpLogBatchRecord(MakeBatch(3, 3, 3)));
    backend.before_range = [&] {
        backend.Put("/oplog/clusterA/snapshot/compaction_floor", "2");
    };
    MockMetadataStore metadata;
    OpLogApplier applier(&metadata, "clusterA");
    applier.Recover(1);
    OpLogBatchStandbyReader reader("clusterA", backend, applier);
    ASSERT_EQ(ErrorCode::OK,
              reader.SetBaselineCursor({.batch_id = 1, .last_seq = 1}));
    const auto result = reader.PollOnce();
    EXPECT_EQ(OpLogBatchStandbyPollDisposition::REBOOTSTRAP_REQUIRED,
              result.disposition);
    EXPECT_EQ(2u, result.compaction_floor);
    EXPECT_EQ(0u, result.applied_entries);
    EXPECT_EQ(2u, applier.GetExpectedSequenceId());
}

TEST(OpLogBatchStandbyReaderTest, FloorDoesNotHideUnknownSuffixGap) {
    FakeHaKvBackend backend;
    backend.Put("/oplog/clusterA/snapshot/compaction_floor", "1");
    backend.Put(BuildDurablePrefixKey("clusterA"),
                EncodeDurablePrefix({.batch_id = 3, .last_seq = 3}));
    backend.Put(BuildBatchRecordKey("clusterA", 3),
                EncodeOpLogBatchRecord(MakeBatch(3, 3, 3)));
    MockMetadataStore metadata;
    OpLogApplier applier(&metadata, "clusterA");
    applier.Recover(1);
    OpLogBatchStandbyReader reader("clusterA", backend, applier);
    ASSERT_EQ(ErrorCode::OK,
              reader.SetBaselineCursor({.batch_id = 1, .last_seq = 1}));
    EXPECT_EQ(OpLogBatchStandbyPollDisposition::FATAL,
              reader.PollOnce().disposition);
    EXPECT_EQ(2u, applier.GetExpectedSequenceId());
}

TEST(OpLogBatchStandbyReaderTest, MissingPrefixWaitsWithoutLegacyFallback) {
    FakeHaKvBackend backend;
    MockMetadataStore metadata_store;
    OpLogApplier applier(&metadata_store, "clusterA");
    OpLogBatchStandbyReader reader("clusterA", backend, applier);

    auto result = reader.PollOnce();

    ASSERT_EQ(ErrorCode::OK, result.error);
    EXPECT_FALSE(result.durable_prefix_present);
    EXPECT_EQ(0u, result.applied_entries);
    EXPECT_EQ(1u, applier.GetExpectedSequenceId());
}

TEST(OpLogBatchStandbyReaderTest, EmptyBaselineWaitsOnlyForUncreatedPrefix) {
    for (const bool prefix_present : {false, true}) {
        SCOPED_TRACE(prefix_present);
        FakeHaKvBackend backend;
        MockMetadataStore metadata;
        OpLogApplier applier(&metadata, "clusterA");
        OpLogBatchStandbyReader reader("clusterA", backend, applier,
                                       PartitionOpLogSourceId(7));
        ASSERT_EQ(reader.SetBaselineCursor({}, prefix_present), ErrorCode::OK);

        const auto result = reader.PollOnce();
        EXPECT_FALSE(result.durable_prefix_present);
        EXPECT_EQ(result.disposition,
                  prefix_present ? OpLogBatchStandbyPollDisposition::FATAL
                                 : OpLogBatchStandbyPollDisposition::OK);
        EXPECT_EQ(result.error, prefix_present
                                    ? ErrorCode::INCOMPLETE_OPLOG_CATCH_UP
                                    : ErrorCode::OK);
    }
}

TEST(OpLogBatchStandbyReaderTest, UncreatedPrefixCannotSeedNonEmptyCursor) {
    FakeHaKvBackend backend;
    MockMetadataStore metadata;
    OpLogApplier applier(&metadata, "clusterA");
    applier.Recover(3);
    OpLogBatchStandbyReader reader("clusterA", backend, applier,
                                   PartitionOpLogSourceId(7));

    EXPECT_EQ(
        reader.SetBaselineCursor({1, 3}, /*durable_prefix_present=*/false),
        ErrorCode::INCOMPLETE_OPLOG_CATCH_UP);
    EXPECT_EQ(reader.SetBaselineCursor({0, 3}),
              ErrorCode::INCOMPLETE_OPLOG_CATCH_UP);
    EXPECT_FALSE(reader.GetLastAppliedDurablePrefix().has_value());
    EXPECT_EQ(applier.GetExpectedSequenceId(), 4u);
}

TEST(OpLogBatchStandbyReaderTest, EmptyPartitionRequiresFirstBatchAndSequence) {
    const auto source = PartitionOpLogSourceId(7);
    for (const auto& [batch_id, sequence] :
         {std::pair<uint64_t, uint64_t>{2, 1}, {1, 2}}) {
        SCOPED_TRACE(batch_id);
        FakeHaKvBackend backend;
        MockMetadataStore metadata;
        OpLogApplier applier(&metadata, "clusterA");
        OpLogBatchStandbyReader reader("clusterA", backend, applier, source);
        ASSERT_EQ(
            reader.SetBaselineCursor({}, /*durable_prefix_present=*/false),
            ErrorCode::OK);
        ASSERT_EQ(backend.Put(BuildDurablePrefixKey("clusterA", source),
                              EncodeDurablePrefix({batch_id, sequence})),
                  ErrorCode::OK);
        ASSERT_EQ(backend.Put(BuildBatchRecordKey("clusterA", batch_id, source),
                              EncodeOpLogBatchRecord(
                                  MakeBatch(batch_id, sequence, sequence))),
                  ErrorCode::OK);

        const auto result = reader.PollOnce();
        EXPECT_EQ(result.disposition, OpLogBatchStandbyPollDisposition::FATAL);
        EXPECT_EQ(result.error, ErrorCode::INCOMPLETE_OPLOG_CATCH_UP);
        EXPECT_EQ(result.applied_entries, 0u);
        EXPECT_EQ(applier.GetExpectedSequenceId(), 1u);
    }
}

TEST(OpLogBatchStandbyReaderTest, ResumesAfterSnapshotBatchCursor) {
    FakeHaKvBackend backend;
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildDurablePrefixKey("clusterA"),
                          EncodeDurablePrefix({.batch_id = 2, .last_seq = 2})));
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildBatchRecordKey("clusterA", 2),
                          EncodeOpLogBatchRecord(MakeBatch(2, 2, 2))));

    MockMetadataStore metadata_store;
    OpLogApplier applier(&metadata_store, "clusterA");
    applier.Recover(1);
    OpLogBatchStandbyReader reader("clusterA", backend, applier);
    ASSERT_EQ(ErrorCode::OK,
              reader.SetBaselineCursor({.batch_id = 1, .last_seq = 1}));

    const auto result = reader.PollOnce();
    EXPECT_EQ(ErrorCode::OK, result.error);
    EXPECT_EQ(1u, result.applied_entries);
    EXPECT_EQ(3u, applier.GetExpectedSequenceId());
}

TEST(OpLogBatchStandbyReaderTest, MissingPrefixAfterObservationFailsClosed) {
    FakeHaKvBackend backend;
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildDurablePrefixKey("clusterA"),
                          EncodeDurablePrefix({.batch_id = 1, .last_seq = 1})));
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildBatchRecordKey("clusterA", 1),
                          EncodeOpLogBatchRecord(MakeBatch(1, 1, 1))));
    MockMetadataStore metadata_store;
    OpLogApplier applier(&metadata_store, "clusterA");
    OpLogBatchStandbyReader reader("clusterA", backend, applier);
    ASSERT_EQ(ErrorCode::OK, reader.PollOnce().error);

    backend.Erase(BuildDurablePrefixKey("clusterA"));
    auto result = reader.PollOnce();

    EXPECT_NE(ErrorCode::OK, result.error);
    EXPECT_EQ(OpLogBatchStandbyPollDisposition::FATAL, result.disposition);
}

TEST(OpLogBatchStandbyReaderTest, PrefixTransportErrorIsRetryable) {
    FakeHaKvBackend backend;
    MockMetadataStore metadata_store;
    OpLogApplier applier(&metadata_store, "clusterA");
    OpLogBatchStandbyReader reader("clusterA", backend, applier);

    backend.FailNextGet(ErrorCode::ETCD_OPERATION_ERROR);
    auto result = reader.PollOnce();

    EXPECT_EQ(ErrorCode::ETCD_OPERATION_ERROR, result.error);
    EXPECT_EQ(OpLogBatchStandbyPollDisposition::RETRYABLE, result.disposition);
}

TEST(OpLogBatchStandbyReaderTest, RangeTransportErrorIsRetryable) {
    FakeHaKvBackend backend;
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildDurablePrefixKey("clusterA"),
                          EncodeDurablePrefix({.batch_id = 1, .last_seq = 1})));
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildBatchRecordKey("clusterA", 1),
                          EncodeOpLogBatchRecord(MakeBatch(1, 1, 1))));
    MockMetadataStore metadata_store;
    OpLogApplier applier(&metadata_store, "clusterA");
    OpLogBatchStandbyReader reader("clusterA", backend, applier);
    backend.FailNextRange(ErrorCode::ETCD_OPERATION_ERROR);

    auto result = reader.PollOnce();

    EXPECT_EQ(ErrorCode::ETCD_OPERATION_ERROR, result.error);
    EXPECT_EQ(OpLogBatchStandbyPollDisposition::RETRYABLE, result.disposition);
}

TEST(OpLogBatchStandbyReaderTest, MissingTargetBatchIsFatal) {
    FakeHaKvBackend backend;
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildDurablePrefixKey("clusterA"),
                          EncodeDurablePrefix({.batch_id = 1, .last_seq = 1})));
    MockMetadataStore metadata_store;
    OpLogApplier applier(&metadata_store, "clusterA");
    OpLogBatchStandbyReader reader("clusterA", backend, applier);

    auto result = reader.PollOnce();

    EXPECT_EQ(OpLogBatchStandbyPollDisposition::FATAL, result.disposition);
    EXPECT_EQ(ErrorCode::ETCD_KEY_NOT_EXIST, result.error);
}

TEST(OpLogBatchStandbyReaderTest, DurablePrefixRegressionFailsClosed) {
    FakeHaKvBackend backend;
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildDurablePrefixKey("clusterA"),
                          EncodeDurablePrefix({.batch_id = 1, .last_seq = 1})));
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildBatchRecordKey("clusterA", 1),
                          EncodeOpLogBatchRecord(MakeBatch(1, 1, 1))));
    MockMetadataStore metadata_store;
    OpLogApplier applier(&metadata_store, "clusterA");
    OpLogBatchStandbyReader reader("clusterA", backend, applier);
    ASSERT_EQ(ErrorCode::OK, reader.PollOnce().error);

    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildDurablePrefixKey("clusterA"),
                          EncodeDurablePrefix({.batch_id = 0, .last_seq = 0})));
    EXPECT_NE(ErrorCode::OK, reader.PollOnce().error);
}

TEST(OpLogBatchStandbyReaderTest, BatchZeroMustHaveZeroSequence) {
    FakeHaKvBackend backend;
    ASSERT_EQ(
        ErrorCode::OK,
        backend.Put(BuildDurablePrefixKey("clusterA"),
                    EncodeDurablePrefix({.batch_id = 0, .last_seq = 42})));
    MockMetadataStore metadata_store;
    OpLogApplier applier(&metadata_store, "clusterA");
    OpLogBatchStandbyReader reader("clusterA", backend, applier);

    auto result = reader.PollOnce();

    EXPECT_EQ(ErrorCode::INCOMPLETE_OPLOG_CATCH_UP, result.error);
    EXPECT_EQ(OpLogBatchStandbyPollDisposition::FATAL, result.disposition);
}

TEST(OpLogBatchStandbyReaderTest, RangeReadsBatchesWhenDurablePrefixAdvances) {
    FakeHaKvBackend backend;
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildDurablePrefixKey("clusterA"),
                          EncodeDurablePrefix({.batch_id = 1, .last_seq = 2})));
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildBatchRecordKey("clusterA", 1),
                          EncodeOpLogBatchRecord(MakeBatch(1, 1, 2))));
    MockMetadataStore metadata_store;
    OpLogApplier applier(&metadata_store, "clusterA");
    OpLogBatchStandbyReader reader("clusterA", backend, applier);

    auto result = reader.PollOnce();

    ASSERT_EQ(ErrorCode::OK, result.error);
    EXPECT_EQ(1, backend.range_calls());
    EXPECT_EQ(2u, result.applied_entries);
    EXPECT_EQ(3u, applier.GetExpectedSequenceId());
}

TEST(OpLogBatchStandbyReaderTest, DoesNothingWhenDurablePrefixDoesNotAdvance) {
    FakeHaKvBackend backend;
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildDurablePrefixKey("clusterA"),
                          EncodeDurablePrefix({.batch_id = 1, .last_seq = 1})));
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildBatchRecordKey("clusterA", 1),
                          EncodeOpLogBatchRecord(MakeBatch(1, 1, 1))));
    MockMetadataStore metadata_store;
    OpLogApplier applier(&metadata_store, "clusterA");
    OpLogBatchStandbyReader reader("clusterA", backend, applier);

    ASSERT_EQ(ErrorCode::OK, reader.PollOnce().error);
    int range_calls_after_first_poll = backend.range_calls();
    auto second = reader.PollOnce();

    ASSERT_EQ(ErrorCode::OK, second.error);
    EXPECT_EQ(0u, second.applied_entries);
    EXPECT_EQ(range_calls_after_first_poll, backend.range_calls());
    EXPECT_EQ(2u, applier.GetExpectedSequenceId());
}

TEST(OpLogBatchStandbyReaderTest, FullPageContinuesOnNextPoll) {
    FakeHaKvBackend backend;
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildDurablePrefixKey("clusterA"),
                          EncodeDurablePrefix({.batch_id = 3, .last_seq = 3})));
    for (uint64_t id = 1; id <= 3; ++id) {
        ASSERT_EQ(ErrorCode::OK,
                  backend.Put(BuildBatchRecordKey("clusterA", id),
                              EncodeOpLogBatchRecord(MakeBatch(id, id, id))));
    }
    MockMetadataStore metadata_store;
    OpLogApplier applier(&metadata_store, "clusterA");
    OpLogBatchStandbyReader reader("clusterA", backend, applier);

    auto first = reader.PollOnce(/*max_batches=*/2);
    ASSERT_EQ(ErrorCode::OK, first.error);
    EXPECT_EQ(2u, first.applied_entries);
    EXPECT_EQ(2u, first.applied_batches);
    EXPECT_EQ(3u, applier.GetExpectedSequenceId());
    EXPECT_FALSE(reader.GetLastAppliedDurablePrefix().has_value());
    EXPECT_EQ(2u, reader.LastFullyAppliedBatchId());

    auto second = reader.PollOnce(/*max_batches=*/2);
    ASSERT_EQ(ErrorCode::OK, second.error);
    EXPECT_EQ(1u, second.applied_entries);
    EXPECT_EQ(1u, second.applied_batches);
    EXPECT_EQ(4u, applier.GetExpectedSequenceId());
    EXPECT_EQ(3u, reader.LastFullyAppliedBatchId());
    auto applied_prefix = reader.GetLastAppliedDurablePrefix();
    ASSERT_TRUE(applied_prefix.has_value());
    EXPECT_EQ(3u, applied_prefix->batch_id);
    EXPECT_EQ(3u, applied_prefix->last_seq);
}

TEST(OpLogBatchStandbyReaderTest, ReportsValidZeroBoundaryAsComplete) {
    FakeHaKvBackend backend;
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildDurablePrefixKey("clusterA"),
                          EncodeDurablePrefix({.batch_id = 0, .last_seq = 0})));
    MockMetadataStore metadata_store;
    OpLogApplier applier(&metadata_store, "clusterA");
    OpLogBatchStandbyReader reader("clusterA", backend, applier);

    ASSERT_EQ(ErrorCode::OK, reader.PollOnce().error);
    auto applied_prefix = reader.GetLastAppliedDurablePrefix();
    ASSERT_TRUE(applied_prefix.has_value());
    EXPECT_EQ(0u, applied_prefix->batch_id);
    EXPECT_EQ(0u, applied_prefix->last_seq);
}

TEST(OpLogBatchStandbyReaderTest, RejectsPrefixPointingIntoBatch) {
    FakeHaKvBackend backend;
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildDurablePrefixKey("clusterA"),
                          EncodeDurablePrefix({.batch_id = 1, .last_seq = 2})));
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildBatchRecordKey("clusterA", 1),
                          EncodeOpLogBatchRecord(MakeBatch(1, 1, 3))));
    MockMetadataStore metadata_store;
    OpLogApplier applier(&metadata_store, "clusterA");
    OpLogBatchStandbyReader reader("clusterA", backend, applier);

    auto result = reader.PollOnce();

    EXPECT_NE(ErrorCode::OK, result.error);
    EXPECT_EQ(0u, result.applied_entries);
    EXPECT_EQ(1u, applier.GetExpectedSequenceId());
}

TEST(OpLogBatchStandbyReaderTest, AppliesExpandedEntriesInSequenceOrder) {
    FakeHaKvBackend backend;
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildDurablePrefixKey("clusterA"),
                          EncodeDurablePrefix({.batch_id = 2, .last_seq = 3})));
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildBatchRecordKey("clusterA", 1),
                          EncodeOpLogBatchRecord(MakeBatch(1, 1, 1))));
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildBatchRecordKey("clusterA", 2),
                          EncodeOpLogBatchRecord(MakeBatch(2, 2, 3))));
    MockMetadataStore metadata_store;
    OpLogApplier applier(&metadata_store, "clusterA");
    OpLogBatchStandbyReader reader("clusterA", backend, applier);

    auto result = reader.PollOnce();

    ASSERT_EQ(ErrorCode::OK, result.error);
    EXPECT_EQ(3u, result.applied_entries);
    EXPECT_EQ(4u, applier.GetExpectedSequenceId());
    auto applied_prefix = reader.GetLastAppliedDurablePrefix();
    ASSERT_TRUE(applied_prefix.has_value());
    EXPECT_EQ(2u, applied_prefix->batch_id);
    EXPECT_EQ(3u, applied_prefix->last_seq);
}

TEST(OpLogBatchStandbyReaderTest, AcceptsFirstBatchAfterSnapshotBaseline) {
    FakeHaKvBackend backend;
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildDurablePrefixKey("clusterA"),
                          EncodeDurablePrefix({.batch_id = 1, .last_seq = 4})));
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildBatchRecordKey("clusterA", 1),
                          EncodeOpLogBatchRecord(MakeBatch(1, 3, 4))));
    MockMetadataStore metadata_store;
    OpLogApplier applier(&metadata_store, "clusterA");
    applier.Recover(2);
    OpLogBatchStandbyReader reader("clusterA", backend, applier);

    auto result = reader.PollOnce();

    ASSERT_EQ(ErrorCode::OK, result.error);
    EXPECT_EQ(2u, result.applied_entries);
    EXPECT_EQ(5u, applier.GetExpectedSequenceId());
}

TEST(OpLogBatchStandbyReaderTest, FailsWhenLaterBatchHasSequenceGap) {
    FakeHaKvBackend backend;
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildDurablePrefixKey("clusterA"),
                          EncodeDurablePrefix({.batch_id = 2, .last_seq = 4})));
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildBatchRecordKey("clusterA", 1),
                          EncodeOpLogBatchRecord(MakeBatch(1, 1, 2))));
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildBatchRecordKey("clusterA", 2),
                          EncodeOpLogBatchRecord(MakeBatch(2, 4, 4))));
    MockMetadataStore metadata_store;
    OpLogApplier applier(&metadata_store, "clusterA");
    OpLogBatchStandbyReader reader("clusterA", backend, applier);

    auto result = reader.PollOnce();

    EXPECT_NE(ErrorCode::OK, result.error);
    EXPECT_EQ(2u, result.applied_entries);
    EXPECT_EQ(1u, result.applied_batches);
    EXPECT_EQ(3u, applier.GetExpectedSequenceId());
    EXPECT_FALSE(reader.GetLastAppliedDurablePrefix().has_value());
}

TEST(OpLogBatchStandbyReaderTest, MissingBatchMarksReaderUnhealthy) {
    FakeHaKvBackend backend;
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildDurablePrefixKey("clusterA"),
                          EncodeDurablePrefix({.batch_id = 2, .last_seq = 2})));
    MockMetadataStore metadata_store;
    OpLogApplier applier(&metadata_store, "clusterA");
    OpLogBatchStandbyReader reader("clusterA", backend, applier);

    auto result = reader.PollOnce();

    EXPECT_NE(ErrorCode::OK, result.error);
    EXPECT_EQ(0u, result.applied_entries);
    EXPECT_EQ(1u, applier.GetExpectedSequenceId());
}

TEST(OpLogBatchStandbyReaderTest, StartsFromEarliestExistingBatch) {
    FakeHaKvBackend backend;
    ASSERT_EQ(
        ErrorCode::OK,
        backend.Put(BuildDurablePrefixKey("clusterA"),
                    EncodeDurablePrefix({.batch_id = 42, .last_seq = 44})));
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildBatchRecordKey("clusterA", 42),
                          EncodeOpLogBatchRecord(MakeBatch(42, 43, 44))));
    MockMetadataStore metadata_store;
    OpLogApplier applier(&metadata_store, "clusterA");
    applier.Recover(42);
    OpLogBatchStandbyReader reader("clusterA", backend, applier);

    auto result = reader.PollOnce();

    EXPECT_EQ(ErrorCode::OK, result.error);
    EXPECT_EQ(2u, result.applied_entries);
    EXPECT_EQ(45u, applier.GetExpectedSequenceId());
}

TEST(OpLogBatchStandbyReaderTest, RejectsSequenceOverlapAcrossBatches) {
    FakeHaKvBackend backend;
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildDurablePrefixKey("clusterA"),
                          EncodeDurablePrefix({.batch_id = 2, .last_seq = 3})));
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildBatchRecordKey("clusterA", 1),
                          EncodeOpLogBatchRecord(MakeBatch(1, 1, 2))));
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildBatchRecordKey("clusterA", 2),
                          EncodeOpLogBatchRecord(MakeBatch(2, 2, 3))));
    MockMetadataStore metadata_store;
    OpLogApplier applier(&metadata_store, "clusterA");
    OpLogBatchStandbyReader reader("clusterA", backend, applier);

    auto result = reader.PollOnce();

    EXPECT_NE(ErrorCode::OK, result.error);
    EXPECT_EQ(2u, result.applied_entries);
    EXPECT_EQ(3u, applier.GetExpectedSequenceId());
}

TEST(OpLogBatchStandbyReaderTest, ChecksumFailureMarksReaderUnhealthy) {
    FakeHaKvBackend backend;
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildDurablePrefixKey("clusterA"),
                          EncodeDurablePrefix({.batch_id = 1, .last_seq = 1})));
    std::string encoded = EncodeOpLogBatchRecord(MakeBatch(1, 1, 1));
    encoded.back() = static_cast<char>(encoded.back() ^ 0x1);
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildBatchRecordKey("clusterA", 1), encoded));
    MockMetadataStore metadata_store;
    OpLogApplier applier(&metadata_store, "clusterA");
    OpLogBatchStandbyReader reader("clusterA", backend, applier);

    auto result = reader.PollOnce();

    EXPECT_NE(ErrorCode::OK, result.error);
    EXPECT_EQ(0u, result.applied_entries);
    EXPECT_EQ(1u, applier.GetExpectedSequenceId());
}

TEST(OpLogBatchStandbyReaderTest, RejectsFutureFirstSequence) {
    FakeHaKvBackend backend;
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildDurablePrefixKey("clusterA"),
                          EncodeDurablePrefix({.batch_id = 1, .last_seq = 2})));
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildBatchRecordKey("clusterA", 1),
                          EncodeOpLogBatchRecord(MakeBatch(1, 2, 2))));
    MockMetadataStore metadata_store;
    OpLogApplier applier(&metadata_store, "clusterA");
    OpLogBatchStandbyReader reader("clusterA", backend, applier);

    auto result = reader.PollOnce();
    EXPECT_EQ(ErrorCode::INCOMPLETE_OPLOG_CATCH_UP, result.error);
    EXPECT_EQ(OpLogBatchStandbyPollDisposition::FATAL, result.disposition);
    EXPECT_EQ(0u, result.applied_entries);
    EXPECT_EQ(1u, applier.GetExpectedSequenceId());
}

TEST(OpLogBatchStandbyReaderTest, AlreadyAppliedEntriesAreSkipped) {
    FakeHaKvBackend backend;
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildDurablePrefixKey("clusterA"),
                          EncodeDurablePrefix({.batch_id = 1, .last_seq = 3})));
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildBatchRecordKey("clusterA", 1),
                          EncodeOpLogBatchRecord(MakeBatch(1, 1, 3))));
    MockMetadataStore metadata_store;
    OpLogApplier applier(&metadata_store, "clusterA");
    applier.Recover(2);
    OpLogBatchStandbyReader reader("clusterA", backend, applier);

    auto result = reader.PollOnce();

    ASSERT_EQ(ErrorCode::OK, result.error);
    EXPECT_EQ(1u, result.applied_entries);
    EXPECT_EQ(4u, applier.GetExpectedSequenceId());
}

}  // namespace mooncake::test
