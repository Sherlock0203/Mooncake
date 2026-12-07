#include "ha/oplog/ordered_oplog_writer.h"

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <deque>
#include <iterator>
#include <map>
#include <mutex>
#include <thread>
#include <unordered_set>
#include <utility>
#include <vector>

#include <async_simple/Promise.h>

#include "mooncake_logging.h"
#include "ha/oplog/oplog_test_failpoint.h"
#include "ha_metric_manager.h"

namespace mooncake {

struct OrderedOpLogWriter::Impl {
    using DurableWaiters =
        std::multimap<uint64_t, async_simple::Promise<ErrorCode>>;

#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
    using Clock = std::chrono::steady_clock;
#endif

    struct PendingEntry {
        OpLogEntry entry;
        DurableCallback callback;
        // Entries committed together via CommitBatch share a non-zero group
        // id and must be sealed into the same batch record.
        uint64_t group{0};
#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
        Clock::time_point committed_at{};
        Clock::time_point durable_at{};
#endif
    };

    explicit Impl(OrderedOpLogWriterConfig config, WriteBatchFn write_batch,
                  TerminalCallback terminal_callback)
        : config(std::move(config)),
          write_batch(std::move(write_batch)),
          terminal_callback(std::move(terminal_callback)) {
        if (this->config.max_entries_per_batch == 0) {
            this->config.max_entries_per_batch = 1;
        }
        if (this->config.initial_durable_prefix.last_seq == UINT64_MAX ||
            this->config.initial_durable_prefix.batch_id == UINT64_MAX) {
            accepting = false;
            last_error = ErrorCode::INVALID_PARAMS;
            return;
        }
        next_sequence_id = this->config.initial_durable_prefix.last_seq + 1;
    }

    void PublishRuntime(bool activate = false) {
        if (!activate && runtime_owner == 0) return;
        HAMetricManager::WriterRuntimeSnapshot snapshot;
        snapshot.accepting = accepting;
        snapshot.retry_count = retry_count;
        snapshot.retry_delay_ms = retry_delay_ms;
        snapshot.waiting_slots = open_waiting_slots;
        snapshot.committed_queue_depth =
            committed_entries.size() + ready_entries.size();
        snapshot.callback_queue_depth = callback_entries.size();
        snapshot.durable_batch_id = durable_prefix.batch_id;
        snapshot.durable_sequence = durable_prefix.last_seq;
        snapshot.last_error = static_cast<int64_t>(last_error);
        snapshot.terminal_reason = terminal_reason;
        snapshot.stuck_range = stuck_range;
        if (activate) {
            runtime_owner =
                HAMetricManager::instance().activate_writer_runtime(snapshot);
        } else {
            HAMetricManager::instance().update_writer_runtime(runtime_owner,
                                                              snapshot);
        }
    }

    void SealCommittedEntriesIfIdle() {
        if (batch_busy || committed_entries.empty()) {
            return;
        }
        size_t count = 0;
        size_t bytes = 0;
        while (count < committed_entries.size()) {
            size_t end = count + 1;
            const auto group = committed_entries[count].group;
            while (group != 0 && end < committed_entries.size() &&
                   committed_entries[end].group == group) ++end;
            if (end > config.max_entries_per_batch) break;
            size_t group_bytes = 0;
            for (size_t i = count; i < end; ++i) {
                const auto& entry = committed_entries[i].entry;
                group_bytes += sizeof(entry) + entry.tenant_id.size() +
                               entry.object_key.size() + entry.payload.size();
            }
            if (config.max_batch_bytes &&
                group_bytes > config.max_batch_bytes - bytes) break;
            bytes += group_bytes;
            count = end;
        }
        // Admission rejects oversized single entries/groups, so progress is
        // always possible without splitting an atomic commit group.
        ready_entries.reserve(count);
        for (size_t i = 0; i < count; ++i) {
            ready_entries.push_back(std::move(committed_entries.front()));
            committed_entries.pop_front();
        }
#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
        HAMetricManager::instance().set_batch_record_committed_queue_depth(
            committed_entries.size() + ready_entries.size());
#endif
        open_waiting_slots -= count;
        batch_busy = true;
    }

    // The local sequence still advances over discarded entries. Keep ranges
    // so that waiters created after the batch completes see the same result.
    ErrorCode RejectionAt(uint64_t sequence) const {
        const auto after = rejected_ranges.upper_bound(sequence);
        if (after == rejected_ranges.begin()) return ErrorCode::OK;
        const auto& range = std::prev(after)->second;
        return sequence <= range.last ? range.error : ErrorCode::OK;
    }

    void RecordRejection(const OpLogEntry& entry, ErrorCode error) {
        const auto sequence = entry.sequence_id;
        if (!rejected_ranges.empty() &&
            rejected_ranges.rbegin()->second.last + 1 == sequence &&
            rejected_ranges.rbegin()->second.error == error) {
            rejected_ranges.rbegin()->second.last = sequence;
        } else {
            rejected_ranges.emplace(sequence, RejectedRange{sequence, error});
        }
        ReleaseEntry(entry);
    }

    void ReleaseEntry(const OpLogEntry& entry) {
        buffered_bytes -= sizeof(entry) + entry.tenant_id.size() +
                          entry.object_key.size() + entry.payload.size();
        const auto pending = pending_by_partition.find(entry.cvm_partition_id);
        if (pending != pending_by_partition.end() && --pending->second == 0) {
            pending_by_partition.erase(pending);
        }
    }

    // Called with mutex held. Extracting nodes avoids allocating while
    // advancing the prefix and leaves later waiters untouched.
    std::map<ErrorCode, DurableWaiters> TakeCoveredWaiters() {
        std::map<ErrorCode, DurableWaiters> covered;
        auto end = durable_waiters.upper_bound(durable_prefix.last_seq);
        for (auto it = durable_waiters.begin(); it != end;) {
            auto current = it++;
            covered[RejectionAt(current->first)].insert(
                durable_waiters.extract(current));
        }
        return covered;
    }

    // A continuation may run inline and reenter the writer, so never call
    // this while holding mutex.
    static void CompleteWaiters(DurableWaiters waiters, ErrorCode error) {
        for (auto& waiter : waiters) {
            waiter.second.setValue(ErrorCode{error});
        }
    }

    void EnterTerminalState(ErrorCode error,
                            OrderedOpLogWriterTerminalReason reason) {
        TerminalCallback callback;
        std::optional<OrderedOpLogWriterTerminalState> state;
        DurableWaiters waiters;
        {
            std::lock_guard<std::mutex> lock(mutex);
            if (stop_requested || terminal_state.has_value()) {
                return;
            }
            terminal_state = {
                .error = error,
                .reason = reason,
                .durable_prefix = durable_prefix,
                .occurred_at_ms = static_cast<uint64_t>(
                    std::chrono::duration_cast<std::chrono::milliseconds>(
                        std::chrono::system_clock::now().time_since_epoch())
                        .count())};
            accepting = false;
            last_error = error;
            retry_delay_ms = 0;
            terminal_reason =
                reason == OrderedOpLogWriterTerminalReason::kRetryTimeout
                    ? "retry_timeout"
                : reason == OrderedOpLogWriterTerminalReason::kFenced
                    ? "fenced"
                    : "non_retryable_write_error";
            PublishRuntime();
            callback = terminal_callback;
            state = terminal_state;
            waiters.swap(durable_waiters);
        }
        cv.notify_all();
        CompleteWaiters(std::move(waiters), error);
        if (callback) {
            callback(*state);
        }
    }

    OrderedOpLogWriterConfig config;
    WriteBatchFn write_batch;
    TerminalCallback terminal_callback;
    std::optional<OrderedOpLogWriterTerminalState> terminal_state;
    mutable std::mutex mutex;
    std::condition_variable cv;
    bool accepting{true};
    bool running{false};
    bool stop_requested{false};
    bool callback_stop_requested{false};
    ErrorCode last_error{ErrorCode::OK};
    uint64_t retry_count{0};
    uint64_t runtime_owner{0};
    uint64_t retry_delay_ms{0};
    std::string terminal_reason;
    std::optional<std::pair<uint64_t, uint64_t>> stuck_range;
    uint64_t next_reservation_id{1};
    uint64_t next_sequence_id{1};
    uint64_t next_group_id{1};
    DurablePrefix durable_prefix{config.initial_durable_prefix};
    DurableWaiters durable_waiters;
    struct RejectedRange {
        uint64_t last;
        ErrorCode error;
    };
    std::map<uint64_t, RejectedRange> rejected_ranges;
    size_t open_waiting_slots{0};
    size_t buffered_bytes{0};
    std::map<uint32_t, size_t> pending_by_partition;
    std::unordered_set<uint64_t> active_reservations;
    std::deque<PendingEntry> committed_entries;
    std::vector<PendingEntry> ready_entries;
    bool batch_busy{false};
    std::deque<PendingEntry> callback_entries;
    std::thread writer_thread;
    std::thread callback_thread;
};

namespace {

bool IsRetryableWriteError(ErrorCode error) {
    return error == ErrorCode::ETCD_OPERATION_ERROR ||
           error == ErrorCode::ETCD_CTX_CANCELLED ||
           error == ErrorCode::PERSISTENT_FAIL;
}

}  // namespace

OrderedOpLogWriter::Reservation::Reservation() = default;

OrderedOpLogWriter::Reservation::Reservation(OrderedOpLogWriter* writer,
                                             uint64_t id, uint64_t slots)
    : writer_(writer), id_(id), slots_(slots) {}

OrderedOpLogWriter::Reservation::Reservation(Reservation&& other) noexcept
    : writer_(other.writer_), id_(other.id_), slots_(other.slots_) {
    other.writer_ = nullptr;
    other.id_ = 0;
    other.slots_ = 0;
}

OrderedOpLogWriter::Reservation& OrderedOpLogWriter::Reservation::operator=(
    Reservation&& other) noexcept {
    if (this != &other) {
        if (writer_ != nullptr) {
            writer_->Abort(std::move(*this));
        }
        writer_ = other.writer_;
        id_ = other.id_;
        slots_ = other.slots_;
        other.writer_ = nullptr;
        other.id_ = 0;
        other.slots_ = 0;
    }
    return *this;
}

OrderedOpLogWriter::Reservation::~Reservation() {
    if (writer_ != nullptr) {
        writer_->Abort(std::move(*this));
    }
}

OrderedOpLogWriter::PendingHandle::PendingHandle() = default;

OrderedOpLogWriter::PendingHandle::PendingHandle(uint64_t sequence_id)
    : sequence_id_(sequence_id) {}

uint64_t OrderedOpLogWriter::PendingHandle::sequence_id() const {
    return sequence_id_;
}

OrderedOpLogWriter::OrderedOpLogWriter(OrderedOpLogWriterConfig config,
                                       WriteBatchFn write_batch,
                                       TerminalCallback terminal_callback)
    : impl_(std::make_unique<Impl>(std::move(config), std::move(write_batch),
                                   std::move(terminal_callback))) {}

void OrderedOpLogWriter::ActivateRuntimeMetrics() {
    std::lock_guard<std::mutex> lock(impl_->mutex);
    if (impl_->runtime_owner == 0) impl_->PublishRuntime(true);
}

OrderedOpLogWriter::~OrderedOpLogWriter() { Stop(); }

tl::expected<OrderedOpLogWriter::Reservation, ErrorCode>
OrderedOpLogWriter::Reserve() {
    return ReserveBatch(1);
}

tl::expected<OrderedOpLogWriter::Reservation, ErrorCode>
OrderedOpLogWriter::ReserveBatch(size_t entry_count) {
    std::lock_guard<std::mutex> lock(impl_->mutex);
    if (impl_->terminal_state.has_value()) {
        return tl::make_unexpected(impl_->terminal_state->error);
    }
    if (!impl_->accepting) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    if (entry_count == 0) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (entry_count > impl_->config.max_entries_per_batch ||
        impl_->open_waiting_slots >
            impl_->config.max_entries_per_batch - entry_count) {
        return tl::make_unexpected(ErrorCode::TASK_PENDING_LIMIT_EXCEEDED);
    }
    const uint64_t id = impl_->next_reservation_id++;
    impl_->active_reservations.insert(id);
    impl_->open_waiting_slots += entry_count;
    impl_->PublishRuntime();
    return Reservation(this, id, entry_count);
}

tl::expected<OrderedOpLogWriter::PendingHandle, ErrorCode>
OrderedOpLogWriter::Commit(Reservation&& reservation, OpLogEntry entry,
                           DurableCallback callback) {
    std::lock_guard<std::mutex> lock(impl_->mutex);
    if (reservation.writer_ != this ||
        impl_->active_reservations.erase(reservation.id_) == 0) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto reject_reservation =
        [&](ErrorCode error) -> tl::expected<PendingHandle, ErrorCode> {
        impl_->open_waiting_slots -= reservation.slots_;
        reservation.writer_ = nullptr;
        reservation.id_ = 0;
        reservation.slots_ = 0;
        impl_->PublishRuntime();
        return tl::make_unexpected(error);
    };
    if (impl_->terminal_state.has_value()) {
        return reject_reservation(impl_->terminal_state->error);
    }
    if (impl_->stop_requested) {
        return reject_reservation(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    std::string reason;
    if (!ValidateOpLogBatchEntry(entry, &reason)) {
        return reject_reservation(ErrorCode::INVALID_PARAMS);
    }
    if (impl_->config.prepare_entry) {
        const auto err = impl_->config.prepare_entry(entry);
        if (err != ErrorCode::OK) {
            return reject_reservation(err);
        }
    }
    const size_t bytes = sizeof(entry) + entry.tenant_id.size() +
                         entry.object_key.size() + entry.payload.size();
    if (impl_->config.max_batch_bytes &&
        bytes > impl_->config.max_batch_bytes) {
        return reject_reservation(ErrorCode::TASK_PENDING_LIMIT_EXCEEDED);
    }
    if (const size_t cap = impl_->config.max_buffered_bytes;
        cap && bytes > cap - impl_->buffered_bytes) {
        return reject_reservation(ErrorCode::TASK_PENDING_LIMIT_EXCEEDED);
    }
    impl_->buffered_bytes += bytes;
    if (entry.cvm_partition_id != UINT32_MAX) {
        ++impl_->pending_by_partition[entry.cvm_partition_id];
    }
    reservation.writer_ = nullptr;
    reservation.id_ = 0;
    reservation.slots_ = 0;
    entry.timestamp_ms = 0;
    entry.checksum = ComputeOpLogChecksum(entry.payload);
    entry.prefix_hash = 0;
    entry.sequence_id = impl_->next_sequence_id++;
    const uint64_t sequence_id = entry.sequence_id;
    Impl::PendingEntry pending{.entry = std::move(entry),
                               .callback = std::move(callback)};
#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
    pending.committed_at = Impl::Clock::now();
#endif
    impl_->committed_entries.push_back(std::move(pending));
#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
    HAMetricManager::instance().set_batch_record_committed_queue_depth(
        impl_->committed_entries.size() + impl_->ready_entries.size());
#endif
    impl_->SealCommittedEntriesIfIdle();
    impl_->PublishRuntime();
    impl_->cv.notify_all();
    return PendingHandle(sequence_id);
}

tl::expected<std::vector<OrderedOpLogWriter::PendingHandle>, ErrorCode>
OrderedOpLogWriter::CommitBatch(Reservation&& reservation,
                                std::vector<OpLogEntry> entries,
                                DurableCallback callback) {
    std::lock_guard<std::mutex> lock(impl_->mutex);
    if (reservation.writer_ != this ||
        impl_->active_reservations.erase(reservation.id_) == 0) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto reject_reservation = [&](ErrorCode error)
        -> tl::expected<std::vector<PendingHandle>, ErrorCode> {
        impl_->open_waiting_slots -= reservation.slots_;
        reservation.writer_ = nullptr;
        reservation.id_ = 0;
        reservation.slots_ = 0;
        impl_->PublishRuntime();
        return tl::make_unexpected(error);
    };
    if (entries.empty() || entries.size() != reservation.slots_) {
        return reject_reservation(ErrorCode::INVALID_PARAMS);
    }
    if (impl_->terminal_state.has_value()) {
        return reject_reservation(impl_->terminal_state->error);
    }
    if (impl_->stop_requested) {
        return reject_reservation(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    size_t bytes = 0;
    for (auto& entry : entries) {
        std::string reason;
        if (!ValidateOpLogBatchEntry(entry, &reason)) {
            return reject_reservation(ErrorCode::INVALID_PARAMS);
        }
        if (impl_->config.prepare_entry) {
            const auto err = impl_->config.prepare_entry(entry);
            if (err != ErrorCode::OK) {
                return reject_reservation(err);
            }
        }
        bytes += sizeof(entry) + entry.tenant_id.size() +
                 entry.object_key.size() + entry.payload.size();
    }
    if (impl_->config.max_batch_bytes &&
        bytes > impl_->config.max_batch_bytes) {
        return reject_reservation(ErrorCode::TASK_PENDING_LIMIT_EXCEEDED);
    }
    if (const size_t cap = impl_->config.max_buffered_bytes;
        cap && bytes > cap - impl_->buffered_bytes) {
        return reject_reservation(ErrorCode::TASK_PENDING_LIMIT_EXCEEDED);
    }
    impl_->buffered_bytes += bytes;
    reservation.writer_ = nullptr;
    reservation.id_ = 0;
    reservation.slots_ = 0;
    const uint64_t group = impl_->next_group_id++;
    std::vector<PendingHandle> handles;
    handles.reserve(entries.size());
    for (auto& entry : entries) {
        entry.timestamp_ms = 0;
        entry.checksum = ComputeOpLogChecksum(entry.payload);
        entry.prefix_hash = 0;
        entry.sequence_id = impl_->next_sequence_id++;
        handles.push_back(PendingHandle(entry.sequence_id));
        if (entry.cvm_partition_id != UINT32_MAX) {
            ++impl_->pending_by_partition[entry.cvm_partition_id];
        }
        Impl::PendingEntry pending{.entry = std::move(entry),
                                   .callback = callback};
        pending.group = group;
#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
        pending.committed_at = Impl::Clock::now();
#endif
        impl_->committed_entries.push_back(std::move(pending));
    }
#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
    HAMetricManager::instance().set_batch_record_committed_queue_depth(
        impl_->committed_entries.size() + impl_->ready_entries.size());
#endif
    impl_->SealCommittedEntriesIfIdle();
    impl_->PublishRuntime();
    impl_->cv.notify_all();
    return handles;
}

void OrderedOpLogWriter::Abort(Reservation&& reservation) {
    std::lock_guard<std::mutex> lock(impl_->mutex);
    if (reservation.writer_ == this &&
        impl_->active_reservations.erase(reservation.id_) != 0) {
        impl_->open_waiting_slots -= reservation.slots_;
    }
    reservation.writer_ = nullptr;
    reservation.id_ = 0;
    reservation.slots_ = 0;
    impl_->PublishRuntime();
}

async_simple::Future<ErrorCode> OrderedOpLogWriter::AwaitDurable(
    uint64_t sequence) {
    std::lock_guard<std::mutex> lock(impl_->mutex);
    if (impl_->durable_prefix.last_seq >= sequence) {
        return async_simple::makeReadyFuture<ErrorCode>(
            impl_->RejectionAt(sequence));
    }
    if (impl_->terminal_state.has_value()) {
        return async_simple::makeReadyFuture<ErrorCode>(
            ErrorCode{impl_->terminal_state->error});
    }
    if (impl_->stop_requested) {
        return async_simple::makeReadyFuture<ErrorCode>(
            ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    async_simple::Promise<ErrorCode> promise;
    auto future = promise.getFuture();
    impl_->durable_waiters.emplace(sequence, std::move(promise));
    return future;
}

bool OrderedOpLogWriter::IsAccepting() const {
    std::lock_guard<std::mutex> lock(impl_->mutex);
    return impl_->accepting &&
           (!impl_->config.max_buffered_bytes ||
            impl_->buffered_bytes < impl_->config.max_buffered_bytes);
}

bool OrderedOpLogWriter::IsPartitionDrained(uint32_t partition_id) const {
    std::lock_guard<std::mutex> lock(impl_->mutex);
    return !impl_->pending_by_partition.count(partition_id);
}

bool OrderedOpLogWriter::IsCallbackThread() const {
    std::lock_guard<std::mutex> lock(impl_->mutex);
    return impl_->callback_thread.joinable() &&
           impl_->callback_thread.get_id() == std::this_thread::get_id();
}

ErrorCode OrderedOpLogWriter::LastError() const {
    std::lock_guard<std::mutex> lock(impl_->mutex);
    return impl_->last_error;
}

std::optional<OrderedOpLogWriterTerminalState>
OrderedOpLogWriter::GetTerminalState() const {
    std::lock_guard<std::mutex> lock(impl_->mutex);
    return impl_->terminal_state;
}

void OrderedOpLogWriter::SetTerminalCallback(TerminalCallback callback) {
    std::optional<OrderedOpLogWriterTerminalState> terminal;
    TerminalCallback notify;
    {
        std::lock_guard<std::mutex> lock(impl_->mutex);
        impl_->terminal_callback = std::move(callback);
        notify = impl_->terminal_callback;
        terminal = impl_->terminal_state;
    }
    if (terminal && notify) {
        notify(*terminal);
    }
}

ErrorCode OrderedOpLogWriter::WaitDurable(
    uint64_t sequence_id, std::chrono::milliseconds warning_interval) {
    warning_interval = std::max(warning_interval, std::chrono::milliseconds(1));
    std::unique_lock<std::mutex> lock(impl_->mutex);
    if (sequence_id == 0 || sequence_id >= impl_->next_sequence_id)
        return ErrorCode::INVALID_PARAMS;
    // Accepted entries cannot be cancelled. In particular, callbacks may
    // submit allocator updates and wait here: the storage thread, rather
    // than another callback, advances this predicate.
    while (!impl_->cv.wait_for(lock, warning_interval, [&] {
        return impl_->durable_prefix.last_seq >= sequence_id ||
               impl_->terminal_state.has_value() || impl_->stop_requested;
    })) {
        MC_LOG(WARNING) << "Still waiting for durable OpLog, sequence_id="
                        << sequence_id << ", writer_error=" << impl_->last_error;
    }
    if (impl_->durable_prefix.last_seq < sequence_id) {
        return impl_->terminal_state ? impl_->terminal_state->error
                                     : ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }
    return impl_->RejectionAt(sequence_id);
}

void OrderedOpLogWriter::Start() {
    std::lock_guard<std::mutex> lock(impl_->mutex);
    if (impl_->running || impl_->stop_requested) {
        return;
    }
    impl_->callback_stop_requested = false;
    impl_->running = true;
    impl_->callback_thread = std::thread([this] {
        while (true) {
            Impl::PendingEntry callback_entry;
            {
                std::unique_lock<std::mutex> lock(impl_->mutex);
                impl_->cv.wait(lock, [&] {
                    return impl_->callback_stop_requested ||
                           !impl_->callback_entries.empty();
                });
                if (impl_->callback_stop_requested &&
                    impl_->callback_entries.empty()) {
                    return;
                }
                callback_entry = std::move(impl_->callback_entries.front());
                impl_->callback_entries.pop_front();
#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
                HAMetricManager::instance()
                    .set_batch_record_callback_queue_depth(
                        impl_->callback_entries.size());
#endif
                impl_->PublishRuntime();
            }
            if (callback_entry.callback) {
#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
                const auto callback_started_at = Impl::Clock::now();
                const auto latency_us =
                    std::chrono::duration_cast<std::chrono::microseconds>(
                        callback_started_at - callback_entry.durable_at)
                        .count();
                HAMetricManager::instance()
                    .observe_batch_record_callback_latency_us(latency_us);
#endif
                callback_entry.callback(callback_entry.entry);
            }
            std::lock_guard<std::mutex> lock(impl_->mutex);
            impl_->ReleaseEntry(callback_entry.entry);
        }
    });
    impl_->writer_thread = std::thread([this] {
        while (true) {
            std::vector<Impl::PendingEntry> entries;
            DurablePrefix expected_prefix;
            {
                std::unique_lock<std::mutex> lock(impl_->mutex);
                impl_->cv.wait(lock, [&] {
                    return impl_->stop_requested ||
                           !impl_->ready_entries.empty();
                });
                if (impl_->stop_requested && impl_->ready_entries.empty()) {
                    return;
                }
                entries = std::move(impl_->ready_entries);
                impl_->ready_entries.clear();
#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
                HAMetricManager::instance()
                    .set_batch_record_committed_queue_depth(
                        impl_->committed_entries.size());
#endif
                expected_prefix = impl_->durable_prefix;
                impl_->stuck_range =
                    std::make_pair(expected_prefix.last_seq + 1,
                                   expected_prefix.last_seq + entries.size());
                impl_->PublishRuntime();
            }

            OpLogBatchRecord batch;
            batch.batch_id = expected_prefix.batch_id + 1;
            batch.first_seq = entries.front().entry.sequence_id;
            batch.last_seq = entries.back().entry.sequence_id;
            batch.entries.reserve(entries.size());
            for (auto& entry : entries) {
                batch.entries.push_back(std::move(entry.entry));
            }

            constexpr auto kInitialRetryDelay = std::chrono::milliseconds(1);
            constexpr auto kMaxRetryDelay = std::chrono::milliseconds(1000);
            auto retry_delay = kInitialRetryDelay;
            std::optional<std::chrono::steady_clock::time_point> retry_deadline;
            bool retry_attempt = false;
            std::optional<OpLogBatchRecord> surviving;
            std::vector<ErrorCode> rejected;

            while (true) {
                TestFailPoint::Wait("batch_before_txn");
                if (retry_attempt) {
                    std::optional<ErrorCode> timeout_error;
                    {
                        std::lock_guard<std::mutex> lock(impl_->mutex);
                        if (impl_->stop_requested) {
                            return;
                        }
                        if (retry_deadline.has_value() &&
                            std::chrono::steady_clock::now() >=
                                *retry_deadline) {
                            timeout_error = impl_->last_error;
                        }
                    }
                    if (timeout_error.has_value()) {
                        impl_->EnterTerminalState(
                            *timeout_error,
                            OrderedOpLogWriterTerminalReason::kRetryTimeout);
                        return;
                    }
                }
#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
                const auto txn_started_at = Impl::Clock::now();
#endif
                const auto& attempt = surviving ? *surviving : batch;
                ErrorCode err = attempt.entries.empty()
                                    ? ErrorCode::OK
                                    : impl_->write_batch(attempt,
                                                         expected_prefix);
#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
                const auto txn_latency_us =
                    std::chrono::duration_cast<std::chrono::microseconds>(
                        Impl::Clock::now() - txn_started_at)
                        .count();
                HAMetricManager::instance().observe_batch_record_txn_latency_us(
                    txn_latency_us);
#endif
                if (err == ErrorCode::OK) {
                    std::map<ErrorCode, Impl::DurableWaiters> waiters;
                    TestFailPoint::Wait("batch_txn_succeeded_before_callback");
#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
                    const auto durable_at = Impl::Clock::now();
                    for (size_t i = 0; i < entries.size(); ++i) {
                        if (!rejected.empty() && rejected[i] != ErrorCode::OK) {
                            continue;
                        }
                        const auto& entry = entries[i];
                        HAMetricManager::instance()
                            .observe_batch_record_commit_to_durable_us(
                                std::chrono::duration_cast<
                                    std::chrono::microseconds>(
                                    durable_at - entry.committed_at)
                                    .count());
                    }
#endif
                    {
                        std::lock_guard<std::mutex> lock(impl_->mutex);
                        impl_->durable_prefix = {.batch_id = batch.batch_id,
                                                 .last_seq = batch.last_seq};
                        impl_->last_error = ErrorCode::OK;
                        impl_->accepting = !impl_->stop_requested;
                        impl_->retry_delay_ms = 0;
                        impl_->stuck_range.reset();
                        for (size_t i = 0; i < entries.size(); ++i) {
                            if (!rejected.empty() &&
                                rejected[i] != ErrorCode::OK) {
                                impl_->RecordRejection(batch.entries[i],
                                                       rejected[i]);
                                continue;
                            }
#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
                            entries[i].durable_at = durable_at;
#endif
                            entries[i].entry = batch.entries[i];
                            impl_->callback_entries.push_back(
                                std::move(entries[i]));
                        }
                        waiters = impl_->TakeCoveredWaiters();
#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
                        auto& metrics = HAMetricManager::instance();
                        if (!attempt.entries.empty()) {
                            metrics.inc_batch_record_durable_batches();
                            metrics.inc_batch_record_durable_entries(
                                attempt.entries.size());
                            metrics.observe_batch_record_batch_entries(
                                attempt.entries.size());
                        }
                        metrics.set_batch_record_last_batch_id(batch.batch_id);
                        metrics.set_batch_record_durable_sequence(
                            batch.last_seq);
                        metrics.set_batch_record_callback_queue_depth(
                            impl_->callback_entries.size());
#endif
                        impl_->batch_busy = false;
                        impl_->SealCommittedEntriesIfIdle();
                        impl_->PublishRuntime();
                    }
                    impl_->cv.notify_all();
                    for (auto& [error, completed] : waiters) {
                        Impl::CompleteWaiters(std::move(completed), error);
                    }
                    break;
                }

                if ((err == ErrorCode::ETCD_TRANSACTION_FAIL ||
                     err == ErrorCode::INCOMPLETE_OPLOG_CATCH_UP) &&
                    impl_->config.find_rejected_entries) {
                    const auto failures =
                        impl_->config.find_rejected_entries(attempt);
                    err = failures ? ErrorCode::ETCD_OPERATION_ERROR
                                   : failures.error();
                    if (failures && !failures->empty()) {
                        // Keep every entry of an atomic commit group together.
                        // Local sequence ids map back to the original batch.
                        rejected.resize(batch.entries.size(), ErrorCode::OK);
                        std::map<uint64_t, ErrorCode> groups;
                        for (const auto& failure : *failures) {
                            const auto original =
                                attempt.entries.at(failure.index).sequence_id -
                                batch.first_seq;
                            if (entries[original].group == 0) {
                                rejected[original] = failure.error;
                            } else {
                                groups.try_emplace(entries[original].group,
                                                   failure.error);
                            }
                        }
                        OpLogBatchRecord filtered;
                        filtered.batch_id = batch.batch_id;
                        // The Submaster backend resequences each surviving stream.
                        filtered.first_seq = batch.first_seq;
                        filtered.last_seq = batch.last_seq;
                        for (size_t i = 0; i < entries.size(); ++i) {
                            const auto group = groups.find(entries[i].group);
                            if (group != groups.end()) rejected[i] = group->second;
                            if (rejected[i] == ErrorCode::OK) {
                                filtered.entries.push_back(batch.entries[i]);
                            }
                        }
                        surviving = std::move(filtered);
                        continue;
                    }
                }
                if (!IsRetryableWriteError(err)) {
                    const auto reason =
                        err == ErrorCode::ETCD_TRANSACTION_FAIL
                            ? OrderedOpLogWriterTerminalReason::kFenced
                            : OrderedOpLogWriterTerminalReason::
                                  kNonRetryableWriteError;
                    impl_->EnterTerminalState(err, reason);
                    return;
                }
                {
                    std::unique_lock<std::mutex> lock(impl_->mutex);
                    if (impl_->stop_requested) {
                        return;
                    }
#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
                    HAMetricManager::instance().inc_batch_record_retries();
#endif
                    ++impl_->retry_count;
                    impl_->last_error = err;
                    if (!impl_->config.buffer_during_retry) {
                        impl_->accepting = false;
                    }
                    impl_->retry_delay_ms = retry_delay.count();
                    impl_->PublishRuntime();
                    if (!retry_deadline.has_value() &&
                        impl_->config.retry_timeout.count() > 0) {
                        retry_deadline = std::chrono::steady_clock::now() +
                                         impl_->config.retry_timeout;
                    }
                    if (impl_->stop_requested ||
                        impl_->cv.wait_for(lock, retry_delay, [this] {
                            return impl_->stop_requested;
                        })) {
                        return;
                    }
                }
                retry_delay = std::min(retry_delay * 2, kMaxRetryDelay);
                retry_attempt = true;
            }
        }
    });
}

void OrderedOpLogWriter::Stop() {
    bool running;
    Impl::DurableWaiters waiters;
    ErrorCode waiter_error;
    {
        std::lock_guard<std::mutex> lock(impl_->mutex);
        impl_->accepting = false;
        impl_->stop_requested = true;
        impl_->retry_delay_ms = 0;
        impl_->PublishRuntime();
        running = impl_->running;
        waiters.swap(impl_->durable_waiters);
        waiter_error = impl_->terminal_state.has_value()
                           ? impl_->terminal_state->error
                           : ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }
    impl_->cv.notify_all();
    Impl::CompleteWaiters(std::move(waiters), waiter_error);
    if (!running) {
        return;
    }
    if (impl_->writer_thread.joinable()) {
        impl_->writer_thread.join();
    }
    {
        std::lock_guard<std::mutex> lock(impl_->mutex);
        impl_->callback_stop_requested = true;
    }
    impl_->cv.notify_all();
    if (impl_->callback_thread.joinable()) {
        impl_->callback_thread.join();
    }
    std::lock_guard<std::mutex> lock(impl_->mutex);
    impl_->running = false;
}

}  // namespace mooncake
