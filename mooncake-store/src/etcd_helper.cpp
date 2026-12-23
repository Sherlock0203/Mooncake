#include "etcd_helper.h"

#ifdef STORE_USE_ETCD
#include "libetcd_wrapper.h"
#endif

#include <glog/logging.h>

namespace mooncake {

std::string EtcdHelper::connected_endpoints_ = "";
std::mutex EtcdHelper::etcd_mutex_;
bool EtcdHelper::etcd_connected_ = false;

#ifdef STORE_USE_ETCD
ErrorCode EtcdHelper::SetMaxSendMessageBytes(int32_t max_bytes) {
    std::lock_guard<std::mutex> lock(etcd_mutex_);
    char* err_msg = nullptr;
    const int ret = SetStoreEtcdMaxSendMessageBytes(max_bytes, &err_msg);
    if (ret != 0) {
        LOG(ERROR) << "Failed to configure etcd store send limit: "
                   << (err_msg == nullptr ? "" : err_msg);
        free(err_msg);
        return ErrorCode::INVALID_PARAMS;
    }
    return ErrorCode::OK;
}

ErrorCode EtcdHelper::ConnectToEtcdStoreClient(
    const std::string& etcd_endpoints) {
    std::lock_guard<std::mutex> lock(etcd_mutex_);
    if (etcd_connected_) {
        if (connected_endpoints_ != etcd_endpoints) {
            LOG(ERROR) << "Etcd client already connected to "
                       << connected_endpoints_
                       << ", while trying to connect to " << etcd_endpoints;
            return ErrorCode::INVALID_PARAMS;
        }
        return ErrorCode::OK;
    } else {
        char* err_msg = nullptr;
        int ret = NewStoreEtcdClient(const_cast<char*>(etcd_endpoints.c_str()),
                                     &err_msg);
        // ret == -2 means the etcd client has already been initialized
        if (ret != 0 && ret != -2) {
            LOG(ERROR) << "Failed to initialize etcd client: " << err_msg;
            free(err_msg);
            err_msg = nullptr;
            return ErrorCode::ETCD_OPERATION_ERROR;
        }
        // Record the connection to avoid future connection attempts
        connected_endpoints_ = etcd_endpoints;
        etcd_connected_ = true;
        return ErrorCode::OK;
    }
}

ErrorCode EtcdHelper::ResetEtcdStoreClient(const std::string& etcd_endpoints) {
    std::lock_guard<std::mutex> lock(etcd_mutex_);

    char* err_msg = nullptr;
    int ret = EtcdStoreResetClientWrapper(
        const_cast<char*>(etcd_endpoints.c_str()), &err_msg);
    if (ret != 0) {
        LOG(ERROR) << "Failed to reset etcd store client: "
                   << (err_msg == nullptr ? "" : err_msg);
        if (err_msg != nullptr) {
            free(err_msg);
        }
        return ErrorCode::ETCD_OPERATION_ERROR;
    }

    connected_endpoints_ = etcd_endpoints;
    etcd_connected_ = true;
    return ErrorCode::OK;
}

ErrorCode EtcdHelper::Get(const char* key, const size_t key_size,
                          std::string& value, EtcdRevisionId& revision_id) {
    char* err_msg = nullptr;
    char* value_ptr = nullptr;
    int value_size = 0;
    GoInt64 go_revision_id = 0;
    int ret =
        EtcdStoreGetWrapper(const_cast<char*>(key), (int)key_size, &value_ptr,
                            &value_size, &go_revision_id, &err_msg);
    if (ret == -2) {
        // Key-not-found is an expected outcome for existence probes (e.g.
        // ImportPartitionMetadata checking for a graceful export). Downgrade to
        // VLOG to avoid ERROR-level spam for benign misses.
        VLOG(1) << "key=" << std::string(key, key_size)
                << ", error=" << err_msg;
        free(err_msg);
        return ErrorCode::ETCD_KEY_NOT_EXIST;
    }
    if (ret != 0) {
        LOG(ERROR) << "key=" << std::string(key, key_size)
                   << ", error=" << err_msg;
        free(err_msg);
        return ErrorCode::ETCD_OPERATION_ERROR;
    }
    value = std::string(value_ptr, value_size);
    revision_id = static_cast<EtcdRevisionId>(go_revision_id);
    free(value_ptr);
    return ErrorCode::OK;
}

bool EtcdHelper::ProbeQuorum(std::string_view key, int timeout_ms) {
    return EtcdStoreProbeQuorumWrapper(const_cast<char*>(key.data()),
                                       static_cast<int>(key.size()),
                                       timeout_ms) == 0;
}

tl::expected<bool, ErrorCode> EtcdHelper::HasNoSpaceAlarm(int timeout_ms) {
    const auto result = EtcdStoreNoSpaceAlarmWrapper(timeout_ms);
    if (result < 0) {
        return tl::unexpected(ErrorCode::ETCD_OPERATION_ERROR);
    }
    return result != 0;
}

tl::expected<uint64_t, ErrorCode> EtcdHelper::MaxBackendBytes(int timeout_ms) {
    const auto bytes = EtcdStoreMaxBackendBytesWrapper(timeout_ms);
    if (bytes < 0) return tl::unexpected(ErrorCode::ETCD_OPERATION_ERROR);
    return static_cast<uint64_t>(bytes);
}

ErrorCode EtcdHelper::GetRevisioned(std::string_view key, bool serializable,
                                    std::string& value,
                                    EtcdRevisionId& mod_revision,
                                    EtcdRevisionId& read_revision) {
    char* data = nullptr;
    int size = 0;
    GoInt64 mod = 0, read = 0;
    const int rc = EtcdStoreGetRevisionedWrapper(
        const_cast<char*>(key.data()), static_cast<int>(key.size()),
        serializable, &data, &size, &mod, &read);
    mod_revision = mod;
    read_revision = read;
    if (rc == 0) {
        if (size == 0) {
            value.clear();
        } else {
            value.assign(data, size);
        }
    }
    free(data);
    if (rc == -2) {
        return ErrorCode::ETCD_KEY_NOT_EXIST;
    }
    return rc == 0 ? ErrorCode::OK : ErrorCode::ETCD_OPERATION_ERROR;
}

ErrorCode EtcdHelper::CreateWithLease(const char* key, const size_t key_size,
                                      const char* value,
                                      const size_t value_size,
                                      EtcdLeaseId lease_id,
                                      EtcdRevisionId& revision_id) {
    char* err_msg = nullptr;
    GoInt64 go_revision_id = 0;
    int ret = EtcdStoreCreateWithLeaseWrapper(
        const_cast<char*>(key), (int)key_size, const_cast<char*>(value),
        (int)value_size, static_cast<GoInt64>(lease_id), &go_revision_id,
        &err_msg);
    if (ret == -2) {
        VLOG(1) << "key=" << std::string(key, key_size)
                << ", lease_id=" << lease_id << ", error=" << err_msg;
        free(err_msg);
        return ErrorCode::ETCD_TRANSACTION_FAIL;
    } else if (ret != 0) {
        LOG(ERROR) << "key=" << std::string(key, key_size)
                   << ", lease_id=" << lease_id << ", error=" << err_msg;
        free(err_msg);
        return ErrorCode::ETCD_OPERATION_ERROR;
    } else {
        revision_id = static_cast<EtcdRevisionId>(go_revision_id);
        return ErrorCode::OK;
    }
}

ErrorCode EtcdHelper::AcquireMaintenanceSession(
    std::string_view key, int64_t lease_ttl, int64_t& session_handle,
    EtcdLeaseId& lease_id, EtcdRevisionId& create_revision) {
    char* err_msg = nullptr;
    GoInt64 go_session_handle = 0;
    GoInt64 go_lease_id = 0;
    GoInt64 go_create_revision = 0;
    int ret = EtcdStoreAcquireMaintenanceSessionWrapper(
        const_cast<char*>(key.data()), static_cast<int>(key.size()),
        static_cast<GoInt64>(lease_ttl), &go_session_handle, &go_lease_id,
        &go_create_revision, &err_msg);
    if (ret == -2) {
        if (err_msg != nullptr) {
            free(err_msg);
        }
        return ErrorCode::ETCD_TRANSACTION_FAIL;
    }
    if (ret != 0) {
        LOG(ERROR) << "Failed to acquire maintenance session: "
                   << (err_msg == nullptr ? "" : err_msg);
        if (err_msg != nullptr) {
            free(err_msg);
        }
        return ErrorCode::ETCD_OPERATION_ERROR;
    }
    session_handle = static_cast<int64_t>(go_session_handle);
    lease_id = static_cast<EtcdLeaseId>(go_lease_id);
    create_revision = static_cast<EtcdRevisionId>(go_create_revision);
    return ErrorCode::OK;
}

ErrorCode EtcdHelper::CloseMaintenanceSession(int64_t session_handle) {
    char* err_msg = nullptr;
    int ret = EtcdStoreCloseMaintenanceSessionWrapper(
        static_cast<GoInt64>(session_handle), &err_msg);
    if (ret != 0) {
        LOG(ERROR) << "Failed to close maintenance session: "
                   << (err_msg == nullptr ? "" : err_msg);
        if (err_msg != nullptr) {
            free(err_msg);
        }
        return ErrorCode::ETCD_OPERATION_ERROR;
    }
    return ErrorCode::OK;
}

tl::expected<bool, ErrorCode> EtcdHelper::MaintenanceSessionAlive(
    int64_t session_handle) {
    char* err_msg = nullptr;
    int ret = EtcdStoreMaintenanceSessionAliveWrapper(
        static_cast<GoInt64>(session_handle), &err_msg);
    if (ret < 0) {
        LOG(ERROR) << "Failed to check maintenance session: "
                   << (err_msg == nullptr ? "" : err_msg);
        if (err_msg != nullptr) {
            free(err_msg);
        }
        return tl::make_unexpected(ErrorCode::ETCD_OPERATION_ERROR);
    }
    return ret == 1;
}

ErrorCode EtcdHelper::BatchCreate(const std::vector<std::string>& keys,
                                  const std::vector<std::string>& values) {
    if (keys.size() != values.size()) {
        return ErrorCode::INVALID_PARAMS;
    }
    if (keys.empty()) {
        return ErrorCode::OK;
    }

    std::vector<char*> c_keys;
    std::vector<char*> c_values;
    c_keys.reserve(keys.size());
    c_values.reserve(values.size());

    for (const auto& key : keys) {
        c_keys.push_back(const_cast<char*>(key.c_str()));
    }
    for (const auto& val : values) {
        c_values.push_back(const_cast<char*>(val.c_str()));
    }

    char* err_msg = nullptr;
    int ret = EtcdStoreBatchCreateWrapper(c_keys.data(), c_values.data(),
                                          (int)keys.size(), &err_msg);
    if (ret == -2) {
        if (err_msg) {
            LOG(ERROR) << "BatchCreate transaction failed: " << err_msg;
            free(err_msg);
        }
        return ErrorCode::ETCD_TRANSACTION_FAIL;
    } else if (ret != 0) {
        if (err_msg) {
            LOG(ERROR) << "BatchCreate failed: " << err_msg;
            free(err_msg);
        }
        return ErrorCode::ETCD_OPERATION_ERROR;
    }
    return ErrorCode::OK;
}

ErrorCode EtcdHelper::BatchPutWithLease(const std::vector<std::string>& keys,
                                        const std::vector<std::string>& values,
                                        EtcdLeaseId lease_id) {
    if (keys.size() != values.size()) {
        return ErrorCode::INVALID_PARAMS;
    }
    if (keys.empty()) {
        return ErrorCode::OK;
    }

    std::vector<char*> c_keys;
    std::vector<int> c_key_sizes;
    std::vector<char*> c_values;
    std::vector<int> c_value_sizes;
    c_keys.reserve(keys.size());
    c_key_sizes.reserve(keys.size());
    c_values.reserve(values.size());
    c_value_sizes.reserve(values.size());

    for (const auto& key : keys) {
        c_keys.push_back(const_cast<char*>(key.data()));
        c_key_sizes.push_back(static_cast<int>(key.size()));
    }
    for (const auto& val : values) {
        c_values.push_back(const_cast<char*>(val.data()));
        c_value_sizes.push_back(static_cast<int>(val.size()));
    }

    char* err_msg = nullptr;
    int ret = EtcdStoreBatchPutWithLeaseWrapper(
        c_keys.data(), c_key_sizes.data(), c_values.data(), c_value_sizes.data(),
        static_cast<int>(keys.size()), lease_id, &err_msg);
    if (ret != 0) {
        LOG(ERROR) << "BatchPutWithLease failed (count=" << keys.size()
                   << ", lease=" << lease_id
                   << "): " << (err_msg == nullptr ? "" : err_msg);
        if (err_msg != nullptr) {
            free(err_msg);
        }
        return ErrorCode::ETCD_OPERATION_ERROR;
    }
    return ErrorCode::OK;
}

ErrorCode EtcdHelper::TxnCompareAndPut(const std::vector<TxnCompare>& compares,
                                       const std::vector<TxnPut>& puts,
                                       const std::vector<std::string>&
                                           delete_keys) {
    std::vector<char*> compare_keys;
    std::vector<int> compare_key_sizes;
    std::vector<int> compare_kinds;
    std::vector<char*> compare_values;
    std::vector<int> compare_value_sizes;
    std::vector<GoInt64> compare_revisions;
    compare_keys.reserve(compares.size());
    compare_key_sizes.reserve(compares.size());
    compare_kinds.reserve(compares.size());
    compare_values.reserve(compares.size());
    compare_value_sizes.reserve(compares.size());
    compare_revisions.reserve(compares.size());
    for (const auto& compare : compares) {
        compare_keys.push_back(const_cast<char*>(compare.key.data()));
        compare_key_sizes.push_back(static_cast<int>(compare.key.size()));
        compare_kinds.push_back(static_cast<int>(compare.kind));
        compare_values.push_back(
            const_cast<char*>(compare.expected_value.data()));
        compare_value_sizes.push_back(
            static_cast<int>(compare.expected_value.size()));
        compare_revisions.push_back(
            static_cast<GoInt64>(compare.expected_revision));
    }

    std::vector<char*> put_keys;
    std::vector<int> put_key_sizes;
    std::vector<char*> put_values;
    std::vector<int> put_value_sizes;
    std::vector<int> put_preserve_leases;
    std::vector<GoInt64> put_leases;
    put_keys.reserve(puts.size());
    put_key_sizes.reserve(puts.size());
    put_values.reserve(puts.size());
    put_value_sizes.reserve(puts.size());
    put_preserve_leases.reserve(puts.size());
    put_leases.reserve(puts.size());
    for (const auto& put : puts) {
        put_keys.push_back(const_cast<char*>(put.key.data()));
        put_key_sizes.push_back(static_cast<int>(put.key.size()));
        put_values.push_back(const_cast<char*>(put.value.data()));
        put_value_sizes.push_back(static_cast<int>(put.value.size()));
        put_preserve_leases.push_back(put.preserve_lease ? 1 : 0);
        put_leases.push_back(static_cast<GoInt64>(put.lease_id));
    }
    std::vector<char*> deletes;
    std::vector<int> delete_sizes;
    deletes.reserve(delete_keys.size());
    delete_sizes.reserve(delete_keys.size());
    for (const auto& key : delete_keys) {
        deletes.push_back(const_cast<char*>(key.data()));
        delete_sizes.push_back(static_cast<int>(key.size()));
    }

    char* err_msg = nullptr;
    int ret = EtcdStoreTxnCompareAndPutWrapper(
        compare_keys.data(), compare_key_sizes.data(), compare_kinds.data(),
        compare_values.data(), compare_value_sizes.data(),
        compare_revisions.data(), static_cast<int>(compares.size()),
        put_keys.data(), put_key_sizes.data(), put_values.data(),
        put_value_sizes.data(), put_preserve_leases.data(), put_leases.data(),
        static_cast<int>(puts.size()), deletes.data(), delete_sizes.data(),
        static_cast<int>(delete_keys.size()), &err_msg);
    if (ret == -2) {
        if (err_msg != nullptr) {
            free(err_msg);
        }
        return ErrorCode::ETCD_TRANSACTION_FAIL;
    }
    if (ret != 0) {
        LOG(ERROR) << "TxnCompareAndPut failed: "
                   << (err_msg == nullptr ? "" : err_msg);
        if (err_msg != nullptr) {
            free(err_msg);
        }
        return ErrorCode::ETCD_OPERATION_ERROR;
    }
    return ErrorCode::OK;
}

ErrorCode EtcdHelper::GrantLease(int64_t lease_ttl, EtcdLeaseId& lease_id) {
    char* err_msg = nullptr;
    GoInt64 go_lease_id = 0;
    if (0 != EtcdStoreGrantLeaseWrapper(static_cast<GoInt64>(lease_ttl),
                                        &go_lease_id, &err_msg)) {
        LOG(ERROR) << "lease_ttl=" << lease_ttl << ", error=" << err_msg;
        free(err_msg);
        return ErrorCode::ETCD_OPERATION_ERROR;
    }
    lease_id = static_cast<EtcdLeaseId>(go_lease_id);
    return ErrorCode::OK;
}

ErrorCode EtcdHelper::RevokeLease(EtcdLeaseId lease_id) {
    char* err_msg = nullptr;
    if (0 !=
        EtcdStoreRevokeLeaseWrapper(static_cast<GoInt64>(lease_id), &err_msg)) {
        LOG(ERROR) << "lease_id=" << lease_id << ", error=" << err_msg;
        free(err_msg);
        return ErrorCode::ETCD_OPERATION_ERROR;
    }
    return ErrorCode::OK;
}

ErrorCode EtcdHelper::WatchUntilDeleted(const char* key,
                                        const size_t key_size) {
    char* err_msg = nullptr;
    int err_code = EtcdStoreWatchUntilDeletedWrapper(const_cast<char*>(key),
                                                     (int)key_size, &err_msg);
    if (err_code != 0) {
        LOG(ERROR) << "key=" << std::string(key, key_size)
                   << ", error=" << err_msg;
        free(err_msg);
        if (err_code == -2) {
            return ErrorCode::ETCD_CTX_CANCELLED;
        } else {
            return ErrorCode::ETCD_OPERATION_ERROR;
        }
    }
    return ErrorCode::OK;
}

ErrorCode EtcdHelper::CancelWatch(const char* key, const size_t key_size) {
    char* err_msg = nullptr;
    if (0 != EtcdStoreCancelWatchWrapper(const_cast<char*>(key), (int)key_size,
                                         &err_msg)) {
        LOG(ERROR) << "key=" << std::string(key, key_size)
                   << ", error=" << err_msg;
        free(err_msg);
        return ErrorCode::ETCD_OPERATION_ERROR;
    }
    return ErrorCode::OK;
}

ErrorCode EtcdHelper::KeepAliveOnce(EtcdLeaseId lease_id, int timeout_ms) {
    return EtcdStoreKeepAliveOnceWrapper(lease_id, timeout_ms) == 0
               ? ErrorCode::OK
               : ErrorCode::ETCD_OPERATION_ERROR;
}

ErrorCode EtcdHelper::KeepAlive(EtcdLeaseId lease_id) {
    char* err_msg = nullptr;
    int err_code =
        EtcdStoreKeepAliveWrapper(static_cast<GoInt64>(lease_id), &err_msg);
    if (err_code != 0) {
        LOG(ERROR) << "lease_id=" << lease_id << ", error=" << err_msg;
        free(err_msg);
        if (err_code == -2) {
            return ErrorCode::ETCD_CTX_CANCELLED;
        } else {
            return ErrorCode::ETCD_OPERATION_ERROR;
        }
    }
    return ErrorCode::OK;
}

ErrorCode EtcdHelper::CancelKeepAlive(EtcdLeaseId lease_id) {
    char* err_msg = nullptr;
    if (0 != EtcdStoreCancelKeepAliveWrapper(static_cast<GoInt64>(lease_id),
                                             &err_msg)) {
        LOG(ERROR) << "Failed to cancel keep lease: " << err_msg;
        free(err_msg);
        return ErrorCode::ETCD_OPERATION_ERROR;
    }
    return ErrorCode::OK;
}

ErrorCode EtcdHelper::WaitKeepAliveReady(EtcdLeaseId lease_id, int timeout_ms) {
    char* err_msg = nullptr;
    if (0 != EtcdStoreWaitKeepAliveReadyWrapper(static_cast<GoInt64>(lease_id),
                                                timeout_ms, &err_msg)) {
        LOG(ERROR) << "lease_id=" << lease_id << ", error=" << err_msg;
        free(err_msg);
        return ErrorCode::ETCD_OPERATION_ERROR;
    }
    return ErrorCode::OK;
}

ErrorCode EtcdHelper::Put(const char* key, const size_t key_size,
                          const char* value, const size_t value_size) {
    char* err_msg = nullptr;
    int ret = EtcdStorePutWrapper(const_cast<char*>(key), (int)key_size,
                                  const_cast<char*>(value), (int)value_size,
                                  &err_msg);
    if (ret != 0) {
        LOG(ERROR) << "key=" << std::string(key, key_size)
                   << ", error=" << err_msg;
        free(err_msg);
        return ErrorCode::ETCD_OPERATION_ERROR;
    }
    return ErrorCode::OK;
}

ErrorCode EtcdHelper::PutWithLease(const char* key, const size_t key_size,
                                   const char* value, const size_t value_size,
                                   EtcdLeaseId lease_id) {
    char* err_msg = nullptr;
    int ret = EtcdStorePutWithLeaseWrapper(
        const_cast<char*>(key), (int)key_size, const_cast<char*>(value),
        (int)value_size, lease_id, &err_msg);
    if (ret != 0) {
        LOG(ERROR) << "key=" << std::string(key, key_size)
                   << ", lease_id=" << lease_id << ", error=" << err_msg;
        free(err_msg);
        return ErrorCode::ETCD_OPERATION_ERROR;
    }
    return ErrorCode::OK;
}

ErrorCode EtcdHelper::Create(const char* key, const size_t key_size,
                             const char* value, const size_t value_size) {
    char* err_msg = nullptr;
    int ret = EtcdStoreCreateWrapper(const_cast<char*>(key), (int)key_size,
                                     const_cast<char*>(value), (int)value_size,
                                     &err_msg);
    if (ret == -2) {
        free(err_msg);
        return ErrorCode::ETCD_TRANSACTION_FAIL;
    }
    if (ret != 0) {
        LOG(ERROR) << "key=" << std::string(key, key_size)
                   << ", error=" << err_msg;
        free(err_msg);
        return ErrorCode::ETCD_OPERATION_ERROR;
    }
    return ErrorCode::OK;
}

ErrorCode EtcdHelper::GetKeysAsJson(std::span<const std::string> keys,
                                       std::string& json) {
    if (keys.empty() || keys.size() > kMaxBatchReadKeys) {
        return ErrorCode::INVALID_PARAMS;
    }
    std::vector<char*> data;
    std::vector<int> sizes;
    data.reserve(keys.size());
    sizes.reserve(keys.size());
    for (const auto& key : keys) {
        data.push_back(const_cast<char*>(key.data()));
        sizes.push_back(static_cast<int>(key.size()));
    }
    char* error = nullptr;
    char* output = nullptr;
    int size = 0;
    const auto result = EtcdStoreGetKeysAsJsonWrapper(
        data.data(), sizes.data(), static_cast<int>(keys.size()), &output,
        &size, &error);
    if (result != 0) {
        LOG(WARNING) << "etcd batch read failed: " << error;
        free(error);
        return ErrorCode::ETCD_OPERATION_ERROR;
    }
    json.assign(output, size);
    free(output);
    return ErrorCode::OK;
}

ErrorCode EtcdHelper::GetRangeAsJson(
    const char* start_key, const size_t start_key_size, const char* end_key,
    const size_t end_key_size, size_t limit, std::string& json,
    EtcdRevisionId& revision_id, bool serializable) {
    char* err_msg = nullptr;
    char* json_ptr = nullptr;
    int json_size = 0;
    GoInt64 go_revision_id = 0;
    // Go wrapper takes int limit.
    const auto get_range = serializable
                               ? EtcdStoreGetSerializableRangeAsJsonWrapper
                               : EtcdStoreGetRangeAsJsonWrapper;
    int ret =
        get_range(const_cast<char*>(start_key), (int)start_key_size,
                  const_cast<char*>(end_key), (int)end_key_size, (int)limit,
                  &json_ptr, &json_size, &go_revision_id, &err_msg);
    if (ret != 0) {
        LOG(ERROR) << "start_key=" << std::string(start_key, start_key_size)
                   << ", end_key=" << std::string(end_key, end_key_size)
                   << ", error=" << err_msg;
        free(err_msg);
        return ErrorCode::ETCD_OPERATION_ERROR;
    }
    json = std::string(json_ptr, json_size);
    revision_id = static_cast<EtcdRevisionId>(go_revision_id);
    free(json_ptr);
    return ErrorCode::OK;
}

ErrorCode EtcdHelper::GetFirstKeyWithPrefix(const char* prefix,
                                            const size_t prefix_size,
                                            std::string& first_key) {
    char* err_msg = nullptr;
    char* first_key_ptr = nullptr;
    int first_key_size = 0;
    int ret = EtcdStoreGetFirstKeyWithPrefixWrapper(
        const_cast<char*>(prefix), (int)prefix_size, &first_key_ptr,
        &first_key_size, &err_msg);
    if (ret == -2) {
        free(err_msg);
        return ErrorCode::ETCD_KEY_NOT_EXIST;
    }
    if (ret != 0) {
        LOG(ERROR) << "prefix=" << std::string(prefix, prefix_size)
                   << ", error=" << err_msg;
        free(err_msg);
        return ErrorCode::ETCD_OPERATION_ERROR;
    }
    first_key = std::string(first_key_ptr, first_key_size);
    free(first_key_ptr);
    return ErrorCode::OK;
}

ErrorCode EtcdHelper::GetLastKeyWithPrefix(const char* prefix,
                                           const size_t prefix_size,
                                           std::string& last_key) {
    char* err_msg = nullptr;
    char* last_key_ptr = nullptr;
    int last_key_size = 0;
    int ret = EtcdStoreGetLastKeyWithPrefixWrapper(
        const_cast<char*>(prefix), (int)prefix_size, &last_key_ptr,
        &last_key_size, &err_msg);
    if (ret == -2) {
        free(err_msg);
        return ErrorCode::ETCD_KEY_NOT_EXIST;
    }
    if (ret != 0) {
        LOG(ERROR) << "prefix=" << std::string(prefix, prefix_size)
                   << ", error=" << err_msg;
        free(err_msg);
        return ErrorCode::ETCD_OPERATION_ERROR;
    }
    last_key = std::string(last_key_ptr, last_key_size);
    free(last_key_ptr);
    return ErrorCode::OK;
}

ErrorCode EtcdHelper::DeleteRange(const char* start_key,
                                  const size_t start_key_size,
                                  const char* end_key,
                                  const size_t end_key_size) {
    char* err_msg = nullptr;
    int ret = EtcdStoreDeleteRangeWrapper(
        const_cast<char*>(start_key), (int)start_key_size,
        const_cast<char*>(end_key), (int)end_key_size, &err_msg);
    if (ret != 0) {
        LOG(ERROR) << "start_key=" << std::string(start_key, start_key_size)
                   << ", end_key=" << std::string(end_key, end_key_size)
                   << ", error=" << err_msg;
        free(err_msg);
        return ErrorCode::ETCD_OPERATION_ERROR;
    }
    return ErrorCode::OK;
}

ErrorCode EtcdHelper::WatchWithPrefixFromRevision(
    const char* prefix, const size_t prefix_size, EtcdRevisionId start_revision,
    void* callback_context,
    void (*callback_func)(void*, const char*, size_t, const char*, size_t, int,
                          int64_t),
    bool event_revision) {
    char* err_msg = nullptr;
    void* callback_func_ptr = reinterpret_cast<void*>(callback_func);
    int ret = EtcdStoreWatchWithPrefixFromRevisionWrapper(
        const_cast<char*>(prefix), (int)prefix_size,
        static_cast<GoInt64>(start_revision), event_revision, callback_context,
        callback_func_ptr, &err_msg);
    if (ret != 0) {
        LOG(ERROR) << "prefix=" << std::string(prefix, prefix_size)
                   << ", start_revision=" << (int64_t)start_revision
                   << ", error=" << err_msg;
        free(err_msg);
        return ErrorCode::ETCD_OPERATION_ERROR;
    }
    return ErrorCode::OK;
}

ErrorCode EtcdHelper::WatchKeyFromRevision(
    std::string_view key, std::string_view handle,
    EtcdRevisionId start_revision, void* callback_context,
    void (*callback)(void*, const char*, size_t, const char*, size_t, int,
                     int64_t)) {
    char* message = nullptr;
    const int rc = EtcdStoreWatchKeyFromRevisionWrapper(
        const_cast<char*>(key.data()), static_cast<int>(key.size()),
        const_cast<char*>(handle.data()), static_cast<int>(handle.size()),
        start_revision, callback_context, reinterpret_cast<void*>(callback),
        &message);
    free(message);
    return rc == 0 ? ErrorCode::OK : ErrorCode::ETCD_OPERATION_ERROR;
}

ErrorCode EtcdHelper::CancelWatchWithPrefix(const char* prefix,
                                            const size_t prefix_size) {
    char* err_msg = nullptr;
    int ret = EtcdStoreCancelWatchWithPrefixWrapper(const_cast<char*>(prefix),
                                                    (int)prefix_size, &err_msg);
    if (ret != 0) {
        LOG(ERROR) << "prefix=" << std::string(prefix, prefix_size)
                   << ", error=" << err_msg;
        free(err_msg);
        return ErrorCode::ETCD_OPERATION_ERROR;
    }
    return ErrorCode::OK;
}

ErrorCode EtcdHelper::WaitWatchWithPrefixStopped(const char* prefix,
                                                 const size_t prefix_size,
                                                 int timeout_ms) {
    char* err_msg = nullptr;
    int ret = EtcdStoreWaitWatchWithPrefixStoppedWrapper(
        const_cast<char*>(prefix), (int)prefix_size, timeout_ms, &err_msg);
    if (ret != 0) {
        LOG(ERROR) << "prefix=" << std::string(prefix, prefix_size)
                   << ", timeout_ms=" << timeout_ms
                   << ", error=" << (err_msg ? err_msg : "unknown");
        if (err_msg) {
            free(err_msg);
        }
        return ErrorCode::ETCD_OPERATION_ERROR;
    }
    return ErrorCode::OK;
}

ErrorCode EtcdHelper::StopWatchWithPrefix(const std::string& prefix,
                                         int timeout_ms) {
    char* err_msg = nullptr;
    int ret = EtcdStoreStopWatchWithPrefixWrapper(
        const_cast<char*>(prefix.data()), static_cast<int>(prefix.size()),
        timeout_ms, &err_msg);
    if (ret != 0) {
        LOG(ERROR) << "prefix=" << prefix
                   << ", timeout_ms=" << timeout_ms
                   << ", error=" << (err_msg ? err_msg : "unknown");
        if (err_msg) {
            free(err_msg);
        }
        return ErrorCode::ETCD_OPERATION_ERROR;
    }
    return ErrorCode::OK;
}
#else
ErrorCode EtcdHelper::SetMaxSendMessageBytes(int32_t max_bytes) {
    (void)max_bytes;
    return ErrorCode::UNAVAILABLE_IN_CURRENT_MODE;
}

ErrorCode EtcdHelper::ConnectToEtcdStoreClient(
    const std::string& etcd_endpoints) {
    (void)etcd_endpoints;
    LOG(FATAL) << "Etcd is not enabled in compilation";
    return ErrorCode::ETCD_OPERATION_ERROR;
}

ErrorCode EtcdHelper::AcquireMaintenanceSession(
    std::string_view key, int64_t lease_ttl, int64_t& session_handle,
    EtcdLeaseId& lease_id, EtcdRevisionId& create_revision) {
    (void)key;
    (void)lease_ttl;
    (void)session_handle;
    (void)lease_id;
    (void)create_revision;
    LOG(FATAL) << "Etcd is not enabled in compilation";
    return ErrorCode::ETCD_OPERATION_ERROR;
}

ErrorCode EtcdHelper::CloseMaintenanceSession(int64_t session_handle) {
    (void)session_handle;
    LOG(FATAL) << "Etcd is not enabled in compilation";
    return ErrorCode::ETCD_OPERATION_ERROR;
}

tl::expected<bool, ErrorCode> EtcdHelper::MaintenanceSessionAlive(
    int64_t session_handle) {
    (void)session_handle;
    LOG(FATAL) << "Etcd is not enabled in compilation";
    return tl::make_unexpected(ErrorCode::ETCD_OPERATION_ERROR);
}

ErrorCode EtcdHelper::ResetEtcdStoreClient(const std::string& etcd_endpoints) {
    (void)etcd_endpoints;
    return ErrorCode::UNAVAILABLE_IN_CURRENT_MODE;
}

ErrorCode EtcdHelper::Get(const char* key, const size_t key_size,
                          std::string& value, EtcdRevisionId& revision_id) {
    (void)key;
    (void)key_size;
    (void)value;
    (void)revision_id;
    LOG(FATAL) << "Etcd is not enabled in compilation";
    return ErrorCode::ETCD_OPERATION_ERROR;
}

bool EtcdHelper::ProbeQuorum(std::string_view, int) { return false; }

tl::expected<bool, ErrorCode> EtcdHelper::HasNoSpaceAlarm(int) {
    return tl::unexpected(ErrorCode::ETCD_OPERATION_ERROR);
}

tl::expected<uint64_t, ErrorCode> EtcdHelper::MaxBackendBytes(int) {
    return tl::unexpected(ErrorCode::ETCD_OPERATION_ERROR);
}

ErrorCode EtcdHelper::GetRevisioned(std::string_view, bool, std::string&,
                                    EtcdRevisionId&, EtcdRevisionId&) {
    return ErrorCode::ETCD_OPERATION_ERROR;
}

ErrorCode EtcdHelper::WatchKeyFromRevision(
    std::string_view, std::string_view, EtcdRevisionId, void*,
    void (*)(void*, const char*, size_t, const char*, size_t, int, int64_t)) {
    return ErrorCode::ETCD_OPERATION_ERROR;
}

ErrorCode EtcdHelper::CreateWithLease(const char* key, const size_t key_size,
                                      const char* value,
                                      const size_t value_size,
                                      EtcdLeaseId lease_id,
                                      EtcdRevisionId& revision_id) {
    (void)key;
    (void)key_size;
    (void)value;
    (void)value_size;
    (void)lease_id;
    (void)revision_id;
    LOG(FATAL) << "Etcd is not enabled in compilation";
    return ErrorCode::ETCD_OPERATION_ERROR;
}

ErrorCode EtcdHelper::BatchCreate(const std::vector<std::string>& keys,
                                  const std::vector<std::string>& values) {
    (void)keys;
    (void)values;
    LOG(FATAL) << "Etcd is not enabled in compilation";
    return ErrorCode::ETCD_OPERATION_ERROR;
}

ErrorCode EtcdHelper::BatchPutWithLease(const std::vector<std::string>& keys,
                                        const std::vector<std::string>& values,
                                        EtcdLeaseId lease_id) {
    (void)keys;
    (void)values;
    (void)lease_id;
    LOG(FATAL) << "Etcd is not enabled in compilation";
    return ErrorCode::ETCD_OPERATION_ERROR;
}

ErrorCode EtcdHelper::GrantLease(int64_t lease_ttl, EtcdLeaseId& lease_id) {
    (void)lease_ttl;
    (void)lease_id;
    LOG(FATAL) << "Etcd is not enabled in compilation";
    return ErrorCode::ETCD_OPERATION_ERROR;
}

ErrorCode EtcdHelper::RevokeLease(EtcdLeaseId lease_id) {
    (void)lease_id;
    LOG(FATAL) << "Etcd is not enabled in compilation";
    return ErrorCode::ETCD_OPERATION_ERROR;
}

ErrorCode EtcdHelper::WatchUntilDeleted(const char* key,
                                        const size_t key_size) {
    (void)key;
    (void)key_size;
    LOG(FATAL) << "Etcd is not enabled in compilation";
    return ErrorCode::ETCD_OPERATION_ERROR;
}

ErrorCode EtcdHelper::CancelWatch(const char* key, const size_t key_size) {
    (void)key;
    (void)key_size;
    LOG(FATAL) << "Etcd is not enabled in compilation";
    return ErrorCode::ETCD_OPERATION_ERROR;
}

ErrorCode EtcdHelper::KeepAliveOnce(EtcdLeaseId, int) {
    return ErrorCode::ETCD_OPERATION_ERROR;
}

ErrorCode EtcdHelper::KeepAlive(EtcdLeaseId lease_id) {
    (void)lease_id;
    LOG(FATAL) << "Etcd is not enabled in compilation";
    return ErrorCode::ETCD_OPERATION_ERROR;
}

ErrorCode EtcdHelper::CancelKeepAlive(EtcdLeaseId lease_id) {
    (void)lease_id;
    LOG(FATAL) << "Etcd is not enabled in compilation";
    return ErrorCode::ETCD_OPERATION_ERROR;
}

ErrorCode EtcdHelper::WaitKeepAliveReady(EtcdLeaseId lease_id, int timeout_ms) {
    (void)lease_id;
    (void)timeout_ms;
    LOG(FATAL) << "Etcd is not enabled in compilation";
    return ErrorCode::ETCD_OPERATION_ERROR;
}

ErrorCode EtcdHelper::Put(const char* key, const size_t key_size,
                          const char* value, const size_t value_size) {
    (void)key;
    (void)key_size;
    (void)value;
    (void)value_size;
    LOG(FATAL) << "Etcd is not enabled in compilation";
    return ErrorCode::ETCD_OPERATION_ERROR;
}

ErrorCode EtcdHelper::PutWithLease(const char* key, const size_t key_size,
                                   const char* value, const size_t value_size,
                                   EtcdLeaseId lease_id) {
    (void)key;
    (void)key_size;
    (void)value;
    (void)value_size;
    (void)lease_id;
    LOG(FATAL) << "Etcd is not enabled in compilation";
    return ErrorCode::ETCD_OPERATION_ERROR;
}

ErrorCode EtcdHelper::Create(const char* key, const size_t key_size,
                             const char* value, const size_t value_size) {
    (void)key;
    (void)key_size;
    (void)value;
    (void)value_size;
    LOG(FATAL) << "Etcd is not enabled in compilation";
    return ErrorCode::ETCD_OPERATION_ERROR;
}

ErrorCode EtcdHelper::TxnCompareAndPut(const std::vector<TxnCompare>& compares,
                                       const std::vector<TxnPut>& puts,
                                       const std::vector<std::string>&
                                           delete_keys) {
    (void)compares;
    (void)puts;
    (void)delete_keys;
    LOG(FATAL) << "Etcd is not enabled in compilation";
    return ErrorCode::ETCD_OPERATION_ERROR;
}

ErrorCode EtcdHelper::GetKeysAsJson(std::span<const std::string>, std::string&) {
    return ErrorCode::UNAVAILABLE_IN_CURRENT_MODE;
}

ErrorCode EtcdHelper::GetRangeAsJson(
    const char* start_key, const size_t start_key_size, const char* end_key,
    const size_t end_key_size, size_t limit, std::string& json,
    EtcdRevisionId& revision_id, bool serializable) {
    (void)start_key;
    (void)start_key_size;
    (void)end_key;
    (void)end_key_size;
    (void)limit;
    (void)json;
    (void)revision_id;
    (void)serializable;
    LOG(FATAL) << "Etcd is not enabled in compilation";
    return ErrorCode::ETCD_OPERATION_ERROR;
}
ErrorCode EtcdHelper::GetFirstKeyWithPrefix(const char* prefix,
                                            const size_t prefix_size,
                                            std::string& first_key) {
    (void)prefix;
    (void)prefix_size;
    (void)first_key;
    LOG(FATAL) << "Etcd is not enabled in compilation";
    return ErrorCode::ETCD_OPERATION_ERROR;
}

ErrorCode EtcdHelper::GetLastKeyWithPrefix(const char* prefix,
                                           const size_t prefix_size,
                                           std::string& last_key) {
    (void)prefix;
    (void)prefix_size;
    (void)last_key;
    LOG(FATAL) << "Etcd is not enabled in compilation";
    return ErrorCode::ETCD_OPERATION_ERROR;
}

ErrorCode EtcdHelper::DeleteRange(const char* start_key,
                                  const size_t start_key_size,
                                  const char* end_key,
                                  const size_t end_key_size) {
    (void)start_key;
    (void)start_key_size;
    (void)end_key;
    (void)end_key_size;
    LOG(FATAL) << "Etcd is not enabled in compilation";
    return ErrorCode::ETCD_OPERATION_ERROR;
}

ErrorCode EtcdHelper::WatchWithPrefixFromRevision(
    const char* prefix, const size_t prefix_size, EtcdRevisionId start_revision,
    void* callback_context,
    void (*callback_func)(void*, const char*, size_t, const char*, size_t, int,
                          int64_t),
    bool /*event_revision*/) {
    (void)prefix;
    (void)prefix_size;
    (void)start_revision;
    (void)callback_context;
    (void)callback_func;
    LOG(FATAL) << "Etcd is not enabled in compilation";
    return ErrorCode::ETCD_OPERATION_ERROR;
}

ErrorCode EtcdHelper::CancelWatchWithPrefix(const char* prefix,
                                            const size_t prefix_size) {
    (void)prefix;
    (void)prefix_size;
    LOG(FATAL) << "Etcd is not enabled in compilation";
    return ErrorCode::ETCD_OPERATION_ERROR;
}

ErrorCode EtcdHelper::WaitWatchWithPrefixStopped(const char* prefix,
                                                 const size_t prefix_size,
                                                 int timeout_ms) {
    (void)prefix;
    (void)prefix_size;
    (void)timeout_ms;
    LOG(FATAL) << "Etcd is not enabled in compilation";
    return ErrorCode::ETCD_OPERATION_ERROR;
}

ErrorCode EtcdHelper::StopWatchWithPrefix(const std::string& prefix,
                                         int timeout_ms) {
    (void)prefix;
    (void)timeout_ms;
    LOG(FATAL) << "Etcd is not enabled in compilation";
    return ErrorCode::ETCD_OPERATION_ERROR;
}

#endif

}  // namespace mooncake
