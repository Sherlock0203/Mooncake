#include <algorithm>
#include "cvm/etcd_view_store.h"

#include "ha/submaster_watchdog.h"
#include "cvm/ha_policy.h"
#include "ha/oplog/oplog_batch_types.h"

#include <charconv>
#include <set>
#include <sstream>
#include <tuple>
#include <utility>
#include <vector>

#include <glog/logging.h>

#if __has_include(<jsoncpp/json/json.h>)
#include <jsoncpp/json/json.h>
#else
#include <json/json.h>
#endif

#include "cvm/cvm_keys.h"
#include "cvm/legacy_partition_layout.h"
#include "etcd_helper.h"
#include "ylt/struct_json/json_reader.h"
#include "ylt/struct_json/json_writer.h"

namespace mooncake {
namespace cvm {

namespace {

// Parses the JSON array returned by EtcdHelper::GetRangeAsJson, which has the
// form [{"key":"...","value":"..."}, ...]. Also parses the optional etcd key
// create_revision field (defaults to 0), used by「先到先得」ordering
// (MasterRegistrationLess).
struct RangeKvWithRevision {
    std::string key;
    std::string value;
    int64_t create_revision{0};
    EtcdRevisionId mod_revision{0};
};

ErrorCode ParseRangeJson(const std::string& json,
                         std::vector<RangeKvWithRevision>& kvs) {
    Json::Value root;
    Json::CharReaderBuilder reader;
    std::string errors;
    std::istringstream stream(json);
    if (!Json::parseFromStream(reader, stream, &root, &errors) ||
        !root.isArray()) {
        LOG(ERROR) << "Failed to parse etcd range JSON: " << errors;
        return ErrorCode::INTERNAL_ERROR;
    }

    kvs.clear();
    kvs.reserve(root.size());
    for (const auto& item : root) {
        if (!item.isObject() || !item["key"].isString() ||
            !item["value"].isString()) {
            return ErrorCode::INTERNAL_ERROR;
        }
        RangeKvWithRevision kv;
        kv.key = item["key"].asString();
        kv.value = item["value"].asString();
        if (item["create_revision"].isIntegral()) {
            kv.create_revision = item["create_revision"].asInt64();
        }
        if (item["mod_revision"].isIntegral()) {
            kv.mod_revision = item["mod_revision"].asInt64();
        }
        kvs.push_back(std::move(kv));
    }
    return ErrorCode::OK;
}

bool NormalizePartitionId(Json::Value& record, bool fixed, bool encode) {
    const char* from = fixed || encode ? "partition_id" : "rank";
    const char* other = fixed || encode ? "rank" : "partition_id";
    if (!record.isObject()) return false;
    const auto& id = std::as_const(record)[from];
    if (!id.isUInt() || record.isMember(other) ||
        id.asUInt() >= (fixed ? kPartitionCount : kLegacyHashPartitionCount)) {
        return false;
    }
    if (!fixed) {
        record[other] = id;
        record.removeMember(from);
    }
    return true;
}

bool ReadJson(const std::string& json, Json::Value& value) {
    Json::CharReaderBuilder reader;
    reader["failIfExtra"] = true;
    std::string errors;
    std::istringstream stream(json);
    return Json::parseFromStream(reader, stream, &value, &errors);
}

std::string WriteJson(const Json::Value& value) {
    Json::StreamWriterBuilder writer;
    writer["indentation"] = "";
    return Json::writeString(writer, value);
}

bool NormalizeRecord(std::string& json, bool fixed, bool encode,
                     bool control = false) {
    Json::Value value;
    if (!ReadJson(json, value) || !value.isObject()) return false;
    if (control) {
        for (const auto* field : {"pinned", "manual_queue"}) {
            if (!fixed && !value.isMember(field)) continue;
            auto& records = value[field];
            if (!records.isArray()) return false;
            for (auto& record : records) {
                if (!NormalizePartitionId(record, fixed, encode)) return false;
            }
        }
    } else if (!NormalizePartitionId(value, fixed, encode)) {
        return false;
    }
    if (!fixed) json = WriteJson(value);
    return true;
}

}  // namespace

// ---- JSON serialization ----

ErrorCode EtcdViewStore::SerializeMasterRegistration(const MasterRegistration& reg,
                                                     std::string& out) {
    try {
        out.clear();
        struct_json::to_json(reg, out);
    } catch (const std::exception& e) {
        LOG(ERROR) << "SerializeMasterRegistration failed: " << e.what();
        return ErrorCode::SERIALIZE_FAIL;
    }
    return ErrorCode::OK;
}

ErrorCode EtcdViewStore::DeserializeMasterRegistration(const std::string& in,
                                                       MasterRegistration& out) {
    try {
        struct_json::from_json(out, in);
    } catch (const std::exception& e) {
        LOG(ERROR) << "DeserializeMasterRegistration failed: " << e.what();
        return ErrorCode::DESERIALIZE_FAIL;
    }
    return ErrorCode::OK;
}

ErrorCode EtcdViewStore::SerializePartitionLayout(const PartitionLayout& meta,
                                                  std::string& out) {
    if (!meta.valid()) return ErrorCode::INVALID_VERSION;
    Json::Value record(Json::objectValue);
    if (meta.fixed_partitions()) {
        record["schema_version"] = meta.schema_version;
        record["partition_count"] = meta.partition_count;
    } else {
        record["submaster_count"] = meta.legacy_primary_count;
        record["slot_group_count"] = meta.legacy_rank_count;
        record["slot_count"] = meta.legacy_hash_partition_count;
    }
    out = WriteJson(record);
    return ErrorCode::OK;
}

ErrorCode EtcdViewStore::DeserializePartitionLayout(const std::string& in,
                                                    PartitionLayout& out,
                                                    bool allow_legacy) {
    Json::Value record;
    if (!ReadJson(in, record) || !record.isObject()) {
        return ErrorCode::DESERIALIZE_FAIL;
    }
    if (record.isMember("schema_version") &&
        !record["schema_version"].isUInt()) {
        return ErrorCode::INVALID_VERSION;
    }
    PartitionLayout layout;
    layout.schema_version = record.get("schema_version", 0u).asUInt();
    if (layout.fixed_partitions()) {
        if (!record["partition_count"].isUInt())
            return ErrorCode::INVALID_VERSION;
        layout.partition_count = record["partition_count"].asUInt();
    } else {
        if (!allow_legacy || layout.schema_version != 0 ||
            !record.isMember("submaster_count")) {
            return ErrorCode::INVALID_VERSION;
        }
        const auto primary = record["submaster_count"];
        const auto groups = record.get("slot_group_count", 1u);
        const auto slots = record.get(
            "slot_count", static_cast<uint32_t>(kLegacyHashPartitionCount));
        if (!primary.isUInt() || !groups.isUInt() || !slots.isUInt() ||
            (record.isMember("partition_count") &&
             (!record["partition_count"].isUInt() ||
              record["partition_count"].asUInt() != 0))) {
            return ErrorCode::INVALID_VERSION;
        }
        layout.partition_count = 0;
        layout.legacy_primary_count = primary.asUInt();
        layout.legacy_rank_count = groups.asUInt();
        layout.legacy_hash_partition_count = slots.asUInt();
    }
    if (!layout.valid()) return ErrorCode::INVALID_VERSION;
    out = layout;
    return ErrorCode::OK;
}

ErrorCode EtcdViewStore::SerializePartitionRoute(
    const partition::PartitionRoute& route, std::string& out) {
    try {
        struct_json::to_json(route, out);
        return ErrorCode::OK;
    } catch (...) {
        return ErrorCode::SERIALIZE_FAIL;
    }
}

ErrorCode EtcdViewStore::DeserializePartitionRoute(
    const std::string& in, partition::PartitionRoute& out) {
    try {
        struct_json::from_json(out, in);
        return ErrorCode::OK;
    } catch (...) {
        return ErrorCode::DESERIALIZE_FAIL;
    }
}

ErrorCode EtcdViewStore::SavePartitionRoute(
    const std::string& ns, const partition::PartitionRoute& route) {
    if (route.partition_id.partition_id.empty() ||
        route.owner_submaster_id.empty() ||
        route.route_epoch == 0)
        return ErrorCode::INVALID_PARAMS;
    std::string value;
    auto error = SerializePartitionRoute(route, value);
    if (error != ErrorCode::OK) return error;
    const auto key =
        PartitionRouteKey(ns, route.partition_id.partition_id);
    return EtcdHelper::Put(key.data(), key.size(), value.data(), value.size());
}

ErrorCode EtcdViewStore::LoadPartitionRoute(
    const std::string& ns, const std::string& partition_id,
    partition::PartitionRoute& out, ViewVersionId& version) {
    const auto key = PartitionRouteKey(ns, partition_id);
    std::string value;
    auto error = EtcdHelper::Get(key.data(), key.size(), value, version);
    return error == ErrorCode::OK ? DeserializePartitionRoute(value, out)
                                  : error;
}

ErrorCode EtcdViewStore::CASSwitchPartitionOwner(
    const std::string& ns, const std::string& partition_id,
    uint64_t expected_epoch, const std::string& new_owner,
    partition::PartitionState state, const std::string& target,
    partition::PartitionRoute& out) {
    partition::PartitionRoute current;
    ViewVersionId version = 0;
    auto error = LoadPartitionRoute(ns, partition_id, current, version);
    if (error != ErrorCode::OK) return error;
    if (current.route_epoch != expected_epoch) return ErrorCode::STALE_ROUTE;
    std::string old_value;
    SerializePartitionRoute(current, old_value);
    out = {{partition_id}, new_owner, expected_epoch + 1,
           static_cast<int32_t>(state), target};
    std::string new_value;
    SerializePartitionRoute(out, new_value);
    const auto key = PartitionRouteKey(ns, partition_id);
    error = EtcdHelper::TxnCompareAndPut(
        {{key, EtcdHelper::TxnCompareKind::kValueEquals, old_value}},
        {{key, new_value}});
    return error == ErrorCode::ETCD_TRANSACTION_FAIL ? ErrorCode::STALE_ROUTE
                                                      : error;
}


// ---- Segment neutral entity (segments/{segment_id}) ----

ErrorCode EtcdViewStore::SerializeSegmentDescriptor(
    const SegmentDescriptor& desc, std::string& out) {
    try {
        struct_json::to_json(desc, out);
        return ErrorCode::OK;
    } catch (const std::exception& e) {
        LOG(ERROR) << "SerializeSegmentDescriptor failed: " << e.what();
        return ErrorCode::INTERNAL_ERROR;
    }
}

ErrorCode EtcdViewStore::DeserializeSegmentDescriptor(
    const std::string& in, SegmentDescriptor& out) {
    try {
        struct_json::from_json(out, in);
        return ErrorCode::OK;
    } catch (const std::exception& e) {
        LOG(ERROR) << "DeserializeSegmentDescriptor failed: " << e.what();
        return ErrorCode::INTERNAL_ERROR;
    }
}

ErrorCode EtcdViewStore::SaveSegmentDescriptor(
    const std::string& cluster_namespace, const SegmentDescriptor& desc) {
    if (desc.segment_id.empty()) return ErrorCode::INVALID_PARAMS;
    const std::string key =
        SegmentNeutralEntityKey(cluster_namespace, desc.segment_id);
    for (int attempt = 0; attempt < 3; ++attempt) {
        std::string current;
        EtcdRevisionId mod_revision = 0, read_revision = 0;
        auto err = EtcdHelper::GetRevisioned(
            key, false, current, mod_revision, read_revision);
        if (err != ErrorCode::OK && err != ErrorCode::ETCD_KEY_NOT_EXIST)
            return err;
        SegmentDescriptor next = desc;
        const bool exists = err == ErrorCode::OK;
        if (exists) {
            SegmentDescriptor previous;
            err = DeserializeSegmentDescriptor(current, previous);
            if (err != ErrorCode::OK) return err;
            // A remount must not erase the leader's isolation decision.
            next.isolated = previous.isolated;
            next.store_lease_managed |= previous.store_lease_managed;
            if (next.store_instance_id.empty())
                next.store_instance_id = previous.store_instance_id;
            if (!previous.store_instance_id.empty() &&
                previous.store_instance_id != next.store_instance_id) {
                // A different Store incarnation must create a new segment ID.
                return ErrorCode::INVALID_VERSION;
            }
        }
        std::string value;
        err = SerializeSegmentDescriptor(next, value);
        if (err != ErrorCode::OK) return err;
        const EtcdHelper::TxnCompare compare{
            key,
            exists ? EtcdHelper::TxnCompareKind::kModRevisionEquals
                   : EtcdHelper::TxnCompareKind::kKeyNotExists,
            {}, mod_revision};
        err = EtcdHelper::TxnCompareAndPut({compare}, {{key, value}});
        if (err != ErrorCode::ETCD_TRANSACTION_FAIL) return err;
    }
    return ErrorCode::ETCD_TRANSACTION_FAIL;
}

ErrorCode EtcdViewStore::DeleteSegmentDescriptor(
    const std::string& cluster_namespace, const std::string& segment_id) {
    const std::string key =
        SegmentNeutralEntityKey(cluster_namespace, segment_id);
    const std::string end = PrefixEnd(key);
    return EtcdHelper::DeleteRange(key.data(), key.size(), end.data(),
                                   end.size());
}

ErrorCode EtcdViewStore::LoadAllSegmentDescriptors(
    const std::string& cluster_namespace,
    std::vector<SegmentDescriptor>& out, ViewVersionId& version) {
    out.clear();
    const std::string prefix = SegmentNeutralEntityPrefix(cluster_namespace);
    const std::string end = PrefixEnd(prefix);
    std::string json;
    ErrorCode err = EtcdHelper::GetRangeAsJson(prefix.data(), prefix.size(),
                                               end.data(), end.size(),
                                               /*limit=*/0, json, version);
    if (err != ErrorCode::OK) {
        return err;
    }

    std::vector<RangeKvWithRevision> kvs;
    err = ParseRangeJson(json, kvs);
    if (err != ErrorCode::OK) {
        return err;
    }

    out.reserve(kvs.size());
    for (const auto& kv : kvs) {
        SegmentDescriptor desc;
        err = DeserializeSegmentDescriptor(kv.value, desc);
        if (err != ErrorCode::OK) {
            return err;
        }
        out.push_back(std::move(desc));
    }
    return ErrorCode::OK;
}

ErrorCode EtcdViewStore::RegisterStoreWithLease(
    const std::string& cluster_namespace, const std::string& te_endpoint,
    const std::string& store_id, EtcdLeaseId lease_id) {
    if (cluster_namespace.empty() || te_endpoint.empty() || store_id.empty() ||
        lease_id == 0) return ErrorCode::INVALID_PARAMS;
    const auto key = StoreRegistrationKey(cluster_namespace, te_endpoint);
    return EtcdHelper::PutWithLease(key.data(), key.size(), store_id.data(),
                                    store_id.size(), lease_id);
}

ErrorCode EtcdViewStore::LoadActiveStoreRegistrations(
    const std::string& cluster_namespace,
    std::map<std::string, std::string>& out) {
    const auto prefix = StoreRegistrationPrefix(cluster_namespace);
    const auto end = PrefixEnd(prefix);
    std::string json;
    EtcdRevisionId revision = 0;
    auto err = EtcdHelper::GetRangeAsJson(prefix.data(), prefix.size(),
                                          end.data(), end.size(), 0, json,
                                          revision);
    if (err != ErrorCode::OK) return err;
    std::vector<RangeKvWithRevision> kvs;
    err = ParseRangeJson(json, kvs);
    if (err != ErrorCode::OK) return err;
    std::map<std::string, std::string> active;
    for (const auto& kv : kvs) {
        if (kv.key.rfind(prefix, 0) == 0 && kv.key.size() > prefix.size())
            active.emplace(kv.key.substr(prefix.size()), kv.value);
    }
    out = std::move(active);
    return ErrorCode::OK;
}

ErrorCode EtcdViewStore::SetSegmentIsolation(
    const std::string& cluster_namespace, const std::string& segment_id,
    bool isolated, const CvmWriteFence& fence) {
    if (segment_id.empty() || fence.master_id.empty() || fence.term <= 0)
        return ErrorCode::INVALID_PARAMS;
    const auto key = SegmentNeutralEntityKey(cluster_namespace, segment_id);
    std::string raw;
    EtcdRevisionId mod_revision = 0, read_revision = 0;
    auto err = EtcdHelper::GetRevisioned(key, false, raw, mod_revision,
                                         read_revision);
    if (err != ErrorCode::OK) return err;
    SegmentDescriptor descriptor;
    err = DeserializeSegmentDescriptor(raw, descriptor);
    if (err != ErrorCode::OK) return err;
    if (descriptor.segment_id != segment_id || !descriptor.store_lease_managed)
        return ErrorCode::INVALID_PARAMS;
    if (descriptor.isolated == isolated) return ErrorCode::OK;
    const auto store_key =
        StoreRegistrationKey(cluster_namespace, descriptor.te_endpoint);
    std::vector<EtcdHelper::TxnCompare> compares{
        {MasterRegistrationKey(cluster_namespace, fence.master_id),
         EtcdHelper::TxnCompareKind::kCreateRevisionEquals, {}, fence.term},
        {key, EtcdHelper::TxnCompareKind::kModRevisionEquals, {}, mod_revision}};
    if (isolated) {
        std::string store_id;
        EtcdRevisionId store_revision = 0, store_read_revision = 0;
        err = EtcdHelper::GetRevisioned(store_key, false, store_id,
                                        store_revision, store_read_revision);
        if (err == ErrorCode::OK) {
            if (store_id == descriptor.store_instance_id)
                return ErrorCode::ETCD_TRANSACTION_FAIL;
            compares.push_back({store_key,
                                EtcdHelper::TxnCompareKind::kModRevisionEquals,
                                {}, store_revision});
        } else if (err == ErrorCode::ETCD_KEY_NOT_EXIST) {
            compares.push_back({store_key,
                                EtcdHelper::TxnCompareKind::kKeyNotExists});
        } else {
            return err;
        }
    } else {
        std::string store_id;
        EtcdRevisionId store_revision = 0, store_read_revision = 0;
        err = EtcdHelper::GetRevisioned(store_key, false, store_id,
                                        store_revision, store_read_revision);
        if (err != ErrorCode::OK) return err;
        if (store_id != descriptor.store_instance_id)
            return ErrorCode::INVALID_VERSION;
        compares.push_back({store_key,
                            EtcdHelper::TxnCompareKind::kModRevisionEquals,
                            {}, store_revision});
    }
    descriptor.isolated = isolated;
    std::string updated_raw;
    err = SerializeSegmentDescriptor(descriptor, updated_raw);
    if (err != ErrorCode::OK) return err;
    return EtcdHelper::TxnCompareAndPut(compares, {{key, updated_raw}});
}

// ---- Per-master segment mount (snapshot/{id}/segments/{seg}) ----

ErrorCode EtcdViewStore::SerializeMountEntry(const MountEntry& entry,
                                             std::string& out) {
    try {
        struct_json::to_json(entry, out);
        return ErrorCode::OK;
    } catch (const std::exception& e) {
        LOG(ERROR) << "SerializeMountEntry failed: " << e.what();
        return ErrorCode::INTERNAL_ERROR;
    }
}

ErrorCode EtcdViewStore::DeserializeMountEntry(const std::string& in,
                                               MountEntry& out) {
    try {
        struct_json::from_json(out, in);
        return ErrorCode::OK;
    } catch (const std::exception& e) {
        LOG(ERROR) << "DeserializeMountEntry failed: " << e.what();
        return ErrorCode::INTERNAL_ERROR;
    }
}

ErrorCode EtcdViewStore::SaveMountEntryWithLease(
    const std::string& cluster_namespace, const std::string& master_id,
    const MountEntry& entry, EtcdLeaseId lease_id) {
    const std::string key =
        SnapshotSegmentMountKey(cluster_namespace, master_id, entry.segment_id);
    std::string value;
    ErrorCode err = SerializeMountEntry(entry, value);
    if (err != ErrorCode::OK) {
        return err;
    }
    return EtcdHelper::PutWithLease(key.data(), key.size(), value.data(),
                                    value.size(), lease_id);
}

ErrorCode EtcdViewStore::DeleteMountEntry(
    const std::string& cluster_namespace, const std::string& master_id,
    const std::string& segment_id) {
    const std::string key =
        SnapshotSegmentMountKey(cluster_namespace, master_id, segment_id);
    const std::string end = PrefixEnd(key);
    return EtcdHelper::DeleteRange(key.data(), key.size(), end.data(),
                                   end.size());
}

ErrorCode EtcdViewStore::LoadAllMountEntries(
    const std::string& cluster_namespace,
    std::vector<std::pair<std::string, MountEntry>>& out,
    ViewVersionId& version) {
    out.clear();
    const std::string prefix = SnapshotPrefix(cluster_namespace);
    const std::string end = PrefixEnd(prefix);
    std::string json;
    ErrorCode err = EtcdHelper::GetRangeAsJson(prefix.data(), prefix.size(),
                                               end.data(), end.size(),
                                               /*limit=*/0, json, version);
    if (err != ErrorCode::OK) {
        return err;
    }

    std::vector<RangeKvWithRevision> kvs;
    err = ParseRangeJson(json, kvs);
    if (err != ErrorCode::OK) {
        return err;
    }

    // key = snapshot/{master_id}/segments/{segment_id}. Skip any other
    // snapshot subkey (e.g. future reg/oplog) that may appear in the scan.
    constexpr char kSegmentsMarker[] = "/segments/";
    out.reserve(kvs.size());
    for (const auto& kv : kvs) {
        const std::size_t pos = kv.key.rfind(kSegmentsMarker);
        if (pos == std::string::npos || pos <= prefix.size()) {
            continue;
        }
        MountEntry entry;
        err = DeserializeMountEntry(kv.value, entry);
        if (err != ErrorCode::OK) {
            return err;
        }
        const std::string master_id =
            kv.key.substr(prefix.size(), pos - prefix.size());
        out.emplace_back(master_id, std::move(entry));
    }
    return ErrorCode::OK;
}

// ---- Master registration ----

ErrorCode EtcdViewStore::RegisterMaster(const std::string& cluster_namespace,
                                        const MasterRegistration& reg,
                                        EtcdLeaseId lease_id,
                                        EtcdRevisionId* registration_revision) {
    const std::string key =
        MasterRegistrationKey(cluster_namespace, reg.master_id);
    std::string value;
    ErrorCode err = SerializeMasterRegistration(reg, value);
    if (err != ErrorCode::OK) {
        return err;
    }
    EtcdRevisionId revision = 0;
    err = watchdog::RegisterMember(cluster_namespace, reg.master_id, key,
                                   value, lease_id, revision);
    if (err == ErrorCode::OK && registration_revision) {
        *registration_revision = revision;
    }
    return err;
}

ErrorCode EtcdViewStore::UpdateMasterRole(
    const std::string& cluster_namespace, const std::string& master_id,
    MasterRole role, EtcdRevisionId registration_revision) {
    const auto key = MasterRegistrationKey(cluster_namespace, master_id);
    MasterRegistration reg;
    ViewVersionId version = 0;
    std::string existing;
    auto err = EtcdHelper::Get(key.data(), key.size(), existing, version);
    if (err != ErrorCode::OK) {
        return err;
    }
    if (version != registration_revision) {
        return ErrorCode::STALE_ROUTE;
    }
    err = DeserializeMasterRegistration(existing, reg);
    if (err != ErrorCode::OK) {
        return err;
    }
    reg.role = static_cast<int32_t>(role);
    std::string value;
    err = SerializeMasterRegistration(reg, value);
    if (err != ErrorCode::OK) {
        return err;
    }
    return EtcdHelper::TxnCompareAndPut(
        {{key,
          EtcdHelper::TxnCompareKind::kCreateRevisionEquals,
          {},
          registration_revision}},
        {{key, value, true}});
}

ErrorCode EtcdViewStore::LoadAllMasters(
    const std::string& cluster_namespace, std::vector<MasterRegistration>& out,
    ViewVersionId& version) {
    out.clear();
    const std::string prefix = MasterRegistrationPrefix(cluster_namespace);
    const std::string end = PrefixEnd(prefix);
    std::string json;
    ErrorCode err = EtcdHelper::GetRangeAsJson(prefix.data(), prefix.size(),
                                               end.data(), end.size(),
                                               /*limit=*/0, json, version);
    if (err != ErrorCode::OK) {
        return err;
    }

    std::vector<RangeKvWithRevision> kvs;
    err = ParseRangeJson(json, kvs);
    if (err != ErrorCode::OK) {
        return err;
    }

    out.reserve(kvs.size());
    for (const auto& kv : kvs) {
        MasterRegistration reg;
        err = DeserializeMasterRegistration(kv.value, reg);
        if (err != ErrorCode::OK) {
            return err;
        }
        reg.create_revision = kv.create_revision;
        out.push_back(std::move(reg));
    }
    return ErrorCode::OK;
}

std::vector<EtcdHelper::TxnCompare> EtcdViewStore::LeaderCompares(
    const std::string& cluster_namespace, const CvmWriteFence& fence) {
    using Compare = EtcdHelper::TxnCompareKind;
    const auto leader_key = CvmLeaderKey(cluster_namespace);
    std::vector<EtcdHelper::TxnCompare> compares{
        {MasterRegistrationKey(cluster_namespace, fence.master_id),
         Compare::kCreateRevisionEquals, {}, fence.term},
        {leader_key, Compare::kValueEquals,
         CvmLeaderValue(fence.master_id, fence.term)}};
    if (fence.leader_revision > 0) {
        compares.push_back({leader_key, Compare::kModRevisionEquals, {},
                            fence.leader_revision});
    }
    return compares;
}

ErrorCode EtcdViewStore::SaveClusterMeta(const std::string& cluster_namespace,
                                         const PartitionLayout& meta,
                                         const CvmWriteFence& fence) {
    if (meta.fixed_partitions() != fence.fixed_partitions) {
        return ErrorCode::INVALID_VERSION;
    }
    const std::string key = ClusterMetaKey(cluster_namespace);
    std::string value;
    ErrorCode err = SerializePartitionLayout(meta, value);
    if (err != ErrorCode::OK) {
        return err;
    }
    std::string old;
    EtcdRevisionId mod = 0, read = 0;
    err = EtcdHelper::GetRevisioned(key, false, old, mod, read);
    if (err == ErrorCode::OK) {
        PartitionLayout existing;
        err =
            DeserializePartitionLayout(old, existing, !fence.fixed_partitions);
        if (err != ErrorCode::OK) {
            return err;
        }
        return existing == meta ? ErrorCode::OK : ErrorCode::INVALID_VERSION;
    } else if (err != ErrorCode::ETCD_KEY_NOT_EXIST) {
        return err;
    }
    auto compares = LeaderCompares(cluster_namespace, fence);
    compares.push_back(
        {key, EtcdHelper::TxnCompareKind::kModRevisionEquals, {}, mod});
    return EtcdHelper::TxnCompareAndPut(compares, {{key, value}});
}

ErrorCode EtcdViewStore::LoadClusterMeta(const std::string& cluster_namespace,
                                         PartitionLayout& out,
                                         ViewVersionId& version) {
    const std::string key = ClusterMetaKey(cluster_namespace);
    std::string value;
    ErrorCode err = EtcdHelper::Get(key.data(), key.size(), value, version);
    if (err != ErrorCode::OK) {
        return err;
    }
    return DeserializePartitionLayout(value, out,
                                      LegacySubmasterLayoutEnabled());
}

// ---- Partition assignments（partitions）----

ErrorCode EtcdViewStore::SerializePartitionAssign(const PartitionAssign& assign,
                                                  std::string& out,
                                                  bool fixed_partitions) {
    try {
        if (assign.partition_id >=
            (fixed_partitions ? kPartitionCount : kLegacyHashPartitionCount)) {
            return ErrorCode::SERIALIZE_FAIL;
        }
        out.clear();
        struct_json::to_json(assign, out);
        if (!fixed_partitions && !NormalizeRecord(out, false, true)) {
            return ErrorCode::SERIALIZE_FAIL;
        }
    } catch (const std::exception& e) {
        LOG(ERROR) << "SerializePartitionAssign failed: " << e.what();
        return ErrorCode::SERIALIZE_FAIL;
    }
    return ErrorCode::OK;
}

ErrorCode EtcdViewStore::DeserializePartitionAssign(const std::string& in,
                                                    PartitionAssign& out,
                                                    bool fixed_partitions) {
    out.migration_failures_ms.clear();
    try {
        auto normalized = in;
        if (!NormalizeRecord(normalized, fixed_partitions, false)) {
            return ErrorCode::DESERIALIZE_FAIL;
        }
        struct_json::from_json(out, normalized);
    } catch (const std::exception& e) {
        LOG(ERROR) << "DeserializePartitionAssign failed: " << e.what();
        return ErrorCode::DESERIALIZE_FAIL;
    }
    return ErrorCode::OK;
}

namespace {

struct PartitionRouteChange {
    const PartitionAssign& assignment;
    const PartitionAssign* previous;
};

void UpdatePartitionRoute(const std::string& ns,
                          const PartitionRouteChange& change, RouteTable& table,
                          std::vector<MasterRegistration>& members) {
    const auto& assignment = change.assignment;
    const auto* previous = change.previous;
    auto entry = std::lower_bound(table.entries.begin(), table.entries.end(),
                                  assignment.partition_id,
                                  [](const RouteEntry& route, uint32_t partition_id) {
                                      return route.partition_id < partition_id;
                                  });
    const bool exists = entry != table.entries.end() &&
                        entry->partition_id == assignment.partition_id;
    const auto address = [&](const std::string& id,
                             bool migration) -> std::string {
        if (id.empty()) {
            return {};
        }
        if (exists && id == entry->owner_id && !entry->owner_address.empty()) {
            return entry->owner_address;
        }
        if (exists && migration && previous &&
            id == previous->migrating_to_id &&
            !entry->migrating_to_address.empty()) {
            return entry->migrating_to_address;
        }
        const auto member = std::find_if(
            members.begin(), members.end(),
            [&](const MasterRegistration& m) { return m.master_id == id; });
        if (member != members.end()) {
            return member->address.empty() ? id : member->address;
        }
        MasterRegistration registration;
        ViewVersionId revision = 0;
        std::string value;
        const auto member_key = MasterRegistrationKey(ns, id);
        if (EtcdHelper::Get(member_key.data(), member_key.size(), value,
                            revision) == ErrorCode::OK &&
            EtcdViewStore::DeserializeMasterRegistration(value, registration) ==
                ErrorCode::OK) {
            members.push_back(std::move(registration));
            const auto& registered_address = members.back().address;
            return registered_address.empty() ? id : registered_address;
        }
        return id;
    };
    RouteEntry route{assignment.partition_id,
                     assignment.primary_id,
                     address(assignment.primary_id, false),
                     assignment.epoch,
                     assignment.state,
                     assignment.migrating_to_id == assignment.primary_id
                         ? std::string{}
                         : address(assignment.migrating_to_id, true)};
    if (exists) {
        *entry = std::move(route);
    } else {
        table.entries.insert(entry, std::move(route));
    }
}

ErrorCode StorePartitionRoutes(
    const std::string& ns, std::span<const PartitionRouteChange> routes,
    std::vector<EtcdHelper::TxnCompare> compares,
    std::vector<EtcdHelper::TxnPut> puts,
    const std::vector<std::string>& delete_keys, const CvmWriteFence& fence) {
    if (fence.master_id.empty() || fence.term <= 0) {
        return ErrorCode::INVALID_PARAMS;
    }
    const auto leader_compares = EtcdViewStore::LeaderCompares(ns, fence);
    compares.insert(compares.end(), leader_compares.begin(), leader_compares.end());
    if (routes.empty()) {
        return EtcdHelper::TxnCompareAndPut(compares, puts, delete_keys);
    }

    const auto key = RouteTableKey(ns);
    std::string raw;
    EtcdRevisionId mod_revision = 0, read_revision = 0;
    auto err =
        EtcdHelper::GetRevisioned(key, false, raw, mod_revision, read_revision);
    RouteTable table;
    std::vector<MasterRegistration> members;
    if (err == ErrorCode::ETCD_KEY_NOT_EXIST) {
        PartitionLayout meta;
        ViewVersionId revision = 0;
        err = EtcdViewStore::LoadClusterMeta(ns, meta, revision);
        if (err != ErrorCode::OK) {
            return err;
        }
        std::vector<PartitionAssign> assignments;
        err = EtcdViewStore::LoadAllPartitionAssigns(ns, assignments, revision,
                                                     fence.fixed_partitions);
        if (err != ErrorCode::OK) {
            return err;
        }
        err = EtcdViewStore::LoadAllMasters(ns, members, revision);
        if (err != ErrorCode::OK) {
            return err;
        }
        if (meta.fixed_partitions() != fence.fixed_partitions)
            return ErrorCode::INVALID_VERSION;
        table = BuildRouteTable(assignments, members, meta);
    } else if (err == ErrorCode::OK) {
        err = EtcdViewStore::DeserializeRouteTable(raw, table,
                                                   !fence.fixed_partitions);
        if (err != ErrorCode::OK) {
            return err;
        }
    } else {
        return err;
    }
    if (table.fixed_partitions() != fence.fixed_partitions) {
        return ErrorCode::INVALID_PARAMS;
    }
    for (const auto& route : routes) {
        if (route.assignment.partition_id >= table.partition_count) {
            return ErrorCode::INVALID_PARAMS;
        }
        UpdatePartitionRoute(ns, route, table, members);
    }
    ++table.version;
    err = EtcdViewStore::SerializeRouteTable(table, raw);
    if (err != ErrorCode::OK) {
        return err;
    }
    compares.push_back({key,
                        EtcdHelper::TxnCompareKind::kModRevisionEquals,
                        {},
                        mod_revision});
    puts.push_back({key, std::move(raw)});
    return EtcdHelper::TxnCompareAndPut(compares, puts, delete_keys);
}

ErrorCode AppendPartitionAssignment(const std::string& ns,
                                    const PartitionAssign& assignment,
                                    const CvmWriteFence& fence,
                                    std::vector<EtcdHelper::TxnPut>& puts) {
    std::string value;
    const auto err = EtcdViewStore::SerializePartitionAssign(
        assignment, value, fence.fixed_partitions);
    if (err != ErrorCode::OK) {
        return err;
    }
    puts.push_back(
        {AssignmentKey(ns, assignment.partition_id, fence.fixed_partitions),
         std::move(value)});
    puts.push_back({PartitionOpLogFenceKey(ns, assignment.partition_id),
                    PartitionOpLogFenceValue(assignment.primary_id, assignment.epoch)});
    return ErrorCode::OK;
}

ErrorCode StorePartitionAndRoute(
    const std::string& ns, const PartitionAssign& assignment,
    std::vector<EtcdHelper::TxnCompare> compares,
    const PartitionAssign* previous, const CvmWriteFence& fence,
    const std::vector<std::string>& delete_keys = std::vector<std::string>{},
    const std::string* cold_start_cursor = nullptr) {
    std::vector<EtcdHelper::TxnPut> puts;
    const auto err = AppendPartitionAssignment(ns, assignment, fence, puts);
    if (err != ErrorCode::OK) {
        return err;
    }
    if (cold_start_cursor) {
        compares.push_back(
            {BuildDurablePrefixKey(
                 ns, PartitionOpLogSourceId(assignment.partition_id)),
             EtcdHelper::TxnCompareKind::kValueEquals, *cold_start_cursor});
        puts.push_back({BuildPartitionColdStartKey(ns, assignment.partition_id),
                        *cold_start_cursor});
    }
    const bool same_route = previous &&
                            previous->primary_id == assignment.primary_id &&
                            previous->state == assignment.state &&
                            previous->migrating_to_id == assignment.migrating_to_id &&
                            previous->epoch == assignment.epoch;
    const PartitionRouteChange route{assignment, previous};
    return StorePartitionRoutes(
        ns, {&route, same_route ? size_t{0} : size_t{1}}, std::move(compares),
        std::move(puts), delete_keys, fence);
}

}  // namespace

ErrorCode EtcdViewStore::CreatePartitionAssign(
    const std::string& cluster_namespace, const PartitionAssign& assign,
    const CvmWriteFence& fence) {
    if (assign.primary_id.empty() || assign.epoch == 0) {
        return ErrorCode::INVALID_PARAMS;
    }
    const auto key = AssignmentKey(cluster_namespace, assign.partition_id,
                                   fence.fixed_partitions);
    return StorePartitionAndRoute(
        cluster_namespace, assign,
        {{key, EtcdHelper::TxnCompareKind::kKeyNotExists}}, nullptr, fence);
}

ErrorCode EtcdViewStore::CreatePartitionAssignments(
    const std::string& cluster_namespace,
    const std::vector<PartitionAssign>& assignments,
    const CvmWriteFence& fence) {
    if (!fence.fixed_partitions || fence.term <= 0 || assignments.empty() ||
        assignments.size() > 32) {
        return ErrorCode::INVALID_PARAMS;
    }
    using Compare = EtcdHelper::TxnCompareKind;
    auto compares = LeaderCompares(cluster_namespace, fence);
    compares.push_back(
        {RouteTableKey(cluster_namespace), Compare::kKeyNotExists});
    std::vector<EtcdHelper::TxnPut> puts;
    for (const auto& assignment : assignments) {
        if (assignment.primary_id.empty() || assignment.epoch != 1 ||
            assignment.partition_id >= kPartitionCount) {
            return ErrorCode::INVALID_PARAMS;
        }
        const auto key =
            AssignmentKey(cluster_namespace, assignment.partition_id);
        std::string value;
        const auto err = SerializePartitionAssign(assignment, value);
        if (err != ErrorCode::OK) {
            return err;
        }
        compares.push_back({key, Compare::kKeyNotExists});
        puts.push_back({key, std::move(value)});
        puts.push_back(
            {PartitionOpLogFenceKey(cluster_namespace, assignment.partition_id),
             PartitionOpLogFenceValue(assignment.primary_id,
                                      assignment.epoch)});
    }
    return EtcdHelper::TxnCompareAndPut(compares, puts);
}

ErrorCode EtcdViewStore::LoadPartitionAssign(
    const std::string& cluster_namespace, uint32_t partition_id, PartitionAssign& out,
    ViewVersionId& version, bool fixed_partitions) {
    if (partition_id >=
        (fixed_partitions ? kPartitionCount : kLegacyHashPartitionCount)) {
        return ErrorCode::INVALID_PARAMS;
    }
    const auto key = AssignmentKey(cluster_namespace, partition_id, fixed_partitions);
    // This range contains only the requested key and returns both revisions.
    const auto end = key + '\0';
    std::string json;
    ViewVersionId read_revision = 0;
    auto err = EtcdHelper::GetRangeAsJson(
        key.data(), key.size(), end.data(), end.size(), /*limit=*/1, json,
        read_revision);
    if (err != ErrorCode::OK) {
        return err;
    }
    std::vector<RangeKvWithRevision> kvs;
    err = ParseRangeJson(json, kvs);
    if (err != ErrorCode::OK) {
        return err;
    }
    if (kvs.empty()) {
        return ErrorCode::ETCD_KEY_NOT_EXIST;
    }
    const auto& kv = kvs.front();
    version = kv.create_revision;
    err = DeserializePartitionAssign(kv.value, out, fixed_partitions);
    if (err != ErrorCode::OK) {
        return err;
    }
    if (out.partition_id != partition_id) {
        LOG(ERROR) << "partitions value partition_id=" << out.partition_id
                   << " mismatches key partition_id=" << partition_id
                   << ", etcd corrupted";
        return ErrorCode::INTERNAL_ERROR;
    }
    out.mod_revision = kv.mod_revision;
    return ErrorCode::OK;
}

ErrorCode EtcdViewStore::LoadAllPartitionAssigns(
    const std::string& cluster_namespace, std::vector<PartitionAssign>& out,
    ViewVersionId& version, bool fixed_partitions) {
    out.clear();
    const auto prefix = AssignmentPrefix(cluster_namespace, fixed_partitions);
    const std::string end = PrefixEnd(prefix);
    std::string json;
    ErrorCode err = EtcdHelper::GetRangeAsJson(prefix.data(), prefix.size(),
                                               end.data(), end.size(),
                                               /*limit=*/0, json, version);
    if (err != ErrorCode::OK) {
        return err;
    }

    std::vector<RangeKvWithRevision> kvs;
    err = ParseRangeJson(json, kvs);
    if (err != ErrorCode::OK) {
        return err;
    }

    out.reserve(kvs.size());
    for (const auto& kv : kvs) {
        PartitionAssign assign;
        err = DeserializePartitionAssign(kv.value, assign, fixed_partitions);
        if (err != ErrorCode::OK) {
            return err;
        }
        uint32_t key_partition_id = 0;
        if (!ParsePartitionAssignmentKey(kv.key, prefix, key_partition_id,
                                         fixed_partitions) ||
            key_partition_id != assign.partition_id ||
            kv.key != AssignmentKey(cluster_namespace, key_partition_id,
                                    fixed_partitions)) {
            LOG(ERROR) << "partitions key '" << kv.key << "' partition mismatch, "
                       << "etcd corrupted";
            return ErrorCode::INTERNAL_ERROR;
        }
        assign.mod_revision = kv.mod_revision;
        out.push_back(std::move(assign));
    }
    return ErrorCode::OK;
}

ErrorCode EtcdViewStore::CASSwitchPartitionOwner(
    const std::string& cluster_namespace, const PartitionAssign& current,
    const std::string& new_primary_id, PartitionState new_state,
    const std::string& migrating_to_id, PartitionAssign& out,
    const std::vector<std::string>* new_standby_ids, const CvmWriteFence& fence,
    const std::string& recovery_source_id, bool clear_intent,
    const std::string* cold_start_cursor,
    const std::vector<int64_t>* migration_failures_ms,
    std::vector<EtcdHelper::TxnCompare> compares) {
    if (new_primary_id.empty() || current.mod_revision <= 0) {
        return ErrorCode::INVALID_PARAMS;
    }

    const auto partition_id = current.partition_id;
    const auto key =
        AssignmentKey(cluster_namespace, partition_id, fence.fixed_partitions);
    out = current;
    out.primary_id = new_primary_id;
    out.state = static_cast<int32_t>(new_state);
    out.migrating_to_id = migrating_to_id;
    out.recovery_source_id = recovery_source_id;
    out.epoch =
        current.epoch +
        (current.primary_id != out.primary_id || cold_start_cursor ? 1 : 0);
    if (cold_start_cursor) {
        out.cold_epoch = out.epoch;
    }
    if (new_standby_ids != nullptr) {
        out.standby_ids = *new_standby_ids;
    }
    if (migration_failures_ms) {
        out.migration_failures_ms = *migration_failures_ms;
    }

    std::vector<std::string> remove_keys;
    if (clear_intent) {
        remove_keys = {
            ReshardIntentKey(cluster_namespace, partition_id),
            PartitionReadyKey(cluster_namespace, partition_id,
                              fence.fixed_partitions)};
    }
    compares.push_back({key, EtcdHelper::TxnCompareKind::kModRevisionEquals,
                        {}, current.mod_revision});
    const auto err = StorePartitionAndRoute(
        cluster_namespace, out, std::move(compares), &current, fence,
        remove_keys, cold_start_cursor);
    return err == ErrorCode::ETCD_TRANSACTION_FAIL ? ErrorCode::STALE_ROUTE
                                                    : err;
}

ErrorCode EtcdViewStore::CASPartitionRecoveryBatch(
    const std::string& ns, std::span<const PartitionRecoveryUpdate> updates,
    const CvmWriteFence& fence) {
    if (updates.empty() || updates.size() > kPartitionRecoveryBatchSize) {
        return ErrorCode::INVALID_PARAMS;
    }
    std::vector<PartitionRouteChange> routes;
    std::vector<EtcdHelper::TxnCompare> compares;
    std::vector<EtcdHelper::TxnPut> puts;
    std::vector<std::string> deletes;
    // Membership and watchdog checks are shared by many partitions. Keep
    // comparisons with different expected values, so a disagreement still
    // makes etcd reject the entire batch.
    using Compare = EtcdHelper::TxnCompareKind;
    std::set<std::tuple<std::string_view, Compare, std::string_view, EtcdRevisionId>>
        seen_compares;
    for (const auto& update : updates) {
        const auto& assignment = update.assignment;
        if (assignment.primary_id.empty() || assignment.mod_revision <= 0 ||
            !assignment.migrating_to_id.empty()) {
            return ErrorCode::INVALID_PARAMS;
        }
        const auto id = assignment.partition_id;
        for (const auto& compare : update.compares) {
            if (seen_compares.emplace(compare.key, compare.kind,
                                      compare.expected_value,
                                      compare.expected_revision).second) {
                compares.push_back(compare);
            }
        }
        compares.push_back(
            {AssignmentKey(ns, id, fence.fixed_partitions),
             EtcdHelper::TxnCompareKind::kModRevisionEquals, {}, assignment.mod_revision});
        const auto err = AppendPartitionAssignment(ns, assignment, fence, puts);
        if (err != ErrorCode::OK) {
            return err;
        }
        routes.push_back({assignment, nullptr});
        deletes.push_back(ReshardIntentKey(ns, id));
        deletes.push_back(PartitionReadyKey(ns, id, fence.fixed_partitions));
    }
    const auto err = StorePartitionRoutes(ns, routes, std::move(compares),
                                          std::move(puts), deletes, fence);
    return err == ErrorCode::ETCD_TRANSACTION_FAIL ? ErrorCode::STALE_ROUTE : err;
}

ErrorCode EtcdViewStore::LoadExactValues(
    std::span<const std::string> keys,
    std::map<std::string, RevisionedValue>& values) {
    std::map<std::string, RevisionedValue> loaded;
    while (!keys.empty()) {
        const auto count = std::min(keys.size(), EtcdHelper::kMaxBatchReadKeys);
        std::string json;
        const auto read = EtcdHelper::GetKeysAsJson(keys.first(count), json);
        if (read != ErrorCode::OK) return read;
        std::vector<RangeKvWithRevision> entries;
        const auto parse = ParseRangeJson(json, entries);
        if (parse != ErrorCode::OK) return parse;
        for (auto& entry : entries) {
            loaded.try_emplace(std::move(entry.key), std::move(entry.value),
                               entry.mod_revision);
        }
        keys = keys.subspan(count);
    }
    values = std::move(loaded);
    return ErrorCode::OK;
}

ErrorCode EtcdViewStore::WatchMasters(const std::string& cluster_namespace,
                                      ViewVersionId start_revision, void* ctx,
                                      WatchCallback cb) {
    const std::string prefix = MasterRegistrationPrefix(cluster_namespace);
    return EtcdHelper::WatchWithPrefixFromRevision(prefix.data(), prefix.size(),
                                                   start_revision, ctx, cb);
}

ErrorCode EtcdViewStore::StopWatchMasters(
    const std::string& cluster_namespace, int timeout_ms) {
    const auto prefix = MasterRegistrationPrefix(cluster_namespace);
    return EtcdHelper::StopWatchWithPrefix(prefix, timeout_ms);
}

// ---- Partition ownership watch ----

ErrorCode EtcdViewStore::WatchPartitionAssignments(
    const std::string& cluster_namespace, ViewVersionId start_revision,
    void* ctx, WatchCallback cb, bool fixed_partitions) {
    const auto prefix = AssignmentPrefix(cluster_namespace, fixed_partitions);
    return EtcdHelper::WatchWithPrefixFromRevision(prefix.data(), prefix.size(),
                                                   start_revision, ctx, cb,
                                                   /*event_revision=*/true);
}

ErrorCode EtcdViewStore::StopWatchPartitionAssignments(
    const std::string& cluster_namespace, int timeout_ms,
    bool fixed_partitions) {
    const auto prefix = AssignmentPrefix(cluster_namespace, fixed_partitions);
    return EtcdHelper::StopWatchWithPrefix(prefix, timeout_ms);
}

ErrorCode EtcdViewStore::SerializeRouteTable(const RouteTable& table,
                                             std::string& out) {
    if (!table.valid_layout()) return ErrorCode::INVALID_VERSION;
    for (const auto& entry : table.entries) {
        if (entry.partition_id >= table.partition_count)
            return ErrorCode::SERIALIZE_FAIL;
    }
    try {
        out.clear();
        struct_json::to_json(table, out);
        Json::Value record;
        if (!ReadJson(out, record)) return ErrorCode::SERIALIZE_FAIL;
        if (!table.fixed_partitions()) {
            for (auto& entry : record["entries"]) {
                if (!NormalizePartitionId(entry, false, true))
                    return ErrorCode::SERIALIZE_FAIL;
            }
            record.removeMember("schema_version");
            record["slot_count"] = table.legacy_hash_partition_count;
        }
        record.removeMember("legacy_hash_partition_count");
        out = WriteJson(record);
        return ErrorCode::OK;
    } catch (const std::exception& e) {
        LOG(ERROR) << "SerializeRouteTable failed: " << e.what();
        return ErrorCode::SERIALIZE_FAIL;
    }
}

ErrorCode EtcdViewStore::DeserializeRouteTable(const std::string& in,
                                               RouteTable& out,
                                               bool allow_legacy) {
    Json::Value record;
    if (!ReadJson(in, record) || !record.isObject())
        return ErrorCode::DESERIALIZE_FAIL;
    if ((record.isMember("schema_version") &&
         !record["schema_version"].isUInt()) ||
        !record["partition_count"].isUInt())
        return ErrorCode::INVALID_VERSION;
    const auto schema = record.get("schema_version", 0u).asUInt();
    const bool fixed = schema == kPartitionLayoutVersion;
    if (!fixed &&
        (!allow_legacy || schema != 0 || !record["slot_count"].isUInt())) {
        return ErrorCode::INVALID_VERSION;
    }
    auto& entries = record["entries"];
    if (!entries.isArray()) return ErrorCode::DESERIALIZE_FAIL;
    for (auto& entry : entries) {
        if (!NormalizePartitionId(entry, fixed, false))
            return ErrorCode::DESERIALIZE_FAIL;
    }
    auto normalized = in;
    if (!fixed) {
        record["schema_version"] = schema;
        record["legacy_hash_partition_count"] = record["slot_count"];
        record.removeMember("slot_count");
        normalized = WriteJson(record);
    } else if (record.isMember("slot_count")) {
        if (!record["slot_count"].isUInt() ||
            record["slot_count"].asUInt() != 0) {
            return ErrorCode::INVALID_VERSION;
        }
        record.removeMember("slot_count");
        normalized = WriteJson(record);
    }
    try {
        RouteTable decoded;
        struct_json::from_json(decoded, normalized);
        if (!decoded.valid_layout()) return ErrorCode::INVALID_VERSION;
        out = std::move(decoded);
        return ErrorCode::OK;
    } catch (const std::exception& e) {
        LOG(ERROR) << "DeserializeRouteTable failed: " << e.what();
        return ErrorCode::DESERIALIZE_FAIL;
    }
}

ErrorCode EtcdViewStore::LoadRouteTable(const std::string& cluster_namespace,
                                        RouteTable& out, std::string& raw) {
    const std::string key = RouteTableKey(cluster_namespace);
    EtcdRevisionId create_revision = 0;
    ErrorCode err = EtcdHelper::Get(key.data(), key.size(), raw,
                                    create_revision);
    if (err != ErrorCode::OK) {
        raw.clear();
        return err;
    }
    return DeserializeRouteTable(raw, out, LegacySubmasterLayoutEnabled());
}

ErrorCode EtcdViewStore::PublishRouteTable(
    const std::string& cluster_namespace, const RouteTable& table,
    const std::string& expected_raw, bool expect_absent,
    const CvmWriteFence& fence) {
    std::string value;
    ErrorCode err = SerializeRouteTable(table, value);
    if (err != ErrorCode::OK) {
        return err;
    }
    const std::string key = RouteTableKey(cluster_namespace);
    auto compares = LeaderCompares(cluster_namespace, fence);
    if (expect_absent) {
        compares.push_back(
            {key, EtcdHelper::TxnCompareKind::kKeyNotExists, "", 0});
    } else {
        compares.push_back(
            {key, EtcdHelper::TxnCompareKind::kValueEquals, expected_raw, 0});
    }
    return EtcdHelper::TxnCompareAndPut(compares, {{key, value}});
}

ErrorCode EtcdViewStore::WatchRouteTable(const std::string& cluster_namespace,
                                         ViewVersionId start_revision,
                                         void* ctx, WatchCallback cb) {
    const std::string key = RouteTableKey(cluster_namespace);
    return EtcdHelper::WatchWithPrefixFromRevision(key.data(), key.size(),
                                                   start_revision, ctx, cb);
}

ErrorCode EtcdViewStore::CancelWatchRouteTable(
    const std::string& cluster_namespace) {
    const std::string key = RouteTableKey(cluster_namespace);
    return EtcdHelper::CancelWatchWithPrefix(key.data(), key.size());
}

ErrorCode EtcdViewStore::WaitWatchRouteTableStopped(
    const std::string& cluster_namespace, int timeout_ms) {
    const std::string key = RouteTableKey(cluster_namespace);
    return EtcdHelper::WaitWatchWithPrefixStopped(key.data(), key.size(),
                                                  timeout_ms);
}

ErrorCode EtcdViewStore::LoadPartitionSnapshotTriggers(
    const std::string& cluster_namespace,
    std::map<uint32_t, PartitionSnapshotTrigger>& out) {
    out.clear();
    const auto prefix = PartitionSnapshotTriggerPrefix(cluster_namespace);
    const auto end = PrefixEnd(prefix);
    ViewVersionId revision = 0;
    std::string json;
    const auto read = EtcdHelper::GetRangeAsJson(
        prefix.data(), prefix.size(), end.data(), end.size(), 0, json, revision);
    if (read != ErrorCode::OK) return read;

    std::vector<RangeKvWithRevision> kvs;
    const auto parsed = ParseRangeJson(json, kvs);
    if (parsed != ErrorCode::OK) return parsed;
    for (const auto& kv : kvs) {
        std::string_view suffix(kv.key);
        if (!suffix.starts_with(prefix)) continue;
        suffix.remove_prefix(prefix.size());
        const auto slash = suffix.find('/');
        if (slash == std::string_view::npos) continue;
        uint32_t partition_id = 0;
        if (!ParsePartitionAssignmentKey(
                std::string_view(kv.key).substr(0, prefix.size() + slash),
                prefix, partition_id)) {
            continue;
        }
        suffix.remove_prefix(slash + 1);
        uint64_t value = 0;
        const auto last = kv.value.data() + kv.value.size();
        const auto result = std::from_chars(kv.value.data(), last, value);
        if (result.ec != std::errc{} || result.ptr != last || value == 0) {
            continue;
        }
        if (suffix == "bytes") {
            out[partition_id].byte_threshold_batch = value;
        } else if (suffix.starts_with("gap/") && suffix.size() > 4) {
            out[partition_id].gaps.emplace(
                std::string(suffix.substr(4)),
                PartitionSnapshotTrigger::Gap{value, kv.mod_revision});
        }
    }
    return ErrorCode::OK;
}

ErrorCode EtcdViewStore::LoadPartitionSnapshotJobs(
    const std::string& cluster_namespace,
    std::vector<std::pair<PartitionSnapshotJob, std::string>>& jobs,
    bool fixed_partitions) {
    jobs.clear();
    const auto prefix = PartitionSnapshotJobPrefix(cluster_namespace);
    const auto end = PrefixEnd(prefix);
    std::string json;
    EtcdRevisionId revision = 0;
    auto err =
        EtcdHelper::GetRangeAsJson(prefix.data(), prefix.size(), end.data(),
                                   end.size(), 0, json, revision);
    if (err != ErrorCode::OK) {
        return err;
    }
    std::vector<RangeKvWithRevision> kvs;
    err = ParseRangeJson(json, kvs);
    if (err != ErrorCode::OK) {
        return err;
    }
    try {
        for (auto& kv : kvs) {
            PartitionSnapshotJob job;
            std::string decoded = kv.value;
            if (!NormalizeRecord(decoded, fixed_partitions, false)) {
                return ErrorCode::DESERIALIZE_FAIL;
            }
            struct_json::from_json(job, decoded);
            if (kv.key !=
                PartitionSnapshotJobKey(cluster_namespace, job.partition_id)) {
                return ErrorCode::DESERIALIZE_FAIL;
            }
            jobs.emplace_back(std::move(job), std::move(kv.value));
        }
    } catch (const std::exception& e) {
        LOG(ERROR) << "Cannot decode partition snapshot job: " << e.what();
        return ErrorCode::DESERIALIZE_FAIL;
    }
    return ErrorCode::OK;
}

ErrorCode EtcdViewStore::UpdatePartitionSnapshotJob(
    const std::string& cluster_namespace, const PartitionSnapshotJob& job,
    const CvmWriteFence& fence, const std::string* remove_value) {
    const auto key =
        PartitionSnapshotJobKey(cluster_namespace, job.partition_id);
    auto compare = LeaderCompares(cluster_namespace, fence);
    if (remove_value) {
        compare.push_back(
            {key, EtcdHelper::TxnCompareKind::kValueEquals, *remove_value});
        return EtcdHelper::TxnCompareAndPut(compare, {}, {key});
    }
    compare.push_back({key, EtcdHelper::TxnCompareKind::kKeyNotExists});
    std::string raw;
    try {
        struct_json::to_json(job, raw);
        if (!NormalizeRecord(raw, fence.fixed_partitions, true)) {
            return ErrorCode::SERIALIZE_FAIL;
        }
    } catch (const std::exception& e) {
        LOG(ERROR) << "Cannot encode partition snapshot job: " << e.what();
        return ErrorCode::SERIALIZE_FAIL;
    }
    return EtcdHelper::TxnCompareAndPut(compare, {{key, raw}});
}

ErrorCode EtcdViewStore::MarkPartitionSnapshotJobFailed(
    const std::string& cluster_namespace, const PartitionSnapshotJob& job,
    const std::string& expected_raw, EtcdRevisionId executor_term) {
    if (executor_term <= 0 || job.leader_term <= 0) {
        return ErrorCode::INVALID_PARAMS;
    }
    Json::Value failed;
    if (!ReadJson(expected_raw, failed) || !failed.isObject()) {
        return ErrorCode::DESERIALIZE_FAIL;
    }
    failed["failed"] = true;
    const auto key =
        PartitionSnapshotJobKey(cluster_namespace, job.partition_id);
    using Compare = EtcdHelper::TxnCompareKind;
    auto compares = LeaderCompares(cluster_namespace,
                                  {job.leader_id, job.leader_term});
    compares.push_back({key, Compare::kValueEquals, expected_raw});
    compares.push_back({MasterRegistrationKey(cluster_namespace, job.executor_id),
                        Compare::kCreateRevisionEquals, {}, executor_term});
    return EtcdHelper::TxnCompareAndPut(compares, {{key, WriteJson(failed)}});
}

ErrorCode EtcdViewStore::LoadRebalanceControl(
    const std::string& cluster_namespace, RebalanceControl& out,
    std::string& raw, bool fixed_partitions) {
    const std::string key = RebalanceControlKey(cluster_namespace);
    EtcdRevisionId create_revision = 0;
    ErrorCode err = EtcdHelper::Get(key.data(), key.size(), raw,
                                    create_revision);
    if (err != ErrorCode::OK) {
        raw.clear();
        return err;
    }
    try {
        std::string decoded = raw;
        if (!NormalizeRecord(decoded, fixed_partitions, false, true)) {
            return ErrorCode::DESERIALIZE_FAIL;
        }
        struct_json::from_json(out, decoded);
    } catch (const std::exception& e) {
        LOG(ERROR) << "Deserialize RebalanceControl failed: " << e.what();
        return ErrorCode::DESERIALIZE_FAIL;
    }
    return ErrorCode::OK;
}

ErrorCode EtcdViewStore::CASRebalanceControl(
    const std::string& cluster_namespace, const RebalanceControl& next,
    const std::string& expected_raw, bool expect_absent,
    const CvmWriteFence* fence, bool fixed_partitions) {
    std::string value;
    try {
        struct_json::to_json(next, value);
        if (!NormalizeRecord(value,
                             fence ? fence->fixed_partitions : fixed_partitions,
                             true, true)) {
            return ErrorCode::SERIALIZE_FAIL;
        }
    } catch (const std::exception& e) {
        LOG(ERROR) << "Serialize RebalanceControl failed: " << e.what();
        return ErrorCode::SERIALIZE_FAIL;
    }
    const std::string key = RebalanceControlKey(cluster_namespace);
    EtcdHelper::TxnCompare cmp{
        key,
        expect_absent ? EtcdHelper::TxnCompareKind::kKeyNotExists
                      : EtcdHelper::TxnCompareKind::kValueEquals,
        expect_absent ? std::string() : expected_raw, 0};
    std::vector<EtcdHelper::TxnCompare> compares{cmp};
    if (fence) {
        const auto leader_compares = LeaderCompares(cluster_namespace, *fence);
        compares.insert(compares.end(), leader_compares.begin(),
                        leader_compares.end());
    }
    return EtcdHelper::TxnCompareAndPut(compares, {{key, value}});
}

// ---- reshard 意图（reshard_intent/{partition_id}，§16.19.1）----

namespace {

ErrorCode SerializeReshardIntent(const ReshardIntent& intent,
                                 std::string& out) {
    try {
        struct_json::to_json(intent, out);
    } catch (const std::exception& e) {
        LOG(ERROR) << "SerializeReshardIntent failed: " << e.what();
        return ErrorCode::SERIALIZE_FAIL;
    }
    return ErrorCode::OK;
}

ErrorCode DeserializeReshardIntent(const std::string& in,
                                    ReshardIntent& out) {
    try {
        struct_json::from_json(out, in);
    } catch (const std::exception& e) {
        LOG(ERROR) << "DeserializeReshardIntent failed: " << e.what();
        return ErrorCode::DESERIALIZE_FAIL;
    }
    return ErrorCode::OK;
}

}  // namespace

ErrorCode EtcdViewStore::CreateReshardIntent(
    const std::string& cluster_namespace, const ReshardIntent& intent,
    const CvmWriteFence& fence, EtcdRevisionId assignment_revision) {
    if (intent.source_primary_id.empty() ||
        intent.target_primary_id.empty()) {
        return ErrorCode::INVALID_PARAMS;
    }
    std::string value;
    ErrorCode err = SerializeReshardIntent(intent, value);
    if (err == ErrorCode::OK &&
        !NormalizeRecord(value, fence.fixed_partitions, true)) {
        return ErrorCode::SERIALIZE_FAIL;
    }
    if (err != ErrorCode::OK) {
        return err;
    }
    const std::string key =
        ReshardIntentKey(cluster_namespace, intent.partition_id);
    auto compares = LeaderCompares(cluster_namespace, fence);
    compares.push_back(
        {AssignmentKey(cluster_namespace, intent.partition_id,
                       fence.fixed_partitions),
         EtcdHelper::TxnCompareKind::kModRevisionEquals, {}, assignment_revision});
    compares.push_back({key, EtcdHelper::TxnCompareKind::kKeyNotExists});
    return EtcdHelper::TxnCompareAndPut(compares, {{key, value}});
}

ErrorCode EtcdViewStore::DeleteReshardIntent(
    const std::string& cluster_namespace, uint32_t partition_id) {
    const std::string key = ReshardIntentKey(cluster_namespace, partition_id);
    const std::string end = PrefixEnd(key);
    // 幂等：key 不存在（已删除 / 从未写入）同样视为成功。
    const ErrorCode err = EtcdHelper::DeleteRange(
        key.data(), key.size(), end.data(), end.size());
    if (err == ErrorCode::ETCD_KEY_NOT_EXIST) {
        return ErrorCode::OK;
    }
    return err;
}

namespace {

ErrorCode LoadPartitionValues(const std::string& prefix,
                              std::map<uint32_t, std::string>& out,
                              bool fixed_partitions) {
    const auto end = PrefixEnd(prefix);
    std::string json;
    EtcdRevisionId revision = 0;
    const auto read =
        EtcdHelper::GetRangeAsJson(prefix.data(), prefix.size(), end.data(),
                                   end.size(), 0, json, revision);
    if (read != ErrorCode::OK) {
        return read;
    }
    std::vector<RangeKvWithRevision> kvs;
    const auto parse = ParseRangeJson(json, kvs);
    if (parse != ErrorCode::OK) {
        return parse;
    }
    std::map<uint32_t, std::string> next;
    for (auto& kv : kvs) {
        uint32_t partition_id = 0;
        if (!ParsePartitionAssignmentKey(kv.key, prefix, partition_id,
                                         fixed_partitions)) {
            return ErrorCode::DESERIALIZE_FAIL;
        }
        next.emplace(partition_id, std::move(kv.value));
    }
    out = std::move(next);
    return ErrorCode::OK;
}

}  // namespace

ErrorCode EtcdViewStore::LoadPartitionOpLogFences(
    const std::string& cluster_namespace,
    std::map<uint32_t, std::string>& out) {
    return LoadPartitionValues(PartitionOpLogFencePrefix(cluster_namespace),
                               out, false);
}

ErrorCode EtcdViewStore::LoadPartitionReadiness(
    const std::string& cluster_namespace, std::map<uint32_t, std::string>& out,
    bool fixed_partitions) {
    return LoadPartitionValues(
        PartitionReadyPrefix(cluster_namespace, fixed_partitions), out,
        fixed_partitions);
}

ErrorCode EtcdViewStore::LoadAllReshardIntents(
    const std::string& cluster_namespace, std::vector<ReshardIntent>& out,
    ViewVersionId& version, bool fixed_partitions) {
    out.clear();
    const std::string prefix = ReshardIntentPrefix(cluster_namespace);
    const std::string end = PrefixEnd(prefix);
    std::string json;
    ErrorCode err = EtcdHelper::GetRangeAsJson(prefix.data(), prefix.size(),
                                               end.data(), end.size(),
                                               /*limit=*/0, json, version);
    if (err != ErrorCode::OK) {
        return err;
    }

    std::vector<RangeKvWithRevision> kvs;
    err = ParseRangeJson(json, kvs);
    if (err != ErrorCode::OK) {
        return err;
    }

    out.reserve(kvs.size());
    for (const auto& kv : kvs) {
        ReshardIntent intent;
        std::string decoded = kv.value;
        if (!NormalizeRecord(decoded, fixed_partitions, false)) {
            return ErrorCode::DESERIALIZE_FAIL;
        }
        err = DeserializeReshardIntent(decoded, intent);
        if (err != ErrorCode::OK) {
            return err;
        }
        uint32_t key_partition_id = 0;
        if (!ParsePartitionAssignmentKey(kv.key, prefix, key_partition_id,
                                         fixed_partitions) ||
            key_partition_id != intent.partition_id) {
            LOG(ERROR) << "reshard_intent key '" << kv.key
                       << "' partition mismatch, etcd corrupted";
            return ErrorCode::INTERNAL_ERROR;
        }
        out.push_back(std::move(intent));
    }
    return ErrorCode::OK;
}

}  // namespace cvm
}  // namespace mooncake
