#include "partition/partition_router.h"

#include <algorithm>
#include <set>
#include <utility>

#include <glog/logging.h>

#include "cvm/etcd_view_store.h"
#include "cvm/ha_policy.h"
#include "cvm/legacy_partition_layout.h"

namespace mooncake {
namespace partition {

ErrorCode PartitionRouter::LoadRouteTable(const cvm::RouteTable& table) {
    if (!table.valid_layout() ||
        (!table.fixed_partitions() &&
         (!cvm::LegacySubmasterLayoutEnabled() ||
          table.legacy_hash_partition_count != cvm::LegacyPartitionCount()))) {
        return ErrorCode::INVALID_PARAMS;
    }
    std::vector<std::string> owners(table.partition_count);
    std::vector<bool> seen(table.partition_count);
    std::vector<std::string> migration_targets;
    for (const auto& entry : table.entries) {
        if (entry.partition_id >= owners.size() || seen[entry.partition_id] ||
            entry.epoch == 0 || entry.owner_id.empty() ||
            entry.owner_address.empty() ||
            (entry.state !=
                 static_cast<int32_t>(cvm::PartitionState::kStable) &&
             entry.state !=
                 static_cast<int32_t>(cvm::PartitionState::kMigrating))) {
            return ErrorCode::INVALID_PARAMS;
        }
        seen[entry.partition_id] = true;
        owners[entry.partition_id] = entry.owner_address;
        if (!entry.migrating_to_address.empty()) {
            migration_targets.push_back(entry.migrating_to_address);
        }
    }
    SharedMutexLocker locker(&mutex_);
    legacy_layout_ = !table.fixed_partitions();
    partition_to_primary_ = std::move(owners);
    migration_targets_ = std::move(migration_targets);
    return ErrorCode::OK;
}

ErrorCode PartitionRouter::LoadLegacyRouteFallback(
    const std::string& cluster_namespace) {
    if (!cvm::LegacySubmasterLayoutEnabled()) return ErrorCode::INVALID_VERSION;
    cvm::PartitionLayout layout;
    ViewVersionId revision = 0;
    auto error = cvm::EtcdViewStore::LoadClusterMeta(cluster_namespace, layout,
                                                     revision);
    if (error != ErrorCode::OK) return error;
    if (layout.fixed_partitions())
        return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    if (layout.legacy_hash_partition_count != cvm::LegacyPartitionCount()) {
        return ErrorCode::INVALID_PARAMS;
    }
    std::vector<cvm::PartitionAssign> assignments;
    error = cvm::EtcdViewStore::LoadAllPartitionAssigns(
        cluster_namespace, assignments, revision, false);
    if (error != ErrorCode::OK) return error;
    std::vector<cvm::MasterRegistration> members;
    error = cvm::EtcdViewStore::LoadAllMasters(cluster_namespace, members,
                                               revision);
    if (error != ErrorCode::OK) return error;
    if (assignments.empty()) {
        const auto primaries =
            cvm::LegacyPrimaryIds(members, layout.legacy_primary_count);
        if (primaries.empty()) return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
        for (const auto& id : primaries) {
            for (const uint16_t unit :
                 cvm::ResolveLegacyPartitionsOnRing(primaries, id)) {
                cvm::PartitionAssign assignment;
                assignment.partition_id = unit;
                assignment.primary_id = id;
                assignment.epoch = 1;
                assignments.push_back(std::move(assignment));
            }
        }
        layout.legacy_rank_count = layout.legacy_hash_partition_count;
    }
    return LoadRouteTable(cvm::BuildRouteTable(assignments, members, layout));
}

bool PartitionRouter::UsesLegacyLayout() const {
    SharedMutexLocker locker(&mutex_, shared_lock);
    return legacy_layout_;
}

std::optional<std::string> PartitionRouter::ResolveSubmaster(
    uint16_t routing_id) const {
    auto owner = ResolveSubmasterQuiet(routing_id);
    if (!owner) {
        LOG(WARNING) << "PartitionRouter no submaster for routing ID "
                     << routing_id;
    }
    return owner;
}

std::optional<std::string> PartitionRouter::ResolveSubmasterQuiet(
    uint16_t routing_id) const {
    SharedMutexLocker locker(&mutex_, shared_lock);
    return LookupLocked(routing_id);
}

std::optional<std::string> PartitionRouter::LookupLocked(
    uint16_t routing_id) const {
    if (legacy_layout_ && routing_id < cvm::LegacyPartitionCount()) {
        routing_id = static_cast<uint16_t>(cvm::LegacyPartitionToRank(
            routing_id, partition_to_primary_.size()));
    } else if (legacy_layout_) {
        return std::nullopt;
    }
    if (routing_id >= partition_to_primary_.size() ||
        partition_to_primary_[routing_id].empty()) {
        return std::nullopt;
    }
    return partition_to_primary_[routing_id];
}

std::optional<std::string> PartitionRouter::Route(const TenantId& tenant,
                                                  const std::string& key,
                                                  uint16_t* routing_id) const {
    SharedMutexLocker locker(&mutex_, shared_lock);
    const auto id = legacy_layout_ ? cvm::KeyToLegacyPartitionId(tenant, key)
                                   : cvm::KeyToPartitionId(tenant, key);
    if (routing_id != nullptr) {
        *routing_id = id;
    }
    return LookupLocked(id);
}

std::vector<std::string> PartitionRouter::GetAllPrimaryAddresses() const {
    SharedMutexLocker locker(&mutex_, shared_lock);
    std::vector<std::string> addresses;
    std::set<std::string> seen;
    const auto collect = [&](const std::string& address) {
        if (!address.empty() && seen.insert(address).second) {
            addresses.push_back(address);
        }
    };
    for (const auto& primary : partition_to_primary_) {
        collect(primary);
    }
    for (const auto& target : migration_targets_) {
        collect(target);
    }
    return addresses;
}

void PartitionRouter::Clear() {
    size_t old_size = 0;
    {
        SharedMutexLocker locker(&mutex_);
        old_size = partition_to_primary_.size();
        legacy_layout_ = false;
        partition_to_primary_.clear();
        migration_targets_.clear();
    }
    LOG(INFO) << "PartitionRouter cleared " << old_size << " entries";
}

size_t PartitionRouter::Size() const {
    SharedMutexLocker locker(&mutex_, shared_lock);
    return std::count_if(partition_to_primary_.begin(),
                         partition_to_primary_.end(),
                         [](const auto& owner) { return !owner.empty(); });
}

}  // namespace partition
}  // namespace mooncake
