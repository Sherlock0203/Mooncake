#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <vector>

#include "cvm/cvm_types.h"
#include "mutex.h"
#include "tenant_id.h"
#include "types.h"

namespace mooncake {
namespace partition {

// Routes keys and partition IDs using the current CVM route table.
class PartitionRouter {
   public:
    ErrorCode LoadRouteTable(const cvm::RouteTable& table);
    ErrorCode LoadLegacyRouteFallback(const std::string& cluster_namespace);
    bool UsesLegacyLayout() const;

    // slot → submaster_id（primary_master_id）；未命中返回 nullopt。
    std::optional<std::string> ResolveSubmaster(uint16_t slot) const;

    // 与 ResolveSubmaster 语义相同，但 miss 不打日志。供批量分组路径
    // （如 offload 完成通知按 slot owner 分组定向）使用，由调用方聚合
    // 计数后打一条汇总，避免逐 key 刷屏。
    std::optional<std::string> ResolveSubmasterQuiet(uint16_t slot) const;

    // key → submaster_id（先哈希再路由）；未命中返回 nullopt。
    std::optional<std::string> Route(const TenantId& tenant,
                                     const std::string& key,
                                     uint16_t* routing_id = nullptr) const;

    // Returns the unique RPC addresses of owners and migration targets.
    std::vector<std::string> GetAllPrimaryAddresses() const;

    void Clear();
    size_t Size() const;

   private:
    std::optional<std::string> LookupLocked(uint16_t routing_id) const;

    mutable SharedMutex mutex_;
    bool legacy_layout_{false};
    std::vector<std::string> partition_to_primary_;
    std::vector<std::string> migration_targets_;
};

}  // namespace partition
}  // namespace mooncake
