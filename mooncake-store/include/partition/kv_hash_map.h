#pragma once

#include <cstdint>
#include <string>

#include "cvm/partition_hash.h"
#include "tenant_id.h"

namespace mooncake {
namespace partition {

// Default KV routing uses the fixed partition layout.
class KvHashMap {
   public:
    static uint16_t Compute(const TenantId& tenant, const std::string& key) {
        return cvm::KeyToPartitionId(tenant, key);
    }
};

}  // namespace partition
}  // namespace mooncake
