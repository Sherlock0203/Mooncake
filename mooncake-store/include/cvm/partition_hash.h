#pragma once

#include <cstdint>
#include <string>

#include "crc32c.h"
#include "cvm/cvm_types.h"
#include "tenant_id.h"

namespace mooncake::cvm {

inline uint32_t KeyHash(const TenantId& tenant, const std::string& user_key) {
    Crc32c crc;
    if (!tenant.IsDefault()) {
        crc.Extend(tenant.value().data(), tenant.value().size());
        constexpr char kSeparator = '\0';
        crc.Extend(&kSeparator, 1);
    }
    crc.Extend(user_key.data(), user_key.size());
    return crc.Final();
}

inline uint16_t KeyToPartitionId(const TenantId& tenant,
                                 const std::string& user_key) {
    return static_cast<uint16_t>(KeyHash(tenant, user_key) &
                                 (kPartitionCount - 1));
}

}  // namespace mooncake::cvm
