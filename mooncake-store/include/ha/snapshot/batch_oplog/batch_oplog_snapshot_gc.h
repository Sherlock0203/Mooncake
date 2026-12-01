#pragma once
#include <string>
#include <string_view>
#include <optional>
#include <functional>
#include "types.h"
namespace mooncake {
class HaKvBackend;
class SnapshotObjectStore;
class SnapshotMaintenanceLease;
class BatchOpLogSnapshotGc {
   public:
    BatchOpLogSnapshotGc(HaKvBackend&, SnapshotObjectStore&, std::string,
                         std::string, std::string source_id = {});
    ErrorCode Run(const SnapshotMaintenanceLease&, std::string_view published,
                  const std::optional<std::string>& expected_fallback);
    ErrorCode Run(const SnapshotMaintenanceLease&, std::string_view,
                  const std::optional<std::string>&,
                  const std::function<bool()>& cancelled);
    ErrorCode RunWhileLeaseHeld(std::string_view published,
                               const std::optional<std::string>& fallback,
                               const std::function<bool()>& lease_held);

   private:
    HaKvBackend& backend_;
    SnapshotObjectStore& store_;
    std::string cluster_, root_, source_id_;
};
}  // namespace mooncake
