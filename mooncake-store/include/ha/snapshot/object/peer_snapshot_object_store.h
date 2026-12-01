#pragma once

#include <functional>

#include "ha/snapshot/object/snapshot_object_store.h"

namespace mooncake {

namespace cvm {
class InterMasterRpcClient;
}

// Read-only view of one SubMaster's local snapshots. One restore attempt
// reads a complete snapshot from that peer before trying another source.
class PeerSnapshotObjectStore final : public SnapshotObjectStore {
   public:
    PeerSnapshotObjectStore(cvm::InterMasterRpcClient& rpc, std::string peer,
                            std::string cluster, uint32_t partition,
                            std::function<bool()> cancelled = {});

    tl::expected<void, std::string> DownloadBuffer(
        const std::string& key, std::vector<uint8_t>& data) override;
    tl::expected<void, std::string> DownloadString(
        const std::string& key, std::string& data) override;
    tl::expected<SnapshotObjectInspection, std::string> InspectObject(
        const std::string& key) override;
    bool IsNotFoundError(const std::string& error) const override;
    std::string GetConnectionInfo() const override;

    tl::expected<void, std::string> UploadBuffer(
        const std::string&, const std::vector<uint8_t>&) override;
    tl::expected<void, std::string> UploadString(
        const std::string&, const std::string&) override;
    tl::expected<void, std::string> DeleteObjectsWithPrefix(
        const std::string&) override;
    tl::expected<void, std::string> ListObjectsWithPrefix(
        const std::string&, std::vector<std::string>&) override;

   private:
    tl::expected<SnapshotObjectSlice, std::string> Read(
        const std::string& key, uint64_t offset, uint64_t length);

    cvm::InterMasterRpcClient& rpc_;
    std::string peer_;
    std::string cluster_;
    uint32_t partition_;
    std::function<bool()> cancelled_;
};

}  // namespace mooncake
