#include <iostream>
#include <span>
#include <string>
#include <string_view>

#include <glog/logging.h>

#include "cvm/partition_hash.h"
#include "real_client.h"
#include "tenant_id.h"

namespace {

constexpr std::size_t kSegmentBytes = 64 * 1024 * 1024;

void Reply(const std::string& result) {
    std::cout << "WATCHDOG_ST " << result << std::endl;
}

}  // namespace

int main(int argc, char** argv) {
    if (argc != 4) return 2;
    google::InitGoogleLogging(argv[0]);
    FLAGS_logtostderr = true;
    auto client = mooncake::RealClient::create();
    if (!client) return 2;
    const auto mounted = std::string_view(argv[3]) == "mount";
    const auto rc = client->setup_real(
        argv[2], "P2PHANDSHAKE", mounted ? kSegmentBytes : 0, kSegmentBytes,
        "tcp", "", argv[1], nullptr, "", false, "", "default");
    if (rc != 0) {
        Reply("setup-error " + std::to_string(rc));
        return 2;
    }
    Reply("ready");

    std::string operation, key, value;
    while (std::cin >> operation >> key) {
        if (operation == "key") {
            uint32_t partition;
            if (!(std::cin >> partition)) return 2;
            bool found = false;
            for (size_t attempt = 0; attempt < 200000; ++attempt) {
                auto candidate = key + "/" + std::to_string(attempt);
                if (mooncake::cvm::KeyToPartitionId(mooncake::TenantId("default"),
                                                    candidate) == partition) {
                    Reply(candidate);
                    found = true;
                    break;
                }
            }
            if (!found) return 2;
        } else if (operation == "put_on") {
            std::string segment;
            if (!(std::cin >> value >> segment)) return 2;
            mooncake::ReplicateConfig config;
            config.preferred_segments = {segment};
            Reply(std::to_string(client->put(
                key, std::span<const char>(value.data(), value.size()), config)));
        } else if (operation == "get") {
            const auto buffer = client->get_buffer(key);
            Reply(buffer && buffer->ptr()
                      ? std::string(static_cast<const char*>(buffer->ptr()),
                                    buffer->size())
                      : "missing");
        } else if (operation == "exists") {
            Reply(std::to_string(client->isExist(key)));
        } else {
            return 2;
        }
    }
    return 0;
}
