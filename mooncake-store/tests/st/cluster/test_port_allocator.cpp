/**
 * Copyright (c) 2026 Alibaba Cloud Computing
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include "cluster/test_port_allocator.h"

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

namespace mooncake {
namespace st {

TestPortAllocator &TestPortAllocator::Instance() {
    static TestPortAllocator instance;
    return instance;
}

int TestPortAllocator::Reserve(const std::string &role) {
    std::lock_guard<std::mutex> guard(mutex_);
    for (int attempt = 0; attempt < 64; ++attempt) {
        int fd = socket(AF_INET, SOCK_STREAM, 0);
        if (fd < 0) {
            return -1;
        }
        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        addr.sin_port = 0;
        if (bind(fd, reinterpret_cast<sockaddr *>(&addr), sizeof(addr)) != 0) {
            close(fd);
            continue;
        }
        socklen_t len = sizeof(addr);
        if (getsockname(fd, reinterpret_cast<sockaddr *>(&addr), &len) != 0) {
            close(fd);
            continue;
        }
        const int port = ntohs(addr.sin_port);
        close(fd);
        if (port <= 0 || leased_.count(port) > 0) {
            continue;
        }
        leased_[port] = role;
        return port;
    }
    return -1;
}

void TestPortAllocator::ReleaseAll() {
    std::lock_guard<std::mutex> guard(mutex_);
    leased_.clear();
}

}  // namespace st
}  // namespace mooncake
