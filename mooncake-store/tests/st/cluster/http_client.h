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

#pragma once

#include <cstdint>
#include <map>
#include <optional>
#include <string>

namespace mooncake {
namespace st {

// Minimal HTTP/1.0 client used to probe the admin (/health, /metrics) and
// CVM (/partitions, /reshard, /rebalance) servers of a master node. It talks
// plain sockets to 127.0.0.1 so the ST suite does not depend on the HTTP
// stack version linked by mooncake_store.
struct HttpResponse {
    int status = 0;  // 0 when the request never completed
    std::string body;
    std::multimap<std::string, std::string>
        headers;  // header names are lower-cased
    std::string error;

    bool Ok() const { return status >= 200 && status < 300; }
    std::optional<std::string> Header(const std::string &name) const;
};

HttpResponse HttpGet(uint16_t port, const std::string &path,
                     int timeoutMs = 2000);
HttpResponse HttpPost(uint16_t port, const std::string &path,
                      const std::string &body = "", int timeoutMs = 5000);

}  // namespace st
}  // namespace mooncake
