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

#include <map>
#include <mutex>
#include <string>

namespace mooncake {
namespace st {

// Hands out one free TCP port per cluster role so co-located etcd / master
// processes never collide (mirror of yuanrong
// tests/st/cluster/test_port_allocator.h).
//
// Ports are probed with bind(127.0.0.1:0) and remembered until ReleaseAll(),
// so a port is never handed out twice inside the same test case.
class TestPortAllocator {
   public:
    static TestPortAllocator &Instance();

    // Returns a free port, or -1 when no port could be probed.
    int Reserve(const std::string &role);
    void ReleaseAll();

   private:
    TestPortAllocator() = default;

    std::mutex mutex_;
    std::map<int, std::string> leased_;
};

}  // namespace st
}  // namespace mooncake
