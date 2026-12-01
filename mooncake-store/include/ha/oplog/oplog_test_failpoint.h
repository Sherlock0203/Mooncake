#pragma once

#include <string_view>

namespace mooncake {

class TestFailPoint {
   public:
    static bool Armed(std::string_view name);
    static bool Wait(std::string_view name);
};

}  // namespace mooncake
