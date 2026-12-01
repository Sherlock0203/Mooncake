#pragma once

#include <filesystem>
#include <fstream>
#include <string>

namespace mooncake::st {

class TestFailpoint {
   public:
    TestFailpoint(const std::filesystem::path& directory, const std::string& name)
        : arm_(directory / (name + ".arm")),
          hit_(directory / (name + ".hit")),
          release_(directory / (name + ".release")) {}

    TestFailpoint(const TestFailpoint&) = delete;
    TestFailpoint& operator=(const TestFailpoint&) = delete;
    ~TestFailpoint() {
        std::error_code ignored;
        std::filesystem::remove(arm_, ignored);
        if (std::filesystem::exists(hit_, ignored)) {
            (void)Release();
        }
    }

    bool Arm() const {
        std::error_code error;
        std::filesystem::create_directories(arm_.parent_path(), error);
        return !error && std::ofstream(arm_).good();
    }
    bool Hit() const { return std::filesystem::is_regular_file(hit_); }
    bool Release() const { return std::ofstream(release_).good(); }

   private:
    std::filesystem::path arm_;
    std::filesystem::path hit_;
    std::filesystem::path release_;
};

}  // namespace mooncake::st
