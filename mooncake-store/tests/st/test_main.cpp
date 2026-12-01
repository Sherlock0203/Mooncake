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

// Shared main() of the ST binaries, the counterpart of yuanrong
// tests/st/test_main.cpp. Unknown flags are left for gtest to parse, so the
// suite flags are passed in front of the gtest ones, e.g.
//   submaster_failover_test --etcd_bin=/path/etcd --gtest_filter=*Warm*
#include <gflags/gflags.h>
#include <glog/logging.h>
#include <gtest/gtest.h>

#include <string>

DEFINE_string(master_bin, "",
              "Path of mooncake_master launched by the ST cluster. Falls back "
              "to MOONCAKE_MASTER_BIN and then "
              "to the binary of the build tree.");
DEFINE_string(etcd_bin, "",
              "Path of the etcd binary. Falls back to MOONCAKE_ETCD_BIN and "
              "then to $PATH.");

int main(int argc, char **argv) {
    google::InitGoogleLogging(argv[0]);
    // --gtest_* is not a gflags flag: leave it in argv instead of erroring.
    gflags::AllowCommandLineReparsing();
    gflags::ParseCommandLineFlags(&argc, &argv, /*remove_flags=*/true);
    testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}
