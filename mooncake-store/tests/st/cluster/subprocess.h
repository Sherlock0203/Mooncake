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
#include <optional>
#include <string>
#include <vector>

#include <sys/types.h>

namespace mooncake {
namespace st {

// One external cluster node (etcd or mooncake_master).
//
// Mirrors yuanrong-datasystem tests/st/cluster/subprocess.h: argv and the
// environment are fully materialised before spawning so the child only
// exec()s, and stdout/stderr are appended to a per-node log file which the
// cases grep for diagnostics.
class Subprocess {
   public:
    struct Spec {
        std::string bin;
        std::vector<std::string> args;  // passed verbatim after argv[0]
        std::map<std::string, std::string>
            env;              // merged over the parent environment
        std::string logFile;  // created/truncated on Start()
    };

    explicit Subprocess(Spec spec);
    ~Subprocess();
    Subprocess(const Subprocess &) = delete;
    Subprocess &operator=(const Subprocess &) = delete;

    // Returns false (and fills errMsg) when the process cannot be spawned.
    bool Start(std::string &errMsg);
    bool IsAlive();
    pid_t Pid() const { return pid_; }
    const std::string &LogFile() const { return spec_.logFile; }

    void Terminate();  // SIGTERM: graceful shutdown
    void Kill();       // SIGKILL: crash fault injection
    void Stop();       // SIGSTOP: freeze the node in place
    void Cont();       // SIGCONT: resume a frozen node

    // Waits for the process to exit. Returns the wait status: exit code, or
    // 128 + signal number when killed by a signal. std::nullopt on timeout.
    std::optional<int> WaitExit(int timeoutMs);
    std::optional<int> ExitStatus();

   private:
    void Reap();

    Spec spec_;
    pid_t pid_{-1};
    std::optional<int> exitStatus_;
};

}  // namespace st
}  // namespace mooncake
