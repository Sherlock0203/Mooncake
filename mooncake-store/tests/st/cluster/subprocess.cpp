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

#include "cluster/subprocess.h"

#include <cerrno>
#include <chrono>
#include <csignal>
#include <cstring>
#include <cstdlib>
#include <fcntl.h>
#include <thread>

#include <spawn.h>
#include <sys/wait.h>
#include <unistd.h>

extern char **environ;

namespace mooncake {
namespace st {
namespace {
// posix_spawn() below resolves a bare name on PATH; mirror that here so that
// a wrong binary is reported before anything is spawned.
bool FindExecutable(const std::string &bin) {
    if (bin.find('/') != std::string::npos) {
        return access(bin.c_str(), X_OK) == 0;
    }
    const char *path = getenv("PATH");
    if (path == nullptr) {
        return false;
    }
    std::string dirs(path);
    size_t start = 0;
    while (start <= dirs.size()) {
        const auto end = dirs.find(':', start);
        std::string dir = dirs.substr(
            start, end == std::string::npos ? std::string::npos : end - start);
        if (dir.empty()) {
            dir = ".";
        }
        if (access((dir + "/" + bin).c_str(), X_OK) == 0) {
            return true;
        }
        if (end == std::string::npos) {
            break;
        }
        start = end + 1;
    }
    return false;
}

// Nothing in here runs between fork and exec: posix_spawn receives argv/envp
// as plain C arrays, which keeps it safe inside the multi-threaded test runner
// (coro_rpc pools, glog, the Go etcd wrapper).
std::vector<std::string> BuildEnv(
    const std::map<std::string, std::string> &overrides) {
    std::vector<std::string> env;
    for (char **e = environ; e != nullptr && *e != nullptr; ++e) {
        const std::string entry(*e);
        const auto eq = entry.find('=');
        const std::string name =
            eq == std::string::npos ? entry : entry.substr(0, eq);
        auto it = overrides.find(name);
        env.push_back(it != overrides.end() ? name + "=" + it->second : entry);
    }
    for (const auto &[name, value] : overrides) {
        if (getenv(name.c_str()) == nullptr) {
            env.push_back(name + "=" + value);
        }
    }
    return env;
}

int DecodeWaitStatus(int status) {
    if (WIFEXITED(status)) {
        return WEXITSTATUS(status);
    }
    if (WIFSIGNALED(status)) {
        return 128 + WTERMSIG(status);
    }
    return -1;
}
}  // namespace

Subprocess::Subprocess(Spec spec) : spec_(std::move(spec)) {}

Subprocess::~Subprocess() {
    // Never leak a cluster node: kill and reap whatever is still attached.
    if (IsAlive()) {
        Kill();
        WaitExit(2000);
    } else {
        Reap();
    }
}

bool Subprocess::Start(std::string &errMsg) {
    if (pid_ > 0 && !exitStatus_) {
        errMsg = "process " + std::to_string(pid_) + " is already running";
        return false;
    }
    exitStatus_.reset();
    if (spec_.bin.empty()) {
        errMsg = "binary path is empty";
        return false;
    }
    if (!FindExecutable(spec_.bin)) {
        errMsg = "binary is not executable: " + spec_.bin + " (" +
                 std::strerror(errno) + ")";
        return false;
    }

    int logFd = open(spec_.logFile.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (logFd < 0) {
        errMsg = "cannot open log file " + spec_.logFile + " (" +
                 std::strerror(errno) + ")";
        return false;
    }

    std::vector<std::string> argStore;
    argStore.push_back(spec_.bin);
    argStore.insert(argStore.end(), spec_.args.begin(), spec_.args.end());
    std::vector<char *> argv;
    for (auto &arg : argStore) {
        argv.push_back(arg.data());
    }
    argv.push_back(nullptr);

    std::vector<std::string> envStore = BuildEnv(spec_.env);
    std::vector<char *> envp;
    for (auto &entry : envStore) {
        envp.push_back(entry.data());
    }
    envp.push_back(nullptr);

    posix_spawn_file_actions_t actions;
    posix_spawn_file_actions_init(&actions);
    posix_spawn_file_actions_addopen(&actions, STDIN_FILENO, "/dev/null",
                                     O_RDONLY, 0);
    posix_spawn_file_actions_adddup2(&actions, logFd, STDOUT_FILENO);
    posix_spawn_file_actions_adddup2(&actions, logFd, STDERR_FILENO);
    posix_spawn_file_actions_addclose(&actions, logFd);

    posix_spawnattr_t attr;
    posix_spawnattr_init(&attr);
    // Own process group: signals aimed at a node never reach the test runner,
    // and group signals still cover helper processes spawned by a node.
    short flags = POSIX_SPAWN_SETPGROUP;
    sigset_t defaultMask;
    sigemptyset(&defaultMask);
    if (posix_spawnattr_setsigmask(&attr, &defaultMask) == 0) {
        flags |= POSIX_SPAWN_SETSIGMASK;
    }
    posix_spawnattr_setflags(&attr, flags);

    pid_t pid = -1;
    // posix_spawnp() resolves a bare name on PATH, like FindExecutable().
    const int rc = posix_spawnp(&pid, spec_.bin.c_str(), &actions, &attr,
                                argv.data(), envp.data());

    close(logFd);
    posix_spawnattr_destroy(&attr);
    posix_spawn_file_actions_destroy(&actions);
    if (rc != 0) {
        errMsg = "posix_spawn " + spec_.bin + " failed: " + std::strerror(rc);
        return false;
    }
    pid_ = pid;
    return true;
}

void Subprocess::Reap() {
    if (pid_ <= 0 || exitStatus_) {
        return;
    }
    int status = 0;
    const pid_t rc = waitpid(pid_, &status, WNOHANG);
    if (rc == pid_) {
        exitStatus_ = DecodeWaitStatus(status);
    }
}

bool Subprocess::IsAlive() {
    Reap();
    return pid_ > 0 && !exitStatus_;
}

void Subprocess::Terminate() {
    if (IsAlive()) {
        kill(pid_, SIGTERM);
    }
}

void Subprocess::Kill() {
    if (IsAlive()) {
        kill(pid_, SIGKILL);
    }
}

void Subprocess::Stop() {
    if (IsAlive()) {
        kill(pid_, SIGSTOP);
    }
}

void Subprocess::Cont() {
    // SIGCONT must also reach a node that is currently stopped (waitpid without
    // WUNTRACED reports nothing for it), hence the explicit pid/exitStatus
    // check.
    if (pid_ > 0 && !exitStatus_) {
        kill(pid_, SIGCONT);
    }
}

std::optional<int> Subprocess::WaitExit(int timeoutMs) {
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::milliseconds(timeoutMs);
    while (true) {
        Reap();
        if (exitStatus_) {
            return exitStatus_;
        }
        if (std::chrono::steady_clock::now() >= deadline) {
            return std::nullopt;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
}

std::optional<int> Subprocess::ExitStatus() {
    Reap();
    return exitStatus_;
}

}  // namespace st
}  // namespace mooncake
