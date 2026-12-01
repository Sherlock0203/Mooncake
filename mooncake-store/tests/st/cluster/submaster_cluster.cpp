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

#include "cluster/submaster_cluster.h"

#include <algorithm>
#include <chrono>
#include <csignal>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <random>
#include <set>
#include <sstream>
#include <system_error>
#include <thread>

#include <arpa/inet.h>
#include <gflags/gflags.h>
#include <glog/logging.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <json/json.h>

#include "cluster/test_port_allocator.h"
#include "cvm/cvm_types.h"
#include "cvm/etcd_view_store.h"
#include "etcd_helper.h"

DECLARE_string(master_bin);
DECLARE_string(etcd_bin);

#ifndef MOONCAKE_MASTER_BIN
#define MOONCAKE_MASTER_BIN "mooncake_master"
#endif

namespace fs = std::filesystem;

namespace mooncake {
namespace st {
namespace {
constexpr const char *kLoopback = "127.0.0.1";
constexpr int kTerminateGraceMs = 15000;

std::string JoinEndpoints(const std::vector<int> &ports) {
    std::string joined;
    for (const int port : ports) {
        if (!joined.empty()) {
            joined += ";";
        }
        joined += std::string(kLoopback) + ":" + std::to_string(port);
    }
    return joined;
}

std::string ReadWholeFile(const std::string &path) {
    std::ifstream in(path, std::ios::binary);
    if (!in) {
        return "";
    }
    std::ostringstream buffer;
    buffer << in.rdbuf();
    return buffer.str();
}

// Last lines of a node log, for failure diagnostics.
std::string TailOf(const std::string &content, size_t lines) {
    std::istringstream stream(content);
    std::vector<std::string> all;
    std::string line;
    while (std::getline(stream, line)) {
        all.push_back(line);
    }
    std::string tail;
    for (size_t i = all.size() > lines ? all.size() - lines : 0; i < all.size();
         ++i) {
        tail += all[i] + "\n";
    }
    return tail;
}
}  // namespace

std::string SubmasterCluster::GenRandomString(size_t len) {
    static std::mutex mutex;
    static std::mt19937 generator([] {
        std::random_device device;
        std::seed_seq seed{
            device(), device(), static_cast<unsigned>(getpid()),
            static_cast<unsigned>(
                std::chrono::steady_clock::now().time_since_epoch().count())};
        return std::mt19937(seed);
    }());
    static constexpr char kAlphabet[] = "abcdefghijklmnopqrstuvwxyz0123456789";
    std::lock_guard<std::mutex> guard(mutex);
    std::uniform_int_distribution<size_t> dist(0, sizeof(kAlphabet) - 2);
    std::string out;
    for (size_t i = 0; i < len; ++i) {
        out.push_back(kAlphabet[dist(generator)]);
    }
    return out;
}

std::string SubmasterCluster::FindBinary(const std::string &flagValue,
                                         const char *envName,
                                         const char *builtIn) {
    const auto executable = [](const std::string &path) {
        return !path.empty() && access(path.c_str(), X_OK) == 0;
    };
    if (executable(flagValue)) {
        return flagValue;
    }
    if (const char *fromEnv = getenv(envName);
        fromEnv != nullptr && executable(fromEnv)) {
        return fromEnv;
    }
    if (executable(builtIn)) {
        return builtIn;
    }
    const std::string name(builtIn);
    if (name.find('/') == std::string::npos) {
        // Bare name: resolve it against PATH, like a shell would.
        const char *path = getenv("PATH");
        std::string search = path != nullptr
                                 ? path
                                 : std::string("/usr/local/bin:/usr/bin:/bin");
        std::stringstream stream(search);
        std::string dir;
        while (std::getline(stream, dir, ':')) {
            if (dir.empty()) {
                dir = ".";
            }
            const std::string candidate = dir + "/" + name;
            if (executable(candidate)) {
                return candidate;
            }
        }
    }
    return builtIn;
}

bool SubmasterCluster::CheckPortListening(const std::string &ip, int port,
                                          int timeoutMs) {
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::milliseconds(timeoutMs);
    while (true) {
        int fd = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
        if (fd >= 0) {
            sockaddr_in addr{};
            addr.sin_family = AF_INET;
            addr.sin_port = htons(static_cast<uint16_t>(port));
            inet_pton(AF_INET, ip.c_str(), &addr.sin_addr);
            if (connect(fd, reinterpret_cast<sockaddr *>(&addr),
                        sizeof(addr)) == 0) {
                close(fd);
                return true;
            }
            close(fd);
        }
        if (std::chrono::steady_clock::now() >= deadline) {
            return false;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
}

bool SubmasterCluster::WaitForExpectedResult(const std::function<bool()> &fn,
                                             int timeoutMs, int sleepMs) {
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::milliseconds(timeoutMs);
    while (true) {
        if (fn()) {
            return true;
        }
        if (std::chrono::steady_clock::now() >= deadline) {
            return false;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(sleepMs));
    }
}

SubmasterCluster::SubmasterCluster(SubmasterClusterOptions opts)
    : opts_(std::move(opts)) {
    ns_ = "st_" + GenRandomString(8);
    rootDir_ = opts_.rootDir;
    masterBin_ = FindBinary(FLAGS_master_bin, "MOONCAKE_MASTER_BIN",
                            MOONCAKE_MASTER_BIN);
    etcdBin_ = FindBinary(FLAGS_etcd_bin, "MOONCAKE_ETCD_BIN", "etcd");

    if (opts_.etcdEndpoints.empty()) {
        for (uint32_t i = 0; i < opts_.numEtcd; ++i) {
            etcdClientPorts_.push_back(
                ReservePort("etcd_client_" + std::to_string(i)));
            etcdPeerPorts_.push_back(
                ReservePort("etcd_peer_" + std::to_string(i)));
        }
    }
    for (uint32_t i = 0; i < opts_.numMasters; ++i) {
        MasterNode node;
        node.index = i;
        node.rpcPort = ReservePort("master_rpc_" + std::to_string(i));
        node.metricsPort = ReservePort("master_metrics_" + std::to_string(i));
        node.cvmHttpPort =
            opts_.enableCvmHttp
                ? ReservePort("master_cvm_http_" + std::to_string(i))
                : 0;
        node.id = std::string(kLoopback) + ":" + std::to_string(node.rpcPort);
        node.hostId =
            opts_.assignDistinctHostIds ? "st-host-" + std::to_string(i) : "";
        node.logFile = rootDir_ + "/logs/master" + std::to_string(i) + ".log";
        masters_.push_back(std::move(node));
    }
}

SubmasterCluster::~SubmasterCluster() { Shutdown(); }

int SubmasterCluster::ReservePort(const std::string &role) {
    const int port = TestPortAllocator::Instance().Reserve(role);
    if (port < 0) {
        Fail("cannot reserve a free port for " + role);
    }
    return port;
}

bool SubmasterCluster::Fail(const std::string &message) const {
    LOG(ERROR) << "SubmasterCluster failure: " << message;
    std::lock_guard<std::mutex> guard(failureMutex_);
    lastFailure_ = message;
    return false;
}

std::string SubmasterCluster::LastFailure() const {
    std::lock_guard<std::mutex> guard(failureMutex_);
    return lastFailure_;
}

std::string SubmasterCluster::EtcdEndpoints() const {
    if (!opts_.etcdEndpoints.empty()) {
        return opts_.etcdEndpoints;
    }
    return JoinEndpoints(etcdClientPorts_);
}

bool SubmasterCluster::Start() {
    if (!StartEtcd()) {
        return false;
    }
    for (uint32_t i = 0; i < masters_.size(); ++i) {
        if (!StartMaster(i)) {
            return false;
        }
    }
    if (!WaitAllMastersReady(opts_.startupTimeoutSecs)) {
        return false;
    }
    return WaitPartitionsStable(opts_.startupTimeoutSecs);
}

bool SubmasterCluster::Shutdown() {
    if (shutdown_.exchange(true)) {
        return true;
    }
    // Resume any paused process after SIGTERM so failed fault cases can tear
    // down without waiting for the SIGKILL grace period.
    for (auto &node : masters_) {
        if (node.proc) {
            node.proc->Terminate();
            node.proc->Cont();
        }
    }
    for (auto &member : etcd_) {
        if (member) {
            member->Terminate();
            member->Cont();
        }
    }
    for (auto &node : masters_) {
        if (node.proc) {
            if (!node.proc->WaitExit(kTerminateGraceMs)) {
                LOG(WARNING) << "master " << node.index
                             << " ignored SIGTERM, sending SIGKILL";
                node.proc->Kill();
                node.proc->WaitExit(5000);
            }
        }
    }
    for (auto &member : etcd_) {
        if (member) {
            if (!member->WaitExit(kTerminateGraceMs)) {
                member->Kill();
                member->WaitExit(5000);
            }
        }
    }
    return true;
}

std::vector<std::string> SubmasterCluster::BuildEtcdArgs(uint32_t index) const {
    const std::string name = "st_etcd_" + std::to_string(index);
    const std::string clientUrl = "http://" + std::string(kLoopback) + ":" +
                                  std::to_string(etcdClientPorts_[index]);
    const std::string peerUrl = "http://" + std::string(kLoopback) + ":" +
                                std::to_string(etcdPeerPorts_[index]);
    std::string initialCluster;
    for (size_t i = 0; i < etcdPeerPorts_.size(); ++i) {
        if (i > 0) {
            initialCluster += ",";
        }
        initialCluster += "st_etcd_" + std::to_string(i) + "=http://" +
                          std::string(kLoopback) + ":" +
                          std::to_string(etcdPeerPorts_[i]);
    }
    return {"--name",
            name,
            "--data-dir",
            rootDir_ + "/etcd" + std::to_string(index),
            "--listen-client-urls",
            clientUrl,
            "--advertise-client-urls",
            clientUrl,
            "--listen-peer-urls",
            peerUrl,
            "--initial-advertise-peer-urls",
            peerUrl,
            "--initial-cluster",
            initialCluster,
            "--initial-cluster-state",
            "new",
            "--initial-cluster-token",
            ns_,
            "--quota-backend-bytes",
            std::to_string(opts_.etcdQuotaBytes)};
}

bool SubmasterCluster::StartEtcd() {
    if (!opts_.etcdEndpoints.empty()) {
        const ErrorCode err =
            EtcdHelper::ResetEtcdStoreClient(opts_.etcdEndpoints);
        if (err != ErrorCode::OK) {
            return Fail("cannot connect the test process to etcd " +
                        opts_.etcdEndpoints);
        }
        return true;
    }
    if (!etcd_.empty()) {
        return true;
    }
    if (access(etcdBin_.c_str(), X_OK) != 0) {
        return Fail("etcd binary not found: " + etcdBin_ +
                    " (use --etcd_bin or MOONCAKE_ETCD_BIN)");
    }
    std::error_code ec;
    fs::create_directories(rootDir_ + "/logs", ec);
    for (uint32_t i = 0; i < opts_.numEtcd; ++i) {
        fs::create_directories(rootDir_ + "/etcd" + std::to_string(i), ec);
        Subprocess::Spec spec{
            etcdBin_,
            BuildEtcdArgs(i),
            {},
            rootDir_ + "/logs/etcd" + std::to_string(i) + ".log"};
        auto member = std::make_unique<Subprocess>(std::move(spec));
        std::string err;
        if (!member->Start(err)) {
            return Fail("cannot start etcd member " + std::to_string(i) + ": " +
                        err);
        }
        etcd_.push_back(std::move(member));
    }
    if (!WaitEtcdAlive(30)) {
        return Fail("etcd did not start listening on " + EtcdEndpoints());
    }
    const ErrorCode err = EtcdHelper::ResetEtcdStoreClient(EtcdEndpoints());
    if (err != ErrorCode::OK) {
        return Fail("cannot connect the test process to etcd " +
                    EtcdEndpoints());
    }
    return true;
}

void SubmasterCluster::StopEtcd() {
    for (auto &member : etcd_) {
        if (member) {
            member->Stop();
        }
    }
}

void SubmasterCluster::ContEtcd() {
    for (auto &member : etcd_) {
        if (member) {
            member->Cont();
        }
    }
}

void SubmasterCluster::KillEtcd() {
    for (auto &member : etcd_) {
        if (member) {
            member->Kill();
        }
    }
}

bool SubmasterCluster::StopEtcdMember(uint32_t index) {
    if (index >= etcd_.size() || !etcd_[index]->IsAlive()) {
        return Fail("cannot pause etcd member " + std::to_string(index));
    }
    etcd_[index]->Stop();
    return true;
}

bool SubmasterCluster::KillEtcdMember(uint32_t index) {
    if (index >= etcd_.size() || !etcd_[index]->IsAlive()) {
        return Fail("cannot kill etcd member " + std::to_string(index));
    }
    etcd_[index]->Kill();
    return etcd_[index]->WaitExit(5000) == 128 + SIGKILL ||
           Fail("etcd member " + std::to_string(index) +
                " did not exit via SIGKILL");
}

bool SubmasterCluster::EtcdAlive() {
    if (!opts_.etcdEndpoints.empty()) {
        return true;  // externally managed
    }
    for (const int port : etcdClientPorts_) {
        if (!CheckPortListening(kLoopback, port, 0)) {
            return false;
        }
    }
    return true;
}

bool SubmasterCluster::WaitEtcdAlive(int timeoutSecs) {
    return WaitForExpectedResult([this] { return EtcdAlive(); },
                                 timeoutSecs * 1000, 200);
}

std::map<std::string, std::string> SubmasterCluster::BuildMasterEnv(
    uint32_t index) const {
    std::map<std::string, std::string> env;
    if (!masters_[index].hostId.empty()) {
        env["MOONCAKE_HOST_ID"] = masters_[index].hostId;
    }
    if (index < opts_.masterEnvs.size()) {
        for (const auto &[name, value] : opts_.masterEnvs[index]) {
            env[name] = value;
        }
    }
    return env;
}

std::vector<std::string> SubmasterCluster::BuildMasterArgs(
    uint32_t index) const {
    const MasterNode &node = masters_[index];
    // Defaults first; a fixture may override any of them, which is how the
    // startup-validation cases launch deliberately invalid masters.
    std::map<std::string, std::string> flags{
        {"rpc_address", kLoopback},
        {"rpc_port", std::to_string(node.rpcPort)},
        {"enable_ha", "true"},
        {"ha_backend_type", "etcd"},
        {"etcd_endpoints", EtcdEndpoints()},
        {"ha_mode", "submaster"},
        {"cluster_id", ns_},
        {"enable_oplog", "true"},
        {"expected_submaster_count",
         std::to_string(opts_.expectedSubmasterCount != 0
                            ? opts_.expectedSubmasterCount
                            : opts_.numMasters)},
        {"submaster_standby_copies", std::to_string(opts_.standbyCopies)},
        {"metrics_port", std::to_string(node.metricsPort)},
        {"cvm_http_port", std::to_string(node.cvmHttpPort)},
        {"root_fs_dir",
         rootDir_ + "/master" + std::to_string(index) + "/store"},
    };
    if (const auto member = opts_.masterEtcdMembers.find(index);
        member != opts_.masterEtcdMembers.end()) {
        flags["etcd_endpoints"] =
            std::string(kLoopback) + ":" +
            std::to_string(etcdClientPorts_.at(member->second));
    }
    for (const auto &[name, value] : opts_.masterFlags) {
        flags[name] = value;
    }
    if (index < opts_.masterFlagOverrides.size()) {
        for (const auto &[name, value] : opts_.masterFlagOverrides[index]) {
            flags[name] = value;
        }
    }
    std::vector<std::string> args;
    for (const auto &[name, value] : flags) {
        args.push_back("--" + name + "=" + value);
    }
    return args;
}

bool SubmasterCluster::StartMaster(uint32_t index) {
    MasterNode &node = masters_[index];
    if (node.proc && node.proc->IsAlive()) {
        return Fail("master " + std::to_string(index) + " is already running");
    }
    if (access(masterBin_.c_str(), X_OK) != 0) {
        return Fail("mooncake_master binary not found: " + masterBin_ +
                    " (use --master_bin or MOONCAKE_MASTER_BIN)");
    }
    std::error_code ec;
    fs::create_directories(
        rootDir_ + "/master" + std::to_string(index) + "/store", ec);
    fs::create_directories(rootDir_ + "/logs", ec);
    Subprocess::Spec spec{masterBin_, BuildMasterArgs(index),
                          BuildMasterEnv(index), node.logFile};
    auto proc = std::make_unique<Subprocess>(std::move(spec));
    std::string err;
    if (!proc->Start(err)) {
        return Fail("cannot start master " + std::to_string(index) + ": " +
                    err);
    }
    node.proc = std::move(proc);
    node.expectedRunning = true;
    return true;
}

void SubmasterCluster::KillMaster(uint32_t index) {
    auto& node = masters_[index];
    node.expectedRunning = false;
    if (node.proc) {
        node.proc->Kill();
    }
}

void SubmasterCluster::StopMaster(uint32_t index) {
    if (masters_[index].proc) {
        masters_[index].proc->Stop();
    }
}

void SubmasterCluster::ContMaster(uint32_t index) {
    if (masters_[index].proc) {
        masters_[index].proc->Cont();
    }
}

void SubmasterCluster::TerminateMaster(uint32_t index) {
    auto& node = masters_[index];
    node.expectedRunning = false;
    if (node.proc) {
        node.proc->Terminate();
    }
}

bool SubmasterCluster::RestartMaster(uint32_t index) {
    MasterNode &node = masters_[index];
    if (node.proc) {
        node.proc->Kill();
        node.proc->WaitExit(10000);
    }
    return StartMaster(index);
}

bool SubmasterCluster::IsMasterAlive(uint32_t index) {
    const auto &proc = masters_[index].proc;
    return proc && proc->IsAlive();
}

std::optional<int> SubmasterCluster::MasterExitStatus(uint32_t index,
                                                      int waitMs) {
    auto &proc = masters_[index].proc;
    if (!proc) {
        return std::nullopt;
    }
    return waitMs > 0 ? proc->WaitExit(waitMs) : proc->ExitStatus();
}

std::string SubmasterCluster::MasterLog(uint32_t index) const {
    return ReadWholeFile(masters_[index].logFile);
}

bool SubmasterCluster::MasterLogContains(uint32_t index,
                                         const std::string &needle) {
    return MasterLog(index).find(needle) != std::string::npos;
}

AdminHealth SubmasterCluster::AdminHealthOf(uint32_t index) {
    AdminHealth health;
    const HttpResponse resp = AdminGet(index, "/health");
    if (!resp.Ok()) {
        return health;
    }
    Json::Value root;
    Json::CharReaderBuilder builder;
    std::istringstream stream(resp.body);
    std::string errors;
    if (!Json::parseFromStream(builder, stream, &root, &errors) ||
        !root.isObject()) {
        return health;
    }
    health.parsed = true;
    health.status = root.get("status", "").asString();
    health.role = root.get("role", "").asString();
    health.haState = root.get("ha_state", "").asString();
    health.serviceReady = root.get("service_ready", false).asBool();
    return health;
}

HttpResponse SubmasterCluster::AdminGet(uint32_t index, const std::string &path,
                                        int timeoutMs) {
    return HttpGet(static_cast<uint16_t>(masters_[index].metricsPort), path,
                   timeoutMs);
}

HttpResponse SubmasterCluster::CvmGet(uint32_t index, const std::string &path) {
    return HttpGet(static_cast<uint16_t>(masters_[index].cvmHttpPort), path,
                   5000);
}

HttpResponse SubmasterCluster::CvmPost(uint32_t index, const std::string &path,
                                       const std::string &body) {
    return HttpPost(static_cast<uint16_t>(masters_[index].cvmHttpPort), path,
                    body, 10000);
}

bool SubmasterCluster::IsRegistered(uint32_t index) const {
    std::vector<cvm::MasterRegistration> masters;
    ViewVersionId version = 0;
    if (cvm::EtcdViewStore::LoadAllMasters(ns_, masters, version) !=
        ErrorCode::OK) {
        return false;
    }
    const std::string &id = masters_[index].id;
    return std::any_of(masters.begin(), masters.end(), [&](const auto &master) {
        return master.master_id == id;
    });
}

bool SubmasterCluster::WaitMasterRegistered(uint32_t index, int timeoutSecs) {
    return WaitForExpectedResult([&] { return IsRegistered(index); },
                                 timeoutSecs * 1000, 500);
}

bool SubmasterCluster::WaitMasterServing(uint32_t index, int timeoutSecs) {
    return WaitForExpectedResult(
        [&] { return AdminHealthOf(index).serviceReady; }, timeoutSecs * 1000,
        500);
}

bool SubmasterCluster::WaitAllMastersReady(int timeoutSecs) {
    const auto deadline = std::chrono::steady_clock::now() +
                          std::chrono::milliseconds(timeoutSecs * 1000);
    const auto remainingMs = [&] {
        return std::chrono::duration_cast<std::chrono::milliseconds>(
                   deadline - std::chrono::steady_clock::now())
            .count();
    };
    for (uint32_t i = 0; i < masters_.size(); ++i) {
        if (!masters_[i].expectedRunning) {
            continue;
        }
        // Stop waiting as soon as a node dies (for example a master that
        // rejected its configuration), instead of burning the whole timeout.
        const bool registered =
            WaitForExpectedResult(
                [&] { return IsRegistered(i) || !IsMasterAlive(i); },
                static_cast<int>(remainingMs()), 500) &&
            IsMasterAlive(i);
        if (!registered) {
            return Fail("master " + std::to_string(i) +
                        " did not register in etcd\n" +
                        TailOf(MasterLog(i), 20));
        }
        // A pure standby never opens its RPC port, so readiness means "settled
        // in a CVM role" rather than "serving".
        const bool settled =
            WaitForExpectedResult(
                [&] {
                    const AdminHealth health = AdminHealthOf(i);
                    return (health.parsed && health.haState != "starting" &&
                            (health.serviceReady ||
                             health.role == "standby")) ||
                           !IsMasterAlive(i);
                },
                static_cast<int>(remainingMs()), 500) &&
            IsMasterAlive(i);
        if (!settled) {
            return Fail("master " + std::to_string(i) +
                        " did not settle in a CVM role\n" +
                        TailOf(MasterLog(i), 20));
        }
    }
    return true;
}

bool SubmasterCluster::WaitPartitionsStable(int timeoutSecs) {
    // Surface unexpected exits immediately. A deliberately stopped primary
    // must be replaced in the layout before the remaining cluster is ready.
    std::string death;
    const bool stable = WaitForExpectedResult(
        [&] {
            for (uint32_t i = 0; i < masters_.size(); ++i) {
                if (masters_[i].expectedRunning && !IsMasterAlive(i)) {
                    const auto status = MasterExitStatus(i, 0);
                    death = "master " + std::to_string(i) + " exited (status " +
                            (status ? std::to_string(*status) : "unknown") +
                            ") while the partition layout was converging";
                    return true;  // stop waiting; reported below
                }
            }
            std::vector<cvm::PartitionAssign> assigns;
            ViewVersionId version = 0;
            if (cvm::EtcdViewStore::LoadAllPartitionAssigns(
                    ns_, assigns, version) != ErrorCode::OK) {
                return false;
            }
            if (assigns.size() != cvm::kPartitionCount) {
                return false;
            }
            std::set<std::string> primaries;
            for (const auto &assign : assigns) {
                if (assign.state !=
                    static_cast<int32_t>(cvm::PartitionState::kStable)) {
                    return false;
                }
                primaries.insert(assign.primary_id);
            }
            cvm::RouteTable table;
            std::string raw;
            if (cvm::EtcdViewStore::LoadRouteTable(ns_, table, raw) !=
                    ErrorCode::OK ||
                table.entries.size() != cvm::kPartitionCount) {
                return false;
            }
            for (const auto& assign : assigns) {
                if (assign.partition_id >= table.entries.size()) {
                    return false;
                }
                const auto& route = table.entries[assign.partition_id];
                if (route.partition_id != assign.partition_id ||
                    route.owner_id != assign.primary_id ||
                    route.epoch != assign.epoch ||
                    route.state != assign.state) {
                    return false;
                }
            }
            for (const auto &node : masters_) {
                if (primaries.erase(node.id) != 0 &&
                    (!node.expectedRunning ||
                     !AdminHealthOf(node.index).serviceReady)) {
                    return false;
                }
            }
            return primaries.empty();
        },
        timeoutSecs * 1000, 500);
    if (!death.empty()) {
        return Fail(death);
    }
    return stable || Fail("partitions did not become stable within " +
                          std::to_string(timeoutSecs) + "s");
}

}  // namespace st
}  // namespace mooncake
