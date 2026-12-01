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

#include <atomic>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <vector>

#include "cluster/http_client.h"
#include "cluster/subprocess.h"

namespace mooncake {
namespace st {

// Cluster shape requested by a fixture through SetClusterSetupOptions(); the
// cluster manager fills in ports / directories, like yuanrong's
// ExternalClusterOptions + ExternalClusterTest::SetDefaultOptions().
struct SubmasterClusterOptions {
    // Number of etcd members to launch (1 or 3).
    uint32_t numEtcd = 1;
    uint64_t etcdQuotaBytes = 1024ULL * 1024 * 1024;
    // Number of mooncake_master processes started with --ha_mode=submaster.
    uint32_t numMasters = 3;
    // --submaster_standby_copies (1 or 2).
    uint32_t standbyCopies = 1;
    // Compatibility flag passed through to the launcher.
    // 0 derives it from numMasters.
    uint32_t expectedSubmasterCount = 0;
    // Give every master its own MOONCAKE_HOST_ID so co-located processes are
    // treated as different hosts by the cross-host standby rule.
    bool assignDistinctHostIds = true;
    // Start etcd + masters from SetUp() and wait for the partition layout to
    // become stable. Cases that need node-by-node control clear this flag and
    // drive the cluster themselves (yuanrong liveness-check pattern).
    bool startClusterInSetUp = true;
    // Allocate a cvm_http_port per master (/partitions, /rebalance, ...).
    bool enableCvmHttp = true;
    // Extra gflags for every master, merged over the defaults.
    std::map<std::string, std::string> masterFlags;
    // Per-master gflags (index == master index), merged over masterFlags.
    std::vector<std::map<std::string, std::string>> masterFlagOverrides;
    // Restrict selected masters to one test-owned etcd member.
    std::map<uint32_t, uint32_t> masterEtcdMembers;
    // Per-master extra environment variables.
    std::vector<std::map<std::string, std::string>> masterEnvs;
    // Reuse an already running etcd instead of launching one. The instance
    // must be dedicated to the suite: clients auto-discover the only /cvm/*
    // namespace of the etcd they point at.
    std::string etcdEndpoints;
    // Seconds Start() may take to reach a stable, serving partition layout.
    int startupTimeoutSecs = 120;
    // Working directory of the cluster (logs, etcd data, master stores).
    // Defaults to GetTestCaseDataDir().
    std::string rootDir;
};

// One mooncake_master of the cluster.
struct MasterNode {
    uint32_t index = 0;
    int rpcPort = 0;
    int metricsPort = 0;  // admin server: /health, /metrics
    int cvmHttpPort = 0;  // CVM controller: /partitions, /reshard, ...
    std::string id;      // master_id == local_hostname == "127.0.0.1:<rpcPort>"
    std::string hostId;  // MOONCAKE_HOST_ID, empty when not forced
    std::string logFile;
    std::unique_ptr<Subprocess> proc;
    bool expectedRunning =
        false;  // excludes unstarted and fault-injected nodes
};

// Parsed body of the admin /health endpoint.
struct AdminHealth {
    std::string status;
    std::string role;     // "leader" / "standby"
    std::string haState;  // "starting" / "standby" / "serving" / ...
    bool serviceReady = false;
    bool parsed = false;
};

// Manages a real multi-process submaster cluster (etcd + N mooncake_master)
// for one test case. Every case owns its own etcd, ports, directories and
// /cvm/<namespace>, so cases never see each other's state.
class SubmasterCluster {
   public:
    explicit SubmasterCluster(SubmasterClusterOptions opts);
    ~SubmasterCluster();
    SubmasterCluster(const SubmasterCluster &) = delete;
    SubmasterCluster &operator=(const SubmasterCluster &) = delete;

    const SubmasterClusterOptions &options() const { return opts_; }
    const std::string &ns() const { return ns_; }
    const std::string &rootDir() const { return rootDir_; }
    const std::string &MasterBin() const { return masterBin_; }
    const std::string &EtcdBin() const { return etcdBin_; }
    // Human readable reason of the last failed cluster operation.
    std::string LastFailure() const;

    // Starts etcd and every master, then blocks until the 1024 partitions are
    // kStable and all primaries are serving (yuanrong: cluster_->Start()).
    bool Start();
    // Idempotent. SIGTERMs every node and escalates to SIGKILL after 15 s.
    bool Shutdown();

    // --- etcd
    // -----------------------------------------------------------------
    bool StartEtcd();
    void StopEtcd();  // SIGSTOP all members
    void ContEtcd();  // SIGCONT all members
    void KillEtcd();  // SIGKILL all members
    bool StopEtcdMember(uint32_t index);
    bool KillEtcdMember(uint32_t index);
    bool EtcdAlive();
    // Blocks until the etcd client ports accept connections.
    bool WaitEtcdAlive(int timeoutSecs);
    std::string EtcdEndpoints() const;

    // --- masters (yuanrong: StartWorker / KillWorker / StopWorker /
    // WaitNodeReady)
    bool StartMaster(uint32_t index);
    void KillMaster(uint32_t index);  // crash fault injection
    void StopMaster(uint32_t index);  // freeze (SIGSTOP)
    void ContMaster(uint32_t index);
    void TerminateMaster(uint32_t index);  // graceful
    bool RestartMaster(uint32_t index);    // kill + start on the same ports
    bool IsMasterAlive(uint32_t index);
    // Exit status of the master: exit code, 128 + signal, or std::nullopt
    // while it is still running (or when waited for less than waitMs).
    std::optional<int> MasterExitStatus(uint32_t index, int waitMs = 0);
    bool WaitMasterRegistered(uint32_t index, int timeoutSecs);
    bool WaitMasterServing(uint32_t index, int timeoutSecs);
    // Every started, non-terminated master has registered and settled as a
    // serving primary or standby.
    bool WaitAllMastersReady(int timeoutSecs);
    // All 1024 partitions exist in kStable and their primaries are serving.
    bool WaitPartitionsStable(int timeoutSecs);

    uint32_t MasterCount() const {
        return static_cast<uint32_t>(masters_.size());
    }
    const MasterNode &master(uint32_t index) const { return masters_[index]; }
    std::string MasterLog(uint32_t index) const;
    bool MasterLogContains(uint32_t index, const std::string &needle);
    AdminHealth AdminHealthOf(uint32_t index);
    HttpResponse AdminGet(uint32_t index, const std::string &path,
                          int timeoutMs = 2000);
    HttpResponse CvmGet(uint32_t index, const std::string &path);
    HttpResponse CvmPost(uint32_t index, const std::string &path,
                         const std::string &body = "");

    // --- generic helpers
    // ------------------------------------------------------ Polls fn every
    // sleepMs until it returns true or timeoutMs elapses.
    static bool WaitForExpectedResult(const std::function<bool()> &fn,
                                      int timeoutMs, int sleepMs = 200);
    static bool CheckPortListening(const std::string &ip, int port,
                                   int timeoutMs = 0);
    // Path of a node binary: explicit flag > environment variable > built-in
    // default.
    static std::string FindBinary(const std::string &flagValue,
                                  const char *envName, const char *builtIn);
    static std::string GenRandomString(size_t len);

   private:
    int ReservePort(const std::string &role);
    bool Fail(const std::string &message) const;
    bool IsRegistered(uint32_t index) const;
    std::vector<std::string> BuildMasterArgs(uint32_t index) const;
    std::map<std::string, std::string> BuildMasterEnv(uint32_t index) const;
    std::vector<std::string> BuildEtcdArgs(uint32_t index) const;

    SubmasterClusterOptions opts_;
    std::string ns_;
    std::string rootDir_;
    std::string masterBin_;
    std::string etcdBin_;
    std::vector<int> etcdClientPorts_;
    std::vector<int> etcdPeerPorts_;
    std::vector<std::unique_ptr<Subprocess>> etcd_;
    std::vector<MasterNode> masters_;
    std::atomic<bool> shutdown_{false};
    mutable std::mutex failureMutex_;
    mutable std::string lastFailure_;
};

}  // namespace st
}  // namespace mooncake
