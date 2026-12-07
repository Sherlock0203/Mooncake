#include "cvm/cvm_keys.h"
#include "etcd_helper.h"
#include "ssd_register_client.h"

#include <atomic>
#include <csignal>
#include <chrono>
#include <cstdlib>
#include <iostream>
#include <string>
#include <thread>

namespace {

volatile std::sig_atomic_t stopping = 0;

void Stop(int) { stopping = 1; }

void Pause() {
    for (int i = 0; i < 30 && !stopping; ++i)
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
}

}  // namespace

int main(int argc, char* argv[]) {
    if (argc != 9 && argc != 10) {
        std::cerr << "Usage: " << argv[0]
                  << " <nqn> <nsid> <traddr> <trsvcid> <trtype>"
                     " <master_addr> <etcd_endpoints> <cluster_namespace>"
                     " [size_bytes]\n";
        return 1;
    }
    std::signal(SIGINT, Stop);
    std::signal(SIGTERM, Stop);
    try {
        const std::string nqn = argv[1], traddr = argv[3], trtype = argv[5];
        const size_t nsid = std::stoull(argv[2]);
        const size_t trsvcid = std::stoull(argv[4]);
        const std::string master_addr = argv[6], etcd_endpoints = argv[7];
        const std::string cluster_namespace = argv[8];
        const size_t size = argc == 10 ? std::stoull(argv[9]) : 0;
        const auto endpoint = mooncake::BuildNoFTeEndpoint(
            nqn, nsid, traddr, trsvcid, trtype);
        if (endpoint.empty() || cluster_namespace.empty() ||
            etcd_endpoints.empty()) return 1;
        const auto key = mooncake::cvm::StoreRegistrationKey(
            cluster_namespace, endpoint);
        if (mooncake::EtcdHelper::ConnectToEtcdStoreClient(etcd_endpoints) !=
            mooncake::ErrorCode::OK) return 1;

        mooncake::NoFRegisterClient client;
        mooncake::EtcdLeaseId lease = 0;
        std::string incarnation;
        bool mounted = false;
        std::atomic<bool> renew_running{false};
        std::atomic<bool> lease_lost{false};
        std::atomic<bool> lease_conflict{false};
        std::thread renew_thread;
        const auto stop_renewal = [&] {
            renew_running = false;
            if (renew_thread.joinable()) renew_thread.join();
        };
        while (!stopping) {
            if (lease == 0) {
                mooncake::EtcdLeaseId replacement = 0;
                if (mooncake::EtcdHelper::GrantLease(10, replacement) !=
                    mooncake::ErrorCode::OK) {
                    Pause();
                    continue;
                }
                const auto next_incarnation =
                    mooncake::UuidToString(mooncake::generate_uuid());
                mooncake::EtcdRevisionId revision = 0;
                const auto created = mooncake::EtcdHelper::CreateWithLease(
                    key.data(), key.size(), next_incarnation.data(),
                    next_incarnation.size(), replacement, revision);
                if (created != mooncake::ErrorCode::OK) {
                    (void)mooncake::EtcdHelper::RevokeLease(replacement);
                    if (created == mooncake::ErrorCode::ETCD_TRANSACTION_FAIL) {
                        std::cerr << "Another Store owns endpoint: " << key
                                  << '\n';
                        return 1;
                    }
                    std::cerr << "Store registration unavailable: " << key
                              << '\n';
                    Pause();
                    continue;
                }
                lease = replacement;
                incarnation = next_incarnation;
                lease_lost = false;
                lease_conflict = false;
                renew_running = true;
                renew_thread = std::thread([&] {
                    while (renew_running.load()) {
                        for (int i = 0; i < 30 && renew_running.load(); ++i)
                            std::this_thread::sleep_for(
                                std::chrono::milliseconds(100));
                        if (!renew_running.load()) break;
                        if (mooncake::EtcdHelper::KeepAliveOnce(lease, 1000) ==
                            mooncake::ErrorCode::OK) continue;
                        std::string current;
                        mooncake::EtcdRevisionId read_revision = 0;
                        const auto read = mooncake::EtcdHelper::Get(
                            key.data(), key.size(), current, read_revision);
                        if (read == mooncake::ErrorCode::ETCD_KEY_NOT_EXIST ||
                            (read == mooncake::ErrorCode::OK &&
                             current != incarnation)) {
                            lease_conflict = read == mooncake::ErrorCode::OK;
                            lease_lost = true;
                            break;
                        }
                        // An unavailable read or unchanged key may be a
                        // transient keepalive error; retry this lease.
                    }
                });
                if (mounted) {
                    (void)client.set_unregister_by_endpoint(
                        nqn, nsid, traddr, trsvcid, trtype, master_addr);
                    mounted = false;
                }
                if (client.set_register(nqn, nsid, traddr, trsvcid, trtype,
                                        0, size, master_addr) !=
                    OPERATION_OK) {
                    stop_renewal();
                    (void)mooncake::EtcdHelper::RevokeLease(lease);
                    lease = 0;
                    Pause();
                    continue;
                }
                mounted = true;
                std::cout << "NoF Store registered: " << endpoint << '\n';
            }
            Pause();
            if (stopping) break;
            if (lease_lost.load()) {
                stop_renewal();
                if (lease_conflict.load()) {
                    std::cerr << "Another Store owns endpoint: " << endpoint
                              << '\n';
                    return 1;
                }
                lease = 0;
            }
        }
        stop_renewal();
        if (mounted)
            (void)client.set_unregister_by_endpoint(
                nqn, nsid, traddr, trsvcid, trtype, master_addr);
        if (lease != 0) (void)mooncake::EtcdHelper::RevokeLease(lease);
        return 0;
    } catch (const std::exception& e) {
        std::cerr << "Invalid NoF Store argument: " << e.what() << '\n';
        return 1;
    }
}
