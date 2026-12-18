#include "ha/submaster_watchdog.h"

#include <arpa/inet.h>
#include <fcntl.h>
#include <openssl/sha.h>
#include <poll.h>
#include <sys/file.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/un.h>
#include <unistd.h>

#include <cerrno>
#include <charconv>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <mutex>
#include <string_view>

#include <json/json.h>

#include "cvm/cvm_keys.h"
#include "etcd_helper.h"

namespace mooncake::watchdog {
namespace {

using Clock = std::chrono::steady_clock;
constexpr uint32_t kMaxFrame = 4096;

struct ProbeState {
    std::atomic<uint64_t> cvm{0};
    std::atomic<uint64_t> replay{0};
    std::atomic<int64_t> registration{0};
    std::atomic<uint64_t> generation{0};
    std::atomic<bool> leader{false};
    std::atomic<bool> etcd_reachable{false};
    std::atomic<bool> enabled{false};
    std::mutex mutex;
    std::function<void()> submit;
    std::shared_ptr<WorkProgress> business;
};

ProbeState& State() {
    static ProbeState state;
    return state;
}

std::string Encode(const Json::Value& value) {
    Json::StreamWriterBuilder writer;
    writer["indentation"] = "";
    return Json::writeString(writer, value);
}

bool Decode(std::string_view input, Json::Value& value) {
    Json::CharReaderBuilder builder;
    builder["collectComments"] = false;
    builder["failIfExtra"] = true;
    auto reader = std::unique_ptr<Json::CharReader>(builder.newCharReader());
    return reader->parse(input.data(), input.data() + input.size(), &value,
                         nullptr) &&
           value.isObject();
}

bool Transfer(int fd, char* data, size_t size, bool write,
              Clock::time_point deadline) {
    while (size != 0) {
        const auto left = std::chrono::ceil<std::chrono::milliseconds>(
            deadline - Clock::now());
        if (left.count() <= 0) return false;
        pollfd event{fd, static_cast<short>(write ? POLLOUT : POLLIN), 0};
        const int result = poll(&event, 1, static_cast<int>(left.count()));
        if (result < 0 && errno == EINTR) continue;
        if (result <= 0) return false;
        const auto transferred = write ? send(fd, data, size, MSG_NOSIGNAL)
                                       : recv(fd, data, size, 0);
        if (transferred < 0 &&
            (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK))
            continue;
        if (transferred <= 0) return false;
        data += transferred;
        size -= transferred;
    }
    return true;
}

void HandleProbe(int fd) {
    ucred peer{};
    socklen_t peer_size = sizeof(peer);
    if (getsockopt(fd, SOL_SOCKET, SO_PEERCRED, &peer, &peer_size) != 0 ||
        peer.uid != geteuid())
        return;
    const auto deadline = Clock::now() + std::chrono::milliseconds(250);
    uint32_t size = 0;
    if (!Transfer(fd, reinterpret_cast<char*>(&size), sizeof(size), false,
                  deadline))
        return;
    size = ntohl(size);
    if (size == 0 || size > kMaxFrame) return;
    std::string payload(size, '\0');
    Json::Value request;
    if (!Transfer(fd, payload.data(), size, false, deadline) ||
        !Decode(payload, request) || !request["version"].isInt() ||
        request["version"].asInt() != 1 ||
        !request["nonce"].isString() ||
        request["nonce"].asString().size() > 64)
        return;

    auto& state = State();
    Json::Value reply;
    reply["version"] = 1;
    reply["nonce"] = request["nonce"];
    reply["pid"] = getpid();
    reply["registration"] = Json::Int64(state.registration.load());
    reply["generation"] = Json::UInt64(state.generation.load());
    reply["cvm"] = Json::UInt64(state.cvm.load());
    reply["replay"] = Json::UInt64(state.replay.load());
    reply["leader"] = state.leader.load();
    reply["etcd_reachable"] = state.etcd_reachable.load();
    {
        std::lock_guard lock(state.mutex);
        reply["business_expected"] = static_cast<bool>(state.business);
        if (state.business) {
            if (!state.business->probe_pending.exchange(true)) state.submit();
            reply["business"] = Json::UInt64(state.business->probe.load());
            reply["completed"] = Json::UInt64(state.business->completed.load());
            reply["running"] = Json::UInt64(state.business->running.load());
        }
    }
    payload = Encode(reply);
    size = htonl(static_cast<uint32_t>(payload.size()));
    if (Transfer(fd, reinterpret_cast<char*>(&size), sizeof(size), true,
                 deadline)) {
        (void)Transfer(fd, payload.data(), payload.size(), true, deadline);
    }
}

std::string TokenDigest(std::string_view token) {
    unsigned char digest[SHA256_DIGEST_LENGTH];
    SHA256(reinterpret_cast<const unsigned char*>(token.data()), token.size(),
           digest);
    std::string result;
    constexpr std::string_view hex = "0123456789abcdef";
    for (unsigned char ch : digest) {
        result += hex[ch >> 4];
        result += hex[ch & 15];
    }
    return result;
}

}  // namespace

bool HealthSocket::Start() {
    const char* path = std::getenv("MOONCAKE_SUBMASTER_HEALTH_SOCKET");
    if (!path || !*path) return true;
    if (const char* inherited = std::getenv("MOONCAKE_SUBMASTER_MASTER_LOCK_FD")) {
        int fd = -1;
        const std::string_view value(inherited);
        const auto [end, error] = std::from_chars(value.data(),
                                                  value.data() + value.size(), fd);
        if (error != std::errc{} || end != value.data() + value.size() ||
            fd < 3 || fcntl(fd, F_SETFD, FD_CLOEXEC) != 0)
            return false;
    }
    sockaddr_un address{};
    if (strlen(path) >= sizeof(address.sun_path)) return false;
    std::string lock_path = std::string(path) + ".lock";
    lock_ = open(lock_path.c_str(), O_CREAT | O_CLOEXEC | O_NOFOLLOW | O_RDWR,
                 0600);
    if (lock_ < 0 || flock(lock_, LOCK_EX | LOCK_NB) != 0) return false;
    struct stat status{};
    if (lstat(path, &status) == 0) {
        if (!S_ISSOCK(status.st_mode) || status.st_uid != geteuid() ||
            unlink(path) != 0)
            return false;
    } else if (errno != ENOENT) {
        return false;
    }
    listener_ = socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC | SOCK_NONBLOCK, 0);
    if (listener_ < 0) return false;
    address.sun_family = AF_UNIX;
    memcpy(address.sun_path, path, strlen(path) + 1);
    if (bind(listener_, reinterpret_cast<const sockaddr*>(&address),
             sizeof(address)) != 0)
        return false;
    path_ = path;
    if (chmod(path, 0600) != 0 || listen(listener_, 8) != 0) return false;
    State().enabled.store(true);
    thread_ = std::thread([this] {
        while (!stop_.load()) {
            pollfd event{listener_, POLLIN, 0};
            if (poll(&event, 1, 100) <= 0) continue;
            const int fd = accept4(listener_, nullptr, nullptr,
                                   SOCK_CLOEXEC | SOCK_NONBLOCK);
            if (fd < 0) continue;
            HandleProbe(fd);
            close(fd);
        }
    });
    return true;
}

HealthSocket::~HealthSocket() {
    stop_.store(true);
    if (thread_.joinable()) thread_.join();
    if (listener_ >= 0) close(listener_);
    if (!path_.empty()) {
        unlink(path_.c_str());
        State().enabled.store(false);
    }
    if (lock_ >= 0) close(lock_);
}

void HealthSocket::SetBusinessProbe(std::function<void()> submit,
                                   std::shared_ptr<WorkProgress> progress) {
    auto& state = State();
    if (!state.enabled.load()) return;
    std::lock_guard lock(state.mutex);
    state.submit = std::move(submit);
    state.business = std::move(progress);
}

void HealthSocket::ReportCvm(bool leader, int64_t registration_revision) {
    auto& state = State();
    if (!state.enabled.load(std::memory_order_relaxed)) return;
    state.leader.store(leader);
    state.registration.store(registration_revision);
    ++state.cvm;
}

void HealthSocket::ReportCvmProgress() {
    auto& state = State();
    if (state.enabled.load(std::memory_order_relaxed)) ++state.cvm;
}

void HealthSocket::ReportEtcd(bool reachable) {
    State().etcd_reachable.store(reachable);
}

void HealthSocket::ReportReplay() {
    if (State().enabled.load(std::memory_order_relaxed)) ++State().replay;
}

std::string AdmissionKey(const std::string& ns, const std::string& id) {
    return cvm::CvmNamespaceRoot(ns) + "watchdog/admissions/" + id;
}

ErrorCode RegisterMember(const std::string& ns, const std::string& id,
                         const std::string& member_key,
                         const std::string& value, int64_t lease,
                         int64_t& revision) {
    using Compare = EtcdHelper::TxnCompareKind;
    const auto key = AdmissionKey(ns, id);
    std::string current;
    int64_t current_revision = 0, read_revision = 0;
    const auto loaded = EtcdHelper::GetRevisioned(
        key, false, current, current_revision, read_revision);
    const auto* token = std::getenv("MOONCAKE_SUBMASTER_ADMISSION_TOKEN");
    const auto* start_id = std::getenv("MOONCAKE_SUBMASTER_START_ID");
    std::vector<EtcdHelper::TxnCompare> compares{
        {member_key, Compare::kKeyNotExists, {}, 0}};
    std::vector<EtcdHelper::TxnPut> puts{{member_key, value, false, lease}};
    uint64_t generation = 0;
    if (loaded == ErrorCode::ETCD_KEY_NOT_EXIST) {
        if (token && *token) return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
        compares.push_back({key, Compare::kKeyNotExists, {}, 0});
    } else if (loaded == ErrorCode::OK) {
        Json::Value admission;
        if (!token || !*token || !start_id || !*start_id ||
            !Decode(current, admission) || !admission["start_id"].isString() ||
            admission["start_id"].asString() != start_id ||
            !admission["pid"].isInt() || admission["pid"].asInt() != getpid() ||
            !admission["generation"].isUInt64() ||
            !admission["state"].isString() ||
            !admission["token_digest"].isString() ||
            admission["token_digest"].asString() != TokenDigest(token))
            return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
        generation = admission["generation"].asUInt64();
        const auto state = admission["state"].asString();
        if (generation == 0 || (state != "Starting" && state != "Allowed"))
            return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
        compares.push_back({key, Compare::kModRevisionEquals, {},
                            current_revision});
        // The admission and member writes share a revision. It also records
        // which registration was active if its lease expires before fencing.
        admission["state"] = "Allowed";
        puts.push_back({key, Encode(admission)});
    } else {
        return loaded;
    }
    const auto committed = EtcdHelper::TxnCompareAndPut(compares, puts);
    if (committed != ErrorCode::OK) return committed;
    std::string registered;
    const auto verified = EtcdHelper::GetRevisioned(
        member_key, false, registered, revision, read_revision);
    if (verified != ErrorCode::OK) return verified;
    if (registered != value) return ErrorCode::STALE_ROUTE;
    State().generation.store(generation);
    State().registration.store(revision);
    return ErrorCode::OK;
}

}  // namespace mooncake::watchdog
