#pragma once

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "cvm/cvm_types.h"

namespace mooncake {
namespace cvm {

inline RouteTable BuildRouteTable(
    const std::vector<PartitionAssign>& assigns,
    const std::vector<MasterRegistration>& members,
    const PartitionLayout& layout = PartitionLayout{}) {
    std::map<std::string, std::string> address_of;
    for (const auto& m : members) {
        address_of[m.master_id] = m.address.empty() ? m.master_id : m.address;
    }
    const auto resolve = [&](const std::string& id) -> std::string {
        if (id.empty()) return {};
        const auto it = address_of.find(id);
        return it != address_of.end() ? it->second : id;
    };
    RouteTable table;
    table.schema_version = layout.schema_version;
    table.partition_count = layout.assignment_count();
    table.legacy_hash_partition_count = layout.legacy_hash_partition_count;
    for (const auto& a : assigns) {
        if (a.partition_id >= table.partition_count) continue;
        RouteEntry e;
        e.partition_id = a.partition_id;
        e.owner_id = a.primary_id;
        e.owner_address = resolve(a.primary_id);
        e.epoch = a.epoch;
        e.state = a.state;
        if (a.migrating_to_id != a.primary_id) {
            e.migrating_to_address = resolve(a.migrating_to_id);
        }
        table.entries.push_back(std::move(e));
    }
    std::sort(table.entries.begin(), table.entries.end(),
              [](const RouteEntry& l, const RouteEntry& r) {
                  return l.partition_id < r.partition_id;
              });
    return table;
}

inline bool ShouldAcceptRouteRevision(EtcdRevisionId current,
                                      EtcdRevisionId incoming) {
    return incoming > current;
}

inline bool IsColdAllocation(uint64_t allocation_epoch, uint64_t cold_epoch) {
    return allocation_epoch != 0 && allocation_epoch < cold_epoch;
}

enum class TakeoverPath {
    kWaitForStandby,
    kWarmStandby,
    kReplayNoStandby,
    kReplayStandbyStalled,
    kReplayStandbyHistoryLost,
};

// Count completed recovery attempts at the replica. A transient stale
// suffix read is inconclusive until the reader can check it consistently.
class StandbyReplayStallTracker {
   public:
    bool Observe(uint64_t applied_batch, bool caught_up,
                 bool confirmed_attempt) {
        if (caught_up || applied_batch > highest_batch_) {
            highest_batch_ = std::max(highest_batch_, applied_batch);
            stalled_attempts_ = 0;
        } else if (confirmed_attempt && stalled_attempts_ < kStallAttempts) {
            ++stalled_attempts_;
        }
        return stalled_attempts_ == kStallAttempts;
    }

   private:
    static constexpr size_t kStallAttempts = 3;
    uint64_t highest_batch_{0};
    size_t stalled_attempts_{0};
};

inline TakeoverPath ChooseTakeoverPath(bool standby_near_durable,
                                       bool has_live_standby,
                                       bool has_stalled_standby,
                                       bool should_wait) {
    if (standby_near_durable) return TakeoverPath::kWarmStandby;
    if (!has_live_standby) return TakeoverPath::kReplayNoStandby;
    if (should_wait) return TakeoverPath::kWaitForStandby;
    return has_stalled_standby ? TakeoverPath::kReplayStandbyStalled
                               : TakeoverPath::kReplayStandbyHistoryLost;
}

inline const char* TakeoverPathName(TakeoverPath path) {
    switch (path) {
        case TakeoverPath::kWaitForStandby:
            return "waiting_for_standby";
        case TakeoverPath::kWarmStandby:
            return "warm_standby";
        case TakeoverPath::kReplayNoStandby:
            return "replay_no_standby";
        case TakeoverPath::kReplayStandbyStalled:
            return "replay_standby_stalled";
        case TakeoverPath::kReplayStandbyHistoryLost:
            return "replay_standby_history_lost";
    }
    return "unknown";
}

enum class PartitionReadiness { kPending, kReady, kHistoryLost };

inline std::string PartitionReadyValue(std::string_view master_id,
                                       EtcdRevisionId assignment_revision,
                                       EtcdRevisionId registration_revision,
                                       bool history_lost = false) {
    return std::string(master_id) + "|" + std::to_string(assignment_revision) +
           "|" + std::to_string(registration_revision) +
           (history_lost ? "|cold" : "");
}

inline PartitionReadiness ClassifyPartitionReadiness(
    std::string_view value, std::string_view master_id,
    EtcdRevisionId assignment_revision, EtcdRevisionId registration_revision) {
    const auto expected = PartitionReadyValue(master_id, assignment_revision,
                                              registration_revision);
    if (value == expected) {
        return PartitionReadiness::kReady;
    }
    return value == expected + "|cold" ? PartitionReadiness::kHistoryLost
                                       : PartitionReadiness::kPending;
}

struct PartitionPruneChunk {
    uint64_t pending_batches{0};
    uint64_t delete_count{0};
};

inline PartitionPruneChunk PlanPartitionPruneChunk(uint64_t first_batch,
                                                   uint64_t floor,
                                                   uint64_t limit) {
    if (first_batch == 0 || first_batch > floor) {
        return {};
    }
    const auto pending = floor - first_batch + 1;
    return {pending, std::min(pending, limit)};
}

struct RebalanceMove {
    uint32_t partition_id{0};
    std::string donor_id;
    std::string receiver_id;
    uint64_t expected_epoch{0};
};

struct RebalancePreview {
    const char* status{"refreshing"};
    std::optional<RebalanceMove> move;
};

struct RebalanceInput {
    std::vector<PartitionAssign> assigns;
    std::vector<MasterRegistration> members;
    std::set<uint32_t> pinned_partitions;
    std::set<std::string> eligible_receivers;
    std::map<std::string, std::string> host_of;
    std::set<std::string> stable_members;
    std::map<uint32_t, std::string> planned_targets;
    std::function<bool(uint32_t, const std::string&)> standby_near_durable;
};

inline std::optional<RebalanceMove> PlanLegacyRebalanceStep(
    const RebalanceInput& in) {
    if (in.members.empty()) return std::nullopt;
    std::vector<MasterRegistration> ordered = in.members;
    std::sort(ordered.begin(), ordered.end(), MasterRegistrationLess);
    std::map<std::string, size_t> order;
    for (size_t i = 0; i < ordered.size(); ++i) {
        order[ordered[i].master_id] = i;
    }
    std::map<std::string, std::vector<const PartitionAssign*>> owned;
    for (const auto& m : ordered) owned[m.master_id];
    for (const auto& a : in.assigns) {
        if (order.count(a.primary_id)) owned[a.primary_id].push_back(&a);
    }

    std::string donor, receiver;
    size_t donor_n = 0, receiver_n = SIZE_MAX;
    for (const auto& m : ordered) {
        const size_t n = owned[m.master_id].size();
        if (n > donor_n) {
            donor_n = n;
            donor = m.master_id;
        }
        const bool eligible = in.eligible_receivers.empty() ||
                              in.eligible_receivers.count(m.master_id);
        if (eligible && n < receiver_n) {
            receiver_n = n;
            receiver = m.master_id;
        }
    }
    if (donor.empty() || receiver.empty() || donor == receiver) {
        return std::nullopt;
    }
    if (donor_n <= 1) return std::nullopt;
    if (donor_n - receiver_n <= 1) return std::nullopt;

    const auto host = [&](const std::string& id) -> std::string {
        const auto it = in.host_of.find(id);
        return it != in.host_of.end() ? it->second : id;
    };
    const PartitionAssign* best = nullptr;
    int best_score = -1;
    for (const PartitionAssign* a : owned[donor]) {
        // An in-flight partition still counts toward its current owner's load.
        if (in.pinned_partitions.count(a->partition_id) ||
            a->state == static_cast<int32_t>(PartitionState::kMigrating)) {
            continue;
        }
        int score = 0;
        if (std::find(a->standby_ids.begin(), a->standby_ids.end(),
                      receiver) != a->standby_ids.end()) {
            score += 2;
        }
        bool standby_same_host = false;
        for (const auto& sid : a->standby_ids) {
            if (sid != receiver && host(sid) == host(receiver)) {
                standby_same_host = true;
            }
        }
        if (!standby_same_host) score += 1;
        if (score > best_score || (score == best_score && best &&
                                   a->partition_id < best->partition_id)) {
            best = a;
            best_score = score;
        }
    }
    if (best == nullptr) return std::nullopt;
    return RebalanceMove{best->partition_id, donor, receiver, best->epoch};
}

inline std::optional<RebalanceMove> PlanPartitionRebalanceStep(
    const RebalanceInput& in) {
    if (in.stable_members.empty() || in.eligible_receivers.empty() ||
        in.assigns.size() != kPartitionCount) {
        return std::nullopt;
    }
    auto ordered = in.members;
    std::erase_if(ordered, [&](const auto& member) {
        return !in.stable_members.count(member.master_id);
    });
    if (ordered.empty()) {
        return std::nullopt;
    }
    std::sort(ordered.begin(), ordered.end(), MasterRegistrationLess);
    std::vector<std::string> ids;
    std::map<std::string, int> loads;
    for (const auto& member : ordered) {
        ids.push_back(member.master_id);
        loads[member.master_id] = 0;
    }
    for (const auto& assignment : in.assigns) {
        const auto planned = in.planned_targets.find(assignment.partition_id);
        const auto& owner = planned == in.planned_targets.end()
                                ? assignment.primary_id
                                : planned->second;
        if (auto load = loads.find(owner); load != loads.end()) {
            ++load->second;
        }
    }

    std::stable_sort(ids.begin(), ids.end(), [&](const auto& a, const auto& b) {
        return loads.at(a) > loads.at(b);
    });
    const auto base = static_cast<int>(kPartitionCount / ids.size());
    const auto remainder = kPartitionCount % ids.size();
    for (size_t i = 0; i < ids.size(); ++i) {
        loads.at(ids[i]) -= base + (i < remainder ? 1 : 0);
    }

    // Start from registration order so equal surpluses or deficits are stable.
    ids.clear();
    for (const auto& member : ordered) {
        ids.push_back(member.master_id);
    }
    auto donors = ids;
    std::stable_sort(donors.begin(), donors.end(),
                     [&](const auto& a, const auto& b) {
                         return loads.at(a) > loads.at(b);
                     });
    std::stable_sort(ids.begin(), ids.end(), [&](const auto& a, const auto& b) {
        return loads.at(a) < loads.at(b);
    });
    const auto host = [&](const std::string& id) -> const std::string& {
        const auto it = in.host_of.find(id);
        return it == in.host_of.end() ? id : it->second;
    };
    for (const auto& donor : donors) {
        if (loads.at(donor) <= 0) {
            break;
        }
        for (const auto& receiver : ids) {
            if (loads.at(receiver) >= 0) {
                break;
            }
            if (!in.eligible_receivers.count(receiver)) {
                continue;
            }
            const PartitionAssign* best = nullptr;
            bool best_preheated = false;
            for (const auto& assignment : in.assigns) {
                if (assignment.primary_id != donor ||
                    assignment.state !=
                        static_cast<int32_t>(PartitionState::kStable) ||
                    in.pinned_partitions.count(assignment.partition_id) ||
                    in.planned_targets.count(assignment.partition_id)) {
                    continue;
                }
                const auto& backups = assignment.standby_ids;
                if (std::any_of(
                        backups.begin(), backups.end(), [&](const auto& id) {
                            return id != receiver && host(id) == host(receiver);
                        })) {
                    continue;
                }
                if (best_preheated &&
                    assignment.partition_id >= best->partition_id) {
                    continue;
                }
                const bool preheated =
                    in.standby_near_durable &&
                    std::find(backups.begin(), backups.end(), receiver) !=
                        backups.end() &&
                    in.standby_near_durable(assignment.partition_id, receiver);
                if (!best || (preheated && !best_preheated) ||
                    (preheated == best_preheated &&
                     assignment.partition_id < best->partition_id)) {
                    best = &assignment;
                    best_preheated = preheated;
                }
            }
            if (best) {
                return RebalanceMove{best->partition_id, donor, receiver,
                                     best->epoch};
            }
        }
    }
    return std::nullopt;
}

}  // namespace cvm
}  // namespace mooncake
