#pragma once

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <optional>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include <ruvia/stop_token.h>
#include <ruvia/task.h>

#include "service/common/http/http.h"
#include "service/features/vpn/wireguard/wireguard.config.h"
#include "service/features/vpn/wireguard/wireguard.types.h"

namespace service::vpn {

// 一个 Peer 的最后一条连接决定需求。只取出已到期的 Peer 复核 Redis，
// 续租不会改变其余截止，也不会触发 SQL、内核写入或 Edge 投递。
class HubDeadlines final {
  public:
    using Time = std::chrono::steady_clock::time_point;

    Time reconcileAt{ Time::max() };
    Time reservationAt{ Time::max() };

    [[nodiscard]] Time next() const noexcept {
        const auto scheduled = std::min(reconcileAt, reservationAt);
        return leases_.empty() ? scheduled : std::min(scheduled, leases_.front().until);
    }

    void addLease(std::string id, Time until) {
        leases_.push_back({ std::move(id), until });
        std::ranges::push_heap(leases_, std::greater{}, &Lease::until);
    }

    [[nodiscard]] std::vector<std::string> takeDueLeases(Time now) {
        constexpr std::size_t kBatch = 256;
        std::vector<std::string> due;
        while (!leases_.empty() && leases_.front().until <= now && due.size() < kBatch) {
            std::ranges::pop_heap(leases_, std::greater{}, &Lease::until);
            due.push_back(std::move(leases_.back().id));
            leases_.pop_back();
        }
        return due;
    }

  private:
    struct Lease final {
        std::string id;
        Time until;
    };

    std::vector<Lease> leases_;
};

struct DesktopDemand final {
    std::unordered_set<std::string> edgePeers;
    HubDeadlines deadlines;
};

namespace peers {

template <typename Context>
ruvia::task<common::Result<bool>> needsReconciliation(Context& context, HubDeadlines& deadlines);

// Derive demand and idle candidates from the same batch of Redis leases.
// Idle times are revalidated at the conditional revocation write.
template <typename Context>
ruvia::task<common::Result<DesktopDemand>> reclaimUnusedPeers(Context& context);

template <typename Context>
ruvia::task<void> updatePeerHandshakes(
    Context& context,
    const std::unordered_map<std::string, std::uint64_t>& handshakes
);

// Apply the database view of active peers to the kernel interface and the
// firewall, then record the handshakes the interface reports.
template <typename Context>
ruvia::task<wireguard::RuntimeStatus> applyHub(Context& context, const std::optional<wireguard::HubConfig>& config, const wireguard::HubConfig& fallback, bool enabled, ruvia::stop_token stop);

} // namespace peers

} // namespace service::vpn
