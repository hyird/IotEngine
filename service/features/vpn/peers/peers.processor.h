#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <unordered_map>
#include <unordered_set>

#include <ruvia/db_executor.h>
#include <ruvia/redis_executor.h>
#include <ruvia/stop_token.h>
#include <ruvia/task.h>

#include "service/features/vpn/wireguard/wireguard.config.h"
#include "service/features/vpn/wireguard/wireguard.types.h"

namespace service::vpn {

// Edge peers demanded by live desktop sessions, and when that demand may shrink.
struct DesktopDemand final {
    std::unordered_set<std::string> edgePeers;
    // Earliest Redis-clock millisecond at which an active desktop client's
    // newest session lapses. Empty when no desktop session is active.
    std::optional<std::int64_t> nextExpiryMs;
};

namespace peers {

ruvia::task<DesktopDemand> desktopDemand(ruvia::db_executor database, ruvia::redis_executor executor);

// Reclaim client-managed Windows peers that have no live SSE session and
// whose idle grace window has elapsed. Caller must hold kVpnAddressAllocation.
template <typename Context>
ruvia::task<std::optional<std::int64_t>> reclaimUnusedPeers(Context& context);

template <typename Context>
ruvia::task<void> updatePeerHandshakes(
    Context& context,
    const std::unordered_map<std::string, std::uint64_t>& handshakes
);

// Apply the database view of active peers to the kernel interface and the
// firewall, then record the handshakes the interface reports.
template <typename Context>
ruvia::task<wireguard::RuntimeStatus> applyHub(Context& context, const wireguard::HubConfig& fallback, ruvia::stop_token stop);

} // namespace peers

} // namespace service::vpn
