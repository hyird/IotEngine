#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <unordered_map>
#include <unordered_set>

#include <ruvia/stop_token.h>
#include <ruvia/task.h>

#include "service/features/vpn/wireguard/wireguard.config.h"
#include "service/features/vpn/wireguard/wireguard.types.h"

namespace service::vpn {

// Edge peers demanded by live desktop sessions, and when that demand may shrink.
struct DesktopDemand final {
    std::unordered_set<std::string> edgePeers;
    // Next session expiry or idle-peer reclaim, in Redis-clock milliseconds.
    std::optional<std::int64_t> nextExpiryMs;
};

namespace peers {

// Derive demand and idle candidates from the same batch of Redis leases.
// Idle times are revalidated at the conditional revocation write.
template <typename Context>
ruvia::task<DesktopDemand> reclaimUnusedPeers(Context& context);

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
