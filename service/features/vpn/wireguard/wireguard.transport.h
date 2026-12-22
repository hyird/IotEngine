#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include "service/features/vpn/wireguard/wireguard.config.h"
#include "service/features/vpn/wireguard/wireguard.types.h"

namespace service::vpn::wireguard {

class IWireGuardController {
  public:
    virtual ~IWireGuardController() = default;
    virtual RuntimeStatus configure(const HubConfig& config) = 0;
    virtual RuntimeStatus upsertPeer(const HubConfig& config, const Peer& peer) = 0;
    virtual RuntimeStatus removePeer(const HubConfig& config, std::string_view publicKey) = 0;
    virtual RuntimeStatus reconcileRoutes(const HubConfig& config, const std::vector<std::string>& expectedRoutes) = 0;
    virtual std::optional<std::vector<std::string>> peerKeys(const HubConfig& config) = 0;
    virtual std::optional<std::unordered_map<std::string, std::uint64_t>> peerHandshakes(
        const HubConfig& config
    ) = 0;
};

// Netlink has no fencing token. A non-blocking, process-lifetime-bounded
// reservation covers the snapshot and its application even if the Redis
// lease expires during a blocking kernel call.
class KernelReservation final {
  public:
    KernelReservation();
    ~KernelReservation();
    KernelReservation(const KernelReservation&) = delete;
    KernelReservation& operator=(const KernelReservation&) = delete;
#ifdef __linux__
  private:
    int socket_{ -1 };
#endif
};

IWireGuardController& controller();

} // namespace service::vpn::wireguard
