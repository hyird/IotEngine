#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

#include <ruvia/model_json.h>

#include "service/utils/network.h"

namespace service::message::vpn {

inline constexpr std::int64_t kDesktopSessionLeaseMs{ 45000 };
inline constexpr std::int64_t kEdgeReservationMs{ 45000 };
inline constexpr std::int64_t kDesktopHandshakeGraceMs{ kDesktopSessionLeaseMs * 4 };

inline std::string desktopSessionKey(std::string_view peerId) {
    return "iot:vpn:desktop:sessions:" + std::string(peerId);
}

inline constexpr std::string_view kHubReleaseTopic{ "vpn-hub" };

// Shared VPN address contract. It contains only immutable values and pure mapping logic.
using service::utils::network::Ipv4Cidr;

inline constexpr Ipv4Cidr kOverlayPool{ 0x64600000U, 11 };    // 100.96.0.0/11
inline constexpr Ipv4Cidr kVirtualLanPool{ 0xac100000U, 12 }; // 172.16.0.0/12
inline constexpr std::string_view kHubAddress{ "100.96.0.1" };
inline constexpr std::string_view kHubRoute{ "100.96.0.1/32" };

inline std::optional<Ipv4Cidr> mappedVirtualCidr(const Ipv4Cidr& real) noexcept {
    if (real.prefix < kVirtualLanPool.prefix) {
        return std::nullopt;
    }
    const auto slotBits = static_cast<unsigned>(real.prefix - kVirtualLanPool.prefix);
    const auto slotCount = std::uint64_t{ 1 } << slotBits;
    const auto slot = (static_cast<std::uint64_t>(real.network) >> (32U - real.prefix)) &
        (slotCount - 1U);
    const auto network = static_cast<std::uint64_t>(kVirtualLanPool.network) +
        slot * static_cast<std::uint64_t>(real.size());
    return network <= 0xffffffffU
        ? std::optional<Ipv4Cidr>(Ipv4Cidr{ static_cast<std::uint32_t>(network), real.prefix })
        : std::nullopt;
}

} // namespace service::message::vpn

namespace service::message::vpn {

// vpn.reconcile reply.
RUVIA_MODEL(RuntimeStatus, RUVIA_REQUIRED_FIELD(platformSupported, bool), RUVIA_REQUIRED_FIELD(configured, bool), RUVIA_REQUIRED_FIELD(code, ruvia::model_string), RUVIA_REQUIRED_FIELD(message, ruvia::model_string), RUVIA_REQUIRED_FIELD(runtimePeerCount, std::int64_t));

inline constexpr std::string_view kOutboxAggregate{ "vpn" };
inline constexpr std::string_view kDefaultNetworkId{ "00000000-0000-7000-8000-000000000004" };
inline constexpr std::string_view kDefaultNetworkName{ "iot-server" };

// 默认 VPN Hub 配置，启动时一次解析后注入 Worker 状态。
struct VpnHubDefaults final {
    std::string publicKey;
    std::string endpoint;
    std::uint16_t listenPort{ 51820 };
};

// 同 Worker 调用，字段由请求协程持有直到映射事务结束。注册时在同一事务激活。
struct EdgeRouteSync final {
    struct Registration final {
        std::int64_t revision;
        std::string_view name;
        std::string_view allowedRoutesJson;
    };

    std::string_view peerId;
    std::string_view networkId;
    std::string_view edgeNodeId;
    std::string_view actorId;
    std::optional<Registration> registration;
};

// The Edge projector commits these operations with the source change.
// Outbox delivery through the local VPN port is at least once.
inline constexpr std::string_view kEdgeCapabilityOperation{ "edge-capability" };
inline constexpr std::string_view kEdgeConfigResultOperation{ "edge-config-result" };

// An approved EdgeNode reported VPN support with a managed WireGuard public key
// (common/wireguard.h validManagedKey). The VPN feature activates the edge peer,
// synchronizes bridge routes, queues the VPN config and reconciles the Hub.
RUVIA_MODEL(EdgeCapability, RUVIA_REQUIRED_FIELD(nodeId, ruvia::model_string), RUVIA_REQUIRED_FIELD(publicKey, ruvia::model_string), RUVIA_REQUIRED_FIELD(sessionEpoch, ruvia::model_string));

// A VPN config task reached a terminal state on the Edge side. edge_task has
// already been transitioned by the Edge projector; the VPN feature projects the
// result onto vpn_route when configVersion still equals vpn_peer.config_revision.
RUVIA_MODEL(EdgeConfigResult, RUVIA_REQUIRED_FIELD(peerId, ruvia::model_string), RUVIA_REQUIRED_FIELD(configVersion, std::int64_t), RUVIA_REQUIRED_FIELD(enabled, bool), RUVIA_REQUIRED_FIELD(applied, bool), RUVIA_REQUIRED_FIELD(errorMessage, ruvia::model_string));

enum class VpnPeerStatus : std::uint8_t {
    Active,
    PendingRevoke,
    Revoked,
};

enum class VpnPeerAction : std::uint8_t {
    RequestRevoke,
    CompleteRevoke,
    Reactivate,
};

[[nodiscard]] constexpr std::string_view vpnPeerStatusText(VpnPeerStatus status) noexcept {
    switch (status) {
        case VpnPeerStatus::Active:
            return "active";
        case VpnPeerStatus::PendingRevoke:
            return "revoking";
        case VpnPeerStatus::Revoked:
            return "revoked";
    }
    return "revoked";
}

[[nodiscard]] constexpr std::optional<VpnPeerStatus> parseVpnPeerStatus(std::string_view text) noexcept {
    if (text == "active") {
        return VpnPeerStatus::Active;
    }
    if (text == "revoking") {
        return VpnPeerStatus::PendingRevoke;
    }
    if (text == "revoked") {
        return VpnPeerStatus::Revoked;
    }
    return std::nullopt;
}

// 显式纯领域 VPN Peer 生命周期状态机：吊销前保留地址直至旧 Peer 清理完成。
struct VpnPeerStateMachine final {
    [[nodiscard]] static constexpr std::optional<VpnPeerStatus> transition(VpnPeerStatus current, VpnPeerAction action) noexcept {
        switch (action) {
            case VpnPeerAction::RequestRevoke:
                if (current == VpnPeerStatus::Active) {
                    return VpnPeerStatus::PendingRevoke;
                }
                return std::nullopt;
            case VpnPeerAction::CompleteRevoke:
                if (current == VpnPeerStatus::Active || current == VpnPeerStatus::PendingRevoke) {
                    return VpnPeerStatus::Revoked;
                }
                return std::nullopt;
            case VpnPeerAction::Reactivate:
                if (current == VpnPeerStatus::Revoked) {
                    return VpnPeerStatus::Active;
                }
                return std::nullopt;
        }
        return std::nullopt;
    }
};

} // namespace service::message::vpn
