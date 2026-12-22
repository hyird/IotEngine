#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

#include <ruvia/task.h>

#include "service/common/vpn/vpn.message.h"
#include "service/middleware/request_context.h"
#include "service/modules/vpn/vpn.types.h"

namespace service::vpn {

using service::message::vpn::kDefaultNetworkId;
using service::message::vpn::kDefaultNetworkName;
inline constexpr std::string_view kDefaultOverlayCidr{ "100.96.0.0/16" };

class VpnService final {
  public:
    static ruvia::task<std::string> networks(
        service::middleware::RequestContext& c,
        std::int64_t page,
        std::int64_t pageSize,
        std::optional<std::string_view> keyword,
        std::optional<std::string_view> status
    );

    static ruvia::task<std::string> routes(
        service::middleware::RequestContext& c,
        std::optional<std::string_view> networkId,
        std::optional<std::string_view> edgeNodeId = std::nullopt
    );

    static ruvia::task<void> updateRoute(
        service::middleware::RequestContext& c,
        std::string_view id,
        const VpnRoutePatchBody& payload
    );

    static ruvia::task<std::string> peers(
        service::middleware::RequestContext& c,
        std::optional<std::string_view> networkId,
        std::optional<std::string_view> edgeNodeId = std::nullopt
    );

    static ruvia::task<std::string> createPeer(service::middleware::RequestContext& c, const VpnPeerBody& payload);
    static ruvia::task<void> revokePeer(service::middleware::RequestContext& c, std::string_view id);
    static ruvia::task<void> syncPeer(service::middleware::RequestContext& c, std::string_view id);

    static ruvia::task<std::string> desktopDevices(service::middleware::RequestContext& c);
    static ruvia::task<std::string> desktopCreatePeer(service::middleware::RequestContext& c, const VpnDesktopPeerBody& payload);
    static ruvia::task<std::string> desktopUpdatePeer(service::middleware::RequestContext& c, std::string_view id, const VpnDesktopSelectionBody& payload);
    static ruvia::task<std::string> desktopPeerConfig(service::middleware::RequestContext& c, std::string_view id);
    // Network of a desktop Peer; vpn change ids are network ids.
    static ruvia::task<std::string> desktopPeerNetworkId(service::middleware::RequestContext& c, std::string_view id);
    static ruvia::task<void> desktopDeletePeer(service::middleware::RequestContext& c, std::string_view id);
    static ruvia::task<std::string> openDesktopSession(service::middleware::RequestContext& c, std::string_view peerId);
    static ruvia::task<void> renewDesktopSession(service::middleware::RequestContext& c, std::string_view peerId, std::string_view connectionId);
    static ruvia::task<void> closeDesktopSession(service::middleware::RequestContext& c, std::string_view peerId, std::string_view connectionId);
};

} // namespace service::vpn
