#pragma once

#include <span>
#include <string>
#include <string_view>

#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/common/vpn/vpn.message.h"

namespace service::vpn {
struct DesktopDemand;
}

namespace service::vpn::edge_config {

// Project a terminal Edge VPN configuration result onto the peer's routes.
// Only the newest revision of an enabled configuration changes route state:
// an on-demand stop changes tunnel runtime only, and preallocated mappings
// remain available to desktop discovery and the next enabled client.
ruvia::task<void> applyConfigResult(ruvia::web_worker_context& context, const service::message::vpn::EdgeConfigResult& result);

// Optional explicit delivery in the same claimed snapshot as the automatic
// demand transitions. A manual request forces resend; reconnects are fenced
// by the reporting session and the latest database capability.
struct Delivery final {
    std::string_view peerId{};
    std::string_view actorId{};
    std::span<const std::string> activated{};
    std::string_view sessionEpoch{};
};

template <typename Context>
ruvia::task<void> synchronizeEdgeDemand(Context& context, const DesktopDemand& demand, Delivery delivery);

} // namespace service::vpn::edge_config
