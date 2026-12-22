#pragma once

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

// Queue a complete, versioned VPN configuration for an Edge peer. The actor
// is optional for background projection: in that case the VPN network owner
// is used so edge_task.created_by remains a valid audit subject.
template <typename Context>
ruvia::task<void> queueEdgeConfig(
    Context& c,
    std::string_view peerId,
    std::string_view actorId = {},
    std::string_view sessionEpoch = {}
);

// Queue a configuration for every edge peer whose last requested enabled
// state differs from the given desktop demand. An unchanged demand sends
// nothing, so repeated calls are idempotent. The caller must not hold a
// "coordination" connection: each queued configuration acquires one.
template <typename Context>
ruvia::task<void> synchronizeEdgeDemand(Context& context, const DesktopDemand& demand);

} // namespace service::vpn::edge_config
