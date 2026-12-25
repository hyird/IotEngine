#pragma once

#include <string>
#include <string_view>
#include <vector>

#include <ruvia/context.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/common/http/http.h"
#include "service/common/vpn/vpn.message.h"

namespace service::vpn::routes {

// Reconcile the Edge bridge inventory with its VPN routes in one transaction
// that holds lock::kVpnAddressAllocation, so route allocation is serialized
// with peer address allocation and Edge configuration publication.
// The caller must not hold that lock or wait for this operation inside a
// transaction that does.
ruvia::task<common::Result<void>> syncEdgeRoutes(ruvia::context& context, const service::message::vpn::EdgeRouteSync& request);

// Commit the key and the usable routes together. In particular a pending
// peer must not briefly grant access to an old LAN when it becomes active.
ruvia::task<std::vector<std::string>> activateEdgePeers(ruvia::web_worker_context& context, std::string_view nodeId, std::string_view publicKey, std::string_view sessionEpoch);

} // namespace service::vpn::routes
