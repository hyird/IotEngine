#pragma once

#include <cstdint>
#include <string>

#include <ruvia/db_entity.h>

#include "service/common/message_vpn.h"
#include "service/common/vpn.entity.h"

namespace service::vpn::persistence {

// Redis sorted-set mappings used by VPN business operations:
// message::vpn::desktopSessionKey(peerId): connection ID -> Redis-clock expiry.
// message::vpn::hubScheduleKey(instanceId): desktop/retry -> actual deadline,
// initialized -> +inf. kHubSchedule*Script implements atomic claim/recovery,
// which cannot be expressed as Redis ORM hash entities. The schedule's 10-minute
// TTL reclaims keys of exited instances; active claims/retries renew it.
// Both deadline Lua reads return this pair of integer milliseconds. A zero
// deadline means no active member; the Redis clock avoids host clock skew.
struct DeadlineSnapshot final {
    std::int64_t redisNowMs{};
    std::int64_t deadlineMs{};
};

using service::common::entities::VpnEffectiveEdgeAccessEntity;
using service::common::entities::VpnEffectiveRouteAccessEntity;
using service::common::entities::VpnNetworkEntity;
using service::common::entities::VpnPeerEntity;
using service::common::entities::VpnRouteEntity;

RUVIA_DB_PROJECTION(DesktopPeerIdle, RUVIA_DB_COLUMN(id, std::string), RUVIA_DB_COLUMN(updated_idle_ms, std::int64_t), RUVIA_DB_COLUMN(handshake_idle_ms, std::int64_t), RUVIA_DB_COLUMN(has_handshake, bool));

RUVIA_DB_PROJECTION(ActiveHubPeer, RUVIA_DB_COLUMN(public_key, std::string), RUVIA_DB_COLUMN(assigned_ipv4, std::string), RUVIA_DB_COLUMN(peer_type, std::string), RUVIA_DB_COLUMN(source_routes, std::string), RUVIA_DB_COLUMN(allowed_routes, std::string), RUVIA_DB_COLUMN(edge_addresses, std::string));

RUVIA_DB_PROJECTION(ActivatedEdgePeer, RUVIA_DB_COLUMN(id, std::string), RUVIA_DB_COLUMN(network_id, std::string), RUVIA_DB_COLUMN(public_key, std::string), RUVIA_DB_COLUMN(status, std::string), RUVIA_DB_COLUMN(created_by, std::string, ruvia::db_column_options{ .nullable_ = true }));

RUVIA_DB_PROJECTION(EdgePeerConfig, RUVIA_DB_COLUMN(edge_node_id, std::string), RUVIA_DB_COLUMN(assigned_ipv4, std::string), RUVIA_DB_COLUMN(config_revision, std::int64_t), RUVIA_DB_COLUMN(status, std::string), RUVIA_DB_COLUMN(hub_public_key, std::string), RUVIA_DB_COLUMN(hub_endpoint, std::string), RUVIA_DB_COLUMN(hub_listen_port, std::int32_t), RUVIA_DB_COLUMN(created_by, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(network_status, std::string), RUVIA_DB_COLUMN(public_key, std::string));

RUVIA_DB_PROJECTION(EdgePeerDemand, RUVIA_DB_COLUMN(id, std::string), RUVIA_DB_COLUMN(previous_enabled, std::string, ruvia::db_column_options{ .nullable_ = true }));

} // namespace service::vpn::persistence
