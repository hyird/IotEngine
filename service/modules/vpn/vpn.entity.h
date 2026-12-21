#pragma once

#include <cstdint>
#include <string>
#include <string_view>

#include <ruvia/db_entity.h>

#include "service/common/vpn.entity.h"

namespace service::vpn::entities {

using service::common::entities::VpnEffectiveEdgeAccessEntity;
using service::common::entities::VpnEffectiveRouteAccessEntity;
using service::common::entities::VpnNetworkEntity;
using service::common::entities::VpnPeerEntity;
using service::common::entities::VpnRouteEntity;

RUVIA_DB_ENTITY(VpnPeerEdgeSelectionEntity, "vpn_peer_edge_selection", RUVIA_DB_COLUMN(peer_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }), RUVIA_DB_COLUMN(edge_node_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }), RUVIA_DB_COLUMN(created_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "now()" } }));

RUVIA_DB_PROJECTION(EdgeVpnRegistration, RUVIA_DB_COLUMN(public_key, std::string), RUVIA_DB_COLUMN(approved_by, std::string, ruvia::db_column_options{ .nullable_ = true }));

RUVIA_DB_PROJECTION(NetworkListItem, RUVIA_DB_COLUMN(document, std::string));

RUVIA_DB_PROJECTION(DesktopDevice, RUVIA_DB_COLUMN(document, std::string), RUVIA_DB_COLUMN(edge_node_id, std::string));

RUVIA_DB_PROJECTION(DesktopPeerConfig, RUVIA_DB_COLUMN(document, std::string), RUVIA_DB_COLUMN(hub_public_key, std::string), RUVIA_DB_COLUMN(hub_endpoint, std::string));

inline constexpr std::string_view kRenewDesktopSessionScript = R"lua(
local time=redis.call('TIME')
local now=time[1]*1000+math.floor(time[2]/1000)
redis.call('ZREMRANGEBYSCORE',KEYS[1],'-inf',now)
redis.call('ZADD',KEYS[1],now+tonumber(ARGV[2]),ARGV[1])
redis.call('PEXPIRE',KEYS[1],ARGV[2])
return 1
)lua";

} // namespace service::vpn::entities
