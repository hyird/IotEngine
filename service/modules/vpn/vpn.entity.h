#pragma once

#include <cstdint>
#include <string>
#include <string_view>

#include <ruvia/db_entity.h>

#include "service/modules/vpn/vpn.tables.entity.h"

namespace service::vpn::entities {

RUVIA_DB_ENTITY(VpnPeerEdgeSelectionEntity, "vpn_peer_edge_selection", RUVIA_DB_COLUMN(peer_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }), RUVIA_DB_COLUMN(edge_node_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }), RUVIA_DB_COLUMN(created_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "now()" } }));

RUVIA_DB_PROJECTION(EdgeVpnRegistration, RUVIA_DB_COLUMN(public_key, std::string), RUVIA_DB_COLUMN(approved_by, std::string, ruvia::db_column_options{ .nullable_ = true }));

RUVIA_DB_PROJECTION(NetworkListItem, RUVIA_DB_COLUMN(document, std::string));

RUVIA_DB_PROJECTION(DesktopDevice, RUVIA_DB_COLUMN(id, std::string), RUVIA_DB_COLUMN(name, std::string), RUVIA_DB_COLUMN(imei, std::string), RUVIA_DB_COLUMN(virtualCidrs, std::string), RUVIA_DB_COLUMN(assignedIpv4, std::string));

RUVIA_DB_PROJECTION(DesktopPeerAccess, RUVIA_DB_COLUMN(network_id, std::string), RUVIA_DB_COLUMN(hub_public_key, std::string), RUVIA_DB_COLUMN(hub_endpoint, std::string));

RUVIA_DB_PROJECTION(DesktopPeerConfig, RUVIA_DB_COLUMN(network_id, std::string), RUVIA_DB_COLUMN(hub_public_key, std::string), RUVIA_DB_COLUMN(hub_endpoint, std::string), RUVIA_DB_COLUMN(document, std::string));

inline constexpr std::string_view kRenewDesktopSessionScript = R"lua(
local duration=tonumber(ARGV[2])
if not duration or duration<=0 or duration~=math.floor(duration) or duration>86400000 or
   not ARGV[1] or ARGV[1]=='' or (ARGV[3]~='open' and ARGV[3]~='renew') then
  return redis.error_reply('invalid VPN session lease')
end
local time=redis.call('TIME')
local now=time[1]*1000+math.floor(time[2]/1000)
local expiry=tonumber(redis.call('ZSCORE',KEYS[1],ARGV[1]))
if ARGV[3]=='renew' and (not expiry or expiry<=now) then return 0 end
redis.call('ZREMRANGEBYSCORE',KEYS[1],'-inf',now)
redis.call('ZADD',KEYS[1],now+duration,ARGV[1])
redis.call('PEXPIRE',KEYS[1],ARGV[2])
return 1
)lua";

} // namespace service::vpn::entities
