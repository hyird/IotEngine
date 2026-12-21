#pragma once

#include <cstdint>
#include <string>

#include <ruvia/db_entity.h>

namespace service::vpn::persistence {

RUVIA_DB_PROJECTION(DesktopPeerIdle, RUVIA_DB_COLUMN(id, std::string), RUVIA_DB_COLUMN(updated_idle_ms, std::int64_t), RUVIA_DB_COLUMN(handshake_idle_ms, std::int64_t), RUVIA_DB_COLUMN(has_handshake, bool));

RUVIA_DB_PROJECTION(ActiveHubPeer, RUVIA_DB_COLUMN(public_key, std::string), RUVIA_DB_COLUMN(assigned_ipv4, std::string), RUVIA_DB_COLUMN(peer_type, std::string), RUVIA_DB_COLUMN(source_routes, std::string), RUVIA_DB_COLUMN(allowed_routes, std::string), RUVIA_DB_COLUMN(edge_addresses, std::string));

} // namespace service::vpn::persistence
