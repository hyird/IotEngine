#pragma once

#include <cstdint>
#include <string>

#include <ruvia/db_entity.h>

namespace service::vpn::persistence {

RUVIA_DB_PROJECTION(
    EdgePeerConfig,
    RUVIA_DB_COLUMN(edge_node_id, std::string),
    RUVIA_DB_COLUMN(assigned_ipv4, std::string),
    RUVIA_DB_COLUMN(config_revision, std::int64_t),
    RUVIA_DB_COLUMN(status, std::string),
    RUVIA_DB_COLUMN(hub_public_key, std::string),
    RUVIA_DB_COLUMN(hub_endpoint, std::string),
    RUVIA_DB_COLUMN(hub_listen_port, std::int32_t),
    RUVIA_DB_COLUMN(created_by, std::string, ruvia::db_column_options{ .nullable_ = true }),
    RUVIA_DB_COLUMN(network_status, std::string),
    RUVIA_DB_COLUMN(public_key, std::string),
    RUVIA_DB_COLUMN(config_pending_by, std::string, ruvia::db_column_options{ .nullable_ = true })
);

RUVIA_DB_PROJECTION(EdgePeerDemand, RUVIA_DB_COLUMN(id, std::string), RUVIA_DB_COLUMN(previous_enabled, std::string, ruvia::db_column_options{ .nullable_ = true }));

} // namespace service::vpn::persistence
