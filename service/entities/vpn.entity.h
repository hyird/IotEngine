#pragma once

#include <cstdint>
#include <string>

#include <ruvia/db_entity.h>

namespace service::entities {

RUVIA_DB_ENTITY(VpnPeerEdgeSelectionEntity, "vpn_peer_edge_selection", RUVIA_DB_COLUMN(peer_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }), RUVIA_DB_COLUMN(edge_node_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }), RUVIA_DB_COLUMN(created_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "now()" } }));

RUVIA_DB_ENTITY(
    VpnEffectiveEdgeAccessEntity,
    "vpn_effective_edge_access",
    RUVIA_DB_COLUMN(peer_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .nullable_ = true }),
    RUVIA_DB_COLUMN(network_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .nullable_ = true }),
    RUVIA_DB_COLUMN(edge_peer_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .nullable_ = true }),
    RUVIA_DB_COLUMN(edge_node_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .nullable_ = true }),
    RUVIA_DB_COLUMN(edge_address, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::text, .nullable_ = true })
);

RUVIA_DB_ENTITY(
    VpnEffectiveRouteAccessEntity,
    "vpn_effective_route_access",
    RUVIA_DB_COLUMN(peer_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .nullable_ = true }),
    RUVIA_DB_COLUMN(virtual_cidr, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .nullable_ = true, .length_ = 18 })
);

RUVIA_DB_ENTITY(
    VpnNetworkEntity,
    "vpn_network",
    RUVIA_DB_COLUMN(id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }),
    RUVIA_DB_COLUMN(name, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 100 }),
    RUVIA_DB_COLUMN(overlay_cidr, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 18 }),
    RUVIA_DB_COLUMN(hub_public_key, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 64, .default_expression_ = ruvia::fixed_string{ "''::character varying" } }),
    RUVIA_DB_COLUMN(hub_endpoint, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 255, .default_expression_ = ruvia::fixed_string{ "''::character varying" } }),
    RUVIA_DB_COLUMN(hub_listen_port, std::int32_t, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::integer, .default_expression_ = ruvia::fixed_string{ "51820" } }),
    RUVIA_DB_COLUMN(status, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::inferred, .enum_name_ = ruvia::fixed_string{ "status_enum" }, .default_expression_ = ruvia::fixed_string{ "'enabled'::status_enum" } }),
    RUVIA_DB_COLUMN(created_by, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .nullable_ = true }),
    RUVIA_DB_COLUMN(created_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "now()" } }),
    RUVIA_DB_COLUMN(updated_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "now()" } }),
    RUVIA_DB_COLUMN(deleted_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .nullable_ = true }),
    RUVIA_DB_COLUMN(hub_private_key, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::text, .default_expression_ = ruvia::fixed_string{ "''::text" } })
);

RUVIA_DB_ENTITY(
    VpnPeerEntity,
    "vpn_peer",
    RUVIA_DB_COLUMN(id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }),
    RUVIA_DB_COLUMN(network_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid }),
    RUVIA_DB_COLUMN(peer_type, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 16 }),
    RUVIA_DB_COLUMN(edge_node_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .nullable_ = true }),
    RUVIA_DB_COLUMN(user_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .nullable_ = true }),
    RUVIA_DB_COLUMN(name, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 100 }),
    RUVIA_DB_COLUMN(public_key, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 64, .default_expression_ = ruvia::fixed_string{ "''::character varying" } }),
    RUVIA_DB_COLUMN(assigned_ipv4, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::inet }),
    RUVIA_DB_COLUMN(allowed_routes, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::jsonb, .default_expression_ = ruvia::fixed_string{ "'[]'::jsonb" } }),
    RUVIA_DB_COLUMN(status, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 16, .default_expression_ = ruvia::fixed_string{ "'active'::character varying" } }),
    RUVIA_DB_COLUMN(config_revision, std::int64_t, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::big_int, .default_expression_ = ruvia::fixed_string{ "1" } }),
    RUVIA_DB_COLUMN(last_handshake_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .nullable_ = true }),
    RUVIA_DB_COLUMN(created_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "now()" } }),
    RUVIA_DB_COLUMN(updated_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "now()" } }),
    RUVIA_DB_COLUMN(revoked_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .nullable_ = true }),
    RUVIA_DB_COLUMN(client_managed, bool, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::boolean, .default_expression_ = ruvia::fixed_string{ "false" } }),
    RUVIA_DB_COLUMN(release_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .nullable_ = true }),
    RUVIA_DB_COLUMN(config_pending_by, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .nullable_ = true })
);

RUVIA_DB_ENTITY(
    VpnRouteEntity,
    "vpn_route",
    RUVIA_DB_COLUMN(id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }),
    RUVIA_DB_COLUMN(network_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid }),
    RUVIA_DB_COLUMN(edge_peer_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid }),
    RUVIA_DB_COLUMN(edge_peer_type, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 16, .default_expression_ = ruvia::fixed_string{ "'edge'::character varying" } }),
    RUVIA_DB_COLUMN(lan_interface, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 32 }),
    RUVIA_DB_COLUMN(target_cidr, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 18 }),
    RUVIA_DB_COLUMN(virtual_cidr, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 18 }),
    RUVIA_DB_COLUMN(mode, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 16, .default_expression_ = ruvia::fixed_string{ "'nat'::character varying" } }),
    RUVIA_DB_COLUMN(nat_mode, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 16, .default_expression_ = ruvia::fixed_string{ "'masquerade'::character varying" } }),
    RUVIA_DB_COLUMN(status, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 16, .default_expression_ = ruvia::fixed_string{ "'active'::character varying" } }),
    RUVIA_DB_COLUMN(enabled, bool, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::boolean, .default_expression_ = ruvia::fixed_string{ "true" } }),
    RUVIA_DB_COLUMN(last_error, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::text, .default_expression_ = ruvia::fixed_string{ "''::text" } }),
    RUVIA_DB_COLUMN(created_by, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .nullable_ = true }),
    RUVIA_DB_COLUMN(created_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "now()" } }),
    RUVIA_DB_COLUMN(updated_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "now()" } })
);

} // namespace service::entities
