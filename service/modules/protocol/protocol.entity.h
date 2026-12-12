#pragma once

#include <cstdint>
#include <string>

#include <ruvia/db_entity.h>

namespace service::protocol::entities {

RUVIA_DB_ENTITY(ProtocolConfigEntity, "protocol_config", RUVIA_DB_COLUMN(id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }), RUVIA_DB_COLUMN(protocol, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 20 }), RUVIA_DB_COLUMN(name, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 64 }), RUVIA_DB_COLUMN(enabled, bool, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::boolean, .default_expression_ = ruvia::fixed_string{ "true" } }), RUVIA_DB_COLUMN(config, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::jsonb, .default_expression_ = ruvia::fixed_string{ "'{}'::jsonb" } }), RUVIA_DB_COLUMN(remark, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::text, .nullable_ = true }), RUVIA_DB_COLUMN(created_by, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid }), RUVIA_DB_COLUMN(created_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "now()" } }), RUVIA_DB_COLUMN(updated_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "now()" } }), RUVIA_DB_COLUMN(deleted_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .nullable_ = true }));

RUVIA_DB_PROJECTION(DeviceDerivedSources, RUVIA_DB_COLUMN(primary_id, std::string), RUVIA_DB_COLUMN(primary_config, std::string), RUVIA_DB_COLUMN(io_config, std::string), RUVIA_DB_COLUMN(derived, std::string), RUVIA_DB_COLUMN(device, std::string), RUVIA_DB_COLUMN(node, std::string), RUVIA_DB_COLUMN(io_id, std::string));

RUVIA_DB_PROJECTION(EdgeDerivedDevice, RUVIA_DB_COLUMN(device, std::string), RUVIA_DB_COLUMN(node, std::string), RUVIA_DB_COLUMN(capability, std::string), RUVIA_DB_COLUMN(primary_id, std::string), RUVIA_DB_COLUMN(primary_config, std::string), RUVIA_DB_COLUMN(io_id, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(io_config, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(derived, std::string, ruvia::db_column_options{ .nullable_ = true }));

} // namespace service::protocol::entities
