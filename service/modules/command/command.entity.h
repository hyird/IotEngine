#pragma once

#include <cstdint>
#include <string>

#include <ruvia/db_entity.h>

namespace service::command::entities {

RUVIA_DB_ENTITY(CommandOperationEntity, "command_operation", RUVIA_DB_COLUMN(id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }), RUVIA_DB_COLUMN(request_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid }), RUVIA_DB_COLUMN(ordinal, std::int32_t, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::integer }), RUVIA_DB_COLUMN(device_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid }), RUVIA_DB_COLUMN(device_code, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::text }), RUVIA_DB_COLUMN(protocol, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::text }), RUVIA_DB_COLUMN(status, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::text }), RUVIA_DB_COLUMN(reason, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::text, .default_expression_ = ruvia::fixed_string{ "''::text" } }), RUVIA_DB_COLUMN(elements, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::jsonb, .default_expression_ = ruvia::fixed_string{ "'[]'::jsonb" } }), RUVIA_DB_COLUMN(actual_values, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::jsonb, .default_expression_ = ruvia::fixed_string{ "'[]'::jsonb" } }), RUVIA_DB_COLUMN(created_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "now()" } }), RUVIA_DB_COLUMN(completed_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .nullable_ = true }), RUVIA_DB_COLUMN(model_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .nullable_ = true }));

RUVIA_DB_PROJECTION(CommandStatus, RUVIA_DB_COLUMN(id, std::string), RUVIA_DB_COLUMN(device_id, std::string), RUVIA_DB_COLUMN(device_code, std::string), RUVIA_DB_COLUMN(protocol, std::string), RUVIA_DB_COLUMN(status, std::string), RUVIA_DB_COLUMN(reason, std::string), RUVIA_DB_COLUMN(created_at_ms, std::int64_t), RUVIA_DB_COLUMN(completed_at_ms, std::int64_t, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(actual_values, std::string));

RUVIA_DB_PROJECTION(CommandElement, RUVIA_DB_COLUMN(device_id, std::string), RUVIA_DB_COLUMN(operation_key, std::string), RUVIA_DB_COLUMN(operation_name, std::string), RUVIA_DB_COLUMN(element_id, std::string), RUVIA_DB_COLUMN(element_name, std::string), RUVIA_DB_COLUMN(unit, std::string), RUVIA_DB_COLUMN(register_type, std::string), RUVIA_DB_COLUMN(data_type, std::string), RUVIA_DB_COLUMN(size_text, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(encode, std::string), RUVIA_DB_COLUMN(length_text, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(digits_text, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(preset_label, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(preset_value, std::string, ruvia::db_column_options{ .nullable_ = true }));

RUVIA_DB_PROJECTION(OutputPointConfig, RUVIA_DB_COLUMN(point_id, std::string), RUVIA_DB_COLUMN(config, std::string));

} // namespace service::command::entities
