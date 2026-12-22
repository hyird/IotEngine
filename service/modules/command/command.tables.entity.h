#pragma once

#include <cstdint>
#include <string>

#include <ruvia/db_entity.h>

namespace service::command::entities {

RUVIA_DB_ENTITY(
    CommandOperationEntity,
    "command_operation",
    RUVIA_DB_COLUMN(id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }),
    RUVIA_DB_COLUMN(request_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid }),
    RUVIA_DB_COLUMN(ordinal, std::int32_t, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::integer }),
    RUVIA_DB_COLUMN(device_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid }),
    RUVIA_DB_COLUMN(device_code, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::text }),
    RUVIA_DB_COLUMN(protocol, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::text }),
    RUVIA_DB_COLUMN(status, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::text }),
    RUVIA_DB_COLUMN(reason, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::text, .default_expression_ = ruvia::fixed_string{ "''::text" } }),
    RUVIA_DB_COLUMN(elements, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::jsonb, .default_expression_ = ruvia::fixed_string{ "'[]'::jsonb" } }),
    RUVIA_DB_COLUMN(actual_values, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::jsonb, .default_expression_ = ruvia::fixed_string{ "'[]'::jsonb" } }),
    RUVIA_DB_COLUMN(created_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "now()" } }),
    RUVIA_DB_COLUMN(completed_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .nullable_ = true }),
    RUVIA_DB_COLUMN(model_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .nullable_ = true })
);

RUVIA_DB_ENTITY(
    CommandAttemptEntity,
    "command_attempt",
    RUVIA_DB_COLUMN(operation_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }),
    RUVIA_DB_COLUMN(queue_key, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::text }),
    RUVIA_DB_COLUMN(queue_kind, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::text }),
    RUVIA_DB_COLUMN(payload, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::jsonb }),
    RUVIA_DB_COLUMN(submitted_by, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::text }),
    RUVIA_DB_COLUMN(node_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::text, .default_expression_ = ruvia::fixed_string{ "''::text" } }),
    RUVIA_DB_COLUMN(max_length, std::int32_t, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::integer }),
    RUVIA_DB_COLUMN(claimed_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .nullable_ = true }),
    RUVIA_DB_COLUMN(dispatched_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .nullable_ = true }),
    RUVIA_DB_COLUMN(sent_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .nullable_ = true }),
    RUVIA_DB_COLUMN(deadline, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "(now() + '00:01:00'::interval)" } })
);

} // namespace service::command::entities
