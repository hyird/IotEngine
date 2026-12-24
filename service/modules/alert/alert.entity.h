#pragma once

#include <cstdint>
#include <string>

#include <ruvia/db_entity.h>

#include "service/modules/alert/alert.tables.entity.h"

namespace service::alert::entities {

RUVIA_DB_ENTITY(AlertTemplateEntity, "alert_template", RUVIA_DB_COLUMN(id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }), RUVIA_DB_COLUMN(name, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 128 }), RUVIA_DB_COLUMN(category, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .nullable_ = true, .length_ = 64 }), RUVIA_DB_COLUMN(description, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .nullable_ = true, .length_ = 500 }), RUVIA_DB_COLUMN(severity, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 20 }), RUVIA_DB_COLUMN(conditions, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::jsonb }), RUVIA_DB_COLUMN(logic, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 8, .default_expression_ = ruvia::fixed_string{ "'and'::character varying" } }), RUVIA_DB_COLUMN(silence_duration, std::int32_t, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::integer, .default_expression_ = ruvia::fixed_string{ "300" } }), RUVIA_DB_COLUMN(recovery_condition, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 32, .default_expression_ = ruvia::fixed_string{ "'reverse'::character varying" } }), RUVIA_DB_COLUMN(recovery_wait_seconds, std::int32_t, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::integer, .default_expression_ = ruvia::fixed_string{ "60" } }), RUVIA_DB_COLUMN(applicable_protocols, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::jsonb, .default_expression_ = ruvia::fixed_string{ "'[]'::jsonb" } }), RUVIA_DB_COLUMN(protocol_config_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .nullable_ = true }), RUVIA_DB_COLUMN(created_by, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid }), RUVIA_DB_COLUMN(created_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "now()" } }), RUVIA_DB_COLUMN(updated_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "now()" } }), RUVIA_DB_COLUMN(deleted_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .nullable_ = true }));

RUVIA_DB_PROJECTION(AlertRuleChange, RUVIA_DB_COLUMN(enabled, bool), RUVIA_DB_COLUMN(changed, bool));
RUVIA_DB_PROJECTION(AlertRecordSnapshot, RUVIA_DB_COLUMN(id, std::string), RUVIA_DB_COLUMN(json, std::string));
RUVIA_DB_PROJECTION(AlertPageRow, RUVIA_DB_COLUMN(total, std::int64_t), RUVIA_DB_COLUMN(id, ruvia::uuid, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(json, std::string, ruvia::db_column_options{ .nullable_ = true }));

} // namespace service::alert::entities
