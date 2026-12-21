#pragma once

#include <cstdint>
#include <string>

#include <ruvia/db_entity.h>
#include <ruvia/db_query.h>

#include "service/common/ops.entity.h"
#include "service/features/configuration/configuration.entity.h"

namespace service::alert::persistence {

using service::common::entities::AlertRuleEntity;
using service::common::entities::OpenAlertRecordEntity;

RUVIA_DB_ENTITY(AlertEvaluationReceiptEntity, "alert_evaluation_receipt", RUVIA_DB_COLUMN(message_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }), RUVIA_DB_COLUMN(device_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid }), RUVIA_DB_COLUMN(created_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "now()" } }));

RUVIA_DB_ENTITY(AlertEventOutboxEntity, "alert_event_outbox", RUVIA_DB_COLUMN(event_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }), RUVIA_DB_COLUMN(event_type, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .primary_key_ = true, .length_ = 64 }), RUVIA_DB_COLUMN(rule_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid }), RUVIA_DB_COLUMN(device_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid }), RUVIA_DB_COLUMN(device_code, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 255, .default_expression_ = ruvia::fixed_string{ "''::character varying" } }), RUVIA_DB_COLUMN(occurred_at_ms, std::int64_t, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::big_int }), RUVIA_DB_COLUMN(data, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::jsonb }), RUVIA_DB_COLUMN(created_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "now()" } }));

RUVIA_DB_ENTITY(AlertInputStateEntity, "alert_input_state", RUVIA_DB_COLUMN(device_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }), RUVIA_DB_COLUMN(observed_at_ms, std::int64_t, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::big_int }), RUVIA_DB_COLUMN(message_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid }), RUVIA_DB_COLUMN(data, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::jsonb }), RUVIA_DB_COLUMN(previous_data, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::jsonb }));

RUVIA_DB_ENTITY(AlertRuleStateEntity, "alert_rule_state", RUVIA_DB_COLUMN(rule_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }), RUVIA_DB_COLUMN(matched, bool, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::boolean, .default_expression_ = ruvia::fixed_string{ "false" } }), RUVIA_DB_COLUMN(recovery_started_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .nullable_ = true }), RUVIA_DB_COLUMN(last_evaluated_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "now()" } }), RUVIA_DB_COLUMN(updated_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "now()" } }));

RUVIA_DB_PROJECTION(RuleMetadata, RUVIA_DB_COLUMN(device_id, std::string), RUVIA_DB_COLUMN(rule_id, std::string), RUVIA_DB_COLUMN(duration_seconds, std::int64_t, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(observed_at_ms, std::int64_t, ruvia::db_column_options{ .nullable_ = true }));

RUVIA_DB_PROJECTION(RuleEvaluation, RUVIA_DB_COLUMN(input_sequence, std::int64_t), RUVIA_DB_COLUMN(id, std::string), RUVIA_DB_COLUMN(name, std::string), RUVIA_DB_COLUMN(severity, std::string), RUVIA_DB_COLUMN(device_id, std::string), RUVIA_DB_COLUMN(device_code, std::string), RUVIA_DB_COLUMN(matched, bool, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(silence_duration, std::int64_t), RUVIA_DB_COLUMN(recovery_condition, std::string), RUVIA_DB_COLUMN(recovery_wait_seconds, std::int64_t), RUVIA_DB_COLUMN(data, std::string));

} // namespace service::alert::persistence
