#pragma once

#include <cstdint>
#include <string>
#include <string_view>

#include <ruvia/db_entity.h>
#include <ruvia/db_query.h>

#include "service/common/device.entity.h"
#include "service/common/ops.entity.h"

namespace service::alert::persistence {

// Read all dynamic runtime fields before replacing the last working projection.
// The generation is compared before any mutation, including for an empty set.
inline constexpr std::string_view kRefreshScript = R"lua(
if (redis.call('GET', KEYS[3]) or '') ~= ARGV[1] then return 0 end
local previous = redis.call('SMEMBERS', KEYS[4])
local had_deadlines = redis.call('ZCARD', KEYS[5]) > 0
local devices = tonumber(ARGV[3])
local first = 5 + devices
local offline = tonumber(ARGV[first - 1])
if not offline or #ARGV ~= first - 1 + offline * 5 then return redis.error_reply('invalid alert metadata') end
local deadlines = {}
for i = first, #ARGV, 5 do
  local duration, deadline = tonumber(ARGV[i+2]), tonumber(ARGV[i+3])
  if not duration or not deadline then return redis.error_reply('invalid alert deadline') end
  local observed = tonumber(redis.call('HGET', ARGV[i+4], 'last_report_at_ms'))
  deadlines[i] = observed and math.max(deadline, observed + duration) or deadline
end
for _, key in ipairs(previous) do redis.call('DEL', key) end
redis.call('DEL', KEYS[1], KEYS[4], KEYS[5])
for i = 4, first - 2 do redis.call('SADD', KEYS[1], ARGV[i]) end
for i = first, #ARGV, 5 do
  redis.call('HSET', ARGV[i], ARGV[i+1], ARGV[i+2])
  redis.call('SADD', KEYS[4], ARGV[i])
  redis.call('ZADD', KEYS[5], deadlines[i], ARGV[i+1])
end
redis.call('SET', KEYS[2], offline > 0 and '1' or '0')
redis.call('SET', KEYS[3], ARGV[2])
if had_deadlines or offline > 0 then redis.call('PUBLISH', KEYS[6], '1') end
return 1
)lua";

using service::common::entities::AlertRuleEntity;
using service::common::entities::OpenAlertRecordEntity;

RUVIA_DB_ENTITY(AlertEvaluationReceiptEntity, "alert_evaluation_receipt", RUVIA_DB_COLUMN(message_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }), RUVIA_DB_COLUMN(device_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid }), RUVIA_DB_COLUMN(created_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "now()" } }));

RUVIA_DB_ENTITY(AlertEventOutboxEntity, "alert_event_outbox", RUVIA_DB_COLUMN(event_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }), RUVIA_DB_COLUMN(event_type, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .primary_key_ = true, .length_ = 64 }), RUVIA_DB_COLUMN(rule_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid }), RUVIA_DB_COLUMN(device_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid }), RUVIA_DB_COLUMN(device_code, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 255, .default_expression_ = ruvia::fixed_string{ "''::character varying" } }), RUVIA_DB_COLUMN(occurred_at_ms, std::int64_t, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::big_int }), RUVIA_DB_COLUMN(data, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::jsonb }), RUVIA_DB_COLUMN(created_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "now()" } }));

RUVIA_DB_ENTITY(AlertInputStateEntity, "alert_input_state", RUVIA_DB_COLUMN(device_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }), RUVIA_DB_COLUMN(observed_at_ms, std::int64_t, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::big_int }), RUVIA_DB_COLUMN(message_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid }), RUVIA_DB_COLUMN(data, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::jsonb }), RUVIA_DB_COLUMN(previous_data, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::jsonb }));

RUVIA_DB_ENTITY(AlertRuleStateEntity, "alert_rule_state", RUVIA_DB_COLUMN(rule_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }), RUVIA_DB_COLUMN(matched, bool, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::boolean, .default_expression_ = ruvia::fixed_string{ "false" } }), RUVIA_DB_COLUMN(recovery_started_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .nullable_ = true }), RUVIA_DB_COLUMN(last_evaluated_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "now()" } }), RUVIA_DB_COLUMN(updated_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "now()" } }));

RUVIA_DB_PROJECTION(RuleMetadata, RUVIA_DB_COLUMN(device_id, std::string), RUVIA_DB_COLUMN(rule_id, std::string), RUVIA_DB_COLUMN(duration_seconds, std::int64_t, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(observed_at_ms, std::int64_t, ruvia::db_column_options{ .nullable_ = true }));

RUVIA_DB_PROJECTION(RuleEvaluation, RUVIA_DB_COLUMN(input_sequence, std::int64_t), RUVIA_DB_COLUMN(id, std::string), RUVIA_DB_COLUMN(name, std::string), RUVIA_DB_COLUMN(severity, std::string), RUVIA_DB_COLUMN(device_id, std::string), RUVIA_DB_COLUMN(device_code, std::string), RUVIA_DB_COLUMN(matched, bool, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(silence_duration, std::int64_t), RUVIA_DB_COLUMN(recovery_condition, std::string), RUVIA_DB_COLUMN(recovery_wait_seconds, std::int64_t), RUVIA_DB_COLUMN(data, std::string));

} // namespace service::alert::persistence
