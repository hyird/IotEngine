#pragma once

#include <cstdint>
#include <string>
#include <string_view>

#include <ruvia/db_entity.h>

namespace service::alert::persistence {

// A projection computed from an earlier database snapshot must never replace
// a newer one. The revision changes even if the set of devices did not.
inline constexpr std::string_view kRefreshScript = R"lua(
if (redis.call('GET', KEYS[3]) or '') ~= ARGV[1] then return 0 end
redis.call('DEL', KEYS[1])
for i = 4, #ARGV do redis.call('SADD', KEYS[1], ARGV[i]) end
redis.call('SET', KEYS[2], ARGV[3])
redis.call('SET', KEYS[3], ARGV[2])
return 1
)lua";

RUVIA_DB_ENTITY(
    AlertStateEntity,
    "alert_state",
    RUVIA_DB_COLUMN(rule_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }),
    RUVIA_DB_COLUMN(matched, bool, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::boolean, .default_expression_ = ruvia::fixed_string{ "false" } }),
    RUVIA_DB_COLUMN(recovery_started_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .nullable_ = true }),
    RUVIA_DB_COLUMN(next_offline_at_ms, std::int64_t, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::big_int, .nullable_ = true }),
    RUVIA_DB_COLUMN(updated_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "now()" } })
);

RUVIA_DB_PROJECTION(RuleDevice, RUVIA_DB_COLUMN(device_id, std::string), RUVIA_DB_COLUMN(offline, bool));
RUVIA_DB_PROJECTION(RuleDefinition, RUVIA_DB_COLUMN(id, std::string), RUVIA_DB_COLUMN(device_id, std::string), RUVIA_DB_COLUMN(version, std::string), RUVIA_DB_COLUMN(conditions, std::string), RUVIA_DB_COLUMN(logic, std::string));
RUVIA_DB_PROJECTION(Cursor, RUVIA_DB_COLUMN(device_id, std::string), RUVIA_DB_COLUMN(alert_message_id, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(activity, std::int64_t), RUVIA_DB_COLUMN(alert_data, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(alert_previous_data, std::string, ruvia::db_column_options{ .nullable_ = true }));

} // namespace service::alert::persistence
