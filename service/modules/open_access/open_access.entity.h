#pragma once

#include <cstdint>
#include <string>
#include <string_view>

#include <ruvia/db_entity.h>

#include "service/modules/open_access/open_access.tables.entity.h"

namespace service::open_access::entities {

RUVIA_DB_PROJECTION(MqttOwner, RUVIA_DB_COLUMN(access_key_id, std::string), RUVIA_DB_COLUMN(has_password, bool));

RUVIA_DB_PROJECTION(AccessPage, RUVIA_DB_COLUMN(payload, std::string));

RUVIA_DB_PROJECTION(DeviceSummary, RUVIA_DB_COLUMN(name, std::string), RUVIA_DB_COLUMN(code, std::string));

RUVIA_DB_PROJECTION(MqttListRow, RUVIA_DB_COLUMN(id, std::string), RUVIA_DB_COLUMN(access_key_id, std::string), RUVIA_DB_COLUMN(access_key_name, std::string), RUVIA_DB_COLUMN(name, std::string), RUVIA_DB_COLUMN(broker_url, std::string), RUVIA_DB_COLUMN(status, std::string), RUVIA_DB_COLUMN(timeout_seconds, std::int64_t), RUVIA_DB_COLUMN(event_types, std::string), RUVIA_DB_COLUMN(username, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(has_password, bool), RUVIA_DB_COLUMN(last_triggered_at, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(last_success_at, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(last_failure_at, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(last_error, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(created_at, std::string), RUVIA_DB_COLUMN(updated_at, std::string));

inline constexpr std::string_view kLoadSessionScript = R"lua(
local version = redis.call('GET', KEYS[1])
if not version then return nil end
return redis.call('HGET', ARGV[2] .. version, ARGV[1])
)lua";

} // namespace service::open_access::entities
