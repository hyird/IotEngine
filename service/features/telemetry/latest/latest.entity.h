#pragma once

#include <cstdint>
#include <string>
#include <string_view>

#include <ruvia/db_entity.h>
#include <ruvia/db_query.h>

#include "service/common/collector/collector.message.h"

namespace service::telemetry::latest::persistence {

RUVIA_DB_PROJECTION(DeviceMetadata, RUVIA_DB_COLUMN(id, std::string), RUVIA_DB_COLUMN(device_code, std::string), RUVIA_DB_COLUMN(online_window_ms, std::int64_t));

RUVIA_DB_PROJECTION(PointMetadata, RUVIA_DB_COLUMN(device_id, std::string), RUVIA_DB_COLUMN(id, std::string), RUVIA_DB_COLUMN(name, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(value, std::string), RUVIA_DB_COLUMN(access, std::string), RUVIA_DB_COLUMN(dataType, std::string), RUVIA_DB_COLUMN(unit, std::string), RUVIA_DB_COLUMN(visible, bool), RUVIA_DB_COLUMN(quality, std::string), RUVIA_DB_COLUMN(decimals, std::int64_t), RUVIA_DB_COLUMN(group, std::string), RUVIA_DB_COLUMN(encode, std::string), RUVIA_DB_COLUMN(sort, std::int64_t), RUVIA_DB_COLUMN(protocol, std::string), RUVIA_DB_COLUMN(observedAt, std::int64_t, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(sequence, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(updatedAt, std::int64_t), RUVIA_DB_COLUMN(source, std::string));

// 元数据刷新期间仍可收到上报。Lua 只做原文比较和写入，避免 cjson 对旧点值做 double 往返。
inline constexpr std::string_view kRefreshElementMetadataScript = R"lua(
local current = redis.call('HGET', KEYS[1], ARGV[1]) or ''
if current ~= ARGV[2] then return current end
redis.call('HSET', KEYS[1], ARGV[1], ARGV[3])
return 1
)lua";

// 连接截止索引只保存设备 ID 与 Redis 时钟截止值；跨键 TTL 检查及
// 到期认领需要 Lua，ORM 无法原子认领索引并发布一次状态变化。
struct DeviceConnectionDeadline final {
    static std::string key() {
        return std::string(service::message::collector::kConnectionDeadlinesKey);
    }

    static constexpr std::string_view eraseScript = R"lua(
redis.call('DEL', KEYS[1])
redis.call('ZREM', KEYS[2], ARGV[1])
return 1
)lua";

    static constexpr std::string_view expireScript = R"lua(
local clock = redis.call('TIME')
local now = tonumber(clock[1]) * 1000 + math.floor(tonumber(clock[2]) / 1000)
local due = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', now, 'LIMIT', 0, 1000)
local expired = {}
for _, device_id in ipairs(due) do
  local ttl = redis.call('PTTL', ARGV[1] .. device_id)
  if ttl > 0 then
    redis.call('ZADD', KEYS[1], now + ttl, device_id)
  elseif redis.call('ZREM', KEYS[1], device_id) == 1 then
    expired[#expired + 1] = device_id
  end
end
if #expired > 0 then
  redis.call('PUBLISH', KEYS[2], table.concat(expired, ','))
end
return #expired
)lua";
};

RUVIA_DB_ENTITY(DeviceLatestValueEntity, "device_latest_value", RUVIA_DB_COLUMN(device_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }), RUVIA_DB_COLUMN(element_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::text, .primary_key_ = true }), RUVIA_DB_COLUMN(value, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::jsonb }), RUVIA_DB_COLUMN(observed_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz }), RUVIA_DB_COLUMN(record_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid }), RUVIA_DB_COLUMN(sequence, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::text, .default_expression_ = ruvia::fixed_string{ "''::text" } }), RUVIA_DB_COLUMN(updated_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "now()" } }));

} // namespace service::telemetry::latest::persistence
