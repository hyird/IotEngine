#pragma once

#include <cstdint>
#include <string>
#include <string_view>

#include <ruvia/db_entity.h>
#include <ruvia/model_json.h>

#include "service/common/collector/collector.message.h"

namespace service::telemetry::latest::persistence {

RUVIA_MODEL(CheckpointPoint, RUVIA_REQUIRED_FIELD(at, std::int64_t), RUVIA_REQUIRED_FIELD(id, ruvia::model_string), RUVIA_REQUIRED_FIELD(seq, ruvia::model_string), RUVIA_REQUIRED_FIELD(value, ruvia::json_value, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(value_text, ruvia::model_string, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(source, ruvia::model_string, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(name, ruvia::model_string, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(unit, ruvia::model_string, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(dataType, ruvia::model_string, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(visible, bool, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(quality, ruvia::model_string, RUVIA_NULLABLE));

// 同一条 SELECT 获取当前目录、外部 IO 绑定和提交后的检查点；每台设备只传输一次 points。
RUVIA_DB_PROJECTION(LiveCheckpoint, RUVIA_DB_COLUMN(id, std::string), RUVIA_DB_COLUMN(protocol, std::string), RUVIA_DB_COLUMN(config, std::string), RUVIA_DB_COLUMN(io_config, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(derived_config, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(bindings, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(points, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(last_report_at_ms, std::int64_t, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(online_until_ms, std::int64_t, ruvia::db_column_options{ .nullable_ = true }));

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

} // namespace service::telemetry::latest::persistence
