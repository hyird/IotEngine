#pragma once

#include <cstdint>
#include <string>
#include <string_view>

#include <ruvia/db_entity.h>

namespace service::edge::persistence {

RUVIA_DB_PROJECTION(DebugLink, RUVIA_DB_COLUMN(debug_enabled, bool), RUVIA_DB_COLUMN(node_name, std::string, ruvia::db_column_options{ .nullable_ = true }));

RUVIA_DB_PROJECTION(
    FirmwareCleanupSchedule,
    RUVIA_DB_COLUMN(id, std::string),
    RUVIA_DB_COLUMN(storage_path, std::string),
    RUVIA_DB_COLUMN(active_tasks, std::int64_t),
    RUVIA_DB_COLUMN(age_ms, std::int64_t)
);

} // namespace service::edge::persistence

namespace service::edge::gateway {

// 已经发出的唤醒或心跳可能晚于换代。旧连接不能从新连接的队列取走任何内容。
inline constexpr std::string_view kTakeQueuedScript = R"lua(
if redis.call('GET',KEYS[1]) ~= ARGV[1] then return 0 end
return redis.call('LPOP',KEYS[2])
)lua";

inline constexpr std::string_view kSaveLogResultScript = R"lua(
redis.call('SET', KEYS[1], ARGV[1], 'EX', 60)
if ARGV[2] == '1' then
  redis.call('SET', KEYS[2], ARGV[1])
  redis.call('PUBLISH', KEYS[3], ARGV[3])
end
return redis.call('PUBLISH', KEYS[1], '')
)lua";

inline constexpr std::string_view kSaveNodeResultScript = R"lua(
redis.call('SET', KEYS[1], ARGV[1], 'EX', 60)
return redis.call('PUBLISH', KEYS[1], '')
)lua";

} // namespace service::edge::gateway
