#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

#include <ruvia/db_entity.h>

namespace service::edge::persistence {

RUVIA_DB_PROJECTION(DebugLink, RUVIA_DB_COLUMN(debug_enabled, bool), RUVIA_DB_COLUMN(node_name, std::string, ruvia::db_column_options{ .nullable_ = true }));

RUVIA_DB_PROJECTION(FirmwareCleanupSchedule, RUVIA_DB_COLUMN(storage_path, std::string), RUVIA_DB_COLUMN(active_tasks, std::int64_t), RUVIA_DB_COLUMN(delay_ms, std::int64_t));

} // namespace service::edge::persistence

namespace service::edge::gateway {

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

// 认证投影使用 Redis String 存储 nodeId|status；固定 Hash ORM 无法读取此标量格式。
struct EnrollmentRecord final {
    std::string nodeId;
    std::string status;

    static std::optional<EnrollmentRecord> decode(std::string_view value) {
        const auto separator = value.find('|');
        if (separator == std::string_view::npos) {
            return std::nullopt;
        }
        return EnrollmentRecord{ std::string(value.substr(0, separator)),
                                 std::string(value.substr(separator + 1)) };
    }
};

} // namespace service::edge::gateway
