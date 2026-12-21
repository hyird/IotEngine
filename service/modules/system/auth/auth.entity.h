#pragma once

#include <cstdint>
#include <stdexcept>
#include <string>
#include <string_view>

#include <ruvia/db_entity.h>
#include <ruvia/decimal_text.h>

namespace service::auth::entities {

RUVIA_DB_PROJECTION(RefreshSession, RUVIA_DB_COLUMN(user_id, std::string), RUVIA_DB_COLUMN(refresh_token_hash, std::string), RUVIA_DB_COLUMN(token_version, std::int64_t), RUVIA_DB_COLUMN(revoked, bool), RUVIA_DB_COLUMN(expired, bool));

RUVIA_DB_ENTITY(
    AuthSessionEntity,
    "sys_auth_session",
    RUVIA_DB_COLUMN(id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }),
    RUVIA_DB_COLUMN(user_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid }),
    RUVIA_DB_COLUMN(refresh_token_hash, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 64 }),
    RUVIA_DB_COLUMN(token_version, std::int64_t, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::big_int, .default_expression_ = ruvia::fixed_string{ "0" } }),
    RUVIA_DB_COLUMN(expires_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz }),
    RUVIA_DB_COLUMN(revoked_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .nullable_ = true }),
    RUVIA_DB_COLUMN(client_ip, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::text, .default_expression_ = ruvia::fixed_string{ "''::text" } }),
    RUVIA_DB_COLUMN(user_agent, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::text, .default_expression_ = ruvia::fixed_string{ "''::text" } }),
    RUVIA_DB_COLUMN(created_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "now()" } }),
    RUVIA_DB_COLUMN(updated_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "now()" } })
);

RUVIA_DB_ENTITY(
    ResourceGrantEntity,
    "sys_resource_grant",
    RUVIA_DB_COLUMN(id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }),
    RUVIA_DB_COLUMN(subject_type, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 16 }),
    RUVIA_DB_COLUMN(subject_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid }),
    RUVIA_DB_COLUMN(resource_type, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 32 }),
    RUVIA_DB_COLUMN(resource_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 128 }),
    RUVIA_DB_COLUMN(actions, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::jsonb, .default_expression_ = ruvia::fixed_string{ "'[\"read\"]'::jsonb" } }),
    RUVIA_DB_COLUMN(created_by, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .nullable_ = true }),
    RUVIA_DB_COLUMN(created_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "now()" } }),
    RUVIA_DB_COLUMN(updated_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "now()" } })
);

// 首次失败设置过期时间，后续原子递增不延长窗口；Redis ORM 不支持
// INCR 与条件 PEXPIRE 的原子组合，使用此映射维护同一条计数记录。
struct LoginFailureCounter final {
    std::int64_t failures{};

    static LoginFailureCounter decode(std::string_view value) {
        const auto count = ruvia::parse_integer<std::int64_t>(value);
        if (!count || *count < 0) {
            throw std::runtime_error("invalid authentication rate counter");
        }
        return { *count };
    }

    static std::string key(std::string_view scope) {
        return "iot:auth:login-failures:" + std::string(scope);
    }

    static std::string refreshKey(std::string_view clientIp) {
        return "iot:auth:refresh-rate:" + std::string(clientIp);
    }
};

inline constexpr std::string_view kIncrementRateLimitScript = R"lua(
local failures = redis.call('INCR', KEYS[1])
if failures == 1 then redis.call('PEXPIRE', KEYS[1], ARGV[1]) end
return failures
)lua";

} // namespace service::auth::entities
