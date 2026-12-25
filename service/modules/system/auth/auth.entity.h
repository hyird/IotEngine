#pragma once

#include <cstdint>
#include <stdexcept>
#include <string>
#include <string_view>

#include <ruvia/db_entity.h>
#include <ruvia/decimal_text.h>

namespace service::auth::entities {

RUVIA_DB_PROJECTION(RefreshSession, RUVIA_DB_COLUMN(user_id, std::string), RUVIA_DB_COLUMN(refresh_token_hash, std::string), RUVIA_DB_COLUMN(token_version, std::int64_t), RUVIA_DB_COLUMN(revoked, bool), RUVIA_DB_COLUMN(expired, bool));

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
