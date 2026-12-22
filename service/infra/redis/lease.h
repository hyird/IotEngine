#pragma once

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <string>
#include <string_view>

#include <ruvia/redis_executor.h>
#include <ruvia/task.h>

#include "service/infra/redis/commands.h"

namespace service::infra::redis {

class KeyLease final {
  public:
    static inline constexpr std::string_view kRenewIfOwnedScript = R"lua(
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('PEXPIRE', KEYS[1], ARGV[2])
end
return 0
)lua";

    static inline constexpr std::string_view kReleaseIfOwnedScript = R"lua(
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('DEL', KEYS[1])
end
return 0
)lua";

    template <typename Redis>
    static ruvia::task<bool> acquire(
        const Redis& redis,
        std::string_view key,
        std::string_view ownerToken,
        std::chrono::milliseconds ttl
    ) {
        const auto status = co_await redis.set(
            key,
            ownerToken,
            {
                .condition_ = ruvia::redis_set_condition::if_absent,
                .expiration_ = ruvia::redis_set_expiration::expires_after(ttl),
            }
        );
        co_return status.applied();
    }

    template <typename Redis>
    static ruvia::task<bool> renewIfOwned(
        const Redis& redis,
        std::string_view key,
        std::string_view ownerToken,
        std::chrono::milliseconds ttl
    ) {
        const auto ttlText = std::to_string(std::max<std::int64_t>(1, ttl.count()));
        const std::string_view keys[]{ key };
        const std::string_view args[]{ ownerToken, ttlText };
        static const ruvia::redis_script script{ kRenewIfOwnedScript };
        const auto reply = co_await redis.eval_script(script, keys, args);
        if (reply.kind() != ruvia::redis_value::kind_type::integer) {
            throwReplyError("lease renew", reply);
        }
        co_return reply.integer() != 0;
    }

    template <typename Redis>
    static ruvia::task<bool> releaseIfOwned(const Redis& redis, std::string_view key, std::string_view ownerToken) {
        const std::string_view keys[]{ key };
        const std::string_view args[]{ ownerToken };
        static const ruvia::redis_script script{ kReleaseIfOwnedScript };
        const auto reply = co_await redis.eval_script(script, keys, args);
        if (reply.kind() != ruvia::redis_value::kind_type::integer) {
            throwReplyError("lease release", reply);
        }
        co_return reply.integer() != 0;
    }
};

} // namespace service::infra::redis
