#pragma once

#include <chrono>
#include <string_view>

namespace service::live::session::persistence {

inline constexpr std::chrono::seconds kTtl = std::chrono::hours(24);
inline constexpr std::string_view kScopeField{ "scope" };

inline constexpr std::string_view kInitializeScript = R"lua(
redis.call('HSET', KEYS[1], 'owner', ARGV[1], 'endpoint', ARGV[2], 'scope', '{}')
return redis.call('EXPIRE', KEYS[1], ARGV[3])
)lua";

// Authorize, replace the complete scope and notify in one Redis operation.
// Missing/expired sessions must never be recreated by a PUT.
inline constexpr std::string_view kPublishScopeScript = R"lua(
local owner = redis.call('HGET', KEYS[1], 'owner')
local endpoint = redis.call('HGET', KEYS[1], 'endpoint')
if owner ~= ARGV[1] or endpoint ~= ARGV[2] then
    return 0
end
redis.call('HSET', KEYS[1], 'scope', ARGV[3])
redis.call('EXPIRE', KEYS[1], ARGV[4])
return redis.call('PUBLISH', KEYS[2], '')
)lua";

} // namespace service::live::session::persistence
