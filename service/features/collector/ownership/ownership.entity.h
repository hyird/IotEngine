#pragma once

#include <string_view>

namespace service::collector::ownership {

inline constexpr std::string_view kRetainTargetScript = R"lua(
local current=redis.call('GET',KEYS[1])
if current and current~=ARGV[1] then return 0 end
redis.call('SET',KEYS[1],ARGV[1],'PX',15000)
return 1
)lua";

inline constexpr std::string_view kRenewTargetScript = R"lua(
if redis.call('GET',KEYS[1])~=ARGV[1] then return 0 end
return redis.call('PEXPIRE',KEYS[1],15000)
)lua";

inline constexpr std::string_view kReleaseTargetScript = R"lua(
if redis.call('GET',KEYS[1])==ARGV[1] then
  redis.call('DEL',KEYS[1])
  return 1
end
return 0
)lua";

inline constexpr std::string_view kRetainLinkOwnershipScript = R"lua(
local owner=redis.call('GET',KEYS[1])
if owner and owner~=ARGV[1] then return {0,redis.call('PTTL',KEYS[1])} end
redis.call('SET',KEYS[1],ARGV[1],'PX',15000)
return {1,redis.call('PTTL',KEYS[1])}
)lua";

} // namespace service::collector::ownership
