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
if #KEYS == 0 or #KEYS > 128 or #ARGV ~= #KEYS then error('invalid target lease batch') end
local result = {}
for i,key in ipairs(KEYS) do
    if ARGV[i] == '' then error('missing target owner') end
    result[i] = redis.call('GET',key) == ARGV[i] and 1 or 0
end
for i,key in ipairs(KEYS) do
    if result[i] == 1 then redis.call('PEXPIRE',key,15000) end
end
return result
)lua";

inline constexpr std::string_view kReleaseTargetScript = R"lua(
if redis.call('GET',KEYS[1])==ARGV[1] then
  redis.call('DEL',KEYS[1])
  return 1
end
return 0
)lua";

inline constexpr std::string_view kRetainLinkOwnershipScript = R"lua(
if #KEYS == 0 or #KEYS > 256 or #ARGV ~= 1 or ARGV[1] == '' then error('invalid link lease batch') end
-- Validate every key before the first write. GET rejects non-string owners.
local result = {}
for i,key in ipairs(KEYS) do
    local owner = redis.call('GET',key)
    if not owner or owner == ARGV[1] then
        result[i] = 0
    else
        -- Encode a foreign TTL separately from the grant, including PTTL 0 and -1.
        result[i] = redis.call('PTTL',key) + 3
    end
end
for i,key in ipairs(KEYS) do
    if result[i] == 0 then redis.call('SET',key,ARGV[1],'PX',15000) end
end
return result
)lua";

} // namespace service::collector::ownership
