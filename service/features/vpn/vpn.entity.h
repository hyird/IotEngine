#pragma once

#include <cstdint>
#include <string_view>

#include "service/common/vpn/vpn.message.h"

namespace service::vpn::persistence {

// Desktop session ZSETs and the Hub schedule use Redis-clock milliseconds.
// A zero deadline means no active work.
struct DeadlineSnapshot final {
    std::int64_t redisNowMs{};
    std::int64_t deadlineMs{};
};

// A trigger is a level, not a timestamp-based debounce. Claim clears only the
// pending work it observed. A subsequent trigger stays pending through success,
// failure and lease recovery, even when Redis TIME has not advanced.
inline constexpr std::string_view kHubScheduleUpdateScript = R"lua(
local action,owner,desktop=ARGV[1],ARGV[2],tonumber(ARGV[3])
local time=redis.call('TIME')
local now=time[1]*1000+math.floor(time[2]/1000)
local active=redis.call('HGET',KEYS[1],'owner')
if action=='initialize' or action=='trigger' then
  if action=='initialize' and not redis.call('SET',KEYS[3],'1','NX','EX',600) then return 0 end
  if redis.call('HSETNX',KEYS[1],'pending',now)==0 then return 0 end
elseif action=='complete' or action=='failed' then
  if not owner or active~=owner or tonumber(redis.call('HGET',KEYS[1],'lease'))<=now then return 0 end
  if ARGV[3]~='' and (not desktop or desktop<=0 or desktop>9007199254740991) then
    return redis.error_reply('invalid VPN desktop deadline')
  end
  redis.call('HDEL',KEYS[1],'owner','lease')
  if action=='failed' then redis.call('HSET',KEYS[1],'retry',now+5000) end
  if desktop then redis.call('HSET',KEYS[1],'desktop',desktop) end
else
  return redis.error_reply('invalid VPN schedule action')
end
redis.call('PUBLISH',KEYS[2],'changed')
return 1
)lua";

// While an owner is working, wait for its completion notification or lease
// deadline. Pending work cannot cause a busy loop on the other Workers.
inline constexpr std::string_view kHubScheduleReadScript = R"lua(
local time=redis.call('TIME')
local now=time[1]*1000+math.floor(time[2]/1000)
local fields=redis.call('HMGET',KEYS[1],'lease','pending','desktop','retry')
if fields[1] then return {now,tonumber(fields[1])} end
local deadline=math.min(tonumber(fields[2]) or math.huge,tonumber(fields[3]) or math.huge,tonumber(fields[4]) or math.huge)
return {now,deadline==math.huge and 0 or deadline}
)lua";

// Return 1 for ownership, 0 for idle, or a negative remaining lease for a
// contending synchronous RPC. Persist its request before it waits. Deleting
// the final hash member on success leaves no key or timer to maintain.
inline constexpr std::string_view kHubScheduleClaimScript = R"lua(
local owner,mode=ARGV[1],ARGV[2]
if not owner or owner=='' or (mode~='due' and mode~='direct' and mode~='waiting') then
  return redis.error_reply('invalid VPN claim')
end
local time=redis.call('TIME')
local now=time[1]*1000+math.floor(time[2]/1000)
local fields=redis.call('HMGET',KEYS[1],'lease','pending','desktop','retry')
local lease=tonumber(fields[1])
if lease and lease>now then
  if mode=='direct' then
    redis.call('HSETNX',KEYS[1],'pending',now)
  end
  return mode=='due' and 0 or now-lease
end
if not lease and mode=='due' and not fields[2] and
   (tonumber(fields[3]) or math.huge)>now and (tonumber(fields[4]) or math.huge)>now then return 0 end
redis.call('HSET',KEYS[1],'owner',owner,'lease',now+30000)
redis.call('HDEL',KEYS[1],'pending','retry','desktop')
redis.call('PUBLISH',KEYS[2],'claimed')
return 1
)lua";

} // namespace service::vpn::persistence
