#pragma once

#include <cstdint>
#include <string_view>

#include "service/common/vpn/vpn.message.h"

namespace service::vpn::persistence {

// Redis sorted-set mappings used by VPN business operations:
// message::vpn::desktopSessionKey(peerId): connection ID -> Redis-clock expiry.
// message::vpn::hubScheduleKey(instanceId): desktop/retry -> actual deadline,
// initialized -> +inf. kHubSchedule*Script implements atomic claim/recovery,
// which cannot be expressed as Redis ORM hash entities. The schedule's 10-minute
// TTL reclaims keys of exited instances; active claims/retries renew it.
// Both deadline Lua reads return this pair of integer milliseconds. A zero
// deadline means no active member; the Redis clock avoids host clock skew.
struct DeadlineSnapshot final {
    std::int64_t redisNowMs{};
    std::int64_t deadlineMs{};
};

// A finite score is an actual desktop expiry, failed attempt, or claim recovery
// deadline. The +inf sentinel makes startup initialization once-per-instance.
inline constexpr std::string_view kHubScheduleUpdateScript = R"lua(
local time=redis.call('TIME')
local now=time[1]*1000+math.floor(time[2]/1000)
local action=ARGV[1]
if action=='initialize' then
  if redis.call('ZSCORE',KEYS[1],'initialized') then return 0 end
  redis.call('ZADD',KEYS[1],'+inf','initialized',now,'retry')
elseif action=='trigger' then
  local last=tonumber(redis.call('ZSCORE',KEYS[1],'auth_trigger') or '0')
  if last>0 and now-last<1000 then return 0 end
  redis.call('ZADD',KEYS[1],now,'auth_trigger',now,'retry')
elseif action=='attempt' or action=='failed' then
  redis.call('ZADD',KEYS[1],now+300000,'retry')
else
  redis.call('ZREM',KEYS[1],'retry')
end
if action=='complete' or action=='failed' then
  if ARGV[2]~='' then redis.call('ZADD',KEYS[1],ARGV[2],'desktop')
  else redis.call('ZREM',KEYS[1],'desktop') end
end
redis.call('PEXPIRE',KEYS[1],600000)
redis.call('PUBLISH',KEYS[2],'changed')
return 1
)lua";

inline constexpr std::string_view kHubScheduleReadScript = R"lua(
local time=redis.call('TIME')
local now=time[1]*1000+math.floor(time[2]/1000)
local items=redis.call('ZRANGEBYSCORE',KEYS[1],'-inf','9007199254740991','WITHSCORES')
for i=1,#items,2 do
  if items[i]~='auth_trigger' then return {now,tonumber(items[i+1]) or 0} end
end
return {now,0}
)lua";

// Leave the claimed member in place at a recovery deadline until reconciliation
// acknowledges the entire operation. An exception/crash never drops the work.
inline constexpr std::string_view kHubScheduleClaimScript = R"lua(
local time=redis.call('TIME')
local now=time[1]*1000+math.floor(time[2]/1000)
local due=redis.call('ZRANGEBYSCORE',KEYS[1],'-inf',now)
local claimed=0
for _,member in ipairs(due) do
  if member~='auth_trigger' then
    redis.call('ZADD',KEYS[1],now+300000,member)
    claimed=1
  end
end
if claimed==0 then return 0 end
redis.call('PEXPIRE',KEYS[1],600000)
redis.call('PUBLISH',KEYS[2],'claimed')
return 1
)lua";

} // namespace service::vpn::persistence
