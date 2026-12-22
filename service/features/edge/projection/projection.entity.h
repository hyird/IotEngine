#pragma once

#include <string_view>

namespace service::edge::projector_stream {

// KEYS[1]=lease, KEYS[2]=data stream, KEYS[3]=registry, KEYS[4]=data input channel.
inline constexpr std::string_view kFencedPublishScript = R"lua(
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
-- Data entries may not be trimmed before the projector persists them.  A full
-- queue rejects the device message atomically; the caller then withholds its
-- protocol acknowledgement and retries after reconnecting.
if redis.call('XLEN', KEYS[2]) >= tonumber(ARGV[2]) then return 0 end
local arguments = {'*'}
for index = 3, #ARGV do arguments[#arguments + 1] = ARGV[index] end
local id = redis.call('XADD', KEYS[2], unpack(arguments))
redis.call('SADD', KEYS[3], KEYS[2])
redis.call('PUBLISH', KEYS[4], id)
return id
)lua";

} // namespace service::edge::projector_stream

namespace service::edge::projection {

// SET NX: establishes a Worker lease or a recovery lease of an expired owner.
inline constexpr std::string_view kClaimLeaseScript = R"lua(
if not redis.call('SET', KEYS[1], ARGV[1], 'PX', ARGV[2], 'NX') then return 0 end
local now = redis.call('TIME')
redis.call('ZADD', KEYS[2], now[1] * 1000 + math.floor(now[2] / 1000) + tonumber(ARGV[2]), ARGV[3])
return 1
)lua";

// Token-checked renewal; never recreates an expired lease.
inline constexpr std::string_view kRenewLeaseScript = R"lua(
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
redis.call('PEXPIRE', KEYS[1], ARGV[2])
local now = redis.call('TIME')
redis.call('ZADD', KEYS[2], now[1] * 1000 + math.floor(now[2] / 1000) + tonumber(ARGV[2]), ARGV[3])
return 1
)lua";

inline constexpr std::string_view kReleaseLeaseScript = R"lua(
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
return redis.call('DEL', KEYS[1])
)lua";

// Deletes a recovered Stream only after it is empty and has no pending entries.
inline constexpr std::string_view kEraseDeadStreamScript = R"lua(
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
if redis.call('EXISTS', KEYS[2]) ~= 0 then
  if redis.call('XLEN', KEYS[2]) ~= 0 then return 0 end
  local groups = redis.call('XINFO', 'GROUPS', KEYS[2])
  for _, group in ipairs(groups) do
    for index = 1, #group, 2 do
      if group[index] == 'pending' and tonumber(group[index + 1]) > 0 then
        return 0
      end
    end
  end
  redis.call('DEL', KEYS[2])
end
redis.call('DEL', KEYS[1])
redis.call('SREM', KEYS[3], KEYS[2])
redis.call('ZREM', KEYS[4], KEYS[2])
return 1
)lua";

// Acknowledges projected entries only while the consuming lease is still owned.
inline constexpr std::string_view kAcknowledgeFencedScript = R"lua(
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
local group = ARGV[2]
local removed = 0
for index = 3, #ARGV do
  redis.call('XACK', KEYS[2], group, ARGV[index])
  redis.call('XDEL', KEYS[2], ARGV[index])
  removed = removed + redis.call('ZREM', KEYS[3], ARGV[index])
end
if removed > 0 then redis.call('PUBLISH', KEYS[4], 'changed') end
return 1
)lua";

// Bootstraps existing registered Streams once on startup, preserving live leases.
inline constexpr std::string_view kSeedRecoveryDeadlineScript = R"lua(
if redis.call('EXISTS', KEYS[2]) == 0 then
  redis.call('SREM', KEYS[1], KEYS[2])
  redis.call('ZREM', KEYS[4], KEYS[2])
  return 0
end
local now = redis.call('TIME')
local ttl = math.max(0, redis.call('PTTL', KEYS[3]))
return redis.call('ZADD', KEYS[4], 'NX', now[1] * 1000 + math.floor(now[2] / 1000) + ttl, KEYS[2])
)lua";

inline constexpr std::string_view kDueRecoveryStreamsScript = R"lua(
local now = redis.call('TIME')
return redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', now[1] * 1000 + math.floor(now[2] / 1000), 'LIMIT', 0, 128)
)lua";

inline constexpr std::string_view kNextRecoveryDeadlineScript = R"lua(
local first = redis.call('ZRANGE', KEYS[1], 0, 0, 'WITHSCORES')
if #first == 0 then return 0 end
local now = redis.call('TIME')
return math.max(1, tonumber(first[2]) - now[1] * 1000 - math.floor(now[2] / 1000))
)lua";

} // namespace service::edge::projection
