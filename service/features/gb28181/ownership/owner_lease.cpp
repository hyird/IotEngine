#include "service/features/gb28181/ownership/owner_lease.h"

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <stdexcept>
#include <string>

#include <ruvia/decimal_text.h>

#include "service/features/gb28181/gb28181.protocol.h"
#include "service/infra/redis/commands.h"

namespace service::gb28181 {

namespace {

constexpr std::string_view kOwnerLeaseMs{ "15000" };
constexpr std::string_view kOwnerExpiryBatch{ "64" };
constexpr std::string_view kOwnerExpiryProcessingMs{ "30000" };

// Owner leases also maintain the owner deadline set scored by Redis time.  A
// deadline earlier than every tracked deadline wakes Service Workers via the
// shared Pub/Sub wake channel so their expiry wait is recomputed.
// KEYS[1]=owner key, KEYS[2]=owner deadline set, KEYS[3]=owner wake channel.
// ARGV[1]=token, ARGV[2]=previous token ('' claims only a free owner),
// ARGV[3]=lease milliseconds, ARGV[4]=deadline member ('' for session owners).
constexpr std::string_view kClaimOwnerLeaseScript = R"lua(
local function track()
  if ARGV[4] == '' then return end
  local t = redis.call('TIME')
  local deadline = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000) + tonumber(ARGV[3])
  local first = redis.call('ZRANGE', KEYS[2], 0, 0, 'WITHSCORES')
  redis.call('ZADD', KEYS[2], deadline, ARGV[4])
  if #first == 0 or deadline < tonumber(first[2]) then
    redis.call('PUBLISH', KEYS[3], '1')
  end
end
local current = redis.call('GET', KEYS[1])
if current == ARGV[1] then
  redis.call('PEXPIRE', KEYS[1], ARGV[3])
  track()
  return 1
end
if ARGV[2] ~= '' then
  if current ~= ARGV[2] then return 0 end
  redis.call('SET', KEYS[1], ARGV[1], 'PX', ARGV[3])
  track()
  return 1
end
if current then return 0 end
if redis.call('SET', KEYS[1], ARGV[1], 'PX', ARGV[3], 'NX') then
  track()
  return 1
end
return 0
)lua";

// Renewal only moves a deadline later, so it never wakes a Service Worker.
// KEYS[1]=owner key, KEYS[2]=owner deadline set.
// ARGV[1]=token, ARGV[2]=lease milliseconds, ARGV[3]=deadline member ('' for session owners).
constexpr std::string_view kRenewOwnerLeaseScript = R"lua(
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
redis.call('PEXPIRE', KEYS[1], ARGV[2])
if ARGV[3] ~= '' then
  local t = redis.call('TIME')
  redis.call('ZADD', KEYS[2], tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000) + tonumber(ARGV[2]), ARGV[3])
end
return 1
)lua";

// A released owner keeps its deadline unless its offline state is durable, so
// a Service Worker reconciles the aggregate when the deadline is due.
// KEYS[1]=owner key, KEYS[2]=owner deadline set.
// ARGV[1]=token, ARGV[2]=deadline member to remove ('' keeps the deadline).
constexpr std::string_view kReleaseOwnerLeaseScript = R"lua(
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
if ARGV[2] ~= '' then
  redis.call('ZREM', KEYS[2], ARGV[2])
end
return redis.call('DEL', KEYS[1])
)lua";

// Claims due owner deadlines for one Service Worker.  A member whose owner key
// still lives is rescheduled to the owner's expiry.  A member without an owner
// is claimed by moving its score to a processing deadline: if the claimer dies
// before completing it, the member becomes due again.
// KEYS[1]=owner deadline set.
// ARGV[1]=owner key prefix, ARGV[2]=claim limit, ARGV[3]=processing milliseconds.
// Returns { now, next deadline or '', member, claim score, ... }.
constexpr std::string_view kClaimDueOwnersScript = R"lua(
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local due = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', now, 'LIMIT', 0, tonumber(ARGV[2]))
local claimed = {}
for _, member in ipairs(due) do
  local separator = string.find(member, ':', 1, true)
  if not separator then
    redis.call('ZREM', KEYS[1], member)
  else
    local ttl = redis.call('PTTL', ARGV[1] .. string.sub(member, separator + 1))
    if ttl > 0 then
      redis.call('ZADD', KEYS[1], now + ttl, member)
    else
      local score = now + tonumber(ARGV[3])
      redis.call('ZADD', KEYS[1], score, member)
      if ttl == -2 then
        claimed[#claimed + 1] = member
        claimed[#claimed + 1] = tostring(score)
      end
    end
  end
end
local first = redis.call('ZRANGE', KEYS[1], 0, 0, 'WITHSCORES')
local result = { tostring(now), first[2] or '' }
for index = 1, #claimed do
  result[#result + 1] = claimed[index]
end
return result
)lua";

// KEYS[1]=owner deadline set.  ARGV[1]=member, ARGV[2]=claim score.
constexpr std::string_view kCompleteOwnerExpiryScript = R"lua(
local score = redis.call('ZSCORE', KEYS[1], ARGV[1])
if score and tonumber(score) == tonumber(ARGV[2]) then
  return redis.call('ZREM', KEYS[1], ARGV[1])
end
return 0
)lua";

} // namespace

ruvia::task<bool> OwnerLeaseStore::claim(const ruvia::redis_executor& connection, const service::message::RedisChannelScope& scope, std::string_view key, std::string_view token, std::string_view previousToken, std::string_view deadlineMember) {
    const auto redis = connection.with_options({ .timeout_ = std::chrono::seconds(3) });
    const auto wakeChannel = service::message::wake::channel(scope, service::message::wake::kGb28181Owners);
    const std::string_view keys[]{ key, control_protocol::stream::kOwnerDeadlines, wakeChannel };
    const std::string_view arguments[]{
        token,
        previousToken,
        kOwnerLeaseMs,
        deadlineMember,
    };
    static const ruvia::redis_script script{ kClaimOwnerLeaseScript };
    const auto reply = co_await redis.eval_script(script, keys, arguments);
    if (reply.kind() != ruvia::redis_value::kind_type::integer) {
        service::infra::redis::throwReplyError("claim GB28181 owner lease", reply);
    }
    co_return reply.integer() == 1;
}

ruvia::task<bool> OwnerLeaseStore::renew(const ruvia::redis_executor& connection, std::string_view key, std::string_view token, std::string_view deadlineMember) {
    const auto redis = connection.with_options({ .timeout_ = std::chrono::seconds(3) });
    const std::string_view keys[]{ key, control_protocol::stream::kOwnerDeadlines };
    const std::string_view arguments[]{ token, kOwnerLeaseMs, deadlineMember };
    static const ruvia::redis_script script{ kRenewOwnerLeaseScript };
    const auto reply = co_await redis.eval_script(script, keys, arguments);
    if (reply.kind() != ruvia::redis_value::kind_type::integer) {
        service::infra::redis::throwReplyError("renew GB28181 owner lease", reply);
    }
    co_return reply.integer() == 1;
}

ruvia::task<void> OwnerLeaseStore::release(const ruvia::redis_executor& connection, std::string_view key, std::string_view token, std::string_view settledMember) {
    const auto redis = connection.with_options({ .timeout_ = std::chrono::seconds(3) });
    const std::string_view keys[]{ key, control_protocol::stream::kOwnerDeadlines };
    const std::string_view arguments[]{ token, settledMember };
    static const ruvia::redis_script script{ kReleaseOwnerLeaseScript };
    const auto reply = co_await redis.eval_script(script, keys, arguments);
    if (reply.kind() != ruvia::redis_value::kind_type::integer) {
        service::infra::redis::throwReplyError("release GB28181 owner lease", reply);
    }
    co_return;
}

ruvia::task<DueOwnerClaim> OwnerLeaseStore::claimDue(const ruvia::redis_executor& redis) {

    const std::string_view keys[]{ control_protocol::stream::kOwnerDeadlines };
    const std::string_view arguments[]{ control_protocol::stream::kOwnerPrefix, kOwnerExpiryBatch, kOwnerExpiryProcessingMs };
    static const ruvia::redis_script script{ kClaimDueOwnersScript };
    const auto reply = co_await redis.eval_script(script, keys, arguments);
    if (reply.kind() != ruvia::redis_value::kind_type::array || reply.array().size() < 2 || reply.array().size() % 2 != 0) {
        service::infra::redis::throwReplyError("claim GB28181 owner deadlines", reply);
    }
    const auto values = reply.array();
    for (const auto& value : values) {
        if (!value.is_string()) {
            service::infra::redis::throwReplyError("claim GB28181 owner deadlines", reply);
        }
    }
    DueOwnerClaim claim;
    const auto now = ruvia::parse_integer<std::int64_t>(values[0].string());
    if (!now) {
        throw std::runtime_error("invalid GB28181 owner deadline clock");
    }
    claim.now = *now;
    if (!values[1].string().empty()) {
        claim.next = ruvia::parse_integer<std::int64_t>(values[1].string());
        if (!claim.next) {
            throw std::runtime_error("invalid GB28181 owner deadline score");
        }
    }
    for (std::size_t index = 2; index + 1 < values.size(); index += 2) {
        claim.owners.push_back({ std::string(values[index].string()), std::string(values[index + 1].string()) });
    }
    co_return claim;
}

ruvia::task<void> OwnerLeaseStore::complete(const ruvia::redis_executor& redis, const DueOwner& owner) {
    const std::string_view keys[]{ control_protocol::stream::kOwnerDeadlines };
    const std::string_view arguments[]{ owner.member, owner.score };
    static const ruvia::redis_script script{ kCompleteOwnerExpiryScript };
    const auto reply = co_await redis.eval_script(script, keys, arguments);
    if (reply.kind() != ruvia::redis_value::kind_type::integer) {
        service::infra::redis::throwReplyError("complete GB28181 owner expiry", reply);
    }
}

} // namespace service::gb28181
