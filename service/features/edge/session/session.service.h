#pragma once

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include <ruvia/redis_executor.h>
#include <ruvia/task.h>

#include "service/common/message_edge.h"
#include "service/common/message_envelope.h"
#include "service/common/message_live.h"
#include "service/common/redis_scope.h"
#include "service/common/uuid.h"
#include "service/features/edge/session/session.entity.h"
#include "service/features/messaging/messaging.transport.h"
#include "service/utils/redis.h"

namespace service::edge::session_state {

// Session leases always expire now+930s: every deadline written by claim or
// refresh is later than every deadline already in kDeadlines, so a sleeper
// woken at nextDeadline() never misses an earlier one written meanwhile.
// KEYS: session key, kDeadlines, edge topic channel. ARGV: session value, node id.
inline constexpr std::string_view kClaimScript = R"lua(
local now=redis.call('TIME')
redis.call('SET',KEYS[1],ARGV[1],'EX',930)
redis.call('ZADD',KEYS[2],now[1]*1000+math.floor(now[2]/1000)+930000,KEYS[1])
redis.call('PUBLISH',KEYS[3],ARGV[2])
return 1
)lua";
inline constexpr std::string_view kRefreshScript = R"lua(
if redis.call('GET',KEYS[1]) ~= ARGV[1] then return 0 end
local now=redis.call('TIME')
redis.call('EXPIRE',KEYS[1],930)
redis.call('ZADD',KEYS[2],now[1]*1000+math.floor(now[2]/1000)+930000,KEYS[1])
return 1
)lua";
inline constexpr std::string_view kReleaseScript = R"lua(
if redis.call('GET',KEYS[1]) ~= ARGV[1] then return 0 end
redis.call('DEL',KEYS[1])
redis.call('ZREM',KEYS[2],KEYS[1])
redis.call('PUBLISH',KEYS[3],ARGV[2])
return 1
)lua";
// Expiration is a state transition too, even when the owning API process died.
// Every instance may run this; the atomic ZREM claims each due session, so one
// edge change listing all expired node ids is published once.
// KEYS: kDeadlines, edge topic channel. ARGV: session key prefix.
inline constexpr std::string_view kExpireScript = R"lua(
local time=redis.call('TIME')
local now=time[1]*1000+math.floor(time[2]/1000)
local due=redis.call('ZRANGEBYSCORE',KEYS[1],'-inf',now,'LIMIT',0,256)
local expired={}
for _,key in ipairs(due) do
 local ttl=redis.call('PTTL',key)
 if ttl == -2 then
  if redis.call('ZREM',KEYS[1],key) == 1 then
   expired[#expired+1]=string.sub(key,#ARGV[1]+1)
  end
 elseif ttl >= 0 then
  redis.call('ZADD',KEYS[1],now+ttl+1,key)
 else
  redis.call('ZREM',KEYS[1],key)
 end
end
if #expired > 0 then
 redis.call('PUBLISH',KEYS[2],table.concat(expired,','))
end
return #expired
)lua";

template <typename Redis>
ruvia::task<void> expireSessions(const Redis& redis, const service::message::RedisChannelScope& scope) {
    const auto prefix = service::message::edge::sessionKey({});
    const auto channel = service::message::live::channel(scope, service::message::live::topic::kEdge);
    const std::string_view keys[]{ kDeadlines, channel };
    const std::string_view args[]{ prefix };
    static const ruvia::redis_script script{ kExpireScript };
    const auto reply = co_await redis.eval_script(script, keys, args);
    if (reply.kind() != ruvia::redis_value::kind_type::integer) {
        service::utils::redis::throwValue("expire edge sessions", reply);
    }
}

// Earliest session deadline (Redis clock, ms), or nullopt when none is armed.
template <typename Redis>
ruvia::task<std::optional<std::int64_t>> nextDeadline(const Redis& redis) {
    const auto first = co_await redis.zrange_with_scores(kDeadlines, 0, 0);
    if (first.empty()) {
        co_return std::nullopt;
    }
    if (first.size() != 1) {
        throw std::runtime_error("invalid edge session deadline count");
    }
    co_return service::utils::redis::deadlineScore(first.front().score());
}

// Session deadlines can only be inserted at now + 930s. After atomically
// expiring due sessions it is safe to sleep to the earliest remaining deadline,
// capped by that lease duration, without periodic scans.
template <typename Redis>
ruvia::task<std::chrono::milliseconds> expireDueSessions(const Redis& redis, const service::message::RedisChannelScope& scope) {
    constexpr std::chrono::milliseconds lifetime{ 930000 };
    co_await expireSessions(redis, scope);
    const auto deadline = co_await nextDeadline(redis);
    if (!deadline) {
        co_return lifetime;
    }
    const auto now = co_await service::utils::redis::clockMilliseconds(redis);
    if (*deadline <= now) {
        co_return std::chrono::milliseconds::zero();
    }
    // clockMilliseconds rejects negative clocks; subtract only a future deadline.
    co_return (std::min)(lifetime, std::chrono::milliseconds(*deadline - now));
}

template <typename Redis>
ruvia::task<bool> mutate(const Redis& redis, const service::message::RedisChannelScope& scope, const ruvia::redis_script& script, std::string_view nodeId, std::uint64_t epoch, std::size_t workerIndex, std::string_view instance) {
    const auto sessionKey = service::message::edge::sessionKey(nodeId);
    const auto expected = value(epoch, workerIndex, instance);
    const auto channel = service::message::live::channel(scope, service::message::live::topic::kEdge);
    const std::string_view keys[]{ sessionKey, kDeadlines, channel };
    const std::string_view args[]{ expected, nodeId };
    const auto reply = co_await redis.eval_script(script, keys, args);
    if (reply.kind() != ruvia::redis_value::kind_type::integer) {
        service::utils::redis::throwValue("edge session transition", reply);
    }
    co_return reply.integer() == 1;
}

template <typename Redis>
ruvia::task<bool> claim(const Redis& redis, const service::message::RedisChannelScope& scope, std::string_view nodeId, std::uint64_t epoch, std::size_t workerIndex, std::string_view instance) {
    static const ruvia::redis_script script{ kClaimScript };
    return mutate(redis, scope, script, nodeId, epoch, workerIndex, instance);
}

template <typename Redis>
ruvia::task<bool> refresh(const Redis& redis, const service::message::RedisChannelScope& scope, std::string_view nodeId, std::uint64_t epoch, std::size_t workerIndex, std::string_view instance) {
    static const ruvia::redis_script script{ kRefreshScript };
    return mutate(redis, scope, script, nodeId, epoch, workerIndex, instance);
}

template <typename Redis>
ruvia::task<bool> release(const Redis& redis, const service::message::RedisChannelScope& scope, std::string_view nodeId, std::uint64_t epoch, std::size_t workerIndex, std::string_view instance) {
    static const ruvia::redis_script script{ kReleaseScript };
    return mutate(redis, scope, script, nodeId, epoch, workerIndex, instance);
}
} // namespace service::edge::session_state

namespace service::edge::dispatch {

template <typename Redis>
ruvia::task<void> notifyNode(const Redis& redis, const service::message::RedisChannelScope& scope, std::string_view nodeId) {
    if (nodeId.empty()) {
        co_return;
    }
    const auto session = co_await redis.get(service::message::edge::sessionKey(nodeId));
    if (!session) {
        co_return;
    }
    const auto owner = session_state::parse(
        std::string_view(session->data(), session->size())
    );
    if (!owner) {
        co_return;
    }
    const std::vector<service::message::StreamField> fields{
        { "kind", std::string(service::message::edge::dispatch::kNodeKind) },
        { "node_id", std::string(nodeId) }
    };
    (void)co_await service::utils::redis::add(
        redis,
        scope,
        service::message::edge::dispatch::stream(owner->workerIndex, owner->instanceId),
        fields,
        10000
    );
    const std::vector<service::message::StreamField> wakeFields{ { "task", "edge-dispatcher" } };
    (void)co_await service::utils::redis::add(redis, scope, service::message::workerWakeStream(owner->workerIndex, owner->instanceId), wakeFields, 10000);
}

template <typename Redis>
ruvia::task<void> enqueue(const Redis& redis, const service::message::RedisChannelScope& scope, std::string_view nodeId, std::string_view wire) {
    if (nodeId.empty() || wire.empty()) {
        co_return;
    }
    const auto key = service::message::edge::egressKey(nodeId);
    (void)co_await redis.rpush(key, wire);
    (void)co_await redis.ltrim(key, -100, -1);
    co_await notifyNode(redis, scope, nodeId);
}

} // namespace service::edge::dispatch
