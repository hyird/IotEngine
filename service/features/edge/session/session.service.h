#pragma once

#include <algorithm>
#include <charconv>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/core/task.h>
#include <ruvia/web/redis/redis_handle.h>
#include <ruvia/web/redis/redis_types.h>

#include "service/common/uuid.h"
#include "service/features/edge/session/session.entity.h"
#include "service/features/messaging/messaging.transport.h"
#include "service/utils/number.h"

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
    const auto reply = co_await redis.eval(kExpireScript, keys, args);
    if (reply.kind() != ruvia::redis_value::kind_type::integer) {
        service::utils::redis::throwValue("expire edge sessions", reply);
    }
}

// Earliest session deadline (Redis clock, ms), or nullopt when none is armed.
template <typename Redis>
ruvia::task<std::optional<std::int64_t>> nextDeadline(const Redis& redis) {
    const std::vector<std::string> arguments{ "ZRANGE", std::string(kDeadlines), "0", "0", "WITHSCORES" };
    const auto reply = co_await redis.command(std::vector<std::string_view>(arguments.begin(), arguments.end()));
    if (reply.kind() != ruvia::redis_value::kind_type::array) {
        service::utils::redis::throwValue("read next edge session deadline", reply);
    }
    if (reply.array().empty()) {
        co_return std::nullopt;
    }
    if (reply.array().size() != 2 || reply.array()[1].kind() != ruvia::redis_value::kind_type::string) {
        service::utils::redis::throwValue("parse next edge session deadline", reply);
    }
    const auto text = reply.array()[1].string();
    std::int64_t score{};
    const auto [end, error] = std::from_chars(text.data(), text.data() + text.size(), score);
    if (error != std::errc{} || end != text.data() + text.size()) {
        throw std::runtime_error("invalid edge session deadline score");
    }
    co_return score;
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
    const std::string_view args[]{ "TIME" };
    const auto clock = co_await redis.command(args);
    if (clock.kind() != ruvia::redis_value::kind_type::array || clock.array().size() != 2 ||
        clock.array()[0].kind() != ruvia::redis_value::kind_type::string ||
        clock.array()[1].kind() != ruvia::redis_value::kind_type::string) {
        service::utils::redis::throwValue("read Redis clock", clock);
    }
    const auto seconds = service::utils::parseInt64(std::optional<std::string_view>{ clock.array()[0].string() });
    const auto microseconds = service::utils::parseInt64(std::optional<std::string_view>{ clock.array()[1].string() });
    if (!seconds || !microseconds) {
        throw std::runtime_error("invalid Redis clock");
    }
    const auto now = *seconds * 1000 + *microseconds / 1000;
    co_return std::chrono::milliseconds(std::clamp<std::int64_t>(*deadline - now, 0, lifetime.count()));
}

template <typename Redis>
ruvia::task<bool> mutate(const Redis& redis, const service::message::RedisChannelScope& scope, std::string_view script, std::string_view nodeId, std::uint64_t epoch, std::size_t workerIndex, std::string_view instance) {
    const auto sessionKey = service::message::edge::sessionKey(nodeId);
    const auto expected = value(epoch, workerIndex, instance);
    const auto channel = service::message::live::channel(scope, service::message::live::topic::kEdge);
    const std::string_view keys[]{ sessionKey, kDeadlines, channel };
    const std::string_view args[]{ expected, nodeId };
    const auto reply = co_await redis.eval(script, keys, args);
    if (reply.kind() != ruvia::redis_value::kind_type::integer) {
        service::utils::redis::throwValue("edge session transition", reply);
    }
    co_return reply.integer() == 1;
}

template <typename Redis>
ruvia::task<bool> claim(const Redis& redis, const service::message::RedisChannelScope& scope, std::string_view nodeId, std::uint64_t epoch, std::size_t workerIndex, std::string_view instance) {
    co_return co_await mutate(redis, scope, kClaimScript, nodeId, epoch, workerIndex, instance);
}

template <typename Redis>
ruvia::task<bool> refresh(const Redis& redis, const service::message::RedisChannelScope& scope, std::string_view nodeId, std::uint64_t epoch, std::size_t workerIndex, std::string_view instance) {
    co_return co_await mutate(redis, scope, kRefreshScript, nodeId, epoch, workerIndex, instance);
}

template <typename Redis>
ruvia::task<bool> release(const Redis& redis, const service::message::RedisChannelScope& scope, std::string_view nodeId, std::uint64_t epoch, std::size_t workerIndex, std::string_view instance) {
    co_return co_await mutate(redis, scope, kReleaseScript, nodeId, epoch, workerIndex, instance);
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
