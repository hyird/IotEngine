#pragma once

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include <ruvia/redis_executor.h>
#include <ruvia/task.h>

#include "service/common/edge/edge.message.h"
#include "service/common/live/live.message.h"
#include "service/common/messaging/redis_scope.h"
#include "service/common/messaging/stream.h"
#include "service/common/types/uuid.h"
#include "service/features/edge/session/session.entity.h"
#include "service/features/edge/stream.protocol.h"
#include "service/features/messaging/messaging.transport.h"
#include "service/infra/redis/commands.h"
#include "service/infra/redis/streams.h"

namespace service::edge {

// 会话在所属 Worker 上同步收到的通知。
struct SessionCallbacks final {
    // 下行队列有新内容。
    std::function<void()> wake;
    // 配置对象发生变化；为空表示范围未知。
    std::function<void(std::span<const std::string_view>)> changed;
    // 同一节点在本 Worker 上建立了新会话。
    std::function<void()> replaced;
};

// Worker-local socket targets. Redis consumption is driven by the runtime.
class SessionDispatcher final {
  public:
    void activate();

    void clear() noexcept;

    void registerSession(const std::string& nodeId, std::uint64_t epoch, SessionCallbacks callbacks);

    void unregisterSession(std::string_view nodeId, std::uint64_t epoch) noexcept;

    bool deliver(std::string_view nodeId);

    void notifyChanged(std::span<const std::string_view> ids) const;

  private:
    struct Target final {
        std::uint64_t epoch;
        SessionCallbacks callbacks;
    };

    std::map<std::string, Target, std::less<>> sessions_;
    bool running_ = false;
};

} // namespace service::edge

namespace service::edge::session_state {

template <typename Redis>
ruvia::task<void> expireSessions(const Redis& redis, const service::message::RedisChannelScope& scope) {
    const auto prefix = service::message::edge::sessionKey({});
    const auto channel = service::message::live::channel(scope, service::message::live::topic::kEdge);
    const std::string_view keys[]{ kDeadlines, channel };
    const std::string_view args[]{ prefix };
    static const ruvia::redis_script script{ kExpireScript };
    const auto reply = co_await redis.eval_script(script, keys, args);
    if (reply.kind() != ruvia::redis_value::kind_type::integer) {
        service::infra::redis::throwReplyError("expire edge sessions", reply);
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
    co_return service::infra::redis::deadlineScore(first.front().score());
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
    const auto now = co_await service::infra::redis::clockMilliseconds(redis);
    if (*deadline <= now) {
        co_return std::chrono::milliseconds::zero();
    }
    // clockMilliseconds rejects negative clocks; subtract only a future deadline.
    co_return (std::min)(lifetime, std::chrono::milliseconds(*deadline - now));
}

template <typename Redis>
ruvia::task<bool> mutate(const Redis& redis, const service::message::RedisChannelScope& scope, const ruvia::redis_script& script, std::string_view nodeId, std::string_view lease) {
    const auto sessionKey = service::message::edge::sessionKey(nodeId);
    const auto channel = service::message::live::channel(scope, service::message::live::topic::kEdge);
    const std::string_view keys[]{ sessionKey, kDeadlines, channel };
    const std::string_view args[]{ lease, nodeId };
    const auto reply = co_await redis.eval_script(script, keys, args);
    if (reply.kind() != ruvia::redis_value::kind_type::integer) {
        service::infra::redis::throwReplyError("edge session transition", reply);
    }
    co_return reply.integer() == 1;
}

// 后建立的会话直接取代旧会话，旧会话在续约时发现。
template <typename Redis>
ruvia::task<void> claim(const Redis& redis, const service::message::RedisChannelScope& scope, std::string_view nodeId, std::string_view lease) {
    static const ruvia::redis_script script{ kClaimScript };
    (void)co_await mutate(redis, scope, script, nodeId, lease);
}

template <typename Redis>
ruvia::task<bool> refresh(const Redis& redis, const service::message::RedisChannelScope& scope, std::string_view nodeId, std::string_view lease) {
    static const ruvia::redis_script script{ kRefreshScript };
    return mutate(redis, scope, script, nodeId, lease);
}

template <typename Redis>
ruvia::task<void> release(const Redis& redis, const service::message::RedisChannelScope& scope, std::string_view nodeId, std::string_view lease) {
    static const ruvia::redis_script script{ kReleaseScript };
    (void)co_await mutate(redis, scope, script, nodeId, lease);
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
        { "kind", std::string(service::edge::dispatch::kNodeKind) },
        { "node_id", std::string(nodeId) }
    };
    (void)co_await service::infra::redis::appendStreamEntry(
        redis,
        scope,
        service::edge::dispatch::stream(owner->workerIndex, owner->instanceId),
        fields,
        10000
    );
}

template <typename Redis>
ruvia::task<void> enqueue(const Redis& redis, const service::message::RedisChannelScope& scope, std::string_view nodeId, std::string key, std::string_view wire) {
    if (nodeId.empty() || wire.empty()) {
        co_return;
    }
    (void)co_await redis.rpush(key, wire);
    (void)co_await redis.ltrim(key, -100, -1);
    co_await notifyNode(redis, scope, nodeId);
}

} // namespace service::edge::dispatch
