#pragma once

#include <chrono>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <span>
#include <string>
#include <string_view>
#include <utility>

#include <ruvia/redis_executor.h>
#include <ruvia/task.h>
#include <ruvia/worker_ref.h>

#include "service/common/edge/edge.message.h"
#include "service/common/live/live.message.h"
#include "service/features/edge/session/session.entity.h"
#include "service/infra/redis/commands.h"
#include "service/infra/worker/wake.h"

namespace service::edge {

// 会话在所属 Worker 上同步收到的通知。
struct SessionCallbacks final {
    // 下行队列有新内容。
    std::function<void()> wake;
    // 配置对象发生变化；为空表示范围未知。
    std::function<void(std::span<const std::string_view>)> changed;
    // 同一节点已有新会话。只在被替换的会话所属 Worker 上执行。
    std::function<void()> replaced;
};

class SessionDispatcher;

// 目录只路由提示，不持有连接或任务。真实下行内容及授权仍由节点队列和会话租约决定。
class SessionDirectory final {
  public:
    void notify(SessionDispatcher& origin, std::string_view nodeId);

  private:
    friend class SessionDispatcher;

    // 每个 Worker 最多一个待处理唤醒。超出定向提示容量时合并为该 Worker 全部会话。
    struct Inbox final {
        static constexpr std::size_t kLimit = 256;
        ruvia::worker_ref worker;
        std::weak_ptr<infra::WakeLatch> wake;
        std::set<std::string, std::less<>> nodes;
        bool all{};
    };

    struct Route final {
        Inbox* inbox;
        std::uint64_t epoch;
        std::weak_ptr<SessionCallbacks> callbacks;
    };

    std::mutex mutex_;
    std::map<std::string, Route, std::less<>> routes_;
};

class SessionDispatcher final {
  public:
    void activate(SessionDirectory& directory, ruvia::worker_ref worker, const std::shared_ptr<infra::WakeLatch>& wake);

    void clear() noexcept;

    // 返回 0 表示成功；遇到并发接入时不移动回调，返回需重新核实的前任 epoch。
    [[nodiscard]] std::uint64_t tryRegisterSession(const std::string& nodeId, std::uint64_t epoch, SessionCallbacks&& callbacks, std::uint64_t predecessor);

    void unregisterSession(std::string_view nodeId, std::uint64_t epoch) noexcept;

    void drain();

    void notifyChanged(std::span<const std::string_view> ids) const;

  private:
    friend class SessionDirectory;
    void deliver(std::string_view nodeId);

    struct Target final {
        std::uint64_t epoch;
        std::shared_ptr<SessionCallbacks> callbacks;
    };

    std::map<std::string, Target, std::less<>> sessions_;
    SessionDirectory* directory_{};
    SessionDirectory::Inbox inbox_;
};

} // namespace service::edge

namespace service::edge::session_state {

ruvia::task<std::optional<std::chrono::milliseconds>> expireDueSessions(const ruvia::redis_executor& redis, const message::RedisChannelScope& scope);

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

template <typename Context>
void notifyNode(Context& context, std::string_view nodeId) {
    auto& directory = *context.template worker_state<std::shared_ptr<SessionDirectory>>();
    directory.notify(context.template worker_state<SessionDispatcher>(), nodeId);
}

// 脚本正数表示队列有工作。写后断线时结果不确定，仍唤醒检查队列，绝不重发写入。
template <typename Context, typename Reply>
ruvia::task<Reply> writeQueue(Context& context, std::string_view nodeId, ruvia::task<Reply> write) {
    Reply reply;
    try {
        reply = co_await std::move(write);
    } catch (const std::exception&) {
        notifyNode(context, nodeId);
        throw;
    }
    if constexpr (std::same_as<Reply, ruvia::redis_value>) {
        if (reply.is_integer() && reply.integer() <= 0) {
            co_return reply;
        }
    }
    notifyNode(context, nodeId);
    co_return reply;
}

template <typename Context>
ruvia::task<void> enqueue(Context& context, std::string_view nodeId, std::string key, std::string_view wire) {
    if (nodeId.empty() || wire.empty()) {
        co_return;
    }
    static const ruvia::redis_script script{ session_state::kEnqueueScript };
    const std::string_view keys[]{ key };
    const std::string_view args[]{ wire };
    const auto reply = co_await writeQueue(context, nodeId, redis(context).eval_script(script, keys, args));
    if (!reply.is_integer()) {
        infra::redis::throwReplyError("enqueue edge task", reply);
    }
}

} // namespace service::edge::dispatch
