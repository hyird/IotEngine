#pragma once

#include <bitset>
#include <chrono>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <exception>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/redis_executor.h>
#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/worker_ref.h>

#include "service/common/edge/edge.message.h"
#include "service/common/live/live.message.h"
#include "service/features/edge/session/session.entity.h"
#include "service/infra/redis/commands.h"
#include "service/infra/worker/wake.h"

namespace service::edge {

enum class Queue { Configuration,
                   Terminal,
                   SerialDebug,
                   Command,
                   Vpn,
                   Task };

constexpr std::size_t queueIndex(Queue queue) noexcept {
    return static_cast<std::size_t>(queue);
}

using QueueSet = std::bitset<queueIndex(Queue::Task) + 1>;

// 会话在所属 Worker 上同步收到的通知。
struct SessionCallbacks final {
    std::function<void(QueueSet)> wake;
    // 目录已按设备、链路和协议模型筛选。
    std::function<void()> changed;
    // 同一节点已有新会话。只在被替换的会话所属 Worker 上执行。
    std::function<void()> replaced;
};

class SessionDispatcher;

// 目录只路由提示，不持有连接或任务。真实下行内容及授权仍由节点队列和会话租约决定。
class SessionDirectory final {
    using EnrollmentSignals = std::multimap<std::string, std::shared_ptr<ruvia::stop_source>, std::less<>>;

  public:
    void notify(SessionDispatcher& origin, std::string_view nodeId, Queue queue);
    void configurationChanged(std::string_view ids);
    void enrollmentChanged(std::string_view nodeId);

    // 节点 ID 由 Hello 写回。同一 IMEI 的写入和租约发布必须同序，等待审批时不占用接入窗口。
    class Opening final {
      public:
        Opening(SessionDirectory& directory, const std::string& imei, ruvia::worker_ref worker);
        Opening(const Opening&) = delete;
        Opening& operator=(const Opening&) = delete;
        ~Opening();
        ruvia::task<bool> ready(ruvia::stop_token stop);

      private:
        struct Waiter {
            ruvia::worker_ref worker;
            std::weak_ptr<infra::WakeLatch> wake;
        };
        friend class SessionDirectory;
        SessionDirectory& directory_;
        std::shared_ptr<infra::WakeLatch> wake_;
        std::multimap<std::string, Waiter, std::less<>>::iterator entry_;
    };

    // 先登记再复核。审批变更只中断这次待审批读取，不关闭连接。
    class EnrollmentWatch final {
      public:
        EnrollmentWatch(SessionDirectory& directory, const std::string& nodeId);
        EnrollmentWatch(const EnrollmentWatch&) = delete;
        EnrollmentWatch& operator=(const EnrollmentWatch&) = delete;
        ~EnrollmentWatch();

        [[nodiscard]] ruvia::stop_token token() const { return entry_->second->token(); }

      private:
        SessionDirectory& directory_;
        EnrollmentSignals::iterator entry_;
    };

    // 首次加载和引用集合变化时，读事务期间新引用的失效事件不能漏掉。
    class ConfigurationRead final {
      public:
        explicit ConfigurationRead(SessionDirectory& directory);
        ConfigurationRead(const ConfigurationRead&) = delete;
        ConfigurationRead& operator=(const ConfigurationRead&) = delete;
        ~ConfigurationRead();

        [[nodiscard]] bool index(std::string_view nodeId, std::uint64_t epoch, const std::set<std::string, std::less<>>& references);

      private:
        SessionDirectory& directory_;
        std::multiset<std::uint64_t>::iterator start_;
    };

    [[nodiscard]] ConfigurationRead beginConfigurationRead() { return ConfigurationRead(*this); }

  private:
    friend class SessionDispatcher;

    struct Pending final {
        std::uint64_t epoch{};
        QueueSet queues;
        bool changed{};
    };

    // 每个在线节点最多一条待处理通知，每个 Worker 最多一次唤醒。
    struct Inbox final {
        ruvia::worker_ref worker;
        std::weak_ptr<infra::WakeLatch> wake;
        std::map<std::string, Pending, std::less<>> nodes;

        Pending& post(std::string_view nodeId, std::uint64_t epoch);
    };

    // nodeId 借用 routes_ 的键，删除路由前移除引用。空键只索引持有引用的会话。
    using Index = std::map<std::string, std::set<std::string_view>, std::less<>>;

    struct Route final {
        Inbox* inbox;
        std::uint64_t epoch;
        std::weak_ptr<SessionCallbacks> callbacks;
        std::vector<Index::iterator> references;
    };

    void unindex(std::string_view nodeId, Route& route) noexcept;

    std::mutex mutex_;
    std::map<std::string, Route, std::less<>> routes_;
    std::multimap<std::string, Opening::Waiter, std::less<>> openings_;
    EnrollmentSignals enrollments_;
    Index index_;
    std::uint64_t generation_{};
    std::multiset<std::uint64_t> readers_;
    std::deque<std::pair<std::uint64_t, std::string>> changes_;
};

class SessionDispatcher final {
  public:
    void activate(SessionDirectory& directory, ruvia::worker_ref worker, const std::shared_ptr<infra::WakeLatch>& wake);

    void clear() noexcept;

    // 返回 0 表示成功；遇到并发接入时不移动回调，返回需重新核实的前任 epoch。
    [[nodiscard]] std::uint64_t tryRegisterSession(const std::string& nodeId, std::uint64_t epoch, SessionCallbacks&& callbacks, std::uint64_t predecessor);

    void unregisterSession(std::string_view nodeId, std::uint64_t epoch) noexcept;

    void drain();

  private:
    friend class SessionDirectory;
    void deliver(std::string_view nodeId, const SessionDirectory::Pending& pending);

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
void notifyNode(Context& context, std::string_view nodeId, Queue queue) {
    auto& directory = *context.template worker_state<std::shared_ptr<SessionDirectory>>();
    directory.notify(context.template worker_state<SessionDispatcher>(), nodeId, queue);
}

// 脚本正数表示队列有工作。写后断线时结果不确定，仍唤醒检查队列，绝不重发写入。
template <typename Context, typename Reply>
ruvia::task<Reply> writeQueue(Context& context, std::string_view nodeId, ruvia::task<Reply> write, Queue queue) {
    Reply reply;
    try {
        reply = co_await std::move(write);
    } catch (const std::exception&) {
        notifyNode(context, nodeId, queue);
        throw;
    }
    if constexpr (std::same_as<Reply, ruvia::redis_value>) {
        if (reply.is_integer() && reply.integer() <= 0) {
            co_return reply;
        }
    }
    notifyNode(context, nodeId, queue);
    co_return reply;
}

template <typename Context>
ruvia::task<void> enqueue(Context& context, std::string_view nodeId, std::string key, std::string_view wire, Queue queue) {
    if (nodeId.empty() || wire.empty()) {
        co_return;
    }
    static const ruvia::redis_script script{ session_state::kEnqueueScript };
    const std::string_view keys[]{ key };
    const std::string_view args[]{ wire };
    const auto reply = co_await writeQueue(context, nodeId, redis(context).eval_script(script, keys, args), queue);
    if (!reply.is_integer()) {
        infra::redis::throwReplyError("enqueue edge task", reply);
    }
}

} // namespace service::edge::dispatch
