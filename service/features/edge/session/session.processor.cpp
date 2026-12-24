#include "service/features/edge/session/session.processor.h"

#include <exception>
#include <stdexcept>
#include <utility>

#include "service/infra/logging/log.h"

namespace service::edge {

void SessionDirectory::notify(SessionDispatcher& origin, std::string_view nodeId) {
    ruvia::worker_ref worker;
    std::weak_ptr<infra::WakeLatch> wake;
    {
        std::unique_lock lock(mutex_);
        const auto route = routes_.find(nodeId);
        if (route == routes_.end()) {
            // 离线或 Hello 尚未完成；注册成功后总会主动排空该节点的队列。
            return;
        }
        auto& target = *route->second.inbox;
        if (&target == &origin.inbox_) {
            lock.unlock();
            origin.deliver(nodeId);
            return;
        }
        if (target.all || target.nodes.contains(nodeId)) {
            return;
        }
        if (target.nodes.size() == Inbox::kLimit) {
            target.all = true;
            target.nodes.clear();
            return;
        }
        target.nodes.emplace(nodeId);
        if (target.nodes.size() != 1) {
            return;
        }
        worker = target.worker;
        wake = target.wake;
    }
    // 完成通道不会被普通 post 队列挤满；停止后的弱引用不能唤醒下一轮运行。
    (void)worker.defer_completion([wake = std::move(wake)] {
        if (const auto signal = wake.lock()) {
            signal->notify();
        }
    });
}

void SessionDispatcher::activate(SessionDirectory& directory, ruvia::worker_ref worker, const std::shared_ptr<infra::WakeLatch>& wake) {
    if (directory_) {
        throw std::runtime_error("edge dispatcher is already running");
    }
    inbox_.worker = std::move(worker);
    inbox_.wake = wake;
    directory_ = &directory;
}

void SessionDispatcher::clear() noexcept {
    while (!sessions_.empty()) {
        const auto& [nodeId, target] = *sessions_.begin();
        unregisterSession(nodeId, target.epoch);
    }
    inbox_ = {};
    directory_ = nullptr;
}

std::uint64_t SessionDispatcher::tryRegisterSession(const std::string& nodeId, std::uint64_t epoch, SessionCallbacks&& callbacks, std::uint64_t predecessor) {
    if (!directory_) {
        throw std::runtime_error("edge dispatcher is not ready");
    }
    ruvia::worker_ref previous;
    std::weak_ptr<SessionCallbacks> displaced;
    Target target{ epoch, {} };
    {
        std::lock_guard lock(directory_->mutex_);
        const auto route = directory_->routes_.find(nodeId);
        if (route != directory_->routes_.end()) {
            if (route->second.epoch != predecessor) {
                return route->second.epoch;
            }
            if (route->second.inbox != &inbox_) {
                previous = route->second.inbox->worker;
                displaced = route->second.callbacks;
            }
        }
        target.callbacks = std::make_shared<SessionCallbacks>(std::move(callbacks));
        directory_->routes_.insert_or_assign(nodeId, SessionDirectory::Route{ &inbox_, epoch, target.callbacks });
    }
    if (const auto [current, inserted] = sessions_.try_emplace(nodeId, std::move(target)); !inserted) {
        std::swap(current->second, target);
        target.callbacks->replaced();
    }
    if (previous.valid()) {
        // 不按 nodeId 再查一次：迟到的关闭只能作用于原会话。
        (void)previous.defer_completion([displaced] {
            if (const auto old = displaced.lock()) {
                old->replaced();
            }
        });
    }
    return 0;
}

void SessionDispatcher::unregisterSession(std::string_view nodeId, std::uint64_t epoch) noexcept {
    if (!directory_) {
        return;
    }
    {
        std::lock_guard lock(directory_->mutex_);
        const auto route = directory_->routes_.find(nodeId);
        if (route != directory_->routes_.end() && route->second.epoch == epoch && route->second.inbox == &inbox_) {
            directory_->routes_.erase(route);
        }
    }
    const auto current = sessions_.find(nodeId);
    if (current != sessions_.end() && current->second.epoch == epoch) {
        sessions_.erase(current);
    }
}

void SessionDispatcher::drain() {
    decltype(inbox_.nodes) nodes;
    bool all;
    {
        std::lock_guard lock(directory_->mutex_);
        nodes.swap(inbox_.nodes);
        all = std::exchange(inbox_.all, false);
    }
    if (all) {
        for (const auto& [nodeId, target] : sessions_) {
            deliver(nodeId);
        }
    } else {
        for (const auto& nodeId : nodes) {
            deliver(nodeId);
        }
    }
}

void SessionDispatcher::deliver(std::string_view nodeId) {
    const auto current = sessions_.find(nodeId);
    if (current == sessions_.end()) {
        return;
    }
    try {
        current->second.callbacks->wake();
    } catch (const std::exception& error) {
        LOG_WARN << "edge session wake failed: node=" << nodeId << " error=" << error.what();
        // 无法启动写任务的连接不能继续占着队列，重连会重新读取未发送内容。
        current->second.callbacks->replaced();
    }
}

ruvia::task<std::optional<std::chrono::milliseconds>> session_state::expireDueSessions(const ruvia::redis_executor& redis, const message::RedisChannelScope& scope) {
    const auto prefix = message::edge::sessionKey({});
    const auto channel = message::live::channel(scope, message::live::topic::kEdge);
    const std::string_view keys[]{ kDeadlines, channel };
    const std::string_view args[]{ prefix };
    static const ruvia::redis_script script{ kExpireScript };
    const auto reply = co_await redis.eval_script(script, keys, args);
    if (!reply.is_integer()) {
        infra::redis::throwReplyError("expire edge sessions", reply);
    }
    if (reply.integer() < 0) {
        co_return std::nullopt;
    }
    co_return std::chrono::milliseconds(reply.integer());
}

void SessionDispatcher::notifyChanged(std::span<const std::string_view> ids) const {
    for (const auto& [nodeId, target] : sessions_) {
        target.callbacks->changed(ids);
    }
}

} // namespace service::edge
