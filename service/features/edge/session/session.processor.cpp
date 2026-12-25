#include "service/features/edge/session/session.processor.h"

#include <exception>
#include <iterator>
#include <stdexcept>
#include <utility>

#include "service/infra/logging/log.h"

namespace service::edge {

SessionDirectory::Pending& SessionDirectory::Inbox::post(std::string_view nodeId, std::uint64_t epoch) {
    const auto position = nodes.lower_bound(nodeId);
    if (position != nodes.end() && position->first == nodeId) {
        return position->second;
    }
    const auto added = nodes.emplace_hint(position, nodeId, Pending{ epoch, {}, false });
    if (nodes.size() == 1) {
        // 只投递完成通知；不在目录锁中执行任何会话回调。
        (void)worker.defer_completion([latch = wake] {
            if (const auto signal = latch.lock()) {
                signal->notify();
            }
        });
    }
    return added->second;
}

bool SessionDirectory::connected(std::string_view nodeId) {
    const std::lock_guard lock(mutex_);
    return routes_.contains(nodeId);
}

void SessionDirectory::notify(SessionDispatcher& origin, std::string_view nodeId, Queue queue) {
    std::unique_lock lock(mutex_);
    const auto route = routes_.find(nodeId);
    if (route == routes_.end()) {
        // 离线或 Hello 尚未完成；注册后主动恢复该节点的队列。
        return;
    }
    const auto epoch = route->second.epoch;
    auto& target = *route->second.inbox;
    if (&target == &origin.inbox_) {
        lock.unlock();
        origin.deliver(nodeId, { epoch, QueueSet{}.set(queueIndex(queue)), false });
    } else {
        target.post(nodeId, epoch).queues.set(queueIndex(queue));
    }
}

SessionDirectory::Opening::Opening(SessionDirectory& directory, const std::string& imei, ruvia::worker_ref worker) : directory_(directory) {
    std::lock_guard lock(directory_.mutex_);
    auto& openings = directory_.openings_;
    if (openings.contains(imei)) {
        wake_ = std::make_shared<infra::WakeLatch>(worker);
    }
    entry_ = openings.emplace(imei, Waiter{ std::move(worker), wake_ });
}

ruvia::task<bool> SessionDirectory::Opening::ready(ruvia::stop_token stop) {
    if (!wake_) {
        co_return !stop.stop_requested();
    }
    co_return co_await wake_->wait({ .stop_token_ = stop }) == ruvia::wait_status::value;
}

SessionDirectory::Opening::~Opening() {
    Waiter next;
    {
        std::lock_guard lock(directory_.mutex_);
        auto& openings = directory_.openings_;
        if (openings.find(entry_->first) == entry_) {
            const auto successor = std::next(entry_);
            if (successor != openings.end() && successor->first == entry_->first) {
                next = successor->second;
            }
        }
        openings.erase(entry_);
    }
    if (next.worker.valid()) {
        (void)next.worker.defer_completion([weak = std::move(next.wake)] {
            if (const auto wake = weak.lock()) {
                wake->notify();
            }
        });
    }
}

SessionDirectory::EnrollmentWatch::EnrollmentWatch(SessionDirectory& directory, const std::string& nodeId) : directory_(directory) {
    auto signal = std::make_shared<ruvia::stop_source>();
    const std::lock_guard lock(directory_.mutex_);
    entry_ = directory_.enrollments_.emplace(nodeId, std::move(signal));
}

SessionDirectory::EnrollmentWatch::~EnrollmentWatch() {
    const std::lock_guard lock(directory_.mutex_);
    directory_.enrollments_.erase(entry_);
}

void SessionDirectory::enrollmentChanged(std::string_view nodeId) {
    std::vector<std::shared_ptr<ruvia::stop_source>> signals;
    {
        const std::lock_guard lock(mutex_);
        auto [first, last] = enrollments_.equal_range(nodeId);
        for (; first != last; ++first) {
            signals.push_back(first->second);
        }
    }
    // 取消回调可以同步执行，不能持有目录锁，也不能再按节点查找新连接。
    for (const auto& signal : signals) {
        signal->request_stop();
    }
}

SessionDirectory::ConfigurationRead::ConfigurationRead(SessionDirectory& directory) : directory_(directory) {
    std::lock_guard lock(directory_.mutex_);
    start_ = directory_.readers_.insert(directory_.generation_);
}

SessionDirectory::ConfigurationRead::~ConfigurationRead() {
    std::lock_guard lock(directory_.mutex_);
    directory_.readers_.erase(start_);
    auto& changes = directory_.changes_;
    while (!changes.empty() && (directory_.readers_.empty() || changes.front().first <= *directory_.readers_.begin())) {
        changes.pop_front();
    }
}

bool SessionDirectory::ConfigurationRead::index(std::string_view nodeId, std::uint64_t epoch, const std::set<std::string, std::less<>>& references) {
    std::lock_guard lock(directory_.mutex_);
    const auto route = directory_.routes_.find(nodeId);
    if (route == directory_.routes_.end() || route->second.epoch != epoch) {
        throw std::runtime_error("edge session superseded during configuration read");
    }
    for (auto it = directory_.changes_.rbegin(); it != directory_.changes_.rend() && it->first > *start_; ++it) {
        if (it->second.empty() || references.contains(it->second)) {
            return false;
        }
    }
    auto& target = route->second;
    directory_.unindex(nodeId, target);
    if (!references.empty()) {
        target.references.reserve(references.size() + 1);
        const auto add = [&](const std::string& id) {
            const auto entry = directory_.index_.try_emplace(id).first;
            target.references.push_back(entry);
            entry->second.insert(route->first);
        };
        add({});
        for (const auto& id : references) {
            if (!id.empty()) {
                add(id);
            }
        }
    }
    return true;
}

void SessionDirectory::unindex(std::string_view nodeId, Route& route) noexcept {
    for (const auto entry : route.references) {
        entry->second.erase(nodeId);
        if (entry->second.empty()) {
            index_.erase(entry);
        }
    }
    route.references.clear();
}

void SessionDirectory::configurationChanged(std::string_view ids) {
    std::lock_guard lock(mutex_);
    const auto invalidate = [&](std::string_view id) {
        if (!readers_.empty()) {
            changes_.emplace_back(++generation_, id);
        }
        const auto found = index_.find(id);
        if (found != index_.end()) {
            for (const auto nodeId : found->second) {
                const auto& route = routes_.find(nodeId)->second;
                route.inbox->post(nodeId, route.epoch).changed = true;
            }
        }
    };
    if (ids.empty()) {
        invalidate({});
        return;
    }
    while (!ids.empty()) {
        const auto comma = ids.find(',');
        if (comma != 0) {
            invalidate(ids.substr(0, comma));
        }
        if (comma == std::string_view::npos) {
            break;
        }
        ids.remove_prefix(comma + 1);
    }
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
        if (route != directory_->routes_.end()) {
            directory_->unindex(nodeId, route->second);
            route->second.inbox->nodes.erase(nodeId);
        }
        directory_->routes_.insert_or_assign(nodeId, SessionDirectory::Route{ &inbox_, epoch, target.callbacks, {} });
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

bool SessionDispatcher::unregisterSession(std::string_view nodeId, std::uint64_t epoch) noexcept {
    if (!directory_) {
        return false;
    }
    bool removed = false;
    {
        std::lock_guard lock(directory_->mutex_);
        const auto route = directory_->routes_.find(nodeId);
        if (route != directory_->routes_.end() && route->second.epoch == epoch && route->second.inbox == &inbox_) {
            directory_->unindex(nodeId, route->second);
            inbox_.nodes.erase(route->first);
            directory_->routes_.erase(route);
            removed = true;
        }
    }
    const auto current = sessions_.find(nodeId);
    if (current != sessions_.end() && current->second.epoch == epoch) {
        sessions_.erase(current);
    }
    return removed;
}

void SessionDispatcher::drain() {
    decltype(inbox_.nodes) nodes;
    {
        std::lock_guard lock(directory_->mutex_);
        nodes.swap(inbox_.nodes);
    }
    for (const auto& [nodeId, pending] : nodes) {
        deliver(nodeId, pending);
    }
}

void SessionDispatcher::deliver(std::string_view nodeId, const SessionDirectory::Pending& pending) {
    const auto current = sessions_.find(nodeId);
    if (current == sessions_.end() || current->second.epoch != pending.epoch) {
        return;
    }
    try {
        if (pending.changed) {
            current->second.callbacks->changed();
        }
        if (pending.queues.any()) {
            current->second.callbacks->wake(pending.queues);
        }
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

} // namespace service::edge
