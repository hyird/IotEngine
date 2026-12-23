#include "service/features/collector/scheduling/scheduling.runtime.h"

#include "service/common/messaging/envelope.h"
#include "service/features/collector/ingress/ingress.runtime.h"

namespace service::collector {

TcpDeadlineCallbacks DeadlineScheduler::borrowTcpDeadlines() {
    return {
        .scheduleAfter = [this](Clock::duration delay, Callback callback) {
            return scheduleAfter(delay, std::move(callback));
        },
        .cancel = [this](Token token) {
            cancel(token);
        }
    };
}

DeadlineScheduler::Token DeadlineScheduler::schedule(Deadline deadline, Callback callback) {
    if (stopped_) {
        return 0;
    }
    const auto token = nextToken_++;
    callbacks_.try_emplace(token, std::move(callback));
    try {
        tasks_.emplace_back(deadline, token);
        std::push_heap(tasks_.begin(), tasks_.end(), std::greater<>{});
        if (!dispatching_ && (!armedDeadline_ || deadline < *armedDeadline_)) {
            arm();
        }
    } catch (...) {
        // Replacing an earlier registration may already have disarmed the queue.
        stop();
        throw;
    }
    return stopped_ ? 0 : token;
}

void DeadlineScheduler::cancel(Token token) noexcept {
    if (stopped_ || token == 0) {
        return;
    }
    auto cancelled = callbacks_.extract(token);
    if (cancelled.empty()) {
        return;
    }
    if (callbacks_.empty()) {
        tasks_.clear();
        timer_.cancel();
        armedDeadline_.reset();
    } else if (const auto stale = tasks_.size() - callbacks_.size(); stale > 256 && stale >= callbacks_.size()) {
        std::erase_if(tasks_, [this](const auto& task) {
            return !callbacks_.contains(task.second);
        });
        std::make_heap(tasks_.begin(), tasks_.end(), std::greater<>{});
    }
}

void DeadlineScheduler::stop() noexcept {
    if (stopped_) {
        return;
    }
    stopped_ = true;
    timer_.cancel();
    tasks_.clear();
    callbacks_.clear();
}

std::size_t DeadlineScheduler::size() const noexcept {
    return callbacks_.size();
}

void DeadlineScheduler::popFront() noexcept {
    std::pop_heap(tasks_.begin(), tasks_.end(), std::greater<>{});
    tasks_.pop_back();
}

void DeadlineScheduler::arm() {
    while (!tasks_.empty() && !callbacks_.contains(tasks_.front().second)) {
        popFront();
    }
    if (tasks_.empty()) {
        return;
    }
    const auto deadline = tasks_.front().first;
    if (armedDeadline_) {
        timer_.cancel();
    }
    if (!timer_.schedule(loop_.worker(), deadline, [this](ruvia::worker_timer_status status) noexcept {
            armedDeadline_.reset();
            if (status == ruvia::worker_timer_status::cancelled) {
                stop();
                return;
            }
            try {
                runExpired();
            } catch (...) {
                stop();
                loop_.report_failure(std::current_exception());
            }
        })) {
        stop();
        return;
    }
    armedDeadline_ = deadline;
}

void DeadlineScheduler::runExpired() {
    dispatching_ = true;
    std::size_t processed = 0;
    while (processed < kCallbackBudget && !tasks_.empty() && tasks_.front().first <= Clock::now()) {
        auto task = callbacks_.extract(tasks_.front().second);
        popFront();
        if (task.empty()) {
            continue;
        }
        // Detach before invoking: callbacks may insert, cancel or stop the whole queue.
        if (task.mapped()) {
            task.mapped()();
        }
        ++processed;
    }
    dispatching_ = false;
    // Worker timers registered during expiry run in a later round, even if already due.
    arm();
}

SessionDeadlines::SessionDeadlines(DeadlineScheduler& scheduler, IngressQueue& ingress, ProtocolDue protocolDue, DerivedDue derivedDue)
    : scheduler_(scheduler), ingress_(ingress), protocolDue_(std::move(protocolDue)), derivedDue_(std::move(derivedDue)) {}

void SessionDeadlines::schedule(const std::string& connectionId, std::uint64_t token, std::chrono::milliseconds delay) {
    if (stopped_) {
        return;
    }
    const auto entry = protocol_.try_emplace({ connectionId, token }).first;
    scheduler_.cancel(entry->second);
    entry->second = scheduler_.scheduleAfter(delay, [this, entry] {
        ingress_.post(entry->first.first, deliverProtocol(entry->first, entry->second));
    });
}

ruvia::task<void> SessionDeadlines::deliverProtocol(ProtocolKey key, DeadlineScheduler::Token registration) {
    // 到期只入队。先到的响应仍可取消它；刷新后即使协议重用相同 token 也不能误触发。
    const auto current = protocol_.find(key);
    if (current != protocol_.end() && current->second == registration) {
        protocol_.erase(current);
        co_await protocolDue_(std::move(key.first), key.second);
    }
}

void SessionDeadlines::cancel(const std::string& connectionId, std::uint64_t token) {
    auto removed = protocol_.extract({ connectionId, token });
    if (removed) {
        scheduler_.cancel(removed.mapped());
    }
}

void SessionDeadlines::scheduleDerived(const std::string& deviceId, const std::string& connectionId, std::uint64_t revision, std::optional<std::int64_t> at) {
    auto removed = derived_.extract(deviceId);
    if (removed) {
        scheduler_.cancel(removed.mapped().token);
    }
    if (stopped_ || !at) {
        return;
    }
    const auto delay = std::chrono::milliseconds((std::max)(std::int64_t{ 1 }, *at - message::utcNowMilliseconds()));
    const auto entry = derived_.emplace(deviceId, Expiry{ connectionId, 0 }).first;
    entry->second.token = scheduler_.scheduleAfter(delay, [this, entry, revision] {
        ingress_.post(entry->second.connectionId, deliverDerived(entry->first, revision, entry->second.token));
    });
}

ruvia::task<void> SessionDeadlines::deliverDerived(std::string deviceId, std::uint64_t revision, DeadlineScheduler::Token registration) {
    const auto current = derived_.find(deviceId);
    if (current != derived_.end() && current->second.token == registration) {
        auto expired = derived_.extract(current);
        co_await derivedDue_(std::move(deviceId), std::move(expired.mapped().connectionId), revision);
    }
}

void SessionDeadlines::disconnect(std::string_view connectionId) {
    auto current = protocol_.lower_bound({ std::string(connectionId), 0 });
    while (current != protocol_.end() && current->first.first == connectionId) {
        scheduler_.cancel(current->second);
        current = protocol_.erase(current);
    }
}

void SessionDeadlines::refresh(std::string_view connectionId) {
    disconnect(connectionId);
    std::erase_if(derived_, [&](const auto& item) {
        if (item.second.connectionId != connectionId) {
            return false;
        }
        scheduler_.cancel(item.second.token);
        return true;
    });
}

void SessionDeadlines::stop() noexcept {
    stopped_ = true;
    for (const auto& [key, token] : protocol_) {
        scheduler_.cancel(token);
    }
    protocol_.clear();
    for (const auto& [deviceId, expiry] : derived_) {
        scheduler_.cancel(expiry.token);
    }
    derived_.clear();
}

} // namespace service::collector
