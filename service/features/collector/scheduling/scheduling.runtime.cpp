#include "service/features/collector/scheduling/scheduling.runtime.h"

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

} // namespace service::collector
