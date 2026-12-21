#pragma once

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <functional>
#include <optional>
#include <unordered_map>
#include <utility>
#include <vector>

#include <ruvia/event_loop_ref.h>
#include <ruvia/move_only_function.h>
#include <ruvia/timeout_duration.h>
#include <ruvia/worker_timer.h>

#include "service/features/collector/tcp/tcp.types.h"

namespace service::collector {

// 每个 Collector Worker 只保留一个 Worker 定时注册；协议会话和传输层共用此调度器。
class DeadlineScheduler final {
  public:
    using Clock = std::chrono::steady_clock;
    using Deadline = Clock::time_point;
    using Token = std::uint64_t;
    using Callback = ruvia::move_only_function<void()>;

    explicit DeadlineScheduler(ruvia::event_loop_ref loop) : loop_(std::move(loop)) {}

    DeadlineScheduler(const DeadlineScheduler&) = delete;
    DeadlineScheduler& operator=(const DeadlineScheduler&) = delete;

    // 仅在装配时创建；返回值借用本调度器，transport 必须先于 stop() 停止。
    [[nodiscard]] TcpDeadlineCallbacks borrowTcpDeadlines() {
        return {
            .scheduleAfter = [this](Clock::duration delay, Callback callback) {
                return scheduleAfter(delay, std::move(callback));
            },
            .cancel = [this](Token token) {
                cancel(token);
            }
        };
    }

    [[nodiscard]] Token schedule(Deadline deadline, Callback callback) {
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

    template <typename Rep, typename Period>
    [[nodiscard]] Token scheduleAfter(std::chrono::duration<Rep, Period> delay, Callback callback) {
        return schedule(ruvia::deadline_after(delay), std::move(callback));
    }

    void cancel(Token token) noexcept {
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

    void stop() noexcept {
        if (stopped_) {
            return;
        }
        stopped_ = true;
        timer_.cancel();
        tasks_.clear();
        callbacks_.clear();
    }

    [[nodiscard]] std::size_t size() const noexcept {
        return callbacks_.size();
    }

  private:
    void popFront() noexcept {
        std::pop_heap(tasks_.begin(), tasks_.end(), std::greater<>{});
        tasks_.pop_back();
    }

    void arm() {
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

    void runExpired() {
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

    static constexpr std::size_t kCallbackBudget = 256;

    ruvia::event_loop_ref loop_;
    // Heap order is (deadline, insertion token). Cancellation releases captures immediately;
    // stale heap keys contain no user objects and are cheap to discard or compact.
    std::vector<std::pair<Deadline, Token>> tasks_;
    std::unordered_map<Token, Callback> callbacks_;
    Token nextToken_ = 1;
    std::optional<Deadline> armedDeadline_;
    bool dispatching_ = false;
    bool stopped_ = false;
    ruvia::worker_timer_registration timer_;
};

} // namespace service::collector
