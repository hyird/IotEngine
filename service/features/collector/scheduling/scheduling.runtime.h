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
    [[nodiscard]] TcpDeadlineCallbacks borrowTcpDeadlines();

    [[nodiscard]] Token schedule(Deadline deadline, Callback callback);

    template <typename Rep, typename Period>
    [[nodiscard]] Token scheduleAfter(std::chrono::duration<Rep, Period> delay, Callback callback) {
        return schedule(ruvia::deadline_after(delay), std::move(callback));
    }

    void cancel(Token token) noexcept;

    void stop() noexcept;

    [[nodiscard]] std::size_t size() const noexcept;

  private:
    void popFront() noexcept;

    void arm();

    void runExpired();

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
