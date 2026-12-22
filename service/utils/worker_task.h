#pragma once

#include <exception>
#include <future>
#include <memory>
#include <optional>
#include <stdexcept>
#include <system_error>
#include <type_traits>
#include <utility>
#include <variant>

#include <ruvia/event_loop_ref.h>
#include <ruvia/operation_options.h>
#include <ruvia/pool_lease.h>
#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/wait_result.h>
#include <ruvia/web_worker.h>
#include <ruvia/worker_ref.h>

#include "service/utils/log.h"

namespace service::utils {

// Single-worker coalescing wake latch backed by a 1-slot pool_lease_scheduler.
// Slot 0 stays held while idle and is released on notify(); close() resolves
// current and future waits with wait_status::closed.
class WorkerWake final {
  public:
    explicit WorkerWake(ruvia::worker_ref worker)
        : scheduler_(1, std::move(worker)) {
        (void)scheduler_.try_acquire();
    }

    ~WorkerWake() {
        if (held_) {
            scheduler_.release(0);
        }
    }

    WorkerWake(const WorkerWake&) = delete;
    WorkerWake& operator=(const WorkerWake&) = delete;
    WorkerWake(WorkerWake&&) = delete;
    WorkerWake& operator=(WorkerWake&&) = delete;

    void notify() noexcept {
        if (!scheduler_.closed() && held_) {
            held_ = false;
            scheduler_.release(0);
        }
    }

    void close() noexcept { (void)scheduler_.close(); }

    [[nodiscard]] ruvia::task<ruvia::wait_status> wait(ruvia::operation_options options = {}) {
        const auto result = co_await scheduler_.acquire(std::move(options));
        if (result.has_value()) {
            held_ = true;
        }
        co_return result.status();
    }

  private:
    ruvia::pool_lease_scheduler scheduler_;
    bool held_{ true };
};

template <typename T>
struct WorkerCompletionState final {
    explicit WorkerCompletionState(ruvia::worker_ref worker) : wake(std::move(worker)) {}

    WorkerWake wake;
    [[no_unique_address]] std::conditional_t<std::is_void_v<T>, std::monostate, std::optional<T>> value{};
    bool settled{ false };
    bool receiverAttached{ true };
};

template <typename T>
class WorkerCompletionSender final {
  public:
    explicit WorkerCompletionSender(std::shared_ptr<WorkerCompletionState<T>> state) noexcept
        : state_(std::move(state)) {}

    WorkerCompletionSender(const WorkerCompletionSender&) = delete;
    WorkerCompletionSender& operator=(const WorkerCompletionSender&) = delete;
    WorkerCompletionSender(WorkerCompletionSender&&) noexcept = default;

    WorkerCompletionSender& operator=(WorkerCompletionSender&& other) noexcept {
        if (this != &other) {
            abandon();
            state_ = std::move(other.state_);
        }
        return *this;
    }

    ~WorkerCompletionSender() { abandon(); }

    template <typename Value = T>
        requires(!std::is_void_v<T> && std::convertible_to<Value &&, T>)
    [[nodiscard]] bool complete(Value&& value) noexcept(std::is_nothrow_constructible_v<T, Value&&>) {
        if (!state_ || state_->settled) {
            return false;
        }
        state_->value.emplace(std::forward<Value>(value));
        state_->settled = true;
        const bool accepted = state_->receiverAttached;
        state_->wake.notify();
        state_.reset();
        return accepted;
    }

    [[nodiscard]] bool complete() noexcept
        requires std::is_void_v<T>
    {
        if (!state_ || state_->settled) {
            return false;
        }
        state_->settled = true;
        const bool accepted = state_->receiverAttached;
        state_->wake.notify();
        state_.reset();
        return accepted;
    }

  private:
    void abandon() noexcept {
        if (state_ && !state_->settled) {
            state_->settled = true;
            state_->wake.close();
        }
    }

    std::shared_ptr<WorkerCompletionState<T>> state_;
};

template <typename T>
class WorkerCompletionReceiver final {
  public:
    explicit WorkerCompletionReceiver(std::shared_ptr<WorkerCompletionState<T>> state) noexcept
        : state_(std::move(state)) {}

    WorkerCompletionReceiver(const WorkerCompletionReceiver&) = delete;
    WorkerCompletionReceiver& operator=(const WorkerCompletionReceiver&) = delete;
    WorkerCompletionReceiver(WorkerCompletionReceiver&&) noexcept = default;

    WorkerCompletionReceiver& operator=(WorkerCompletionReceiver&& other) noexcept {
        if (this != &other) {
            detach();
            state_ = std::move(other.state_);
            consumed_ = std::exchange(other.consumed_, false);
        }
        return *this;
    }

    ~WorkerCompletionReceiver() { detach(); }

    [[nodiscard]] ruvia::task<ruvia::wait_result<T>> wait(ruvia::operation_options options = {}) & {
        const auto state = state_;
        if (!state || std::exchange(consumed_, true)) {
            throw std::logic_error("worker completion cannot be awaited twice");
        }
        const auto status = co_await state->wake.wait(std::move(options));
        if (status == ruvia::wait_status::value) {
            if constexpr (std::is_void_v<T>) {
                co_return ruvia::wait_result<void>::from_value();
            } else {
                co_return ruvia::wait_result<T>::from_value(std::move(*state->value));
            }
        }
        co_return ruvia::wait_result<T>::from_status(status);
    }

    ruvia::task<ruvia::wait_result<T>> wait(ruvia::operation_options = {}) && = delete;

  private:
    void detach() noexcept {
        if (state_) {
            state_->receiverAttached = false;
        }
    }

    std::shared_ptr<WorkerCompletionState<T>> state_;
    bool consumed_{ false };
};

template <typename T>
[[nodiscard]] std::pair<WorkerCompletionSender<T>, WorkerCompletionReceiver<T>> makeWorkerCompletion(ruvia::worker_ref worker) {
    auto state = std::make_shared<WorkerCompletionState<T>>(std::move(worker));
    return { WorkerCompletionSender<T>(state), WorkerCompletionReceiver<T>(state) };
}

// Borrowed startup signal; the Worker callback owns its promise.
class WorkerReady final {
  public:
    explicit WorkerReady(std::promise<void>& promise) : promise_(promise) {}

    void set_value() {
        if (!signalled_) {
            promise_.set_value();
            signalled_ = true;
        }
    }

    [[nodiscard]] bool signalled() const noexcept { return signalled_; }

  private:
    std::promise<void>& promise_;
    bool signalled_ = false;
};

// Startup and shutdown run off the target Worker. Ruvia keeps the callable
// alive across co_await and retires it before publishing root completion.
template <typename Run>
void startWorkerTask(const ruvia::web_worker_ref& worker, ruvia::stop_token stop, std::optional<ruvia::root_task<void>>& completion, Run run) {
    if (completion) {
        throw std::logic_error("Worker task is already started");
    }
    std::promise<void> ready;
    auto startup = ready.get_future();
    auto started = worker.submit([ready = std::move(ready), ownerStop = std::move(stop), run = std::move(run)](ruvia::web_worker_context& context) mutable -> ruvia::task<void> {
        WorkerReady signal(ready);
        const ruvia::stop_group combined({ context.worker_state<ruvia::stop_token>(), std::move(ownerStop) });
        const auto cancellation = combined.token();
        try {
            co_await run(context, signal, cancellation);
        } catch (...) {
            if (cancellation.stop_requested()) {
                co_return;
            }
            if (!signal.signalled()) {
                throw;
            }
            try {
                throw;
            } catch (const std::exception& error) {
                LOG_WARN << "Worker task failed: " << error.what();
            } catch (...) {
                LOG_WARN << "Worker task failed: unknown exception";
            }
        }
        if (!signal.signalled() && !cancellation.stop_requested()) {
            throw std::runtime_error("Worker task ended before becoming ready");
        }
    });
    if (!started.accepted()) {
        throw std::runtime_error("Worker rejected task startup");
    }
    auto root = std::move(started).take_value();
    try {
        startup.get();
    } catch (const std::future_error&) {
        // Destroying the unsignalled callback wakes startup even if the job
        // never ran. Join and propagate the original failure or cancellation.
        std::move(root).take_value();
        throw std::system_error(std::make_error_code(std::errc::operation_canceled), "Worker task stopped before becoming ready");
    }
    completion.emplace(std::move(root));
}

inline void joinWorkerTask(std::optional<ruvia::root_task<void>>& completion) noexcept {
    if (completion) {
        completion->wait();
        completion.reset();
    }
}

} // namespace service::utils
