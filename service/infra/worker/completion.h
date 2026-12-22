#pragma once

#include <memory>
#include <optional>
#include <stdexcept>
#include <type_traits>
#include <utility>
#include <variant>

#include <ruvia/operation_options.h>
#include <ruvia/task.h>
#include <ruvia/wait_result.h>
#include <ruvia/worker_ref.h>

#include "service/infra/worker/wake.h"

namespace service::infra {

template <typename T>
struct WorkerCompletionState final {
    explicit WorkerCompletionState(ruvia::worker_ref worker) : wake(std::move(worker)) {}

    WakeLatch wake;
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

} // namespace service::infra
