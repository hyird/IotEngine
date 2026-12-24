#pragma once

#include <array>
#include <cstddef>
#include <exception>
#include <functional>
#include <future>
#include <optional>
#include <stdexcept>
#include <string_view>
#include <system_error>
#include <utility>

#include <ruvia/event_loop_ref.h>
#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>

namespace service::infra {

// 任务组停止不等于 Worker 停机。只有 Worker 已停准入且在途 I/O 确实被取消才算正常退出。
[[nodiscard]] inline bool workerCancelled(const ruvia::web_worker_context& context, const std::exception& error) noexcept {
    const auto* io = dynamic_cast<const std::system_error*>(&error);
    return io && io->code() == std::errc::operation_canceled && !context.worker().accepting();
}

// Borrowed startup signal; the Worker callback owns its promise.
class StartupSignal final {
  public:
    explicit StartupSignal(std::promise<void>& promise) : promise_(promise) {}

    void markReady() {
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

// Lifecycle calls start/stop off-loop. The group owns the failure callback
// until all roots on its Worker have retired.
struct WorkerLaunch final {
    ruvia::web_worker_ref worker;
    std::function<void(std::string_view)> fail;
};

template <std::size_t Count = 1>
class WorkerTaskGroup final {
    static_assert(Count > 0);

  public:
    WorkerTaskGroup() = default;
    WorkerTaskGroup(const WorkerTaskGroup&) = delete;
    WorkerTaskGroup& operator=(const WorkerTaskGroup&) = delete;

    ~WorkerTaskGroup() { stop(); }

    template <typename Run>
    void start(const WorkerLaunch& launch, Run run) {
        if (stop_) {
            throw std::logic_error("Worker tasks already started");
        }
        if (!launch.worker.valid() || !launch.fail) {
            throw std::invalid_argument("incomplete Worker launch");
        }
        reportFailure_ = launch.fail;
        stop_.emplace();
        try {
            for (std::size_t index = 0; index < Count; ++index) {
                startOne(launch, run, index);
            }
        } catch (...) {
            stop();
            throw;
        }
    }

    // Only the owning Worker reports faults. Stop sibling roots, but never
    // join them here: the failing task can itself be one of those roots.
    void fail(std::string_view reason) {
        if (stop_->request_stop()) {
            reportFailure_(reason);
        }
    }

    void stop() noexcept {
        if (!stop_) {
            return;
        }
        stop_->request_stop();
        for (auto& root : roots_) {
            if (root) {
                root->wait();
                root.reset();
            }
        }
        stop_.reset();
        reportFailure_ = {};
    }

  private:
    template <typename Run>
    void startOne(const WorkerLaunch& launch, Run run, std::size_t index) {
        std::promise<void> ready;
        auto startup = ready.get_future();
        auto started = launch.worker.submit([this, ready = std::move(ready), ownerStop = stop_->token(), run = std::move(run), index](ruvia::web_worker_context& context) mutable -> ruvia::task<void> {
            StartupSignal signal(ready);
            const ruvia::stop_group combined({ context.worker_state<ruvia::stop_token>(), std::move(ownerStop) });
            const auto cancellation = combined.token();
            try {
                co_await run(context, signal, cancellation, index);
            } catch (...) {
                if (cancellation.stop_requested()) {
                    co_return;
                }
                if (!signal.signalled()) {
                    throw;
                }
                fail("background task threw after startup");
                co_return;
            }
            if (!cancellation.stop_requested()) {
                if (!signal.signalled()) {
                    throw std::runtime_error("Worker task ended before becoming ready");
                }
                fail("background task exited unexpectedly");
            }
        });
        if (!started.accepted()) {
            throw std::runtime_error("Worker rejected task startup");
        }
        auto root = std::move(started).take_value();
        try {
            startup.get();
        } catch (const std::future_error&) {
            // A rejected or unsignalled callback breaks the promise. Consume
            // the root to propagate its original exception before rollback.
            std::move(root).take_value();
            throw std::system_error(std::make_error_code(std::errc::operation_canceled), "Worker task stopped before becoming ready");
        }
        roots_[index].emplace(std::move(root));
    }

    std::function<void(std::string_view)> reportFailure_;
    std::optional<ruvia::stop_source> stop_;
    std::array<std::optional<ruvia::root_task<void>>, Count> roots_;
};

} // namespace service::infra
