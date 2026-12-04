#pragma once

#include <ruvia/event_loop.h>
#include <exception>
#include <future>
#include <iostream>
#include <optional>
#include <stdexcept>
#include <ruvia/stop_token.h>
#include <system_error>
#include <ruvia/task.h>
#include <utility>
#include <ruvia/web_worker.h>

namespace service::utils {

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
                std::cerr << "Worker task failed: " << error.what() << '\n';
            } catch (...) {
                std::cerr << "Worker task failed: unknown exception\n";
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
