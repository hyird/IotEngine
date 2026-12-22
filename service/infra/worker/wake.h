#pragma once

#include <utility>

#include <ruvia/operation_options.h>
#include <ruvia/pool_lease.h>
#include <ruvia/task.h>
#include <ruvia/wait_result.h>
#include <ruvia/worker_ref.h>

namespace service::infra {

// Single-worker coalescing wake latch backed by a 1-slot pool_lease_scheduler.
// Slot 0 stays held while idle and is released on notify(); close() resolves
// current and future waits with wait_status::closed.
class WakeLatch final {
  public:
    explicit WakeLatch(ruvia::worker_ref worker)
        : scheduler_(1, std::move(worker)) {
        (void)scheduler_.try_acquire();
    }

    ~WakeLatch() {
        if (held_) {
            scheduler_.release(0);
        }
    }

    WakeLatch(const WakeLatch&) = delete;
    WakeLatch& operator=(const WakeLatch&) = delete;
    WakeLatch(WakeLatch&&) = delete;
    WakeLatch& operator=(WakeLatch&&) = delete;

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

} // namespace service::infra
