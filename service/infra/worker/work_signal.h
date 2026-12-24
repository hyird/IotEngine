#pragma once

#include <algorithm>
#include <chrono>
#include <memory>
#include <mutex>
#include <optional>
#include <utility>
#include <vector>

#include "service/infra/worker/wake.h"

namespace service::infra {

// 只用于不能重复或并发推进的工作。空闲时就地唤醒；已有一批在途时，
// 记下下一次变更来自哪个 Worker，等前一批退出。没有任务队列或常驻执行者。
class WorkSignal final {
  public:
    explicit WorkSignal(bool pending = false) : pending_(pending) {}

    class Waiter final {
      public:
        Waiter(WorkSignal& signal, const ruvia::worker_ref& worker)
            : signal_(signal), worker_(worker), wake_(std::make_shared<WakeLatch>(worker)) {
            const std::lock_guard lock(signal_.mutex_);
            signal_.waiters_.push_back(this);
        }

        Waiter(const Waiter&) = delete;
        Waiter& operator=(const Waiter&) = delete;

        ~Waiter() {
            const std::lock_guard lock(signal_.mutex_);
            std::erase(signal_.waiters_, this);
            if (signal_.active_ == this) {
                signal_.active_ = nullptr;
            }
            if (signal_.armed_ == this) {
                signal_.armed_ = nullptr;
                signal_.pending_ = true;
            }
            if (signal_.origin_ == this) {
                signal_.origin_ = nullptr;
            }
            if (!signal_.active_ && signal_.pending_) {
                signal_.wakeOrigin();
            }
        }

        // 即将重读完整状态，之前到达的请求已被本批覆盖。读取期间的新请求必须保留。
        void consume() {
            const std::lock_guard lock(signal_.mutex_);
            signal_.origin_ = nullptr;
            signal_.pending_ = false;
        }

        [[nodiscard]] bool tryTake() {
            const std::lock_guard lock(signal_.mutex_);
            return take();
        }

        // 截止只挂在完成这一批的 Worker 上。另一次变更接手后，旧的本地
        // 超时即使到达也不能再次触发业务查询。
        ruvia::task<bool> next(ruvia::stop_token stop, std::optional<std::chrono::steady_clock::time_point> deadline = {}) {
            for (;;) {
                ruvia::operation_options options{ .stop_token_ = stop };
                {
                    const std::lock_guard lock(signal_.mutex_);
                    if (signal_.active_ == this) {
                        signal_.active_ = nullptr;
                        signal_.armed_ = deadline ? this : nullptr;
                        if (signal_.origin_ && signal_.origin_ != this) {
                            signal_.wakeOrigin();
                        }
                    }
                    if (stop.stop_requested()) {
                        co_return false;
                    }
                    if (signal_.armed_ == this) {
                        if (*deadline <= std::chrono::steady_clock::now()) {
                            signal_.pending_ = true;
                        } else {
                            options.timeout_.emplace(*deadline);
                        }
                    }
                    if (take()) {
                        co_return true;
                    }
                }
                const auto status = co_await wake_->wait(std::move(options));
                if (status != ruvia::wait_status::value && status != ruvia::wait_status::timed_out) {
                    co_return false;
                }
            }
        }

      private:
        friend class WorkSignal;

        bool take() {
            if (!signal_.pending_ || signal_.active_ || (signal_.origin_ && signal_.origin_ != this)) {
                return false;
            }
            signal_.pending_ = false;
            signal_.active_ = this;
            signal_.origin_ = nullptr;
            signal_.armed_ = nullptr;
            return true;
        }

        WorkSignal& signal_;
        ruvia::worker_ref worker_;
        std::shared_ptr<WakeLatch> wake_;
    };

    // 新的固定期限（例如会话租约）不会早于已经挂起的同类截止。
    void requestIfUnarmed() { request(false); }

    void request() { request(true); }

  private:
    void request(bool canAdvanceDeadline) {
        const std::lock_guard lock(mutex_);
        if ((!canAdvanceDeadline && armed_) || std::exchange(pending_, true)) {
            return;
        }
        const auto local = std::ranges::find_if(waiters_, [](const Waiter* waiter) {
            return waiter->worker_.is_current();
        });
        if (local != waiters_.end()) {
            origin_ = *local;
        }
        if (!active_) {
            wakeOrigin();
        }
    }

    // 持锁只选择已有等待者并安排恢复，不在此执行用户回调或业务操作。
    void wakeOrigin() {
        if (waiters_.empty()) {
            return;
        }
        auto& waiter = origin_ ? *origin_ : *waiters_.back();
        if (waiter.worker_.is_current()) {
            waiter.wake_->notify();
        } else {
            (void)waiter.worker_.defer_completion([wake = std::weak_ptr(waiter.wake_)] {
                if (const auto latch = wake.lock()) {
                    latch->notify();
                }
            });
        }
    }

    std::mutex mutex_;
    std::vector<Waiter*> waiters_;
    Waiter* active_{};
    Waiter* origin_{};
    Waiter* armed_{};
    bool pending_;
};

} // namespace service::infra
