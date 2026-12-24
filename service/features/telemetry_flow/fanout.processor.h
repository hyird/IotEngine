#pragma once

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>
#include <ruvia/worker_ref.h>

#include "service/features/live/hub/hub.processor.h"
#include "service/features/telemetry/latest/latest.processor.h"
#include "service/infra/worker/task_group.h"
#include "service/infra/worker/wake.h"

namespace service::telemetry {

// 一个事务提交后读者需要的内容。设备 ID 以逗号分隔。
struct Changes final {
    // 空串表示未变化，星号表示该主题全部设备。
    static constexpr std::string_view kEverything = "*";
    std::vector<latest::LiveDelta> deltas;
    std::string realtime;
    std::string history;
};

// SSE 的 ID 通知和快照的帧增量相互独立。只有目标 Worker 能访问自己的 hub 和 LiveView。
struct LiveEndpoint final {
    ruvia::web_worker_ref worker;
    std::weak_ptr<live::LiveHub> hub;
    std::shared_ptr<const std::atomic_size_t> realtime;
    std::shared_ptr<const std::atomic_size_t> history;
    std::shared_ptr<latest::DeviceInterests> devices = std::make_shared<latest::DeviceInterests>();

    [[nodiscard]] bool wanted() const { return realtime->load() || history->load() || devices->generation(); }

    struct Audience final {
        bool realtime;
        bool history;
        std::uint64_t generation;

        [[nodiscard]] bool empty() const { return !realtime && !history && !generation; }
    };

    [[nodiscard]] Audience audience(const Changes& changes) const {
        return { !changes.realtime.empty() && realtime->load(), !changes.history.empty() && history->load(), changes.deltas.empty() ? 0 : devices->generation() };
    }

    // 队列满时只合并失效主题，不积压帧。完成通道只唤醒目标上已运行的维护任务。
    class Overflow final {
      public:
        void bind(ruvia::worker_ref worker, const std::shared_ptr<infra::WakeLatch>& wake) {
            std::lock_guard lock(mutex_);
            worker_ = std::move(worker);
            wake_ = wake;
        }

        void signal(Audience audience) {
            ruvia::worker_ref worker;
            std::weak_ptr<infra::WakeLatch> wake;
            {
                std::lock_guard lock(mutex_);
                const bool pending = realtime_ || history_;
                realtime_ = realtime_ || audience.realtime || audience.generation;
                history_ = history_ || audience.history;
                if (pending) {
                    return;
                }
                worker = worker_;
                wake = wake_;
            }
            (void)worker.defer_completion([wake = std::move(wake)] {
                if (const auto target = wake.lock()) {
                    target->notify();
                }
            });
        }

        void flush(latest::LiveView& view, live::LiveHub& hub, std::string_view realtime, std::string_view history) {
            bool reset;
            bool refreshHistory;
            {
                std::lock_guard lock(mutex_);
                reset = std::exchange(realtime_, false);
                refreshHistory = std::exchange(history_, false);
            }
            if (reset) {
                view.invalidate();
                hub.notifySubscribers(realtime, {});
            }
            if (refreshHistory) {
                hub.notifySubscribers(history, {});
            }
        }

      private:
        std::mutex mutex_;
        ruvia::worker_ref worker_;
        std::weak_ptr<infra::WakeLatch> wake_;
        bool realtime_{};
        bool history_{};
    };

    std::shared_ptr<Overflow> overflow = std::make_shared<Overflow>();
};

using LiveEndpoints = std::vector<LiveEndpoint>;

// 把已提交的变化直接送给本进程有读者的 Worker。
class Fanout final {
  public:
    using Clock = std::chrono::steady_clock;

    void bind(std::shared_ptr<const LiveEndpoints> endpoints) { endpoints_ = std::move(endpoints); }

    // 没有任何读者时不必构造 Changes。
    [[nodiscard]] bool wanted() const;
    void publish(ruvia::web_worker_context& context, const std::shared_ptr<const Changes>& changes);

    // 在线与连接到期、配置和积压失效。
    ruvia::task<void> maintain(ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop);

  private:
    std::shared_ptr<const LiveEndpoints> endpoints_;
};

} // namespace service::telemetry
