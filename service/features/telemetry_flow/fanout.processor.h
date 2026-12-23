#pragma once

#include <atomic>
#include <chrono>
#include <cstddef>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <vector>

#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/features/live/hub/hub.processor.h"
#include "service/features/telemetry/latest/latest.processor.h"
#include "service/infra/worker/task_group.h"
#include "service/infra/worker/wake.h"

namespace service::telemetry {

// 启动前发布一次。只有目标 Worker 能访问自己的 hub 和 LiveView；读者计数只用于决定是否投递。
struct LiveEndpoint final {
    ruvia::web_worker_ref worker;
    std::weak_ptr<live::LiveHub> hub;
    std::shared_ptr<const std::atomic_size_t> readers;
};

using LiveEndpoints = std::vector<LiveEndpoint>;

// 一个事务提交后读者需要的内容，同进程各 Worker 共享同一份。设备 ID 以逗号分隔。
struct Changes final {
    // 空串表示未变化，星号表示该主题全部设备。
    static constexpr std::string_view kEverything = "*";
    std::vector<latest::LiveDelta> deltas;
    std::string realtime;
    std::string history;
};

// 把已提交的变化送给读者：同进程直接投递增量；其他实例有读者时才经 Redis 通知，由对方重新读库。
class Fanout final {
  public:
    using Clock = std::chrono::steady_clock;

    void bind(std::shared_ptr<const LiveEndpoints> endpoints) { endpoints_ = std::move(endpoints); }

    // 没有任何读者时不必构造 Changes。
    [[nodiscard]] bool wanted() const;
    void publish(ruvia::web_worker_context& context, const std::shared_ptr<const Changes>& changes);

    // 在线与连接到期、跨实例通知。
    ruvia::task<void> maintain(ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop);

  private:
    // 等待发往其他实例的通知，多次提交合并为一条。
    struct Outgoing final {
        std::set<std::string, std::less<>> realtime;
        std::set<std::string, std::less<>> history;
        bool everything{};
        // 本进程某个 Worker 队列已满，需要它也按远端通知处理。
        bool includeSelf{};

        [[nodiscard]] bool empty() const { return !everything && realtime.empty() && history.empty(); }
    };

    ruvia::task<void> exchange(const ruvia::redis_executor& redis, const common::WorkerIdentity& owner);

    std::shared_ptr<const LiveEndpoints> endpoints_;
    infra::WakeLatch* wake_{};
    Outgoing outgoing_;
    // 其他实例声明有读者的有效期。
    Clock::time_point remoteReaders_{};
    // 本 Worker 下一次声明自己有读者的时间。
    Clock::time_point announcement_{};
};

} // namespace service::telemetry
