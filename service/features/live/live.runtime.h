#pragma once

#include <memory>
#include <stdexcept>
#include <utility>

#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/common/live/live.message.h"
#include "service/features/live/hub/hub.processor.h"
#include "service/infra/worker/task_group.h"
#include "service/infra/worker/wake.h"

namespace service::live {

// 同一 Worker 上的订阅共用一条 Redis Pub/Sub 连接。
class LiveChangeRuntime final {
  public:
    explicit LiveChangeRuntime(std::shared_ptr<LiveHub> hub) : hub_(std::move(hub)) {
        if (!hub_) {
            throw std::invalid_argument("live runtime requires a Worker hub");
        }
    }

    void start(const infra::WorkerLaunch& launch);

    void changed(std::string_view topic, std::string_view ids);

    void stop() noexcept { tasks_.stop(); }

    ~LiveChangeRuntime() { stop(); }

  private:
    ruvia::task<void> run(ruvia::web_worker_context& context, service::infra::StartupSignal& ready, ruvia::stop_token stop);

    ruvia::task<void> publishChanges(ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop);

    infra::WorkerTaskGroup<2> tasks_;
    std::shared_ptr<LiveHub> hub_;
    message::live::ChangeSet changes_;
    infra::WakeLatch* wake_{};
};

} // namespace service::live
