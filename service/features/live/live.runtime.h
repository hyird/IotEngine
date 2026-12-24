#pragma once

#include <functional>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include <ruvia/redis_executor.h>
#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>
#include <ruvia/worker_ref.h>

#include "service/features/live/hub/hub.processor.h"
#include "service/infra/worker/task_group.h"

namespace service::live {

// Shared by Service Workers (with a session pattern) and Collector Workers.
ruvia::task<void> runPubSubMux(
    ruvia::redis_executor redis,
    ruvia::worker_ref worker,
    std::shared_ptr<LiveHub> hub,
    std::vector<std::string> staticChannels,
    std::optional<std::string> sessionPattern,
    std::function<void()> onInitialReady,
    ruvia::stop_token stop
);

// 每个 Service Worker 共用一条 Redis Pub/Sub 连接。
class LiveChangeRuntime final {
  public:
    explicit LiveChangeRuntime(std::shared_ptr<LiveHub> hub) : hub_(std::move(hub)) {
        if (!hub_) {
            throw std::invalid_argument("live runtime requires a Worker hub");
        }
    }

    void start(const infra::WorkerLaunch& launch);

    void stop() noexcept { tasks_.stop(); }

    ~LiveChangeRuntime() { stop(); }

  private:
    ruvia::task<void> run(ruvia::web_worker_context& context, service::infra::StartupSignal& ready, ruvia::stop_token stop);

    infra::WorkerTaskGroup<> tasks_;
    std::shared_ptr<LiveHub> hub_;
};

} // namespace service::live
