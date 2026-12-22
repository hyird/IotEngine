#pragma once

#include <chrono>
#include <cstddef>
#include <exception>
#include <functional>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/redis_executor.h>
#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/task_group.h>
#include <ruvia/web_worker.h>
#include <ruvia/worker_timer.h>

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

// Owns the Worker's single multiplexed Redis Pub/Sub connection (backing SSE,
// auth revocation, outbox wakeups, stream consumers, VPN scheduling, and
// transient GB28181 replies) and the event-driven runtime-config relay for
// Collector Workers (zero blocking Redis connections).
class LiveChangeRuntime final {
  public:
    LiveChangeRuntime(
        std::size_t collectorWorkerCount,
        std::shared_ptr<LiveHub> hub
    ) : collectorWorkerCount_(collectorWorkerCount), hub_(std::move(hub)) {
        if (!hub_) {
            throw std::invalid_argument("live runtime requires a Worker hub");
        }
        if (collectorWorkerCount_ == 0) {
            throw std::invalid_argument("live runtime requires collector workers");
        }
    }

    void start(const infra::WorkerLaunch& launch);

    void stop() noexcept { tasks_.stop(); }

    ~LiveChangeRuntime() { stop(); }

  private:
    ruvia::task<void> pumpPubSub(ruvia::web_worker_context& context, std::optional<service::infra::StartupSignal*>& initialReady, ruvia::stop_token stop);

    ruvia::task<void> relayRuntimeChanges(ruvia::web_worker_context& context, std::string cursor, ruvia::stop_token stop);

    ruvia::task<void> run(ruvia::web_worker_context& context, service::infra::StartupSignal& ready, ruvia::stop_token stop);

    infra::WorkerTaskGroup<> tasks_;
    std::size_t collectorWorkerCount_;
    std::shared_ptr<LiveHub> hub_;
};

} // namespace service::live
