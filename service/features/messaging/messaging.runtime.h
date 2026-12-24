#pragma once

#include <cstddef>
#include <functional>
#include <optional>
#include <string_view>
#include <utility>

#include <ruvia/db_config.h>
#include <ruvia/stop_token.h>
#include <ruvia/web_worker.h>

#include "service/features/messaging/outbox/outbox.processor.h"
#include "service/infra/worker/task_group.h"

namespace service::messaging::outbox {

// 每个 Worker 发布自己的健康快照。装配层只给一个 Worker 启用数据库监听和调度。
class OutboxRuntime final : private OutboxProcessor {
  public:
    OutboxRuntime(
        observability::RuntimeDiagnostics& observability,
        std::size_t collectorWorkerCount,
        const ruvia::db_config* database,
        std::function<void()> requestConfig,
        Policy policy = {}
    ) : OutboxProcessor(observability, collectorWorkerCount, policy),
        requestConfig_(std::move(requestConfig)) {
        if (database) {
            database_.emplace(*database);
        }
    }

    OutboxRuntime(const OutboxRuntime&) = delete;
    OutboxRuntime& operator=(const OutboxRuntime&) = delete;

    ~OutboxRuntime() { stop(); }

    void start(const infra::WorkerLaunch& launch);

    void stop() noexcept { tasks_.stop(); }

  private:
    void receive(Schedule& schedule, std::string_view payload);

    ruvia::task<void> deliver(ruvia::web_worker_context& context, Schedule& schedule, Lane lane, ruvia::stop_token stop);

    static ruvia::task<void> relay(ruvia::web_worker_context& context, Schedule& schedule, ruvia::stop_token stop);

    static ruvia::task<void> watchOffline(ruvia::web_worker_context& context, Schedule& schedule, ruvia::stop_token stop);

    ruvia::task<void> publishHealth(ruvia::web_worker_context& context);

    ruvia::task<void> maintain(ruvia::web_worker_context& context, Schedule& schedule, ruvia::stop_token stop);

    ruvia::task<void> dispatch(ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop);

    ruvia::task<void> run(ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop);

    std::function<void()> requestConfig_;
    std::optional<ruvia::db_config> database_;
    infra::WorkerTaskGroup<> tasks_;
};

} // namespace service::messaging::outbox
