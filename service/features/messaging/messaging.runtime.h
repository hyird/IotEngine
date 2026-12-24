#pragma once

#include <functional>
#include <string_view>
#include <utility>

#include <ruvia/db_config.h>
#include <ruvia/stop_token.h>
#include <ruvia/web_worker.h>

#include "service/features/messaging/outbox/outbox.processor.h"
#include "service/infra/worker/task_group.h"

namespace service::messaging::outbox {

// 仅在持有数据库监听会话的 Worker 上运行。
class OutboxRuntime final : private OutboxProcessor {
  public:
    static constexpr char kName[] = "outbox";

    OutboxRuntime(
        observability::RuntimeDiagnostics& observability,
        const ruvia::db_config& database,
        std::function<void(std::string_view)> onChange,
        Policy policy
    ) : OutboxProcessor(observability, policy),
        onChange_(std::move(onChange)), database_(database) {}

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

    ruvia::task<void> maintain(ruvia::web_worker_context& context, Schedule& schedule, ruvia::stop_token stop);

    ruvia::task<void> dispatch(ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop);

    std::function<void(std::string_view)> onChange_;
    ruvia::db_config database_;
    infra::WorkerTaskGroup<> tasks_;
};

} // namespace service::messaging::outbox
