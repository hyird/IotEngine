#pragma once

#include "service/features/messaging/outbox/outbox.processor.h"
#include "service/infra/worker/task_group.h"

namespace service::messaging::outbox {

class OutboxRuntime final : private OutboxProcessor {
  public:
    OutboxRuntime(observability::RuntimeDiagnostics& diagnostics, Queues& queues, Policy policy)
        : OutboxProcessor(diagnostics, queues, policy) {}

    using OutboxProcessor::published;

    void start(const infra::WorkerLaunch& launch);

    void stop() noexcept { tasks_.stop(); }

  private:
    ruvia::task<void> deliver(ruvia::web_worker_context& context, Lane lane, ruvia::stop_token stop);
    ruvia::task<void> monitor(ruvia::web_worker_context& context, ruvia::stop_token stop);
    ruvia::task<void> prune(ruvia::web_worker_context& context, ruvia::stop_token stop);

    infra::WorkerTaskGroup<5> tasks_;
};

} // namespace service::messaging::outbox
