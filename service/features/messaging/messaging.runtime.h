#pragma once

#include <algorithm>
#include <atomic>
#include <chrono>
#include <exception>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>

#include <ruvia/db_config.h>
#include <ruvia/operation_options.h>
#include <ruvia/stop_token.h>
#include <ruvia/task_group.h>
#include <ruvia/web_worker.h>
#include <ruvia/worker_timer.h>

#include "service/common/live/live.message.h"
#include "service/common/worker/identity.h"
#include "service/features/messaging/outbox/outbox.processor.h"
#include "service/features/messaging/outbox/outbox.transport.h"
#include "service/infra/logging/log.h"
#include "service/infra/worker/task_group.h"
#include "service/infra/worker/wake.h"

namespace service::messaging::outbox {

// Runs per Service Worker:
// - Every Worker maintains its own WorkerSnapshotEntity health lease in Redis.
// - The coordinator holds the only LISTEN session: committed changes wake event
//   delivery and offline checks, and are relayed to every Worker as live topics.
//   PostgreSQL fences claims across lease handovers.
class OutboxRuntime final : private OutboxProcessor {
  public:
    OutboxRuntime(
        observability::RuntimeDiagnostics& observability,
        std::size_t collectorWorkerCount,
        ruvia::db_config database,
        Policy policy = {}
    ) : OutboxProcessor(observability, collectorWorkerCount, policy),
        database_(std::move(database)) {}

    OutboxRuntime(const OutboxRuntime&) = delete;
    OutboxRuntime& operator=(const OutboxRuntime&) = delete;

    ~OutboxRuntime() { stop(); }

    void start(const infra::WorkerLaunch& launch);

    void stop() noexcept { tasks_.stop(); }

  private:
    using Wake = service::infra::WakeLatch;

    // Owned by run() on this Worker; join all readers before releasing the latches.
    struct Schedule final {
        Wake business;
        Wake vpn;
        Wake refresh;
        Wake offline;
        Wake metrics;
        message::live::ChangeSet changes{};
        bool coordinator{};

        void deliver() noexcept {
            business.notify();
            vpn.notify();
            metrics.notify();
        }
    };

    static void receive(Schedule& schedule, std::optional<std::string_view> payload);

    ruvia::task<void> deliver(ruvia::web_worker_context& context, Schedule& schedule, Lane lane, Wake& wake, ruvia::stop_token stop);

    static ruvia::task<void> relay(ruvia::web_worker_context& context, Schedule& schedule, ruvia::stop_token stop);

    static ruvia::task<void> watchOffline(ruvia::web_worker_context& context, Schedule& schedule, ruvia::stop_token stop);

    ruvia::task<void> maintain(ruvia::web_worker_context& context, Schedule& schedule, ruvia::stop_token stop);

    ruvia::task<void> run(ruvia::web_worker_context& context, service::infra::StartupSignal& ready, ruvia::stop_token stop);

    ruvia::db_config database_;
    infra::WorkerTaskGroup<> tasks_;
};

} // namespace service::messaging::outbox
