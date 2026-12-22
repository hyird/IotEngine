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
#include "service/common/live/live.port.h"
#include "service/common/worker/identity.h"
#include "service/features/messaging/outbox/outbox.processor.h"
#include "service/features/messaging/outbox/outbox.transport.h"
#include "service/utils/log.h"
#include "service/utils/redis.h"
#include "service/utils/worker_task.h"

namespace service::messaging::outbox {

// Runs per Service Worker:
// - Every Worker maintains its own WorkerSnapshotEntity health lease in Redis.
// - The coordinator wakes independent delivery lanes on notification, recovery
//   or a durable deadline. PostgreSQL fences claims across lease handovers.
class OutboxRuntime final : private OutboxProcessor {
  public:
    OutboxRuntime(
        observability::RuntimeDiagnostics& observability,
        std::size_t collectorWorkerCount,
        std::size_t serviceWorkerCount,
        ruvia::db_config database,
        Policy policy = {}
    ) : OutboxProcessor(observability, collectorWorkerCount, serviceWorkerCount, policy),
        database_(std::move(database)) {}

    OutboxRuntime(const OutboxRuntime&) = delete;
    OutboxRuntime& operator=(const OutboxRuntime&) = delete;

    ~OutboxRuntime() { stop(); }

    void start(ruvia::web_worker_ref worker);

    void stop() noexcept;

  private:
    using Wake = service::utils::WorkerWake;

    // Owned by run() on this Worker; join all readers before releasing the latches.
    struct Schedule final {
        Wake business;
        Wake refresh;
        Wake vpn;
        Wake metrics;
        bool coordinator{};

        void notify() noexcept {
            business.notify();
            refresh.notify();
            vpn.notify();
            metrics.notify();
        }
    };

    ruvia::task<void> deliver(ruvia::web_worker_context& context, Schedule& schedule, Lane lane, Wake& wake, ruvia::stop_token stop);

    ruvia::task<void> maintain(ruvia::web_worker_context& context, Schedule& schedule, ruvia::stop_token stop);

    ruvia::task<void> run(ruvia::web_worker_context& context, service::utils::WorkerReady& ready, ruvia::stop_token stop);

    ruvia::db_config database_;
    std::unique_ptr<ruvia::stop_source> stopSource_;
    std::optional<ruvia::root_task<void>> stopped_;
    std::atomic_bool running_{ false };
};

} // namespace service::messaging::outbox
