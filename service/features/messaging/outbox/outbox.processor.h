#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string_view>

#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/task_group.h>
#include <ruvia/web_worker.h>

#include "service/features/messaging/messaging.config.h"
#include "service/features/observability/runtime_diagnostics.h"
#include "service/features/open_access/event_dispatcher.h"
#include "service/infra/worker/work_signal.h"

namespace service::messaging::outbox {

// 只在挑选期间排除已在途的资源；动作、回执和连接均由认领它们的 Worker 持有。
struct Queues final {
    struct Actions final {
        infra::WorkSignal signal{ true };
        std::mutex mutex;
        std::set<std::string_view> active;
        std::size_t count{};
        std::size_t bytes{};
    } business, vpn;

    access::delivery::Window reports;
    infra::WorkSignal metrics{ true };
    infra::WorkSignal retention{ true };
    std::atomic<std::shared_ptr<const observability::OutboxSample>> sample;
    std::chrono::steady_clock::time_point earliestSample{}; // 仅采样批次访问

    void reportsReady() {
        reports.signal.request();
        metrics.request();
    }
};

class OutboxProcessor {
  public:
    void published() {
        queues_.metrics.request();
        if (policy_.retentionDays > 0) {
            queues_.retention.requestIfUnarmed();
        }
    }

  protected:
    using Clock = std::chrono::steady_clock;
    using Deadline = std::optional<Clock::time_point>;

    OutboxProcessor(observability::RuntimeDiagnostics& diagnostics, Queues& queues, Policy policy)
        : observability_(diagnostics), queues_(queues), policy_(policy) {}

    enum class Lane : bool { Business,
                             Vpn };

    struct Batch;
    ruvia::task<Deadline> advance(ruvia::web_worker_context& context, Lane lane, ruvia::task_group& tasks, ruvia::stop_token stop);
    ruvia::task<void> publish(ruvia::web_worker_context& context, std::unique_ptr<Batch> batch, ruvia::stop_token stop);
    ruvia::task<Deadline> collectMetrics(ruvia::web_worker_context& context);
    ruvia::task<Deadline> cleanup(ruvia::web_worker_context& context);
    void recordPublished(std::uint64_t count);

    observability::RuntimeDiagnostics& observability_;
    Queues& queues_;
    const Policy policy_;
};

} // namespace service::messaging::outbox
