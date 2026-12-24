#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>

#include <ruvia/db_result.h>
#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/features/messaging/messaging.config.h"
#include "service/features/observability/runtime_diagnostics.h"
#include "service/features/open_access/event_dispatcher.h"
#include "service/infra/worker/work_signal.h"

namespace service::messaging::outbox {

struct Acknowledgements final {
    std::string claimId;
    std::string ids;

    [[nodiscard]] bool empty() const noexcept { return ids.empty(); }
};

// 每条有序路径只交接上批已完成的确认，不交接 I/O、连接或协程。
struct Queues final {
    struct Actions final {
        infra::WorkSignal signal{ true };
        Acknowledgements published;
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

    struct Batch final {
        std::string claimId;
        Clock::time_point started;
        std::optional<ruvia::db_rows> rows;
        Deadline deadline;
    };

    ruvia::task<Batch> advance(ruvia::web_worker_context& context, Lane lane, Acknowledgements& previous, bool admit);
    ruvia::task<void> publish(ruvia::web_worker_context& context, Batch& batch, Acknowledgements& published, const ruvia::stop_token& stop);
    ruvia::task<Deadline> collectMetrics(ruvia::web_worker_context& context);
    ruvia::task<Deadline> cleanup(ruvia::web_worker_context& context);
    void recordPublished(std::uint64_t count);

    observability::RuntimeDiagnostics& observability_;
    Queues& queues_;
    const Policy policy_;
};

} // namespace service::messaging::outbox
