#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>

#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/features/messaging/messaging.config.h"
#include "service/features/observability/runtime_diagnostics.h"

namespace service::messaging::outbox {

class OutboxProcessor {
  protected:
    using Clock = std::chrono::steady_clock;

    OutboxProcessor(observability::RuntimeDiagnostics& diagnostics, std::size_t collectors, std::size_t workers, Policy policy)
        : observability_(diagnostics), collectorWorkerCount_(collectors), serviceWorkerCount_(workers), policy_(policy) {}

    enum class Lane : std::int32_t { Business,
                                     Refresh,
                                     Vpn,
                                     Offline };

    ruvia::task<std::optional<Clock::time_point>> nextAvailable(ruvia::web_worker_context& context, Lane lane);
    ruvia::task<bool> dispatch(ruvia::web_worker_context& context, Lane lane, ruvia::stop_token stop);
    ruvia::task<void> collectMetrics(ruvia::web_worker_context& context);
    ruvia::task<void> publishDiagnostics(ruvia::web_worker_context& context);
    ruvia::task<void> retireDiagnostics(ruvia::web_worker_context& context);
    [[nodiscard]] std::optional<Clock::time_point> nextAgeAlert() const;
    void updateAgeAlert();
    ruvia::task<Clock::time_point> cleanupReceipts(ruvia::web_worker_context& context);
    static ruvia::task<std::optional<Clock::time_point>> checkOffline(ruvia::web_worker_context& context, ruvia::stop_token stop);
    void updateAlert(std::string name, std::int64_t value, std::int64_t threshold);

    observability::RuntimeDiagnostics& observability_;
    std::size_t collectorWorkerCount_{};
    std::size_t serviceWorkerCount_{};
    Policy policy_;
    std::optional<std::uint64_t> snapshotRevision_;
    std::int64_t snapshotOldestAtMs_ = 0;
    std::int64_t oldestOutboxAtMs_ = 0;
    bool ageAlertActive_ = false;
};

} // namespace service::messaging::outbox
