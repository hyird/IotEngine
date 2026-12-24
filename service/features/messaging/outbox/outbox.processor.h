#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>

#include <ruvia/db_result.h>
#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>
#include <ruvia/worker_ref.h>

#include "service/common/live/live.message.h"
#include "service/features/messaging/messaging.config.h"
#include "service/features/observability/runtime_diagnostics.h"

namespace service::messaging::outbox {

struct Schedule;

// 全进程最多挂一个唤醒。无告警时只唤醒投递，空 ID 串表示刷新全部告警。
class Reports final : public std::enable_shared_from_this<Reports> {
  public:
    void notify(std::optional<std::string> alertIds);

  private:
    friend class OutboxRuntime;
    ruvia::worker_ref worker_;
    Schedule* schedule_{}; // 只在监听 Worker 上访问。
    std::mutex mutex_;
    bool pending_{};
    std::optional<std::string> alerts_;
};

class OutboxProcessor {
  protected:
    using Clock = std::chrono::steady_clock;

    OutboxProcessor(observability::RuntimeDiagnostics& diagnostics, std::size_t collectors, Policy policy)
        : observability_(diagnostics), collectorWorkerCount_(collectors), policy_(policy) {}

    // VPN 操作耗时较长，单独认领，不阻塞其他事件。
    enum class Lane : bool { Business,
                             Vpn };

    struct Acknowledgements final {
        std::string claimId;
        std::string ids;
        std::string blocked;

        [[nodiscard]] bool empty() const noexcept { return ids.empty() && blocked.empty(); }
    };

    struct Batch final {
        std::string claimId;
        Clock::time_point started;
        std::optional<ruvia::db_rows> rows;
        std::optional<Clock::time_point> deadline;
    };

    ruvia::task<Batch> advance(ruvia::web_worker_context& context, Lane lane, Acknowledgements previous, bool admit);
    ruvia::task<void> publish(ruvia::web_worker_context& context, Batch& batch, Acknowledgements& published, const ruvia::stop_token& stop);
    static ruvia::task<void> refresh(ruvia::web_worker_context& context, const message::live::ChangeSet& changes);
    ruvia::task<void> collectMetrics(ruvia::web_worker_context& context);
    ruvia::task<void> publishDiagnostics(ruvia::web_worker_context& context);
    ruvia::task<void> retireDiagnostics(ruvia::web_worker_context& context);
    [[nodiscard]] std::optional<Clock::time_point> nextAgeAlert() const;
    void updateAgeAlert();
    ruvia::task<Clock::time_point> cleanup(ruvia::web_worker_context& context);
    static ruvia::task<std::optional<Clock::time_point>> checkOffline(ruvia::web_worker_context& context, ruvia::stop_token stop);
    void updateAlert(std::string name, std::int64_t value, std::int64_t threshold);

    observability::RuntimeDiagnostics& observability_;
    std::size_t collectorWorkerCount_{};
    Policy policy_;
    std::optional<std::uint64_t> snapshotRevision_;
    std::int64_t snapshotOldestAtMs_ = 0;
    std::int64_t oldestOutboxAtMs_ = 0;
    bool ageAlertActive_ = false;
};

} // namespace service::messaging::outbox
