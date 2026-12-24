#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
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
#include "service/infra/worker/wake.h"

namespace service::messaging::outbox {

struct Schedule;

// 全进程最多挂一个唤醒。缺省仅唤醒投递，空 ID 串表示刷新整个主题。
class Reports final : public std::enable_shared_from_this<Reports> {
  public:
    struct Changes {
        std::optional<std::string> alerts{};
        std::optional<std::string> commands{};
    };

    void notify(Changes changes);

  private:
    friend class OutboxRuntime;
    ruvia::worker_ref worker_;
    Schedule* schedule_{}; // 只在监听 Worker 上访问。
    std::mutex mutex_;
    bool pending_{};
    Changes changes_;
};

class OutboxProcessor {
  protected:
    using Clock = std::chrono::steady_clock;

    OutboxProcessor(observability::RuntimeDiagnostics& diagnostics, Policy policy)
        : observability_(diagnostics), policy_(policy) {}

    // VPN 操作耗时较长，单独认领，不阻塞其他事件。
    enum class Lane : bool { Business,
                             Vpn };

    struct Acknowledgements final {
        std::string claimId;
        std::string ids;

        [[nodiscard]] bool empty() const noexcept { return ids.empty(); }
    };

    struct Batch final {
        std::string claimId;
        Clock::time_point started;
        std::optional<ruvia::db_rows> rows;
        std::optional<Clock::time_point> deadline;
    };

    ruvia::task<void> deliverReports(ruvia::web_worker_context& context, infra::WakeLatch& wake, ruvia::stop_token stop, std::function<void()> changed);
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
    Policy policy_;
    std::optional<std::uint64_t> snapshotRevision_;
    std::int64_t snapshotOldestAtMs_ = 0;
    std::int64_t oldestOutboxAtMs_ = 0;
    bool ageAlertActive_ = false;

  private:
    void recordPublished(std::uint64_t count);
};

} // namespace service::messaging::outbox
