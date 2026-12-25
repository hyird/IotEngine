#pragma once

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/features/alert/alert.processor.h"
#include "service/features/derived/timer.processor.h"
#include "service/features/ingest/ingest.processor.h"
#include "service/features/observability/runtime_diagnostics.h"
#include "service/features/open_access/access.types.h"
#include "service/features/open_access/event_publisher.h"
#include "service/features/sync/sync.processor.h"
#include "service/features/telemetry/state/state.processor.h"
#include "service/features/telemetry_flow/fanout.processor.h"
#include "service/infra/worker/task_group.h"
#include "service/infra/worker/wake.h"
#include "service/infra/worker/work_signal.h"

namespace service::telemetry {

struct OfflineDevice final {
    std::string id;
    std::optional<std::int64_t> due;
    std::string sources;
};

using Recovery = std::vector<OfflineDevice>;

// 每种配置只在变更时读取一次，未变部分沿用原索引。批次之间切换版本，
// 读库、编译和替换失败都不改变当前批次或其他 Worker 持有的快照。
class Policies final {
  public:
    struct Snapshot final {
        std::shared_ptr<const alert::RuleIndex> alerts;
        std::shared_ptr<const sync::RouteCatalog> routes;
        std::shared_ptr<const access::delivery::BoundDevices> subscribed;
    };

    static constexpr std::size_t kSources = 3;

    void changed(std::string_view topic, std::string_view devices);
    ruvia::task<void> refresh(ruvia::db_executor database);
    ruvia::task<void> maintain(ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop, std::size_t source);

    [[nodiscard]] std::shared_ptr<const Snapshot> current() const { return current_.load(); }

    [[nodiscard]] bool changing() const { return changing_.load(); }

    [[nodiscard]] bool pending(std::string_view device, const std::weak_ptr<infra::WakeLatch>& wake);

  private:
    enum : std::size_t { Alerts,
                         Routes,
                         Subscriptions };

    struct Reader final {
        ruvia::worker_ref worker;
        std::weak_ptr<infra::WakeLatch> wake;
    };

    struct Scope final {
        std::set<std::string, std::less<>> devices;
        bool all{};

        bool contains(std::string_view id) const { return all || devices.contains(id); }

        bool empty() const { return !all && devices.empty(); }
    };

    struct Source final {
        infra::WorkSignal changes;
        Scope queued;
        Scope reading;
        std::vector<Reader> readers;
    };

    static ruvia::task<std::shared_ptr<Snapshot>> read(ruvia::db_executor database, std::size_t source);
    void publish(Source& source, std::shared_ptr<Snapshot> next);

    std::atomic_bool changing_{};
    std::mutex mutex_;
    std::array<Source, kSources> sources_;
    std::atomic<std::shared_ptr<const Snapshot>> current_;
};

ruvia::task<Recovery> loadRecovery(ruvia::db_executor database, Policies& policies);

// 在接入 Worker 上计算、提交并确认采集，提交成功后才发布变更。
class Owner final {
  public:
    Owner(Fanout& fanout, observability::RuntimeDiagnostics& diagnostics, Policies& policies)
        : fanout_(fanout), diagnostics_(diagnostics), policies_(policies) {}

    void restore(Recovery recovery);

    // 停机时排空本地缓冲，数据库不可用时拒绝剩余样本。
    ruvia::task<void> consume(ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop);
    // 从已提交的源值下发同步命令，慢或失败都不阻塞入库。
    ruvia::task<void> react(ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop);

  private:
    // 同一设备的样本与本地到期事件共用一次计算和提交。
    struct Work final {
        std::string deviceId;
        std::vector<Delivery> samples;
        bool expired{};
        bool evaluated{};
        std::optional<std::int64_t> next;
    };

    using Batch = std::vector<Work>;
    enum class Paused { Samples,
                        Deadline,
                        Both };
    std::map<std::string, Paused, std::less<>> paused_;
    std::shared_ptr<const Policies::Snapshot> pausedAt_;
    std::weak_ptr<infra::WakeLatch> policyWake_;
    void deferPending(Batch& batch);
    void resume();
    using DeviceIds = std::set<std::string, std::less<>>;
    struct Effects;

    struct FailedDeadlines {
        std::optional<std::int64_t> window;
        alert::DeferredRules rules;
    };

    std::map<std::string, FailedDeadlines, std::less<>> failed_;
    const FailedDeadlines* deferredDeadlines(Work& work, std::int64_t now);
    void retryDeadline(Work& work, const Effects& effects, std::string_view reason);

    ruvia::task<Batch> collect(infra::WakeLatch& wake, ruvia::stop_token stop);
    // 停机且数据库不可用时返回 false，剩余样本一律拒绝。
    ruvia::task<bool> process(ruvia::web_worker_context& context, Batch batch, ruvia::stop_token stop);
    enum class HistoryCheck { None,
                              Uncertain,
                              Conflict };
    ruvia::task<void> commit(ruvia::db_executor database, Batch& batch, Effects& effects, HistoryCheck check);
    void committed(ruvia::web_worker_context& context, Batch& batch, Effects& effects);
    void reload();
    ruvia::task<void> prepare(ruvia::db_executor database, LayoutCache& layouts, Batch& batch);
    // 到期设备中派生定义仍有效的。
    ruvia::task<DeviceIds> expiring(ruvia::db_executor database, const Batch& batch, std::int64_t now);

    void apply(Work& work, DeviceState& state, bool configured, std::int64_t now, Effects& effects);
    bool observe(Work& work, DeviceState& state, message::ParsedDeviceMessage& sample, std::int64_t now, Effects& effects, const alert::DeferredRules* deferred = nullptr);
    void announce(ruvia::web_worker_context& context, Effects& effects);
    void reportBacklog() const;
    void discard(const Batch& batch);
    void drop(Work& work, std::string_view reason);

    Buffer* buffer_{};
    Fanout& fanout_;
    observability::RuntimeDiagnostics& diagnostics_;
    Policies& policies_;
    std::shared_ptr<const Policies::Snapshot> snapshot_;
    Recovery offline_;
    DeviceStates states_;
    // 配置已变化的设备，下一次提交前丢弃其内存状态。
    DeviceIds evictions_;
    bool evictAll_{};
    DeviceIds reviews_;
    derived::Deadlines deadlines_;
    alert::AlertEngine alerts_;
    sync::SynchronizationProcessor sync_;
};

} // namespace service::telemetry
