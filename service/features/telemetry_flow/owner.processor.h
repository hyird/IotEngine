#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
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

namespace service::telemetry {

// 归属设备的唯一写入者：信箱 → 计算 → 一个事务 → 回执 → 扇出、事件与同步。
class Owner final {
  public:
    Owner(std::shared_ptr<Inbox> inbox, Fanout& fanout, observability::RuntimeDiagnostics& diagnostics)
        : inbox_(std::move(inbox)), fanout_(fanout), diagnostics_(diagnostics) {}

    // 提交样本，直到停机且信箱排空。
    ruvia::task<void> consume(ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop);
    // 从已提交的源值下发同步命令，慢或失败都不阻塞入库。
    ruvia::task<void> react(ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop);

  private:
    // 一台设备在一个事务里的样本，按到达顺序；没有样本表示派生窗口到期。
    struct Work final {
        std::string deviceId;
        std::vector<Delivery> samples;
        // 故障重试或二分重试不能替已被接管的设备重新认领。
        std::int64_t epoch{};
    };

    using Batch = std::vector<Work>;
    using DeviceIds = std::set<std::string, std::less<>>;
    struct Effects;

    ruvia::task<Batch> collect(infra::WakeLatch& wake, ruvia::stop_token stop);
    // 停机且数据库不可用时返回 false，剩余样本一律拒绝。
    ruvia::task<bool> process(ruvia::web_worker_context& context, Batch batch, ruvia::stop_token stop);
    ruvia::task<void> commit(ruvia::db_executor database, Batch& batch, Effects& effects, bool checkHistory);
    void committed(ruvia::web_worker_context& context, Batch& batch, Effects& effects);
    ruvia::task<void> reload(ruvia::db_executor database);
    ruvia::task<void> claim(ruvia::db_executor database, LayoutCache& layouts, const Batch& batch, std::int64_t now);
    // 到期设备中派生定义仍有效的。
    ruvia::task<DeviceIds> expiring(ruvia::db_executor database, const Batch& batch, std::int64_t now);

    void apply(Work& work, DeviceState& state, bool configured, std::int64_t now, Effects& effects);
    bool observe(const std::string& deviceId, DeviceState& state, message::ParsedDeviceMessage& sample, Effects& effects);
    void announce(ruvia::web_worker_context& context, Effects& effects);
    void reportBacklog() const;
    void discard(const Batch& batch);
    void drop(Work& work, std::string_view reason);

    std::shared_ptr<Inbox> inbox_;
    Fanout& fanout_;
    observability::RuntimeDiagnostics& diagnostics_;
    DeviceStates states_;
    // 配置已变化的设备，下一次提交前丢弃其内存状态。
    DeviceIds evictions_;
    derived::Deadlines deadlines_;
    alert::AlertEngine alerts_;
    sync::SynchronizationProcessor sync_;
    access::delivery::BoundDevices subscribed_;
    bool subscriptionsStale_{ true };
    infra::WakeLatch* reaction_{};
};

} // namespace service::telemetry
