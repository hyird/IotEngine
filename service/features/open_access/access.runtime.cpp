#include "service/features/open_access/access.runtime.h"

#include <optional>

#include "service/common/worker/identity.h"
#include "service/features/open_access/access_audit.h"
#include "service/features/open_access/access_control.h"

namespace service::access {

void AccessDeliveryRuntime::start(const infra::WorkerLaunch& launch) {
    tasks_.start(launch, [](ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop, std::size_t) -> ruvia::task<void> {
        // 接流量前重建一次，不能沿用上次停机时尚未完成撤权的缓存。
        if (context.worker_state<std::optional<common::WorkerIdentity>>().value().index == 0) {
            co_await session::refresh(context);
        }
        AccessAuditor auditor(context.worker());
        auto& state = context.worker_state<AccessWorker>();
        state.auditor = &auditor;
        struct Reset final {
            AccessWorker& state;
            ~Reset() { state.auditor = nullptr; }
        } reset{ state };
        ready.markReady();
        co_await auditor.run(context, stop);
    });
}

} // namespace service::access
