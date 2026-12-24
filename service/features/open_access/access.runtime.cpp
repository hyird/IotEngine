#include "service/features/open_access/access.runtime.h"

#include "service/features/open_access/access_audit.h"

namespace service::access {

void AccessDeliveryRuntime::start(const infra::WorkerLaunch& launch) {
    tasks_.start(launch, [](ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop, std::size_t) -> ruvia::task<void> {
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
