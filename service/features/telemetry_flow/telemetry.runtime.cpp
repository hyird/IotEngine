#include "service/features/telemetry_flow/telemetry.runtime.h"

namespace service::telemetry {

void TelemetryIngestRuntime::start(const infra::WorkerLaunch& launch) {
    // Recover deadlines and establish invalidation subscriptions before accepting claims.
    tasks_.start(launch, [this](ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop, std::size_t index) {
        if (index == 0) {
            return dispatcher_.timers.run(context, ready, stop);
        }
        if (index == 1) {
            return dispatcher_.maintain(context, ready, stop);
        }
        return dispatcher_.consume(context, ready, stop);
    });
}

} // namespace service::telemetry
