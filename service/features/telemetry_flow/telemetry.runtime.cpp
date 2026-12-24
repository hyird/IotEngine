#include "service/features/telemetry_flow/telemetry.runtime.h"

namespace service::telemetry {

void TelemetryRuntime::start(const infra::WorkerLaunch& launch) {
    // 扇出和对外动作先就绪，再接收本地采集。
    tasks_.start(launch, [this](ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop, std::size_t index) {
        if (index == 0) {
            return fanout_.maintain(context, ready, stop);
        }
        if (index == 1) {
            return owner_.react(context, ready, stop);
        }
        return owner_.consume(context, ready, stop);
    });
}

} // namespace service::telemetry
