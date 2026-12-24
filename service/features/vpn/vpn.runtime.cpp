#include "service/features/vpn/vpn.runtime.h"

#include "service/features/vpn/vpn.processor.h"

namespace service::vpn {

void VpnHubRuntime::start(const infra::WorkerLaunch& launch) {
    tasks_.start(launch, [this](ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop, std::size_t) {
        ready.markReady();
        return processor_.maintain(context, stop);
    });
}

} // namespace service::vpn
