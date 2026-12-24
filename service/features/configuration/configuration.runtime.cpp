#include "service/features/configuration/configuration.runtime.h"

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <exception>

#include <ruvia/worker_timer.h>

#include "service/features/configuration/configuration.processor.h"
#include "service/infra/logging/log.h"

namespace service::configuration {

void ConfigReconciliationRuntime::start(const infra::WorkerLaunch& launch) {
    tasks_.start(launch, [this](ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop, std::size_t) {
        return run(context, ready, stop);
    });
}

ruvia::task<void> ConfigReconciliationRuntime::run(ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop) {
    using namespace std::chrono_literals;
    // LISTEN 已就绪。先取走请求标志，读取期间的下一次变更不会被覆盖。
    requested_ = false;
    co_await reloadRuntimeSnapshot(context);
    infra::WakeLatch wake(context.worker());

    struct Detach final {
        infra::WakeLatch*& slot;

        ~Detach() { slot = nullptr; }
    } detach{ wake_ };

    wake_ = &wake;
    ready.markReady();
    auto delay = 25ms;
    while (!stop.stop_requested()) {
        if (!requested_) {
            (void)co_await wake.wait({ .stop_token_ = stop });
            continue;
        }
        if (co_await ruvia::sleep_for(context.worker(), delay, stop) != ruvia::sleep_status::elapsed) {
            break;
        }
        requested_ = false;
        try {
            co_await reloadRuntimeSnapshot(context);
            delay = 25ms;
        } catch (const std::exception& error) {
            if (!stop.stop_requested()) {
                LOG_ERROR << "runtime reconciliation failed: " << error.what();
                requested_ = true;
                delay = (std::min)(delay * 2, 5000ms);
            }
        }
    }
}

} // namespace service::configuration
