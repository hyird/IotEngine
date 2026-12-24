#include "service/features/configuration/configuration.runtime.h"

#include <algorithm>
#include <chrono>
#include <exception>
#include <optional>

#include <ruvia/worker_timer.h>

#include "service/features/configuration/configuration.processor.h"
#include "service/infra/logging/log.h"

namespace service::configuration {

void ConfigReconciliationRuntime::start(const infra::WorkerLaunch& launch) {
    tasks_.start(launch, [this](ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop, std::size_t) -> ruvia::task<void> {
        using namespace std::chrono_literals;
        infra::WorkSignal::Waiter changes(changes_, context.worker());
        ready.markReady();
        std::optional<std::chrono::steady_clock::time_point> retry;
        auto delay = 25ms;
        while (co_await changes.next(stop, retry)) {
            // 只合并开始读取前的变更。新版本完整发布后，读取期间的通知仍须执行。
            if (!retry && co_await ruvia::sleep_for(context.worker(), 25ms, stop) != ruvia::sleep_status::elapsed) {
                break;
            }
            changes.consume();
            try {
                co_await reloadRuntimeSnapshot(context);
                retry.reset();
                delay = 25ms;
            } catch (const std::exception& error) {
                if (stop.stop_requested()) {
                    break;
                }
                LOG_ERROR << "runtime reconciliation failed: " << error.what();
                retry = std::chrono::steady_clock::now() + delay;
                delay = (std::min)(delay * 2, 5000ms);
            }
        }
    });
}

} // namespace service::configuration
