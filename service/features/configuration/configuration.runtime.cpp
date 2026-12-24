#include "service/features/configuration/configuration.runtime.h"

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <optional>

#include <ruvia/redis_executor.h>
#include <ruvia/worker_timer.h>

#include "service/common/messaging/envelope.h"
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
    // LISTEN 已就绪；读取期间发生的提交会再置位，不必轮询。
    requested_ = false;
    co_await ConfigurationProcessor::project(context, false);
    const auto cache = ruvia::redis(context).with_options({ .stop_token_ = stop });
    infra::WakeLatch wake(context.worker());

    struct Detach final {
        infra::WakeLatch*& slot;

        ~Detach() { slot = nullptr; }
    } detach{ wake_ };

    wake_ = &wake;
    std::optional<std::int64_t> cleanupAt = 0;
    ready.markReady();
    while (!stop.stop_requested()) {
        bool retry = false;
        if (requested_) {
            if (co_await ruvia::sleep_for(context.worker(), 25ms, stop) != ruvia::sleep_status::elapsed) {
                break;
            }
            // 查询开始前合并；投影或发布期间到达的变更留给下一轮。
            requested_ = false;
            try {
                co_await ConfigurationProcessor::project(context, true);
            } catch (const std::exception& error) {
                requested_ = true;
                if (stop.stop_requested()) {
                    break;
                }
                LOG_ERROR << "runtime reconciliation failed: " << error.what();
                retry = true;
            }
            // 失败的候选也可能已经写入部分键。
            cleanupAt = 0;
        }
        try {
            cleanupAt = co_await ConfigurationProcessor::cleanup(cache, cleanupAt);
        } catch (const std::exception& error) {
            if (stop.stop_requested()) {
                break;
            }
            LOG_ERROR << "runtime snapshot cleanup failed: " << error.what();
            retry = true;
        }
        if (retry) {
            (void)co_await ruvia::sleep_for(context.worker(), 250ms, stop);
        } else if (!requested_) {
            const auto timeout = cleanupAt ? std::optional(std::chrono::milliseconds(*cleanupAt - message::utcNowMilliseconds())) : std::nullopt;
            if (!timeout || *timeout > 0ms) {
                (void)co_await wake.wait({ .timeout_ = timeout, .stop_token_ = stop });
            }
        }
    }
}

} // namespace service::configuration
