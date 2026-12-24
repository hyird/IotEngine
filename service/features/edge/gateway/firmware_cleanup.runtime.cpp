#include "service/features/edge/gateway/firmware_cleanup.runtime.h"

#include <chrono>
#include <exception>
#include <optional>
#include <utility>

#include "service/features/edge/gateway/gateway.processor.h"
#include "service/infra/logging/log.h"
#include "service/modules/edge_node/firmware/firmware.service.h"

namespace service::edge::gateway {

std::shared_ptr<infra::WakeLatch> FirmwareCleanupSignal::bind(ruvia::worker_ref worker) {
    auto wake = std::make_shared<infra::WakeLatch>(worker);
    worker_ = std::move(worker);
    wake_ = wake;
    return wake;
}

void FirmwareCleanupSignal::request() {
    if (worker_.is_current()) {
        if (const auto wake = wake_.lock()) {
            wake->notify();
        }
    } else if (!posted_.test_and_set()) {
        (void)worker_.defer_completion([self = shared_from_this()] {
            self->posted_.clear();
            if (const auto wake = self->wake_.lock()) {
                wake->notify();
            }
        });
    }
}

FirmwareCleanupRuntime::FirmwareCleanupRuntime(std::filesystem::path directory, FirmwareCleanupSignal& signal)
    : directory_(std::filesystem::absolute(std::move(directory)).lexically_normal()), signal_(signal) {}

void FirmwareCleanupRuntime::start(const infra::WorkerLaunch& launch) {
    tasks_.start(launch, [this](ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop, std::size_t) {
        return run(context, ready, stop);
    });
}

ruvia::task<void> FirmwareCleanupRuntime::run(ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop) {
    (void)co_await edge_node::FirmwareService::recoverUploads(context.worker(), directory_, stop);
    const auto wake = signal_.bind(context.worker());
    while (!stop.stop_requested()) {
        std::optional<std::chrono::milliseconds> delay;
        try {
            delay = co_await GatewayProcessor::cleanupFirmwares(context, directory_);
            ready.markReady();
        } catch (const std::exception& error) {
            if (!ready.signalled() || stop.stop_requested()) {
                throw;
            }
            LOG_ERROR << "firmware cleanup failed: " << error.what();
            delay = std::chrono::seconds(5);
        }
        if (delay == std::chrono::milliseconds::zero()) {
            continue;
        }
        // 查询或扫盘期间到达的事件保留在 latch 中，不会睡到旧截止时间。
        const auto status = co_await wake->wait({ .timeout_ = delay, .stop_token_ = stop });
        if (status != ruvia::wait_status::value && status != ruvia::wait_status::timed_out) {
            break;
        }
    }
}

} // namespace service::edge::gateway
