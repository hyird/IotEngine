#include "service/features/edge/gateway/firmware_cleanup.runtime.h"

#include <chrono>
#include <exception>
#include <optional>
#include <utility>

#include "service/features/edge/gateway/gateway.processor.h"
#include "service/infra/logging/log.h"
#include "service/modules/edge_node/firmware/firmware.service.h"

namespace service::edge::gateway {

FirmwareCleanupRuntime::FirmwareCleanupRuntime(std::filesystem::path directory, infra::WorkSignal& signal)
    : directory_(std::filesystem::absolute(std::move(directory)).lexically_normal()), signal_(signal) {}

void FirmwareCleanupRuntime::start(const infra::WorkerLaunch& launch) {
    tasks_.start(launch, [this](ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop, std::size_t) -> ruvia::task<void> {
        infra::WorkSignal::Waiter changes(signal_, context.worker());
        // 启动事件只恢复一次，共用目录恢复完成后才允许上传。
        bool initial = changes.tryTake();
        if (initial) {
            (void)co_await edge_node::FirmwareService::recoverUploads(context.worker(), directory_, stop);
        } else {
            ready.markReady();
        }
        std::optional<std::chrono::steady_clock::time_point> deadline;
        while (std::exchange(initial, false) || co_await changes.next(stop, deadline)) {
            try {
                const auto delay = co_await GatewayProcessor::cleanupFirmwares(context, directory_);
                deadline = delay ? std::optional(std::chrono::steady_clock::now() + *delay) : std::nullopt;
                ready.markReady();
            } catch (const std::exception& error) {
                if (!ready.signalled() || stop.stop_requested()) {
                    throw;
                }
                LOG_ERROR << "firmware cleanup failed: " << error.what();
                deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
            }
        }
    });
}

} // namespace service::edge::gateway
