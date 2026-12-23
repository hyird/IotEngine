#include "service/features/telemetry/telemetry.runtime.h"

#include "service/common/live/live.port.h"
#include "service/infra/redis/commands.h"
#include "service/infra/redis/partition_log.h"
#include "service/infra/worker/task_group.h"
#include "service/infra/worker/wake.h"

namespace service::telemetry {

void TelemetryIngestRuntime::start(const infra::WorkerLaunch& launch) {
    tasks_.start(launch, [this](ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop, std::size_t index) {
        return index < kRoutes.size() ? consume(context, kRoutes[index], ready, stop) : maintainFreshness(context, ready, stop);
    });
}

ruvia::task<void> TelemetryIngestRuntime::consume(ruvia::web_worker_context& context, const Route& route, infra::StartupSignal& ready, ruvia::stop_token stop) {
    return infra::redis::consumePartitions(context, message::telemetry::kJournal, route.name, ready, stop, [&context, consumer = route.consumer](const auto& messages) {
        return TelemetryProcessor::apply(context, consumer, messages);
    });
}

ruvia::task<void> TelemetryIngestRuntime::maintainFreshness(ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop) {
    const auto& identity = context.worker_state<std::optional<common::WorkerIdentity>>().value();
    const auto redis = ruvia::redis(context).with_options({ .stop_token_ = stop });
    const auto& hub = context.worker_state<std::shared_ptr<service::common::LivePort>>();
    infra::WakeLatch wake(context.worker());
    infra::WakeLatch confirmWake(context.worker());
    bool changed = true;
    if (!hub) {
        throw std::runtime_error("telemetry freshness requires the Worker live port");
    }
    const auto watcher = hub->watch(
        { message::wake::channel(identity.channels, message::wake::kFreshness) },
        [&wake, &changed](std::string_view, std::string_view) {
            changed = true;
            wake.notify();
        },
        [&wake, &confirmWake, &changed](bool subscribed) {
            confirmWake.notify();
            if (subscribed) {
                changed = true;
                wake.notify();
            }
        }
    );
    while (!watcher->confirmed()) {
        if (stop.stop_requested()) {
            co_return;
        }
        const auto status = co_await confirmWake.wait({ .stop_token_ = stop });
        if (status != ruvia::wait_status::value) {
            co_return;
        }
    }
    changed = false;
    auto deadline = co_await TelemetryProcessor::retireExpiredFreshness(redis, identity.channels);
    ready.markReady();
    while (!stop.stop_requested()) {
        bool failed = false;
        try {
            std::optional<std::int64_t> redisNowMs;
            if (!changed && deadline) {
                redisNowMs = co_await service::infra::redis::clockMilliseconds(redis);
            }
            if (changed || (deadline && *redisNowMs >= *deadline)) {
                changed = false;
                deadline = co_await TelemetryProcessor::retireExpiredFreshness(redis, identity.channels);
                redisNowMs = deadline ? std::optional(co_await service::infra::redis::clockMilliseconds(redis)) : std::nullopt;
            }
            if (changed) {
                continue;
            }
            std::optional<std::chrono::milliseconds> timeout;
            if (deadline) {
                const auto remaining = *deadline - *redisNowMs;
                if (remaining <= 0) {
                    continue;
                }
                timeout = std::chrono::milliseconds(remaining);
            }
            (void)co_await wake.wait({ .timeout_ = timeout, .stop_token_ = stop });
        } catch (const std::exception& error) {
            if (stop.stop_requested()) {
                break;
            }
            LOG_ERROR << "telemetry freshness maintenance failed: " << error.what();
            changed = true;
            failed = true;
        }
        if (failed) {
            (void)co_await ruvia::sleep_for(context.worker(), std::chrono::milliseconds(250), stop);
        }
    }
}

} // namespace service::telemetry
