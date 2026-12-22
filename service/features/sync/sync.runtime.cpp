#include "service/features/sync/sync.runtime.h"

#include "service/common/live/live.port.h"
#include "service/common/telemetry/telemetry.message.h"
#include "service/features/sync/sync.processor.h"
#include "service/infra/logging/log.h"
#include "service/infra/redis/consumer_notifications.h"
#include "service/infra/redis/startup_barrier.h"
#include "service/infra/redis/streams.h"
#include "service/infra/worker/task_group.h"
#include "service/infra/worker/wake.h"

namespace service::sync {

void DataSyncRuntime::start(const infra::WorkerLaunch& launch) {
    tasks_.start(launch, [this](ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop, std::size_t) {
        return consumeTelemetry(context, ready, stop);
    });
}

ruvia::task<void> DataSyncRuntime::consumeTelemetry(ruvia::web_worker_context& context, service::infra::StartupSignal& ready, ruvia::stop_token stop) {
    const auto& identity = context.worker_state<std::optional<service::common::WorkerIdentity>>().value();
    const auto redis = ruvia::redis(context);
    const std::vector<std::string> streams{ std::string(service::message::telemetry::kSyncStream) };
    const auto consumer = identity.instanceId + ":service-" + std::to_string(identity.index);
    co_await service::infra::redis::ensureGroup(redis, streams.front(), kTelemetryGroup);
    co_await service::infra::initializeOncePerInstance(
        context,
        identity.channels,
        "iot:v3:startup:sync:" + identity.instanceId,
        [](ruvia::web_worker_context& workerContext) {
            return projection::refresh(workerContext);
        }
    );
    bool recovering = true;
    const auto& hub = context.worker_state<std::shared_ptr<service::common::LivePort>>();
    co_await service::infra::withConsumerNotifications(
        redis,
        identity.channels,
        context.worker(),
        hub,
        streams,
        kTelemetryGroup,
        stop,
        [&](service::infra::WakeLatch& notifications) -> ruvia::task<void> {
            ready.markReady();
            while (!stop.stop_requested()) {
                bool failed = false;
                try {
                    const auto batches = co_await service::infra::redis::consumeGroup(redis, identity.channels, streams, kTelemetryGroup, consumer, recovering, notifications, stop);
                    for (const auto& batch : batches) {
                        if (stop.stop_requested()) {
                            break;
                        }
                        co_await SynchronizationProcessor::synchronize(context, batch.messages, stop);
                        co_await service::infra::redis::acknowledgeAndDeleteMany(redis, identity.channels, batch.stream, kTelemetryGroup, batch.messages);
                    }
                } catch (const std::exception& error) {
                    if (stop.stop_requested()) {
                        break;
                    }
                    LOG_ERROR << "data sync failed for service worker " << identity.index << ": " << error.what();
                    recovering = true;
                    failed = true;
                }
                if (failed) {
                    (void)co_await ruvia::sleep_for(context.worker(), kFailureBackoff, stop);
                }
            }
        }
    );
}

} // namespace service::sync
