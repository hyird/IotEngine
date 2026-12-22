#include "service/features/alert/alert.runtime.h"

#include "service/common/alert/alert.message.h"
#include "service/common/live/live.port.h"
#include "service/common/telemetry/telemetry.message.h"
#include "service/features/alert/alert.processor.h"
#include "service/infra/logging/log.h"
#include "service/infra/redis/commands.h"
#include "service/infra/redis/consumer_notifications.h"
#include "service/infra/redis/startup_barrier.h"
#include "service/infra/redis/streams.h"
#include "service/infra/worker/task_group.h"
#include "service/infra/worker/wake.h"

namespace service::alert {

void AlertRuntime::start(const infra::WorkerLaunch& launch) {
    tasks_.start(launch, [this](ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop, std::size_t index) {
        return index == 0 ? maintain(context, ready, stop) : consumeTelemetry(context, ready, stop);
    });
}

std::string AlertRuntime::consumerName(const service::common::WorkerIdentity& identity) {
    return identity.instanceId + ":service-" + std::to_string(identity.index);
}

ruvia::task<void> AlertRuntime::consumeTelemetry(ruvia::web_worker_context& context, service::infra::StartupSignal& ready, ruvia::stop_token stop) {
    const auto& identity = context.worker_state<std::optional<service::common::WorkerIdentity>>().value();
    const auto redis = ruvia::redis(context);
    const std::vector<std::string> streams{ std::string(service::message::telemetry::kAlertsStream) };
    const auto consumer = consumerName(identity);
    co_await service::infra::redis::ensureGroup(redis, streams.front(), kTelemetryGroup);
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
                    const auto batches = co_await service::infra::redis::consumeGroup(
                        redis,
                        context.template worker_state<std::optional<service::common::WorkerIdentity>>().value().channels,
                        streams,
                        kTelemetryGroup,
                        consumer,
                        recovering,
                        notifications,
                        stop
                    );
                    for (const auto& batch : batches) {
                        if (stop.stop_requested()) {
                            break;
                        }
                        // Commit the complete evaluation before acknowledging it.
                        co_await AlertEvaluator::evaluateTelemetry(context, batch.messages);
                        co_await service::infra::redis::acknowledgeAndDeleteMany(redis, context.template worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, batch.stream, kTelemetryGroup, batch.messages);
                    }
                } catch (const std::exception& error) {
                    if (stop.stop_requested()) {
                        break;
                    }
                    LOG_ERROR << "alert telemetry evaluation failed for service worker " << identity.index << ": " << error.what();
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

ruvia::task<void> AlertRuntime::maintain(ruvia::web_worker_context& context, service::infra::StartupSignal& ready, ruvia::stop_token stop) {
    const auto& identity = context.worker_state<std::optional<service::common::WorkerIdentity>>().value();
    const auto redis = ruvia::redis(context);
    const std::vector<std::string> streams{
        std::string(service::message::alert::kMetadataChangesStream)
    };
    const std::vector<std::string> extraChannels{
        service::message::wake::channel(identity.channels, service::message::wake::kFreshnessAlerts)
    };
    const auto consumer = consumerName(identity);
    co_await service::infra::redis::ensureGroup(redis, streams.front(), kMetadataGroup);
    co_await service::infra::initializeOncePerInstance(
        context,
        identity.channels,
        "iot:v3:startup:alert:" + identity.instanceId,
        [](ruvia::web_worker_context& workerContext) -> ruvia::task<void> {
            co_await metadata::refresh(workerContext);
            co_await AlertEvaluator::drainOutbox(workerContext);
        }
    );
    std::optional<std::int64_t> deadline;
    bool recovering = true;
    bool scheduleChanged = true;
    const auto& hub = context.worker_state<std::shared_ptr<service::common::LivePort>>();
    co_await service::infra::withConsumerNotifications(
        redis,
        identity.channels,
        context.worker(),
        hub,
        streams,
        kMetadataGroup,
        stop,
        [&](service::infra::WakeLatch& notifications) -> ruvia::task<void> {
            ready.markReady();
            while (!stop.stop_requested()) {
                bool failed = false;
                try {
                    if (scheduleChanged) {
                        scheduleChanged = false;
                        deadline = co_await metadata::nextOfflineDeadline(redis);
                    }
                    std::optional<std::chrono::steady_clock::time_point> wakeAt;
                    if (deadline) {
                        const auto nowMs = co_await service::infra::redis::clockMilliseconds(redis);
                        if (*deadline <= nowMs) {
                            // The shared deadline queue atomically claims each due member.
                            co_await AlertEvaluator::evaluateOfflineDue(context);
                            scheduleChanged = true;
                            continue;
                        }
                        wakeAt = ruvia::deadline_after(std::chrono::milliseconds(*deadline - nowMs));
                    }
                    const auto batches = co_await service::infra::redis::consumeGroup(
                        redis,
                        identity.channels,
                        streams,
                        kMetadataGroup,
                        consumer,
                        recovering,
                        notifications,
                        stop,
                        wakeAt,
                        256,
                        std::chrono::minutes(1),
                        false,
                        std::nullopt,
                        &scheduleChanged
                    );
                    for (const auto& batch : batches) {
                        if (stop.stop_requested()) {
                            break;
                        }
                        co_await metadata::refresh(context);
                        co_await service::infra::redis::acknowledgeAndDeleteMany(redis, identity.channels, batch.stream, kMetadataGroup, batch.messages);
                        scheduleChanged = true;
                    }
                } catch (const std::exception& error) {
                    if (stop.stop_requested()) {
                        break;
                    }
                    LOG_ERROR << "alert maintenance failed for service worker " << identity.index << ": " << error.what();
                    recovering = true;
                    scheduleChanged = true;
                    failed = true;
                }
                if (failed) {
                    (void)co_await ruvia::sleep_for(context.worker(), kFailureBackoff, stop);
                }
            }
        },
        extraChannels,
        &scheduleChanged
    );
}

} // namespace service::alert
