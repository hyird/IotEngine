#include "service/features/alert/alert.runtime.h"

#include "service/common/advisory_lock.h"
#include "service/common/alert/alert.message.h"
#include "service/common/live/live.port.h"
#include "service/common/messaging/envelope.h"
#include "service/common/telemetry/telemetry.message.h"
#include "service/features/alert/alert.processor.h"
#include "service/utils/consumer_notifications.h"
#include "service/utils/log.h"
#include "service/utils/redis.h"
#include "service/utils/startup.h"

namespace service::alert {

void AlertRuntime::start(ruvia::web_worker_ref worker) {
    if (maintenance_ || telemetry_) {
        return;
    }
    if (!worker.valid()) {
        throw std::runtime_error("alert runtime requires a Service Worker");
    }
    stop_.emplace();
    try {
        service::utils::startWorkerTask(worker, stop_->token(), maintenance_, [this](ruvia::web_worker_context& context, service::utils::WorkerReady& ready, ruvia::stop_token stop) {
            return maintain(context, ready, stop);
        });
        service::utils::startWorkerTask(worker, stop_->token(), telemetry_, [this](ruvia::web_worker_context& context, service::utils::WorkerReady& ready, ruvia::stop_token stop) {
            return consumeTelemetry(context, ready, stop);
        });
    } catch (...) {
        this->stop();
        throw;
    }
}

void AlertRuntime::stop() noexcept {
    if (stop_) {
        stop_->request_stop();
        service::utils::joinWorkerTask(maintenance_);
        service::utils::joinWorkerTask(telemetry_);
        stop_.reset();
    }
}

std::string AlertRuntime::consumerName(const service::common::WorkerIdentity& identity) {
    return identity.instanceId + ":service-" + std::to_string(identity.index);
}

ruvia::task<void> AlertRuntime::consumeTelemetry(ruvia::web_worker_context& context, service::utils::WorkerReady& ready, ruvia::stop_token stop) {
    const auto& identity = context.worker_state<std::optional<service::common::WorkerIdentity>>().value();
    const auto redis = ruvia::redis(context);
    const std::vector<std::string> streams{ std::string(service::message::telemetry::kAlertsStream) };
    const auto consumer = consumerName(identity);
    co_await service::utils::redis::ensureGroup(redis, streams.front(), kTelemetryGroup);
    bool recovering = true;
    const auto& hub = context.worker_state<std::shared_ptr<service::common::LivePort>>();
    co_await service::utils::withConsumerNotifications(
        redis,
        identity.channels,
        context.worker(),
        hub,
        streams,
        kTelemetryGroup,
        stop,
        [&](service::utils::WorkerWake& notifications) -> ruvia::task<void> {
            ready.set_value();
            while (!stop.stop_requested()) {
                bool failed = false;
                try {
                    const auto batches = co_await service::utils::redis::consumeGroup(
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
                        co_await AlertEvaluationService::evaluateTelemetry(context, batch.messages);
                        co_await service::utils::redis::acknowledgeAndDeleteMany(redis, context.template worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, batch.stream, kTelemetryGroup, batch.messages);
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

ruvia::task<void> AlertRuntime::maintain(ruvia::web_worker_context& context, service::utils::WorkerReady& ready, ruvia::stop_token stop) {
    const auto& identity = context.worker_state<std::optional<service::common::WorkerIdentity>>().value();
    const auto redis = ruvia::redis(context);
    const std::vector<std::string> streams{
        std::string(service::message::alert::kMetadataChangesStream)
    };
    const std::vector<std::string> extraChannels{
        service::message::wake::channel(identity.channels, service::message::wake::kFreshnessAlerts)
    };
    const auto consumer = consumerName(identity);
    co_await service::utils::redis::ensureGroup(redis, streams.front(), kMetadataGroup);
    co_await service::utils::initializeOnce(
        context,
        service::message::lock::kAlertStartup,
        service::message::alert::startupKey(identity.instanceId),
        [](ruvia::web_worker_context& workerContext) -> ruvia::task<void> {
            co_await metadata::refresh(workerContext);
            co_await AlertEvaluationService::drainOutbox(workerContext);
        }
    );
    std::optional<std::int64_t> deadline;
    bool recovering = true;
    bool scheduleChanged = true;
    const auto& hub = context.worker_state<std::shared_ptr<service::common::LivePort>>();
    co_await service::utils::withConsumerNotifications(
        redis,
        identity.channels,
        context.worker(),
        hub,
        streams,
        kMetadataGroup,
        stop,
        [&](service::utils::WorkerWake& notifications) -> ruvia::task<void> {
            ready.set_value();
            while (!stop.stop_requested()) {
                bool failed = false;
                try {
                    if (scheduleChanged) {
                        scheduleChanged = false;
                        deadline = co_await metadata::nextOfflineDeadline(redis);
                    }
                    std::optional<std::chrono::steady_clock::time_point> wakeAt;
                    if (deadline) {
                        const auto nowMs = co_await service::utils::redis::clockMilliseconds(redis);
                        if (*deadline <= nowMs) {
                            // The shared deadline queue atomically claims each due member.
                            co_await AlertEvaluationService::evaluateOfflineDue(context);
                            scheduleChanged = true;
                            continue;
                        }
                        wakeAt = ruvia::deadline_after(std::chrono::milliseconds(*deadline - nowMs));
                    }
                    const auto batches = co_await service::utils::redis::consumeGroup(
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
                        co_await service::utils::redis::acknowledgeAndDeleteMany(redis, identity.channels, batch.stream, kMetadataGroup, batch.messages);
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
