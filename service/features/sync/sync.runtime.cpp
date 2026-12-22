#include "service/features/sync/sync.runtime.h"

#include "service/common/advisory_lock.h"
#include "service/common/live/live.port.h"
#include "service/common/sync/sync.message.h"
#include "service/common/telemetry/telemetry.message.h"
#include "service/features/sync/sync.processor.h"
#include "service/utils/consumer_notifications.h"
#include "service/utils/log.h"
#include "service/utils/redis.h"
#include "service/utils/startup.h"

namespace service::sync {

void SyncRuntime::start(ruvia::web_worker_ref worker) {
    if (telemetry_) {
        return;
    }
    if (!worker.valid()) {
        throw std::runtime_error("data sync runtime requires a Service Worker");
    }
    stop_.emplace();
    try {
        service::utils::startWorkerTask(worker, stop_->token(), telemetry_, [this](ruvia::web_worker_context& context, service::utils::WorkerReady& ready, ruvia::stop_token stop) {
            return consumeTelemetry(context, ready, stop);
        });
    } catch (...) {
        this->stop();
        throw;
    }
}

void SyncRuntime::stop() noexcept {
    if (stop_) {
        stop_->request_stop();
        service::utils::joinWorkerTask(telemetry_);
        stop_.reset();
    }
}

ruvia::task<void> SyncRuntime::consumeTelemetry(ruvia::web_worker_context& context, service::utils::WorkerReady& ready, ruvia::stop_token stop) {
    const auto& identity = context.worker_state<std::optional<service::common::WorkerIdentity>>().value();
    const auto redis = ruvia::redis(context);
    const std::vector<std::string> streams{ std::string(service::message::telemetry::kSyncStream) };
    const auto consumer = identity.instanceId + ":service-" + std::to_string(identity.index);
    co_await service::utils::redis::ensureGroup(redis, streams.front(), kTelemetryGroup);
    co_await service::utils::initializeOnce(
        context,
        service::message::lock::kSyncStartup,
        service::message::sync::startupKey(identity.instanceId),
        [](ruvia::web_worker_context& workerContext) {
            return projection::refresh(workerContext);
        }
    );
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
                    const auto batches = co_await service::utils::redis::consumeGroup(redis, identity.channels, streams, kTelemetryGroup, consumer, recovering, notifications, stop);
                    for (const auto& batch : batches) {
                        if (stop.stop_requested()) {
                            break;
                        }
                        co_await SynchronizationService::synchronize(context, batch.messages, stop);
                        co_await service::utils::redis::acknowledgeAndDeleteMany(redis, identity.channels, batch.stream, kTelemetryGroup, batch.messages);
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
