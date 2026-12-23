#include "service/features/alert/alert.runtime.h"

#include <exception>
#include <memory>
#include <optional>
#include <vector>

#include <ruvia/redis_executor.h>
#include <ruvia/worker_timer.h>

#include "service/common/alert/alert.message.h"
#include "service/common/live/live.port.h"
#include "service/features/alert/alert.processor.h"
#include "service/infra/logging/log.h"
#include "service/infra/redis/consumer_notifications.h"
#include "service/infra/redis/startup_barrier.h"
#include "service/infra/redis/streams.h"

namespace service::alert {

void AlertRuntime::start(const infra::WorkerLaunch& launch) {
    tasks_.start(launch, [this](ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop, std::size_t) {
        return maintain(context, ready, stop);
    });
}

ruvia::task<void> AlertRuntime::maintain(ruvia::web_worker_context& context, service::infra::StartupSignal& ready, ruvia::stop_token stop) {
    const auto& identity = context.worker_state<std::optional<service::common::WorkerIdentity>>().value();
    const auto redis = ruvia::redis(context);
    const std::vector<std::string> streams{ std::string(message::alert::kMetadataChangesStream) };
    const auto consumer = identity.instanceId + ":service-" + std::to_string(identity.index);
    co_await infra::redis::ensureGroup(redis, streams.front(), kMetadataGroup);
    co_await infra::initializeOncePerInstance(context, identity.channels, "iot:startup:alert:" + identity.instanceId, metadata::refresh);
    bool recovering = true;
    const auto& hub = context.worker_state<std::shared_ptr<common::LivePort>>();
    co_await infra::withConsumerNotifications(
        redis,
        identity.channels,
        context.worker(),
        hub,
        streams,
        kMetadataGroup,
        stop,
        [&](infra::WakeLatch& notifications) -> ruvia::task<void> {
            ready.markReady();
            while (!stop.stop_requested()) {
                try {
                    const auto batches = co_await infra::redis::consumeGroup(redis, identity.channels, streams, kMetadataGroup, consumer, recovering, notifications, stop);
                    for (const auto& batch : batches) {
                        co_await metadata::refresh(context);
                        co_await infra::redis::acknowledgeAndDeleteMany(redis, identity.channels, batch.stream, kMetadataGroup, batch.messages);
                    }
                    continue;
                } catch (const std::exception& error) {
                    if (stop.stop_requested()) {
                        break;
                    }
                    LOG_ERROR << "alert metadata update failed for service worker " << identity.index << ": " << error.what();
                    recovering = true;
                }
                (void)co_await ruvia::sleep_for(context.worker(), kFailureBackoff, stop);
            }
        }
    );
}

} // namespace service::alert
