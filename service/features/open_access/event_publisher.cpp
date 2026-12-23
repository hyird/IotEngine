#include "service/features/open_access/event_publisher.h"

#include <cstddef>
#include <optional>

#include <ruvia/redis_executor.h>

#include "service/common/telemetry/parsed.message.h"
#include "service/common/worker/identity.h"
#include "service/features/messaging/messaging.transport.h"
#include "service/infra/redis/commands.h"

namespace service::access::event {

ruvia::task<void> publishTelemetry(ruvia::web_worker_context& context, std::span<const message::ParsedDeviceMessage* const> samples) {
    const auto redis = ruvia::redis(context);
    const auto& identity = context.worker_state<std::optional<common::WorkerIdentity>>().value();
    (void)co_await infra::redis::evalShaPipeline(redis, messaging::stream::publishEventScript(), "publish open-access events", samples.size(), [&](auto& pipeline, std::string_view scriptSha, std::size_t index) {
        const auto& parsed = *samples[index];
        const auto eventType = parsed.eventKind == "image" ? "device.image.reported" : "device.data.reported";
        queue(pipeline, identity.channels, scriptSha, parsed.messageId, eventType, parsed.deviceId, parsed.deviceCode, parsed.observedAtMs, parsed.valuesJson);
    });
}

} // namespace service::access::event
