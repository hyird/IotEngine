#include "service/features/open_access/event_publisher.h"

#include <cstddef>
#include <optional>
#include <utility>

#include <ruvia/redis_executor.h>

#include "service/common/telemetry/parsed.message.h"
#include "service/common/worker/identity.h"
#include "service/features/configuration/configuration.processor.h"
#include "service/features/ingest/telemetry.protocol.h"
#include "service/features/messaging/messaging.transport.h"
#include "service/infra/redis/commands.h"

namespace service::access::event {

ruvia::task<void> publishTelemetry(ruvia::web_worker_context& context, const delivery::BoundDevices& boundDevices, const std::string& revision, const std::vector<message::StreamMessage>& entries) {
    // 只有投递调度器更新绑定索引。版本不一致时不过滤，仍由投递端核对目录和权限。
    const auto redis = ruvia::redis(context);
    const auto current = co_await redis.get(message::access::session::kCatalogRevisionKey);
    const bool filter = (current ? std::string_view(*current) : std::string_view{}) == revision;
    if (filter && boundDevices.empty()) {
        co_return;
    }
    std::vector<message::ParsedDeviceMessage> samples;
    samples.reserve(entries.size());
    for (const auto& entry : entries) {
        if (filter && !boundDevices.contains(entry.get("device_id"))) {
            continue;
        }
        auto sample = message::parsedFrom(entry);
        if (!sample.historyOnly && !telemetry::contract::isSl651EmptyReport(sample)) {
            samples.push_back(std::move(sample));
        }
    }
    if (samples.empty()) {
        co_return;
    }
    co_await configuration::fenceAcquisition(context, samples);
    std::erase_if(samples, [](const auto& sample) {
        return sample.historyOnly;
    });
    if (samples.empty()) {
        co_return;
    }
    const auto& identity = context.worker_state<std::optional<common::WorkerIdentity>>().value();
    (void)co_await infra::redis::evalShaPipeline(redis, messaging::stream::publishEventScript(), "publish open-access events", samples.size(), [&](auto& pipeline, std::string_view scriptSha, std::size_t index) {
        const auto& parsed = samples[index];
        const auto eventType = parsed.eventKind == "image" ? "device.image.reported" : "device.data.reported";
        queue(pipeline, identity.channels, scriptSha, parsed.messageId, eventType, parsed.deviceId, parsed.deviceCode, parsed.observedAtMs, parsed.valuesJson);
    });
}

} // namespace service::access::event
