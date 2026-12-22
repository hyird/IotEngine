#pragma once

#include <cstddef>
#include <cstdint>
#include <string_view>
#include <vector>

#include <ruvia/task.h>

#include "service/common/access/access.message.h"
#include "service/common/messaging/redis_scope.h"
#include "service/common/telemetry/parsed.message.h"
#include "service/features/messaging/messaging.transport.h"
#include "service/infra/redis/commands.h"

namespace service::access::event {

// 将一条开放接入事件按 service::message::access::stream 契约加入 pipeline（scriptSha 为 kPublishEventScript）。
template <typename Pipeline>
void queue(Pipeline& pipeline, const service::message::RedisChannelScope& scope, std::string_view scriptSha, std::string_view eventId, std::string_view eventType, std::string_view deviceId, std::string_view deviceCode, std::int64_t occurredAtMs, std::string_view dataJson) {
    service::message::access::stream::encodeEventPublication(
        scope,
        eventId,
        eventType,
        deviceId,
        deviceCode,
        occurredAtMs,
        dataJson,
        [&](const auto& keys, const auto& args) {
            pipeline.eval_sha(scriptSha, keys, args);
        }
    );
}

template <typename Redis>
ruvia::task<void> publishMany(
    const Redis& redis,
    const service::message::RedisChannelScope& scope,
    const std::vector<message::ParsedDeviceMessage>& messages
) {
    if (messages.empty()) {
        co_return;
    }
    (void)co_await service::infra::redis::evalShaPipeline(
        redis,
        service::messaging::stream::publishEventScript(),
        "publish open-access events",
        messages.size(),
        [&](auto& pipeline, std::string_view scriptSha, std::size_t index) {
            const auto& parsed = messages[index];
            const auto eventType = parsed.eventKind == "image" ? "device.image.reported" : "device.data.reported";
            queue(pipeline, scope, scriptSha, parsed.messageId, eventType, parsed.deviceId, parsed.deviceCode, parsed.observedAtMs, parsed.valuesJson);
        }
    );
}

} // namespace service::access::event
