#pragma once

#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/common/access/access.message.h"
#include "service/common/messaging/redis_scope.h"
#include "service/common/messaging/stream.h"
#include "service/features/open_access/access.types.h"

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

ruvia::task<void> publishTelemetry(ruvia::web_worker_context& context, const delivery::BoundDevices& boundDevices, const std::string& revision, const std::vector<message::StreamMessage>& entries);

} // namespace service::access::event
