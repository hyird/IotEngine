#pragma once

#include <exception>
#include <span>
#include <string>
#include <string_view>

#include <ruvia/task.h>

#include "service/common/live/live.message.h"
#include "service/common/messaging/redis_scope.h"
#include "service/infra/logging/log.h"

namespace service::live {

template <typename Redis>
ruvia::task<void> publishAuthRevoke(
    const Redis& redis,
    const service::message::RedisChannelScope& scope,
    std::string_view kind,
    std::string_view targetId = {}
) {
    try {
        const auto payload = service::message::live::encodeAuthRevoke(kind, targetId);
        (void)co_await redis.publish(service::message::live::authRevokeChannel(scope), payload);
    } catch (const std::exception& error) {
        LOG_WARN << "publish auth revocation failed: " << error.what();
    }
}

// Publishes only committed changes; subscribers query authorized persisted data.
template <typename Redis>
ruvia::task<void> publish(const Redis& redis, const service::message::RedisChannelScope& scope, std::string_view topic, std::span<const std::string> ids = {}) {
    const auto channel = service::message::live::channel(scope, topic);
    const auto joined = ids.size() > message::live::kMaximumIds ? std::string{} : message::live::joinIds(ids);
    (void)co_await redis.publish(channel, joined);
}

} // namespace service::live
