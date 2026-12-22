#pragma once

#include <cstddef>
#include <cstdint>
#include <string_view>

#include <ruvia/redis_executor.h>
#include <ruvia/task.h>

#include "service/common/messaging/redis_scope.h"

// Projector Stream entries are written only while the receiving Worker's
// projector lease token is current (fencing); the projection runtime owns the
// lease lifecycle and recovery of dead Streams.
namespace service::edge {

class ProjectionPublisher final {
  public:
    static ruvia::task<bool> publishIngress(const ruvia::redis_executor& redis, const service::message::RedisChannelScope& scope, std::size_t workerIndex, std::string_view wire, std::int64_t receivedAtMs, std::string_view instanceId);

    static ruvia::task<bool> publishMetadata(const ruvia::redis_executor& redis, const service::message::RedisChannelScope& scope, std::size_t workerIndex, std::string_view nodeId, std::string_view instance);
};

} // namespace service::edge
