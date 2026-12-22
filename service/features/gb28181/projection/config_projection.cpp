#include "service/features/gb28181/projection/config_projection.h"

#include <string_view>

#include <ruvia/model_json.h>

#include "service/common/gb28181/gb28181.message.h"
#include "service/features/gb28181/gb28181.entity.h"
#include "service/features/gb28181/gb28181.protocol.h"
#include "service/infra/redis/commands.h"

namespace service::gb28181 {

ruvia::task<void> ConfigProjection::publish(const ruvia::redis_executor& redis, bool enabled, const media::MediaStatus& media) {
    ConfigProjectionRecord record{ .enabled = enabled, .mediaStarted = media.started };
    record.mediaPorts = ruvia::to_json(control_protocol::mediaPortsJson(media.ports));
    record.mediaCapabilities = ruvia::to_json(control_protocol::mediaCapabilitiesJson(media.capabilities));
    co_await service::infra::redis::writeHashFields(redis, service::message::gb28181::kStateKey, record.encode());
    co_return;
}

ruvia::task<bool> ConfigProjection::enabled(const ruvia::redis_executor& redis) {
    const auto value = co_await redis.hget(service::message::gb28181::kStateKey, service::message::gb28181::kStateEnabledField);
    co_return value&& ConfigProjectionRecord::flag(std::string_view(*value));
}

ruvia::task<ConfigProjectionRecord> ConfigProjection::load(const ruvia::redis_executor& redis) {
    co_return ConfigProjectionRecord::decode(
        co_await service::infra::redis::hashEntries(redis, service::message::gb28181::kStateKey)
    );
}

} // namespace service::gb28181
