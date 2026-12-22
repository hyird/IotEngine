#include "service/features/gb28181/projection/config_projection.h"

#include <utility>

#include <ruvia/model_json.h>

#include "service/common/gb28181/gb28181.message.h"
#include "service/features/gb28181/gb28181.entity.h"
#include "service/features/gb28181/gb28181.protocol.h"

namespace service::gb28181 {

namespace state = service::message::gb28181;

ruvia::task<void> ConfigProjection::publish(const ruvia::redis_executor& redis, bool enabled, const media::MediaStatus& media) {
    (void)co_await redis.hset(
        state::kStateKey,
        state::kStateEnabledField,
        enabled ? "1" : "0",
        state::kStateMediaStartedField,
        media.started ? "1" : "0",
        state::kStateMediaPortsField,
        ruvia::to_json(control_protocol::mediaPortsJson(media.ports)),
        state::kStateMediaCapabilitiesField,
        ruvia::to_json(control_protocol::mediaCapabilitiesJson(media.capabilities))
    );
}

ruvia::task<bool> ConfigProjection::enabled(const ruvia::redis_executor& redis) {
    const auto value = co_await redis.hget(state::kStateKey, state::kStateEnabledField);
    co_return value&& ConfigProjectionRecord::flag(*value);
}

ruvia::task<ConfigProjectionRecord> ConfigProjection::load(const ruvia::redis_executor& redis) {
    auto values = co_await redis.hmget(
        state::kStateKey,
        state::kStateEnabledField,
        state::kStateMediaStartedField,
        state::kStateMediaPortsField,
        state::kStateMediaCapabilitiesField
    );
    ConfigProjectionRecord record;
    if (const auto& enabled = values.at(0)) {
        record.enabled = ConfigProjectionRecord::flag(*enabled);
    }
    if (const auto& started = values.at(1)) {
        record.mediaStarted = ConfigProjectionRecord::flag(*started);
    }
    if (auto& ports = values.at(2)) {
        record.mediaPorts = std::move(*ports);
    }
    if (auto& capabilities = values.at(3)) {
        record.mediaCapabilities = std::move(*capabilities);
    }
    co_return record;
}

} // namespace service::gb28181
