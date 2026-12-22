#pragma once

#include <ruvia/redis_executor.h>
#include <ruvia/task.h>

#include "service/features/gb28181/gb28181.entity.h"
#include "service/features/gb28181/media/media.types.h"

namespace service::gb28181 {

class ConfigProjection final {
  public:
    // Only the Collector holding the SDK handle publishes the media state.
    [[nodiscard]] static ruvia::task<void> publish(const ruvia::redis_executor& redis, bool enabled, const media::MediaStatus& media);
    [[nodiscard]] static ruvia::task<bool> enabled(const ruvia::redis_executor& redis);
    [[nodiscard]] static ruvia::task<ConfigProjectionRecord> load(const ruvia::redis_executor& redis);
};

} // namespace service::gb28181
