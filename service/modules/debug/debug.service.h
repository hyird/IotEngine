#pragma once

#include <string>
#include <string_view>

#include <ruvia/redis_executor.h>
#include <ruvia/task.h>

#include "service/middleware/request_context.h"
#include "service/modules/debug/debug.types.h"

namespace service::debug {

struct DebugWrite final {
    bool changed{};
    std::string snapshot;

    void publish(middleware::RequestContext& c, std::string_view topic, std::string_view id, bool enabled) const;
};

ruvia::task<ruvia::model_boxed_array<DebugAcquisitionDto>> packets(ruvia::redis_executor redis, std::string indexKey);
ruvia::task<void> setLease(ruvia::redis_executor redis, std::string key, bool enabled);
ruvia::task<void> extendLease(ruvia::redis_executor redis, std::string key);

} // namespace service::debug
