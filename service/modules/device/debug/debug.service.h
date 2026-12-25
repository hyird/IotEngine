#pragma once

#include <string_view>

#include <ruvia/redis_executor.h>
#include <ruvia/task.h>

#include "service/common/http/http.h"
#include "service/middleware/request_context.h"
#include "service/modules/debug/debug.types.h"

namespace service::device {

class DeviceDebugService final {
  public:
    static ruvia::task<service::common::Result<void>> setEnabled(service::middleware::RequestContext& c, std::string_view id, bool enabled);

    static ruvia::task<service::common::Result<ruvia::model_boxed_array<service::debug::DebugAcquisitionDto>>> packets(service::middleware::RequestContext& c, std::string_view id);

    // Only renew the idle lease while this connection owns an authorized packet subscription.
    static ruvia::task<void> renewLease(ruvia::redis_executor redis, std::string_view id);
};

} // namespace service::device
