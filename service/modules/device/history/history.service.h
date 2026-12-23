#pragma once

#include <string_view>

#include <ruvia/json_value.h>
#include <ruvia/task.h>

#include "service/middleware/request_context.h"
#include "service/modules/device/device.types.h"

namespace service::device {

class DeviceHistoryService final {
  public:
    static ruvia::task<ruvia::json_value> list(service::middleware::RequestContext& c, std::string_view id, const DeviceHistoryQuery& body);
};

} // namespace service::device
