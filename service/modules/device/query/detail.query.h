#pragma once

#include <string_view>

#include <ruvia/task.h>

#include "service/common/http/http.h"
#include "service/middleware/request_context.h"
#include "service/modules/device/device.types.h"

namespace service::device {

class DeviceDetailQuery final {
  public:
    static ruvia::task<service::common::Result<DeviceItemDto>> detail(service::middleware::RequestContext& c, std::string_view id);
    static ruvia::task<service::common::Result<ruvia::model_boxed_array<ModbusPoint>>> modbusPoints(service::middleware::RequestContext& c, std::string_view id);
};

} // namespace service::device
