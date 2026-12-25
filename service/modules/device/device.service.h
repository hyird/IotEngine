#pragma once

#include <string_view>

#include <ruvia/task.h>

#include "service/common/http/http.h"
#include "service/middleware/request_context.h"
#include "service/modules/device/device.types.h"

namespace service::device {

class DeviceService final {
  public:
    static ruvia::task<service::common::Result<void>> create(service::middleware::RequestContext& c, const CreateDeviceBody& input);

    static ruvia::task<service::common::Result<void>> reorder(service::middleware::RequestContext& c, const ReorderDevicesBody& body);

    static ruvia::task<service::common::Result<void>> update(service::middleware::RequestContext& c, std::string_view id, const UpdateDeviceBody& input);

    static ruvia::task<service::common::Result<void>> remove(service::middleware::RequestContext& c, std::string_view id);
};

} // namespace service::device
