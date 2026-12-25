#pragma once

#include <string_view>

#include <ruvia/task.h>

#include "service/common/http/http.h"
#include "service/middleware/request_context.h"
#include "service/modules/device/device.types.h"

namespace service::device {

class DeviceGroupService final {
  public:
    static ruvia::task<service::common::Result<ruvia::model_boxed_array<DeviceGroupItemDto>>> list(service::middleware::RequestContext& c);

    static ruvia::task<service::common::Result<void>> create(service::middleware::RequestContext& c, const CreateDeviceGroupBody& body);

    static ruvia::task<service::common::Result<void>> update(service::middleware::RequestContext& c, std::string_view id, const UpdateDeviceGroupBody& body);

    static ruvia::task<service::common::Result<void>> remove(service::middleware::RequestContext& c, std::string_view id);
};

} // namespace service::device
