#pragma once

#include <string_view>

#include <ruvia/task.h>

#include "service/common/http/http.h"
#include "service/middleware/request_context.h"
#include "service/modules/device/device.types.h"

namespace service::device {

class DeviceShareService final {
  public:
    static ruvia::task<service::common::Result<ruvia::model_boxed_array<DeviceShareItemDto>>> list(service::middleware::RequestContext& c, std::string_view deviceId);

    static ruvia::task<service::common::Result<ruvia::model_boxed_array<DeviceShareTargetDto>>> targets(service::middleware::RequestContext& c, std::string_view deviceId);

    static ruvia::task<service::common::Result<void>> replace(service::middleware::RequestContext& c, std::string_view deviceId, const ReplaceDeviceSharesBody& body);

    static ruvia::task<service::common::Result<ruvia::model_boxed_array<DeviceShareItemDto>>> listGroup(service::middleware::RequestContext& c, std::string_view groupId);

    static ruvia::task<service::common::Result<ruvia::model_boxed_array<DeviceShareTargetDto>>> groupTargets(service::middleware::RequestContext& c, std::string_view groupId);

    static ruvia::task<service::common::Result<void>> replaceGroup(service::middleware::RequestContext& c, std::string_view groupId, const ReplaceDeviceSharesBody& body);
};

} // namespace service::device
