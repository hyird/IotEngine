#pragma once

#include <span>
#include <string>
#include <string_view>

#include <ruvia/db_executor.h>
#include <ruvia/task.h>

#include "service/common/http/http.h"
#include "service/middleware/request_context.h"
#include "service/modules/device_access/device_access.types.h"

namespace service::device {

class DeviceAccessService final {
  public:
    // Resolve the authenticated identity per request, or until live authorization is invalidated.
    static ruvia::task<service::common::Result<DeviceActor>> actor(service::middleware::RequestContext& c);
    static ruvia::task<service::common::Result<void>> requireGroupOwner(service::middleware::RequestContext& c, std::string_view groupId);
    static ruvia::task<service::common::Result<void>> require(service::middleware::RequestContext& c, std::string_view deviceId, DeviceAccessLevel minimum);
    static ruvia::task<service::common::Result<void>> requireAll(service::middleware::RequestContext& c, std::span<const std::string> deviceIds, DeviceAccessLevel minimum);
    static ruvia::task<service::common::Result<void>> requireCommand(service::middleware::RequestContext& c, std::string_view deviceId, std::string_view deniedMessage = "设备未开启远程控制或当前账号无下发权限");

    // AccessKey 的设备范围由开放接口校验，此处只检查设备本身是否允许远程控制。
    static ruvia::task<service::common::Result<void>> requireRemoteControl(ruvia::db_executor database, std::string_view deviceId);
};

} // namespace service::device
