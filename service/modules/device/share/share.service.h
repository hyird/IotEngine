#pragma once

#include <string_view>

#include <ruvia/entity_interop.h>
#include <ruvia/task.h>

#include "service/common/http/http.h"
#include "service/middleware/request_context.h"
#include "service/modules/device/device.entity.h"
#include "service/modules/device/device.types.h"

namespace service::device {

using DeviceShareItems = ruvia::entity_projection<DeviceShareItemDto, ruvia::entity_rows<entities::DeviceShare>>;
using DeviceShareTargets = ruvia::entity_projection<DeviceShareTargetDto, ruvia::entity_rows<entities::DeviceShareTarget>>;

class DeviceShareService final {
  public:
    static ruvia::task<service::common::Result<DeviceShareItems>> list(service::middleware::RequestContext& c, std::string_view deviceId);

    static ruvia::task<service::common::Result<DeviceShareTargets>> targets(service::middleware::RequestContext& c, std::string_view deviceId);

    static ruvia::task<service::common::Result<void>> replace(service::middleware::RequestContext& c, std::string_view deviceId, const ReplaceDeviceSharesBody& body);

    static ruvia::task<service::common::Result<DeviceShareItems>> listGroup(service::middleware::RequestContext& c, std::string_view groupId);

    static ruvia::task<service::common::Result<DeviceShareTargets>> groupTargets(service::middleware::RequestContext& c, std::string_view groupId);

    static ruvia::task<service::common::Result<void>> replaceGroup(service::middleware::RequestContext& c, std::string_view groupId, const ReplaceDeviceSharesBody& body);
};

} // namespace service::device
