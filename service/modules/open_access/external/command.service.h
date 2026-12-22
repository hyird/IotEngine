#pragma once

#include <string>
#include <string_view>

#include <ruvia/context.h>
#include <ruvia/task.h>

#include "service/modules/device/device.types.h"
#include "service/modules/open_access/authorization/session.types.h"

namespace service::open_access {

class ExternalCommandService final {
  public:
    static ruvia::task<service::device::DeviceCommandCreateDto> create(ruvia::context& c, const AccessSession& session, const service::device::DeviceCommandBody& body);
};

} // namespace service::open_access
