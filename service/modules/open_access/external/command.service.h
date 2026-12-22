#pragma once

#include <ruvia/context.h>
#include <ruvia/task.h>

#include "service/modules/command/command.types.h"
#include "service/modules/open_access/authorization/session.types.h"

namespace service::open_access {

class ExternalCommandService final {
  public:
    static ruvia::task<service::command::DeviceCommandCreateDto> create(ruvia::context& c, const AccessSession& session, const service::command::DeviceCommandBody& body);
};

} // namespace service::open_access
