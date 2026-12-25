#pragma once

#include <ruvia/task.h>

#include "service/common/http/http.h"
#include "service/middleware/request_context.h"
#include "service/modules/command/command.types.h"
#include "service/modules/open_access/authorization/session.types.h"

namespace service::open_access {

class ExternalCommandService final {
  public:
    static ruvia::task<service::common::Result<service::command::DeviceCommandCreateDto>> create(
        service::middleware::RequestContext& c,
        const AccessSession& session,
        const service::command::DeviceCommandBody& body
    );
};

} // namespace service::open_access
