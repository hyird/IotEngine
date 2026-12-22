#pragma once

#include <string>
#include <string_view>

#include <ruvia/task.h>

#include "service/middleware/request_context.h"
#include "service/modules/open_access/authorization/session.types.h"
#include "service/modules/open_access/open_access.types.h"

namespace service::open_access {

class AccessLogService final {
  public:
    static ruvia::task<std::string> list(service::middleware::RequestContext& c, const AccessLogParams& filters);
    static ruvia::task<void> audit(ruvia::context& c, std::string_view action, const AccessSession& session, std::string_view deviceId, std::string_view responsePayload = "{}");
};

} // namespace service::open_access
