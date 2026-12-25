#pragma once

#include <string_view>

#include <ruvia/json_value.h>
#include <ruvia/task.h>

#include "service/common/http/http.h"
#include "service/middleware/request_context.h"
#include "service/modules/open_access/authorization/session.types.h"

namespace service::open_access {

class ExternalHistoryService final {
  public:
    static ruvia::task<service::common::Result<ruvia::json_value>> history(
        service::middleware::RequestContext& c,
        const AccessSession& session,
        std::string_view deviceId
    );
};

} // namespace service::open_access
