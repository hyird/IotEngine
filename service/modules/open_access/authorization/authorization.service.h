#pragma once

#include <string_view>

#include <ruvia/task.h>

#include "service/common/http/http.h"
#include "service/middleware/request_context.h"
#include "service/modules/open_access/authorization/session.types.h"

namespace service::open_access {

class AccessAuthorizationService final {
  public:
    static ruvia::task<service::common::Result<AccessSession>> authenticate(
        service::middleware::RequestContext& c,
        std::string_view requiredScope
    );
};

} // namespace service::open_access
