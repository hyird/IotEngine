#pragma once

#include <string>
#include <string_view>

#include <ruvia/json_value.h>
#include <ruvia/task.h>

#include "service/common/http/http.h"
#include "service/middleware/request_context.h"
#include "service/modules/open_access/authorization/session.types.h"

namespace service::open_access {

class ExternalQueryService final {
  public:
    static service::common::Result<std::string_view> parameter(const ruvia::context_request& request, std::string_view name);
    static ruvia::task<service::common::Result<std::string>> devices(service::middleware::RequestContext& c, const AccessSession& session);
    static ruvia::task<service::common::Result<ruvia::json_value>> realtime(service::middleware::RequestContext& c, const AccessSession& session, std::string_view deviceId);

    static ruvia::task<service::common::Result<std::string>> alerts(service::middleware::RequestContext& c, const AccessSession& session);
};

} // namespace service::open_access
