#pragma once

#include <string>
#include <string_view>

#include <ruvia/context.h>
#include <ruvia/json_value.h>
#include <ruvia/task.h>

#include "service/modules/open_access/authorization/session.types.h"

namespace service::open_access {

class ExternalQueryService final {
  public:
    static std::string_view parameter(const ruvia::context_request& request, std::string_view name);
    static ruvia::task<std::string> devices(ruvia::context& c, const AccessSession& session);
    static ruvia::task<ruvia::json_value> realtime(ruvia::context& c, const AccessSession& session, std::string_view deviceId);

    static ruvia::task<std::string> alerts(ruvia::context& c, const AccessSession& session);
};

} // namespace service::open_access
