#pragma once

#include <string>
#include <string_view>

#include <ruvia/context.h>
#include <ruvia/task.h>

#include "service/modules/open_access/authorization/session.types.h"

namespace service::open_access {

class ExternalQueryService final {
  public:
    static ruvia::task<std::string> devices(ruvia::context& c, const AccessSession& session);
    static ruvia::task<std::string> realtime(ruvia::context& c, const AccessSession& session, std::string_view deviceId);

    static ruvia::task<std::string> alerts(ruvia::context& c, const AccessSession& session);
};

} // namespace service::open_access
