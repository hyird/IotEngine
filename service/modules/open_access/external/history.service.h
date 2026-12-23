#pragma once

#include <string>
#include <string_view>

#include <ruvia/context.h>
#include <ruvia/task.h>

#include "service/modules/open_access/authorization/session.types.h"

namespace service::open_access {

class ExternalHistoryService final {
  public:
    static ruvia::task<std::string> history(ruvia::context& c, const AccessSession& session, std::string_view deviceId);
};

} // namespace service::open_access
