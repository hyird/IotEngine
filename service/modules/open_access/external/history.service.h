#pragma once

#include <string_view>

#include <ruvia/context.h>
#include <ruvia/json_value.h>
#include <ruvia/task.h>

#include "service/modules/open_access/authorization/session.types.h"

namespace service::open_access {

class ExternalHistoryService final {
  public:
    static ruvia::task<ruvia::json_value> history(ruvia::context& c, const AccessSession& session, std::string_view deviceId);
};

} // namespace service::open_access
