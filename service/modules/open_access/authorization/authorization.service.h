#pragma once

#include <string_view>

#include <ruvia/context.h>
#include <ruvia/task.h>

#include "service/modules/open_access/authorization/session.types.h"

namespace service::open_access {

class AccessAuthorizationService final {
  public:
    static ruvia::task<AccessSession> authenticate(ruvia::context& c, std::string_view requiredScope);
};

} // namespace service::open_access
