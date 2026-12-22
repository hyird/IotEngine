#pragma once

#include <string>
#include <string_view>

#include <ruvia/context.h>
#include <ruvia/db_query.h>
#include <ruvia/task.h>

#include "service/common/http/http.h"
#include "service/modules/open_access/authorization/session.types.h"

namespace service::open_access {

class ExternalHistoryService final {
  public:
    static ruvia::task<std::string> history(ruvia::context& c, const AccessSession& session, std::string_view deviceId);
    [[nodiscard]] static ruvia::db_query query(std::string_view deviceId, std::string_view start, std::string_view end, const service::common::Page& pagination);
};

} // namespace service::open_access
