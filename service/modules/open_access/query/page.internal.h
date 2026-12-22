#pragma once

#include <ruvia/db_query.h>

#include "service/common/http/http.h"

namespace service::open_access {

ruvia::db_expr emptyJsonArray();
// One row from counted(total), even for a page without items.
ruvia::db_selection pageJson(const ruvia::db_expr& list, const service::common::Page& pagination);

} // namespace service::open_access
