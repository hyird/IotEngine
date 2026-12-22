#pragma once

#include <ruvia/db_query.h>

#include "service/common/http/http.h"

namespace service::open_access {

ruvia::db_expr emptyJsonArray();
ruvia::db_expr pageJson(const ruvia::db_expr& list, const ruvia::db_expr& total, const service::common::Page& pagination);

} // namespace service::open_access
