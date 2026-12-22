#pragma once

#include <string_view>

#include <ruvia/db_expr.h>

namespace service::edge::config::detail {

ruvia::db_expr textDefault(ruvia::db_expr value, std::string_view fallback);

ruvia::db_expr booleanText(ruvia::db_expr value);

ruvia::db_expr configVersion(const ruvia::db_expr& status, std::string_view key);

ruvia::db_expr configState(const ruvia::db_expr& status);

} // namespace service::edge::config::detail
