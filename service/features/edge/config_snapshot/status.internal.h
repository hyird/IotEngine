#pragma once

#include <string_view>

#include <ruvia/db_expr.h>

namespace service::edge::config::detail {

ruvia::db_expr textDefault(ruvia::db_expr value, std::string_view fallback);

ruvia::db_expr booleanText(ruvia::db_expr value);

ruvia::db_expr configVersion(const ruvia::db_expr& status, std::string_view key);

// 重发会把已应用版本的回执重新置为 pending。节点报 0 时保留上次实际使用的版本。
ruvia::db_expr lastActiveVersion(const ruvia::db_expr& status);

ruvia::db_expr configState(const ruvia::db_expr& status);

} // namespace service::edge::config::detail
