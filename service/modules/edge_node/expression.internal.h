#pragma once

#include <cstdint>
#include <string_view>

#include <ruvia/db_query.h>

namespace service::edge_node {

ruvia::db_expr nullableText(std::string_view value);

ruvia::db_expr textDefault(const ruvia::db_expr& value, std::string_view fallback = {});

ruvia::db_expr booleanText(const ruvia::db_expr& value);

ruvia::db_expr safeBigInt(const ruvia::db_expr& value, std::int64_t fallback);

} // namespace service::edge_node
