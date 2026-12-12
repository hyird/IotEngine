#pragma once

#include <cstdint>
#include <string_view>

#include <ruvia/db_repository.h>

namespace service::common::database {

template <typename Entity>
ruvia::db_predicate activeId(std::string_view id) {
    return Entity::template column<"id">() == id &&
        Entity::template column<"deleted_at">().is_null();
}

inline ruvia::db_expr emptyText(std::string_view column, std::string_view table = {}) {
    const auto value = ruvia::db_expr::table_column(table, column).cast(ruvia::db_data_type::text);
    return ruvia::db_expr::coalesce({ value, ruvia::db_expr::value("") });
}

inline ruvia::db_expr nullableUuid(std::string_view value) {
    return ruvia::db_expr::null_if(ruvia::db_expr::value(value), ruvia::db_expr::value("")).cast(ruvia::db_data_type::uuid);
}

inline ruvia::db_expr text(const ruvia::db_expr& value) {
    return value.cast(ruvia::db_data_type::text);
}

inline ruvia::db_expr text(std::string_view value) {
    return ruvia::db_expr::value(value).cast(ruvia::db_data_type::text);
}

inline ruvia::db_expr boolean(bool value) {
    return ruvia::db_expr::value(value).cast(ruvia::db_data_type::boolean);
}

inline ruvia::db_expr integer(std::int64_t value) {
    return ruvia::db_expr::value(value).cast(ruvia::db_data_type::integer);
}

inline ruvia::db_expr uuid(std::string_view value) {
    return ruvia::db_expr::value(value).cast(ruvia::db_data_type::uuid);
}

inline ruvia::db_expr andAll(const ruvia::db_expr& first, const ruvia::db_expr& second) {
    return ruvia::db_expr::binary(first, ruvia::db_binary_operator::and_, second);
}

template <typename... Expressions>
ruvia::db_expr andAll(const ruvia::db_expr& first, const ruvia::db_expr& second, const Expressions&... rest) {
    return ruvia::db_expr::binary(first, ruvia::db_binary_operator::and_, andAll(second, rest...));
}

} // namespace service::common::database
