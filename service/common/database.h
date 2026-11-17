#pragma once

#include <cstdint>
#include <db_repository.h>
#include <memory_resource>
#include <string_view>

namespace service::common::database {

template <typename Entity>
ruvia::db_predicate activeId(std::string_view id) {
    return Entity::template column<"id">() == id &&
        Entity::template column<"deleted_at">().is_null();
}

inline ruvia::db_expression emptyText(ruvia::db_query& query, std::string_view column, std::string_view table = {}) {
    const auto value = ruvia::db_expr::column(column, table).cast(ruvia::db_data_type::text);
    return ruvia::db_expr::coalesce({ value, ruvia::db_expr::value("") }).expression(query);
}

inline ruvia::db_expression nullableUuid(ruvia::db_query& query, std::string_view value) {
    return ruvia::db_expr::null_if(ruvia::db_expr::value(value), ruvia::db_expr::value("")).cast(ruvia::db_data_type::uuid).expression(query);
}

inline ruvia::db_expression text(ruvia::db_query& query, const ruvia::db_expr& value) {
    return ruvia::db_expr(value).cast(ruvia::db_data_type::text).expression(query);
}

inline ruvia::db_expression text(ruvia::db_query& query, std::string_view value) {
    return ruvia::db_expr::value(value).cast(ruvia::db_data_type::text).expression(query);
}

inline ruvia::db_expression boolean(ruvia::db_query& query, bool value) {
    return ruvia::db_expr::value(value).cast(ruvia::db_data_type::boolean).expression(query);
}

inline ruvia::db_expression integer(ruvia::db_query& query, std::int64_t value) {
    return ruvia::db_expr::value(value).cast(ruvia::db_data_type::integer).expression(query);
}

inline ruvia::db_expression uuid(ruvia::db_query& query, std::string_view value) {
    return ruvia::db_expr::value(value).cast(ruvia::db_data_type::uuid).expression(query);
}

// object -> 'key'
inline ruvia::db_expression jsonValue(ruvia::db_query& query, const ruvia::db_expr& object, std::string_view key) {
    return ruvia::db_expr::binary(object, ruvia::db_binary_operator::json_get, text(query, key)).expression(query);
}

// object ->> 'key'
inline ruvia::db_expression jsonText(ruvia::db_query& query, const ruvia::db_expr& object, std::string_view key) {
    return ruvia::db_expr::binary(object, ruvia::db_binary_operator::json_get_text, text(query, key)).expression(query);
}

inline ruvia::db_expression andAll(ruvia::db_query& query, const ruvia::db_expr& first, const ruvia::db_expr& second) {
    return ruvia::db_expr::binary(first, ruvia::db_binary_operator::and_, second).expression(query);
}

template <typename... Expressions>
ruvia::db_expression andAll(ruvia::db_query& query, const ruvia::db_expr& first, const ruvia::db_expr& second, Expressions... rest) {
    return ruvia::db_expr::binary(first, ruvia::db_binary_operator::and_, andAll(query, second, rest...)).expression(query);
}

} // namespace service::common::database
