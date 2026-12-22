#include <ruvia/db_pg_query.h>

#include "service/modules/edge_node/expression.internal.h"

namespace service::edge_node {

using Type = ruvia::db_data_type;

ruvia::db_expr nullableText(std::string_view value) {
    return ruvia::db_expr::null_if(ruvia::db_expr::value(value).cast(Type::text), ruvia::db_expr::value("").cast(Type::text));
}

ruvia::db_expr textDefault(const ruvia::db_expr& value, std::string_view fallback) {
    return ruvia::db_expr::coalesce({ value, ruvia::db_expr::value(fallback).cast(Type::text) });
}

ruvia::db_expr booleanText(const ruvia::db_expr& value) {
    const auto normalized = ruvia::db_expr::call("lower", { textDefault(value) });
    const auto trueValue = ruvia::db_expr::value(true).cast(Type::boolean);
    const auto falseValue = ruvia::db_expr::value(false).cast(Type::boolean);
    return ruvia::db_expr::case_when({ { normalized == ruvia::db_expr::value("true").cast(Type::text), trueValue }, { normalized == ruvia::db_expr::value("t").cast(Type::text), trueValue }, { normalized == ruvia::db_expr::value("1").cast(Type::text), trueValue } }, falseValue);
}

ruvia::db_expr safeBigInt(const ruvia::db_expr& value, std::int64_t fallback) {
    const auto text = textDefault(value);
    const auto valid = ruvia::pg_expr::regex(text, "^-?[0-9]{1,18}$");
    return ruvia::db_expr::coalesce({ ruvia::db_expr::case_when({ { valid, ruvia::db_expr(text).cast(Type::big_int) } }), ruvia::db_expr::value(fallback).cast(Type::big_int) });
}

} // namespace service::edge_node
