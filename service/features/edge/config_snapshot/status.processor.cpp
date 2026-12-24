#include <cstdint>
#include <utility>

#include <ruvia/db_pg_query.h>

#include "service/features/edge/config_snapshot/status.internal.h"

namespace service::edge::config::detail {
ruvia::db_expr textDefault(ruvia::db_expr value, std::string_view fallback) {
    return ruvia::db_expr::coalesce({ ruvia::db_expr::null_if(std::move(value), ruvia::db_expr::value(std::string_view{})), (ruvia::db_expr::value(fallback)).cast(ruvia::db_data_type::text) });
}

ruvia::db_expr booleanText(ruvia::db_expr value) {
    const auto lower = ruvia::db_expr::call(
        "lower",
        { ruvia::db_expr::coalesce({ std::move(value), (ruvia::db_expr::value(std::string_view{})).cast(ruvia::db_data_type::text) }) }
    );
    return ruvia::db_expr::case_when(
        { { lower == ruvia::db_expr::value("true").cast(ruvia::db_data_type::text),
            (ruvia::db_expr::value(true)).cast(ruvia::db_data_type::boolean) },
          { lower == ruvia::db_expr::value("t").cast(ruvia::db_data_type::text),
            (ruvia::db_expr::value(true)).cast(ruvia::db_data_type::boolean) },
          { lower == ruvia::db_expr::value("1").cast(ruvia::db_data_type::text),
            (ruvia::db_expr::value(true)).cast(ruvia::db_data_type::boolean) } },
        (ruvia::db_expr::value(false)).cast(ruvia::db_data_type::boolean)
    );
}

ruvia::db_expr configVersion(const ruvia::db_expr& status, std::string_view key) {
    const auto text = ruvia::pg_expr::json_path_text(status, { "config", key });
    const auto valid = ruvia::pg_expr::regex(
        text,
        "^-?[0-9]{1,18}$"
    );
    return ruvia::db_expr::coalesce(
        { ruvia::db_expr::case_when({ { valid, (text).cast(ruvia::db_data_type::big_int) } }),
          ruvia::db_expr::value(std::int64_t{ 0 }) }
    );
}

ruvia::db_expr lastActiveVersion(const ruvia::db_expr& status) {
    return ruvia::db_expr::coalesce({ ruvia::db_expr::null_if(configVersion(status, "activeVersion"), ruvia::db_expr::value(std::int64_t{ 0 })), configVersion(status, "lastActiveVersion") });
}

ruvia::db_expr configState(const ruvia::db_expr& status) {
    return ruvia::db_expr::coalesce(
        { ruvia::pg_expr::json_path_text(status, { "config", "state" }),
          (ruvia::db_expr::value(std::string_view{ "idle" })).cast(ruvia::db_data_type::text) }
    );
}

} // namespace service::edge::config::detail
