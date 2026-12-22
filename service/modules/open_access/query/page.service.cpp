#include <ruvia/db_pg_query.h>

#include "service/common/database/expression.h"
#include "service/modules/open_access/query/page.internal.h"

namespace service::open_access {

namespace sql = service::common::database;

ruvia::db_expr emptyJsonArray() {
    return ruvia::db_expr::value("[]").cast(ruvia::db_data_type::jsonb);
}

ruvia::db_expr pageJson(const ruvia::db_expr& list, const ruvia::db_expr& total, const service::common::Page& pagination) {
    const auto pageSize = ruvia::db_expr::value(pagination.pageSize).cast(ruvia::db_data_type::big_int);
    const auto totalPages = ruvia::db_expr::call("ceil", { total.cast(ruvia::db_data_type::numeric) / pageSize.cast(ruvia::db_data_type::numeric) }).cast(ruvia::db_data_type::big_int);
    return ruvia::pg_expr::jsonb_build_object({
                                                  sql::text("list"),
                                                  list,
                                                  sql::text("total"),
                                                  total,
                                                  sql::text("page"),
                                                  ruvia::db_expr::value(pagination.page).cast(ruvia::db_data_type::big_int),
                                                  sql::text("pageSize"),
                                                  pageSize,
                                                  sql::text("totalPages"),
                                                  totalPages,
                                              })
        .cast(ruvia::db_data_type::text);
}

} // namespace service::open_access
