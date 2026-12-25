#pragma once

#include <optional>
#include <span>
#include <string>
#include <string_view>

#include <ruvia/db_query.h>
#include <ruvia/task.h>

#include "service/common/http/http.h"
#include "service/middleware/request_context.h"
#include "service/modules/alert/alert.types.h"

namespace service::alert::listing {

void appendTextFilter(const std::optional<ruvia::model_string>& value, ruvia::db_query& query, const ruvia::db_expr& column, bool contains = false);

[[nodiscard]] service::common::Result<void> appendUuidFilter(const std::optional<ruvia::model_string>& value, std::string_view parameter, ruvia::db_query& query, const ruvia::db_expr& column);

ruvia::db_expr fieldJson(std::span<const std::string_view> fields);

ruvia::db_query countRows();
[[nodiscard]] service::common::Result<ruvia::db_query> pageRows(const AlertListQuery& parameters, std::string_view timeColumn);

ruvia::task<service::common::Result<std::string>> pageResult(
    service::middleware::RequestContext& c,
    const AlertListQuery& parameters,
    const ruvia::db_query& filtered,
    const ruvia::db_query& listed,
    std::span<const std::string_view> fields,
    std::string_view timeColumn
);

} // namespace service::alert::listing
