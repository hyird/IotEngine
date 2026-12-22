#include <cstdint>
#include <utility>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>

#include "service/common/http/http.h"
#include "service/modules/alert/alert.error.h"
#include "service/modules/alert/alert.tables.entity.h"
#include "service/modules/alert/listing/listing.internal.h"
#include "service/modules/device/device.tables.entity.h"
#include "service/modules/device_access/device_access.service.h"

namespace service::alert::listing {

using Type = ruvia::db_data_type;

ruvia::db_query visibleDevices() {
    ruvia::db_query ids;
    ids.select(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">()))
        .from("scoped_device")
        .where(ruvia::db_expr::column(service::device::kAccessRankColumn) > ruvia::db_expr::value(0));
    return ids;
}

void appendTextFilter(const std::optional<ruvia::model_string>& value, ruvia::db_query& query, const ruvia::db_expr& column, bool contains) {
    if (!value || value->view().empty()) {
        return;
    }
    query.and_where(contains ? ruvia::pg_expr::ilike(column, "%" + std::string(value->view()) + "%") : column == value->view());
}

void appendUuidFilter(const std::optional<ruvia::model_string>& value, std::string_view parameter, ruvia::db_query& query, const ruvia::db_expr& column) {
    if (!value || value->view().empty()) {
        return;
    }
    service::common::requireUuid(kInvalidRequestErrorCode, value->view(), std::string(parameter) + " 无效");
    query.and_where(column == ruvia::db_expr::value(value->view()).cast(Type::uuid));
}

ruvia::db_expr fieldJson(std::span<const std::string_view> fields) {
    std::vector<ruvia::db_expr> values;
    values.reserve(fields.size() * 2);
    for (const auto field : fields) {
        values.push_back(ruvia::db_expr::value(field).cast(Type::text));
        auto value = ruvia::db_expr::column(field);
        if (field.ends_with("_at")) {
            value = ruvia::db_expr::call("iot_utc_timestamp", { value });
        }
        values.push_back(std::move(value));
    }
    return ruvia::pg_expr::jsonb_build_object(values);
}

ruvia::db_query countRows() {
    ruvia::db_query counted;
    counted.select(ruvia::db_expr::count().as("total")).from("filtered");
    return counted;
}

ruvia::db_query pageRows(const AlertListQuery& parameters, std::string_view timeColumn) {
    const auto number = parameters.get<"page">();
    const auto size = parameters.get<"pageSize">();
    if (number > INT64_MAX / size) {
        service::common::fail(kInvalidRequestErrorCode, "分页超出范围", 400);
    }
    ruvia::db_query query;
    query.select(ruvia::db_selection::star()).from("filtered").order_by(ruvia::db_expr::column(timeColumn), ruvia::order_direction::desc).add_order_by(ruvia::db_expr::column("id"), ruvia::order_direction::desc).limit(static_cast<std::uint64_t>(size)).offset(static_cast<std::uint64_t>((number - 1) * size));
    return query;
}

ruvia::task<std::string> pageResult(
    service::middleware::RequestContext& c,
    const AlertListQuery& parameters,
    const ruvia::db_query& filtered,
    const ruvia::db_query& listed,
    std::span<const std::string_view> fields,
    std::string_view timeColumn,
    const service::device::DeviceActor* scopeActor
) {
    ruvia::db_query rows;
    const std::vector<ruvia::db_order_term> order{ { ruvia::db_expr::column(timeColumn), ruvia::order_direction::desc }, { ruvia::db_expr::column("id"), ruvia::order_direction::desc } };
    rows.select(ruvia::pg_expr::jsonb_agg(fieldJson(fields), order)).from("listed");
    auto resultBuilder = db(c).repository<service::alert::entities::OpenAlertRecordEntity>().query_builder("counted");
    resultBuilder.from_cte("counted");
    if (scopeActor != nullptr) {
        service::device::DeviceAccessService::addScopedDevicesCtes(resultBuilder, *scopeActor);
    }
    const auto total = ruvia::db_expr::table_column("counted", "total");
    const auto pageSize = ruvia::db_expr::value(parameters.get<"pageSize">()).cast(Type::big_int);
    const auto pages = ruvia::db_expr::call("ceil", { total.cast(Type::numeric) / pageSize }).cast(Type::big_int);
    resultBuilder.with("filtered", filtered)
        .with("counted", countRows())
        .with("page_rows", pageRows(parameters, timeColumn))
        .with("listed", listed)
        .select({ { "value0", ruvia::pg_expr::jsonb_build_object({ ruvia::db_expr::value("list").cast(Type::text), ruvia::db_expr::coalesce({ ruvia::db_expr::subquery(rows), ruvia::db_expr::value("[]").cast(Type::jsonb) }), ruvia::db_expr::value("total").cast(Type::text), total, ruvia::db_expr::value("page").cast(Type::text), ruvia::db_expr::value(parameters.get<"page">()).cast(Type::big_int), ruvia::db_expr::value("pageSize").cast(Type::text), pageSize, ruvia::db_expr::value("totalPages").cast(Type::text), pages }).cast(Type::text) } });
    co_return (co_await resultBuilder.get_scalar<std::string>()).value_or("{}");
}

} // namespace service::alert::listing
