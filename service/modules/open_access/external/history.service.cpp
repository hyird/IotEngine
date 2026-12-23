#include "service/modules/open_access/external/history.service.h"

#include <array>
#include <cstdint>
#include <exception>
#include <utility>

#include <ruvia/db_entity_codec.h>
#include <ruvia/db_installer.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>

#include "service/common/database/expression.h"
#include "service/common/http/http.h"
#include "service/common/types/timestamp.h"
#include "service/modules/device/device.tables.entity.h"
#include "service/modules/open_access/external/query.service.h"
#include "service/modules/open_access/open_access.entity.h"
#include "service/modules/open_access/open_access.error.h"
#include "service/modules/open_access/query/page.internal.h"
#include "service/utils/text.h"

namespace service::open_access {

namespace sql = service::common::database;

namespace {

ruvia::task<void> requireExistingDevice(ruvia::context& c, std::string_view deviceId) {
    auto queryBuilder = ruvia::db(c).repository<service::device::entities::DeviceEntity>().query_builder();
    queryBuilder.where((service::device::entities::DeviceEntity::column<"id">().to_expr() == sql::uuid(deviceId)) && service::device::entities::DeviceEntity::column<"deleted_at">().is_null());
    if (!co_await queryBuilder.get_exists()) {
        service::common::fail(kNotFoundErrorCode, "设备不存在", 404);
    }
}

ruvia::db_query historyQuery(std::string_view deviceId, std::string_view start, std::string_view end, const service::common::Page& pagination) {
    using Acquisition = service::device::entities::TelemetryFrameEntity;
    using Device = service::device::entities::DeviceEntity;
    const auto timestamp = [](std::string_view value) {
        return ruvia::db_expr::value(value).cast(ruvia::db_data_type::timestamp_tz);
    };
    const auto device = Device::column<"id">("device").to_expr();
    const auto code = ruvia::pg_expr::binary(Device::column<"protocol_params">("device").to_expr(), ruvia::pg_binary_operator::json_get_text, sql::text("device_code"));
    const auto summary = ruvia::pg_expr::jsonb_build_object({ sql::text("id"), device, sql::text("code"), code, sql::text("name"), Device::column<"name">("device").to_expr() });
    ruvia::db_query deviceRef;
    deviceRef.select(summary.as("summary"))
        .from(Device::table_name(), "device")
        .where((device == sql::uuid(deviceId)) && Device::column<"deleted_at">("device").is_null());

    const auto reportTime = Acquisition::column<"report_time">("record").to_expr();
    const auto id = Acquisition::column<"id">("record").to_expr();
    const auto inRange = (Acquisition::column<"device_id">("record").to_expr() == sql::uuid(deviceId)) && reportTime.between(timestamp(start), timestamp(end));

    ruvia::db_query counted;
    counted
        .select(ruvia::db_expr::count().as("total"))
        .from(Acquisition::table_name(), "record")
        .where(inRange);

    ruvia::db_query page;
    page.select({ id, reportTime, Acquisition::column<"points">("record").to_expr() })
        .from(Acquisition::table_name(), "record")
        .where(inRange)
        .order_by(reportTime, ruvia::order_direction::desc)
        .add_order_by(id, ruvia::order_direction::desc)
        .limit(static_cast<std::uint64_t>(pagination.pageSize))
        .offset(static_cast<std::uint64_t>(pagination.offset));

    // 只展开本页采集记录。逐帧聚合使空帧和仅含媒体的帧也保留在原来的页内。
    const auto pointId = ruvia::db_expr::table_column("point", "key");
    const auto point = ruvia::db_expr::table_column("point", "value");
    const auto field = [&point](std::string_view key) {
        return ruvia::pg_expr::binary(point, ruvia::pg_binary_operator::json_get_text, sql::text(key));
    };
    const auto name = ruvia::db_expr::coalesce({ ruvia::db_expr::null_if(field("name"), sql::text("")), pointId });
    const auto value = ruvia::pg_expr::binary(point, ruvia::pg_binary_operator::json_get, sql::text("value"));
    const auto time = ruvia::db_expr::call("iot_utc_timestamp", { Acquisition::column<"report_time">("page").to_expr() });
    const auto itemPoint = ruvia::pg_expr::jsonb_build_object({ sql::text("id"), pointId, sql::text("name"), name, sql::text("value"), value, sql::text("unit"), field("unit"), sql::text("time"), time });
    const std::array<ruvia::db_order_term, 1> pointOrder{ { { pointId, ruvia::order_direction::asc, ruvia::db_nulls_order::default_ } } };
    ruvia::pg_query points;
    points.select(ruvia::db_expr::coalesce({ ruvia::pg_expr::jsonb_agg(itemPoint, pointOrder), emptyJsonArray() }))
        .from_function(ruvia::db_expr::call("jsonb_each", { Acquisition::column<"points">("page").to_expr() }), "point")
        .where(field("value_type") != sql::text("media"));

    const auto item = ruvia::pg_expr::jsonb_build_object({ sql::text("device"), ruvia::db_expr::table_column("device_ref", "summary"), sql::text("points"), ruvia::db_expr::subquery(points) });
    const std::array<ruvia::db_order_term, 2> historyOrder{ { Acquisition::column<"report_time">("page").desc(),
                                                              Acquisition::column<"id">("page").desc() } };
    const auto list = ruvia::db_expr::coalesce({ ruvia::pg_expr::jsonb_agg(item, historyOrder), emptyJsonArray() });

    ruvia::db_query result;
    result.with("device_ref", std::move(deviceRef))
        .with("counted", std::move(counted))
        .with("page", std::move(page))
        .select(pageJson(list, pagination))
        .from("device_ref")
        .join(ruvia::db_join_type::cross, "counted");
    return result;
}

} // namespace

ruvia::task<std::string> ExternalHistoryService::history(ruvia::context& c, const AccessSession& session, std::string_view deviceId) {
    service::common::requireUuid(kInvalidRequestErrorCode, deviceId, "设备 ID 无效");
    if (!session.allowsDevice(deviceId)) {
        service::common::fail(kForbiddenErrorCode, "AccessKey 无权访问该设备", 403);
    }
    std::string start;
    std::string end;
    service::common::Page pagination;
    std::exception_ptr invalidParameters;
    try {
        start = service::utils::trim(ExternalQueryService::parameter(c.request(), "startTime"));
        end = service::utils::trim(ExternalQueryService::parameter(c.request(), "endTime"));
        if (start.empty() || end.empty()) {
            service::common::fail(kInvalidRequestErrorCode, "startTime 和 endTime 不能为空", 400);
        }
        if (!service::common::parseUtcTimestamp(start) || !service::common::parseUtcTimestamp(end)) {
            service::common::fail(kInvalidRequestErrorCode, "时间范围格式错误", 400);
        }
        pagination = service::common::page(c.request());
    } catch (const service::common::HttpError&) {
        invalidParameters = std::current_exception();
    }
    if (invalidParameters) {
        // A missing device takes precedence over invalid filters, even without a page query.
        co_await requireExistingDevice(c, deviceId);
        std::rethrow_exception(invalidParameters);
    }
    const auto rows = co_await ruvia::db(c).query(historyQuery(deviceId, start, end, pagination));
    if (rows.empty()) {
        service::common::fail(kNotFoundErrorCode, "设备不存在", 404);
    }
    auto row = ruvia::decode_db_row<entities::AccessPage>(rows.front());
    co_return std::move(row).take<"payload">();
}

} // namespace service::open_access
