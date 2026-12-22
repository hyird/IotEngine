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
#include "service/common/types/timestamp.h"
#include "service/modules/device/device.tables.entity.h"
#include "service/modules/device/history/history.service.h"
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

} // namespace

// 第三方历史按采集记录返回 device + points，排除媒体点，与管理端历史的列和分页契约不同。
ruvia::db_query ExternalHistoryService::query(std::string_view deviceId, std::string_view start, std::string_view end, const service::common::Page& pagination) {
    using Acquisition = service::device::entities::DeviceDataAcquisitionEntity;
    using Data = service::device::entities::DeviceDataEntity;
    const auto timestamp = [](std::string_view value) {
        return ruvia::db_expr::value(value).cast(ruvia::db_data_type::timestamp_tz);
    };
    ruvia::db_query deviceRef;
    const auto deviceParams = service::device::entities::DeviceEntity::column<"protocol_params">("device").to_expr();
    deviceRef
        .select({ service::device::entities::DeviceEntity::column<"id">("device").to_expr(), ruvia::db_expr(ruvia::pg_expr::json_get_text(deviceParams, "device_code")).as("code"), service::device::entities::DeviceEntity::column<"name">("device").to_expr() })
        .from(service::device::entities::DeviceEntity::table_name(), "device")
        .where((service::device::entities::DeviceEntity::column<"id">("device").to_expr() == sql::uuid(deviceId)) && service::device::entities::DeviceEntity::column<"deleted_at">("device").is_null());

    const auto inRange = (Acquisition::column<"device_id">("record").to_expr() == sql::uuid(deviceId)) &&
        (Acquisition::column<"report_time">("record").to_expr() >= timestamp(start)) &&
        (Acquisition::column<"report_time">("record").to_expr() <= timestamp(end));

    ruvia::db_query counted;
    counted
        .select(ruvia::db_expr::count().as("total"))
        .from(Acquisition::table_name(), "record")
        .where(inRange);

    ruvia::db_query filtered;
    filtered
        .select({ Acquisition::column<"id">("record").to_expr(), Acquisition::column<"device_id">("record").to_expr(), Acquisition::column<"report_time">("record").to_expr() })
        .from(Acquisition::table_name(), "record")
        .where(inRange)
        .order_by(Acquisition::column<"report_time">("record").to_expr(), ruvia::order_direction::desc)
        .add_order_by(Acquisition::column<"id">("record").to_expr(), ruvia::order_direction::desc)
        .limit(static_cast<std::uint64_t>(pagination.pageSize))
        .offset(static_cast<std::uint64_t>(pagination.offset));

    const auto pointIdCol = Data::column<"point_id">("point").to_expr();
    const auto pointNameCol = Data::column<"point_name">("point").to_expr();
    const auto pointUnitCol = Data::column<"unit">("point").to_expr();
    const auto itemPoint = ruvia::pg_expr::jsonb_build_object({ sql::text("id"), pointIdCol, sql::text("name"), ruvia::db_expr::coalesce({ ruvia::db_expr::null_if(pointNameCol, sql::text("")), pointIdCol }), sql::text("value"), service::device::DeviceHistoryService::columnarPointJson("point"), sql::text("unit"), pointUnitCol, sql::text("time"), ruvia::db_expr::call("iot_utc_timestamp", { Acquisition::column<"report_time">("filtered").to_expr() }) });
    const std::array<ruvia::db_order_term, 1> pointOrder{ { ruvia::db_order_term{ pointIdCol, ruvia::order_direction::asc, ruvia::db_nulls_order::default_ } } };
    const auto points = ruvia::db_expr::coalesce(
        { ruvia::pg_expr::filter(ruvia::pg_expr::jsonb_agg(itemPoint, pointOrder), pointIdCol.is_not_null()),
          emptyJsonArray() }
    );
    const auto item = ruvia::pg_expr::jsonb_build_object({ sql::text("device"), ruvia::pg_expr::jsonb_build_object({ sql::text("id"), service::device::entities::DeviceEntity::column<"id">("device_ref").to_expr().cast(ruvia::db_data_type::uuid), sql::text("code"), ruvia::db_expr::table_column("device_ref", "code"), sql::text("name"), service::device::entities::DeviceEntity::column<"name">("device_ref").to_expr() }), sql::text("points"), points });
    const auto pointJoinCond = (Data::column<"device_id">("point") == Acquisition::column<"device_id">("filtered")) &&
        (Data::column<"report_time">("point") == Acquisition::column<"report_time">("filtered")) &&
        (Data::column<"acquisition_id">("point") == Acquisition::column<"id">("filtered")) &&
        (Data::column<"value_type">("point").to_expr() != sql::text("media"));

    ruvia::db_query items;
    items
        .select({ Acquisition::column<"report_time">("filtered").to_expr(), Acquisition::column<"id">("filtered").to_expr(), ruvia::db_expr(item).as("item") })
        .from("filtered")
        .join(ruvia::db_join_type::cross, "device_ref", "device_ref", {})
        .join(ruvia::db_join_type::left, Data::table_name(), "point", pointJoinCond)
        .group_by({ Acquisition::column<"report_time">("filtered").to_expr(), Acquisition::column<"id">("filtered").to_expr(), service::device::entities::DeviceEntity::column<"id">("device_ref").to_expr(), ruvia::db_expr::table_column("device_ref", "code"), service::device::entities::DeviceEntity::column<"name">("device_ref").to_expr() });

    const std::array<ruvia::db_order_term, 2> historyOrder{ { Acquisition::column<"report_time">("page").desc(),
                                                              Acquisition::column<"id">("page").desc() } };
    const auto list = ruvia::db_expr::coalesce(
        { ruvia::pg_expr::jsonb_agg(ruvia::db_expr::table_column("page", "item"), historyOrder),
          emptyJsonArray() }
    );

    ruvia::db_query result;
    result.with("device_ref", std::move(deviceRef))
        .with("counted", std::move(counted))
        .with("filtered", std::move(filtered))
        .with("page", std::move(items))
        .select(pageJson(list, pagination))
        .from("device_ref")
        .join(ruvia::db_join_type::cross, "counted");
    return result;
}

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
    const auto rows = co_await ruvia::db(c).query(query(deviceId, start, end, pagination));
    if (rows.empty()) {
        service::common::fail(kNotFoundErrorCode, "设备不存在", 404);
    }
    auto row = ruvia::decode_db_row<entities::AccessPage>(rows.front());
    co_return std::move(row).take<"payload">();
}

} // namespace service::open_access
