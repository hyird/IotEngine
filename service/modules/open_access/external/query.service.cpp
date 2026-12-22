#include "service/modules/open_access/external/query.service.h"

#include <array>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <stdexcept>
#include <utility>
#include <vector>

#include <ruvia/db_installer.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/model_json.h>
#include <ruvia/redis_executor.h>

#include "service/common/access/realtime.types.h"
#include "service/common/configuration/configuration.message.h"
#include "service/common/database/expression.h"
#include "service/common/http/http.h"
#include "service/common/telemetry/latest.message.h"
#include "service/common/telemetry/telemetry.message.h"
#include "service/common/types/timestamp.h"
#include "service/modules/alert/alert.tables.entity.h"
#include "service/modules/device/device.tables.entity.h"
#include "service/modules/open_access/open_access.error.h"
#include "service/modules/open_access/open_access.tables.entity.h"
#include "service/modules/open_access/query/page.internal.h"
#include "service/utils/text.h"

namespace service::open_access {

namespace sql = service::common::database;

namespace {

ruvia::task<std::optional<service::message::realtime::Device>> loadRealtimeDevice(
    ruvia::context& c,
    std::string_view deviceId
) {
    const auto version = co_await ruvia::redis(c).get(service::message::projection::kRuntimeActiveVersionKey);
    if (!version) {
        throw std::runtime_error("runtime is not ready");
    }
    const auto deviceKey = service::message::projection::realtimeDeviceKey(*version, deviceId);
    const auto pointsKey = service::message::projection::realtimeDevicePointsKey(*version, deviceId);
    auto pipeline = ruvia::redis(c).pipeline();
    pipeline.hget_all(deviceKey);
    pipeline.lrange(pointsKey, 0, -1);
    auto [fields, points] = co_await std::move(pipeline).exec_as<std::vector<ruvia::redis_key_value>, std::vector<std::string>>();
    service::message::realtime::Device result;
    for (auto& field : fields) {
        if (field.key() == "id") {
            result.id = std::move(field).take_value();
        } else if (field.key() == "code") {
            result.code = std::move(field).take_value();
        } else if (field.key() == "name") {
            result.name = std::move(field).take_value();
        }
    }
    if (result.id.empty()) {
        co_return std::nullopt;
    }
    result.points.reserve(points.size());
    for (const auto& point : points) {
        auto decoded = service::message::realtime::decodePoint(point);
        if (!decoded) {
            throw std::runtime_error("invalid realtime point projection");
        }
        result.points.push_back(std::move(*decoded));
    }
    co_return result;
}

} // namespace

std::string_view ExternalQueryService::parameter(const ruvia::context_request& request, std::string_view name) {
    const auto field = request.unique_query(name);
    if (field.status_ == ruvia::unique_lookup_status::repeated) {
        service::common::fail(kInvalidRequestErrorCode, "查询参数不能重复", 400);
    }
    return field.value_;
}

ruvia::task<std::string> ExternalQueryService::devices(ruvia::context& c, const AccessSession& session) {
    const auto pagination = service::common::page(c.request());
    const auto keyword = service::utils::trim(parameter(c.request(), "keyword"));
    ruvia::db_query visible;
    const auto deviceId = service::device::entities::DeviceEntity::column<"id">("device").to_expr();
    const auto code = ruvia::pg_expr::json_get_text(service::device::entities::DeviceEntity::column<"protocol_params">("device").to_expr(), "device_code");
    const auto name = service::device::entities::DeviceEntity::column<"name">("device").to_expr();
    visible.select({ deviceId, name, code.as("code") })
        .from(service::device::entities::DeviceEntity::table_name(), "device")
        .join(ruvia::db_join_type::inner, entities::OpenAccessKeyDeviceEntity::table_name(), "binding", entities::OpenAccessKeyDeviceEntity::column<"device_id">("binding").to_expr() == deviceId)
        .where(entities::OpenAccessKeyDeviceEntity::column<"access_key_id">("binding").to_expr() == sql::uuid(session.id) && service::device::entities::DeviceEntity::column<"deleted_at">("device").is_null());
    if (!keyword.empty()) {
        const auto pattern = "%" + std::string(keyword) + "%";
        visible.and_where(ruvia::pg_expr::ilike(sql::text(deviceId), pattern) || ruvia::pg_expr::ilike(name, pattern) || ruvia::pg_expr::ilike(ruvia::db_expr::coalesce({ code, sql::text("") }), pattern));
    }
    ruvia::db_query counted;
    counted.select(ruvia::db_expr::count().as("total")).from("visible");
    ruvia::db_query page;
    page.select(ruvia::db_selection::star("visible"))
        .from("visible")
        .order_by(service::device::entities::DeviceEntity::column<"name">("visible").to_expr())
        .add_order_by(service::device::entities::DeviceEntity::column<"id">("visible").to_expr())
        .limit(static_cast<std::uint64_t>(pagination.pageSize))
        .offset(static_cast<std::uint64_t>(pagination.offset));
    auto queryBuilder = ruvia::db(c).repository<service::device::entities::DeviceEntity>().query_builder("counted");
    queryBuilder.with("visible", visible).with("counted", counted).with("page", page);
    const auto item = ruvia::pg_expr::jsonb_build_object({ sql::text("id"), sql::text(service::device::entities::DeviceEntity::column<"id">("page").to_expr()), sql::text("code"), ruvia::db_expr::table_column("page", "code"), sql::text("name"), service::device::entities::DeviceEntity::column<"name">("page").to_expr() });
    const std::array<ruvia::db_order_term, 2> deviceListOrder{ { service::device::entities::DeviceEntity::column<"name">("page").asc(),
                                                                 service::device::entities::DeviceEntity::column<"id">("page").asc() } };
    const auto list = ruvia::db_expr::coalesce({ ruvia::pg_expr::jsonb_agg(item, deviceListOrder), emptyJsonArray() });
    queryBuilder.select({ pageJson(list, pagination) }).from_cte("counted");
    co_return (co_await queryBuilder.get_scalar<std::string>()).value_or("[]");
}

ruvia::task<ruvia::json_value> ExternalQueryService::realtime(ruvia::context& c, const AccessSession& session, std::string_view deviceId) {
    service::common::requireUuid(kInvalidRequestErrorCode, deviceId, "设备 ID 无效");
    if (!session.allowsDevice(deviceId)) {
        service::common::fail(kForbiddenErrorCode, "AccessKey 无权访问该设备", 403);
    }
    auto device = co_await loadRealtimeDevice(c, deviceId);
    if (!device) {
        service::common::fail(kNotFoundErrorCode, "设备不存在", 404);
    }
    service::message::access::RealtimeData data;
    data.set<"device">(service::message::access::deviceReference(deviceId, device->code, device->name));
    auto& points = data.ensure<"points">();
    if (device->points.empty()) {
        co_return ruvia::json_value(data);
    }
    // 只取当前运行版本对外公布的点，按目录顺序输出，名称和单位不信任缓存覆盖。
    std::vector<std::string_view> fields;
    fields.reserve(device->points.size());
    for (const auto& point : device->points) {
        fields.emplace_back(point.id);
    }
    const auto latest = co_await ruvia::redis(c).hmget(service::message::telemetry::latestKey(device->id), std::span<const std::string_view>(fields));
    points.reserve(device->points.size());
    for (std::size_t index = 0; index < device->points.size(); ++index) {
        auto& point = device->points[index];
        auto& item = points.emplace_back();
        item.set<"id">(std::move(point.id)).set<"name">(std::move(point.name)).set<"unit">(std::move(point.unit));
        if (!latest[index]) {
            item.set_null<"value">().set_null<"time">();
            continue;
        }
        auto current = ruvia::parse_json<service::message::telemetry::LatestPoint>(*latest[index]).value();
        if (const auto observed = current.get<"observedAt">()) {
            item.set<"time">(service::common::utcTimestampFromMilliseconds(*observed));
        } else {
            item.set_null<"time">();
        }
        item.set<"value">(service::message::telemetry::takeLatestPointValue(std::move(current)));
    }
    co_return ruvia::json_value(data);
}

ruvia::task<std::string> ExternalQueryService::alerts(ruvia::context& c, const AccessSession& session) {
    const auto pagination = service::common::page(c.request());
    const auto deviceFilter = parameter(c.request(), "deviceId");
    if (!deviceFilter.empty()) {
        service::common::requireUuid(kInvalidRequestErrorCode, deviceFilter, "设备 ID 无效");
        if (!session.allowsDevice(deviceFilter)) {
            service::common::fail(kForbiddenErrorCode, "AccessKey 无权访问该设备", 403);
        }
    }
    const auto status = parameter(c.request(), "status");
    const auto severity = parameter(c.request(), "severity");
    const auto applyFilters = [&](ruvia::db_query& query, std::string_view recordAlias, std::string_view bindingAlias) {
        auto predicate = ruvia::db_expr::table_column(bindingAlias, entities::OpenAccessKeyDeviceEntity::column_name<"access_key_id">()) == sql::uuid(session.id);
        if (!deviceFilter.empty()) {
            predicate.and_where(ruvia::db_expr::table_column(recordAlias, service::alert::entities::OpenAlertRecordEntity::column_name<"device_id">()) == sql::uuid(deviceFilter));
        }
        if (!status.empty()) {
            predicate.and_where(ruvia::db_expr::table_column(recordAlias, service::alert::entities::OpenAlertRecordEntity::column_name<"status">()) == status);
        }
        if (!severity.empty()) {
            predicate.and_where(ruvia::db_expr::table_column(recordAlias, service::alert::entities::OpenAlertRecordEntity::column_name<"severity">()) == severity);
        }
        query.where(predicate);
    };
    ruvia::db_query counted;
    counted.select(ruvia::db_expr::count().as("total"))
        .from(service::alert::entities::OpenAlertRecordEntity::table_name(), "record")
        .join_using(ruvia::db_join_type::inner, entities::OpenAccessKeyDeviceEntity::table_name(), "binding", { entities::OpenAccessKeyDeviceEntity::column_name<"device_id">() });
    applyFilters(counted, "record", "binding");
    ruvia::db_query pageRows;
    pageRows.select(ruvia::db_selection::star("record"))
        .from(service::alert::entities::OpenAlertRecordEntity::table_name(), "record")
        .join_using(ruvia::db_join_type::inner, entities::OpenAccessKeyDeviceEntity::table_name(), "binding", { entities::OpenAccessKeyDeviceEntity::column_name<"device_id">() });
    applyFilters(pageRows, "record", "binding");
    pageRows.order_by(service::alert::entities::OpenAlertRecordEntity::column<"triggered_at">("record").to_expr(), ruvia::order_direction::desc)
        .add_order_by(service::alert::entities::OpenAlertRecordEntity::column<"id">("record").to_expr(), ruvia::order_direction::desc)
        .limit(static_cast<std::uint64_t>(pagination.pageSize))
        .offset(static_cast<std::uint64_t>(pagination.offset));
    ruvia::db_query page;
    page.select({ ruvia::db_selection::star("page_rows"), service::device::entities::DeviceEntity::column<"name">("device").as("device_name"), ruvia::pg_expr::json_get_text(service::device::entities::DeviceEntity::column<"protocol_params">("device").to_expr(), "device_code").as("device_code") })
        .from("page_rows")
        .join(ruvia::db_join_type::inner, service::device::entities::DeviceEntity::table_name(), "device", service::device::entities::DeviceEntity::column<"id">("device") == service::alert::entities::OpenAlertRecordEntity::column<"device_id">("page_rows"));
    auto queryBuilder = ruvia::db(c).repository<service::alert::entities::OpenAlertRecordEntity>().query_builder("counted");
    queryBuilder.with("counted", counted).with("page_rows", pageRows).with("page", page);
    const auto item = ruvia::pg_expr::jsonb_build_object({ sql::text("id"), sql::text(service::alert::entities::OpenAlertRecordEntity::column<"id">("page").to_expr()), sql::text("device"), ruvia::pg_expr::jsonb_build_object({ sql::text("id"), sql::text(service::alert::entities::OpenAlertRecordEntity::column<"device_id">("page").to_expr()), sql::text("code"), ruvia::db_expr::table_column("page", "device_code"), sql::text("name"), ruvia::db_expr::table_column("page", "device_name") }), sql::text("ruleId"), sql::text(service::alert::entities::OpenAlertRecordEntity::column<"rule_id">("page").to_expr()), sql::text("severity"), service::alert::entities::OpenAlertRecordEntity::column<"severity">("page").to_expr(), sql::text("status"), service::alert::entities::OpenAlertRecordEntity::column<"status">("page").to_expr(), sql::text("message"), service::alert::entities::OpenAlertRecordEntity::column<"message">("page").to_expr(), sql::text("time"), ruvia::db_expr::call("iot_utc_timestamp", { service::alert::entities::OpenAlertRecordEntity::column<"triggered_at">("page").to_expr() }) });
    const std::array<ruvia::db_order_term, 2> alertOrder{ { service::alert::entities::OpenAlertRecordEntity::column<"triggered_at">("page").desc(),
                                                            service::alert::entities::OpenAlertRecordEntity::column<"id">("page").desc() } };
    const auto list = ruvia::db_expr::coalesce({ ruvia::pg_expr::jsonb_agg(item, alertOrder), emptyJsonArray() });
    queryBuilder.select({ pageJson(list, pagination) }).from_cte("counted");
    co_return (co_await queryBuilder.get_scalar<std::string>()).value_or("[]");
}

} // namespace service::open_access
