#include "service/modules/open_access/external/query.service.h"

#include <array>
#include <cstdint>
#include <map>
#include <optional>
#include <stdexcept>
#include <utility>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/model_json.h>
#include <ruvia/redis_executor.h>

#include "service/common/configuration/configuration.message.h"
#include "service/common/database/expression.h"
#include "service/common/http/http.h"
#include "service/common/telemetry/telemetry.message.h"
#include "service/common/types/timestamp.h"
#include "service/modules/alert/alert.tables.entity.h"
#include "service/modules/device/device.tables.entity.h"
#include "service/modules/open_access/open_access.error.h"
#include "service/modules/open_access/open_access.tables.entity.h"
#include "service/modules/open_access/query/page.internal.h"
#include "service/utils/json.h"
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

ruvia::task<std::string> ExternalQueryService::devices(ruvia::context& c, const AccessSession& session) {
    const auto pagination = service::common::page(c.request());
    const auto keyword = service::utils::trim(c.request().query("keyword").value_or(""));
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
    counted.select(ruvia::db_expr::count()).from(visible, "visible");
    ruvia::db_query page;
    page.select(ruvia::db_selection::star("visible"))
        .from(visible, "visible")
        .order_by(service::device::entities::DeviceEntity::column<"name">("visible").to_expr())
        .add_order_by(service::device::entities::DeviceEntity::column<"id">("visible").to_expr())
        .limit(static_cast<std::uint64_t>(pagination.pageSize))
        .offset(static_cast<std::uint64_t>(pagination.offset));
    auto queryBuilder = ruvia::db(c).repository<service::device::entities::DeviceEntity>().query_builder("page");
    queryBuilder.with("visible", visible).with("counted", counted).with("page", page);
    const auto item = ruvia::pg_expr::jsonb_build_object({ sql::text("id"), sql::text(service::device::entities::DeviceEntity::column<"id">("page").to_expr()), sql::text("code"), ruvia::db_expr::table_column("page", "code"), sql::text("name"), service::device::entities::DeviceEntity::column<"name">("page").to_expr() });
    const auto total = ruvia::db_expr::subquery(counted);
    const std::array<ruvia::db_order_term, 2> deviceListOrder{ { service::device::entities::DeviceEntity::column<"name">("page").asc(),
                                                                 service::device::entities::DeviceEntity::column<"id">("page").asc() } };
    const auto list = ruvia::db_expr::coalesce({ ruvia::pg_expr::jsonb_agg(item, deviceListOrder), emptyJsonArray() });
    queryBuilder.select({ { "value0", pageJson(list, total, pagination) } }).from_cte("page");
    co_return (co_await queryBuilder.get_scalar<std::string>()).value_or("[]");
}

ruvia::task<std::string> ExternalQueryService::realtime(ruvia::context& c, const AccessSession& session, std::string_view deviceId) {
    service::common::requireUuid(kInvalidRequestErrorCode, deviceId, "设备 ID 无效");
    if (!session.allowsDevice(deviceId)) {
        service::common::fail(kForbiddenErrorCode, "AccessKey 无权访问该设备", 403);
    }
    const auto device = co_await loadRealtimeDevice(c, deviceId);
    if (!device) {
        service::common::fail(kNotFoundErrorCode, "设备不存在", 404);
    }
    const auto latest = co_await ruvia::redis(c).hget_all(service::message::telemetry::latestKey(device->id));
    std::map<std::string_view, std::string_view, std::less<>> latestFields;
    for (const auto& entry : latest) {
        latestFields.emplace(entry.key(), entry.value());
    }
    std::string body = "{\"device\":{\"id\":" + service::utils::jsonQuoted(deviceId) +
        ",\"code\":" + service::utils::jsonQuoted(device->code) +
        ",\"name\":" + service::utils::jsonQuoted(device->name) + "},\"points\":[";
    for (std::size_t index = 0; index < device->points.size(); ++index) {
        if (index != 0) {
            body.push_back(',');
        }
        std::string value = "null";
        std::string time = "null";
        if (const auto data = latestFields.find(device->points[index].id); data != latestFields.end()) {
            const auto json = ruvia::json_value::parse(data->second).value();
            const auto dataType = json.get<ruvia::model_string>("dataType").take_value();
            if (const auto current = json.get<ruvia::json_value>("value").take_value()) {
                value = service::message::telemetry::canonicalPointJson(
                    current->view(),
                    dataType ? dataType->view() : std::string_view{}
                );
            }
            if (const auto observed = json.get<std::int64_t>("observedAt").take_value()) {
                time = service::utils::jsonQuoted(service::common::utcTimestampFromMilliseconds(static_cast<std::int64_t>(*observed)));
            }
        }
        body += "{\"id\":" + service::utils::jsonQuoted(device->points[index].id) +
            ",\"name\":" + service::utils::jsonQuoted(device->points[index].name) +
            ",\"value\":" + value +
            ",\"unit\":" + service::utils::jsonQuoted(device->points[index].unit) +
            ",\"time\":" + time + "}";
    }
    body += "]}";
    co_return body;
}

ruvia::task<std::string> ExternalQueryService::alerts(ruvia::context& c, const AccessSession& session) {
    const auto pagination = service::common::page(c.request());
    std::optional<std::string> deviceFilter;
    if (const auto device = c.request().query("deviceId"); device && !device->empty()) {
        service::common::requireUuid(kInvalidRequestErrorCode, *device, "设备 ID 无效");
        if (!session.allowsDevice(*device)) {
            service::common::fail(kForbiddenErrorCode, "AccessKey 无权访问该设备", 403);
        }
        deviceFilter = std::string(*device);
    }
    const auto status = c.request().query("status");
    const auto severity = c.request().query("severity");
    const auto applyFilters = [&](ruvia::db_query& query, std::string_view recordAlias, std::string_view bindingAlias) {
        auto predicate = ruvia::db_expr::table_column(bindingAlias, entities::OpenAccessKeyDeviceEntity::column_name<"access_key_id">()) == sql::uuid(session.id);
        if (deviceFilter) {
            predicate.and_where(ruvia::db_expr::table_column(recordAlias, service::alert::entities::OpenAlertRecordEntity::column_name<"device_id">()) == sql::uuid(*deviceFilter));
        }
        if (status && !status->empty()) {
            predicate.and_where(ruvia::db_expr::table_column(recordAlias, service::alert::entities::OpenAlertRecordEntity::column_name<"status">()) == *status);
        }
        if (severity && !severity->empty()) {
            predicate.and_where(ruvia::db_expr::table_column(recordAlias, service::alert::entities::OpenAlertRecordEntity::column_name<"severity">()) == *severity);
        }
        query.where(predicate);
    };
    ruvia::db_query counted;
    counted.select(ruvia::db_expr::count())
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
        .from(pageRows, "page_rows")
        .join(ruvia::db_join_type::inner, service::device::entities::DeviceEntity::table_name(), "device", service::device::entities::DeviceEntity::column<"id">("device") == service::alert::entities::OpenAlertRecordEntity::column<"device_id">("page_rows"));
    auto queryBuilder = ruvia::db(c).repository<service::alert::entities::OpenAlertRecordEntity>().query_builder("page");
    queryBuilder.with("counted", counted).with("page_rows", pageRows).with("page", page);
    const auto item = ruvia::pg_expr::jsonb_build_object({ sql::text("id"), sql::text(service::alert::entities::OpenAlertRecordEntity::column<"id">("page").to_expr()), sql::text("device"), ruvia::pg_expr::jsonb_build_object({ sql::text("id"), sql::text(service::alert::entities::OpenAlertRecordEntity::column<"device_id">("page").to_expr()), sql::text("code"), ruvia::db_expr::table_column("page", "device_code"), sql::text("name"), ruvia::db_expr::table_column("page", "device_name") }), sql::text("ruleId"), sql::text(service::alert::entities::OpenAlertRecordEntity::column<"rule_id">("page").to_expr()), sql::text("severity"), service::alert::entities::OpenAlertRecordEntity::column<"severity">("page").to_expr(), sql::text("status"), service::alert::entities::OpenAlertRecordEntity::column<"status">("page").to_expr(), sql::text("message"), service::alert::entities::OpenAlertRecordEntity::column<"message">("page").to_expr(), sql::text("time"), ruvia::db_expr::call("iot_utc_timestamp", { service::alert::entities::OpenAlertRecordEntity::column<"triggered_at">("page").to_expr() }) });
    const auto total = ruvia::db_expr::subquery(counted);
    const std::array<ruvia::db_order_term, 2> alertOrder{ { service::alert::entities::OpenAlertRecordEntity::column<"triggered_at">("page").desc(),
                                                            service::alert::entities::OpenAlertRecordEntity::column<"id">("page").desc() } };
    const auto list = ruvia::db_expr::coalesce({ ruvia::pg_expr::jsonb_agg(item, alertOrder), emptyJsonArray() });
    queryBuilder.select({ { "value0", pageJson(list, total, pagination) } }).from_cte("page");
    co_return (co_await queryBuilder.get_scalar<std::string>()).value_or("[]");
}

} // namespace service::open_access
