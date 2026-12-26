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

#include "service/common/access/realtime.types.h"
#include "service/common/collector/collector.port.h"
#include "service/common/database/expression.h"
#include "service/common/http/http.h"
#include "service/common/telemetry/latest.message.h"
#include "service/common/telemetry/telemetry.message.h"
#include "service/common/telemetry/telemetry.port.h"
#include "service/common/types/timestamp.h"
#include "service/entities/alert.entity.h"
#include "service/entities/device.entity.h"
#include "service/entities/open_access.entity.h"
#include "service/modules/open_access/open_access.error.h"
#include "service/modules/open_access/query/page.internal.h"
#include "service/utils/text.h"

namespace service::open_access {

namespace sql = service::common::database;

service::common::Result<std::string_view> ExternalQueryService::parameter(const ruvia::context_request& request, std::string_view name) {
    const auto field = request.unique_query(name);
    if (field.status_ == ruvia::unique_lookup_status::repeated) {
        return service::common::err(kInvalidRequestErrorCode, "查询参数不能重复", 400);
    }
    return field.value_;
}

ruvia::task<service::common::Result<std::string>> ExternalQueryService::devices(service::middleware::RequestContext& c, const AccessSession& session) {
    const auto& request = c.connection().request();
    const auto pagination = service::common::tryPage(request);
    if (!pagination) {
        co_return service::common::err(pagination.error());
    }
    const auto keywordParam = parameter(request, "keyword");
    if (!keywordParam) {
        co_return service::common::err(keywordParam.error());
    }
    const auto keyword = service::utils::trim(*keywordParam);
    ruvia::db_query visible;
    const auto deviceId = service::entities::DeviceEntity::column<"id">("device").to_expr();
    const auto code = ruvia::pg_expr::json_get_text(service::entities::DeviceEntity::column<"protocol_params">("device").to_expr(), "device_code");
    const auto name = service::entities::DeviceEntity::column<"name">("device").to_expr();
    visible.select({ deviceId, name, code.as("code") })
        .from(service::entities::DeviceEntity::table_name(), "device")
        .join(ruvia::db_join_type::inner, service::entities::OpenAccessKeyDeviceEntity::table_name(), "binding", service::entities::OpenAccessKeyDeviceEntity::column<"device_id">("binding").to_expr() == deviceId)
        .where(service::entities::OpenAccessKeyDeviceEntity::column<"access_key_id">("binding").to_expr() == sql::uuid(session.id) && service::entities::DeviceEntity::column<"deleted_at">("device").is_null());
    if (!keyword.empty()) {
        const auto pattern = "%" + std::string(keyword) + "%";
        visible.and_where(ruvia::pg_expr::ilike(sql::text(deviceId), pattern) || ruvia::pg_expr::ilike(name, pattern) || ruvia::pg_expr::ilike(ruvia::db_expr::coalesce({ code, sql::text("") }), pattern));
    }
    ruvia::db_query counted;
    counted.select(ruvia::db_expr::count().as("total")).from("visible");
    ruvia::db_query page;
    page.select(ruvia::db_selection::star("visible"))
        .from("visible")
        .order_by(service::entities::DeviceEntity::column<"name">("visible").to_expr())
        .add_order_by(service::entities::DeviceEntity::column<"id">("visible").to_expr())
        .limit(static_cast<std::uint64_t>(pagination->pageSize))
        .offset(static_cast<std::uint64_t>(pagination->offset));
    auto queryBuilder = db(c).repository<service::entities::DeviceEntity>().query_builder("counted");
    queryBuilder.with("visible", visible).with("counted", counted).with("page", page);
    const auto item = ruvia::pg_expr::jsonb_build_object({ sql::text("id"), sql::text(service::entities::DeviceEntity::column<"id">("page").to_expr()), sql::text("code"), ruvia::db_expr::table_column("page", "code"), sql::text("name"), service::entities::DeviceEntity::column<"name">("page").to_expr() });
    const std::array<ruvia::db_order_term, 2> deviceListOrder{ { service::entities::DeviceEntity::column<"name">("page").asc(),
                                                                 service::entities::DeviceEntity::column<"id">("page").asc() } };
    const auto list = ruvia::db_expr::coalesce({ ruvia::pg_expr::jsonb_agg(item, deviceListOrder), emptyJsonArray() });
    queryBuilder.select({ pageJson(list, *pagination) }).from_cte("counted");
    co_return (co_await queryBuilder.get_scalar<std::string>()).value_or("[]");
}

ruvia::task<service::common::Result<ruvia::json_value>> ExternalQueryService::realtime(service::middleware::RequestContext& c, const AccessSession& session, std::string_view deviceId) {
    if (auto valid = service::common::checkUuid(kInvalidRequestErrorCode, deviceId, "设备 ID 无效"); !valid) {
        co_return service::common::err(std::move(valid.error()));
    }
    if (!session.allowsDevice(deviceId)) {
        co_return service::common::err(kForbiddenErrorCode, "AccessKey 无权访问该设备", 403);
    }
    const auto& collectorPort = c.worker_state<common::CollectorPort>();
    if (!collectorPort) {
        co_return service::common::err(service::common::kServiceUnavailableErrorCode, "Collector port is not registered", 503);
    }
    const auto device = collectorPort.realtimeDevice(deviceId);
    if (!device) {
        co_return service::common::err(kNotFoundErrorCode, "设备不存在", 404);
    }
    service::message::access::RealtimeData data;
    data.set<"device">(service::message::access::deviceReference(deviceId, device->code, device->name));
    auto& points = data.ensure<"points">();
    // 只暴露已发布的 UP 目录；条件单位必须随本次读数一起返回，包括失效时的空单位。
    const std::string_view ids[]{ device->id };
    const auto& telemetryPort = c.worker_state<common::TelemetryPort>();
    if (!telemetryPort) {
        co_return service::common::err(service::common::kServiceUnavailableErrorCode, "Telemetry port is not registered", 503);
    }
    const auto snapshots = co_await telemetryPort.readLive(common::connectionContext(c), ids);
    const auto& live = snapshots.front();
    if (!live) {
        co_return common::err(kNotFoundErrorCode, "设备不存在", 404);
    }
    points.reserve(device->points.size());
    for (const auto& point : device->points) {
        const auto* current = live->find(point.id);
        auto& item = points.emplace_back();
        item.set<"id">(point.id).set<"name">(point.name);
        if (current && current->conditionalUnit && current->reading) {
            item.set<"unit">(current->unit());
        } else {
            item.set<"unit">(point.unit);
        }
        if (!current || !current->reading) {
            item.set_null<"value">().set_null<"time">();
            continue;
        }
        item.set<"time">(common::utcTimestampFromMilliseconds(current->reading.frame->at));
        item.set<"value">(message::telemetry::latestPointValue(*current));
    }
    co_return ruvia::json_value::from(data);
}

ruvia::task<service::common::Result<std::string>> ExternalQueryService::alerts(service::middleware::RequestContext& c, const AccessSession& session) {
    const auto& request = c.connection().request();
    const auto pagination = service::common::tryPage(request);
    if (!pagination) {
        co_return service::common::err(pagination.error());
    }
    const auto deviceFilterParam = parameter(request, "deviceId");
    if (!deviceFilterParam) {
        co_return service::common::err(deviceFilterParam.error());
    }
    const auto deviceFilter = *deviceFilterParam;
    if (!deviceFilter.empty()) {
        if (auto valid = service::common::checkUuid(kInvalidRequestErrorCode, deviceFilter, "设备 ID 无效"); !valid) {
            co_return service::common::err(std::move(valid.error()));
        }
        if (!session.allowsDevice(deviceFilter)) {
            co_return service::common::err(kForbiddenErrorCode, "AccessKey 无权访问该设备", 403);
        }
    }
    const auto statusParam = parameter(request, "status");
    if (!statusParam) {
        co_return service::common::err(statusParam.error());
    }
    const auto severityParam = parameter(request, "severity");
    if (!severityParam) {
        co_return service::common::err(severityParam.error());
    }
    const auto status = *statusParam;
    const auto severity = *severityParam;
    const auto applyFilters = [&](ruvia::db_query& query, std::string_view recordAlias, std::string_view bindingAlias) {
        auto predicate = ruvia::db_expr::table_column(bindingAlias, service::entities::OpenAccessKeyDeviceEntity::column_name<"access_key_id">()) == sql::uuid(session.id);
        if (!deviceFilter.empty()) {
            predicate.and_where(ruvia::db_expr::table_column(recordAlias, service::entities::AlertRecordEntity::column_name<"device_id">()) == sql::uuid(deviceFilter));
        }
        if (!status.empty()) {
            predicate.and_where(ruvia::db_expr::table_column(recordAlias, service::entities::AlertRecordEntity::column_name<"status">()) == status);
        }
        if (!severity.empty()) {
            predicate.and_where(ruvia::db_expr::table_column(recordAlias, service::entities::AlertRecordEntity::column_name<"severity">()) == severity);
        }
        query.where(predicate);
    };
    ruvia::db_query counted;
    counted.select(ruvia::db_expr::count().as("total"))
        .from(service::entities::AlertRecordEntity::table_name(), "record")
        .join_using(ruvia::db_join_type::inner, service::entities::OpenAccessKeyDeviceEntity::table_name(), "binding", { service::entities::OpenAccessKeyDeviceEntity::column_name<"device_id">() });
    applyFilters(counted, "record", "binding");
    ruvia::db_query pageRows;
    pageRows.select(ruvia::db_selection::star("record"))
        .from(service::entities::AlertRecordEntity::table_name(), "record")
        .join_using(ruvia::db_join_type::inner, service::entities::OpenAccessKeyDeviceEntity::table_name(), "binding", { service::entities::OpenAccessKeyDeviceEntity::column_name<"device_id">() });
    applyFilters(pageRows, "record", "binding");
    pageRows.order_by(service::entities::AlertRecordEntity::column<"triggered_at">("record").to_expr(), ruvia::order_direction::desc)
        .add_order_by(service::entities::AlertRecordEntity::column<"id">("record").to_expr(), ruvia::order_direction::desc)
        .limit(static_cast<std::uint64_t>(pagination->pageSize))
        .offset(static_cast<std::uint64_t>(pagination->offset));
    ruvia::db_query page;
    page.select({ ruvia::db_selection::star("page_rows"), service::entities::DeviceEntity::column<"name">("device").as("device_name"), ruvia::pg_expr::json_get_text(service::entities::DeviceEntity::column<"protocol_params">("device").to_expr(), "device_code").as("device_code") })
        .from("page_rows")
        .join(ruvia::db_join_type::inner, service::entities::DeviceEntity::table_name(), "device", service::entities::DeviceEntity::column<"id">("device") == service::entities::AlertRecordEntity::column<"device_id">("page_rows"));
    auto queryBuilder = db(c).repository<service::entities::AlertRecordEntity>().query_builder("counted");
    queryBuilder.with("counted", counted).with("page_rows", pageRows).with("page", page);
    const auto item = ruvia::pg_expr::jsonb_build_object({ sql::text("id"), sql::text(service::entities::AlertRecordEntity::column<"id">("page").to_expr()), sql::text("device"), ruvia::pg_expr::jsonb_build_object({ sql::text("id"), sql::text(service::entities::AlertRecordEntity::column<"device_id">("page").to_expr()), sql::text("code"), ruvia::db_expr::table_column("page", "device_code"), sql::text("name"), ruvia::db_expr::table_column("page", "device_name") }), sql::text("ruleId"), sql::text(service::entities::AlertRecordEntity::column<"rule_id">("page").to_expr()), sql::text("severity"), service::entities::AlertRecordEntity::column<"severity">("page").to_expr(), sql::text("status"), service::entities::AlertRecordEntity::column<"status">("page").to_expr(), sql::text("message"), service::entities::AlertRecordEntity::column<"message">("page").to_expr(), sql::text("time"), ruvia::db_expr::call("iot_utc_timestamp", { service::entities::AlertRecordEntity::column<"triggered_at">("page").to_expr() }) });
    const std::array<ruvia::db_order_term, 2> alertOrder{ { service::entities::AlertRecordEntity::column<"triggered_at">("page").desc(),
                                                            service::entities::AlertRecordEntity::column<"id">("page").desc() } };
    const auto list = ruvia::db_expr::coalesce({ ruvia::pg_expr::jsonb_agg(item, alertOrder), emptyJsonArray() });
    queryBuilder.select({ pageJson(list, *pagination) }).from_cte("counted");
    co_return (co_await queryBuilder.get_scalar<std::string>()).value_or("[]");
}

} // namespace service::open_access
