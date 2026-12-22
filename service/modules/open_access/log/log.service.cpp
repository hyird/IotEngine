#include "service/modules/open_access/log/log.service.h"

#include <array>
#include <exception>
#include <limits>
#include <optional>

#include <ruvia/db_executor.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>

#include "service/common/access/access.port.h"
#include "service/common/database/expression.h"
#include "service/common/http/http.h"
#include "service/modules/open_access/authorization/authorization.internal.h"
#include "service/modules/open_access/catalog/catalog.internal.h"
#include "service/modules/open_access/open_access.error.h"
#include "service/modules/open_access/open_access.tables.entity.h"
#include "service/modules/open_access/query/page.internal.h"
#include "service/utils/log.h"

namespace service::open_access {

namespace sql = service::common::database;

ruvia::task<std::string> AccessLogService::list(service::middleware::RequestContext& c, const AccessLogParams& filters) {
    const auto scope = co_await KeyAuthorization::readScope(c, "owner_key", entities::OpenAccessLogEntity::column<"webhook_id">("log").to_expr());
    const auto pageNumber = filters.get<"page">();
    const auto pageSize = filters.get<"pageSize">();
    if (pageNumber - 1 > (std::numeric_limits<std::int64_t>::max)() / pageSize) {
        service::common::fail(kInvalidRequestErrorCode, "分页超出允许范围", 400);
    }
    const service::common::Page pagination{ pageNumber, pageSize, (pageNumber - 1) * pageSize };
    ruvia::db_predicate predicate;
    const auto addUuid = [&](const std::optional<ruvia::model_string>& value, std::string_view column) {
        if (const auto id = trimAccessText(value)) {
            predicate.and_where(ruvia::db_expr::table_column("log", column) == sql::uuid(*id));
        }
    };
    const auto addText = [&](const std::optional<ruvia::model_string>& value, std::string_view column) {
        if (const auto text = trimAccessText(value)) {
            predicate.and_where(ruvia::db_expr::table_column("log", column) == *text);
        }
    };
    addUuid(filters.get<"accessKeyId">(), "access_key_id");
    addUuid(filters.get<"webhookId">(), "webhook_id");
    addUuid(filters.get<"mqttId">(), "mqtt_id");
    addUuid(filters.get<"deviceId">(), "device_id");
    addText(filters.get<"direction">(), "direction");
    addText(filters.get<"action">(), "action");
    addText(filters.get<"status">(), "status");
    addText(filters.get<"eventType">(), "event_type");
    if (scope) {
        predicate.and_where(*scope);
    }
    const auto applyFilters = [&](ruvia::db_query& query) {
        query.from(entities::OpenAccessLogEntity::table_name(), "log");
        if (scope) {
            query.join(ruvia::db_join_type::left, entities::OpenAccessKeyEntity::table_name(), "owner_key", entities::OpenAccessKeyEntity::column<"id">("owner_key") == entities::OpenAccessLogEntity::column<"access_key_id">("log"));
        }
        if (!predicate.empty()) {
            query.where(predicate);
        }
    };
    ruvia::db_query counted;
    counted.select(ruvia::db_expr::count());
    applyFilters(counted);
    ruvia::db_query pageRows;
    pageRows.select(ruvia::db_selection::star("log"));
    applyFilters(pageRows);
    pageRows.order_by(entities::OpenAccessLogEntity::column<"created_at">("log").to_expr(), ruvia::order_direction::desc)
        .add_order_by(entities::OpenAccessLogEntity::column<"id">("log").to_expr(), ruvia::order_direction::desc)
        .limit(static_cast<std::uint64_t>(pagination.pageSize))
        .offset(static_cast<std::uint64_t>(pagination.offset));
    ruvia::db_query page;
    page.select({ ruvia::db_selection::star("page_rows"), entities::OpenAccessKeyEntity::column<"name">("key").as("access_key_name"), entities::OpenWebhookEntity::column<"name">("webhook").as("webhook_name"), entities::OpenMqttEntity::column<"name">("mqtt").as("mqtt_name") })
        .from(pageRows, "page_rows")
        .join(ruvia::db_join_type::left, entities::OpenAccessKeyEntity::table_name(), "key", entities::OpenAccessKeyEntity::column<"id">("key") == entities::OpenAccessLogEntity::column<"access_key_id">("page_rows"))
        .join(ruvia::db_join_type::left, entities::OpenWebhookEntity::table_name(), "webhook", entities::OpenWebhookEntity::column<"id">("webhook") == entities::OpenAccessLogEntity::column<"webhook_id">("page_rows"))
        .join(ruvia::db_join_type::left, entities::OpenMqttEntity::table_name(), "mqtt", entities::OpenMqttEntity::column<"id">("mqtt") == entities::OpenAccessLogEntity::column<"mqtt_id">("page_rows"));
    auto queryBuilder = db(c).repository<entities::OpenAccessLogEntity>().query_builder("page");
    queryBuilder.with("counted", counted).with("page_rows", pageRows).with("page", page);
    const auto total = ruvia::db_expr::subquery(counted);
    const auto item = ruvia::pg_expr::jsonb_build_object({ sql::text("id"), sql::text(entities::OpenAccessLogEntity::column<"id">("page").to_expr()), sql::text("accessKeyId"), sql::text(entities::OpenAccessLogEntity::column<"access_key_id">("page").to_expr()), sql::text("accessKeyName"), ruvia::db_expr::table_column("page", "access_key_name"), sql::text("webhookId"), sql::text(entities::OpenAccessLogEntity::column<"webhook_id">("page").to_expr()), sql::text("webhookName"), ruvia::db_expr::table_column("page", "webhook_name"), sql::text("mqttId"), sql::text(entities::OpenAccessLogEntity::column<"mqtt_id">("page").to_expr()), sql::text("mqttName"), ruvia::db_expr::table_column("page", "mqtt_name"), sql::text("direction"), entities::OpenAccessLogEntity::column<"direction">("page").to_expr(), sql::text("action"), entities::OpenAccessLogEntity::column<"action">("page").to_expr(), sql::text("eventType"), entities::OpenAccessLogEntity::column<"event_type">("page").to_expr(), sql::text("status"), entities::OpenAccessLogEntity::column<"status">("page").to_expr(), sql::text("httpMethod"), entities::OpenAccessLogEntity::column<"http_method">("page").to_expr(), sql::text("target"), entities::OpenAccessLogEntity::column<"target">("page").to_expr(), sql::text("requestIp"), entities::OpenAccessLogEntity::column<"request_ip">("page").to_expr(), sql::text("httpStatus"), entities::OpenAccessLogEntity::column<"http_status">("page").to_expr(), sql::text("deviceId"), sql::text(entities::OpenAccessLogEntity::column<"device_id">("page").to_expr()), sql::text("deviceCode"), entities::OpenAccessLogEntity::column<"device_code">("page").to_expr(), sql::text("message"), entities::OpenAccessLogEntity::column<"message">("page").to_expr(), sql::text("requestPayload"), entities::OpenAccessLogEntity::column<"request_payload">("page").to_expr(), sql::text("responsePayload"), entities::OpenAccessLogEntity::column<"response_payload">("page").to_expr(), sql::text("createdAt"), ruvia::db_expr::call("iot_utc_timestamp", { entities::OpenAccessLogEntity::column<"created_at">("page").to_expr() }) });
    const std::array<ruvia::db_order_term, 2> logOrder{ { entities::OpenAccessLogEntity::column<"created_at">("page").desc(),
                                                          entities::OpenAccessLogEntity::column<"id">("page").desc() } };
    const auto list = ruvia::db_expr::coalesce({ ruvia::pg_expr::jsonb_agg(item, logOrder), emptyJsonArray() });
    queryBuilder.select({ { "value0", pageJson(list, total, pagination) } }).from_cte("page");
    co_return (co_await queryBuilder.get_scalar<std::string>()).value_or("[]");
}

ruvia::task<void> AccessLogService::audit(
    ruvia::context& c,
    std::string_view action,
    const AccessSession& session,
    std::string_view deviceId,
    std::string_view responsePayload
) {
    try {
        service::message::access::AuditRequest payload;
        payload.set<"action">(action)
            .set<"accessKeyId">(session.id)
            .set<"method">(c.request().method())
            .set<"target">(c.request().path())
            .set<"requestIp">(service::common::clientIp(c))
            .set<"httpStatus">(200)
            .set<"deviceId">(deviceId);
        payload.set<"requestPayload">(ruvia::json_value::parse("{}").value());
        payload.set<"responsePayload">(ruvia::json_value::parse(responsePayload).value());
        co_await service::common::requirePort<service::common::AccessControlPort>(c, "Access control port is not registered")
            .audit(c, payload);
    } catch (const std::exception& error) {
        // Open-access audit is best effort.
        LOG_WARN << "open access audit failed: " << error.what();
    }
}

} // namespace service::open_access
