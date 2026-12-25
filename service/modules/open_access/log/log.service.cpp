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
#include "service/entities/open_access.entity.h"
#include "service/infra/logging/log.h"
#include "service/modules/open_access/authorization/authorization.internal.h"
#include "service/modules/open_access/catalog/catalog.internal.h"
#include "service/modules/open_access/open_access.error.h"
#include "service/modules/open_access/query/page.internal.h"

namespace service::open_access {

namespace sql = service::common::database;

ruvia::task<service::common::Result<std::string>> AccessLogService::list(service::middleware::RequestContext& c, const AccessLogParams& filters) {
    using Log = service::entities::OpenAccessLogEntity;
    using Target = service::entities::OpenDeliveryTargetEntity;
    const auto webhookId = ruvia::db_expr::case_when(
        { { Log::column<"action">("log") == "webhook", Log::column<"target_id">("log").to_expr() } },
        ruvia::db_expr::null()
    );
    const auto scopeResult = co_await KeyAuthorization::readScope(c, "owner_key", webhookId);
    if (!scopeResult) {
        co_return service::common::err(scopeResult.error());
    }
    const auto& scope = *scopeResult;
    const auto pageNumber = filters.get<"page">();
    const auto pageSize = filters.get<"pageSize">();
    if (pageNumber - 1 > (std::numeric_limits<std::int64_t>::max)() / pageSize) {
        co_return service::common::err(kInvalidRequestErrorCode, "分页超出允许范围", 400);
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
    const auto addTarget = [&](const std::optional<ruvia::model_string>& value, std::string_view kind) {
        if (value) {
            predicate.and_where(Log::column<"action">("log") == kind);
            predicate.and_where(Log::column<"target_id">("log").to_expr() == sql::uuid(value->view()));
        }
    };
    addUuid(filters.get<"accessKeyId">(), "access_key_id");
    addTarget(filters.get<"webhookId">(), "webhook");
    addTarget(filters.get<"mqttId">(), "mqtt");
    addUuid(filters.get<"deviceId">(), "device_id");
    addText(filters.get<"direction">(), "direction");
    addText(filters.get<"action">(), "action");
    addText(filters.get<"status">(), "status");
    addText(filters.get<"eventType">(), "event_type");
    if (scope) {
        predicate.and_where(*scope);
    }
    const auto applyFilters = [&](ruvia::db_query& query) {
        query.from(service::entities::OpenAccessLogEntity::table_name(), "log");
        if (scope) {
            query.join(ruvia::db_join_type::left, service::entities::OpenAccessKeyEntity::table_name(), "owner_key", service::entities::OpenAccessKeyEntity::column<"id">("owner_key") == service::entities::OpenAccessLogEntity::column<"access_key_id">("log"));
        }
        if (!predicate.empty()) {
            query.where(predicate);
        }
    };
    ruvia::db_query counted;
    counted.select(ruvia::db_expr::count().as("total"));
    applyFilters(counted);
    ruvia::db_query pageRows;
    pageRows.select(ruvia::db_selection::star("log"));
    applyFilters(pageRows);
    pageRows.order_by(service::entities::OpenAccessLogEntity::column<"created_at">("log").to_expr(), ruvia::order_direction::desc)
        .add_order_by(service::entities::OpenAccessLogEntity::column<"id">("log").to_expr(), ruvia::order_direction::desc)
        .limit(static_cast<std::uint64_t>(pagination.pageSize))
        .offset(static_cast<std::uint64_t>(pagination.offset));
    ruvia::db_query page;
    page.select({ ruvia::db_selection::star("page_rows"), service::entities::OpenAccessKeyEntity::column<"name">("key").as("access_key_name"), Target::column<"name">("target").as("target_name") })
        .from("page_rows")
        .join(ruvia::db_join_type::left, service::entities::OpenAccessKeyEntity::table_name(), "key", service::entities::OpenAccessKeyEntity::column<"id">("key") == Log::column<"access_key_id">("page_rows"))
        .join(ruvia::db_join_type::left, Target::table_name(), "target", (Target::column<"id">("target") == Log::column<"target_id">("page_rows")) && (Target::column<"access_key_id">("target") == Log::column<"access_key_id">("page_rows")));
    auto queryBuilder = db(c).repository<service::entities::OpenAccessLogEntity>().query_builder("counted");
    queryBuilder.with("counted", counted).with("page_rows", pageRows).with("page", page);
    const auto targetField = [](std::string_view kind, std::string_view column) {
        return ruvia::db_expr::case_when(
            { { Log::column<"action">("page") == kind, ruvia::db_expr::table_column("page", column) } },
            ruvia::db_expr::null()
        );
    };
    const auto item = ruvia::pg_expr::jsonb_build_object({ sql::text("id"), sql::text(Log::column<"id">("page").to_expr()), sql::text("accessKeyId"), sql::text(Log::column<"access_key_id">("page").to_expr()), sql::text("accessKeyName"), ruvia::db_expr::table_column("page", "access_key_name"), sql::text("webhookId"), targetField("webhook", "target_id"), sql::text("webhookName"), targetField("webhook", "target_name"), sql::text("mqttId"), targetField("mqtt", "target_id"), sql::text("mqttName"), targetField("mqtt", "target_name"), sql::text("direction"), Log::column<"direction">("page").to_expr(), sql::text("action"), Log::column<"action">("page").to_expr(), sql::text("eventType"), Log::column<"event_type">("page").to_expr(), sql::text("status"), Log::column<"status">("page").to_expr(), sql::text("httpMethod"), Log::column<"http_method">("page").to_expr(), sql::text("target"), Log::column<"target">("page").to_expr(), sql::text("requestIp"), Log::column<"request_ip">("page").to_expr(), sql::text("httpStatus"), Log::column<"http_status">("page").to_expr(), sql::text("deviceId"), sql::text(Log::column<"device_id">("page").to_expr()), sql::text("deviceCode"), Log::column<"device_code">("page").to_expr(), sql::text("message"), Log::column<"message">("page").to_expr(), sql::text("requestPayload"), Log::column<"request_payload">("page").to_expr(), sql::text("responsePayload"), Log::column<"response_payload">("page").to_expr(), sql::text("createdAt"), ruvia::db_expr::call("iot_utc_timestamp", { Log::column<"created_at">("page").to_expr() }) });
    const std::array<ruvia::db_order_term, 2> logOrder{ { service::entities::OpenAccessLogEntity::column<"created_at">("page").desc(),
                                                          service::entities::OpenAccessLogEntity::column<"id">("page").desc() } };
    const auto list = ruvia::db_expr::coalesce({ ruvia::pg_expr::jsonb_agg(item, logOrder), emptyJsonArray() });
    queryBuilder.select({ pageJson(list, pagination) }).from_cte("counted");
    co_return (co_await queryBuilder.get_scalar<std::string>()).value_or("[]");
}

ruvia::task<void> AccessLogService::audit(
    service::middleware::RequestContext& c,
    std::string_view action,
    const AccessSession& session,
    std::string_view deviceId,
    std::string_view responsePayload
) {
    try {
        auto& connection = service::common::connectionContext(c);
        const auto ip = service::common::clientIp(connection);
        const service::message::access::AuditRequest payload{
            .action = action,
            .accessKeyId = session.id,
            .method = connection.request().method(),
            .target = connection.request().path(),
            .requestIp = ip,
            .deviceId = deviceId,
            .responsePayload = responsePayload,
        };
        const auto& accessControl = c.worker_state<service::common::AccessControlPort>();
        if (!accessControl) {
            LOG_WARN << "open access audit failed: Access control port is not registered";
            co_return;
        }
        co_await accessControl.audit(connection, payload);
    } catch (const std::exception& error) {
        // Open-access audit is best effort.
        LOG_WARN << "open access audit failed: " << error.what();
    }
}

} // namespace service::open_access
