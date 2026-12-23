#include "service/modules/open_access/webhook/webhook.service.h"

#include <array>
#include <cstdint>
#include <optional>
#include <set>
#include <utility>

#include <ruvia/db_executor.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>

#include "service/common/database/expression.h"
#include "service/common/http/http.h"
#include "service/common/security/secret_key.h"
#include "service/common/types/uuid.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/modules/open_access/authorization/authorization.internal.h"
#include "service/modules/open_access/catalog/catalog.internal.h"
#include "service/modules/open_access/open_access.error.h"
#include "service/modules/open_access/open_access.tables.entity.h"
#include "service/modules/open_access/query/page.internal.h"
#include "service/modules/system/auth/auth.service.h"
#include "service/modules/system/outbox/outbox.service.h"
#include "service/utils/text.h"

namespace service::open_access {

namespace sql = service::common::database;

namespace {

struct WebhookState final {
    std::string accessKeyId;
    std::string name;
    std::string url;
    std::string status;
    std::int64_t timeout{ 5 };
    bool skipTlsVerify{ false };
    std::string headers;
    std::set<std::string, std::less<>> events;
};

ruvia::task<WebhookState> requireWebhook(service::middleware::RequestContext& c, std::string_view id, std::string_view requiredAction = "write") {
    using Target = entities::OpenDeliveryTargetEntity;
    auto queryBuilder = db(c).repository<Target>().query_builder();
    queryBuilder.select({ { "access_key_id", sql::text(Target::column<"access_key_id">().to_expr()) }, Target::column<"name">().select(), Target::column<"url">().select(), { "status", sql::text(Target::column<"status">().to_expr()) }, Target::column<"timeout_seconds">().select(), Target::column<"skip_tls_verify">().select(), { "headers", sql::text(Target::column<"headers">().to_expr()) }, { "event_types", sql::text(Target::column<"event_types">().to_expr()) } }).where(activeTarget("webhook", id));
    auto row = co_await queryBuilder.get_first();
    if (!row) {
        service::common::fail(kNotFoundErrorCode, "Webhook 不存在", 404);
    }
    WebhookState state;
    state.accessKeyId = std::move(*row).take<"access_key_id">();
    state.name = std::move(*row).take<"name">();
    state.url = std::move(*row).take<"url">();
    state.status = std::move(*row).take<"status">();
    state.timeout = row->get<"timeout_seconds">();
    state.skipTlsVerify = row->get<"skip_tls_verify">();
    state.headers = std::move(*row).take<"headers">();
    state.events = parseStringArray(row->get<"event_types">());
    const auto actor = co_await service::auth::ResourceAcl::loadActor(c, c.userId);
    if (!actor.superadmin &&
        !co_await service::auth::ResourceAcl::hasAccess(c, actor, "open_webhook", id, requiredAction)) {
        (void)co_await KeyAuthorization::requireKey(c, state.accessKeyId, requiredAction);
    }
    co_return state;
}

} // namespace

ruvia::task<std::string> WebhookService::list(service::middleware::RequestContext& c, const WebhookQueryParams& filters) {
    const auto scope = co_await KeyAuthorization::readScope(c, "key", entities::OpenDeliveryTargetEntity::column<"id">("webhook").to_expr());
    ruvia::db_query listed;
    const auto webhookId = entities::OpenDeliveryTargetEntity::column<"id">("webhook").to_expr();
    const auto bindingDevice = entities::OpenAccessKeyDeviceEntity::column<"device_id">("binding").to_expr();
    const auto item = ruvia::pg_expr::jsonb_build_object({ sql::text("id"), sql::text(webhookId), sql::text("accessKeyId"), sql::text(entities::OpenDeliveryTargetEntity::column<"access_key_id">("webhook").to_expr()), sql::text("accessKeyName"), entities::OpenAccessKeyEntity::column<"name">("key").to_expr(), sql::text("name"), entities::OpenDeliveryTargetEntity::column<"name">("webhook").to_expr(), sql::text("url"), entities::OpenDeliveryTargetEntity::column<"url">("webhook").to_expr(), sql::text("status"), entities::OpenDeliveryTargetEntity::column<"status">("webhook").to_expr(), sql::text("timeoutSeconds"), entities::OpenDeliveryTargetEntity::column<"timeout_seconds">("webhook").to_expr(), sql::text("skipTlsVerify"), entities::OpenDeliveryTargetEntity::column<"skip_tls_verify">("webhook").to_expr(), sql::text("headers"), entities::OpenDeliveryTargetEntity::column<"headers">("webhook").to_expr(), sql::text("eventTypes"), entities::OpenDeliveryTargetEntity::column<"event_types">("webhook").to_expr(), sql::text("deviceIds"), ruvia::db_expr::coalesce({ ruvia::pg_expr::filter(ruvia::pg_expr::jsonb_agg(bindingDevice), bindingDevice.is_not_null()), emptyJsonArray() }), sql::text("hasSecret"), entities::OpenDeliveryTargetEntity::column<"secret">("webhook").is_not_null(), sql::text("lastTriggeredAt"), ruvia::db_expr::call("iot_utc_timestamp", { entities::OpenDeliveryTargetEntity::column<"last_triggered_at">("webhook").to_expr() }), sql::text("lastSuccessAt"), ruvia::db_expr::call("iot_utc_timestamp", { entities::OpenDeliveryTargetEntity::column<"last_success_at">("webhook").to_expr() }), sql::text("lastFailureAt"), ruvia::db_expr::call("iot_utc_timestamp", { entities::OpenDeliveryTargetEntity::column<"last_failure_at">("webhook").to_expr() }), sql::text("lastHttpStatus"), entities::OpenDeliveryTargetEntity::column<"last_http_status">("webhook").to_expr(), sql::text("lastError"), entities::OpenDeliveryTargetEntity::column<"last_error">("webhook").to_expr(), sql::text("createdAt"), ruvia::db_expr::call("iot_utc_timestamp", { entities::OpenDeliveryTargetEntity::column<"created_at">("webhook").to_expr() }), sql::text("updatedAt"), ruvia::db_expr::call("iot_utc_timestamp", { entities::OpenDeliveryTargetEntity::column<"updated_at">("webhook").to_expr() }) });
    listed.select({ ruvia::db_expr(item).as("item"), entities::OpenDeliveryTargetEntity::column<"created_at">("webhook").to_expr() })
        .from(entities::OpenDeliveryTargetEntity::table_name(), "webhook")
        .join(ruvia::db_join_type::inner, entities::OpenAccessKeyEntity::table_name(), "key", (entities::OpenAccessKeyEntity::column<"id">("key") == entities::OpenDeliveryTargetEntity::column<"access_key_id">("webhook")) && entities::OpenAccessKeyEntity::column<"deleted_at">("key").is_null())
        .join(ruvia::db_join_type::left, entities::OpenAccessKeyDeviceEntity::table_name(), "binding", entities::OpenAccessKeyDeviceEntity::column<"access_key_id">("binding") == entities::OpenAccessKeyEntity::column<"id">("key"))
        .where(entities::OpenDeliveryTargetEntity::column<"deleted_at">("webhook").is_null())
        .and_where(entities::OpenDeliveryTargetEntity::column<"kind">("webhook") == "webhook")
        .group_by({ webhookId, entities::OpenAccessKeyEntity::column<"id">("key").to_expr() });
    if (scope) {
        listed.and_where(*scope);
    }
    if (const auto& key = filters.get<"accessKeyId">(); key && !key->view().empty()) {
        service::common::requireUuid(kInvalidRequestErrorCode, key->view(), "调用配置 ID 无效");
        listed.and_where(entities::OpenDeliveryTargetEntity::column<"access_key_id">("webhook").to_expr() == sql::uuid(key->view()));
    }
    const std::array<ruvia::db_order_term, 1> webhookOrder{ { entities::OpenDeliveryTargetEntity::column<"created_at">("listed").desc() } };
    auto queryBuilder = db(c).repository<entities::OpenDeliveryTargetEntity>().query_builder("listed");
    queryBuilder.select({ { "item", sql::text(ruvia::db_expr::coalesce({ ruvia::pg_expr::jsonb_agg(ruvia::db_expr::table_column("listed", "item"), webhookOrder), emptyJsonArray() })) } }).with("listed", listed).from_cte("listed");
    co_return (co_await queryBuilder.get_scalar<std::string>()).value_or("[]");
}

ruvia::task<CreatedWebhook> WebhookService::create(service::middleware::RequestContext& c, const CreateWebhookBody& payload) {
    const auto accessKeyId = payload.get<"accessKeyId">().view();
    const auto key = co_await KeyAuthorization::loadKey(c, accessKeyId);
    if (!key.deviceIds.empty()) {
        co_await KeyAuthorization::ensureDevicesAccessible(c, key.deviceIds, false);
    }
    const auto name = service::utils::trim(payload.get<"name">().view());
    const auto url = service::utils::trim(payload.get<"url">().view());
    const auto status = payload.get<"status">().view();
    const auto timeout = payload.get<"timeoutSeconds">();
    const auto skipTlsVerify = payload.get<"skipTlsVerify">();
    auto headerValues = payload.get<"headers">() ? payload.get<"headers">()->clone() : service::common::WebhookHeaders{};
    const auto headers = ruvia::to_json(headerValues);
    const auto events = payload.get<"eventTypes">() ? accessStringSet(*payload.get<"eventTypes">()) : std::set<std::string, std::less<>>{ "device.data.reported" };
    const auto secret = trimAccessText(payload.get<"secret">());
    co_await ensureTargetNameAvailable(c, "webhook", accessKeyId, name, std::nullopt);
    const auto id = service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>());
    auto eventValues = accessStrings(events);
    const auto eventJson = ruvia::to_json(eventValues);
    const auto encryptedSecret = secret && !secret->empty()
        ? service::common::encryptPersistedSecret(service::common::masterSecretKey(c), "open_delivery_target:webhook:secret:" + id, *secret)
        : std::string{};
    co_await db(c).in_transaction([&](ruvia::db_transaction& transaction) -> ruvia::task<void> {
        using Target = entities::OpenDeliveryTargetEntity;
        const std::array<std::string_view, 11> insertColumns{ Target::column_name<"id">(), Target::column_name<"access_key_id">(), Target::column_name<"kind">(), Target::column_name<"name">(), Target::column_name<"url">(), Target::column_name<"status">(), Target::column_name<"timeout_seconds">(), Target::column_name<"skip_tls_verify">(), Target::column_name<"headers">(), Target::column_name<"event_types">(), Target::column_name<"secret">() };
        auto insertBuilder = transaction.repository<Target>().insert_builder();
        ruvia::db_values_builder insertValues(insertColumns);
        insertValues.row({ sql::uuid(id), sql::uuid(accessKeyId), ruvia::db_expr::value("webhook"), ruvia::db_expr::value(name), ruvia::db_expr::value(url), ruvia::db_expr::value(status), ruvia::db_expr::value(timeout), ruvia::db_expr::value(skipTlsVerify), ruvia::db_expr::value(headers).cast(ruvia::db_data_type::jsonb), ruvia::db_expr::value(eventJson).cast(ruvia::db_data_type::jsonb), ruvia::db_expr::null_if(ruvia::db_expr::value(encryptedSecret), ruvia::db_expr::value("")) });
        insertBuilder.insert_from(insertColumns, insertValues.query());
        (void)co_await insertBuilder.execute();
        co_await service::auth::ResourceAcl::grantCreatorManage(
            transaction,
            c.worker_state<service::common::UuidV7State>(),
            c.userId,
            "open_webhook",
            id
        );
        co_await service::system::OutboxService::enqueueConfigEvent(transaction, "webhook", "created", id, service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>()));
    });
    co_await notifyCatalogCommitted(c);
    CreatedWebhook result;
    result.set<"id">(id).set<"accessKeyId">(accessKeyId).set<"name">(name).set<"url">(url).set<"status">(status).set<"timeoutSeconds">(timeout).set<"skipTlsVerify">(skipTlsVerify).set<"headers">(std::move(headerValues)).set<"eventTypes">(std::move(eventValues)).set<"hasSecret">(secret.has_value());
    co_return result;
}

ruvia::task<void> WebhookService::update(service::middleware::RequestContext& c, std::string_view id, const UpdateWebhookBody& payload) {
    service::common::requireUuid(kInvalidRequestErrorCode, id, "Webhook ID 无效");
    auto existing = co_await requireWebhook(c, id);
    const auto accessKeyId = trimAccessText(payload.get<"accessKeyId">()).value_or(existing.accessKeyId);
    if (accessKeyId != existing.accessKeyId) {
        const auto key = co_await KeyAuthorization::loadKey(c, accessKeyId);
        if (!key.deviceIds.empty()) {
            co_await KeyAuthorization::ensureDevicesAccessible(c, key.deviceIds, false);
        }
    }
    const auto name = trimAccessText(payload.get<"name">()).value_or(existing.name);
    const auto url = trimAccessText(payload.get<"url">()).value_or(existing.url);
    const auto status = trimAccessText(payload.get<"status">()).value_or(existing.status);
    const auto timeout = payload.get<"timeoutSeconds">().value_or(existing.timeout);
    const auto skipTlsVerify = payload.get<"skipTlsVerify">().value_or(existing.skipTlsVerify);
    const auto headers = payload.get<"headers">() ? ruvia::to_json(*payload.get<"headers">()) : std::move(existing.headers);
    const auto events = payload.get<"eventTypes">() ? accessStringSet(*payload.get<"eventTypes">()) : std::move(existing.events);
    const bool secretProvided = payload.is_present<"secret">();
    const auto secret = trimAccessText(payload.get<"secret">());
    co_await ensureTargetNameAvailable(c, "webhook", accessKeyId, name, id);
    const auto eventJson = ruvia::to_json(accessStrings(events));
    const auto encryptedSecret = secret
        ? service::common::encryptPersistedSecret(service::common::masterSecretKey(c), "open_delivery_target:webhook:secret:" + std::string(id), *secret)
        : std::string{};
    co_await db(c).in_transaction([&](ruvia::db_transaction& transaction) -> ruvia::task<void> {
        auto updateBuilder = transaction.repository<entities::OpenDeliveryTargetEntity>().update_builder();
        updateBuilder.set(entities::OpenDeliveryTargetEntity::column<"access_key_id">().set(sql::uuid(accessKeyId)))
            .set(entities::OpenDeliveryTargetEntity::column<"name">().set(name))
            .set(entities::OpenDeliveryTargetEntity::column<"url">().set(url))
            .set(entities::OpenDeliveryTargetEntity::column<"status">().set(status))
            .set(entities::OpenDeliveryTargetEntity::column<"timeout_seconds">().set(timeout))
            .set(entities::OpenDeliveryTargetEntity::column<"skip_tls_verify">().set(skipTlsVerify))
            .set(entities::OpenDeliveryTargetEntity::column<"headers">().set(ruvia::db_expr::value(headers).cast(ruvia::db_data_type::jsonb)))
            .set(entities::OpenDeliveryTargetEntity::column<"event_types">().set(ruvia::db_expr::value(eventJson).cast(ruvia::db_data_type::jsonb)))
            .set(entities::OpenDeliveryTargetEntity::column<"updated_at">().set_now())
            .where(activeTarget("webhook", id) && (entities::OpenDeliveryTargetEntity::column<"access_key_id">().to_expr() == sql::uuid(existing.accessKeyId)));
        if (secretProvided) {
            updateBuilder.set(entities::OpenDeliveryTargetEntity::column<"secret">().set_null_if_empty(encryptedSecret));
        }
        if ((co_await updateBuilder.execute()).affected_rows() == 0) {
            service::common::fail(kNotFoundErrorCode, "Webhook 不存在", 404);
        }
        co_await service::system::OutboxService::enqueueConfigEvent(transaction, "webhook", "updated", id, service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>()));
    });
    co_await notifyCatalogCommitted(c);
}

ruvia::task<void> WebhookService::remove(service::middleware::RequestContext& c, std::string_view id) {
    service::common::requireUuid(kInvalidRequestErrorCode, id, "Webhook ID 无效");
    const auto existing = co_await requireWebhook(c, id, "manage");
    co_await removeTarget(c, "webhook", id, existing.accessKeyId);
}

} // namespace service::open_access
