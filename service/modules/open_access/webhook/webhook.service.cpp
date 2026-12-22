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
#include "service/utils/json.h"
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
    std::string headers{ "{}" };
    std::set<std::string, std::less<>> events;
    std::optional<std::string> secret;
    std::optional<std::string> storedSecret;
};

ruvia::task<void> ensureWebhookNameAvailable(service::middleware::RequestContext& c, std::string_view accessKeyId, std::string_view name, std::optional<std::string_view> except) {
    auto predicate = (entities::OpenWebhookEntity::column<"access_key_id">().to_expr() == sql::uuid(accessKeyId)) && (entities::OpenWebhookEntity::column<"name">().to_expr() == name) && entities::OpenWebhookEntity::column<"deleted_at">().is_null();
    if (except) {
        predicate.and_where(entities::OpenWebhookEntity::column<"id">().to_expr() != sql::uuid(*except));
    }
    auto queryBuilder = db(c).repository<entities::OpenWebhookEntity>().query_builder();
    queryBuilder.where(predicate);
    if (co_await queryBuilder.get_exists()) {
        service::common::fail(kConflictErrorCode, "同一调用配置下的 Webhook 名称已存在", 409);
    }
}

ruvia::task<WebhookState> requireWebhook(service::middleware::RequestContext& c, std::string_view id, std::string_view requiredAction = "write") {
    auto queryBuilder = db(c).repository<entities::OpenWebhookEntity>().query_builder();
    queryBuilder.select({ { "access_key_id", sql::text(entities::OpenWebhookEntity::column<"access_key_id">().to_expr()) }, entities::OpenWebhookEntity::column<"name">().select(), entities::OpenWebhookEntity::column<"url">().select(), { "status", sql::text(entities::OpenWebhookEntity::column<"status">().to_expr()) }, entities::OpenWebhookEntity::column<"timeout_seconds">().select(), entities::OpenWebhookEntity::column<"skip_tls_verify">().select(), { "headers", sql::text(entities::OpenWebhookEntity::column<"headers">().to_expr()) }, { "event_types", sql::text(entities::OpenWebhookEntity::column<"event_types">().to_expr()) }, entities::OpenWebhookEntity::column<"secret">().select() }).where((entities::OpenWebhookEntity::column<"id">().to_expr() == sql::uuid(id)) && entities::OpenWebhookEntity::column<"deleted_at">().is_null());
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
    if (row->has_value<"secret">() && !row->get<"secret">().empty()) {
        state.storedSecret = std::move(*row).take<"secret">();
        state.secret = service::common::decryptPersistedSecret(
            service::common::masterSecretKey(c),
            "open_webhook:secret:" + std::string(id),
            *state.storedSecret
        );
    }
    const auto actor = co_await service::auth::ResourceAcl::loadActor(c, c.userId);
    if (!actor.superadmin &&
        !co_await service::auth::ResourceAcl::hasAccess(c, actor, "open_webhook", id, requiredAction)) {
        (void)co_await KeyAuthorization::requireKey(c, state.accessKeyId, requiredAction);
    }
    co_return state;
}

} // namespace

ruvia::task<std::string> WebhookService::list(service::middleware::RequestContext& c, const WebhookQueryParams& filters) {
    const auto scope = co_await KeyAuthorization::readScope(c, "key", entities::OpenWebhookEntity::column<"id">("webhook").to_expr());
    ruvia::db_query listed;
    const auto webhookId = entities::OpenWebhookEntity::column<"id">("webhook").to_expr();
    const auto bindingDevice = entities::OpenAccessKeyDeviceEntity::column<"device_id">("binding").to_expr();
    const auto item = ruvia::pg_expr::jsonb_build_object({ sql::text("id"), sql::text(webhookId), sql::text("accessKeyId"), sql::text(entities::OpenWebhookEntity::column<"access_key_id">("webhook").to_expr()), sql::text("accessKeyName"), entities::OpenAccessKeyEntity::column<"name">("key").to_expr(), sql::text("name"), entities::OpenWebhookEntity::column<"name">("webhook").to_expr(), sql::text("url"), entities::OpenWebhookEntity::column<"url">("webhook").to_expr(), sql::text("status"), entities::OpenWebhookEntity::column<"status">("webhook").to_expr(), sql::text("timeoutSeconds"), entities::OpenWebhookEntity::column<"timeout_seconds">("webhook").to_expr(), sql::text("skipTlsVerify"), entities::OpenWebhookEntity::column<"skip_tls_verify">("webhook").to_expr(), sql::text("headers"), entities::OpenWebhookEntity::column<"headers">("webhook").to_expr(), sql::text("eventTypes"), entities::OpenWebhookEntity::column<"event_types">("webhook").to_expr(), sql::text("deviceIds"), ruvia::db_expr::coalesce({ ruvia::pg_expr::filter(ruvia::pg_expr::jsonb_agg(bindingDevice), bindingDevice.is_not_null()), emptyJsonArray() }), sql::text("hasSecret"), entities::OpenWebhookEntity::column<"secret">("webhook").is_not_null(), sql::text("lastTriggeredAt"), ruvia::db_expr::call("iot_utc_timestamp", { entities::OpenWebhookEntity::column<"last_triggered_at">("webhook").to_expr() }), sql::text("lastSuccessAt"), ruvia::db_expr::call("iot_utc_timestamp", { entities::OpenWebhookEntity::column<"last_success_at">("webhook").to_expr() }), sql::text("lastFailureAt"), ruvia::db_expr::call("iot_utc_timestamp", { entities::OpenWebhookEntity::column<"last_failure_at">("webhook").to_expr() }), sql::text("lastHttpStatus"), entities::OpenWebhookEntity::column<"last_http_status">("webhook").to_expr(), sql::text("lastError"), entities::OpenWebhookEntity::column<"last_error">("webhook").to_expr(), sql::text("createdAt"), ruvia::db_expr::call("iot_utc_timestamp", { entities::OpenWebhookEntity::column<"created_at">("webhook").to_expr() }), sql::text("updatedAt"), ruvia::db_expr::call("iot_utc_timestamp", { entities::OpenWebhookEntity::column<"updated_at">("webhook").to_expr() }) });
    listed.select({ ruvia::db_expr(item).as("item"), entities::OpenWebhookEntity::column<"created_at">("webhook").to_expr() })
        .from(entities::OpenWebhookEntity::table_name(), "webhook")
        .join(ruvia::db_join_type::inner, entities::OpenAccessKeyEntity::table_name(), "key", (entities::OpenAccessKeyEntity::column<"id">("key") == entities::OpenWebhookEntity::column<"access_key_id">("webhook")) && entities::OpenAccessKeyEntity::column<"deleted_at">("key").is_null())
        .join(ruvia::db_join_type::left, entities::OpenAccessKeyDeviceEntity::table_name(), "binding", entities::OpenAccessKeyDeviceEntity::column<"access_key_id">("binding") == entities::OpenAccessKeyEntity::column<"id">("key"))
        .where(entities::OpenWebhookEntity::column<"deleted_at">("webhook").is_null())
        .group_by({ webhookId, entities::OpenAccessKeyEntity::column<"id">("key").to_expr() });
    if (scope) {
        listed.and_where(*scope);
    }
    if (const auto& key = filters.get<"accessKeyId">(); key && !key->view().empty()) {
        service::common::requireUuid(kInvalidRequestErrorCode, key->view(), "调用配置 ID 无效");
        listed.and_where(entities::OpenWebhookEntity::column<"access_key_id">("webhook").to_expr() == sql::uuid(key->view()));
    }
    const std::array<ruvia::db_order_term, 1> webhookOrder{ { entities::OpenWebhookEntity::column<"created_at">("listed").desc() } };
    auto queryBuilder = db(c).repository<entities::OpenWebhookEntity>().query_builder("listed");
    queryBuilder.select({ { "item", sql::text(ruvia::db_expr::coalesce({ ruvia::pg_expr::jsonb_agg(ruvia::db_expr::table_column("listed", "item"), webhookOrder), emptyJsonArray() })) } }).with("listed", listed).from_cte("listed");
    co_return (co_await queryBuilder.get_scalar<std::string>()).value_or("[]");
}

ruvia::task<std::string> WebhookService::create(service::middleware::RequestContext& c, const CreateWebhookBody& payload) {
    if (const auto& headers = payload.get<"headers">(); headers && !isWebhookHeaders(*headers)) {
        service::common::fail(kInvalidRequestErrorCode, "自定义 Header 包含非法或保留字段", 400);
    }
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
    const std::string headers(payload.get<"headers">() ? payload.get<"headers">()->view() : "{}");
    const auto events = payload.get<"eventTypes">() ? accessStringSet(*payload.get<"eventTypes">()) : std::set<std::string, std::less<>>{ "device.data.reported" };
    const auto secret = trimAccessText(payload.get<"secret">());
    co_await ensureWebhookNameAvailable(c, accessKeyId, name, std::nullopt);
    const auto id = service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>());
    const auto eventJson = stringArrayJson(events);
    const auto encryptedSecret = secret && !secret->empty()
        ? service::common::encryptPersistedSecret(service::common::masterSecretKey(c), "open_webhook:secret:" + id, *secret)
        : std::string{};
    co_await db(c).in_transaction([&](ruvia::db_transaction& transaction) -> ruvia::task<void> {
        const std::array<std::string_view, 10> insertColumns{ entities::OpenWebhookEntity::column_name<"id">(), entities::OpenWebhookEntity::column_name<"access_key_id">(), entities::OpenWebhookEntity::column_name<"name">(), entities::OpenWebhookEntity::column_name<"url">(), entities::OpenWebhookEntity::column_name<"status">(), entities::OpenWebhookEntity::column_name<"timeout_seconds">(), entities::OpenWebhookEntity::column_name<"skip_tls_verify">(), entities::OpenWebhookEntity::column_name<"headers">(), entities::OpenWebhookEntity::column_name<"event_types">(), entities::OpenWebhookEntity::column_name<"secret">() };
        auto insertBuilder = transaction.repository<entities::OpenWebhookEntity>().insert_builder();
        ruvia::db_values_builder insertValues(insertColumns);
        insertValues.row({ sql::uuid(id), sql::uuid(accessKeyId), ruvia::db_expr::value(name), ruvia::db_expr::value(url), ruvia::db_expr::value(status), ruvia::db_expr::value(timeout), ruvia::db_expr::value(skipTlsVerify), ruvia::db_expr::value(headers).cast(ruvia::db_data_type::jsonb), ruvia::db_expr::value(eventJson).cast(ruvia::db_data_type::jsonb), ruvia::db_expr::null_if(ruvia::db_expr::value(encryptedSecret), ruvia::db_expr::value("")) });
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
    co_return "{\"id\":" + service::utils::jsonQuoted(id) + ",\"accessKeyId\":" + service::utils::jsonQuoted(accessKeyId) +
        ",\"name\":" + service::utils::jsonQuoted(name) + ",\"url\":" + service::utils::jsonQuoted(url) +
        ",\"status\":" + service::utils::jsonQuoted(status) + ",\"timeoutSeconds\":" + std::to_string(timeout) +
        ",\"skipTlsVerify\":" + (skipTlsVerify ? "true" : "false") +
        ",\"headers\":" + headers + ",\"eventTypes\":" + eventJson +
        ",\"hasSecret\":" + (secret && !secret->empty() ? "true" : "false") + "}";
}

ruvia::task<void> WebhookService::update(service::middleware::RequestContext& c, std::string_view id, const UpdateWebhookBody& payload) {
    if (const auto& headers = payload.get<"headers">(); headers && !isWebhookHeaders(*headers)) {
        service::common::fail(kInvalidRequestErrorCode, "自定义 Header 包含非法或保留字段", 400);
    }
    service::common::requireUuid(kInvalidRequestErrorCode, id, "Webhook ID 无效");
    const auto existing = co_await requireWebhook(c, id);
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
    const std::string headers(payload.get<"headers">() ? payload.get<"headers">()->view() : existing.headers);
    const auto events = payload.get<"eventTypes">() ? accessStringSet(*payload.get<"eventTypes">()) : existing.events;
    const bool secretProvided = payload.is_present<"secret">();
    const auto secret = secretProvided ? trimAccessText(payload.get<"secret">()) : existing.secret;
    co_await ensureWebhookNameAvailable(c, accessKeyId, name, id);
    const auto eventJson = stringArrayJson(events);
    const auto encryptedSecret = secret && !secret->empty()
        ? (!secretProvided && existing.storedSecret && !existing.storedSecret->empty()
               ? *existing.storedSecret
               : service::common::encryptPersistedSecret(service::common::masterSecretKey(c), "open_webhook:secret:" + std::string(id), *secret))
        : std::string{};
    co_await db(c).in_transaction([&](ruvia::db_transaction& transaction) -> ruvia::task<void> {
        auto updateBuilder = transaction.repository<entities::OpenWebhookEntity>().update_builder();
        updateBuilder.set(entities::OpenWebhookEntity::column<"access_key_id">().set(sql::uuid(accessKeyId))).set(entities::OpenWebhookEntity::column<"name">().set(name)).set(entities::OpenWebhookEntity::column<"url">().set(url)).set(entities::OpenWebhookEntity::column<"status">().set(status)).set(entities::OpenWebhookEntity::column<"timeout_seconds">().set(timeout)).set(entities::OpenWebhookEntity::column<"skip_tls_verify">().set(skipTlsVerify)).set(entities::OpenWebhookEntity::column<"headers">().set(ruvia::db_expr::value(headers).cast(ruvia::db_data_type::jsonb))).set(entities::OpenWebhookEntity::column<"event_types">().set(ruvia::db_expr::value(eventJson).cast(ruvia::db_data_type::jsonb))).set(entities::OpenWebhookEntity::column<"secret">().set(ruvia::db_expr::null_if(ruvia::db_expr::value(encryptedSecret), ruvia::db_expr::value("")))).set(entities::OpenWebhookEntity::column<"updated_at">().set_now()).where((entities::OpenWebhookEntity::column<"id">().to_expr() == sql::uuid(id)) && entities::OpenWebhookEntity::column<"deleted_at">().is_null());
        (void)co_await updateBuilder.execute();
        co_await service::system::OutboxService::enqueueConfigEvent(transaction, "webhook", "updated", id, service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>()));
    });
    co_await notifyCatalogCommitted(c);
}

ruvia::task<void> WebhookService::remove(service::middleware::RequestContext& c, std::string_view id) {
    service::common::requireUuid(kInvalidRequestErrorCode, id, "Webhook ID 无效");
    (void)co_await requireWebhook(c, id, "manage");
    co_await db(c).in_transaction([&](ruvia::db_transaction& transaction) -> ruvia::task<void> {
        auto updateBuilder = transaction.repository<entities::OpenWebhookEntity>().update_builder();
        updateBuilder.set(entities::OpenWebhookEntity::column<"deleted_at">().set_now()).set(entities::OpenWebhookEntity::column<"updated_at">().set_now()).where((entities::OpenWebhookEntity::column<"id">().to_expr() == sql::uuid(id)) && entities::OpenWebhookEntity::column<"deleted_at">().is_null());
        (void)co_await updateBuilder.execute();
        co_await service::system::OutboxService::enqueueConfigEvent(transaction, "webhook", "deleted", id, service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>()));
    });
    co_await notifyCatalogCommitted(c);
}

} // namespace service::open_access
