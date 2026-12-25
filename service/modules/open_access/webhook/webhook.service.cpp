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
#include "service/entities/open_access.entity.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/modules/open_access/authorization/authorization.internal.h"
#include "service/modules/open_access/catalog/catalog.internal.h"
#include "service/modules/open_access/open_access.error.h"
#include "service/modules/open_access/query/page.internal.h"
#include "service/modules/system/auth/auth.service.h"
#include "service/utils/text.h"

namespace service::open_access {

namespace sql = service::common::database;

namespace {

struct WebhookState final {
    std::string accessKeyId;
    std::string name;
};

ruvia::task<service::common::Result<WebhookState>> requireWebhook(service::middleware::RequestContext& c, std::string_view id, std::string_view requiredAction = "write") {
    using Target = service::entities::OpenDeliveryTargetEntity;
    auto queryBuilder = db(c).repository<Target>().query_builder();
    queryBuilder.select({ { "access_key_id", sql::text(Target::column<"access_key_id">().to_expr()) }, Target::column<"name">().select() }).where(activeTarget("webhook", id));
    auto row = co_await queryBuilder.get_first();
    if (!row) {
        co_return service::common::err(kNotFoundErrorCode, "Webhook 不存在", 404);
    }
    WebhookState state;
    state.accessKeyId = std::move(*row).take<"access_key_id">();
    state.name = std::move(*row).take<"name">();
    const auto actor = co_await service::auth::ResourceAcl::loadActor(c, c.userId);
    if (!actor) {
        co_return service::common::err(actor.error());
    }
    if (!actor->superadmin &&
        !co_await service::auth::ResourceAcl::hasAccess(c, *actor, "open_webhook", id, requiredAction)) {
        if (auto keyAccess = co_await KeyAuthorization::requireKey(c, state.accessKeyId, requiredAction); !keyAccess) {
            co_return service::common::err(std::move(keyAccess.error()));
        }
    }
    co_return state;
}

} // namespace

ruvia::task<service::common::Result<std::string>> WebhookService::list(service::middleware::RequestContext& c, const WebhookQueryParams& filters) {
    const auto scopeResult = co_await KeyAuthorization::readScope(c, "key", service::entities::OpenDeliveryTargetEntity::column<"id">("webhook").to_expr());
    if (!scopeResult) {
        co_return service::common::err(scopeResult.error());
    }
    const auto& scope = *scopeResult;
    ruvia::db_query listed;
    const auto webhookId = service::entities::OpenDeliveryTargetEntity::column<"id">("webhook").to_expr();
    const auto bindingDevice = service::entities::OpenAccessKeyDeviceEntity::column<"device_id">("binding").to_expr();
    const auto item = ruvia::pg_expr::jsonb_build_object({ sql::text("id"), sql::text(webhookId), sql::text("accessKeyId"), sql::text(service::entities::OpenDeliveryTargetEntity::column<"access_key_id">("webhook").to_expr()), sql::text("accessKeyName"), service::entities::OpenAccessKeyEntity::column<"name">("key").to_expr(), sql::text("name"), service::entities::OpenDeliveryTargetEntity::column<"name">("webhook").to_expr(), sql::text("url"), service::entities::OpenDeliveryTargetEntity::column<"url">("webhook").to_expr(), sql::text("status"), service::entities::OpenDeliveryTargetEntity::column<"status">("webhook").to_expr(), sql::text("timeoutSeconds"), service::entities::OpenDeliveryTargetEntity::column<"timeout_seconds">("webhook").to_expr(), sql::text("skipTlsVerify"), service::entities::OpenDeliveryTargetEntity::column<"skip_tls_verify">("webhook").to_expr(), sql::text("headers"), service::entities::OpenDeliveryTargetEntity::column<"headers">("webhook").to_expr(), sql::text("eventTypes"), service::entities::OpenDeliveryTargetEntity::column<"event_types">("webhook").to_expr(), sql::text("deviceIds"), ruvia::db_expr::coalesce({ ruvia::pg_expr::filter(ruvia::pg_expr::jsonb_agg(bindingDevice), bindingDevice.is_not_null()), emptyJsonArray() }), sql::text("hasSecret"), service::entities::OpenDeliveryTargetEntity::column<"secret">("webhook").is_not_null(), sql::text("lastTriggeredAt"), ruvia::db_expr::call("iot_utc_timestamp", { service::entities::OpenDeliveryTargetEntity::column<"last_triggered_at">("webhook").to_expr() }), sql::text("lastSuccessAt"), ruvia::db_expr::call("iot_utc_timestamp", { service::entities::OpenDeliveryTargetEntity::column<"last_success_at">("webhook").to_expr() }), sql::text("lastFailureAt"), ruvia::db_expr::call("iot_utc_timestamp", { service::entities::OpenDeliveryTargetEntity::column<"last_failure_at">("webhook").to_expr() }), sql::text("lastHttpStatus"), service::entities::OpenDeliveryTargetEntity::column<"last_http_status">("webhook").to_expr(), sql::text("lastError"), service::entities::OpenDeliveryTargetEntity::column<"last_error">("webhook").to_expr(), sql::text("createdAt"), ruvia::db_expr::call("iot_utc_timestamp", { service::entities::OpenDeliveryTargetEntity::column<"created_at">("webhook").to_expr() }), sql::text("updatedAt"), ruvia::db_expr::call("iot_utc_timestamp", { service::entities::OpenDeliveryTargetEntity::column<"updated_at">("webhook").to_expr() }) });
    listed.select({ ruvia::db_expr(item).as("item"), service::entities::OpenDeliveryTargetEntity::column<"created_at">("webhook").to_expr() })
        .from(service::entities::OpenDeliveryTargetEntity::table_name(), "webhook")
        .join(ruvia::db_join_type::inner, service::entities::OpenAccessKeyEntity::table_name(), "key", (service::entities::OpenAccessKeyEntity::column<"id">("key") == service::entities::OpenDeliveryTargetEntity::column<"access_key_id">("webhook")) && service::entities::OpenAccessKeyEntity::column<"deleted_at">("key").is_null())
        .join(ruvia::db_join_type::left, service::entities::OpenAccessKeyDeviceEntity::table_name(), "binding", service::entities::OpenAccessKeyDeviceEntity::column<"access_key_id">("binding") == service::entities::OpenAccessKeyEntity::column<"id">("key"))
        .where(service::entities::OpenDeliveryTargetEntity::column<"deleted_at">("webhook").is_null())
        .and_where(service::entities::OpenDeliveryTargetEntity::column<"kind">("webhook") == "webhook")
        .group_by({ webhookId, service::entities::OpenAccessKeyEntity::column<"id">("key").to_expr() });
    if (scope) {
        listed.and_where(*scope);
    }
    if (const auto& key = filters.get<"accessKeyId">(); key && !key->view().empty()) {
        if (auto valid = service::common::checkUuid(kInvalidRequestErrorCode, key->view(), "调用配置 ID 无效"); !valid) {
            co_return service::common::err(std::move(valid.error()));
        }
        listed.and_where(service::entities::OpenDeliveryTargetEntity::column<"access_key_id">("webhook").to_expr() == sql::uuid(key->view()));
    }
    const std::array<ruvia::db_order_term, 1> webhookOrder{ { service::entities::OpenDeliveryTargetEntity::column<"created_at">("listed").desc() } };
    auto queryBuilder = db(c).repository<service::entities::OpenDeliveryTargetEntity>().query_builder("listed");
    queryBuilder.select({ { "item", sql::text(ruvia::db_expr::coalesce({ ruvia::pg_expr::jsonb_agg(ruvia::db_expr::table_column("listed", "item"), webhookOrder), emptyJsonArray() })) } }).with("listed", listed).from_cte("listed");
    co_return (co_await queryBuilder.get_scalar<std::string>()).value_or("[]");
}

ruvia::task<service::common::Result<CreatedWebhook>> WebhookService::create(service::middleware::RequestContext& c, const CreateWebhookBody& payload) {
    const auto accessKeyId = payload.get<"accessKeyId">().view();
    const auto key = co_await KeyAuthorization::loadKey(c, accessKeyId);
    if (!key) {
        co_return service::common::err(key.error());
    }
    if (!key->deviceIds.empty()) {
        if (auto accessible = co_await KeyAuthorization::ensureDevicesAccessible(c, key->deviceIds, false); !accessible) {
            co_return service::common::err(std::move(accessible.error()));
        }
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
    if (auto available = co_await ensureTargetNameAvailable(c, "webhook", accessKeyId, name, std::nullopt); !available) {
        co_return service::common::err(std::move(available.error()));
    }
    const auto id = service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>());
    auto eventValues = accessStrings(events);
    const auto eventJson = ruvia::to_json(eventValues);
    const auto encryptedSecret = secret && !secret->empty()
        ? service::common::encryptPersistedSecret(service::common::masterSecretKey(c), "open_delivery_target:webhook:secret:" + id, *secret)
        : std::string{};
    auto insert = [&](ruvia::db_transaction& transaction) -> ruvia::task<service::common::Result<void>> {
        using Target = service::entities::OpenDeliveryTargetEntity;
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
        co_return service::common::Result<void>{};
    };
    if (auto written = co_await writeTarget(c, { .keyId = accessKeyId, .status = status, .events = &events, .grants = true }, insert); !written) {
        co_return service::common::err(std::move(written.error()));
    }
    CreatedWebhook result;
    result.set<"id">(id).set<"accessKeyId">(accessKeyId).set<"name">(name).set<"url">(url).set<"status">(status).set<"timeoutSeconds">(timeout).set<"skipTlsVerify">(skipTlsVerify).set<"headers">(std::move(headerValues)).set<"eventTypes">(std::move(eventValues)).set<"hasSecret">(secret.has_value());
    co_return result;
}

ruvia::task<service::common::Result<void>> WebhookService::update(service::middleware::RequestContext& c, std::string_view id, const UpdateWebhookBody& payload) {
    if (auto valid = service::common::checkUuid(kInvalidRequestErrorCode, id, "Webhook ID 无效"); !valid) {
        co_return valid;
    }
    auto existingResult = co_await requireWebhook(c, id);
    if (!existingResult) {
        co_return service::common::err(std::move(existingResult.error()));
    }
    auto existing = std::move(*existingResult);
    const auto accessKeyId = trimAccessText(payload.get<"accessKeyId">()).value_or(existing.accessKeyId);
    if (accessKeyId != existing.accessKeyId) {
        const auto key = co_await KeyAuthorization::loadKey(c, accessKeyId);
        if (!key) {
            co_return service::common::err(key.error());
        }
        if (!key->deviceIds.empty()) {
            if (auto accessible = co_await KeyAuthorization::ensureDevicesAccessible(c, key->deviceIds, false); !accessible) {
                co_return accessible;
            }
        }
    }
    const auto name = trimAccessText(payload.get<"name">()).value_or(existing.name);
    using Target = service::entities::OpenDeliveryTargetEntity;
    const auto status = trimAccessText(payload.get<"status">());
    const auto events = payload.get<"eventTypes">() ? std::optional(accessStringSet(*payload.get<"eventTypes">())) : std::nullopt;
    if (auto available = co_await ensureTargetNameAvailable(c, "webhook", accessKeyId, name, id); !available) {
        co_return available;
    }
    TargetChange change{ .keyId = accessKeyId, .previousKeyId = existing.accessKeyId, .targetId = id, .status = status ? std::string_view(*status) : std::string_view{}, .events = events ? &*events : nullptr };
    const auto url = trimAccessText(payload.get<"url">());
    if (url) {
        change.transportChanged.or_where(Target::column<"url">() != *url);
    }
    if (const auto timeout = payload.get<"timeoutSeconds">()) {
        change.transportChanged.or_where(Target::column<"timeout_seconds">().to_expr() != *timeout);
    }
    if (const auto skip = payload.get<"skipTlsVerify">()) {
        change.transportChanged.or_where(Target::column<"skip_tls_verify">() != *skip);
    }
    const auto headers = payload.get<"headers">() ? ruvia::db_expr::value(ruvia::to_json(*payload.get<"headers">())).cast(ruvia::db_data_type::jsonb) : ruvia::db_expr{};
    if (payload.get<"headers">()) {
        change.transportChanged.or_where(Target::column<"headers">().to_expr() != headers);
    }
    const auto secret = trimAccessText(payload.get<"secret">());
    const auto encryptedSecret = secret
        ? service::common::encryptPersistedSecret(service::common::masterSecretKey(c), "open_delivery_target:webhook:secret:" + std::string(id), *secret)
        : std::string{};
    if (payload.is_present<"secret">()) {
        change.transportChanged.or_where(secret ? sql::boolean(true).is_true() : Target::column<"secret">().is_not_null());
    }
    auto apply = [&](ruvia::db_transaction& tx) -> ruvia::task<service::common::Result<void>> {
        auto update = tx.repository<Target>().update_builder();
        update.set(Target::column<"updated_at">().set_now())
            .where(activeTarget("webhook", id) && Target::column<"access_key_id">() == existing.accessKeyId);
        if (payload.get<"accessKeyId">()) {
            update.set(Target::column<"access_key_id">().set(sql::uuid(accessKeyId)));
        }
        if (payload.get<"name">()) {
            update.set(Target::column<"name">().set(name));
        }
        if (url) {
            update.set(Target::column<"url">().set(*url));
        }
        if (status) {
            update.set(Target::column<"status">().set(*status));
        }
        if (const auto timeout = payload.get<"timeoutSeconds">()) {
            update.set(Target::column<"timeout_seconds">().set(*timeout));
        }
        if (const auto skip = payload.get<"skipTlsVerify">()) {
            update.set(Target::column<"skip_tls_verify">().set(*skip));
        }
        if (payload.get<"headers">()) {
            update.set(Target::column<"headers">().set(headers));
        }
        if (events) {
            update.set(Target::column<"event_types">().set(ruvia::db_expr::value(ruvia::to_json(accessStrings(*events))).cast(ruvia::db_data_type::jsonb)));
        }
        if (payload.is_present<"secret">()) {
            update.set(Target::column<"secret">().set_null_if_empty(encryptedSecret));
        }
        if ((co_await update.execute()).affected_rows() == 0) {
            co_return service::common::err(kNotFoundErrorCode, "Webhook 不存在", 404);
        }
        co_return service::common::Result<void>{};
    };
    co_return co_await writeTarget(c, std::move(change), apply);
}

ruvia::task<service::common::Result<void>> WebhookService::remove(service::middleware::RequestContext& c, std::string_view id) {
    if (auto valid = service::common::checkUuid(kInvalidRequestErrorCode, id, "Webhook ID 无效"); !valid) {
        co_return valid;
    }
    const auto existing = co_await requireWebhook(c, id, "manage");
    if (!existing) {
        co_return service::common::err(existing.error());
    }
    co_return co_await removeTarget(c, "webhook", id, existing->accessKeyId);
}

} // namespace service::open_access
