#include "service/modules/open_access/mqtt/mqtt.service.h"

#include <array>
#include <cstdint>
#include <optional>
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
#include "service/modules/open_access/open_access.entity.h"
#include "service/modules/open_access/open_access.error.h"
#include "service/modules/system/outbox/outbox.service.h"
#include "service/utils/mqtt.h"
#include "service/utils/text.h"

namespace service::open_access {

namespace sql = service::common::database;

ruvia::task<ruvia::model_boxed_array<MqttItem>> MqttService::list(service::middleware::RequestContext& c, const WebhookQueryParams& filters) {
    const auto scope = co_await KeyAuthorization::readScope(c, "k");
    auto qBuilder = db(c).repository<entities::OpenMqttEntity>().query_builder("m");
    qBuilder.select({ { "id", sql::text(entities::OpenMqttEntity::column<"id">("m").to_expr()) }, { "access_key_id", sql::text(entities::OpenMqttEntity::column<"access_key_id">("m").to_expr()) }, entities::OpenAccessKeyEntity::column<"name">("k").as("access_key_name"), entities::OpenMqttEntity::column<"name">("m").select(), entities::OpenMqttEntity::column<"broker_url">("m").select(), entities::OpenMqttEntity::column<"status">("m").select(), entities::OpenMqttEntity::column<"timeout_seconds">("m").select(), { "event_types", sql::text(entities::OpenMqttEntity::column<"event_types">("m").to_expr()) }, entities::OpenMqttEntity::column<"username">("m").select(), { "has_password", entities::OpenMqttEntity::column<"password">("m").is_not_null() }, { "last_triggered_at", ruvia::db_expr::call("iot_utc_timestamp", { entities::OpenMqttEntity::column<"last_triggered_at">("m").to_expr() }) }, { "last_success_at", ruvia::db_expr::call("iot_utc_timestamp", { entities::OpenMqttEntity::column<"last_success_at">("m").to_expr() }) }, { "last_failure_at", ruvia::db_expr::call("iot_utc_timestamp", { entities::OpenMqttEntity::column<"last_failure_at">("m").to_expr() }) }, entities::OpenMqttEntity::column<"last_error">("m").select(), { "created_at", ruvia::db_expr::call("iot_utc_timestamp", { entities::OpenMqttEntity::column<"created_at">("m").to_expr() }) }, { "updated_at", ruvia::db_expr::call("iot_utc_timestamp", { entities::OpenMqttEntity::column<"updated_at">("m").to_expr() }) } }).join<entities::OpenAccessKeyEntity>(ruvia::db_join_type::inner, "k", entities::OpenAccessKeyEntity::column<"id">("k") == entities::OpenMqttEntity::column<"access_key_id">("m")).where(entities::OpenMqttEntity::column<"deleted_at">("m").is_null()).and_where(entities::OpenAccessKeyEntity::column<"deleted_at">("k").is_null()).order_by(entities::OpenMqttEntity::column<"created_at">("m").desc());
    if (scope) {
        qBuilder.and_where(*scope);
    }
    if (const auto& key = filters.get<"accessKeyId">(); key) {
        qBuilder.and_where(entities::OpenMqttEntity::column<"access_key_id">("m").to_expr() == sql::uuid(key->view()));
    }
    const auto rows = co_await qBuilder.get_many<entities::MqttListRow>();
    ruvia::model_boxed_array<MqttItem> result;
    for (const auto& row : rows) {
        auto& item = result.emplace_back();
        item.set<"id">(row.get<"id">()).set<"accessKeyId">(row.get<"access_key_id">()).set<"accessKeyName">(row.get<"access_key_name">()).set<"name">(row.get<"name">()).set<"brokerUrl">(row.get<"broker_url">()).set<"status">(row.get<"status">()).set<"timeoutSeconds">(row.get<"timeout_seconds">()).set<"hasPassword">(row.get<"has_password">()).set<"createdAt">(row.get<"created_at">()).set<"updatedAt">(row.get<"updated_at">());
        ruvia::model_array<ruvia::model_string> events;
        for (const auto& event : parseStringArray(row.get<"event_types">())) {
            events.push_back(ruvia::model_string(event));
        }
        item.set<"eventTypes">(std::move(events));
        const auto nullable = [&]<ruvia::fixed_string Name, ruvia::fixed_string Column>() {
            if (row.template has_value<Column>()) {
                item.template set<Name>(row.template get<Column>());
            } else {
                item.template set<Name>(nullptr);
            }
        };
        nullable.template operator()<"username", "username">();
        nullable.template operator()<"lastTriggeredAt", "last_triggered_at">();
        nullable.template operator()<"lastSuccessAt", "last_success_at">();
        nullable.template operator()<"lastFailureAt", "last_failure_at">();
        nullable.template operator()<"lastError", "last_error">();
    }
    co_return result;
}

ruvia::task<void> MqttService::save(service::middleware::RequestContext& c, std::optional<std::string_view> id, const MqttSaveBody& payload) {
    const auto keyId = payload.get<"accessKeyId">().view();
    const auto key = co_await KeyAuthorization::loadKey(c, keyId);
    co_await KeyAuthorization::ensureDevicesAccessible(c, key.deviceIds, false);
    const auto events = accessStringSet(payload.get<"eventTypes">());
    for (const auto& event : events) {
        const auto scope = event.starts_with("device.alert.") ? kScopeAlert : event.starts_with("device.command.") ? kScopeCommand
                                                                                                                   : kScopeRealtime;
        if (!key.scopes.contains(scope)) {
            service::common::fail(kForbiddenErrorCode, "事件超出调用配置的开放权限", 403);
        }
    }
    std::string password;
    std::string existingCiphertext;
    if (id) {
        auto currentBuilder = db(c).repository<entities::OpenMqttEntity>().query_builder();
        currentBuilder.select({ entities::OpenMqttEntity::column<"password">().select(), { "access_key_id", sql::text(entities::OpenMqttEntity::column<"access_key_id">().to_expr()) } }).where((entities::OpenMqttEntity::column<"id">().to_expr() == sql::uuid(*id)) && entities::OpenMqttEntity::column<"deleted_at">().is_null());
        auto current = co_await currentBuilder.get_first();
        if (!current) {
            service::common::fail(kNotFoundErrorCode, "MQTT 配置不存在", 404);
        }
        const auto& existingKeyId = current->get<"access_key_id">();
        if (existingKeyId != keyId) {
            (void)co_await KeyAuthorization::requireKey(c, existingKeyId);
        }
        if (current->has_value<"password">() && !current->get<"password">().empty()) {
            existingCiphertext = std::move(*current).take<"password">();
            password = service::common::decryptPersistedSecret(
                service::common::masterSecretKey(c),
                "open_mqtt:password:" + std::string(*id),
                existingCiphertext
            );
        }
    }
    const bool passwordProvided = payload.is_present<"password">();
    if (passwordProvided) {
        password = payload.get<"password">() ? std::string(payload.get<"password">()->view()) : "";
    }
    const auto username = payload.get<"username">() ? std::string(payload.get<"username">()->view()) : "";
    if (!service::utils::mqtt::validText(username) || password.size() > 65535 || (!password.empty() && username.empty())) {
        service::common::fail(kInvalidRequestErrorCode, "MQTT 凭据无效；设置密码时必须提供用户名", 400);
    }
    const auto name = service::utils::trim(payload.get<"name">().view());
    auto duplicateBuilder = db(c).repository<entities::OpenMqttEntity>().query_builder();
    duplicateBuilder.where((entities::OpenMqttEntity::column<"access_key_id">().to_expr() == sql::uuid(keyId)) && (entities::OpenMqttEntity::column<"name">().to_expr() == ruvia::db_expr::value(name)) && entities::OpenMqttEntity::column<"deleted_at">().is_null());
    if (id) {
        duplicateBuilder.and_where(entities::OpenMqttEntity::column<"id">().to_expr() != sql::uuid(*id));
    }
    if (co_await duplicateBuilder.get_exists()) {
        service::common::fail(kConflictErrorCode, "同一调用配置下的 MQTT 名称已存在", 409);
    }
    const auto targetId = id ? std::string(*id) : service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>());
    const auto encryptedPassword = password.empty()
        ? std::string{}
        : (!passwordProvided && !existingCiphertext.empty()
               ? existingCiphertext
               : service::common::encryptPersistedSecret(
                     service::common::masterSecretKey(c),
                     "open_mqtt:password:" + targetId,
                     password
                 ));
    const auto eventJson = stringArrayJson(events);
    co_await db(c).in_transaction([&](ruvia::db_transaction& transaction) -> ruvia::task<void> {
        const auto userValue = ruvia::db_expr::null_if(ruvia::db_expr::value(username), ruvia::db_expr::value(""));
        const auto passwordValue = ruvia::db_expr::null_if(ruvia::db_expr::value(encryptedPassword), ruvia::db_expr::value(""));
        const auto eventValue = ruvia::db_expr::value(eventJson).cast(ruvia::db_data_type::jsonb);
        if (id) {
            auto update = transaction.repository<entities::OpenMqttEntity>().update_builder();
            update.set(entities::OpenMqttEntity::column<"access_key_id">().set(sql::uuid(keyId))).set(entities::OpenMqttEntity::column<"name">().set(name)).set(entities::OpenMqttEntity::column<"broker_url">().set(payload.get<"brokerUrl">().view())).set(entities::OpenMqttEntity::column<"username">().set(userValue)).set(entities::OpenMqttEntity::column<"password">().set(passwordValue)).set(entities::OpenMqttEntity::column<"status">().set(payload.get<"status">().view())).set(entities::OpenMqttEntity::column<"timeout_seconds">().set(payload.get<"timeoutSeconds">())).set(entities::OpenMqttEntity::column<"event_types">().set(eventValue)).set(entities::OpenMqttEntity::column<"updated_at">().set_now()).where(entities::OpenMqttEntity::column<"id">().to_expr() == sql::uuid(targetId));
            (void)co_await update.execute();
        } else {
            const std::array<std::string_view, 9> qColumns{ entities::OpenMqttEntity::column_name<"id">(), entities::OpenMqttEntity::column_name<"access_key_id">(), entities::OpenMqttEntity::column_name<"name">(), entities::OpenMqttEntity::column_name<"broker_url">(), entities::OpenMqttEntity::column_name<"username">(), entities::OpenMqttEntity::column_name<"password">(), entities::OpenMqttEntity::column_name<"status">(), entities::OpenMqttEntity::column_name<"timeout_seconds">(), entities::OpenMqttEntity::column_name<"event_types">() };
            auto qBuilder = transaction.repository<entities::OpenMqttEntity>().insert_builder();
            ruvia::db_values_builder qValues(qColumns);
            qValues.row({ sql::uuid(targetId), sql::uuid(keyId), ruvia::db_expr::value(name), ruvia::db_expr::value(payload.get<"brokerUrl">().view()), userValue, passwordValue, ruvia::db_expr::value(payload.get<"status">().view()), ruvia::db_expr::value(payload.get<"timeoutSeconds">()), eventValue });
            qBuilder.insert_from(qColumns, qValues.query());
            (void)co_await qBuilder.execute();
        }
        co_await service::system::OutboxService::enqueueConfigEvent(transaction, "mqtt", id ? "updated" : "created", targetId, service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>()));
    });
    co_await notifyCatalogCommitted(c);
}

ruvia::task<void> MqttService::remove(service::middleware::RequestContext& c, std::string_view id) {
    auto lookup = db(c).repository<entities::OpenMqttEntity>().query_builder();
    lookup.select({ { "access_key_id", sql::text(entities::OpenMqttEntity::column<"access_key_id">().to_expr()) } }).where((entities::OpenMqttEntity::column<"id">().to_expr() == sql::uuid(id)) && entities::OpenMqttEntity::column<"deleted_at">().is_null());
    const auto keyId = co_await lookup.get_scalar<std::string>();
    if (!keyId) {
        service::common::fail(kNotFoundErrorCode, "MQTT 配置不存在", 404);
    }
    (void)co_await KeyAuthorization::requireKey(c, *keyId);
    co_await db(c).in_transaction([&](ruvia::db_transaction& transaction) -> ruvia::task<void> {
        auto qBuilder = transaction.repository<entities::OpenMqttEntity>().update_builder();
        qBuilder.set(entities::OpenMqttEntity::column<"deleted_at">().set_now()).set(entities::OpenMqttEntity::column<"updated_at">().set_now()).where((entities::OpenMqttEntity::column<"id">().to_expr() == sql::uuid(id)) && entities::OpenMqttEntity::column<"deleted_at">().is_null());
        if ((co_await qBuilder.execute()).affected_rows() == 0) {
            service::common::fail(kNotFoundErrorCode, "MQTT 配置不存在", 404);
        }
        co_await service::system::OutboxService::enqueueConfigEvent(transaction, "mqtt", "deleted", id, service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>()));
    });
    co_await notifyCatalogCommitted(c);
}

} // namespace service::open_access
