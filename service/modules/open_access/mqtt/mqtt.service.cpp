#include "service/modules/open_access/mqtt/mqtt.service.h"

#include <array>
#include <cstdint>
#include <optional>
#include <utility>

#include <ruvia/db_executor.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/entity_interop.h>

#include "service/common/database/expression.h"
#include "service/common/http/http.h"
#include "service/common/security/secret_key.h"
#include "service/common/types/uuid.h"
#include "service/entities/open_access.entity.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/modules/open_access/authorization/authorization.internal.h"
#include "service/modules/open_access/catalog/catalog.internal.h"
#include "service/modules/open_access/open_access.entity.h"
#include "service/modules/open_access/open_access.error.h"
#include "service/utils/mqtt.h"
#include "service/utils/text.h"

namespace service::open_access {

namespace sql = service::common::database;

namespace {

using Target = service::entities::OpenDeliveryTargetEntity;

ruvia::task<service::common::Result<entities::MqttOwner>> requireMqtt(service::middleware::RequestContext& c, std::string_view id, std::string_view authorizedKey = {}) {
    auto lookup = db(c).repository<Target>().query_builder();
    lookup.select({ { "access_key_id", sql::text(Target::column<"access_key_id">().to_expr()) }, { "has_password", Target::column<"password">().is_not_null() } })
        .where(activeTarget("mqtt", id));
    auto current = co_await lookup.get_first<entities::MqttOwner>();
    if (!current) {
        co_return service::common::err(kNotFoundErrorCode, "MQTT 配置不存在", 404);
    }
    const auto& owner = current->get<"access_key_id">();
    if (owner != authorizedKey) {
        if (auto authorized = co_await KeyAuthorization::requireKey(c, owner); !authorized) {
            co_return service::common::err(std::move(authorized.error()));
        }
    }
    co_return std::move(*current);
}

} // namespace

ruvia::task<service::common::Result<ruvia::model_boxed_array<MqttItem>>> MqttService::list(service::middleware::RequestContext& c, const WebhookQueryParams& filters) {
    const auto scopeResult = co_await KeyAuthorization::readScope(c, "k");
    if (!scopeResult) {
        co_return service::common::err(scopeResult.error());
    }
    const auto& scope = *scopeResult;
    auto query = db(c).repository<Target>().query_builder("m");
    query.select({ { "id", sql::text(Target::column<"id">("m").to_expr()) }, { "access_key_id", sql::text(Target::column<"access_key_id">("m").to_expr()) }, service::entities::OpenAccessKeyEntity::column<"name">("k").as("access_key_name"), Target::column<"name">("m").select(), Target::column<"url">("m").as("broker_url"), Target::column<"status">("m").select(), Target::column<"timeout_seconds">("m").select(), { "event_types", sql::text(Target::column<"event_types">("m").to_expr()) }, Target::column<"username">("m").select(), { "has_password", Target::column<"password">("m").is_not_null() }, { "last_triggered_at", ruvia::db_expr::call("iot_utc_timestamp", { Target::column<"last_triggered_at">("m").to_expr() }) }, { "last_success_at", ruvia::db_expr::call("iot_utc_timestamp", { Target::column<"last_success_at">("m").to_expr() }) }, { "last_failure_at", ruvia::db_expr::call("iot_utc_timestamp", { Target::column<"last_failure_at">("m").to_expr() }) }, Target::column<"last_error">("m").select(), { "created_at", ruvia::db_expr::call("iot_utc_timestamp", { Target::column<"created_at">("m").to_expr() }) }, { "updated_at", ruvia::db_expr::call("iot_utc_timestamp", { Target::column<"updated_at">("m").to_expr() }) } }).join<service::entities::OpenAccessKeyEntity>(ruvia::db_join_type::inner, "k", service::entities::OpenAccessKeyEntity::column<"id">("k") == Target::column<"access_key_id">("m")).where(Target::column<"kind">("m") == "mqtt").and_where(Target::column<"deleted_at">("m").is_null()).and_where(service::entities::OpenAccessKeyEntity::column<"deleted_at">("k").is_null()).order_by(Target::column<"created_at">("m").desc());
    if (scope) {
        query.and_where(*scope);
    }
    if (const auto& key = filters.get<"accessKeyId">(); key) {
        query.and_where(Target::column<"access_key_id">("m").to_expr() == sql::uuid(key->view()));
    }
    const auto rows = co_await query.get_many<entities::MqttListRow>();
    ruvia::model_boxed_array<MqttItem> result;
    result.reserve(rows.size());
    for (const auto& row : rows) {
        auto item = ruvia::from_entity<MqttItem>(row);
        item.set<"events">(accessStrings(parseStringArray(row.get<"event_types">())));
        result.push_back(std::move(item));
    }
    co_return result;
}

ruvia::task<service::common::Result<void>> MqttService::save(service::middleware::RequestContext& c, std::optional<std::string_view> id, const MqttSaveBody& payload) {
    const auto keyId = payload.get<"accessKeyId">().view();
    const auto key = co_await KeyAuthorization::loadKey(c, keyId);
    if (!key) {
        co_return service::common::err(key.error());
    }
    if (auto accessible = co_await KeyAuthorization::ensureDevicesAccessible(c, key->deviceIds, false); !accessible) {
        co_return accessible;
    }
    const auto events = accessStringSet(payload.get<"eventTypes">());
    for (const auto& event : events) {
        const auto scope = event.starts_with("device.alert.") ? kScopeAlert : event.starts_with("device.command.") ? kScopeCommand
                                                                                                                   : kScopeRealtime;
        if (!key->scopes.contains(scope)) {
            co_return service::common::err(kForbiddenErrorCode, "事件超出调用配置的开放权限", 403);
        }
    }
    std::optional<entities::MqttOwner> current;
    if (id) {
        auto existing = co_await requireMqtt(c, *id, keyId);
        if (!existing) {
            co_return service::common::err(std::move(existing.error()));
        }
        current = std::move(*existing);
    }
    const bool passwordProvided = payload.is_present<"password">();
    const auto password = payload.get<"password">() ? payload.get<"password">()->view() : std::string_view{};
    const auto username = payload.get<"username">() ? payload.get<"username">()->view() : std::string_view{};
    const bool hasPassword = passwordProvided ? !password.empty() : current && current->get<"has_password">();
    if (!service::utils::mqtt::validText(username) || password.size() > 65535 || (hasPassword && username.empty())) {
        co_return service::common::err(kInvalidRequestErrorCode, "MQTT 凭据无效；设置密码时必须提供用户名", 400);
    }
    const auto name = service::utils::trim(payload.get<"name">().view());
    if (auto available = co_await ensureTargetNameAvailable(c, "mqtt", keyId, name, id); !available) {
        co_return available;
    }
    const auto targetId = id ? std::string(*id) : service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>());
    const auto encryptedPassword = password.empty() ? std::string{} : service::common::encryptPersistedSecret(service::common::masterSecretKey(c), "open_delivery_target:mqtt:password:" + targetId, password);
    const auto eventJson = ruvia::to_json(accessStrings(events));
    const auto eventValue = ruvia::db_expr::value(eventJson).cast(ruvia::db_data_type::jsonb);
    auto apply = [&](ruvia::db_transaction& tx) -> ruvia::task<service::common::Result<void>> {
        if (current) {
            auto update = tx.repository<Target>().update_builder();
            update.set(Target::column<"access_key_id">().set(sql::uuid(keyId)))
                .set(Target::column<"name">().set(name))
                .set(Target::column<"url">().set(payload.get<"brokerUrl">().view()))
                .set(Target::column<"username">().set_null_if_empty(username))
                .set(Target::column<"status">().set(payload.get<"status">().view()))
                .set(Target::column<"timeout_seconds">().set(payload.get<"timeoutSeconds">()))
                .set(Target::column<"event_types">().set(eventValue))
                .set(Target::column<"updated_at">().set_now())
                .where(activeTarget("mqtt", targetId) && (Target::column<"access_key_id">().to_expr() == sql::uuid(current->get<"access_key_id">())));
            if (passwordProvided) {
                update.set(Target::column<"password">().set_null_if_empty(encryptedPassword));
            }
            if ((co_await update.execute()).affected_rows() == 0) {
                co_return service::common::err(kNotFoundErrorCode, "MQTT 配置不存在", 404);
            }
        } else {
            const auto userValue = ruvia::db_expr::null_if(ruvia::db_expr::value(username), ruvia::db_expr::value(""));
            const auto passwordValue = ruvia::db_expr::null_if(ruvia::db_expr::value(encryptedPassword), ruvia::db_expr::value(""));
            const std::array<std::string_view, 10> columns{ Target::column_name<"id">(), Target::column_name<"access_key_id">(), Target::column_name<"kind">(), Target::column_name<"name">(), Target::column_name<"url">(), Target::column_name<"username">(), Target::column_name<"password">(), Target::column_name<"status">(), Target::column_name<"timeout_seconds">(), Target::column_name<"event_types">() };
            auto insert = tx.repository<Target>().insert_builder();
            ruvia::db_values_builder values(columns);
            values.row({ sql::uuid(targetId), sql::uuid(keyId), ruvia::db_expr::value("mqtt"), ruvia::db_expr::value(name), ruvia::db_expr::value(payload.get<"brokerUrl">().view()), userValue, passwordValue, ruvia::db_expr::value(payload.get<"status">().view()), ruvia::db_expr::value(payload.get<"timeoutSeconds">()), eventValue });
            insert.insert_from(columns, values.query());
            (void)co_await insert.execute();
        }
        co_return service::common::Result<void>{};
    };
    const std::string_view oldKey = current ? std::string_view(current->get<"access_key_id">()) : std::string_view{};
    TargetChange change{ .keyId = keyId, .previousKeyId = oldKey, .targetId = id.value_or(""), .status = payload.get<"status">().view(), .events = &events };
    if (id) {
        change.transportChanged = Target::column<"url">() != payload.get<"brokerUrl">().view() ||
            Target::column<"timeout_seconds">().to_expr() != payload.get<"timeoutSeconds">() ||
            sql::emptyText("username") != username;
        if (passwordProvided) {
            change.transportChanged.or_where(password.empty() ? Target::column<"password">().is_not_null() : sql::boolean(true).is_true());
        }
    }
    co_return co_await writeTarget(c, std::move(change), apply);
}

ruvia::task<service::common::Result<void>> MqttService::remove(service::middleware::RequestContext& c, std::string_view id) {
    const auto current = co_await requireMqtt(c, id);
    if (!current) {
        co_return service::common::err(current.error());
    }
    co_return co_await removeTarget(c, "mqtt", id, current->get<"access_key_id">());
}

} // namespace service::open_access
