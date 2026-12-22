#include "service/modules/open_access/key/key.service.h"

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <stdexcept>
#include <utility>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>

#include "service/common/access/access.port.h"
#include "service/common/database/expression.h"
#include "service/common/http/http.h"
#include "service/common/types/uuid.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/modules/device/device.tables.entity.h"
#include "service/modules/device_access/device_access.service.h"
#include "service/modules/open_access/authorization/authorization.internal.h"
#include "service/modules/open_access/catalog/catalog.internal.h"
#include "service/modules/open_access/open_access.error.h"
#include "service/modules/open_access/open_access.tables.entity.h"
#include "service/modules/open_access/query/page.internal.h"
#include "service/modules/system/auth/auth.service.h"
#include "service/modules/system/outbox/outbox.service.h"
#include "service/utils/crypto.h"
#include "service/utils/json.h"
#include "service/utils/text.h"

namespace service::open_access {

namespace sql = service::common::database;

namespace {

ruvia::task<void> notifyKeyCommitted(service::middleware::RequestContext& c) {
    co_await notifyCatalogCommitted(c);
    co_await service::common::requirePort<service::common::AccessControlPort>(c, "Access control port is not registered")
        .refresh(service::common::connectionContext(c));
}

std::vector<std::string> accessDeviceIds(const ruvia::model_array<ruvia::model_string>& values) {
    std::vector<std::string> ids;
    ids.reserve(values.size());
    for (const auto& value : values) {
        ids.emplace_back(value.view());
    }
    std::sort(ids.begin(), ids.end());
    ids.erase(std::unique(ids.begin(), ids.end()), ids.end());
    return ids;
}

ruvia::task<void> replaceDevices(ruvia::db_transaction& transaction, std::string_view keyId, const std::vector<std::string>& devices) {
    auto removeBuilder = transaction.repository<entities::OpenAccessKeyDeviceEntity>().delete_builder();
    removeBuilder.where(entities::OpenAccessKeyDeviceEntity::column<"access_key_id">().to_expr() == sql::uuid(keyId));
    (void)co_await removeBuilder.execute();
    if (!devices.empty()) {
        const std::array<std::string_view, 2> insertColumns{ entities::OpenAccessKeyDeviceEntity::column_name<"access_key_id">(), entities::OpenAccessKeyDeviceEntity::column_name<"device_id">() };
        auto insertBuilder = transaction.repository<entities::OpenAccessKeyDeviceEntity>().insert_builder();
        ruvia::db_values_builder insertValues(insertColumns);
        for (const auto& device : devices) {
            insertValues.row({ sql::uuid(keyId), sql::uuid(device) });
        }
        insertBuilder.insert_from(insertColumns, insertValues.query());
        (void)co_await insertBuilder.execute();
    }
}

ruvia::task<void> ensureKeyNameAvailable(service::middleware::RequestContext& c, std::string_view name, std::optional<std::string_view> except) {
    auto predicate = (entities::OpenAccessKeyEntity::column<"name">().to_expr() == name) && entities::OpenAccessKeyEntity::column<"deleted_at">().is_null();
    if (except) {
        predicate.and_where(entities::OpenAccessKeyEntity::column<"id">().to_expr() != sql::uuid(*except));
    }
    auto queryBuilder = db(c).repository<entities::OpenAccessKeyEntity>().query_builder();
    queryBuilder.where(predicate);
    if (co_await queryBuilder.get_exists()) {
        service::common::fail(kConflictErrorCode, "调用配置名称已存在", 409);
    }
}

} // namespace

AccessKeyService::Credential AccessKeyService::issue() {
    std::array<std::byte, 24> random;
    if (!ruvia::fill_random_bytes(random)) {
        throw std::runtime_error("access-key random generation failed");
    }
    Credential credential;
    credential.key = "ak_" + ruvia::encode_lower_hex(random);
    credential.prefix = credential.key.substr(0, 14);
    credential.hash = service::utils::sha256Hex(credential.key);
    return credential;
}

ruvia::task<std::string> AccessKeyService::list(service::middleware::RequestContext& c) {
    const auto scope = co_await KeyAuthorization::readScope(c, "key");
    ruvia::db_query listed;
    const auto keyId = entities::OpenAccessKeyEntity::column<"id">("key").to_expr();
    const auto bindingId = entities::OpenAccessKeyDeviceEntity::column<"device_id">("binding").to_expr();
    const auto item = ruvia::pg_expr::jsonb_build_object({ sql::text("id"), sql::text(keyId), sql::text("name"), entities::OpenAccessKeyEntity::column<"name">("key").to_expr(), sql::text("accessKeyPrefix"), entities::OpenAccessKeyEntity::column<"access_key_prefix">("key").to_expr(), sql::text("status"), entities::OpenAccessKeyEntity::column<"status">("key").to_expr(), sql::text("scopes"), entities::OpenAccessKeyEntity::column<"scopes">("key").to_expr(), sql::text("expiresAt"), ruvia::db_expr::call("iot_utc_timestamp", { entities::OpenAccessKeyEntity::column<"expires_at">("key").to_expr() }), sql::text("lastUsedAt"), ruvia::db_expr::call("iot_utc_timestamp", { entities::OpenAccessKeyEntity::column<"last_used_at">("key").to_expr() }), sql::text("lastUsedIp"), entities::OpenAccessKeyEntity::column<"last_used_ip">("key").to_expr(), sql::text("remark"), entities::OpenAccessKeyEntity::column<"remark">("key").to_expr(), sql::text("createdAt"), ruvia::db_expr::call("iot_utc_timestamp", { entities::OpenAccessKeyEntity::column<"created_at">("key").to_expr() }), sql::text("updatedAt"), ruvia::db_expr::call("iot_utc_timestamp", { entities::OpenAccessKeyEntity::column<"updated_at">("key").to_expr() }), sql::text("webhookCount"), ruvia::db_expr::count(entities::OpenWebhookEntity::column<"id">("webhook").to_expr(), ruvia::db_set_quantifier::distinct), sql::text("deviceIds"), ruvia::db_expr::coalesce({ ruvia::pg_expr::filter(ruvia::db_expr::aggregate("jsonb_agg", { bindingId }, ruvia::db_set_quantifier::distinct), bindingId.is_not_null()), emptyJsonArray() }) });
    listed.select({ ruvia::db_expr(item).as("item"), entities::OpenAccessKeyEntity::column<"created_at">("key").to_expr() })
        .from(entities::OpenAccessKeyEntity::table_name(), "key")
        .join(ruvia::db_join_type::left, entities::OpenAccessKeyDeviceEntity::table_name(), "binding", entities::OpenAccessKeyDeviceEntity::column<"access_key_id">("binding").to_expr() == keyId)
        .join(ruvia::db_join_type::left, entities::OpenWebhookEntity::table_name(), "webhook", (entities::OpenWebhookEntity::column<"access_key_id">("webhook").to_expr() == keyId) && entities::OpenWebhookEntity::column<"deleted_at">("webhook").is_null())
        .where(entities::OpenAccessKeyEntity::column<"deleted_at">("key").is_null())
        .group_by({ keyId });
    if (scope) {
        listed.and_where(*scope);
    }
    const std::array<ruvia::db_order_term, 1> keyOrder{ { entities::OpenAccessKeyEntity::column<"created_at">("listed").desc() } };
    auto queryBuilder = db(c).repository<entities::OpenAccessKeyEntity>().query_builder("listed");
    queryBuilder.select({ { "item", sql::text(ruvia::db_expr::coalesce({ ruvia::pg_expr::jsonb_agg(ruvia::db_expr::table_column("listed", "item"), keyOrder), emptyJsonArray() })) } }).with("listed", listed).from_cte("listed");
    co_return (co_await queryBuilder.get_scalar<std::string>()).value_or("[]");
}

ruvia::task<std::string> AccessKeyService::deviceOptions(service::middleware::RequestContext& c) {
    const auto actor = co_await service::device::DeviceAccessService::actor(c, c.userId);
    auto queryBuilder = db(c).repository<service::device::entities::DeviceEntity>().query_builder("scoped_device");
    service::device::DeviceAccessService::addScopedDevicesCtes(queryBuilder, actor);
    const auto params = ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"protocol_params">());
    const auto canCommand = (ruvia::db_expr::column("access_rank") >= sql::integer(2)) && service::device::DeviceAccessService::remoteControlEnabled(params).is_true();
    const auto item = ruvia::pg_expr::jsonb_build_object({ sql::text("id"), sql::text(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">())), sql::text("name"), ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"name">()), sql::text("deviceCode"), ruvia::pg_expr::json_get_text(params, "device_code"), sql::text("canCommand"), canCommand });
    const std::array<ruvia::db_order_term, 2> deviceOrder{ { ruvia::db_order_term{ ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"name">()), ruvia::order_direction::asc, ruvia::db_nulls_order::default_ },
                                                             ruvia::db_order_term{ ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">()), ruvia::order_direction::asc, ruvia::db_nulls_order::default_ } } };

    queryBuilder.select({ { "value0", sql::text(ruvia::db_expr::coalesce({ ruvia::pg_expr::jsonb_agg(item, deviceOrder), emptyJsonArray() })) } }).from_cte("scoped_device").where(ruvia::db_expr::column("access_rank") > sql::integer(0));
    co_return (co_await queryBuilder.get_scalar<std::string>()).value_or("[]");
}

ruvia::task<std::string> AccessKeyService::create(service::middleware::RequestContext& c, const CreateAccessKeyBody& payload) {
    const auto name = service::utils::trim(payload.get<"name">().view());
    const auto status = payload.get<"status">().view();
    const auto scopes = accessStringSet(payload.get<"scopes">());
    const auto devices = accessDeviceIds(payload.get<"deviceIds">());
    co_await KeyAuthorization::ensureDevicesAccessible(c, devices, scopes.contains(kScopeCommand));
    const auto expiresAt = trimAccessText(payload.get<"expiresAt">());
    const auto remark = trimAccessText(payload.get<"remark">());
    co_await ensureKeyNameAvailable(c, name, std::nullopt);

    const auto id = service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>());
    const auto [rawKey, prefix, keyHash] = issue();
    const auto scopeJson = stringArrayJson(scopes);
    const auto expiresAtValue = expiresAt.value_or("");
    const auto remarkValue = remark.value_or("");
    co_await db(c).in_transaction([&](ruvia::db_transaction& transaction) -> ruvia::task<void> {
        const std::array<std::string_view, 9> insertColumns{ entities::OpenAccessKeyEntity::column_name<"id">(), entities::OpenAccessKeyEntity::column_name<"name">(), entities::OpenAccessKeyEntity::column_name<"access_key_prefix">(), entities::OpenAccessKeyEntity::column_name<"access_key_hash">(), entities::OpenAccessKeyEntity::column_name<"status">(), entities::OpenAccessKeyEntity::column_name<"scopes">(), entities::OpenAccessKeyEntity::column_name<"expires_at">(), entities::OpenAccessKeyEntity::column_name<"remark">(), entities::OpenAccessKeyEntity::column_name<"created_by">() };
        auto insertBuilder = transaction.repository<entities::OpenAccessKeyEntity>().insert_builder();
        ruvia::db_values_builder insertValues(insertColumns);
        insertValues.row({ sql::uuid(id), ruvia::db_expr::value(name), ruvia::db_expr::value(prefix), ruvia::db_expr::value(keyHash), ruvia::db_expr::value(status), ruvia::db_expr::value(scopeJson).cast(ruvia::db_data_type::jsonb), ruvia::db_expr::null_if(ruvia::db_expr::value(expiresAtValue), ruvia::db_expr::value("")).cast(ruvia::db_data_type::timestamp_tz), ruvia::db_expr::null_if(ruvia::db_expr::value(remarkValue), ruvia::db_expr::value("")), sql::uuid(c.userId) });
        insertBuilder.insert_from(insertColumns, insertValues.query());
        (void)co_await insertBuilder.execute();
        co_await replaceDevices(transaction, id, devices);
        co_await service::auth::ResourceAcl::grantCreatorManage(
            transaction,
            c.worker_state<service::common::UuidV7State>(),
            c.userId,
            "open_access_key",
            id
        );
        co_await service::system::OutboxService::enqueueConfigEvent(transaction, "access_key", "created", id, service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>()));
    });
    co_await notifyKeyCommitted(c);

    co_return "{\"id\":" + service::utils::jsonQuoted(id) + ",\"name\":" + service::utils::jsonQuoted(name) +
        ",\"status\":" + service::utils::jsonQuoted(status) + ",\"scopes\":" + scopeJson +
        ",\"expiresAt\":" + (expiresAt ? service::utils::jsonQuoted(*expiresAt) : std::string("null")) +
        ",\"deviceIds\":" + stringArrayJson(devices) + ",\"accessKey\":" + service::utils::jsonQuoted(rawKey) +
        ",\"accessKeyPrefix\":" + service::utils::jsonQuoted(prefix) + "}";
}

ruvia::task<void> AccessKeyService::update(service::middleware::RequestContext& c, std::string_view id, const UpdateAccessKeyBody& payload) {
    service::common::requireUuid(kInvalidRequestErrorCode, id, "调用配置 ID 无效");
    auto existing = co_await KeyAuthorization::loadKey(c, id);
    if (!existing.deviceIds.empty()) {
        co_await KeyAuthorization::ensureDevicesAccessible(c, existing.deviceIds, false);
    }
    const auto name = trimAccessText(payload.get<"name">()).value_or(existing.name);
    const auto status = trimAccessText(payload.get<"status">()).value_or(existing.status);
    const auto scopes = payload.get<"scopes">() ? accessStringSet(*payload.get<"scopes">()) : std::move(existing.scopes);
    const auto devices = payload.get<"deviceIds">() ? accessDeviceIds(*payload.get<"deviceIds">()) : std::move(existing.deviceIds);
    co_await KeyAuthorization::ensureDevicesAccessible(c, devices, scopes.contains(kScopeCommand));
    co_await ensureKeyNameAvailable(c, name, id);
    const auto expiresAt = payload.is_present<"expiresAt">() ? trimAccessText(payload.get<"expiresAt">()) : existing.expiresAt;
    const auto remark = payload.is_present<"remark">() ? trimAccessText(payload.get<"remark">()) : existing.remark;
    const auto scopeJson = stringArrayJson(scopes);
    const auto expiresAtValue = expiresAt.value_or("");
    const auto remarkValue = remark.value_or("");
    co_await db(c).in_transaction([&](ruvia::db_transaction& transaction) -> ruvia::task<void> {
        auto updateBuilder = transaction.repository<entities::OpenAccessKeyEntity>().update_builder();
        updateBuilder.set(entities::OpenAccessKeyEntity::column<"name">().set(name)).set(entities::OpenAccessKeyEntity::column<"status">().set(status)).set(entities::OpenAccessKeyEntity::column<"scopes">().set(ruvia::db_expr::value(scopeJson).cast(ruvia::db_data_type::jsonb))).set(entities::OpenAccessKeyEntity::column<"expires_at">().set(ruvia::db_expr::null_if(ruvia::db_expr::value(expiresAtValue), ruvia::db_expr::value("")).cast(ruvia::db_data_type::timestamp_tz))).set(entities::OpenAccessKeyEntity::column<"remark">().set(ruvia::db_expr::null_if(ruvia::db_expr::value(remarkValue), ruvia::db_expr::value("")))).set(entities::OpenAccessKeyEntity::column<"updated_at">().set_now()).where((entities::OpenAccessKeyEntity::column<"id">().to_expr() == sql::uuid(id)) && entities::OpenAccessKeyEntity::column<"deleted_at">().is_null());
        (void)co_await updateBuilder.execute();
        if (payload.get<"deviceIds">()) {
            co_await replaceDevices(transaction, id, devices);
        }
        co_await service::system::OutboxService::enqueueConfigEvent(transaction, "access_key", "updated", id, service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>()));
    });
    co_await notifyKeyCommitted(c);
}

ruvia::task<std::string> AccessKeyService::rotate(service::middleware::RequestContext& c, std::string_view id) {
    service::common::requireUuid(kInvalidRequestErrorCode, id, "调用配置 ID 无效");
    const auto existing = co_await KeyAuthorization::loadKey(c, id, "manage");
    if (!existing.deviceIds.empty()) {
        co_await KeyAuthorization::ensureDevicesAccessible(c, existing.deviceIds, existing.scopes.contains(kScopeCommand));
    }
    const auto [rawKey, prefix, keyHash] = issue();
    co_await db(c).in_transaction([&](ruvia::db_transaction& transaction) -> ruvia::task<void> {
        auto updateBuilder = transaction.repository<entities::OpenAccessKeyEntity>().update_builder();
        updateBuilder.set(entities::OpenAccessKeyEntity::column<"access_key_hash">().set(keyHash)).set(entities::OpenAccessKeyEntity::column<"access_key_prefix">().set(prefix)).set(entities::OpenAccessKeyEntity::column<"updated_at">().set_now()).where((entities::OpenAccessKeyEntity::column<"id">().to_expr() == sql::uuid(id)) && entities::OpenAccessKeyEntity::column<"deleted_at">().is_null());
        (void)co_await updateBuilder.execute();
        co_await service::system::OutboxService::enqueueConfigEvent(transaction, "access_key", "rotated", id, service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>()));
    });
    co_await notifyKeyCommitted(c);
    co_return "{\"id\":" + service::utils::jsonQuoted(id) + ",\"name\":" + service::utils::jsonQuoted(existing.name) +
        ",\"accessKey\":" + service::utils::jsonQuoted(rawKey) + ",\"accessKeyPrefix\":" + service::utils::jsonQuoted(prefix) +
        "}";
}

ruvia::task<void> AccessKeyService::remove(service::middleware::RequestContext& c, std::string_view id) {
    service::common::requireUuid(kInvalidRequestErrorCode, id, "调用配置 ID 无效");
    (void)co_await KeyAuthorization::requireKey(c, id, "manage");
    co_await db(c).in_transaction([&](ruvia::db_transaction& transaction) -> ruvia::task<void> {
        auto webhookUpdateBuilder = transaction.repository<entities::OpenWebhookEntity>().update_builder();
        webhookUpdateBuilder.set(entities::OpenWebhookEntity::column<"deleted_at">().set_now()).set(entities::OpenWebhookEntity::column<"updated_at">().set_now()).where((entities::OpenWebhookEntity::column<"access_key_id">().to_expr() == sql::uuid(id)) && entities::OpenWebhookEntity::column<"deleted_at">().is_null());
        (void)co_await webhookUpdateBuilder.execute();
        auto mqttUpdateBuilder = transaction.repository<entities::OpenMqttEntity>().update_builder();
        mqttUpdateBuilder.set(entities::OpenMqttEntity::column<"deleted_at">().set_now()).set(entities::OpenMqttEntity::column<"updated_at">().set_now()).where((entities::OpenMqttEntity::column<"access_key_id">().to_expr() == sql::uuid(id)) && entities::OpenMqttEntity::column<"deleted_at">().is_null());
        (void)co_await mqttUpdateBuilder.execute();
        auto keyUpdateBuilder = transaction.repository<entities::OpenAccessKeyEntity>().update_builder();
        keyUpdateBuilder.set(entities::OpenAccessKeyEntity::column<"deleted_at">().set_now()).set(entities::OpenAccessKeyEntity::column<"updated_at">().set_now()).where((entities::OpenAccessKeyEntity::column<"id">().to_expr() == sql::uuid(id)) && entities::OpenAccessKeyEntity::column<"deleted_at">().is_null());
        (void)co_await keyUpdateBuilder.execute();
        co_await service::system::OutboxService::enqueueConfigEvent(transaction, "access_key", "deleted", id, service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>()));
    });
    co_await notifyKeyCommitted(c);
}

} // namespace service::open_access
