#pragma once

#include <algorithm>
#include <array>
#include <cstdint>
#include <db_executor.h>
#include <db_query.h>
#include <db_repository.h>
#include <iostream>
#include <map>
#include <memory>
#include <model.h>
#include <openssl/rand.h>
#include <optional>
#include <redis_executor.h>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

#include "service/common/database.h"
#include "service/common/http.h"
#include "service/common/message.h"
#include "service/common/timestamp.h"
#include "service/common/uuid.h"
#include "service/modules/alert/alert.entity.h"
#include "service/modules/command/command.service.h"
#include "service/modules/device/device.entity.h"
#include "service/modules/device/device.service.h"
#include "service/modules/open_access/open_access.entity.h"
#include "service/modules/open_access/open_access.types.h"
#include "service/modules/system/outbox/outbox.service.h"
#include "service/utils/crypto.h"
#include "service/utils/json.h"
#include "service/utils/number.h"
#include "service/utils/rpc_client.h"
#include "service/utils/text.h"
#include "service/utils/uuid.h"

namespace service::open_access {

namespace db = service::common::database;

inline std::string generateAccessKey() {
    std::array<unsigned char, 24> random{};
    if (RAND_bytes(random.data(), static_cast<int>(random.size())) != 1) {
        throw std::runtime_error("access-key random generation failed");
    }
    return "ak_" + service::utils::hexEncode(random.data(), random.size());
}

class AccessService final {
  public:
    static AccessService& instance() {
        static thread_local AccessService service;
        return service;
    }

    template <typename Context>
    ruvia::task<std::string> listKeys(Context& c) {
        ruvia::db_query listed;
        const auto keyId = ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"id">(), "key");
        const auto bindingId = ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyDeviceEntity::column_name<"device_id">(), "binding");
        const auto item = ruvia::db_expr::call(
            "jsonb_build_object",
            { db::text("id"), db::text(keyId), db::text("name"), ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"name">(), "key"), db::text("accessKeyPrefix"), ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"access_key_prefix">(), "key"), db::text("status"), ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"status">(), "key"), db::text("scopes"), ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"scopes">(), "key"), db::text("expiresAt"), ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"expires_at">(), "key") }), db::text("lastUsedAt"), ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"last_used_at">(), "key") }), db::text("lastUsedIp"), ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"last_used_ip">(), "key"), db::text("remark"), ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"remark">(), "key"), db::text("createdAt"), ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"created_at">(), "key") }), db::text("updatedAt"), ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"updated_at">(), "key") }), db::text("webhookCount"), ruvia::db_expr::aggregate("count", { ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"id">(), "webhook") }, true), db::text("deviceIds"), ruvia::db_expr::coalesce({ ruvia::db_expr(ruvia::db_expr::aggregate("jsonb_agg", { bindingId }, true)).filter(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::unary(ruvia::db_unary_operator::is_not_null, bindingId)).owned())), emptyJsonArray() }) }
        );
        listed.select({ ruvia::db_expr(item).as("item"), ruvia::db_expr(ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"created_at">(), "key")) })
            .from(service::open_access::entities::OpenAccessKeyEntity::table_name(), "key")
            .join(ruvia::db_join_type::left, service::open_access::entities::OpenAccessKeyDeviceEntity::table_name(), ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyDeviceEntity::column_name<"access_key_id">(), "binding"), ruvia::db_binary_operator::equal, keyId), "binding")
            .join(ruvia::db_join_type::left, service::open_access::entities::OpenWebhookEntity::table_name(), db::andAll(ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"access_key_id">(), "webhook"), ruvia::db_binary_operator::equal, keyId), ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"deleted_at">(), "webhook"))), "webhook")
            .where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"deleted_at">(), "key"))).owned()))
            .group_by({ keyId });
        const std::array<ruvia::db_order_term, 1> keyOrder{ { ruvia::db_order_term{ ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"created_at">(), "listed"),
                                                                                    ruvia::order_direction::desc,
                                                                                    ruvia::db_nulls_order::default_ } } };
        auto queryBuilder = c.db().template repository<service::open_access::entities::OpenAccessKeyEntity>().query_builder("listed");
        queryBuilder.select({ { "item", db::text(ruvia::db_expr::coalesce({ ruvia::db_expr::aggregate("jsonb_agg", { ruvia::db_expr::column("item", "listed") }, false, keyOrder), emptyJsonArray() })) } }).with("listed", listed).from_cte("listed");
        co_return firstJson(co_await queryBuilder.get_raw_many());
    }

    template <typename Context>
    ruvia::task<std::string> deviceOptions(Context& c) {
        const auto actor = co_await service::device::DeviceAccessService::instance().actor(c, c.userId);
        auto queryBuilder = c.db().template repository<service::device::entities::DeviceEntity>().query_builder("scoped_device");
        service::device::DeviceAccessService::addScopedDevicesCtes(queryBuilder, actor);
        const auto params = ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"protocol_params">());
        const auto canCommand = ruvia::db_expr::binary(
            ruvia::db_expr::binary(ruvia::db_expr::column("access_rank"), ruvia::db_binary_operator::greater_equal, db::integer(2)),
            ruvia::db_binary_operator::and_,
            service::device::DeviceAccessService::remoteControlEnabled(params)
        );
        const auto item = ruvia::db_expr::call(
            "jsonb_build_object",
            { db::text("id"), db::text(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">())), db::text("name"), ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"name">()), db::text("deviceCode"), db::jsonText(params, "device_code"), db::text("canCommand"), canCommand }
        );
        const std::array<ruvia::db_order_term, 2> deviceOrder{ { ruvia::db_order_term{ ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"name">()), ruvia::order_direction::asc, ruvia::db_nulls_order::default_ },
                                                                 ruvia::db_order_term{ ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">()), ruvia::order_direction::asc, ruvia::db_nulls_order::default_ } } };

        queryBuilder.select({ { "value0", db::text(ruvia::db_expr::coalesce({ ruvia::db_expr::aggregate("jsonb_agg", { item }, false, deviceOrder), emptyJsonArray() })) } }).from_cte("scoped_device").where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column("access_rank"), ruvia::db_binary_operator::greater, db::integer(0))).owned()));
        co_return firstJson(co_await queryBuilder.get_raw_many());
    }

    template <typename Context>
    ruvia::task<std::string> createKey(Context& c, const CreateAccessKeyBody& payload) {
        const auto name = service::utils::trim(payload.get<"name">().view());
        const auto status = payload.get<"status">()->view();
        const auto scopes = accessStringSet(payload.get<"scopes">());
        const auto devices = accessDeviceIds(payload.get<"deviceIds">());
        co_await ensureDevicesAccessible(c, devices, scopes.contains(kScopeCommand));
        const auto expiresAt = trimAccessText(payload.get<"expiresAt">());
        const auto remark = trimAccessText(payload.get<"remark">());
        co_await ensureKeyNameAvailable(c, name, std::nullopt);

        const auto id = service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>());
        const auto rawKey = service::open_access::generateAccessKey();
        const auto prefix = rawKey.substr(0, 14);
        const auto keyHash = service::utils::sha256(rawKey);
        const auto scopeJson = stringArrayJson(scopes);
        const auto expiresAtValue = expiresAt.value_or("");
        const auto remarkValue = remark.value_or("");
        auto transaction = co_await c.db().begin_transaction();
        const std::array<std::string_view, 9> insertColumns{ service::open_access::entities::OpenAccessKeyEntity::column_name<"id">(), service::open_access::entities::OpenAccessKeyEntity::column_name<"name">(), service::open_access::entities::OpenAccessKeyEntity::column_name<"access_key_prefix">(), service::open_access::entities::OpenAccessKeyEntity::column_name<"access_key_hash">(), service::open_access::entities::OpenAccessKeyEntity::column_name<"status">(), service::open_access::entities::OpenAccessKeyEntity::column_name<"scopes">(), service::open_access::entities::OpenAccessKeyEntity::column_name<"expires_at">(), service::open_access::entities::OpenAccessKeyEntity::column_name<"remark">(), service::open_access::entities::OpenAccessKeyEntity::column_name<"created_by">() };
        auto insertBuilder = transaction.template repository<service::open_access::entities::OpenAccessKeyEntity>().insert_builder();
        ruvia::db_values_builder insertValues(insertColumns);
        insertValues.row({ db::uuid(id), ruvia::db_expr::value(name), ruvia::db_expr::value(prefix), ruvia::db_expr::value(keyHash), ruvia::db_expr::value(status), ruvia::db_expr(ruvia::db_expr::value(scopeJson)).cast(ruvia::db_data_type::jsonb), ruvia::db_expr(ruvia::db_expr::null_if(ruvia::db_expr::value(expiresAtValue), ruvia::db_expr::value(""))).cast(ruvia::db_data_type::timestamp_tz), ruvia::db_expr::null_if(ruvia::db_expr::value(remarkValue), ruvia::db_expr::value("")), db::uuid(c.userId) });
        insertBuilder.insert_from(insertColumns, insertValues.query());
        (void)co_await insertBuilder.execute();
        co_await replaceDevices(transaction, id, devices);
        co_await service::system::OutboxService::enqueueConfigEvent(transaction, "access_key", "created", id, service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>()));
        co_await transaction.commit();
        co_await refreshProjection(c);

        co_return "{\"id\":" + service::utils::jsonQuoted(id) + ",\"name\":" + service::utils::jsonQuoted(name) +
            ",\"status\":" + service::utils::jsonQuoted(status) + ",\"scopes\":" + scopeJson +
            ",\"expiresAt\":" + (expiresAt ? service::utils::jsonQuoted(*expiresAt) : std::string("null")) +
            ",\"deviceIds\":" + stringArrayJson(devices) + ",\"accessKey\":" + service::utils::jsonQuoted(rawKey) +
            ",\"accessKeyPrefix\":" + service::utils::jsonQuoted(prefix) + "}";
    }

    template <typename Context>
    ruvia::task<void> updateKey(Context& c, std::string_view id, const UpdateAccessKeyBody& payload) {
        service::common::requireUuid(19002, id, "调用配置 ID 无效");
        const auto existing = co_await requireKey(c, id);
        const auto name = trimAccessText(payload.get<"name">()).value_or(existing.name);
        const auto status = trimAccessText(payload.get<"status">()).value_or(existing.status);
        const auto scopes = payload.get<"scopes">() ? accessStringSet(*payload.get<"scopes">()) : existing.scopes;
        const auto devices = payload.get<"deviceIds">() ? accessDeviceIds(*payload.get<"deviceIds">()) : existing.deviceIds;
        co_await ensureDevicesAccessible(c, devices, scopes.contains(kScopeCommand));
        co_await ensureKeyNameAvailable(c, name, id);
        const auto expiresAt = payload.is_present<"expiresAt">() ? trimAccessText(payload.get<"expiresAt">()) : existing.expiresAt;
        const auto remark = payload.is_present<"remark">() ? trimAccessText(payload.get<"remark">()) : existing.remark;
        const auto scopeJson = stringArrayJson(scopes);
        const auto expiresAtValue = expiresAt.value_or("");
        const auto remarkValue = remark.value_or("");
        auto transaction = co_await c.db().begin_transaction();
        auto updateBuilder = transaction.template repository<service::open_access::entities::OpenAccessKeyEntity>().update_builder();
        updateBuilder.set({ service::open_access::entities::OpenAccessKeyEntity::column_name<"name">(), ruvia::db_expr::value(name) }).set({ service::open_access::entities::OpenAccessKeyEntity::column_name<"status">(), ruvia::db_expr::value(status) }).set({ service::open_access::entities::OpenAccessKeyEntity::column_name<"scopes">(), ruvia::db_expr(ruvia::db_expr::value(scopeJson)).cast(ruvia::db_data_type::jsonb) }).set({ service::open_access::entities::OpenAccessKeyEntity::column_name<"expires_at">(), ruvia::db_expr(ruvia::db_expr::null_if(ruvia::db_expr::value(expiresAtValue), ruvia::db_expr::value(""))).cast(ruvia::db_data_type::timestamp_tz) }).set({ service::open_access::entities::OpenAccessKeyEntity::column_name<"remark">(), ruvia::db_expr::null_if(ruvia::db_expr::value(remarkValue), ruvia::db_expr::value("")) }).set({ service::open_access::entities::OpenAccessKeyEntity::column_name<"updated_at">(), ruvia::db_expr::call("now") }).where(ruvia::db_predicate(ruvia::db_expr(db::andAll(ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"id">()), ruvia::db_binary_operator::equal, db::uuid(id)), ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"deleted_at">())))).owned()));
        (void)co_await updateBuilder.execute();
        if (payload.get<"deviceIds">()) {
            co_await replaceDevices(transaction, id, devices);
        }
        co_await service::system::OutboxService::enqueueConfigEvent(transaction, "access_key", "updated", id, service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>()));
        co_await transaction.commit();
        co_await refreshProjection(c);
    }

    template <typename Context>
    ruvia::task<std::string> rotateKey(Context& c, std::string_view id) {
        service::common::requireUuid(19002, id, "调用配置 ID 无效");
        const auto existing = co_await requireKey(c, id);
        const auto rawKey = service::open_access::generateAccessKey();
        const auto prefix = rawKey.substr(0, 14);
        const auto keyHash = service::utils::sha256(rawKey);
        auto transaction = co_await c.db().begin_transaction();
        auto updateBuilder = transaction.template repository<service::open_access::entities::OpenAccessKeyEntity>().update_builder();
        updateBuilder.set({ service::open_access::entities::OpenAccessKeyEntity::column_name<"access_key_hash">(), ruvia::db_expr::value(keyHash) }).set({ service::open_access::entities::OpenAccessKeyEntity::column_name<"access_key_prefix">(), ruvia::db_expr::value(prefix) }).set({ service::open_access::entities::OpenAccessKeyEntity::column_name<"updated_at">(), ruvia::db_expr::call("now") }).where(ruvia::db_predicate(ruvia::db_expr(db::andAll(ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"id">()), ruvia::db_binary_operator::equal, db::uuid(id)), ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"deleted_at">())))).owned()));
        (void)co_await updateBuilder.execute();
        co_await service::system::OutboxService::enqueueConfigEvent(transaction, "access_key", "rotated", id, service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>()));
        co_await transaction.commit();
        co_await refreshProjection(c);
        co_return "{\"id\":" + service::utils::jsonQuoted(id) + ",\"name\":" + service::utils::jsonQuoted(existing.name) +
            ",\"accessKey\":" + service::utils::jsonQuoted(rawKey) + ",\"accessKeyPrefix\":" + service::utils::jsonQuoted(prefix) +
            "}";
    }

    template <typename Context>
    ruvia::task<void> removeKey(Context& c, std::string_view id) {
        service::common::requireUuid(19002, id, "调用配置 ID 无效");
        (void)co_await requireKey(c, id);
        auto transaction = co_await c.db().begin_transaction();
        auto webhookUpdateBuilder = transaction.template repository<service::open_access::entities::OpenWebhookEntity>().update_builder();
        webhookUpdateBuilder.set({ service::open_access::entities::OpenWebhookEntity::column_name<"deleted_at">(), ruvia::db_expr::call("now") }).set({ service::open_access::entities::OpenWebhookEntity::column_name<"updated_at">(), ruvia::db_expr::call("now") }).where(ruvia::db_predicate(ruvia::db_expr(db::andAll(ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"access_key_id">()), ruvia::db_binary_operator::equal, db::uuid(id)), ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"deleted_at">())))).owned()));
        (void)co_await webhookUpdateBuilder.execute();
        auto mqttUpdateBuilder = transaction.template repository<service::open_access::entities::OpenMqttEntity>().update_builder();
        mqttUpdateBuilder.set({ service::open_access::entities::OpenMqttEntity::column_name<"deleted_at">(), ruvia::db_expr::call("now") }).set({ service::open_access::entities::OpenMqttEntity::column_name<"updated_at">(), ruvia::db_expr::call("now") }).where(ruvia::db_predicate(ruvia::db_expr(db::andAll(ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"access_key_id">()), ruvia::db_binary_operator::equal, db::uuid(id)), ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"deleted_at">())))).owned()));
        (void)co_await mqttUpdateBuilder.execute();
        auto keyUpdateBuilder = transaction.template repository<service::open_access::entities::OpenAccessKeyEntity>().update_builder();
        keyUpdateBuilder.set({ service::open_access::entities::OpenAccessKeyEntity::column_name<"deleted_at">(), ruvia::db_expr::call("now") }).set({ service::open_access::entities::OpenAccessKeyEntity::column_name<"updated_at">(), ruvia::db_expr::call("now") }).where(ruvia::db_predicate(ruvia::db_expr(db::andAll(ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"id">()), ruvia::db_binary_operator::equal, db::uuid(id)), ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"deleted_at">())))).owned()));
        (void)co_await keyUpdateBuilder.execute();
        co_await service::system::OutboxService::enqueueConfigEvent(transaction, "access_key", "deleted", id, service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>()));
        co_await transaction.commit();
        co_await refreshProjection(c);
    }

    template <typename Context>
    ruvia::task<std::string> listWebhooks(Context& c, const WebhookQueryParams& filters) {
        ruvia::db_query listed;
        const auto webhookId = ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"id">(), "webhook");
        const auto bindingDevice = ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyDeviceEntity::column_name<"device_id">(), "binding");
        const auto item = ruvia::db_expr::call(
            "jsonb_build_object",
            { db::text("id"), db::text(webhookId), db::text("accessKeyId"), db::text(ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"access_key_id">(), "webhook")), db::text("accessKeyName"), ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"name">(), "key"), db::text("name"), ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"name">(), "webhook"), db::text("url"), ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"url">(), "webhook"), db::text("status"), ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"status">(), "webhook"), db::text("timeoutSeconds"), ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"timeout_seconds">(), "webhook"), db::text("skipTlsVerify"), ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"skip_tls_verify">(), "webhook"), db::text("headers"), ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"headers">(), "webhook"), db::text("eventTypes"), ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"event_types">(), "webhook"), db::text("deviceIds"), ruvia::db_expr::coalesce({ ruvia::db_expr(ruvia::db_expr::aggregate("jsonb_agg", { bindingDevice })).filter(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::unary(ruvia::db_unary_operator::is_not_null, bindingDevice)).owned())), emptyJsonArray() }), db::text("hasSecret"), ruvia::db_expr::unary(ruvia::db_unary_operator::is_not_null, ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"secret">(), "webhook")), db::text("lastTriggeredAt"), ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"last_triggered_at">(), "webhook") }), db::text("lastSuccessAt"), ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"last_success_at">(), "webhook") }), db::text("lastFailureAt"), ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"last_failure_at">(), "webhook") }), db::text("lastHttpStatus"), ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"last_http_status">(), "webhook"), db::text("lastError"), ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"last_error">(), "webhook"), db::text("createdAt"), ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"created_at">(), "webhook") }), db::text("updatedAt"), ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"updated_at">(), "webhook") }) }
        );
        listed.select({ ruvia::db_expr(item).as("item"), ruvia::db_expr(ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"created_at">(), "webhook")) })
            .from(service::open_access::entities::OpenWebhookEntity::table_name(), "webhook")
            .join(ruvia::db_join_type::inner, service::open_access::entities::OpenAccessKeyEntity::table_name(), db::andAll(ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"id">(), "key"), ruvia::db_binary_operator::equal, ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"access_key_id">(), "webhook")), ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"deleted_at">(), "key"))), "key")
            .join(ruvia::db_join_type::left, service::open_access::entities::OpenAccessKeyDeviceEntity::table_name(), ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyDeviceEntity::column_name<"access_key_id">(), "binding"), ruvia::db_binary_operator::equal, ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"id">(), "key")), "binding")
            .where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"deleted_at">(), "webhook"))).owned()))
            .group_by({ webhookId, ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"id">(), "key") });
        if (const auto& key = filters.get<"accessKeyId">(); key && !key->view().empty()) {
            service::common::requireUuid(19002, key->view(), "调用配置 ID 无效");
            listed.and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"access_key_id">(), "webhook"), ruvia::db_binary_operator::equal, db::uuid(key->view()))).owned()));
        }
        const std::array<ruvia::db_order_term, 1> webhookOrder{ { ruvia::db_order_term{ ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"created_at">(), "listed"),
                                                                                        ruvia::order_direction::desc,
                                                                                        ruvia::db_nulls_order::default_ } } };
        auto queryBuilder = c.db().template repository<service::open_access::entities::OpenWebhookEntity>().query_builder("listed");
        queryBuilder.select({ { "item", db::text(ruvia::db_expr::coalesce({ ruvia::db_expr::aggregate("jsonb_agg", { ruvia::db_expr::column("item", "listed") }, false, webhookOrder), emptyJsonArray() })) } }).with("listed", listed).from_cte("listed");
        co_return firstJson(co_await queryBuilder.get_raw_many());
    }

    template <typename Context>
    ruvia::task<std::string> createWebhook(Context& c, const CreateWebhookBody& payload) {
        if (const auto& headers = payload.get<"headers">(); headers && !isWebhookHeaders(*headers)) {
            service::common::fail(19002, "自定义 Header 包含非法或保留字段", 400);
        }
        const auto accessKeyId = payload.get<"accessKeyId">().view();
        (void)co_await requireKey(c, accessKeyId);
        const auto name = service::utils::trim(payload.get<"name">().view());
        const auto url = service::utils::trim(payload.get<"url">().view());
        const auto status = payload.get<"status">()->view();
        const auto timeout = payload.get<"timeoutSeconds">()->value_;
        const auto skipTlsVerify = payload.get<"skipTlsVerify">()->value_;
        const std::string headers(payload.get<"headers">() ? payload.get<"headers">()->view() : "{}");
        const auto events = payload.get<"eventTypes">() ? accessStringSet(*payload.get<"eventTypes">()) : std::set<std::string, std::less<>>{ "device.data.reported" };
        const auto secret = trimAccessText(payload.get<"secret">());
        co_await ensureWebhookNameAvailable(c, accessKeyId, name, std::nullopt);
        const auto id = service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>());
        const auto eventJson = stringArrayJson(events);
        const auto secretValue = secret.value_or("");
        auto transaction = co_await c.db().begin_transaction();
        const std::array<std::string_view, 10> insertColumns{ service::open_access::entities::OpenWebhookEntity::column_name<"id">(), service::open_access::entities::OpenWebhookEntity::column_name<"access_key_id">(), service::open_access::entities::OpenWebhookEntity::column_name<"name">(), service::open_access::entities::OpenWebhookEntity::column_name<"url">(), service::open_access::entities::OpenWebhookEntity::column_name<"status">(), service::open_access::entities::OpenWebhookEntity::column_name<"timeout_seconds">(), service::open_access::entities::OpenWebhookEntity::column_name<"skip_tls_verify">(), service::open_access::entities::OpenWebhookEntity::column_name<"headers">(), service::open_access::entities::OpenWebhookEntity::column_name<"event_types">(), service::open_access::entities::OpenWebhookEntity::column_name<"secret">() };
        auto insertBuilder = transaction.template repository<service::open_access::entities::OpenWebhookEntity>().insert_builder();
        ruvia::db_values_builder insertValues(insertColumns);
        insertValues.row({ db::uuid(id), db::uuid(accessKeyId), ruvia::db_expr::value(name), ruvia::db_expr::value(url), ruvia::db_expr::value(status), ruvia::db_expr::value(timeout), ruvia::db_expr::value(skipTlsVerify), ruvia::db_expr(ruvia::db_expr::value(headers)).cast(ruvia::db_data_type::jsonb), ruvia::db_expr(ruvia::db_expr::value(eventJson)).cast(ruvia::db_data_type::jsonb), ruvia::db_expr::null_if(ruvia::db_expr::value(secretValue), ruvia::db_expr::value("")) });
        insertBuilder.insert_from(insertColumns, insertValues.query());
        (void)co_await insertBuilder.execute();
        co_await service::system::OutboxService::enqueueConfigEvent(transaction, "webhook", "created", id, service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>()));
        co_await transaction.commit();
        co_return "{\"id\":" + service::utils::jsonQuoted(id) + ",\"accessKeyId\":" + service::utils::jsonQuoted(accessKeyId) +
            ",\"name\":" + service::utils::jsonQuoted(name) + ",\"url\":" + service::utils::jsonQuoted(url) +
            ",\"status\":" + service::utils::jsonQuoted(status) + ",\"timeoutSeconds\":" + std::to_string(timeout) +
            ",\"skipTlsVerify\":" + (skipTlsVerify ? "true" : "false") +
            ",\"headers\":" + headers + ",\"eventTypes\":" + stringArrayJson(events) +
            ",\"hasSecret\":" + (secret && !secret->empty() ? "true" : "false") + "}";
    }

    template <typename Context>
    ruvia::task<void> updateWebhook(Context& c, std::string_view id, const UpdateWebhookBody& payload) {
        if (const auto& headers = payload.get<"headers">(); headers && !isWebhookHeaders(*headers)) {
            service::common::fail(19002, "自定义 Header 包含非法或保留字段", 400);
        }
        service::common::requireUuid(19002, id, "Webhook ID 无效");
        const auto existing = co_await requireWebhook(c, id);
        const auto accessKeyId = trimAccessText(payload.get<"accessKeyId">()).value_or(existing.accessKeyId);
        (void)co_await requireKey(c, accessKeyId);
        const auto name = trimAccessText(payload.get<"name">()).value_or(existing.name);
        const auto url = trimAccessText(payload.get<"url">()).value_or(existing.url);
        const auto status = trimAccessText(payload.get<"status">()).value_or(existing.status);
        const auto timeout = payload.get<"timeoutSeconds">() ? payload.get<"timeoutSeconds">()->value_ : existing.timeout;
        const auto skipTlsVerify = payload.get<"skipTlsVerify">() ? payload.get<"skipTlsVerify">()->value_ : existing.skipTlsVerify;
        const std::string headers(payload.get<"headers">() ? payload.get<"headers">()->view() : existing.headers);
        const auto events = payload.get<"eventTypes">() ? accessStringSet(*payload.get<"eventTypes">()) : existing.events;
        const auto secret = payload.is_present<"secret">() ? trimAccessText(payload.get<"secret">()) : existing.secret;
        co_await ensureWebhookNameAvailable(c, accessKeyId, name, id);
        const auto eventJson = stringArrayJson(events);
        const auto secretValue = secret.value_or("");
        auto transaction = co_await c.db().begin_transaction();
        auto updateBuilder = transaction.template repository<service::open_access::entities::OpenWebhookEntity>().update_builder();
        updateBuilder.set({ service::open_access::entities::OpenWebhookEntity::column_name<"access_key_id">(), db::uuid(accessKeyId) }).set({ service::open_access::entities::OpenWebhookEntity::column_name<"name">(), ruvia::db_expr::value(name) }).set({ service::open_access::entities::OpenWebhookEntity::column_name<"url">(), ruvia::db_expr::value(url) }).set({ service::open_access::entities::OpenWebhookEntity::column_name<"status">(), ruvia::db_expr::value(status) }).set({ service::open_access::entities::OpenWebhookEntity::column_name<"timeout_seconds">(), ruvia::db_expr::value(timeout) }).set({ service::open_access::entities::OpenWebhookEntity::column_name<"skip_tls_verify">(), ruvia::db_expr::value(skipTlsVerify) }).set({ service::open_access::entities::OpenWebhookEntity::column_name<"headers">(), ruvia::db_expr(ruvia::db_expr::value(headers)).cast(ruvia::db_data_type::jsonb) }).set({ service::open_access::entities::OpenWebhookEntity::column_name<"event_types">(), ruvia::db_expr(ruvia::db_expr::value(eventJson)).cast(ruvia::db_data_type::jsonb) }).set({ service::open_access::entities::OpenWebhookEntity::column_name<"secret">(), ruvia::db_expr::null_if(ruvia::db_expr::value(secretValue), ruvia::db_expr::value("")) }).set({ service::open_access::entities::OpenWebhookEntity::column_name<"updated_at">(), ruvia::db_expr::call("now") }).where(ruvia::db_predicate(ruvia::db_expr(db::andAll(ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"id">()), ruvia::db_binary_operator::equal, db::uuid(id)), ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"deleted_at">())))).owned()));
        (void)co_await updateBuilder.execute();
        co_await service::system::OutboxService::enqueueConfigEvent(transaction, "webhook", "updated", id, service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>()));
        co_await transaction.commit();
    }

    template <typename Context>
    ruvia::task<void> removeWebhook(Context& c, std::string_view id) {
        service::common::requireUuid(19002, id, "Webhook ID 无效");
        (void)co_await requireWebhook(c, id);
        auto transaction = co_await c.db().begin_transaction();
        auto updateBuilder = transaction.template repository<service::open_access::entities::OpenWebhookEntity>().update_builder();
        updateBuilder.set({ service::open_access::entities::OpenWebhookEntity::column_name<"deleted_at">(), ruvia::db_expr::call("now") }).set({ service::open_access::entities::OpenWebhookEntity::column_name<"updated_at">(), ruvia::db_expr::call("now") }).where(ruvia::db_predicate(ruvia::db_expr(db::andAll(ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"id">()), ruvia::db_binary_operator::equal, db::uuid(id)), ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"deleted_at">())))).owned()));
        (void)co_await updateBuilder.execute();
        co_await service::system::OutboxService::enqueueConfigEvent(transaction, "webhook", "deleted", id, service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>()));
        co_await transaction.commit();
    }

    template <typename Context>
    ruvia::task<ruvia::boxed_array<MqttItem>> listMqtt(Context& c, const WebhookQueryParams& filters) {
        auto qBuilder = c.db().template repository<service::open_access::entities::OpenMqttEntity>().query_builder("m");
        qBuilder.select({ { "id", db::text(ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"id">(), "m")) }, { "access_key_id", db::text(ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"access_key_id">(), "m")) }, { "name", ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"name">(), "k") }, { "value3", ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"name">(), "m") }, { "broker_url", ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"broker_url">(), "m") }, { "status", ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"status">(), "m") }, { "timeout_seconds", ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"timeout_seconds">(), "m") }, { "event_types", db::text(ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"event_types">(), "m")) }, { "username", ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"username">(), "m") }, { "password", ruvia::db_expr::case_when({ { ruvia::db_expr::unary(ruvia::db_unary_operator::is_not_null, ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"password">(), "m")), ruvia::db_expr::value("1") } }, ruvia::db_expr::value("0")) }, { "last_triggered_at", ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"last_triggered_at">(), "m") }) }, { "last_success_at", ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"last_success_at">(), "m") }) }, { "last_failure_at", ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"last_failure_at">(), "m") }) }, { "last_error", ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"last_error">(), "m") }, { "created_at", ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"created_at">(), "m") }) }, { "updated_at", ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"updated_at">(), "m") }) } }).template join<service::open_access::entities::OpenAccessKeyEntity>(ruvia::db_join_type::inner, "k", ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"id">(), "k"), ruvia::db_binary_operator::equal, ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"access_key_id">(), "m"))).owned())).where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"deleted_at">(), "m"))).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"deleted_at">(), "k"))).owned())).order_by(ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"created_at">(), "m"), ruvia::order_direction::desc);
        if (const auto& key = filters.get<"accessKeyId">(); key) {
            qBuilder.and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"access_key_id">(), "m"), ruvia::db_binary_operator::equal, db::uuid(key->view()))).owned()));
        }
        const auto rows = co_await qBuilder.get_raw_many();
        ruvia::boxed_array<MqttItem> result;
        for (const auto& row : rows) {
            auto& item = result.emplace_back();
            const auto field = [&row](std::size_t i) {
                return row[i].value().value_or(std::string_view{});
            };
            item.set<"id">(field(0)).template set<"accessKeyId">(field(1)).template set<"accessKeyName">(field(2)).template set<"name">(field(3)).template set<"brokerUrl">(field(4)).template set<"status">(field(5)).template set<"timeoutSeconds">(service::utils::parseInt64(row[6].value()).value_or(5)).template set<"hasPassword">(field(9) == "1").template set<"createdAt">(field(14)).template set<"updatedAt">(field(15));
            ruvia::array<ruvia::string> events;
            for (const auto& event : parseStringArray(field(7))) {
                events.push_back(ruvia::string(event));
            }
            item.set<"eventTypes">(std::move(events));
            const auto nullable = [&]<ruvia::fixed_string Name>(std::size_t index) {
                if (row[index].value()) {
                    item.template set<Name>(*row[index].value());
                } else {
                    item.template set<Name>(nullptr);
                }
            };
            nullable.template operator()<"username">(8);
            nullable.template operator()<"lastTriggeredAt">(10);
            nullable.template operator()<"lastSuccessAt">(11);
            nullable.template operator()<"lastFailureAt">(12);
            nullable.template operator()<"lastError">(13);
        }
        co_return result;
    }

    template <typename Context>
    ruvia::task<void> saveMqtt(Context& c, std::optional<std::string_view> id, const MqttSaveBody& payload) {
        const auto keyId = payload.get<"accessKeyId">().view();
        const auto key = co_await requireKey(c, keyId);
        co_await ensureDevicesAccessible(c, key.deviceIds, false);
        const auto events = accessStringSet(payload.get<"eventTypes">());
        for (const auto& event : events) {
            const auto scope = event.starts_with("device.alert.") ? kScopeAlert : event.starts_with("device.command.") ? kScopeCommand
                                                                                                                       : kScopeRealtime;
            if (!key.scopes.contains(scope)) {
                service::common::fail(19011, "事件超出调用配置的开放权限", 403);
            }
        }
        std::string password;
        if (id) {
            auto currentBuilder = c.db().template repository<service::open_access::entities::OpenMqttEntity>().query_builder();
            currentBuilder.select({ { "password", ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"password">()) } }).where(ruvia::db_predicate(ruvia::db_expr(db::andAll(ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"id">()), ruvia::db_binary_operator::equal, db::uuid(*id)), ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"deleted_at">())))).owned()));
            const auto rows = co_await currentBuilder.get_raw_many();
            if (rows.empty()) {
                service::common::fail(19001, "MQTT 配置不存在", 404);
            }
            password = rows.front()[0].value().value_or(std::string_view{});
        }
        if (payload.template is_present<"password">()) {
            password = payload.get<"password">() ? std::string(payload.get<"password">()->view()) : "";
        }
        const auto username = payload.get<"username">() ? std::string(payload.get<"username">()->view()) : "";
        if (!service::utils::mqtt::validText(username) || password.size() > 65535 || (!password.empty() && username.empty())) {
            service::common::fail(19002, "MQTT 凭据无效；设置密码时必须提供用户名", 400);
        }
        const auto name = service::utils::trim(payload.get<"name">().view());
        auto duplicateBuilder = c.db().template repository<service::open_access::entities::OpenMqttEntity>().query_builder();
        duplicateBuilder.select({ { "value0", ruvia::db_expr::value(1) } }).where(ruvia::db_predicate(ruvia::db_expr(db::andAll(ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"access_key_id">()), ruvia::db_binary_operator::equal, db::uuid(keyId)), ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"name">()), ruvia::db_binary_operator::equal, ruvia::db_expr::value(name)), ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"deleted_at">())))).owned()));
        if (id) {
            duplicateBuilder.and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"id">()), ruvia::db_binary_operator::not_equal, db::uuid(*id))).owned()));
        }
        const auto duplicateRows = co_await duplicateBuilder.get_raw_many();
        if (!duplicateRows.empty()) {
            service::common::fail(19003, "同一调用配置下的 MQTT 名称已存在", 409);
        }
        const auto targetId = id ? std::string(*id) : service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>());
        const auto eventJson = stringArrayJson(events);
        auto transaction = co_await c.db().begin_transaction();
        const auto userValue = ruvia::db_expr::null_if(ruvia::db_expr::value(username), ruvia::db_expr::value(""));
        const auto passwordValue = ruvia::db_expr::null_if(ruvia::db_expr::value(password), ruvia::db_expr::value(""));
        const auto eventValue = ruvia::db_expr(ruvia::db_expr::value(eventJson)).cast(ruvia::db_data_type::jsonb);
        if (id) {
            auto update = transaction.template repository<service::open_access::entities::OpenMqttEntity>().update_builder();
            update.set({ service::open_access::entities::OpenMqttEntity::column_name<"access_key_id">(), db::uuid(keyId) }).set({ service::open_access::entities::OpenMqttEntity::column_name<"name">(), ruvia::db_expr::value(name) }).set({ service::open_access::entities::OpenMqttEntity::column_name<"broker_url">(), ruvia::db_expr::value(payload.get<"brokerUrl">().view()) }).set({ service::open_access::entities::OpenMqttEntity::column_name<"username">(), userValue }).set({ service::open_access::entities::OpenMqttEntity::column_name<"password">(), passwordValue }).set({ service::open_access::entities::OpenMqttEntity::column_name<"status">(), ruvia::db_expr::value(payload.get<"status">()->view()) }).set({ service::open_access::entities::OpenMqttEntity::column_name<"timeout_seconds">(), ruvia::db_expr::value(payload.get<"timeoutSeconds">()->value_) }).set({ service::open_access::entities::OpenMqttEntity::column_name<"event_types">(), eventValue }).set({ service::open_access::entities::OpenMqttEntity::column_name<"updated_at">(), ruvia::db_expr::call("now") }).where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"id">()), ruvia::db_binary_operator::equal, db::uuid(targetId))).owned()));
            (void)co_await update.execute();
        } else {
            const std::array<std::string_view, 9> qColumns{ service::open_access::entities::OpenMqttEntity::column_name<"id">(), service::open_access::entities::OpenMqttEntity::column_name<"access_key_id">(), service::open_access::entities::OpenMqttEntity::column_name<"name">(), service::open_access::entities::OpenMqttEntity::column_name<"broker_url">(), service::open_access::entities::OpenMqttEntity::column_name<"username">(), service::open_access::entities::OpenMqttEntity::column_name<"password">(), service::open_access::entities::OpenMqttEntity::column_name<"status">(), service::open_access::entities::OpenMqttEntity::column_name<"timeout_seconds">(), service::open_access::entities::OpenMqttEntity::column_name<"event_types">() };
            auto qBuilder = transaction.template repository<service::open_access::entities::OpenMqttEntity>().insert_builder();
            ruvia::db_values_builder qValues(qColumns);
            qValues.row({ db::uuid(targetId), db::uuid(keyId), ruvia::db_expr::value(name), ruvia::db_expr::value(payload.get<"brokerUrl">().view()), userValue, passwordValue, ruvia::db_expr::value(payload.get<"status">()->view()), ruvia::db_expr::value(payload.get<"timeoutSeconds">()->value_), eventValue });
            qBuilder.insert_from(qColumns, qValues.query());
            (void)co_await qBuilder.execute();
        }
        co_await service::system::OutboxService::enqueueConfigEvent(transaction, "mqtt", id ? "updated" : "created", targetId, service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>()));
        co_await transaction.commit();
    }

    template <typename Context>
    ruvia::task<void> removeMqtt(Context& c, std::string_view id) {
        auto transaction = co_await c.db().begin_transaction();
        auto qBuilder = transaction.template repository<service::open_access::entities::OpenMqttEntity>().update_builder();
        qBuilder.set({ service::open_access::entities::OpenMqttEntity::column_name<"deleted_at">(), ruvia::db_expr::call("now") }).set({ service::open_access::entities::OpenMqttEntity::column_name<"updated_at">(), ruvia::db_expr::call("now") }).where(ruvia::db_predicate(ruvia::db_expr(db::andAll(ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"id">()), ruvia::db_binary_operator::equal, db::uuid(id)), ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"deleted_at">())))).owned())).returning({ { "id", ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"id">()) } });
        const auto existingRows = co_await qBuilder.get_raw_many();
        if (existingRows.empty()) {
            service::common::fail(19001, "MQTT 配置不存在", 404);
        }
        co_await service::system::OutboxService::enqueueConfigEvent(transaction, "mqtt", "deleted", id, service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>()));
        co_await transaction.commit();
    }

    template <typename Context>
    ruvia::task<std::string> listLogs(Context& c, const AccessLogParams& filters) {
        const auto pageNumber = filters.get<"page">()->value_;
        const auto pageSize = filters.get<"pageSize">()->value_;
        if (pageNumber - 1 > std::numeric_limits<std::int64_t>::max() / pageSize) {
            service::common::fail(19002, "分页超出允许范围", 400);
        }
        const service::common::Page pagination{ pageNumber, pageSize, (pageNumber - 1) * pageSize };
        const auto accessKeyId = trimAccessText(filters.get<"accessKeyId">());
        const auto webhookId = trimAccessText(filters.get<"webhookId">());
        const auto mqttId = trimAccessText(filters.get<"mqttId">());
        const auto deviceId = trimAccessText(filters.get<"deviceId">());
        const auto direction = trimAccessText(filters.get<"direction">());
        const auto action = trimAccessText(filters.get<"action">());
        const auto status = trimAccessText(filters.get<"status">());
        const auto eventType = trimAccessText(filters.get<"eventType">());
        const auto applyFilters = [&](ruvia::db_query& query, std::string_view alias) {
            auto predicate = db::boolean(true);
            const auto addUuid = [&](std::string_view value, std::string_view column) {
                if (!value.empty()) {
                    predicate = ruvia::db_expr::binary(
                        predicate,
                        ruvia::db_binary_operator::and_,
                        ruvia::db_expr::binary(ruvia::db_expr::column(column, alias), ruvia::db_binary_operator::equal, db::uuid(value))
                    );
                }
            };
            const auto addText = [&](const std::optional<std::string_view>& value,
                                     std::string_view column) {
                if (value && !value->empty()) {
                    predicate = ruvia::db_expr::binary(
                        predicate,
                        ruvia::db_binary_operator::and_,
                        ruvia::db_expr::binary(ruvia::db_expr::column(column, alias), ruvia::db_binary_operator::equal, ruvia::db_expr::value(*value))
                    );
                }
            };
            addUuid(accessKeyId.value_or(""), "access_key_id");
            addUuid(webhookId.value_or(""), "webhook_id");
            addUuid(mqttId.value_or(""), "mqtt_id");
            addUuid(deviceId.value_or(""), "device_id");
            addText(direction, "direction");
            addText(action, "action");
            addText(status, "status");
            addText(eventType, "event_type");
            query.where(ruvia::db_predicate(ruvia::db_expr(predicate).owned()));
        };
        ruvia::db_query counted;
        counted.select(ruvia::db_expr(ruvia::db_expr::aggregate("count", { ruvia::db_expr::star() })))
            .from(service::open_access::entities::OpenAccessLogEntity::table_name(), "log");
        applyFilters(counted, "log");
        ruvia::db_query pageRows;
        pageRows.select(ruvia::db_selection::star("log")).from(service::open_access::entities::OpenAccessLogEntity::table_name(), "log");
        applyFilters(pageRows, "log");
        pageRows.order_by(ruvia::db_expr::column(service::open_access::entities::OpenAccessLogEntity::column_name<"created_at">(), "log"), ruvia::order_direction::desc)
            .add_order_by(ruvia::db_expr::column(service::open_access::entities::OpenAccessLogEntity::column_name<"id">(), "log"), ruvia::order_direction::desc)
            .limit(static_cast<std::uint64_t>(pagination.pageSize))
            .offset(static_cast<std::uint64_t>(pagination.offset));
        ruvia::db_query page;
        page.select({ ruvia::db_selection::star("page_rows"), ruvia::db_expr(ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"name">(), "key")).as("access_key_name"), ruvia::db_expr(ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"name">(), "webhook")).as("webhook_name"), ruvia::db_expr(ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"name">(), "mqtt")).as("mqtt_name") })
            .from(pageRows, "page_rows")
            .join(ruvia::db_join_type::left, service::open_access::entities::OpenAccessKeyEntity::table_name(), ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"id">(), "key"), ruvia::db_binary_operator::equal, ruvia::db_expr::column(service::open_access::entities::OpenAccessLogEntity::column_name<"access_key_id">(), "page_rows")), "key")
            .join(ruvia::db_join_type::left, service::open_access::entities::OpenWebhookEntity::table_name(), ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"id">(), "webhook"), ruvia::db_binary_operator::equal, ruvia::db_expr::column(service::open_access::entities::OpenAccessLogEntity::column_name<"webhook_id">(), "page_rows")), "webhook")
            .join(ruvia::db_join_type::left, service::open_access::entities::OpenMqttEntity::table_name(), ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"id">(), "mqtt"), ruvia::db_binary_operator::equal, ruvia::db_expr::column(service::open_access::entities::OpenAccessLogEntity::column_name<"mqtt_id">(), "page_rows")), "mqtt");
        auto queryBuilder = c.db().template repository<service::open_access::entities::OpenAccessLogEntity>().query_builder("page");
        queryBuilder.with("counted", counted).with("page_rows", pageRows).with("page", page);
        const auto total = ruvia::db_expr::subquery(counted);
        const auto item = ruvia::db_expr::call(
            "jsonb_build_object",
            { db::text("id"), db::text(ruvia::db_expr::column(service::open_access::entities::OpenAccessLogEntity::column_name<"id">(), "page")), db::text("accessKeyId"), db::text(ruvia::db_expr::column(service::open_access::entities::OpenAccessLogEntity::column_name<"access_key_id">(), "page")), db::text("accessKeyName"), ruvia::db_expr::column("access_key_name", "page"), db::text("webhookId"), db::text(ruvia::db_expr::column(service::open_access::entities::OpenAccessLogEntity::column_name<"webhook_id">(), "page")), db::text("webhookName"), ruvia::db_expr::column("webhook_name", "page"), db::text("mqttId"), db::text(ruvia::db_expr::column(service::open_access::entities::OpenAccessLogEntity::column_name<"mqtt_id">(), "page")), db::text("mqttName"), ruvia::db_expr::column("mqtt_name", "page"), db::text("direction"), ruvia::db_expr::column(service::open_access::entities::OpenAccessLogEntity::column_name<"direction">(), "page"), db::text("action"), ruvia::db_expr::column(service::open_access::entities::OpenAccessLogEntity::column_name<"action">(), "page"), db::text("eventType"), ruvia::db_expr::column(service::open_access::entities::OpenAccessLogEntity::column_name<"event_type">(), "page"), db::text("status"), ruvia::db_expr::column(service::open_access::entities::OpenAccessLogEntity::column_name<"status">(), "page"), db::text("httpMethod"), ruvia::db_expr::column(service::open_access::entities::OpenAccessLogEntity::column_name<"http_method">(), "page"), db::text("target"), ruvia::db_expr::column(service::open_access::entities::OpenAccessLogEntity::column_name<"target">(), "page"), db::text("requestIp"), ruvia::db_expr::column(service::open_access::entities::OpenAccessLogEntity::column_name<"request_ip">(), "page"), db::text("httpStatus"), ruvia::db_expr::column(service::open_access::entities::OpenAccessLogEntity::column_name<"http_status">(), "page"), db::text("deviceId"), db::text(ruvia::db_expr::column(service::open_access::entities::OpenAccessLogEntity::column_name<"device_id">(), "page")), db::text("deviceCode"), ruvia::db_expr::column(service::open_access::entities::OpenAccessLogEntity::column_name<"device_code">(), "page"), db::text("message"), ruvia::db_expr::column(service::open_access::entities::OpenAccessLogEntity::column_name<"message">(), "page"), db::text("requestPayload"), ruvia::db_expr::column(service::open_access::entities::OpenAccessLogEntity::column_name<"request_payload">(), "page"), db::text("responsePayload"), ruvia::db_expr::column(service::open_access::entities::OpenAccessLogEntity::column_name<"response_payload">(), "page"), db::text("createdAt"), ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::column(service::open_access::entities::OpenAccessLogEntity::column_name<"created_at">(), "page") }) }
        );
        const std::array<ruvia::db_order_term, 2> logOrder{ { ruvia::db_order_term{ ruvia::db_expr::column(service::open_access::entities::OpenAccessLogEntity::column_name<"created_at">(), "page"),
                                                                                    ruvia::order_direction::desc,
                                                                                    ruvia::db_nulls_order::default_ },
                                                              ruvia::db_order_term{ ruvia::db_expr::column(service::open_access::entities::OpenAccessLogEntity::column_name<"id">(), "page"), ruvia::order_direction::desc, ruvia::db_nulls_order::default_ } } };
        const auto list = ruvia::db_expr::coalesce(
            { ruvia::db_expr::aggregate("jsonb_agg", { item }, false, logOrder),
              emptyJsonArray() }
        );
        const auto totalPages = ruvia::db_expr(ruvia::db_expr::call("ceil", { ruvia::db_expr::binary(ruvia::db_expr(total).cast(ruvia::db_data_type::numeric), ruvia::db_binary_operator::divide, ruvia::db_expr(ruvia::db_expr::value(pagination.pageSize)).cast(ruvia::db_data_type::numeric)) })).cast(ruvia::db_data_type::big_int);
        queryBuilder.select({ { "value0", ruvia::db_expr(ruvia::db_expr::call("jsonb_build_object", { db::text("list"), list, db::text("total"), total, db::text("page"), ruvia::db_expr(ruvia::db_expr::value(pagination.page)).cast(ruvia::db_data_type::big_int), db::text("pageSize"), ruvia::db_expr(ruvia::db_expr::value(pagination.pageSize)).cast(ruvia::db_data_type::big_int), db::text("totalPages"), totalPages })).cast(ruvia::db_data_type::text) } }).from_cte("page");
        co_return firstJson(co_await queryBuilder.get_raw_many());
    }

    ruvia::task<AccessSession> authenticate(ruvia::context& c, std::string_view requiredScope) {
        const auto raw = requestAccessKey(c.req());
        if (raw.empty()) {
            service::common::fail(19010, "缺少 X-Access-Key", 401);
        }
        auto projected = co_await loadSession(c, raw);
        if (!projected) {
            service::common::fail(19010, "AccessKey 无效", 401);
        }
        if (projected->status != "enabled") {
            service::common::fail(19011, "AccessKey 已被禁用", 403);
        }
        if (service::message::access::session::expired(*projected, service::message::utcNowMilliseconds())) {
            service::common::fail(19010, "AccessKey 已过期", 401);
        }
        AccessSession session;
        session.id = std::move(projected->id);
        session.name = std::move(projected->name);
        session.scopes = std::move(projected->scopes);
        session.expiresAtMs = projected->expiresAtMs;
        if (!requiredScope.empty() && !session.allows(requiredScope)) {
            service::common::fail(19011, "AccessKey 未开通所需权限", 403);
        }
        session.deviceIds = std::move(projected->deviceIds);
        if (session.deviceIds.empty()) {
            service::common::fail(19011, "AccessKey 未配置可访问设备", 403);
        }
        co_return session;
    }

    ruvia::task<void> audit(ruvia::context& c, std::string_view action, const AccessSession& session, std::string_view deviceId = {}, std::string_view requestPayload = "{}", std::string_view responsePayload = "{}") {
        try {
            service::message::access::AuditRequest payload;
            payload.set<"action">(action)
                .set<"accessKeyId">(session.id)
                .set<"method">(c.req().method())
                .set<"target">(c.req().path())
                .set<"requestIp">(service::common::clientIp(c))
                .set<"httpStatus">(200)
                .set<"deviceId">(deviceId);
            payload.set<"requestPayload">(ruvia::json_value::parse(requestPayload).take_value());
            payload.set<"responsePayload">(ruvia::json_value::parse(responsePayload).take_value());
            (void)co_await service::utils::callRpc(c, "access", "audit", service::message::rpc::encode(payload));
        } catch (...) {
            // Open-access audit is best effort.
        }
    }

    ruvia::task<std::string> publicDevices(ruvia::context& c, const AccessSession& session) {
        const auto pagination = service::common::page(c.req());
        const auto keyword = service::utils::trim(c.req().query("keyword").value_or(""));
        ruvia::db_query visible;
        const auto deviceId = ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">(), "device");
        const auto code = db::jsonText(
            ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"protocol_params">(), "device"),
            "device_code"
        );
        const auto pattern = ruvia::db_expr::binary(
            ruvia::db_expr::binary(db::text("%"), ruvia::db_binary_operator::concat, db::text(keyword)),
            ruvia::db_binary_operator::concat,
            db::text("%")
        );
        const auto keywordFilter = ruvia::db_expr::binary(
            ruvia::db_expr::binary(db::text(keyword), ruvia::db_binary_operator::equal, db::text("")),
            ruvia::db_binary_operator::or_,
            ruvia::db_expr::binary(
                ruvia::db_expr::binary(
                    ruvia::db_expr::binary(db::text(deviceId), ruvia::db_binary_operator::i_like, pattern),
                    ruvia::db_binary_operator::or_,
                    ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"name">(), "device"), ruvia::db_binary_operator::i_like, pattern)
                ),
                ruvia::db_binary_operator::or_,
                ruvia::db_expr::binary(ruvia::db_expr::coalesce({ code, ruvia::db_expr::value("") }), ruvia::db_binary_operator::i_like, pattern)
            )
        );
        visible.select({ ruvia::db_expr(deviceId), ruvia::db_expr(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"name">(), "device")), ruvia::db_expr(code).as("code") })
            .from(service::device::entities::DeviceEntity::table_name(), "device")
            .join(ruvia::db_join_type::inner, service::open_access::entities::OpenAccessKeyDeviceEntity::table_name(), ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyDeviceEntity::column_name<"device_id">(), "binding"), ruvia::db_binary_operator::equal, deviceId), "binding")
            .where(ruvia::db_predicate(ruvia::db_expr(db::andAll(ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyDeviceEntity::column_name<"access_key_id">(), "binding"), ruvia::db_binary_operator::equal, db::uuid(session.id)), ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"deleted_at">(), "device")), keywordFilter)).owned()));
        ruvia::db_query counted;
        counted.select(ruvia::db_expr(ruvia::db_expr::aggregate("count", { ruvia::db_expr::star() }))).from(visible, "visible");
        ruvia::db_query page;
        page.select(ruvia::db_selection::star("visible"))
            .from(visible, "visible")
            .order_by(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"name">(), "visible"))
            .add_order_by(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">(), "visible"))
            .limit(static_cast<std::uint64_t>(pagination.pageSize))
            .offset(static_cast<std::uint64_t>(pagination.offset));
        auto queryBuilder = c.db().template repository<service::device::entities::DeviceEntity>().query_builder("page");
        queryBuilder.with("visible", visible).with("counted", counted).with("page", page);
        const auto item = ruvia::db_expr::call(
            "jsonb_build_object",
            { db::text("id"), db::text(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">(), "page")), db::text("code"), ruvia::db_expr::column("code", "page"), db::text("name"), ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"name">(), "page") }
        );
        const auto total = ruvia::db_expr::subquery(counted);
        const std::array<ruvia::db_order_term, 2> deviceListOrder{ { ruvia::db_order_term{ ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"name">(), "page"), ruvia::order_direction::asc, ruvia::db_nulls_order::default_ },
                                                                     ruvia::db_order_term{ ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">(), "page"), ruvia::order_direction::asc, ruvia::db_nulls_order::default_ } } };
        const auto list = ruvia::db_expr::coalesce(
            { ruvia::db_expr::aggregate("jsonb_agg", { item }, false, deviceListOrder),
              emptyJsonArray() }
        );
        const auto totalPages = ruvia::db_expr(ruvia::db_expr::call("ceil", { ruvia::db_expr::binary(ruvia::db_expr(total).cast(ruvia::db_data_type::numeric), ruvia::db_binary_operator::divide, ruvia::db_expr(ruvia::db_expr::value(pagination.pageSize)).cast(ruvia::db_data_type::numeric)) })).cast(ruvia::db_data_type::big_int);
        queryBuilder.select({ { "value0", ruvia::db_expr(ruvia::db_expr::call("jsonb_build_object", { db::text("list"), list, db::text("total"), total, db::text("page"), ruvia::db_expr(ruvia::db_expr::value(pagination.page)).cast(ruvia::db_data_type::big_int), db::text("pageSize"), ruvia::db_expr(ruvia::db_expr::value(pagination.pageSize)).cast(ruvia::db_data_type::big_int), db::text("totalPages"), totalPages })).cast(ruvia::db_data_type::text) } }).from_cte("page");
        const auto rows = co_await queryBuilder.get_raw_many();
        co_return firstJson(rows);
    }

    ruvia::task<std::string> publicRealtime(ruvia::context& c, const AccessSession& session, std::string_view deviceId) {
        service::common::requireUuid(19002, deviceId, "设备 ID 无效");
        if (!session.allowsDevice(deviceId)) {
            service::common::fail(19011, "AccessKey 无权访问该设备", 403);
        }
        co_return co_await realtimeData(c, deviceId);
    }

    ruvia::task<std::string> publicHistory(ruvia::context& c, const AccessSession& session, std::string_view deviceId) {
        co_await requireSessionDevice(c, session, deviceId);
        const auto start = service::utils::trim(c.req().query("startTime").value_or(""));
        const auto end = service::utils::trim(c.req().query("endTime").value_or(""));
        if (start.empty() || end.empty()) {
            service::common::fail(19002, "startTime 和 endTime 不能为空", 400);
        }
        const auto pagination = service::common::page(c.req());
        try {
            const auto query = publicHistoryQuery(c.db(), deviceId, start, end, pagination.pageSize, pagination.offset, pagination.page);
            const auto rows = co_await query.get_raw_many();
            co_return firstJson(rows);
        } catch (const std::exception&) {
            service::common::fail(19002, "时间范围格式错误", 400);
        }
    }

    ruvia::task<service::device::DeviceCommandCreateDto> publicCommand(ruvia::context& c, const AccessSession& session, const service::device::DeviceCommandBody& body) {
        const auto id = body.get<"deviceId">() ? std::string(body.get<"deviceId">()->view()) : std::string{};
        service::common::requireUuid(19002, id, "设备 ID 无效");
        if (!session.allowsDevice(id)) {
            service::common::fail(19011, "AccessKey 无权控制该设备", 403);
        }
        auto result = co_await service::command::CommandService::instance().createExternal(c, id, body, session.id);
        co_await audit(c, "command", session, id);
        co_return result;
    }

    ruvia::task<std::string> publicAlerts(ruvia::context& c, const AccessSession& session) {
        const auto pagination = service::common::page(c.req());
        std::optional<std::string> deviceFilter;
        if (const auto device = c.req().query("deviceId"); device && !device->empty()) {
            service::common::requireUuid(19002, *device, "设备 ID 无效");
            if (!session.allowsDevice(*device)) {
                service::common::fail(19011, "AccessKey 无权访问该设备", 403);
            }
            deviceFilter = std::string(*device);
        }
        const auto status = c.req().query("status");
        const auto severity = c.req().query("severity");
        const auto applyFilters = [&](ruvia::db_query& query, std::string_view recordAlias, std::string_view bindingAlias) {
            auto predicate = ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyDeviceEntity::column_name<"access_key_id">(), bindingAlias), ruvia::db_binary_operator::equal, db::uuid(session.id));
            if (deviceFilter) {
                predicate = ruvia::db_expr::binary(
                    predicate,
                    ruvia::db_binary_operator::and_,
                    ruvia::db_expr::binary(ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"device_id">(), recordAlias), ruvia::db_binary_operator::equal, db::uuid(*deviceFilter))
                );
            }
            if (status && !status->empty()) {
                predicate = ruvia::db_expr::binary(
                    predicate,
                    ruvia::db_binary_operator::and_,
                    ruvia::db_expr::binary(ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"status">(), recordAlias), ruvia::db_binary_operator::equal, ruvia::db_expr::value(*status))
                );
            }
            if (severity && !severity->empty()) {
                predicate = ruvia::db_expr::binary(
                    predicate,
                    ruvia::db_binary_operator::and_,
                    ruvia::db_expr::binary(ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"severity">(), recordAlias), ruvia::db_binary_operator::equal, ruvia::db_expr::value(*severity))
                );
            }
            query.where(ruvia::db_predicate(ruvia::db_expr(predicate).owned()));
        };
        ruvia::db_query counted;
        counted.select(ruvia::db_expr(ruvia::db_expr::aggregate("count", { ruvia::db_expr::star() })))
            .from(service::alert::entities::OpenAlertRecordEntity::table_name(), "record")
            .join(ruvia::db_join_type::inner, service::open_access::entities::OpenAccessKeyDeviceEntity::table_name(), ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyDeviceEntity::column_name<"device_id">(), "binding"), ruvia::db_binary_operator::equal, ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"device_id">(), "record")), "binding");
        applyFilters(counted, "record", "binding");
        ruvia::db_query pageRows;
        pageRows.select(ruvia::db_selection::star("record"))
            .from(service::alert::entities::OpenAlertRecordEntity::table_name(), "record")
            .join(ruvia::db_join_type::inner, service::open_access::entities::OpenAccessKeyDeviceEntity::table_name(), ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyDeviceEntity::column_name<"device_id">(), "binding"), ruvia::db_binary_operator::equal, ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"device_id">(), "record")), "binding");
        applyFilters(pageRows, "record", "binding");
        pageRows.order_by(ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"triggered_at">(), "record"), ruvia::order_direction::desc)
            .add_order_by(ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"id">(), "record"), ruvia::order_direction::desc)
            .limit(static_cast<std::uint64_t>(pagination.pageSize))
            .offset(static_cast<std::uint64_t>(pagination.offset));
        ruvia::db_query page;
        page.select({ ruvia::db_selection::star("page_rows"), ruvia::db_expr(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"name">(), "device")).as("device_name"), ruvia::db_expr(db::jsonText(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"protocol_params">(), "device"), "device_code")).as("device_code") })
            .from(pageRows, "page_rows")
            .join(ruvia::db_join_type::inner, service::device::entities::DeviceEntity::table_name(), ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">(), "device"), ruvia::db_binary_operator::equal, ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"device_id">(), "page_rows")), "device");
        auto queryBuilder = c.db().template repository<service::alert::entities::OpenAlertRecordEntity>().query_builder("page");
        queryBuilder.with("counted", counted).with("page_rows", pageRows).with("page", page);
        const auto item = ruvia::db_expr::call(
            "jsonb_build_object",
            { db::text("id"), db::text(ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"id">(), "page")), db::text("device"), ruvia::db_expr::call("jsonb_build_object", { db::text("id"), db::text(ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"device_id">(), "page")), db::text("code"), ruvia::db_expr::column("device_code", "page"), db::text("name"), ruvia::db_expr::column("device_name", "page") }), db::text("ruleId"), db::text(ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"rule_id">(), "page")), db::text("severity"), ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"severity">(), "page"), db::text("status"), ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"status">(), "page"), db::text("message"), ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"message">(), "page"), db::text("time"), ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"triggered_at">(), "page") }) }
        );
        const auto total = ruvia::db_expr::subquery(counted);
        const std::array<ruvia::db_order_term, 2> alertOrder{ { ruvia::db_order_term{ ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"triggered_at">(), "page"),
                                                                                      ruvia::order_direction::desc,
                                                                                      ruvia::db_nulls_order::default_ },
                                                                ruvia::db_order_term{ ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"id">(), "page"), ruvia::order_direction::desc, ruvia::db_nulls_order::default_ } } };
        const auto list = ruvia::db_expr::coalesce(
            { ruvia::db_expr::aggregate("jsonb_agg", { item }, false, alertOrder),
              emptyJsonArray() }
        );
        const auto totalPages = ruvia::db_expr(ruvia::db_expr::call("ceil", { ruvia::db_expr::binary(ruvia::db_expr(total).cast(ruvia::db_data_type::numeric), ruvia::db_binary_operator::divide, ruvia::db_expr(ruvia::db_expr::value(pagination.pageSize)).cast(ruvia::db_data_type::numeric)) })).cast(ruvia::db_data_type::big_int);
        queryBuilder.select({ { "value0", ruvia::db_expr(ruvia::db_expr::call("jsonb_build_object", { db::text("list"), list, db::text("total"), total, db::text("page"), ruvia::db_expr(ruvia::db_expr::value(pagination.page)).cast(ruvia::db_data_type::big_int), db::text("pageSize"), ruvia::db_expr(ruvia::db_expr::value(pagination.pageSize)).cast(ruvia::db_data_type::big_int), db::text("totalPages"), totalPages })).cast(ruvia::db_data_type::text) } }).from_cte("page");
        const auto rows = co_await queryBuilder.get_raw_many();
        co_return firstJson(rows);
    }

    template <typename Context>
    ruvia::task<std::string> realtimeData(Context& c, std::string_view deviceId) {
        const auto device = co_await loadRealtimeDevice(c, deviceId);
        if (!device) {
            service::common::fail(19001, "设备不存在", 404);
        }
        const auto latest = co_await c.redis().command("HGETALL", service::message::telemetry::latestKey(device->id));
        std::map<std::string_view, std::string_view, std::less<>> latestFields;
        if (latest.kind() == ruvia::redis_value::kind_type::array) {
            const auto values = latest.array();
            for (std::size_t index = 0; index + 1 < values.size(); index += 2) {
                if (values[index].kind() == ruvia::redis_value::kind_type::string &&
                    values[index + 1].kind() == ruvia::redis_value::kind_type::string) {
                    latestFields.insert_or_assign(values[index].string(), values[index + 1].string());
                }
            }
        } else {
            service::utils::redis::throwValue("read realtime device values", latest);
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
            if (const auto data = latestFields.find(device->points[index].id);
                data != latestFields.end()) {
                {
                    const auto json = ruvia::json_value::parse(data->second).take_value();
                    const auto dataType = json.template get<ruvia::string>("dataType").value();
                    if (const auto current = json.template get<ruvia::json_value>("value").value()) {
                        value = service::message::telemetry::canonicalPointJson(
                            current->view(),
                            dataType ? dataType->view() : std::string_view{}
                        );
                    }
                    if (const auto observed =
                            json.template get<ruvia::int64>("observedAt").value()) {
                        time = service::utils::jsonQuoted(service::common::utcTimestampFromMilliseconds(static_cast<std::int64_t>(*observed)));
                    }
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

  private:
    static ruvia::db_expr emptyJsonArray() {
        return ruvia::db_expr(ruvia::db_expr::value("[]")).cast(ruvia::db_data_type::jsonb);
    }

    template <typename Context>
    static ruvia::task<void> refreshProjection(Context& c) {
        (void)co_await service::utils::callRpc(c, "access", "refresh", "{}");
    }

    static ruvia::task<std::optional<service::message::access::session::Entry>> loadSession(
        ruvia::context& c,
        std::string_view rawKey
    ) {
        static constexpr std::string_view script = R"lua(
local version = redis.call('GET', KEYS[1])
if not version then return nil end
return redis.call('HGET', ARGV[2] .. version, ARGV[1])
)lua";
        const auto keyHash = service::utils::sha256(rawKey);
        const std::string_view keys[]{ service::message::access::session::kActiveVersionKey };
        const std::string_view args[]{ keyHash, service::message::access::session::kVersionPrefix };
        const auto reply = co_await c.redis().eval(script, keys, args);
        if (reply.kind() == ruvia::redis_value::kind_type::null) {
            co_return std::nullopt;
        }
        if (reply.kind() != ruvia::redis_value::kind_type::string) {
            service::utils::redis::throwValue("load projected access session", reply);
        }
        co_return service::message::access::session::decode(reply.string());
    }

    static std::string_view projectionField(
        const ruvia::redis_value& value,
        std::string_view operation,
        std::string_view field
    ) {
        if (value.kind() != ruvia::redis_value::kind_type::array) {
            service::utils::redis::throwValue(operation, value);
        }
        const auto& values = value.array();
        if (values.size() % 2 != 0) {
            service::utils::redis::throwValue(operation, value);
        }
        for (std::size_t index = 0; index < values.size(); index += 2) {
            if (values[index].kind() != ruvia::redis_value::kind_type::string ||
                values[index + 1].kind() != ruvia::redis_value::kind_type::string) {
                service::utils::redis::throwValue(operation, value);
            }
            if (values[index].string() == field) {
                return values[index + 1].string();
            }
        }
        return {};
    }

    static ruvia::task<std::optional<service::message::realtime::Device>> loadRealtimeDevice(
        ruvia::context& c,
        std::string_view deviceId
    ) {
        const auto version = co_await c.redis().get(service::message::projection::kRuntimeActiveVersionKey);
        if (!version) {
            throw std::runtime_error("runtime is not ready");
        }
        const auto deviceKey = service::message::projection::realtimeDeviceKey(*version, deviceId);
        const auto pointsKey = service::message::projection::realtimeDevicePointsKey(*version, deviceId);
        auto pipeline = c.redis().pipeline();
        pipeline.command("HGETALL", deviceKey);
        pipeline.command("LRANGE", pointsKey, "0", "-1");
        const auto replies = co_await std::move(pipeline).exec();
        if (replies.size() != 2) {
            throw std::runtime_error("incomplete realtime device projection reply");
        }
        if (replies[0].kind() != ruvia::redis_value::kind_type::array ||
            replies[0].array().empty()) {
            co_return std::nullopt;
        }

        service::message::realtime::Device result;
        result.id.assign(projectionField(replies[0], "read realtime device metadata", "id"));
        result.code.assign(projectionField(replies[0], "read realtime device metadata", "code"));
        result.name.assign(projectionField(replies[0], "read realtime device metadata", "name"));
        if (result.id.empty()) {
            co_return std::nullopt;
        }
        if (replies[1].kind() != ruvia::redis_value::kind_type::array) {
            service::utils::redis::throwValue("read realtime device points", replies[1]);
        }
        const auto& points = replies[1].array();
        result.points.reserve(points.size());
        for (const auto& point : points) {
            if (point.kind() != ruvia::redis_value::kind_type::string) {
                service::utils::redis::throwValue("read realtime device points", replies[1]);
            }
            auto decoded = service::message::realtime::decodePoint(point.string());
            if (!decoded) {
                throw std::runtime_error("invalid realtime point projection");
            }
            result.points.push_back(std::move(*decoded));
        }
        co_return result;
    }

    struct KeyState final {
        std::string name;
        std::string status;
        std::set<std::string, std::less<>> scopes;
        std::vector<std::string> deviceIds;
        std::optional<std::string> expiresAt;
        std::optional<std::string> remark;
    };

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
    };

    static std::string requestAccessKey(const ruvia::context_request& request) {
        return service::utils::trim(request.header("X-Access-Key").value_or(""));
    }

    template <typename Rows>
    static std::string firstJson(const Rows& rows) {
        if (rows.empty() || rows.front().empty() || !rows.front()[0].value().has_value()) {
            return "[]";
        }
        return std::string(rows.front()[0].value().value_or(std::string_view{}));
    }

    template <typename Range>
    static std::string stringArrayJson(const Range& values) {
        std::string result{ "[" };
        bool first = true;
        for (const auto& value : values) {
            if (!first) {
                result.push_back(',');
            }
            first = false;
            result += service::utils::jsonQuoted(value);
        }
        result.push_back(']');
        return result;
    }

    static std::set<std::string, std::less<>> parseStringArray(std::string_view json) {
        std::set<std::string, std::less<>> result;
        const auto value = ruvia::json_value::parse(json);
        if (!value.has_value() || !value.value().is_array()) {
            return result;
        }
        const auto parsed = value.value().get<ruvia::array<ruvia::string>>();
        if (!parsed) {
            return result;
        }
        for (const auto& item : *parsed) {
            result.emplace(item.view());
        }
        return result;
    }

    template <typename Context>
    ruvia::task<void> ensureDevicesAccessible(Context& c, const std::vector<std::string>& ids, bool requireOperate) {
        const auto actor = co_await service::device::DeviceAccessService::instance().actor(c, c.userId);
        auto queryBuilder = c.db().template repository<service::device::entities::DeviceEntity>().query_builder("scoped_device");
        service::device::DeviceAccessService::addScopedDevicesCtes(queryBuilder, actor);
        std::vector<ruvia::db_expr> deviceIds;
        deviceIds.reserve(ids.size());
        for (const auto& id : ids) {
            deviceIds.push_back(db::uuid(id));
        }

        queryBuilder.select({ { "value0", ruvia::db_expr::aggregate("count", { ruvia::db_expr::star() }) } }).from_cte("scoped_device").where(ruvia::db_predicate(ruvia::db_expr(db::andAll(ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">()), ruvia::db_binary_operator::in, ruvia::db_expr::list(deviceIds)), ruvia::db_expr::binary(ruvia::db_expr::column("access_rank"), ruvia::db_binary_operator::greater_equal, db::integer(requireOperate ? 2 : 1)))).owned()));
        const auto rows = co_await queryBuilder.get_raw_many();
        const auto visible =
            service::utils::parseInt64(
                std::optional<std::string_view>{ rows.front()[0].value().value_or(std::string_view{}) }
            )
                .value_or(-1);
        if (visible != static_cast<std::int64_t>(ids.size())) {
            service::common::fail(19011, requireOperate ? "所选设备中包含无控制权限的设备" : "所选设备中包含无访问权限的设备", 403);
        }
    }

    static ruvia::task<void> replaceDevices(ruvia::db_transaction& transaction, std::string_view keyId, const std::vector<std::string>& devices) {
        auto removeBuilder = transaction.template repository<service::open_access::entities::OpenAccessKeyDeviceEntity>().delete_builder();
        removeBuilder.where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyDeviceEntity::column_name<"access_key_id">()), ruvia::db_binary_operator::equal, db::uuid(keyId))).owned()));
        (void)co_await removeBuilder.execute();
        for (const auto& device : devices) {
            const std::array<std::string_view, 2> insertColumns{ service::open_access::entities::OpenAccessKeyDeviceEntity::column_name<"access_key_id">(), service::open_access::entities::OpenAccessKeyDeviceEntity::column_name<"device_id">() };
            auto insertBuilder = transaction.template repository<service::open_access::entities::OpenAccessKeyDeviceEntity>().insert_builder();
            ruvia::db_values_builder insertValues(insertColumns);
            insertValues.row({ db::uuid(keyId), db::uuid(device) });
            insertBuilder.insert_from(insertColumns, insertValues.query());
            (void)co_await insertBuilder.execute();
        }
    }

    template <typename Context>
    ruvia::task<void> ensureKeyNameAvailable(Context& c, std::string_view name, std::optional<std::string_view> except) {
        auto predicate = db::andAll(
            ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"name">()), ruvia::db_binary_operator::equal, ruvia::db_expr::value(name)),
            ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"deleted_at">()))
        );
        if (except) {
            predicate = ruvia::db_expr::binary(
                predicate,
                ruvia::db_binary_operator::and_,
                ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"id">()), ruvia::db_binary_operator::not_equal, db::uuid(*except))
            );
        }
        auto queryBuilder = c.db().template repository<service::open_access::entities::OpenAccessKeyEntity>().query_builder();
        queryBuilder.select({ { "value0", db::integer(1) } }).where(ruvia::db_predicate(ruvia::db_expr(predicate).owned())).limit(1);
        const auto rows = co_await queryBuilder.get_raw_many();
        if (!rows.empty()) {
            service::common::fail(19003, "调用配置名称已存在", 409);
        }
    }

    template <typename Context>
    ruvia::task<void> ensureWebhookNameAvailable(Context& c, std::string_view accessKeyId, std::string_view name, std::optional<std::string_view> except) {
        auto predicate = db::andAll(
            ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"access_key_id">()), ruvia::db_binary_operator::equal, db::uuid(accessKeyId)),
            ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"name">()), ruvia::db_binary_operator::equal, ruvia::db_expr::value(name)),
            ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"deleted_at">()))
        );
        if (except) {
            predicate = ruvia::db_expr::binary(
                predicate,
                ruvia::db_binary_operator::and_,
                ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"id">()), ruvia::db_binary_operator::not_equal, db::uuid(*except))
            );
        }
        auto queryBuilder = c.db().template repository<service::open_access::entities::OpenWebhookEntity>().query_builder();
        queryBuilder.select({ { "value0", db::integer(1) } }).where(ruvia::db_predicate(ruvia::db_expr(predicate).owned())).limit(1);
        const auto rows = co_await queryBuilder.get_raw_many();
        if (!rows.empty()) {
            service::common::fail(19003, "同一调用配置下的 Webhook 名称已存在", 409);
        }
    }

    template <typename Context>
    ruvia::task<KeyState> requireKey(Context& c, std::string_view id) {
        auto queryBuilder = c.db().template repository<service::open_access::entities::OpenAccessKeyEntity>().query_builder();
        queryBuilder.select({ { "name", ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"name">()) }, { "status", db::text(ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"status">())) }, { "scopes", db::text(ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"scopes">())) }, { "expires_at", ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"expires_at">()) }) }, { "remark", ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"remark">()) } }).where(ruvia::db_predicate(ruvia::db_expr(db::andAll(ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"id">()), ruvia::db_binary_operator::equal, db::uuid(id)), ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"deleted_at">())))).owned())).limit(1);
        const auto rows = co_await queryBuilder.get_raw_many();
        if (rows.empty()) {
            service::common::fail(19001, "调用配置不存在", 404);
        }
        const auto& row = rows.front();
        KeyState state;
        state.name = std::string(row[0].value().value_or(std::string_view{}));
        state.status = std::string(row[1].value().value_or(std::string_view{}));
        state.scopes = parseStringArray(row[2].value().value_or(std::string_view{}));
        if (row[3].value().has_value()) {
            state.expiresAt = std::string(row[3].value().value_or(std::string_view{}));
        }
        if (row[4].value().has_value()) {
            state.remark = std::string(row[4].value().value_or(std::string_view{}));
        }
        auto devicesQueryBuilder = c.db().template repository<service::open_access::entities::OpenAccessKeyDeviceEntity>().query_builder();
        devicesQueryBuilder.select({ { "device_id", db::text(ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyDeviceEntity::column_name<"device_id">())) } }).where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyDeviceEntity::column_name<"access_key_id">()), ruvia::db_binary_operator::equal, db::uuid(id))).owned())).order_by(ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyDeviceEntity::column_name<"device_id">()));
        const auto devices = co_await devicesQueryBuilder.get_raw_many();
        for (const auto& device : devices) {
            state.deviceIds.emplace_back(device[0].value().value_or(std::string_view{}));
        }
        co_return state;
    }

    template <typename Context>
    ruvia::task<WebhookState> requireWebhook(Context& c, std::string_view id) {
        auto queryBuilder = c.db().template repository<service::open_access::entities::OpenWebhookEntity>().query_builder();
        queryBuilder.select({ { "access_key_id", db::text(ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"access_key_id">())) }, { "name", ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"name">()) }, { "url", ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"url">()) }, { "status", db::text(ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"status">())) }, { "timeout_seconds", ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"timeout_seconds">()) }, { "skip_tls_verify", ruvia::db_expr::case_when({ { ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"skip_tls_verify">()), ruvia::db_binary_operator::equal, db::boolean(true)), db::text("1") } }, db::text("0")) }, { "headers", db::text(ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"headers">())) }, { "event_types", db::text(ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"event_types">())) }, { "secret", ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"secret">()) } }).where(ruvia::db_predicate(ruvia::db_expr(db::andAll(ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"id">()), ruvia::db_binary_operator::equal, db::uuid(id)), ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"deleted_at">())))).owned())).limit(1);
        const auto rows = co_await queryBuilder.get_raw_many();
        if (rows.empty()) {
            service::common::fail(19001, "Webhook 不存在", 404);
        }
        const auto& row = rows.front();
        WebhookState state;
        state.accessKeyId = std::string(row[0].value().value_or(std::string_view{}));
        state.name = std::string(row[1].value().value_or(std::string_view{}));
        state.url = std::string(row[2].value().value_or(std::string_view{}));
        state.status = std::string(row[3].value().value_or(std::string_view{}));
        state.timeout =
            service::utils::parseInt64(std::optional<std::string_view>{ row[4].value().value_or(std::string_view{}) })
                .value_or(state.timeout);
        state.skipTlsVerify = row[5].value().value_or(std::string_view{}) == "1";
        state.headers = std::string(row[6].value().value_or(std::string_view{}));
        state.events = parseStringArray(row[7].value().value_or(std::string_view{}));
        if (row[8].value().has_value()) {
            state.secret = std::string(row[8].value().value_or(std::string_view{}));
        }
        co_return state;
    }

    static ruvia::task<void> requireSessionDevice(ruvia::context& c, const AccessSession& session, std::string_view deviceId) {
        service::common::requireUuid(19002, deviceId, "设备 ID 无效");
        if (!session.allowsDevice(deviceId)) {
            service::common::fail(19011, "AccessKey 无权访问该设备", 403);
        }
        auto queryBuilder = c.db().template repository<service::device::entities::DeviceEntity>().query_builder();
        queryBuilder.select({ { "value0", db::integer(1) } }).where(ruvia::db_predicate(ruvia::db_expr(db::andAll(ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">()), ruvia::db_binary_operator::equal, db::uuid(deviceId)), ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"deleted_at">())))).owned())).limit(1);
        const auto rows = co_await queryBuilder.get_raw_many();
        if (rows.empty()) {
            service::common::fail(19001, "设备不存在", 404);
        }
    }

  public:
    // 第三方 /api 历史输出形状（device + points，过滤 JPEG）与 DeviceService::historyQuery 不同，不可复用。
    template <typename Database>
    static auto publicHistoryQuery(Database&& database, std::string_view deviceId, std::string_view start, std::string_view end, std::int64_t pageSize, std::int64_t offset, std::int64_t page)
        -> decltype(database.template repository<service::device::entities::DeviceDataEntity>().query_builder()) {
        const auto timestamp = [](std::string_view value) {
            return ruvia::db_expr(ruvia::db_expr::value(value)).cast(ruvia::db_data_type::timestamp_tz);
        };
        const auto emptyObject = []() {
            return ruvia::db_expr(ruvia::db_expr::value("{}")).cast(ruvia::db_data_type::jsonb);
        };
        const auto emptyArray = []() {
            return ruvia::db_expr(ruvia::db_expr::value("[]")).cast(ruvia::db_data_type::jsonb);
        };

        ruvia::db_query deviceRef;
        const auto deviceParams = ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"protocol_params">(), "device");
        deviceRef
            .select({ ruvia::db_expr(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">(), "device")), ruvia::db_expr(db::jsonText(deviceParams, "device_code")).as("code"), ruvia::db_expr(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"name">(), "device")) })
            .from(service::device::entities::DeviceEntity::table_name(), "device")
            .where(ruvia::db_predicate(ruvia::db_expr(db::andAll(ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">(), "device"), ruvia::db_binary_operator::equal, db::uuid(deviceId)), ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"deleted_at">(), "device")))).owned()));

        ruvia::db_query counted;
        const auto countedData = ruvia::db_expr::column(service::device::entities::DeviceDataEntity::column_name<"data">(), "record");
        counted
            .select(ruvia::db_expr(ruvia::db_expr::aggregate("count", { ruvia::db_expr::star() })))
            .from(service::device::entities::DeviceDataEntity::table_name(), "record")
            .where(ruvia::db_predicate(ruvia::db_expr(db::andAll(ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceDataEntity::column_name<"device_id">(), "record"), ruvia::db_binary_operator::equal, db::uuid(deviceId)), ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceDataEntity::column_name<"report_time">(), "record"), ruvia::db_binary_operator::greater_equal, timestamp(start)), ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceDataEntity::column_name<"report_time">(), "record"), ruvia::db_binary_operator::less_equal, timestamp(end)), ruvia::db_expr::binary(ruvia::db_expr::call("jsonb_typeof", { db::jsonValue(countedData, "values") }), ruvia::db_binary_operator::equal, db::text("object")))).owned()));

        ruvia::db_query filtered;
        const auto filteredData = ruvia::db_expr::column(service::device::entities::DeviceDataEntity::column_name<"data">(), "record");
        filtered
            .select({ ruvia::db_expr(ruvia::db_expr::column(service::device::entities::DeviceDataEntity::column_name<"id">(), "record")), ruvia::db_expr(ruvia::db_expr::column(service::device::entities::DeviceDataEntity::column_name<"report_time">(), "record")), ruvia::db_expr(filteredData) })
            .from(service::device::entities::DeviceDataEntity::table_name(), "record")
            .where(ruvia::db_predicate(ruvia::db_expr(db::andAll(ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceDataEntity::column_name<"device_id">(), "record"), ruvia::db_binary_operator::equal, db::uuid(deviceId)), ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceDataEntity::column_name<"report_time">(), "record"), ruvia::db_binary_operator::greater_equal, timestamp(start)), ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceDataEntity::column_name<"report_time">(), "record"), ruvia::db_binary_operator::less_equal, timestamp(end)), ruvia::db_expr::binary(ruvia::db_expr::call("jsonb_typeof", { db::jsonValue(filteredData, "values") }), ruvia::db_binary_operator::equal, db::text("object")))).owned()))
            .order_by(ruvia::db_expr::column(service::device::entities::DeviceDataEntity::column_name<"report_time">(), "record"), ruvia::order_direction::desc)
            .add_order_by(ruvia::db_expr::column(service::device::entities::DeviceDataEntity::column_name<"id">(), "record"), ruvia::order_direction::desc)
            .limit(static_cast<std::uint64_t>(pageSize))
            .offset(static_cast<std::uint64_t>(offset));

        ruvia::db_query normalizedValues;
        const auto normalizedPoint = ruvia::db_expr::column("value", "point");
        const auto normalizedPointValue = db::jsonValue(
            normalizedPoint,
            "value"
        );
        const auto pointObject = db::andAll(
            ruvia::db_expr::binary(ruvia::db_expr::call("jsonb_typeof", { normalizedPoint }), ruvia::db_binary_operator::equal, db::text("object")),
            ruvia::db_expr::binary(ruvia::db_expr::call("jsonb_typeof", { normalizedPointValue }), ruvia::db_binary_operator::equal, db::text("boolean"))
        );
        const auto pointBoolean = ruvia::db_expr(db::jsonText(normalizedPoint, "value")).cast(ruvia::db_data_type::boolean);
        const auto pointNumber = ruvia::db_expr::case_when(
            { { pointBoolean,
                ruvia::db_expr(ruvia::db_expr::value(1)).cast(ruvia::db_data_type::integer) } },
            ruvia::db_expr(ruvia::db_expr::value(0)).cast(ruvia::db_data_type::integer)
        );
        const auto pointPath = ruvia::db_expr(ruvia::db_expr::array({ db::text("value") })).cast(ruvia::db_type_definition{ .data_type_ = ruvia::db_data_type::text, .array_ = true });
        const auto normalizedPointValueExpr = ruvia::db_expr::case_when(
            { { pointObject,
                ruvia::db_expr::call(
                    "jsonb_set",
                    { normalizedPoint, pointPath, ruvia::db_expr::call("to_jsonb", { pointNumber }), ruvia::db_expr(ruvia::db_expr::value(false)).cast(ruvia::db_data_type::boolean) }
                ) } },
            normalizedPoint
        );
        const std::array<ruvia::db_source_column, 2> sourceColumns1{ { { .name_ = "key" }, { .name_ = "value" } } };
        normalizedValues
            .select(ruvia::db_expr(ruvia::db_expr::aggregate("jsonb_object_agg", { ruvia::db_expr::column("key", "point"), normalizedPointValueExpr })))
            .from_function(
                ruvia::db_expr::call(
                    "jsonb_each",
                    { ruvia::db_expr::coalesce(
                        { db::jsonValue(
                              ruvia::db_expr::column(service::device::entities::DeviceDataEntity::column_name<"data">(), "filtered"),
                              "values"
                          ),
                          emptyObject() }
                    ) }
                ),
                "point",
                { .lateral_ = true,
                  .columns_ = sourceColumns1 }
            );
        ruvia::db_query normalized;
        normalized
            .select({ ruvia::db_selection::star("filtered"), ruvia::db_expr(ruvia::db_expr::coalesce({ ruvia::db_expr::subquery(normalizedValues), emptyObject() })).as("normalized_values") })
            .from(filtered, "filtered");

        ruvia::db_query items;
        const auto point = ruvia::db_expr::column("value", "point");
        const auto pointValue = db::jsonValue(
            point,
            "value"
        );
        const auto normalizedData = ruvia::db_expr::column(service::device::entities::DeviceDataEntity::column_name<"data">(), "normalized");
        const auto itemPointBoolean = ruvia::db_expr(db::jsonText(point, "value")).cast(ruvia::db_data_type::boolean);
        const auto itemPointNumber = ruvia::db_expr::case_when(
            { { itemPointBoolean, ruvia::db_expr(ruvia::db_expr::value(1)).cast(ruvia::db_data_type::integer) } },
            ruvia::db_expr(ruvia::db_expr::value(0)).cast(ruvia::db_data_type::integer)
        );
        const auto itemPoint = ruvia::db_expr::call(
            "jsonb_build_object",
            { db::text("id"), ruvia::db_expr::column("key", "point"), db::text("name"), ruvia::db_expr::coalesce({ db::jsonText(point, "name"), ruvia::db_expr::column("key", "point") }), db::text("value"), ruvia::db_expr::case_when({ { ruvia::db_expr::binary(ruvia::db_expr::call("jsonb_typeof", { pointValue }), ruvia::db_binary_operator::equal, db::text("boolean")), ruvia::db_expr::call("to_jsonb", { itemPointNumber }) } }, pointValue), db::text("unit"), ruvia::db_expr::coalesce({ db::jsonText(point, "unit"), db::text("") }), db::text("time"), ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::column(service::device::entities::DeviceDataEntity::column_name<"report_time">(), "normalized") }) }
        );
        const std::array<ruvia::db_order_term, 1> pointOrder{ { ruvia::db_order_term{ ruvia::db_expr::column("key", "point"), ruvia::order_direction::asc, ruvia::db_nulls_order::default_ } } };
        const auto points = ruvia::db_expr::coalesce(
            { ruvia::db_expr(ruvia::db_expr::aggregate("jsonb_agg", { itemPoint }, false, pointOrder)).filter(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::unary(ruvia::db_unary_operator::is_not_null, ruvia::db_expr::column("key", "point"))).owned())),
              emptyArray() }
        );
        const auto item = ruvia::db_expr::call(
            "jsonb_build_object",
            { db::text("device"),
              ruvia::db_expr::call("jsonb_build_object", { db::text("id"), ruvia::db_expr(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">(), "device_ref")).cast(ruvia::db_data_type::uuid), db::text("code"), ruvia::db_expr::column("code", "device_ref"), db::text("name"), ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"name">(), "device_ref") }),
              db::text("points"),
              points }
        );
        const std::array<ruvia::db_source_column, 2> sourceColumns2{ { { .name_ = "key" }, { .name_ = "value" } } };
        items
            .select({ ruvia::db_expr(ruvia::db_expr::column(service::device::entities::DeviceDataEntity::column_name<"report_time">(), "normalized")), ruvia::db_expr(ruvia::db_expr::column(service::device::entities::DeviceDataEntity::column_name<"id">(), "normalized")), ruvia::db_expr(item).as("item") })
            .from(normalized, "normalized")
            .join(ruvia::db_join_type::cross, "device_ref", {}, "device_ref")
            .join_function(
                ruvia::db_join_type::left,
                ruvia::db_expr::call("jsonb_each", { db::jsonValue(normalizedData, "values") }),
                ruvia::db_expr::binary(
                    ruvia::db_expr::coalesce({ db::jsonText(point, "type"), db::text("") }),
                    ruvia::db_binary_operator::not_equal,
                    db::text("JPEG")
                ),
                "point",
                { .lateral_ = true,
                  .columns_ = sourceColumns2 }
            )
            .group_by({ ruvia::db_expr::column(service::device::entities::DeviceDataEntity::column_name<"report_time">(), "normalized"), ruvia::db_expr::column(service::device::entities::DeviceDataEntity::column_name<"id">(), "normalized"), ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">(), "device_ref"), ruvia::db_expr::column("code", "device_ref"), ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"name">(), "device_ref") });

        auto queryBuilder = database.template repository<service::device::entities::DeviceDataEntity>().query_builder("items");
        queryBuilder.with("device_ref", deviceRef).with("counted", counted).with("filtered", filtered).with("normalized", normalized).with("items", items);
        const auto total = ruvia::db_expr::coalesce(
            { ruvia::db_expr::subquery(counted), ruvia::db_expr(ruvia::db_expr::value(0)).cast(ruvia::db_data_type::big_int) }
        );
        const std::array<ruvia::db_order_term, 2> historyOrder{ { ruvia::db_order_term{ ruvia::db_expr::column(service::device::entities::DeviceDataEntity::column_name<"report_time">(), "items"),
                                                                                        ruvia::order_direction::desc,
                                                                                        ruvia::db_nulls_order::default_ },
                                                                  ruvia::db_order_term{ ruvia::db_expr::column(service::device::entities::DeviceDataEntity::column_name<"id">(), "items"), ruvia::order_direction::desc, ruvia::db_nulls_order::default_ } } };
        const auto list = ruvia::db_expr::coalesce(
            { ruvia::db_expr::aggregate(
                  "jsonb_agg",
                  { ruvia::db_expr::column("item", "items") },
                  false,
                  historyOrder
              ),
              emptyArray() }
        );
        const auto totalPages = ruvia::db_expr(ruvia::db_expr::call("ceil", { ruvia::db_expr::binary(ruvia::db_expr(total).cast(ruvia::db_data_type::numeric), ruvia::db_binary_operator::divide, ruvia::db_expr(ruvia::db_expr::value(pageSize)).cast(ruvia::db_data_type::numeric)) })).cast(ruvia::db_data_type::big_int);
        queryBuilder.select({ { "value0", ruvia::db_expr(ruvia::db_expr::call("jsonb_build_object", { db::text("list"), list, db::text("total"), total, db::text("page"), ruvia::db_expr(ruvia::db_expr::value(page)).cast(ruvia::db_data_type::big_int), db::text("pageSize"), ruvia::db_expr(ruvia::db_expr::value(pageSize)).cast(ruvia::db_data_type::big_int), db::text("totalPages"), totalPages })).cast(ruvia::db_data_type::text) } }).from_cte("items");
        return queryBuilder;
    }
};

} // namespace service::open_access
