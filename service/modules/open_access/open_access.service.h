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
#include <memory_resource>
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
        const auto keyId = ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"id">(), "key").expression(listed);
        const auto bindingId = ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyDeviceEntity::column_name<"device_id">(), "binding").expression(listed);
        const auto item = ruvia::db_expr::call(
                              "jsonb_build_object",
                              { db::text(listed, "id"), db::text(listed, keyId), db::text(listed, "name"), ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"name">(), "key").expression(listed), db::text(listed, "accessKeyPrefix"), ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"access_key_prefix">(), "key").expression(listed), db::text(listed, "status"), ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"status">(), "key").expression(listed), db::text(listed, "scopes"), ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"scopes">(), "key").expression(listed), db::text(listed, "expiresAt"), ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"expires_at">(), "key").expression(listed) }).expression(listed), db::text(listed, "lastUsedAt"), ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"last_used_at">(), "key").expression(listed) }).expression(listed), db::text(listed, "lastUsedIp"), ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"last_used_ip">(), "key").expression(listed), db::text(listed, "remark"), ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"remark">(), "key").expression(listed), db::text(listed, "createdAt"), ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"created_at">(), "key").expression(listed) }).expression(listed), db::text(listed, "updatedAt"), ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"updated_at">(), "key").expression(listed) }).expression(listed), db::text(listed, "webhookCount"), ruvia::db_expr::aggregate("count", { ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"id">(), "webhook").expression(listed) }, true).expression(listed), db::text(listed, "deviceIds"), ruvia::db_expr::coalesce({ ruvia::db_expr(ruvia::db_expr::aggregate("jsonb_agg", { bindingId }, true).expression(listed)).filter(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::unary(ruvia::db_unary_operator::is_not_null, bindingId).expression(listed)).owned())).expression(listed), emptyJsonArray(listed) }).expression(listed) }
        )
                              .expression(listed);
        listed.select({ ruvia::db_expr(item).as("item"), ruvia::db_expr(ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"created_at">(), "key").expression(listed)) })
            .from(service::open_access::entities::OpenAccessKeyEntity::table_name(), "key")
            .join(ruvia::db_join_type::left, service::open_access::entities::OpenAccessKeyDeviceEntity::table_name(), ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyDeviceEntity::column_name<"access_key_id">(), "binding").expression(listed), ruvia::db_binary_operator::equal, keyId).expression(listed), "binding")
            .join(ruvia::db_join_type::left, service::open_access::entities::OpenWebhookEntity::table_name(), db::andAll(listed, ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"access_key_id">(), "webhook").expression(listed), ruvia::db_binary_operator::equal, keyId).expression(listed), ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"deleted_at">(), "webhook").expression(listed)).expression(listed)), "webhook")
            .where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"deleted_at">(), "key").expression(listed)).expression(listed)).owned()))
            .group_by({ keyId });
        ruvia::db_query query;
        const std::array<ruvia::db_order_term, 1> keyOrder{ { ruvia::db_order_term{ ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"created_at">(), "listed").expression(query),
                                                                                    ruvia::order_direction::desc,
                                                                                    ruvia::db_nulls_order::default_ } } };
        auto queryBuilder = c.db().template repository<service::open_access::entities::OpenAccessKeyEntity>().query_builder("listed");
        queryBuilder.select({ { "item", db::text(query, ruvia::db_expr::coalesce({ ruvia::db_expr::aggregate("jsonb_agg", { ruvia::db_expr::column("item", "listed").expression(query) }, false, keyOrder).expression(query), emptyJsonArray(query) }).expression(query)) } }).with("listed", listed).from_cte("listed");
        co_return firstJson(co_await queryBuilder.get_raw_many());
    }

    template <typename Context>
    ruvia::task<std::string> deviceOptions(Context& c) {
        const auto actor = co_await service::device::DeviceAccessService::instance().actor(c, c.userId);
        ruvia::db_query query;
        auto queryBuilder = c.db().template repository<service::device::entities::DeviceEntity>().query_builder("scoped_device");
        service::device::DeviceAccessService::addScopedDevicesCtes(queryBuilder, query, actor);
        const auto params = ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"protocol_params">()).expression(query);
        const auto canCommand = ruvia::db_expr::binary(
                                    ruvia::db_expr::binary(ruvia::db_expr::column("access_rank").expression(query), ruvia::db_binary_operator::greater_equal, db::integer(query, 2)).expression(query),
                                    ruvia::db_binary_operator::and_,
                                    service::device::DeviceAccessService::remoteControlEnabled(query, params)
        )
                                    .expression(query);
        const auto item = ruvia::db_expr::call(
                              "jsonb_build_object",
                              { db::text(query, "id"), db::text(query, ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">()).expression(query)), db::text(query, "name"), ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"name">()).expression(query), db::text(query, "deviceCode"), db::jsonText(query, params, "device_code"), db::text(query, "canCommand"), canCommand }
        )
                              .expression(query);
        const std::array<ruvia::db_order_term, 2> deviceOrder{ { ruvia::db_order_term{ ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"name">()).expression(query), ruvia::order_direction::asc, ruvia::db_nulls_order::default_ },
                                                                 ruvia::db_order_term{ ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">()).expression(query), ruvia::order_direction::asc, ruvia::db_nulls_order::default_ } } };

        queryBuilder.select({ { "value0", db::text(query, ruvia::db_expr::coalesce({ ruvia::db_expr::aggregate("jsonb_agg", { item }, false, deviceOrder).expression(query), emptyJsonArray(query) }).expression(query)) } }).from_cte("scoped_device").where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column("access_rank").expression(query), ruvia::db_binary_operator::greater, db::integer(query, 0)).expression(query)).owned()));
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
        ruvia::db_query insert;
        const std::array<std::string_view, 9> insertColumns{ service::open_access::entities::OpenAccessKeyEntity::column_name<"id">(), service::open_access::entities::OpenAccessKeyEntity::column_name<"name">(), service::open_access::entities::OpenAccessKeyEntity::column_name<"access_key_prefix">(), service::open_access::entities::OpenAccessKeyEntity::column_name<"access_key_hash">(), service::open_access::entities::OpenAccessKeyEntity::column_name<"status">(), service::open_access::entities::OpenAccessKeyEntity::column_name<"scopes">(), service::open_access::entities::OpenAccessKeyEntity::column_name<"expires_at">(), service::open_access::entities::OpenAccessKeyEntity::column_name<"remark">(), service::open_access::entities::OpenAccessKeyEntity::column_name<"created_by">() };
        auto insertBuilder = transaction.template repository<service::open_access::entities::OpenAccessKeyEntity>().insert_builder();
        ruvia::db_values_builder insertValues(insertColumns);
        insertValues.row({ db::uuid(insert, id), ruvia::db_expr::value(name).expression(insert), ruvia::db_expr::value(prefix).expression(insert), ruvia::db_expr::value(keyHash).expression(insert), ruvia::db_expr::value(status).expression(insert), ruvia::db_expr(ruvia::db_expr::value(scopeJson).expression(insert)).cast(ruvia::db_data_type::jsonb).expression(insert), ruvia::db_expr(ruvia::db_expr::null_if(ruvia::db_expr::value(expiresAtValue).expression(insert), ruvia::db_expr::value("").expression(insert)).expression(insert)).cast(ruvia::db_data_type::timestamp_tz).expression(insert), ruvia::db_expr::null_if(ruvia::db_expr::value(remarkValue).expression(insert), ruvia::db_expr::value("").expression(insert)).expression(insert), db::uuid(insert, c.userId) });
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
        co_await ensureKeyNameAvailable(c, name, std::string(id));
        const auto expiresAt = payload.is_present<"expiresAt">() ? trimAccessText(payload.get<"expiresAt">()) : existing.expiresAt;
        const auto remark = payload.is_present<"remark">() ? trimAccessText(payload.get<"remark">()) : existing.remark;
        const auto scopeJson = stringArrayJson(scopes);
        const auto expiresAtValue = expiresAt.value_or("");
        const auto remarkValue = remark.value_or("");
        auto transaction = co_await c.db().begin_transaction();
        ruvia::db_query update;
        auto updateBuilder = transaction.template repository<service::open_access::entities::OpenAccessKeyEntity>().update_builder();
        updateBuilder.set({ service::open_access::entities::OpenAccessKeyEntity::column_name<"name">(), ruvia::db_expr::value(name).expression(update) }).set({ service::open_access::entities::OpenAccessKeyEntity::column_name<"status">(), ruvia::db_expr::value(status).expression(update) }).set({ service::open_access::entities::OpenAccessKeyEntity::column_name<"scopes">(), ruvia::db_expr(ruvia::db_expr::value(scopeJson).expression(update)).cast(ruvia::db_data_type::jsonb).expression(update) }).set({ service::open_access::entities::OpenAccessKeyEntity::column_name<"expires_at">(), ruvia::db_expr(ruvia::db_expr::null_if(ruvia::db_expr::value(expiresAtValue).expression(update), ruvia::db_expr::value("").expression(update)).expression(update)).cast(ruvia::db_data_type::timestamp_tz).expression(update) }).set({ service::open_access::entities::OpenAccessKeyEntity::column_name<"remark">(), ruvia::db_expr::null_if(ruvia::db_expr::value(remarkValue).expression(update), ruvia::db_expr::value("").expression(update)).expression(update) }).set({ service::open_access::entities::OpenAccessKeyEntity::column_name<"updated_at">(), ruvia::db_expr::call("now").expression(update) }).where(ruvia::db_predicate(ruvia::db_expr(db::andAll(update, ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"id">()).expression(update), ruvia::db_binary_operator::equal, db::uuid(update, id)).expression(update), ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"deleted_at">()).expression(update)).expression(update))).owned()));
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
        ruvia::db_query update;
        auto updateBuilder = transaction.template repository<service::open_access::entities::OpenAccessKeyEntity>().update_builder();
        updateBuilder.set({ service::open_access::entities::OpenAccessKeyEntity::column_name<"access_key_hash">(), ruvia::db_expr::value(keyHash).expression(update) }).set({ service::open_access::entities::OpenAccessKeyEntity::column_name<"access_key_prefix">(), ruvia::db_expr::value(prefix).expression(update) }).set({ service::open_access::entities::OpenAccessKeyEntity::column_name<"updated_at">(), ruvia::db_expr::call("now").expression(update) }).where(ruvia::db_predicate(ruvia::db_expr(db::andAll(update, ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"id">()).expression(update), ruvia::db_binary_operator::equal, db::uuid(update, id)).expression(update), ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"deleted_at">()).expression(update)).expression(update))).owned()));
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
        ruvia::db_query webhookUpdate;
        auto webhookUpdateBuilder = transaction.template repository<service::open_access::entities::OpenWebhookEntity>().update_builder();
        webhookUpdateBuilder.set({ service::open_access::entities::OpenWebhookEntity::column_name<"deleted_at">(), ruvia::db_expr::call("now").expression(webhookUpdate) }).set({ service::open_access::entities::OpenWebhookEntity::column_name<"updated_at">(), ruvia::db_expr::call("now").expression(webhookUpdate) }).where(ruvia::db_predicate(ruvia::db_expr(db::andAll(webhookUpdate, ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"access_key_id">()).expression(webhookUpdate), ruvia::db_binary_operator::equal, db::uuid(webhookUpdate, id)).expression(webhookUpdate), ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"deleted_at">()).expression(webhookUpdate)).expression(webhookUpdate))).owned()));
        (void)co_await webhookUpdateBuilder.execute();
        ruvia::db_query mqttUpdate;
        auto mqttUpdateBuilder = transaction.template repository<service::open_access::entities::OpenMqttEntity>().update_builder();
        mqttUpdateBuilder.set({ service::open_access::entities::OpenMqttEntity::column_name<"deleted_at">(), ruvia::db_expr::call("now").expression(mqttUpdate) }).set({ service::open_access::entities::OpenMqttEntity::column_name<"updated_at">(), ruvia::db_expr::call("now").expression(mqttUpdate) }).where(ruvia::db_predicate(ruvia::db_expr(db::andAll(mqttUpdate, ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"access_key_id">()).expression(mqttUpdate), ruvia::db_binary_operator::equal, db::uuid(mqttUpdate, id)).expression(mqttUpdate), ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"deleted_at">()).expression(mqttUpdate)).expression(mqttUpdate))).owned()));
        (void)co_await mqttUpdateBuilder.execute();
        ruvia::db_query keyUpdate;
        auto keyUpdateBuilder = transaction.template repository<service::open_access::entities::OpenAccessKeyEntity>().update_builder();
        keyUpdateBuilder.set({ service::open_access::entities::OpenAccessKeyEntity::column_name<"deleted_at">(), ruvia::db_expr::call("now").expression(keyUpdate) }).set({ service::open_access::entities::OpenAccessKeyEntity::column_name<"updated_at">(), ruvia::db_expr::call("now").expression(keyUpdate) }).where(ruvia::db_predicate(ruvia::db_expr(db::andAll(keyUpdate, ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"id">()).expression(keyUpdate), ruvia::db_binary_operator::equal, db::uuid(keyUpdate, id)).expression(keyUpdate), ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"deleted_at">()).expression(keyUpdate)).expression(keyUpdate))).owned()));
        (void)co_await keyUpdateBuilder.execute();
        co_await service::system::OutboxService::enqueueConfigEvent(transaction, "access_key", "deleted", id, service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>()));
        co_await transaction.commit();
        co_await refreshProjection(c);
    }

    template <typename Context>
    ruvia::task<std::string> listWebhooks(Context& c, const WebhookQueryParams& filters) {
        ruvia::db_query listed;
        const auto webhookId = ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"id">(), "webhook").expression(listed);
        const auto bindingDevice = ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyDeviceEntity::column_name<"device_id">(), "binding").expression(listed);
        const auto item = ruvia::db_expr::call(
                              "jsonb_build_object",
                              { db::text(listed, "id"), db::text(listed, webhookId), db::text(listed, "accessKeyId"), db::text(listed, ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"access_key_id">(), "webhook").expression(listed)), db::text(listed, "accessKeyName"), ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"name">(), "key").expression(listed), db::text(listed, "name"), ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"name">(), "webhook").expression(listed), db::text(listed, "url"), ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"url">(), "webhook").expression(listed), db::text(listed, "status"), ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"status">(), "webhook").expression(listed), db::text(listed, "timeoutSeconds"), ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"timeout_seconds">(), "webhook").expression(listed), db::text(listed, "skipTlsVerify"), ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"skip_tls_verify">(), "webhook").expression(listed), db::text(listed, "headers"), ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"headers">(), "webhook").expression(listed), db::text(listed, "eventTypes"), ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"event_types">(), "webhook").expression(listed), db::text(listed, "deviceIds"), ruvia::db_expr::coalesce({ ruvia::db_expr(ruvia::db_expr::aggregate("jsonb_agg", { bindingDevice }).expression(listed)).filter(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::unary(ruvia::db_unary_operator::is_not_null, bindingDevice).expression(listed)).owned())).expression(listed), emptyJsonArray(listed) }).expression(listed), db::text(listed, "hasSecret"), ruvia::db_expr::unary(ruvia::db_unary_operator::is_not_null, ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"secret">(), "webhook").expression(listed)).expression(listed), db::text(listed, "lastTriggeredAt"), ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"last_triggered_at">(), "webhook").expression(listed) }).expression(listed), db::text(listed, "lastSuccessAt"), ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"last_success_at">(), "webhook").expression(listed) }).expression(listed), db::text(listed, "lastFailureAt"), ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"last_failure_at">(), "webhook").expression(listed) }).expression(listed), db::text(listed, "lastHttpStatus"), ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"last_http_status">(), "webhook").expression(listed), db::text(listed, "lastError"), ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"last_error">(), "webhook").expression(listed), db::text(listed, "createdAt"), ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"created_at">(), "webhook").expression(listed) }).expression(listed), db::text(listed, "updatedAt"), ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"updated_at">(), "webhook").expression(listed) }).expression(listed) }
        )
                              .expression(listed);
        listed.select({ ruvia::db_expr(item).as("item"), ruvia::db_expr(ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"created_at">(), "webhook").expression(listed)) })
            .from(service::open_access::entities::OpenWebhookEntity::table_name(), "webhook")
            .join(ruvia::db_join_type::inner, service::open_access::entities::OpenAccessKeyEntity::table_name(), db::andAll(listed, ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"id">(), "key").expression(listed), ruvia::db_binary_operator::equal, ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"access_key_id">(), "webhook").expression(listed)).expression(listed), ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"deleted_at">(), "key").expression(listed)).expression(listed)), "key")
            .join(ruvia::db_join_type::left, service::open_access::entities::OpenAccessKeyDeviceEntity::table_name(), ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyDeviceEntity::column_name<"access_key_id">(), "binding").expression(listed), ruvia::db_binary_operator::equal, ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"id">(), "key").expression(listed)).expression(listed), "binding")
            .where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"deleted_at">(), "webhook").expression(listed)).expression(listed)).owned()))
            .group_by({ webhookId, ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"id">(), "key").expression(listed) });
        if (const auto& key = filters.get<"accessKeyId">(); key && !key->view().empty()) {
            service::common::requireUuid(19002, key->view(), "调用配置 ID 无效");
            listed.and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"access_key_id">(), "webhook").expression(listed), ruvia::db_binary_operator::equal, db::uuid(listed, key->view())).expression(listed)).owned()));
        }
        ruvia::db_query query;
        const std::array<ruvia::db_order_term, 1> webhookOrder{ { ruvia::db_order_term{ ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"created_at">(), "listed").expression(query),
                                                                                        ruvia::order_direction::desc,
                                                                                        ruvia::db_nulls_order::default_ } } };
        auto queryBuilder = c.db().template repository<service::open_access::entities::OpenWebhookEntity>().query_builder("listed");
        queryBuilder.select({ { "item", db::text(query, ruvia::db_expr::coalesce({ ruvia::db_expr::aggregate("jsonb_agg", { ruvia::db_expr::column("item", "listed").expression(query) }, false, webhookOrder).expression(query), emptyJsonArray(query) }).expression(query)) } }).with("listed", listed).from_cte("listed");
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
        ruvia::db_query insert;
        const std::array<std::string_view, 10> insertColumns{ service::open_access::entities::OpenWebhookEntity::column_name<"id">(), service::open_access::entities::OpenWebhookEntity::column_name<"access_key_id">(), service::open_access::entities::OpenWebhookEntity::column_name<"name">(), service::open_access::entities::OpenWebhookEntity::column_name<"url">(), service::open_access::entities::OpenWebhookEntity::column_name<"status">(), service::open_access::entities::OpenWebhookEntity::column_name<"timeout_seconds">(), service::open_access::entities::OpenWebhookEntity::column_name<"skip_tls_verify">(), service::open_access::entities::OpenWebhookEntity::column_name<"headers">(), service::open_access::entities::OpenWebhookEntity::column_name<"event_types">(), service::open_access::entities::OpenWebhookEntity::column_name<"secret">() };
        auto insertBuilder = transaction.template repository<service::open_access::entities::OpenWebhookEntity>().insert_builder();
        ruvia::db_values_builder insertValues(insertColumns);
        insertValues.row({ db::uuid(insert, id), db::uuid(insert, accessKeyId), ruvia::db_expr::value(name).expression(insert), ruvia::db_expr::value(url).expression(insert), ruvia::db_expr::value(status).expression(insert), ruvia::db_expr::value(timeout).expression(insert), ruvia::db_expr::value(skipTlsVerify).expression(insert), ruvia::db_expr(ruvia::db_expr::value(headers).expression(insert)).cast(ruvia::db_data_type::jsonb).expression(insert), ruvia::db_expr(ruvia::db_expr::value(eventJson).expression(insert)).cast(ruvia::db_data_type::jsonb).expression(insert), ruvia::db_expr::null_if(ruvia::db_expr::value(secretValue).expression(insert), ruvia::db_expr::value("").expression(insert)).expression(insert) });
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
        co_await ensureWebhookNameAvailable(c, accessKeyId, name, std::string(id));
        const auto eventJson = stringArrayJson(events);
        const auto secretValue = secret.value_or("");
        auto transaction = co_await c.db().begin_transaction();
        ruvia::db_query update;
        auto updateBuilder = transaction.template repository<service::open_access::entities::OpenWebhookEntity>().update_builder();
        updateBuilder.set({ service::open_access::entities::OpenWebhookEntity::column_name<"access_key_id">(), db::uuid(update, accessKeyId) }).set({ service::open_access::entities::OpenWebhookEntity::column_name<"name">(), ruvia::db_expr::value(name).expression(update) }).set({ service::open_access::entities::OpenWebhookEntity::column_name<"url">(), ruvia::db_expr::value(url).expression(update) }).set({ service::open_access::entities::OpenWebhookEntity::column_name<"status">(), ruvia::db_expr::value(status).expression(update) }).set({ service::open_access::entities::OpenWebhookEntity::column_name<"timeout_seconds">(), ruvia::db_expr::value(timeout).expression(update) }).set({ service::open_access::entities::OpenWebhookEntity::column_name<"skip_tls_verify">(), ruvia::db_expr::value(skipTlsVerify).expression(update) }).set({ service::open_access::entities::OpenWebhookEntity::column_name<"headers">(), ruvia::db_expr(ruvia::db_expr::value(headers).expression(update)).cast(ruvia::db_data_type::jsonb).expression(update) }).set({ service::open_access::entities::OpenWebhookEntity::column_name<"event_types">(), ruvia::db_expr(ruvia::db_expr::value(eventJson).expression(update)).cast(ruvia::db_data_type::jsonb).expression(update) }).set({ service::open_access::entities::OpenWebhookEntity::column_name<"secret">(), ruvia::db_expr::null_if(ruvia::db_expr::value(secretValue).expression(update), ruvia::db_expr::value("").expression(update)).expression(update) }).set({ service::open_access::entities::OpenWebhookEntity::column_name<"updated_at">(), ruvia::db_expr::call("now").expression(update) }).where(ruvia::db_predicate(ruvia::db_expr(db::andAll(update, ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"id">()).expression(update), ruvia::db_binary_operator::equal, db::uuid(update, id)).expression(update), ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"deleted_at">()).expression(update)).expression(update))).owned()));
        (void)co_await updateBuilder.execute();
        co_await service::system::OutboxService::enqueueConfigEvent(transaction, "webhook", "updated", id, service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>()));
        co_await transaction.commit();
    }

    template <typename Context>
    ruvia::task<void> removeWebhook(Context& c, std::string_view id) {
        service::common::requireUuid(19002, id, "Webhook ID 无效");
        (void)co_await requireWebhook(c, id);
        auto transaction = co_await c.db().begin_transaction();
        ruvia::db_query update;
        auto updateBuilder = transaction.template repository<service::open_access::entities::OpenWebhookEntity>().update_builder();
        updateBuilder.set({ service::open_access::entities::OpenWebhookEntity::column_name<"deleted_at">(), ruvia::db_expr::call("now").expression(update) }).set({ service::open_access::entities::OpenWebhookEntity::column_name<"updated_at">(), ruvia::db_expr::call("now").expression(update) }).where(ruvia::db_predicate(ruvia::db_expr(db::andAll(update, ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"id">()).expression(update), ruvia::db_binary_operator::equal, db::uuid(update, id)).expression(update), ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"deleted_at">()).expression(update)).expression(update))).owned()));
        (void)co_await updateBuilder.execute();
        co_await service::system::OutboxService::enqueueConfigEvent(transaction, "webhook", "deleted", id, service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>()));
        co_await transaction.commit();
    }

    template <typename Context>
    ruvia::task<ruvia::boxed_array<MqttItem>> listMqtt(Context& c, const WebhookQueryParams& filters) {
        ruvia::db_query q;
        auto qBuilder = c.db().template repository<service::open_access::entities::OpenMqttEntity>().query_builder("m");
        qBuilder.select({ { "id", db::text(q, ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"id">(), "m").expression(q)) }, { "access_key_id", db::text(q, ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"access_key_id">(), "m").expression(q)) }, { "name", ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"name">(), "k").expression(q) }, { "value3", ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"name">(), "m").expression(q) }, { "broker_url", ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"broker_url">(), "m").expression(q) }, { "status", ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"status">(), "m").expression(q) }, { "timeout_seconds", ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"timeout_seconds">(), "m").expression(q) }, { "event_types", db::text(q, ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"event_types">(), "m").expression(q)) }, { "username", ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"username">(), "m").expression(q) }, { "password", ruvia::db_expr::case_when({ { ruvia::db_expr::unary(ruvia::db_unary_operator::is_not_null, ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"password">(), "m").expression(q)).expression(q), ruvia::db_expr::value("1").expression(q) } }, ruvia::db_expr::value("0").expression(q)).expression(q) }, { "last_triggered_at", ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"last_triggered_at">(), "m").expression(q) }).expression(q) }, { "last_success_at", ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"last_success_at">(), "m").expression(q) }).expression(q) }, { "last_failure_at", ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"last_failure_at">(), "m").expression(q) }).expression(q) }, { "last_error", ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"last_error">(), "m").expression(q) }, { "created_at", ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"created_at">(), "m").expression(q) }).expression(q) }, { "updated_at", ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"updated_at">(), "m").expression(q) }).expression(q) } }).template join<service::open_access::entities::OpenAccessKeyEntity>(ruvia::db_join_type::inner, "k", ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"id">(), "k").expression(q), ruvia::db_binary_operator::equal, ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"access_key_id">(), "m").expression(q)).expression(q)).owned())).where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"deleted_at">(), "m").expression(q)).expression(q)).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"deleted_at">(), "k").expression(q)).expression(q)).owned())).order_by(ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"created_at">(), "m").expression(q), ruvia::order_direction::desc);
        if (const auto& key = filters.get<"accessKeyId">(); key) {
            qBuilder.and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"access_key_id">(), "m").expression(q), ruvia::db_binary_operator::equal, db::uuid(q, key->view())).expression(q)).owned()));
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
    ruvia::task<void> saveMqtt(Context& c, std::optional<std::string> id, const MqttSaveBody& payload) {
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
            ruvia::db_query current;
            auto currentBuilder = c.db().template repository<service::open_access::entities::OpenMqttEntity>().query_builder();
            currentBuilder.select({ { "password", ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"password">()).expression(current) } }).where(ruvia::db_predicate(ruvia::db_expr(db::andAll(current, ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"id">()).expression(current), ruvia::db_binary_operator::equal, db::uuid(current, *id)).expression(current), ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"deleted_at">()).expression(current)).expression(current))).owned()));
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
        ruvia::db_query duplicate;
        auto duplicateBuilder = c.db().template repository<service::open_access::entities::OpenMqttEntity>().query_builder();
        duplicateBuilder.select({ { "value0", ruvia::db_expr::value(1).expression(duplicate) } }).where(ruvia::db_predicate(ruvia::db_expr(db::andAll(duplicate, ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"access_key_id">()).expression(duplicate), ruvia::db_binary_operator::equal, db::uuid(duplicate, keyId)).expression(duplicate), ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"name">()).expression(duplicate), ruvia::db_binary_operator::equal, ruvia::db_expr::value(name).expression(duplicate)).expression(duplicate), ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"deleted_at">()).expression(duplicate)).expression(duplicate))).owned()));
        if (id) {
            duplicateBuilder.and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"id">()).expression(duplicate), ruvia::db_binary_operator::not_equal, db::uuid(duplicate, *id)).expression(duplicate)).owned()));
        }
        const auto duplicateRows = co_await duplicateBuilder.get_raw_many();
        if (!duplicateRows.empty()) {
            service::common::fail(19003, "同一调用配置下的 MQTT 名称已存在", 409);
        }
        const auto targetId = id.value_or(service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>()));
        const auto eventJson = stringArrayJson(events);
        auto transaction = co_await c.db().begin_transaction();
        ruvia::db_query q;
        const auto userValue = ruvia::db_expr::null_if(ruvia::db_expr::value(username).expression(q), ruvia::db_expr::value("").expression(q)).expression(q);
        const auto passwordValue = ruvia::db_expr::null_if(ruvia::db_expr::value(password).expression(q), ruvia::db_expr::value("").expression(q)).expression(q);
        const auto eventValue = ruvia::db_expr(ruvia::db_expr::value(eventJson).expression(q)).cast(ruvia::db_data_type::jsonb).expression(q);
        if (id) {
            auto update = transaction.template repository<service::open_access::entities::OpenMqttEntity>().update_builder();
            update.set({ service::open_access::entities::OpenMqttEntity::column_name<"access_key_id">(), db::uuid(q, keyId) }).set({ service::open_access::entities::OpenMqttEntity::column_name<"name">(), ruvia::db_expr::value(name).expression(q) }).set({ service::open_access::entities::OpenMqttEntity::column_name<"broker_url">(), ruvia::db_expr::value(payload.get<"brokerUrl">().view()).expression(q) }).set({ service::open_access::entities::OpenMqttEntity::column_name<"username">(), userValue }).set({ service::open_access::entities::OpenMqttEntity::column_name<"password">(), passwordValue }).set({ service::open_access::entities::OpenMqttEntity::column_name<"status">(), ruvia::db_expr::value(payload.get<"status">()->view()).expression(q) }).set({ service::open_access::entities::OpenMqttEntity::column_name<"timeout_seconds">(), ruvia::db_expr::value(payload.get<"timeoutSeconds">()->value_).expression(q) }).set({ service::open_access::entities::OpenMqttEntity::column_name<"event_types">(), eventValue }).set({ service::open_access::entities::OpenMqttEntity::column_name<"updated_at">(), ruvia::db_expr::call("now").expression(q) }).where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"id">()).expression(q), ruvia::db_binary_operator::equal, db::uuid(q, targetId)).expression(q)).owned()));
            (void)co_await update.execute();
        } else {
            const std::array<std::string_view, 9> qColumns{ service::open_access::entities::OpenMqttEntity::column_name<"id">(), service::open_access::entities::OpenMqttEntity::column_name<"access_key_id">(), service::open_access::entities::OpenMqttEntity::column_name<"name">(), service::open_access::entities::OpenMqttEntity::column_name<"broker_url">(), service::open_access::entities::OpenMqttEntity::column_name<"username">(), service::open_access::entities::OpenMqttEntity::column_name<"password">(), service::open_access::entities::OpenMqttEntity::column_name<"status">(), service::open_access::entities::OpenMqttEntity::column_name<"timeout_seconds">(), service::open_access::entities::OpenMqttEntity::column_name<"event_types">() };
            auto qBuilder = transaction.template repository<service::open_access::entities::OpenMqttEntity>().insert_builder();
            ruvia::db_values_builder qValues(qColumns);
            qValues.row({ db::uuid(q, targetId), db::uuid(q, keyId), ruvia::db_expr::value(name).expression(q), ruvia::db_expr::value(payload.get<"brokerUrl">().view()).expression(q), userValue, passwordValue, ruvia::db_expr::value(payload.get<"status">()->view()).expression(q), ruvia::db_expr::value(payload.get<"timeoutSeconds">()->value_).expression(q), eventValue });
            qBuilder.insert_from(qColumns, qValues.query());
            (void)co_await qBuilder.execute();
        }
        co_await service::system::OutboxService::enqueueConfigEvent(transaction, "mqtt", id ? "updated" : "created", targetId, service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>()));
        co_await transaction.commit();
    }

    template <typename Context>
    ruvia::task<void> removeMqtt(Context& c, std::string_view id) {
        auto transaction = co_await c.db().begin_transaction();
        ruvia::db_query q;
        auto qBuilder = transaction.template repository<service::open_access::entities::OpenMqttEntity>().update_builder();
        qBuilder.set({ service::open_access::entities::OpenMqttEntity::column_name<"deleted_at">(), ruvia::db_expr::call("now").expression(q) }).set({ service::open_access::entities::OpenMqttEntity::column_name<"updated_at">(), ruvia::db_expr::call("now").expression(q) }).where(ruvia::db_predicate(ruvia::db_expr(db::andAll(q, ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"id">()).expression(q), ruvia::db_binary_operator::equal, db::uuid(q, id)).expression(q), ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"deleted_at">()).expression(q)).expression(q))).owned())).returning({ { "id", ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"id">()).expression(q) } });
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
            auto predicate = db::boolean(query, true);
            const auto addUuid = [&](std::string_view value, std::string_view column) {
                if (!value.empty()) {
                    predicate = ruvia::db_expr::binary(
                                    predicate,
                                    ruvia::db_binary_operator::and_,
                                    ruvia::db_expr::binary(ruvia::db_expr::column(column, alias).expression(query), ruvia::db_binary_operator::equal, db::uuid(query, value)).expression(query)
                    )
                                    .expression(query);
                }
            };
            const auto addText = [&](const std::optional<std::string_view>& value,
                                     std::string_view column) {
                if (value && !value->empty()) {
                    predicate = ruvia::db_expr::binary(
                                    predicate,
                                    ruvia::db_binary_operator::and_,
                                    ruvia::db_expr::binary(ruvia::db_expr::column(column, alias).expression(query), ruvia::db_binary_operator::equal, ruvia::db_expr::value(*value).expression(query)).expression(query)
                    )
                                    .expression(query);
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
        counted.select(ruvia::db_expr(ruvia::db_expr::aggregate("count", { ruvia::db_expr::star().expression(counted) }).expression(counted)))
            .from(service::open_access::entities::OpenAccessLogEntity::table_name(), "log");
        applyFilters(counted, "log");
        ruvia::db_query pageRows;
        pageRows.select(ruvia::db_selection::star("log")).from(service::open_access::entities::OpenAccessLogEntity::table_name(), "log");
        applyFilters(pageRows, "log");
        pageRows.order_by(ruvia::db_expr::column(service::open_access::entities::OpenAccessLogEntity::column_name<"created_at">(), "log").expression(pageRows), ruvia::order_direction::desc)
            .add_order_by(ruvia::db_expr::column(service::open_access::entities::OpenAccessLogEntity::column_name<"id">(), "log").expression(pageRows), ruvia::order_direction::desc)
            .limit(static_cast<std::uint64_t>(pagination.pageSize))
            .offset(static_cast<std::uint64_t>(pagination.offset));
        ruvia::db_query page;
        page.select({ ruvia::db_selection::star("page_rows"), ruvia::db_expr(ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"name">(), "key").expression(page)).as("access_key_name"), ruvia::db_expr(ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"name">(), "webhook").expression(page)).as("webhook_name"), ruvia::db_expr(ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"name">(), "mqtt").expression(page)).as("mqtt_name") })
            .from(pageRows, "page_rows")
            .join(ruvia::db_join_type::left, service::open_access::entities::OpenAccessKeyEntity::table_name(), ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"id">(), "key").expression(page), ruvia::db_binary_operator::equal, ruvia::db_expr::column(service::open_access::entities::OpenAccessLogEntity::column_name<"access_key_id">(), "page_rows").expression(page)).expression(page), "key")
            .join(ruvia::db_join_type::left, service::open_access::entities::OpenWebhookEntity::table_name(), ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"id">(), "webhook").expression(page), ruvia::db_binary_operator::equal, ruvia::db_expr::column(service::open_access::entities::OpenAccessLogEntity::column_name<"webhook_id">(), "page_rows").expression(page)).expression(page), "webhook")
            .join(ruvia::db_join_type::left, service::open_access::entities::OpenMqttEntity::table_name(), ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"id">(), "mqtt").expression(page), ruvia::db_binary_operator::equal, ruvia::db_expr::column(service::open_access::entities::OpenAccessLogEntity::column_name<"mqtt_id">(), "page_rows").expression(page)).expression(page), "mqtt");
        ruvia::db_query query;
        auto queryBuilder = c.db().template repository<service::open_access::entities::OpenAccessLogEntity>().query_builder("page");
        queryBuilder.with("counted", counted).with("page_rows", pageRows).with("page", page);
        const auto total = ruvia::db_expr::subquery(counted).expression(query);
        const auto item = ruvia::db_expr::call(
                              "jsonb_build_object",
                              { db::text(query, "id"), db::text(query, ruvia::db_expr::column(service::open_access::entities::OpenAccessLogEntity::column_name<"id">(), "page").expression(query)), db::text(query, "accessKeyId"), db::text(query, ruvia::db_expr::column(service::open_access::entities::OpenAccessLogEntity::column_name<"access_key_id">(), "page").expression(query)), db::text(query, "accessKeyName"), ruvia::db_expr::column("access_key_name", "page").expression(query), db::text(query, "webhookId"), db::text(query, ruvia::db_expr::column(service::open_access::entities::OpenAccessLogEntity::column_name<"webhook_id">(), "page").expression(query)), db::text(query, "webhookName"), ruvia::db_expr::column("webhook_name", "page").expression(query), db::text(query, "mqttId"), db::text(query, ruvia::db_expr::column(service::open_access::entities::OpenAccessLogEntity::column_name<"mqtt_id">(), "page").expression(query)), db::text(query, "mqttName"), ruvia::db_expr::column("mqtt_name", "page").expression(query), db::text(query, "direction"), ruvia::db_expr::column(service::open_access::entities::OpenAccessLogEntity::column_name<"direction">(), "page").expression(query), db::text(query, "action"), ruvia::db_expr::column(service::open_access::entities::OpenAccessLogEntity::column_name<"action">(), "page").expression(query), db::text(query, "eventType"), ruvia::db_expr::column(service::open_access::entities::OpenAccessLogEntity::column_name<"event_type">(), "page").expression(query), db::text(query, "status"), ruvia::db_expr::column(service::open_access::entities::OpenAccessLogEntity::column_name<"status">(), "page").expression(query), db::text(query, "httpMethod"), ruvia::db_expr::column(service::open_access::entities::OpenAccessLogEntity::column_name<"http_method">(), "page").expression(query), db::text(query, "target"), ruvia::db_expr::column(service::open_access::entities::OpenAccessLogEntity::column_name<"target">(), "page").expression(query), db::text(query, "requestIp"), ruvia::db_expr::column(service::open_access::entities::OpenAccessLogEntity::column_name<"request_ip">(), "page").expression(query), db::text(query, "httpStatus"), ruvia::db_expr::column(service::open_access::entities::OpenAccessLogEntity::column_name<"http_status">(), "page").expression(query), db::text(query, "deviceId"), db::text(query, ruvia::db_expr::column(service::open_access::entities::OpenAccessLogEntity::column_name<"device_id">(), "page").expression(query)), db::text(query, "deviceCode"), ruvia::db_expr::column(service::open_access::entities::OpenAccessLogEntity::column_name<"device_code">(), "page").expression(query), db::text(query, "message"), ruvia::db_expr::column(service::open_access::entities::OpenAccessLogEntity::column_name<"message">(), "page").expression(query), db::text(query, "requestPayload"), ruvia::db_expr::column(service::open_access::entities::OpenAccessLogEntity::column_name<"request_payload">(), "page").expression(query), db::text(query, "responsePayload"), ruvia::db_expr::column(service::open_access::entities::OpenAccessLogEntity::column_name<"response_payload">(), "page").expression(query), db::text(query, "createdAt"), ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::column(service::open_access::entities::OpenAccessLogEntity::column_name<"created_at">(), "page").expression(query) }).expression(query) }
        )
                              .expression(query);
        const std::array<ruvia::db_order_term, 2> logOrder{ { ruvia::db_order_term{ ruvia::db_expr::column(service::open_access::entities::OpenAccessLogEntity::column_name<"created_at">(), "page").expression(query),
                                                                                    ruvia::order_direction::desc,
                                                                                    ruvia::db_nulls_order::default_ },
                                                              ruvia::db_order_term{ ruvia::db_expr::column(service::open_access::entities::OpenAccessLogEntity::column_name<"id">(), "page").expression(query), ruvia::order_direction::desc, ruvia::db_nulls_order::default_ } } };
        const auto list = ruvia::db_expr::coalesce(
                              { ruvia::db_expr::aggregate("jsonb_agg", { item }, false, logOrder).expression(query),
                                emptyJsonArray(query) }
        )
                              .expression(query);
        const auto totalPages = ruvia::db_expr(ruvia::db_expr::call("ceil", { ruvia::db_expr::binary(ruvia::db_expr(total).cast(ruvia::db_data_type::numeric).expression(query), ruvia::db_binary_operator::divide, ruvia::db_expr(ruvia::db_expr::value(pagination.pageSize).expression(query)).cast(ruvia::db_data_type::numeric).expression(query)).expression(query) }).expression(query)).cast(ruvia::db_data_type::big_int).expression(query);
        queryBuilder.select({ { "value0", ruvia::db_expr(ruvia::db_expr::call("jsonb_build_object", { db::text(query, "list"), list, db::text(query, "total"), total, db::text(query, "page"), ruvia::db_expr(ruvia::db_expr::value(pagination.page).expression(query)).cast(ruvia::db_data_type::big_int).expression(query), db::text(query, "pageSize"), ruvia::db_expr(ruvia::db_expr::value(pagination.pageSize).expression(query)).cast(ruvia::db_data_type::big_int).expression(query), db::text(query, "totalPages"), totalPages }).expression(query)).cast(ruvia::db_data_type::text).expression(query) } }).from_cte("page");
        co_return firstJson(co_await queryBuilder.get_raw_many());
    }

    ruvia::task<AccessSession> authenticate(ruvia::context& c, std::string_view requiredScope) {
        const auto raw = requestAccessKey(c.req());
        if (raw.empty()) {
            service::common::fail(19010, "缺少 X-Access-Key", 401);
        }
        const auto projected = co_await loadSession(c, raw);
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
        session.id = projected->id;
        session.name = projected->name;
        session.scopes = projected->scopes;
        session.expiresAtMs = projected->expiresAtMs;
        if (!requiredScope.empty() && !session.allows(requiredScope)) {
            service::common::fail(19011, "AccessKey 未开通所需权限", 403);
        }
        session.deviceIds = projected->deviceIds;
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
        const auto deviceId = ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">(), "device").expression(visible);
        const auto code = db::jsonText(
            visible,
            ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"protocol_params">(), "device").expression(visible),
            "device_code"
        );
        const auto pattern = ruvia::db_expr::binary(
                                 ruvia::db_expr::binary(db::text(visible, "%"), ruvia::db_binary_operator::concat, db::text(visible, keyword)).expression(visible),
                                 ruvia::db_binary_operator::concat,
                                 db::text(visible, "%")
        )
                                 .expression(visible);
        const auto keywordFilter = ruvia::db_expr::binary(
                                       ruvia::db_expr::binary(db::text(visible, keyword), ruvia::db_binary_operator::equal, db::text(visible, "")).expression(visible),
                                       ruvia::db_binary_operator::or_,
                                       ruvia::db_expr::binary(
                                           ruvia::db_expr::binary(
                                               ruvia::db_expr::binary(db::text(visible, deviceId), ruvia::db_binary_operator::i_like, pattern).expression(visible),
                                               ruvia::db_binary_operator::or_,
                                               ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"name">(), "device").expression(visible), ruvia::db_binary_operator::i_like, pattern).expression(visible)
                                           )
                                               .expression(visible),
                                           ruvia::db_binary_operator::or_,
                                           ruvia::db_expr::binary(ruvia::db_expr::coalesce({ code, ruvia::db_expr::value("").expression(visible) }).expression(visible), ruvia::db_binary_operator::i_like, pattern).expression(visible)
                                       )
                                           .expression(visible)
        )
                                       .expression(visible);
        visible.select({ ruvia::db_expr(deviceId), ruvia::db_expr(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"name">(), "device").expression(visible)), ruvia::db_expr(code).as("code") })
            .from(service::device::entities::DeviceEntity::table_name(), "device")
            .join(ruvia::db_join_type::inner, service::open_access::entities::OpenAccessKeyDeviceEntity::table_name(), ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyDeviceEntity::column_name<"device_id">(), "binding").expression(visible), ruvia::db_binary_operator::equal, deviceId).expression(visible), "binding")
            .where(ruvia::db_predicate(ruvia::db_expr(db::andAll(visible, ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyDeviceEntity::column_name<"access_key_id">(), "binding").expression(visible), ruvia::db_binary_operator::equal, db::uuid(visible, session.id)).expression(visible), ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"deleted_at">(), "device").expression(visible)).expression(visible), keywordFilter)).owned()));
        ruvia::db_query counted;
        counted.select(ruvia::db_expr(ruvia::db_expr::aggregate("count", { ruvia::db_expr::star().expression(counted) }).expression(counted))).from(visible, "visible");
        ruvia::db_query page;
        page.select(ruvia::db_selection::star("visible"))
            .from(visible, "visible")
            .order_by(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"name">(), "visible").expression(page))
            .add_order_by(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">(), "visible").expression(page))
            .limit(static_cast<std::uint64_t>(pagination.pageSize))
            .offset(static_cast<std::uint64_t>(pagination.offset));
        ruvia::db_query query;
        auto queryBuilder = c.db().template repository<service::device::entities::DeviceEntity>().query_builder("page");
        queryBuilder.with("visible", visible).with("counted", counted).with("page", page);
        const auto item = ruvia::db_expr::call(
                              "jsonb_build_object",
                              { db::text(query, "id"), db::text(query, ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">(), "page").expression(query)), db::text(query, "code"), ruvia::db_expr::column("code", "page").expression(query), db::text(query, "name"), ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"name">(), "page").expression(query) }
        )
                              .expression(query);
        const auto total = ruvia::db_expr::subquery(counted).expression(query);
        const std::array<ruvia::db_order_term, 2> deviceListOrder{ { ruvia::db_order_term{ ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"name">(), "page").expression(query), ruvia::order_direction::asc, ruvia::db_nulls_order::default_ },
                                                                     ruvia::db_order_term{ ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">(), "page").expression(query), ruvia::order_direction::asc, ruvia::db_nulls_order::default_ } } };
        const auto list = ruvia::db_expr::coalesce(
                              { ruvia::db_expr::aggregate("jsonb_agg", { item }, false, deviceListOrder).expression(query),
                                emptyJsonArray(query) }
        )
                              .expression(query);
        const auto totalPages = ruvia::db_expr(ruvia::db_expr::call("ceil", { ruvia::db_expr::binary(ruvia::db_expr(total).cast(ruvia::db_data_type::numeric).expression(query), ruvia::db_binary_operator::divide, ruvia::db_expr(ruvia::db_expr::value(pagination.pageSize).expression(query)).cast(ruvia::db_data_type::numeric).expression(query)).expression(query) }).expression(query)).cast(ruvia::db_data_type::big_int).expression(query);
        queryBuilder.select({ { "value0", ruvia::db_expr(ruvia::db_expr::call("jsonb_build_object", { db::text(query, "list"), list, db::text(query, "total"), total, db::text(query, "page"), ruvia::db_expr(ruvia::db_expr::value(pagination.page).expression(query)).cast(ruvia::db_data_type::big_int).expression(query), db::text(query, "pageSize"), ruvia::db_expr(ruvia::db_expr::value(pagination.pageSize).expression(query)).cast(ruvia::db_data_type::big_int).expression(query), db::text(query, "totalPages"), totalPages }).expression(query)).cast(ruvia::db_data_type::text).expression(query) } }).from_cte("page");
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
            auto predicate = ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyDeviceEntity::column_name<"access_key_id">(), bindingAlias).expression(query), ruvia::db_binary_operator::equal, db::uuid(query, session.id)).expression(query);
            if (deviceFilter) {
                predicate = ruvia::db_expr::binary(
                                predicate,
                                ruvia::db_binary_operator::and_,
                                ruvia::db_expr::binary(ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"device_id">(), recordAlias).expression(query), ruvia::db_binary_operator::equal, db::uuid(query, *deviceFilter)).expression(query)
                )
                                .expression(query);
            }
            if (status && !status->empty()) {
                predicate = ruvia::db_expr::binary(
                                predicate,
                                ruvia::db_binary_operator::and_,
                                ruvia::db_expr::binary(ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"status">(), recordAlias).expression(query), ruvia::db_binary_operator::equal, ruvia::db_expr::value(*status).expression(query)).expression(query)
                )
                                .expression(query);
            }
            if (severity && !severity->empty()) {
                predicate = ruvia::db_expr::binary(
                                predicate,
                                ruvia::db_binary_operator::and_,
                                ruvia::db_expr::binary(ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"severity">(), recordAlias).expression(query), ruvia::db_binary_operator::equal, ruvia::db_expr::value(*severity).expression(query)).expression(query)
                )
                                .expression(query);
            }
            query.where(ruvia::db_predicate(ruvia::db_expr(predicate).owned()));
        };
        ruvia::db_query counted;
        counted.select(ruvia::db_expr(ruvia::db_expr::aggregate("count", { ruvia::db_expr::star().expression(counted) }).expression(counted)))
            .from(service::alert::entities::OpenAlertRecordEntity::table_name(), "record")
            .join(ruvia::db_join_type::inner, service::open_access::entities::OpenAccessKeyDeviceEntity::table_name(), ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyDeviceEntity::column_name<"device_id">(), "binding").expression(counted), ruvia::db_binary_operator::equal, ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"device_id">(), "record").expression(counted)).expression(counted), "binding");
        applyFilters(counted, "record", "binding");
        ruvia::db_query pageRows;
        pageRows.select(ruvia::db_selection::star("record"))
            .from(service::alert::entities::OpenAlertRecordEntity::table_name(), "record")
            .join(ruvia::db_join_type::inner, service::open_access::entities::OpenAccessKeyDeviceEntity::table_name(), ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyDeviceEntity::column_name<"device_id">(), "binding").expression(pageRows), ruvia::db_binary_operator::equal, ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"device_id">(), "record").expression(pageRows)).expression(pageRows), "binding");
        applyFilters(pageRows, "record", "binding");
        pageRows.order_by(ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"triggered_at">(), "record").expression(pageRows), ruvia::order_direction::desc)
            .add_order_by(ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"id">(), "record").expression(pageRows), ruvia::order_direction::desc)
            .limit(static_cast<std::uint64_t>(pagination.pageSize))
            .offset(static_cast<std::uint64_t>(pagination.offset));
        ruvia::db_query page;
        page.select({ ruvia::db_selection::star("page_rows"), ruvia::db_expr(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"name">(), "device").expression(page)).as("device_name"), ruvia::db_expr(db::jsonText(page, ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"protocol_params">(), "device").expression(page), "device_code")).as("device_code") })
            .from(pageRows, "page_rows")
            .join(ruvia::db_join_type::inner, service::device::entities::DeviceEntity::table_name(), ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">(), "device").expression(page), ruvia::db_binary_operator::equal, ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"device_id">(), "page_rows").expression(page)).expression(page), "device");
        ruvia::db_query query;
        auto queryBuilder = c.db().template repository<service::alert::entities::OpenAlertRecordEntity>().query_builder("page");
        queryBuilder.with("counted", counted).with("page_rows", pageRows).with("page", page);
        const auto item = ruvia::db_expr::call(
                              "jsonb_build_object",
                              { db::text(query, "id"), db::text(query, ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"id">(), "page").expression(query)), db::text(query, "device"), ruvia::db_expr::call("jsonb_build_object", { db::text(query, "id"), db::text(query, ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"device_id">(), "page").expression(query)), db::text(query, "code"), ruvia::db_expr::column("device_code", "page").expression(query), db::text(query, "name"), ruvia::db_expr::column("device_name", "page").expression(query) }).expression(query), db::text(query, "ruleId"), db::text(query, ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"rule_id">(), "page").expression(query)), db::text(query, "severity"), ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"severity">(), "page").expression(query), db::text(query, "status"), ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"status">(), "page").expression(query), db::text(query, "message"), ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"message">(), "page").expression(query), db::text(query, "time"), ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"triggered_at">(), "page").expression(query) }).expression(query) }
        )
                              .expression(query);
        const auto total = ruvia::db_expr::subquery(counted).expression(query);
        const std::array<ruvia::db_order_term, 2> alertOrder{ { ruvia::db_order_term{ ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"triggered_at">(), "page").expression(query),
                                                                                      ruvia::order_direction::desc,
                                                                                      ruvia::db_nulls_order::default_ },
                                                                ruvia::db_order_term{ ruvia::db_expr::column(service::alert::entities::OpenAlertRecordEntity::column_name<"id">(), "page").expression(query), ruvia::order_direction::desc, ruvia::db_nulls_order::default_ } } };
        const auto list = ruvia::db_expr::coalesce(
                              { ruvia::db_expr::aggregate("jsonb_agg", { item }, false, alertOrder).expression(query),
                                emptyJsonArray(query) }
        )
                              .expression(query);
        const auto totalPages = ruvia::db_expr(ruvia::db_expr::call("ceil", { ruvia::db_expr::binary(ruvia::db_expr(total).cast(ruvia::db_data_type::numeric).expression(query), ruvia::db_binary_operator::divide, ruvia::db_expr(ruvia::db_expr::value(pagination.pageSize).expression(query)).cast(ruvia::db_data_type::numeric).expression(query)).expression(query) }).expression(query)).cast(ruvia::db_data_type::big_int).expression(query);
        queryBuilder.select({ { "value0", ruvia::db_expr(ruvia::db_expr::call("jsonb_build_object", { db::text(query, "list"), list, db::text(query, "total"), total, db::text(query, "page"), ruvia::db_expr(ruvia::db_expr::value(pagination.page).expression(query)).cast(ruvia::db_data_type::big_int).expression(query), db::text(query, "pageSize"), ruvia::db_expr(ruvia::db_expr::value(pagination.pageSize).expression(query)).cast(ruvia::db_data_type::big_int).expression(query), db::text(query, "totalPages"), totalPages }).expression(query)).cast(ruvia::db_data_type::text).expression(query) } }).from_cte("page");
        const auto rows = co_await queryBuilder.get_raw_many();
        co_return firstJson(rows);
    }

    template <typename Context>
    ruvia::task<std::string> realtimeData(Context& c, std::string_view deviceId) {
        const auto device = co_await loadRealtimeDevice(c, deviceId);
        if (!device) {
            service::common::fail(19001, "设备不存在", 404);
        }
        const auto latestKey = service::message::telemetry::latestKey(device->id);
        const std::vector<std::string> latestArguments{ "HGETALL", latestKey };
        const auto latest = co_await c.redis().command(std::vector<std::string_view>(latestArguments.begin(), latestArguments.end()));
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
    static ruvia::db_expr emptyJsonArray(ruvia::db_query& query) {
        return ruvia::db_expr(ruvia::db_expr::value("[]").expression(query)).cast(ruvia::db_data_type::jsonb).expression(query);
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
        const std::string activeKey(service::message::access::session::kActiveVersionKey);
        const std::string_view keys[]{ activeKey };
        const std::string prefix(service::message::access::session::kVersionPrefix);
        const std::string_view args[]{ keyHash, prefix };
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
        const std::vector<std::string> versionReplyArguments{ "GET", std::string(service::message::projection::kRuntimeActiveVersionKey) };
        const auto versionReply = co_await c.redis().command(std::vector<std::string_view>(versionReplyArguments.begin(), versionReplyArguments.end()));
        if (versionReply.kind() == ruvia::redis_value::kind_type::null) {
            throw std::runtime_error("runtime is not ready");
        }
        if (versionReply.kind() != ruvia::redis_value::kind_type::string) {
            service::utils::redis::throwValue("GET active runtime", versionReply);
        }
        const auto version = versionReply.string();
        const std::vector<std::vector<std::string>> commands{
            { "HGETALL", service::message::projection::realtimeDeviceKey(version, deviceId) },
            { "LRANGE", service::message::projection::realtimeDevicePointsKey(version, deviceId), "0", "-1" }
        };
        auto pipeline = c.redis().pipeline();
        for (const auto& command : commands) {
            const std::vector<std::string_view> views(command.begin(), command.end());
            pipeline.command(views);
        }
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
            const auto decoded = service::message::realtime::decodePoint(point.string());
            if (!decoded) {
                throw std::runtime_error("invalid realtime point projection");
            }
            result.points.push_back(*decoded);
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
        ruvia::db_query query;
        auto queryBuilder = c.db().template repository<service::device::entities::DeviceEntity>().query_builder("scoped_device");
        service::device::DeviceAccessService::addScopedDevicesCtes(queryBuilder, query, actor);
        std::vector<ruvia::db_expr> deviceIds;
        deviceIds.reserve(ids.size());
        for (const auto& id : ids) {
            deviceIds.push_back(db::uuid(query, id));
        }

        queryBuilder.select({ { "value0", ruvia::db_expr::aggregate("count", { ruvia::db_expr::star().expression(query) }).expression(query) } }).from_cte("scoped_device").where(ruvia::db_predicate(ruvia::db_expr(db::andAll(query, ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">()).expression(query), ruvia::db_binary_operator::in, ruvia::db_expr::list(deviceIds).expression(query)).expression(query), ruvia::db_expr::binary(ruvia::db_expr::column("access_rank").expression(query), ruvia::db_binary_operator::greater_equal, db::integer(query, requireOperate ? 2 : 1)).expression(query))).owned()));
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
        ruvia::db_query remove;
        auto removeBuilder = transaction.template repository<service::open_access::entities::OpenAccessKeyDeviceEntity>().delete_builder();
        removeBuilder.where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyDeviceEntity::column_name<"access_key_id">()).expression(remove), ruvia::db_binary_operator::equal, db::uuid(remove, keyId)).expression(remove)).owned()));
        (void)co_await removeBuilder.execute();
        for (const auto& device : devices) {
            ruvia::db_query insert;
            const std::array<std::string_view, 2> insertColumns{ service::open_access::entities::OpenAccessKeyDeviceEntity::column_name<"access_key_id">(), service::open_access::entities::OpenAccessKeyDeviceEntity::column_name<"device_id">() };
            auto insertBuilder = transaction.template repository<service::open_access::entities::OpenAccessKeyDeviceEntity>().insert_builder();
            ruvia::db_values_builder insertValues(insertColumns);
            insertValues.row({ db::uuid(insert, keyId), db::uuid(insert, device) });
            insertBuilder.insert_from(insertColumns, insertValues.query());
            (void)co_await insertBuilder.execute();
        }
    }

    template <typename Context>
    ruvia::task<void> ensureKeyNameAvailable(Context& c, std::string_view name, std::optional<std::string> except) {
        ruvia::db_query query;
        auto predicate = db::andAll(
            query,
            ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"name">()).expression(query), ruvia::db_binary_operator::equal, ruvia::db_expr::value(name).expression(query)).expression(query),
            ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"deleted_at">()).expression(query)).expression(query)
        );
        if (except) {
            predicate = ruvia::db_expr::binary(
                            predicate,
                            ruvia::db_binary_operator::and_,
                            ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"id">()).expression(query), ruvia::db_binary_operator::not_equal, db::uuid(query, *except)).expression(query)
            )
                            .expression(query);
        }
        auto queryBuilder = c.db().template repository<service::open_access::entities::OpenAccessKeyEntity>().query_builder();
        queryBuilder.select({ { "value0", db::integer(query, 1) } }).where(ruvia::db_predicate(ruvia::db_expr(predicate).owned())).limit(1);
        const auto rows = co_await queryBuilder.get_raw_many();
        if (!rows.empty()) {
            service::common::fail(19003, "调用配置名称已存在", 409);
        }
    }

    template <typename Context>
    ruvia::task<void> ensureWebhookNameAvailable(Context& c, std::string_view accessKeyId, std::string_view name, std::optional<std::string> except) {
        ruvia::db_query query;
        auto predicate = db::andAll(
            query,
            ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"access_key_id">()).expression(query), ruvia::db_binary_operator::equal, db::uuid(query, accessKeyId)).expression(query),
            ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"name">()).expression(query), ruvia::db_binary_operator::equal, ruvia::db_expr::value(name).expression(query)).expression(query),
            ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"deleted_at">()).expression(query)).expression(query)
        );
        if (except) {
            predicate = ruvia::db_expr::binary(
                            predicate,
                            ruvia::db_binary_operator::and_,
                            ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"id">()).expression(query), ruvia::db_binary_operator::not_equal, db::uuid(query, *except)).expression(query)
            )
                            .expression(query);
        }
        auto queryBuilder = c.db().template repository<service::open_access::entities::OpenWebhookEntity>().query_builder();
        queryBuilder.select({ { "value0", db::integer(query, 1) } }).where(ruvia::db_predicate(ruvia::db_expr(predicate).owned())).limit(1);
        const auto rows = co_await queryBuilder.get_raw_many();
        if (!rows.empty()) {
            service::common::fail(19003, "同一调用配置下的 Webhook 名称已存在", 409);
        }
    }

    template <typename Context>
    ruvia::task<KeyState> requireKey(Context& c, std::string_view id) {
        ruvia::db_query query;
        auto queryBuilder = c.db().template repository<service::open_access::entities::OpenAccessKeyEntity>().query_builder();
        queryBuilder.select({ { "name", ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"name">()).expression(query) }, { "status", db::text(query, ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"status">()).expression(query)) }, { "scopes", db::text(query, ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"scopes">()).expression(query)) }, { "expires_at", ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"expires_at">()).expression(query) }).expression(query) }, { "remark", ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"remark">()).expression(query) } }).where(ruvia::db_predicate(ruvia::db_expr(db::andAll(query, ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"id">()).expression(query), ruvia::db_binary_operator::equal, db::uuid(query, id)).expression(query), ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"deleted_at">()).expression(query)).expression(query))).owned())).limit(1);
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
        ruvia::db_query devicesQuery;
        auto devicesQueryBuilder = c.db().template repository<service::open_access::entities::OpenAccessKeyDeviceEntity>().query_builder();
        devicesQueryBuilder.select({ { "device_id", db::text(devicesQuery, ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyDeviceEntity::column_name<"device_id">()).expression(devicesQuery)) } }).where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyDeviceEntity::column_name<"access_key_id">()).expression(devicesQuery), ruvia::db_binary_operator::equal, db::uuid(devicesQuery, id)).expression(devicesQuery)).owned())).order_by(ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyDeviceEntity::column_name<"device_id">()).expression(devicesQuery));
        const auto devices = co_await devicesQueryBuilder.get_raw_many();
        for (const auto& device : devices) {
            state.deviceIds.emplace_back(device[0].value().value_or(std::string_view{}));
        }
        co_return state;
    }

    template <typename Context>
    ruvia::task<WebhookState> requireWebhook(Context& c, std::string_view id) {
        ruvia::db_query query;
        auto queryBuilder = c.db().template repository<service::open_access::entities::OpenWebhookEntity>().query_builder();
        queryBuilder.select({ { "access_key_id", db::text(query, ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"access_key_id">()).expression(query)) }, { "name", ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"name">()).expression(query) }, { "url", ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"url">()).expression(query) }, { "status", db::text(query, ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"status">()).expression(query)) }, { "timeout_seconds", ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"timeout_seconds">()).expression(query) }, { "skip_tls_verify", ruvia::db_expr::case_when({ { ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"skip_tls_verify">()).expression(query), ruvia::db_binary_operator::equal, db::boolean(query, true)).expression(query), db::text(query, "1") } }, db::text(query, "0")).expression(query) }, { "headers", db::text(query, ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"headers">()).expression(query)) }, { "event_types", db::text(query, ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"event_types">()).expression(query)) }, { "secret", ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"secret">()).expression(query) } }).where(ruvia::db_predicate(ruvia::db_expr(db::andAll(query, ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"id">()).expression(query), ruvia::db_binary_operator::equal, db::uuid(query, id)).expression(query), ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"deleted_at">()).expression(query)).expression(query))).owned())).limit(1);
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
        ruvia::db_query query;
        auto queryBuilder = c.db().template repository<service::device::entities::DeviceEntity>().query_builder();
        queryBuilder.select({ { "value0", db::integer(query, 1) } }).where(ruvia::db_predicate(ruvia::db_expr(db::andAll(query, ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">()).expression(query), ruvia::db_binary_operator::equal, db::uuid(query, deviceId)).expression(query), ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"deleted_at">()).expression(query)).expression(query))).owned())).limit(1);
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
        const auto timestamp = [](ruvia::db_query& query, std::string_view value) {
            return ruvia::db_expr(ruvia::db_expr::value(value).expression(query)).cast(ruvia::db_data_type::timestamp_tz).expression(query);
        };
        const auto emptyObject = [](ruvia::db_query& query) {
            return ruvia::db_expr(ruvia::db_expr::value("{}").expression(query)).cast(ruvia::db_data_type::jsonb).expression(query);
        };
        const auto emptyArray = [](ruvia::db_query& query) {
            return ruvia::db_expr(ruvia::db_expr::value("[]").expression(query)).cast(ruvia::db_data_type::jsonb).expression(query);
        };

        ruvia::db_query deviceRef;
        const auto deviceParams = ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"protocol_params">(), "device").expression(deviceRef);
        deviceRef
            .select({ ruvia::db_expr(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">(), "device").expression(deviceRef)), ruvia::db_expr(db::jsonText(deviceRef, deviceParams, "device_code")).as("code"), ruvia::db_expr(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"name">(), "device").expression(deviceRef)) })
            .from(service::device::entities::DeviceEntity::table_name(), "device")
            .where(ruvia::db_predicate(ruvia::db_expr(db::andAll(deviceRef, ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">(), "device").expression(deviceRef), ruvia::db_binary_operator::equal, db::uuid(deviceRef, deviceId)).expression(deviceRef), ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"deleted_at">(), "device").expression(deviceRef)).expression(deviceRef))).owned()));

        ruvia::db_query counted;
        const auto countedData = ruvia::db_expr::column(service::device::entities::DeviceDataEntity::column_name<"data">(), "record").expression(counted);
        counted
            .select(ruvia::db_expr(ruvia::db_expr::aggregate("count", { ruvia::db_expr::star().expression(counted) }).expression(counted)))
            .from(service::device::entities::DeviceDataEntity::table_name(), "record")
            .where(ruvia::db_predicate(ruvia::db_expr(db::andAll(counted, ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceDataEntity::column_name<"device_id">(), "record").expression(counted), ruvia::db_binary_operator::equal, db::uuid(counted, deviceId)).expression(counted), ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceDataEntity::column_name<"report_time">(), "record").expression(counted), ruvia::db_binary_operator::greater_equal, timestamp(counted, start)).expression(counted), ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceDataEntity::column_name<"report_time">(), "record").expression(counted), ruvia::db_binary_operator::less_equal, timestamp(counted, end)).expression(counted), ruvia::db_expr::binary(ruvia::db_expr::call("jsonb_typeof", { db::jsonValue(counted, countedData, "values") }).expression(counted), ruvia::db_binary_operator::equal, db::text(counted, "object")).expression(counted))).owned()));

        ruvia::db_query filtered;
        const auto filteredData = ruvia::db_expr::column(service::device::entities::DeviceDataEntity::column_name<"data">(), "record").expression(filtered);
        filtered
            .select({ ruvia::db_expr(ruvia::db_expr::column(service::device::entities::DeviceDataEntity::column_name<"id">(), "record").expression(filtered)), ruvia::db_expr(ruvia::db_expr::column(service::device::entities::DeviceDataEntity::column_name<"report_time">(), "record").expression(filtered)), ruvia::db_expr(filteredData) })
            .from(service::device::entities::DeviceDataEntity::table_name(), "record")
            .where(ruvia::db_predicate(ruvia::db_expr(db::andAll(filtered, ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceDataEntity::column_name<"device_id">(), "record").expression(filtered), ruvia::db_binary_operator::equal, db::uuid(filtered, deviceId)).expression(filtered), ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceDataEntity::column_name<"report_time">(), "record").expression(filtered), ruvia::db_binary_operator::greater_equal, timestamp(filtered, start)).expression(filtered), ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceDataEntity::column_name<"report_time">(), "record").expression(filtered), ruvia::db_binary_operator::less_equal, timestamp(filtered, end)).expression(filtered), ruvia::db_expr::binary(ruvia::db_expr::call("jsonb_typeof", { db::jsonValue(filtered, filteredData, "values") }).expression(filtered), ruvia::db_binary_operator::equal, db::text(filtered, "object")).expression(filtered))).owned()))
            .order_by(ruvia::db_expr::column(service::device::entities::DeviceDataEntity::column_name<"report_time">(), "record").expression(filtered), ruvia::order_direction::desc)
            .add_order_by(ruvia::db_expr::column(service::device::entities::DeviceDataEntity::column_name<"id">(), "record").expression(filtered), ruvia::order_direction::desc)
            .limit(static_cast<std::uint64_t>(pageSize))
            .offset(static_cast<std::uint64_t>(offset));

        ruvia::db_query normalizedValues;
        const auto normalizedPoint = ruvia::db_expr::column("value", "point").expression(normalizedValues);
        const auto normalizedPointValue = db::jsonValue(
            normalizedValues,
            normalizedPoint,
            "value"
        );
        const auto pointObject = db::andAll(
            normalizedValues,
            ruvia::db_expr::binary(ruvia::db_expr::call("jsonb_typeof", { normalizedPoint }).expression(normalizedValues), ruvia::db_binary_operator::equal, db::text(normalizedValues, "object")).expression(normalizedValues),
            ruvia::db_expr::binary(ruvia::db_expr::call("jsonb_typeof", { normalizedPointValue }).expression(normalizedValues), ruvia::db_binary_operator::equal, db::text(normalizedValues, "boolean")).expression(normalizedValues)
        );
        const auto pointBoolean = ruvia::db_expr(db::jsonText(normalizedValues, normalizedPoint, "value")).cast(ruvia::db_data_type::boolean).expression(normalizedValues);
        const auto pointNumber = ruvia::db_expr::case_when(
                                     { { pointBoolean,
                                         ruvia::db_expr(ruvia::db_expr::value(1).expression(normalizedValues)).cast(ruvia::db_data_type::integer).expression(normalizedValues) } },
                                     ruvia::db_expr(ruvia::db_expr::value(0).expression(normalizedValues)).cast(ruvia::db_data_type::integer).expression(normalizedValues)
        )
                                     .expression(normalizedValues);
        const auto pointPath = ruvia::db_expr(ruvia::db_expr::array({ db::text(normalizedValues, "value") }).expression(normalizedValues)).cast(ruvia::db_type_definition{ .data_type_ = ruvia::db_data_type::text, .array_ = true }).expression(normalizedValues);
        const auto normalizedPointValueExpr = ruvia::db_expr::case_when(
                                                  { { pointObject,
                                                      ruvia::db_expr::call(
                                                          "jsonb_set",
                                                          { normalizedPoint, pointPath, ruvia::db_expr::call("to_jsonb", { pointNumber }).expression(normalizedValues), ruvia::db_expr(ruvia::db_expr::value(false).expression(normalizedValues)).cast(ruvia::db_data_type::boolean).expression(normalizedValues) }
                                                      )
                                                          .expression(normalizedValues) } },
                                                  normalizedPoint
        )
                                                  .expression(normalizedValues);
        const std::array<ruvia::db_source_column, 2> sourceColumns1{ { { .name_ = "key" }, { .name_ = "value" } } };
        normalizedValues
            .select(ruvia::db_expr(ruvia::db_expr::aggregate("jsonb_object_agg", { ruvia::db_expr::column("key", "point").expression(normalizedValues), normalizedPointValueExpr }).expression(normalizedValues)))

            .from_function(
                ruvia::db_expr::call(
                    "jsonb_each",
                    { ruvia::db_expr::coalesce(
                          { db::jsonValue(
                                normalizedValues,
                                ruvia::db_expr::column(service::device::entities::DeviceDataEntity::column_name<"data">(), "filtered").expression(normalizedValues),
                                "values"
                            ),
                            emptyObject(normalizedValues) }
                    )
                          .expression(normalizedValues) }
                )
                    .expression(normalizedValues),
                "point",
                { .lateral_ = true,
                  .columns_ = sourceColumns1 }
            );
        ruvia::db_query normalized;
        normalized
            .select({ ruvia::db_selection::star("filtered"), ruvia::db_expr(ruvia::db_expr::coalesce({ ruvia::db_expr::subquery(normalizedValues).expression(normalized), emptyObject(normalized) }).expression(normalized)).as("normalized_values") })
            .from(filtered, "filtered");

        ruvia::db_query items;
        const auto point = ruvia::db_expr::column("value", "point").expression(items);
        const auto pointValue = db::jsonValue(
            items,
            point,
            "value"
        );
        const auto normalizedData = ruvia::db_expr::column(service::device::entities::DeviceDataEntity::column_name<"data">(), "normalized").expression(items);
        const auto itemPointBoolean = ruvia::db_expr(db::jsonText(items, point, "value")).cast(ruvia::db_data_type::boolean).expression(items);
        const auto itemPointNumber = ruvia::db_expr::case_when(
                                         { { itemPointBoolean, ruvia::db_expr(ruvia::db_expr::value(1).expression(items)).cast(ruvia::db_data_type::integer).expression(items) } },
                                         ruvia::db_expr(ruvia::db_expr::value(0).expression(items)).cast(ruvia::db_data_type::integer).expression(items)
        )
                                         .expression(items);
        const auto itemPoint = ruvia::db_expr::call(
                                   "jsonb_build_object",
                                   { db::text(items, "id"), ruvia::db_expr::column("key", "point").expression(items), db::text(items, "name"), ruvia::db_expr::coalesce({ db::jsonText(items, point, "name"), ruvia::db_expr::column("key", "point").expression(items) }).expression(items), db::text(items, "value"), ruvia::db_expr::case_when({ { ruvia::db_expr::binary(ruvia::db_expr::call("jsonb_typeof", { pointValue }).expression(items), ruvia::db_binary_operator::equal, db::text(items, "boolean")).expression(items), ruvia::db_expr::call("to_jsonb", { itemPointNumber }).expression(items) } }, pointValue).expression(items), db::text(items, "unit"), ruvia::db_expr::coalesce({ db::jsonText(items, point, "unit"), db::text(items, "") }).expression(items), db::text(items, "time"), ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::column(service::device::entities::DeviceDataEntity::column_name<"report_time">(), "normalized").expression(items) }).expression(items) }
        )
                                   .expression(items);
        const std::array<ruvia::db_order_term, 1> pointOrder{ { ruvia::db_order_term{ ruvia::db_expr::column("key", "point").expression(items), ruvia::order_direction::asc, ruvia::db_nulls_order::default_ } } };
        const auto points = ruvia::db_expr::coalesce(
                                { ruvia::db_expr(ruvia::db_expr::aggregate("jsonb_agg", { itemPoint }, false, pointOrder).expression(items)).filter(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::unary(ruvia::db_unary_operator::is_not_null, ruvia::db_expr::column("key", "point").expression(items)).expression(items)).owned())).expression(items),
                                  emptyArray(items) }
        )
                                .expression(items);
        const auto item = ruvia::db_expr::call(
                              "jsonb_build_object",
                              { db::text(items, "device"),
                                ruvia::db_expr::call("jsonb_build_object", { db::text(items, "id"), ruvia::db_expr(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">(), "device_ref").expression(items)).cast(ruvia::db_data_type::uuid).expression(items), db::text(items, "code"), ruvia::db_expr::column("code", "device_ref").expression(items), db::text(items, "name"), ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"name">(), "device_ref").expression(items) }).expression(items),
                                db::text(items, "points"),
                                points }
        )
                              .expression(items);
        const std::array<ruvia::db_source_column, 2> sourceColumns2{ { { .name_ = "key" }, { .name_ = "value" } } };
        items
            .select({ ruvia::db_expr(ruvia::db_expr::column(service::device::entities::DeviceDataEntity::column_name<"report_time">(), "normalized").expression(items)), ruvia::db_expr(ruvia::db_expr::column(service::device::entities::DeviceDataEntity::column_name<"id">(), "normalized").expression(items)), ruvia::db_expr(item).as("item") })
            .from(normalized, "normalized")
            .join(ruvia::db_join_type::cross, "device_ref", {}, "device_ref")

            .join_function(
                ruvia::db_join_type::left,
                ruvia::db_expr::call("jsonb_each", { db::jsonValue(items, normalizedData, "values") }).expression(items),
                ruvia::db_expr::binary(
                    ruvia::db_expr::coalesce({ db::jsonText(items, point, "type"), db::text(items, "") }).expression(items),
                    ruvia::db_binary_operator::not_equal,
                    db::text(items, "JPEG")
                )
                    .expression(items),
                "point",
                { .lateral_ = true,
                  .columns_ = sourceColumns2 }
            )
            .group_by({ ruvia::db_expr::column(service::device::entities::DeviceDataEntity::column_name<"report_time">(), "normalized").expression(items), ruvia::db_expr::column(service::device::entities::DeviceDataEntity::column_name<"id">(), "normalized").expression(items), ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">(), "device_ref").expression(items), ruvia::db_expr::column("code", "device_ref").expression(items), ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"name">(), "device_ref").expression(items) });

        ruvia::db_query query;
        auto queryBuilder = database.template repository<service::device::entities::DeviceDataEntity>().query_builder("items");
        queryBuilder.with("device_ref", deviceRef).with("counted", counted).with("filtered", filtered).with("normalized", normalized).with("items", items);
        const auto total = ruvia::db_expr::coalesce(
                               { ruvia::db_expr::subquery(counted).expression(query), ruvia::db_expr(ruvia::db_expr::value(0).expression(query)).cast(ruvia::db_data_type::big_int).expression(query) }
        )
                               .expression(query);
        const std::array<ruvia::db_order_term, 2> historyOrder{ { ruvia::db_order_term{ ruvia::db_expr::column(service::device::entities::DeviceDataEntity::column_name<"report_time">(), "items").expression(query),
                                                                                        ruvia::order_direction::desc,
                                                                                        ruvia::db_nulls_order::default_ },
                                                                  ruvia::db_order_term{ ruvia::db_expr::column(service::device::entities::DeviceDataEntity::column_name<"id">(), "items").expression(query), ruvia::order_direction::desc, ruvia::db_nulls_order::default_ } } };
        const auto list = ruvia::db_expr::coalesce(
                              { ruvia::db_expr::aggregate(
                                    "jsonb_agg",
                                    { ruvia::db_expr::column("item", "items").expression(query) },
                                    false,
                                    historyOrder
                                )
                                    .expression(query),
                                emptyArray(query) }
        )
                              .expression(query);
        const auto totalPages = ruvia::db_expr(ruvia::db_expr::call("ceil", { ruvia::db_expr::binary(ruvia::db_expr(total).cast(ruvia::db_data_type::numeric).expression(query), ruvia::db_binary_operator::divide, ruvia::db_expr(ruvia::db_expr::value(pageSize).expression(query)).cast(ruvia::db_data_type::numeric).expression(query)).expression(query) }).expression(query)).cast(ruvia::db_data_type::big_int).expression(query);
        queryBuilder.select({ { "value0", ruvia::db_expr(ruvia::db_expr::call("jsonb_build_object", { db::text(query, "list"), list, db::text(query, "total"), total, db::text(query, "page"), ruvia::db_expr(ruvia::db_expr::value(page).expression(query)).cast(ruvia::db_data_type::big_int).expression(query), db::text(query, "pageSize"), ruvia::db_expr(ruvia::db_expr::value(pageSize).expression(query)).cast(ruvia::db_data_type::big_int).expression(query), db::text(query, "totalPages"), totalPages }).expression(query)).cast(ruvia::db_data_type::text).expression(query) } }).from_cte("items");
        return queryBuilder;
    }
};

} // namespace service::open_access
