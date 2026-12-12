#pragma once

#include <algorithm>
#include <array>
#include <cstdint>
#include <iostream>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/db_pg.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/model_json.h>
#include <ruvia/redis_executor.h>

#include "service/common/database.h"
#include "service/common/feature_ports.h"
#include "service/common/http.h"
#include "service/common/message_access.h"
#include "service/common/message_collector.h"
#include "service/common/message_envelope.h"
#include "service/common/message_rpc.h"
#include "service/common/secret_key.h"
#include "service/common/timestamp.h"
#include "service/common/uuid.h"
#include "service/modules/alert/alert.entity.h"
#include "service/modules/command/command.service.h"
#include "service/modules/device/device.entity.h"
#include "service/modules/device/device.service.h"
#include "service/modules/open_access/open_access.entity.h"
#include "service/modules/open_access/open_access.error.h"
#include "service/modules/open_access/open_access.types.h"
#include "service/modules/system/auth/auth.service.h"
#include "service/modules/system/outbox/outbox.service.h"
#include "service/utils/crypto.h"
#include "service/utils/json.h"
#include "service/utils/log.h"
#include "service/utils/text.h"
#include "service/utils/uuid.h"

namespace service::open_access {

namespace sql = service::common::database;

inline std::string generateAccessKey() {
    std::array<std::byte, 24> random;
    if (!ruvia::fill_random_bytes(random)) {
        throw std::runtime_error("access-key random generation failed");
    }
    return "ak_" + ruvia::encode_lower_hex(random);
}

class AccessService final {
  public:
    static AccessService& instance() {
        static thread_local AccessService service;
        return service;
    }

    template <typename Context>
    ruvia::task<std::string> listKeys(Context& c) {
        const auto actor = co_await service::device::DeviceAccessService::instance().actor(c, c.userId);
        ruvia::db_query listed;
        const auto keyId = ruvia::db_expr::table_column("key", service::open_access::entities::OpenAccessKeyEntity::column_name<"id">());
        const auto bindingId = ruvia::db_expr::table_column("binding", service::open_access::entities::OpenAccessKeyDeviceEntity::column_name<"device_id">());
        const auto item = ruvia::pg_expr::jsonb_build_object({ sql::text("id"), sql::text(keyId), sql::text("name"), ruvia::db_expr::table_column("key", service::open_access::entities::OpenAccessKeyEntity::column_name<"name">()), sql::text("accessKeyPrefix"), ruvia::db_expr::table_column("key", service::open_access::entities::OpenAccessKeyEntity::column_name<"access_key_prefix">()), sql::text("status"), ruvia::db_expr::table_column("key", service::open_access::entities::OpenAccessKeyEntity::column_name<"status">()), sql::text("scopes"), ruvia::db_expr::table_column("key", service::open_access::entities::OpenAccessKeyEntity::column_name<"scopes">()), sql::text("expiresAt"), ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::table_column("key", service::open_access::entities::OpenAccessKeyEntity::column_name<"expires_at">()) }), sql::text("lastUsedAt"), ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::table_column("key", service::open_access::entities::OpenAccessKeyEntity::column_name<"last_used_at">()) }), sql::text("lastUsedIp"), ruvia::db_expr::table_column("key", service::open_access::entities::OpenAccessKeyEntity::column_name<"last_used_ip">()), sql::text("remark"), ruvia::db_expr::table_column("key", service::open_access::entities::OpenAccessKeyEntity::column_name<"remark">()), sql::text("createdAt"), ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::table_column("key", service::open_access::entities::OpenAccessKeyEntity::column_name<"created_at">()) }), sql::text("updatedAt"), ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::table_column("key", service::open_access::entities::OpenAccessKeyEntity::column_name<"updated_at">()) }), sql::text("webhookCount"), ruvia::db_expr::count(ruvia::db_expr::table_column("webhook", service::open_access::entities::OpenWebhookEntity::column_name<"id">()), ruvia::db_set_quantifier::distinct), sql::text("deviceIds"), ruvia::db_expr::coalesce({ ruvia::pg_expr::filter(ruvia::db_expr::aggregate("jsonb_agg", { bindingId }, ruvia::db_set_quantifier::distinct), bindingId.is_not_null()), emptyJsonArray() }) });
        listed.select({ ruvia::db_expr(item).as("item"), ruvia::db_expr::table_column("key", service::open_access::entities::OpenAccessKeyEntity::column_name<"created_at">()) })
            .from(service::open_access::entities::OpenAccessKeyEntity::table_name(), "key")
            .join(ruvia::db_join_type::left, service::open_access::entities::OpenAccessKeyDeviceEntity::table_name(), "binding", ruvia::db_expr::binary(ruvia::db_expr::table_column("binding", service::open_access::entities::OpenAccessKeyDeviceEntity::column_name<"access_key_id">()), ruvia::db_binary_operator::equal, keyId))
            .join(ruvia::db_join_type::left, service::open_access::entities::OpenWebhookEntity::table_name(), "webhook", sql::andAll(ruvia::db_expr::binary(ruvia::db_expr::table_column("webhook", service::open_access::entities::OpenWebhookEntity::column_name<"access_key_id">()), ruvia::db_binary_operator::equal, keyId), ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::table_column("webhook", service::open_access::entities::OpenWebhookEntity::column_name<"deleted_at">()))))
            .where(ruvia::db_expr::table_column("key", service::open_access::entities::OpenAccessKeyEntity::column_name<"deleted_at">()).is_null())
            .group_by({ keyId });
        if (!actor.superadmin) {
            const auto aclActor = co_await service::auth::ResourceAcl::loadActor(c, c.userId);
            const auto ownerMatch = ruvia::db_expr::table_column("key", service::open_access::entities::OpenAccessKeyEntity::column_name<"created_by">()) == sql::uuid(actor.userId);
            const auto grantMatch = ruvia::db_expr::binary(
                                        ruvia::db_expr::table_column("key", service::open_access::entities::OpenAccessKeyEntity::column_name<"id">()).cast(ruvia::db_data_type::text),
                                        ruvia::db_binary_operator::in,
                                        ruvia::db_expr::subquery(service::auth::ResourceAcl::accessibleIdsQuery(aclActor, "open_access_key", "read"))
            )
                                        .is_true();
            listed.and_where(ownerMatch || grantMatch);
        }
        const std::array<ruvia::db_order_term, 1> keyOrder{ { ruvia::db_order_term{ ruvia::db_expr::table_column("listed", service::open_access::entities::OpenAccessKeyEntity::column_name<"created_at">()),
                                                                                    ruvia::order_direction::desc,
                                                                                    ruvia::db_nulls_order::default_ } } };
        auto queryBuilder = db(c).template repository<service::open_access::entities::OpenAccessKeyEntity>().query_builder("listed");
        queryBuilder.select({ { "item", sql::text(ruvia::db_expr::coalesce({ ruvia::pg_expr::jsonb_agg(ruvia::db_expr::table_column("listed", "item"), keyOrder), emptyJsonArray() })) } }).with("listed", listed).from_cte("listed");
        co_return firstJson(co_await queryBuilder.get_raw_many());
    }

    template <typename Context>
    ruvia::task<std::string> deviceOptions(Context& c) {
        const auto actor = co_await service::device::DeviceAccessService::instance().actor(c, c.userId);
        auto queryBuilder = db(c).template repository<service::device::entities::DeviceEntity>().query_builder("scoped_device");
        service::device::DeviceAccessService::addScopedDevicesCtes(queryBuilder, actor);
        const auto params = ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"protocol_params">());
        const auto canCommand = ruvia::db_expr::binary(
            ruvia::db_expr::binary(ruvia::db_expr::column("access_rank"), ruvia::db_binary_operator::greater_equal, sql::integer(2)),
            ruvia::db_binary_operator::and_,
            service::device::DeviceAccessService::remoteControlEnabled(params)
        );
        const auto item = ruvia::pg_expr::jsonb_build_object({ sql::text("id"), sql::text(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">())), sql::text("name"), ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"name">()), sql::text("deviceCode"), ruvia::pg_expr::json_get_text(params, "device_code"), sql::text("canCommand"), canCommand });
        const std::array<ruvia::db_order_term, 2> deviceOrder{ { ruvia::db_order_term{ ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"name">()), ruvia::order_direction::asc, ruvia::db_nulls_order::default_ },
                                                                 ruvia::db_order_term{ ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">()), ruvia::order_direction::asc, ruvia::db_nulls_order::default_ } } };

        queryBuilder.select({ { "value0", sql::text(ruvia::db_expr::coalesce({ ruvia::pg_expr::jsonb_agg(item, deviceOrder), emptyJsonArray() })) } }).from_cte("scoped_device").where(ruvia::db_expr::column("access_rank") > sql::integer(0));
        co_return firstJson(co_await queryBuilder.get_raw_many());
    }

    template <typename Context>
    ruvia::task<std::string> createKey(Context& c, const CreateAccessKeyBody& payload) {
        const auto name = service::utils::trim(payload.get<"name">().view());
        const auto status = payload.get<"status">().view();
        const auto scopes = accessStringSet(payload.get<"scopes">());
        const auto devices = accessDeviceIds(payload.get<"deviceIds">());
        co_await ensureDevicesAccessible(c, devices, scopes.contains(kScopeCommand));
        const auto expiresAt = trimAccessText(payload.get<"expiresAt">());
        const auto remark = trimAccessText(payload.get<"remark">());
        co_await ensureKeyNameAvailable(c, name, std::nullopt);

        const auto id = service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>());
        const auto rawKey = service::open_access::generateAccessKey();
        const auto prefix = rawKey.substr(0, 14);
        const auto keyHash = service::utils::sha256Hex(rawKey);
        const auto scopeJson = stringArrayJson(scopes);
        const auto expiresAtValue = expiresAt.value_or("");
        const auto remarkValue = remark.value_or("");
        co_await db(c).in_transaction([&](ruvia::db_transaction& transaction) -> ruvia::task<void> {
            const std::array<std::string_view, 9> insertColumns{ service::open_access::entities::OpenAccessKeyEntity::column_name<"id">(), service::open_access::entities::OpenAccessKeyEntity::column_name<"name">(), service::open_access::entities::OpenAccessKeyEntity::column_name<"access_key_prefix">(), service::open_access::entities::OpenAccessKeyEntity::column_name<"access_key_hash">(), service::open_access::entities::OpenAccessKeyEntity::column_name<"status">(), service::open_access::entities::OpenAccessKeyEntity::column_name<"scopes">(), service::open_access::entities::OpenAccessKeyEntity::column_name<"expires_at">(), service::open_access::entities::OpenAccessKeyEntity::column_name<"remark">(), service::open_access::entities::OpenAccessKeyEntity::column_name<"created_by">() };
            auto insertBuilder = transaction.template repository<service::open_access::entities::OpenAccessKeyEntity>().insert_builder();
            ruvia::db_values_builder insertValues(insertColumns);
            insertValues.row({ sql::uuid(id), ruvia::db_expr::value(name), ruvia::db_expr::value(prefix), ruvia::db_expr::value(keyHash), ruvia::db_expr::value(status), ruvia::db_expr::value(scopeJson).cast(ruvia::db_data_type::jsonb), ruvia::db_expr::null_if(ruvia::db_expr::value(expiresAtValue), ruvia::db_expr::value("")).cast(ruvia::db_data_type::timestamp_tz), ruvia::db_expr::null_if(ruvia::db_expr::value(remarkValue), ruvia::db_expr::value("")), sql::uuid(c.userId) });
            insertBuilder.insert_from(insertColumns, insertValues.query());
            (void)co_await insertBuilder.execute();
            co_await replaceDevices(transaction, id, devices);
            co_await service::auth::ResourceAcl::grantCreatorManage(
                transaction,
                c.template worker_state<service::common::UuidV7State>(),
                c.userId,
                "open_access_key",
                id
            );
            co_await service::system::OutboxService::enqueueConfigEvent(transaction, "access_key", "created", id, service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>()));
        });
        co_await service::system::OutboxService::notifyCommitted(c);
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
        if (!existing.deviceIds.empty()) {
            co_await ensureDevicesAccessible(c, existing.deviceIds, false);
        }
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
        co_await db(c).in_transaction([&](ruvia::db_transaction& transaction) -> ruvia::task<void> {
            auto updateBuilder = transaction.template repository<service::open_access::entities::OpenAccessKeyEntity>().update_builder();
            updateBuilder.set(service::open_access::entities::OpenAccessKeyEntity::column<"name">().set(name)).set(service::open_access::entities::OpenAccessKeyEntity::column<"status">().set(status)).set(service::open_access::entities::OpenAccessKeyEntity::column<"scopes">().set(ruvia::db_expr::value(scopeJson).cast(ruvia::db_data_type::jsonb))).set(service::open_access::entities::OpenAccessKeyEntity::column<"expires_at">().set(ruvia::db_expr::null_if(ruvia::db_expr::value(expiresAtValue), ruvia::db_expr::value("")).cast(ruvia::db_data_type::timestamp_tz))).set(service::open_access::entities::OpenAccessKeyEntity::column<"remark">().set(ruvia::db_expr::null_if(ruvia::db_expr::value(remarkValue), ruvia::db_expr::value("")))).set(service::open_access::entities::OpenAccessKeyEntity::column<"updated_at">().set_now()).where((ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"id">()) == sql::uuid(id)) && ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"deleted_at">()).is_null());
            (void)co_await updateBuilder.execute();
            if (payload.get<"deviceIds">()) {
                co_await replaceDevices(transaction, id, devices);
            }
            co_await service::system::OutboxService::enqueueConfigEvent(transaction, "access_key", "updated", id, service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>()));
        });
        co_await service::system::OutboxService::notifyCommitted(c);
        co_await refreshProjection(c);
    }

    template <typename Context>
    ruvia::task<std::string> rotateKey(Context& c, std::string_view id) {
        service::common::requireUuid(19002, id, "调用配置 ID 无效");
        const auto existing = co_await requireKey(c, id, "manage");
        if (!existing.deviceIds.empty()) {
            co_await ensureDevicesAccessible(c, existing.deviceIds, existing.scopes.contains(kScopeCommand));
        }
        const auto rawKey = service::open_access::generateAccessKey();
        const auto prefix = rawKey.substr(0, 14);
        const auto keyHash = service::utils::sha256Hex(rawKey);
        co_await db(c).in_transaction([&](ruvia::db_transaction& transaction) -> ruvia::task<void> {
            auto updateBuilder = transaction.template repository<service::open_access::entities::OpenAccessKeyEntity>().update_builder();
            updateBuilder.set(service::open_access::entities::OpenAccessKeyEntity::column<"access_key_hash">().set(keyHash)).set(service::open_access::entities::OpenAccessKeyEntity::column<"access_key_prefix">().set(prefix)).set(service::open_access::entities::OpenAccessKeyEntity::column<"updated_at">().set_now()).where((ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"id">()) == sql::uuid(id)) && ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"deleted_at">()).is_null());
            (void)co_await updateBuilder.execute();
            co_await service::system::OutboxService::enqueueConfigEvent(transaction, "access_key", "rotated", id, service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>()));
        });
        co_await service::system::OutboxService::notifyCommitted(c);
        co_await refreshProjection(c);
        co_return "{\"id\":" + service::utils::jsonQuoted(id) + ",\"name\":" + service::utils::jsonQuoted(existing.name) +
            ",\"accessKey\":" + service::utils::jsonQuoted(rawKey) + ",\"accessKeyPrefix\":" + service::utils::jsonQuoted(prefix) +
            "}";
    }

    template <typename Context>
    ruvia::task<void> removeKey(Context& c, std::string_view id) {
        service::common::requireUuid(19002, id, "调用配置 ID 无效");
        (void)co_await requireKey(c, id, "manage");
        co_await db(c).in_transaction([&](ruvia::db_transaction& transaction) -> ruvia::task<void> {
            auto webhookUpdateBuilder = transaction.template repository<service::open_access::entities::OpenWebhookEntity>().update_builder();
            webhookUpdateBuilder.set(service::open_access::entities::OpenWebhookEntity::column<"deleted_at">().set_now()).set(service::open_access::entities::OpenWebhookEntity::column<"updated_at">().set_now()).where((ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"access_key_id">()) == sql::uuid(id)) && ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"deleted_at">()).is_null());
            (void)co_await webhookUpdateBuilder.execute();
            auto mqttUpdateBuilder = transaction.template repository<service::open_access::entities::OpenMqttEntity>().update_builder();
            mqttUpdateBuilder.set(service::open_access::entities::OpenMqttEntity::column<"deleted_at">().set_now()).set(service::open_access::entities::OpenMqttEntity::column<"updated_at">().set_now()).where((ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"access_key_id">()) == sql::uuid(id)) && ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"deleted_at">()).is_null());
            (void)co_await mqttUpdateBuilder.execute();
            auto keyUpdateBuilder = transaction.template repository<service::open_access::entities::OpenAccessKeyEntity>().update_builder();
            keyUpdateBuilder.set(service::open_access::entities::OpenAccessKeyEntity::column<"deleted_at">().set_now()).set(service::open_access::entities::OpenAccessKeyEntity::column<"updated_at">().set_now()).where((ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"id">()) == sql::uuid(id)) && ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"deleted_at">()).is_null());
            (void)co_await keyUpdateBuilder.execute();
            co_await service::system::OutboxService::enqueueConfigEvent(transaction, "access_key", "deleted", id, service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>()));
        });
        co_await service::system::OutboxService::notifyCommitted(c);
        co_await refreshProjection(c);
    }

    template <typename Context>
    ruvia::task<std::string> listWebhooks(Context& c, const WebhookQueryParams& filters) {
        const auto actor = co_await service::device::DeviceAccessService::instance().actor(c, c.userId);
        ruvia::db_query listed;
        const auto webhookId = ruvia::db_expr::table_column("webhook", service::open_access::entities::OpenWebhookEntity::column_name<"id">());
        const auto bindingDevice = ruvia::db_expr::table_column("binding", service::open_access::entities::OpenAccessKeyDeviceEntity::column_name<"device_id">());
        const auto item = ruvia::pg_expr::jsonb_build_object({ sql::text("id"), sql::text(webhookId), sql::text("accessKeyId"), sql::text(ruvia::db_expr::table_column("webhook", service::open_access::entities::OpenWebhookEntity::column_name<"access_key_id">())), sql::text("accessKeyName"), ruvia::db_expr::table_column("key", service::open_access::entities::OpenAccessKeyEntity::column_name<"name">()), sql::text("name"), ruvia::db_expr::table_column("webhook", service::open_access::entities::OpenWebhookEntity::column_name<"name">()), sql::text("url"), ruvia::db_expr::table_column("webhook", service::open_access::entities::OpenWebhookEntity::column_name<"url">()), sql::text("status"), ruvia::db_expr::table_column("webhook", service::open_access::entities::OpenWebhookEntity::column_name<"status">()), sql::text("timeoutSeconds"), ruvia::db_expr::table_column("webhook", service::open_access::entities::OpenWebhookEntity::column_name<"timeout_seconds">()), sql::text("skipTlsVerify"), ruvia::db_expr::table_column("webhook", service::open_access::entities::OpenWebhookEntity::column_name<"skip_tls_verify">()), sql::text("headers"), ruvia::db_expr::table_column("webhook", service::open_access::entities::OpenWebhookEntity::column_name<"headers">()), sql::text("eventTypes"), ruvia::db_expr::table_column("webhook", service::open_access::entities::OpenWebhookEntity::column_name<"event_types">()), sql::text("deviceIds"), ruvia::db_expr::coalesce({ ruvia::pg_expr::filter(ruvia::pg_expr::jsonb_agg(bindingDevice), bindingDevice.is_not_null()), emptyJsonArray() }), sql::text("hasSecret"), ruvia::db_expr::unary(ruvia::db_unary_operator::is_not_null, ruvia::db_expr::table_column("webhook", service::open_access::entities::OpenWebhookEntity::column_name<"secret">())), sql::text("lastTriggeredAt"), ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::table_column("webhook", service::open_access::entities::OpenWebhookEntity::column_name<"last_triggered_at">()) }), sql::text("lastSuccessAt"), ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::table_column("webhook", service::open_access::entities::OpenWebhookEntity::column_name<"last_success_at">()) }), sql::text("lastFailureAt"), ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::table_column("webhook", service::open_access::entities::OpenWebhookEntity::column_name<"last_failure_at">()) }), sql::text("lastHttpStatus"), ruvia::db_expr::table_column("webhook", service::open_access::entities::OpenWebhookEntity::column_name<"last_http_status">()), sql::text("lastError"), ruvia::db_expr::table_column("webhook", service::open_access::entities::OpenWebhookEntity::column_name<"last_error">()), sql::text("createdAt"), ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::table_column("webhook", service::open_access::entities::OpenWebhookEntity::column_name<"created_at">()) }), sql::text("updatedAt"), ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::table_column("webhook", service::open_access::entities::OpenWebhookEntity::column_name<"updated_at">()) }) });
        listed.select({ ruvia::db_expr(item).as("item"), ruvia::db_expr::table_column("webhook", service::open_access::entities::OpenWebhookEntity::column_name<"created_at">()) })
            .from(service::open_access::entities::OpenWebhookEntity::table_name(), "webhook")
            .join(ruvia::db_join_type::inner, service::open_access::entities::OpenAccessKeyEntity::table_name(), "key", sql::andAll(ruvia::db_expr::binary(ruvia::db_expr::table_column("key", service::open_access::entities::OpenAccessKeyEntity::column_name<"id">()), ruvia::db_binary_operator::equal, ruvia::db_expr::table_column("webhook", service::open_access::entities::OpenWebhookEntity::column_name<"access_key_id">())), ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::table_column("key", service::open_access::entities::OpenAccessKeyEntity::column_name<"deleted_at">()))))
            .join(ruvia::db_join_type::left, service::open_access::entities::OpenAccessKeyDeviceEntity::table_name(), "binding", ruvia::db_expr::binary(ruvia::db_expr::table_column("binding", service::open_access::entities::OpenAccessKeyDeviceEntity::column_name<"access_key_id">()), ruvia::db_binary_operator::equal, ruvia::db_expr::table_column("key", service::open_access::entities::OpenAccessKeyEntity::column_name<"id">())))
            .where(ruvia::db_expr::table_column("webhook", service::open_access::entities::OpenWebhookEntity::column_name<"deleted_at">()).is_null())
            .group_by({ webhookId, ruvia::db_expr::table_column("key", service::open_access::entities::OpenAccessKeyEntity::column_name<"id">()) });
        if (!actor.superadmin) {
            const auto aclActor = co_await service::auth::ResourceAcl::loadActor(c, c.userId);
            const auto keyOwner = ruvia::db_expr::table_column("key", service::open_access::entities::OpenAccessKeyEntity::column_name<"created_by">()) == sql::uuid(actor.userId);
            const auto keyGrant = ruvia::db_expr::binary(
                                      ruvia::db_expr::table_column("key", service::open_access::entities::OpenAccessKeyEntity::column_name<"id">()).cast(ruvia::db_data_type::text),
                                      ruvia::db_binary_operator::in,
                                      ruvia::db_expr::subquery(service::auth::ResourceAcl::accessibleIdsQuery(aclActor, "open_access_key", "read"))
            )
                                      .is_true();
            const auto webhookGrant = ruvia::db_expr::binary(
                                          ruvia::db_expr::table_column("webhook", service::open_access::entities::OpenWebhookEntity::column_name<"id">()).cast(ruvia::db_data_type::text),
                                          ruvia::db_binary_operator::in,
                                          ruvia::db_expr::subquery(service::auth::ResourceAcl::accessibleIdsQuery(aclActor, "open_webhook", "read"))
            )
                                          .is_true();
            listed.and_where((keyOwner || keyGrant) || webhookGrant);
        }
        if (const auto& key = filters.get<"accessKeyId">(); key && !key->view().empty()) {
            service::common::requireUuid(19002, key->view(), "调用配置 ID 无效");
            listed.and_where(ruvia::db_expr::table_column("webhook", service::open_access::entities::OpenWebhookEntity::column_name<"access_key_id">()) == sql::uuid(key->view()));
        }
        const std::array<ruvia::db_order_term, 1> webhookOrder{ { ruvia::db_order_term{ ruvia::db_expr::table_column("listed", service::open_access::entities::OpenWebhookEntity::column_name<"created_at">()),
                                                                                        ruvia::order_direction::desc,
                                                                                        ruvia::db_nulls_order::default_ } } };
        auto queryBuilder = db(c).template repository<service::open_access::entities::OpenWebhookEntity>().query_builder("listed");
        queryBuilder.select({ { "item", sql::text(ruvia::db_expr::coalesce({ ruvia::pg_expr::jsonb_agg(ruvia::db_expr::table_column("listed", "item"), webhookOrder), emptyJsonArray() })) } }).with("listed", listed).from_cte("listed");
        co_return firstJson(co_await queryBuilder.get_raw_many());
    }

    template <typename Context>
    ruvia::task<std::string> createWebhook(Context& c, const CreateWebhookBody& payload) {
        if (const auto& headers = payload.get<"headers">(); headers && !isWebhookHeaders(*headers)) {
            service::common::fail(19002, "自定义 Header 包含非法或保留字段", 400);
        }
        const auto accessKeyId = payload.get<"accessKeyId">().view();
        const auto key = co_await requireKey(c, accessKeyId);
        if (!key.deviceIds.empty()) {
            co_await ensureDevicesAccessible(c, key.deviceIds, false);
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
        const auto id = service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>());
        const auto eventJson = stringArrayJson(events);
        const auto encryptedSecret = secret && !secret->empty()
            ? service::common::encryptPersistedSecret(service::common::masterSecretKey(c), "open_webhook:secret:" + id, *secret)
            : std::string{};
        co_await db(c).in_transaction([&](ruvia::db_transaction& transaction) -> ruvia::task<void> {
            const std::array<std::string_view, 10> insertColumns{ service::open_access::entities::OpenWebhookEntity::column_name<"id">(), service::open_access::entities::OpenWebhookEntity::column_name<"access_key_id">(), service::open_access::entities::OpenWebhookEntity::column_name<"name">(), service::open_access::entities::OpenWebhookEntity::column_name<"url">(), service::open_access::entities::OpenWebhookEntity::column_name<"status">(), service::open_access::entities::OpenWebhookEntity::column_name<"timeout_seconds">(), service::open_access::entities::OpenWebhookEntity::column_name<"skip_tls_verify">(), service::open_access::entities::OpenWebhookEntity::column_name<"headers">(), service::open_access::entities::OpenWebhookEntity::column_name<"event_types">(), service::open_access::entities::OpenWebhookEntity::column_name<"secret">() };
            auto insertBuilder = transaction.template repository<service::open_access::entities::OpenWebhookEntity>().insert_builder();
            ruvia::db_values_builder insertValues(insertColumns);
            insertValues.row({ sql::uuid(id), sql::uuid(accessKeyId), ruvia::db_expr::value(name), ruvia::db_expr::value(url), ruvia::db_expr::value(status), ruvia::db_expr::value(timeout), ruvia::db_expr::value(skipTlsVerify), ruvia::db_expr::value(headers).cast(ruvia::db_data_type::jsonb), ruvia::db_expr::value(eventJson).cast(ruvia::db_data_type::jsonb), ruvia::db_expr::null_if(ruvia::db_expr::value(encryptedSecret), ruvia::db_expr::value("")) });
            insertBuilder.insert_from(insertColumns, insertValues.query());
            (void)co_await insertBuilder.execute();
            co_await service::auth::ResourceAcl::grantCreatorManage(
                transaction,
                c.template worker_state<service::common::UuidV7State>(),
                c.userId,
                "open_webhook",
                id
            );
            co_await service::system::OutboxService::enqueueConfigEvent(transaction, "webhook", "created", id, service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>()));
        });
        co_await service::system::OutboxService::notifyCommitted(c);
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
        if (accessKeyId != existing.accessKeyId) {
            const auto key = co_await requireKey(c, accessKeyId);
            if (!key.deviceIds.empty()) {
                co_await ensureDevicesAccessible(c, key.deviceIds, false);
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
            auto updateBuilder = transaction.template repository<service::open_access::entities::OpenWebhookEntity>().update_builder();
            updateBuilder.set(service::open_access::entities::OpenWebhookEntity::column<"access_key_id">().set(sql::uuid(accessKeyId))).set(service::open_access::entities::OpenWebhookEntity::column<"name">().set(name)).set(service::open_access::entities::OpenWebhookEntity::column<"url">().set(url)).set(service::open_access::entities::OpenWebhookEntity::column<"status">().set(status)).set(service::open_access::entities::OpenWebhookEntity::column<"timeout_seconds">().set(timeout)).set(service::open_access::entities::OpenWebhookEntity::column<"skip_tls_verify">().set(skipTlsVerify)).set(service::open_access::entities::OpenWebhookEntity::column<"headers">().set(ruvia::db_expr::value(headers).cast(ruvia::db_data_type::jsonb))).set(service::open_access::entities::OpenWebhookEntity::column<"event_types">().set(ruvia::db_expr::value(eventJson).cast(ruvia::db_data_type::jsonb))).set(service::open_access::entities::OpenWebhookEntity::column<"secret">().set(ruvia::db_expr::null_if(ruvia::db_expr::value(encryptedSecret), ruvia::db_expr::value("")))).set(service::open_access::entities::OpenWebhookEntity::column<"updated_at">().set_now()).where((ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"id">()) == sql::uuid(id)) && ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"deleted_at">()).is_null());
            (void)co_await updateBuilder.execute();
            co_await service::system::OutboxService::enqueueConfigEvent(transaction, "webhook", "updated", id, service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>()));
        });
        co_await service::system::OutboxService::notifyCommitted(c);
    }

    template <typename Context>
    ruvia::task<void> removeWebhook(Context& c, std::string_view id) {
        service::common::requireUuid(19002, id, "Webhook ID 无效");
        (void)co_await requireWebhook(c, id, "manage");
        co_await db(c).in_transaction([&](ruvia::db_transaction& transaction) -> ruvia::task<void> {
            auto updateBuilder = transaction.template repository<service::open_access::entities::OpenWebhookEntity>().update_builder();
            updateBuilder.set(service::open_access::entities::OpenWebhookEntity::column<"deleted_at">().set_now()).set(service::open_access::entities::OpenWebhookEntity::column<"updated_at">().set_now()).where((ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"id">()) == sql::uuid(id)) && ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"deleted_at">()).is_null());
            (void)co_await updateBuilder.execute();
            co_await service::system::OutboxService::enqueueConfigEvent(transaction, "webhook", "deleted", id, service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>()));
        });
        co_await service::system::OutboxService::notifyCommitted(c);
    }

    template <typename Context>
    ruvia::task<ruvia::boxed_array<MqttItem>> listMqtt(Context& c, const WebhookQueryParams& filters) {
        const auto actor = co_await service::device::DeviceAccessService::instance().actor(c, c.userId);
        auto qBuilder = db(c).template repository<service::open_access::entities::OpenMqttEntity>().query_builder("m");
        qBuilder.select({ { "id", sql::text(ruvia::db_expr::table_column("m", service::open_access::entities::OpenMqttEntity::column_name<"id">())) }, { "access_key_id", sql::text(ruvia::db_expr::table_column("m", service::open_access::entities::OpenMqttEntity::column_name<"access_key_id">())) }, { "name", ruvia::db_expr::table_column("k", service::open_access::entities::OpenAccessKeyEntity::column_name<"name">()) }, { "value3", ruvia::db_expr::table_column("m", service::open_access::entities::OpenMqttEntity::column_name<"name">()) }, { "broker_url", ruvia::db_expr::table_column("m", service::open_access::entities::OpenMqttEntity::column_name<"broker_url">()) }, { "status", ruvia::db_expr::table_column("m", service::open_access::entities::OpenMqttEntity::column_name<"status">()) }, { "timeout_seconds", ruvia::db_expr::table_column("m", service::open_access::entities::OpenMqttEntity::column_name<"timeout_seconds">()) }, { "event_types", sql::text(ruvia::db_expr::table_column("m", service::open_access::entities::OpenMqttEntity::column_name<"event_types">())) }, { "username", ruvia::db_expr::table_column("m", service::open_access::entities::OpenMqttEntity::column_name<"username">()) }, { "password", ruvia::db_expr::table_column("m", service::open_access::entities::OpenMqttEntity::column_name<"password">()).is_not_null() }, { "last_triggered_at", ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::table_column("m", service::open_access::entities::OpenMqttEntity::column_name<"last_triggered_at">()) }) }, { "last_success_at", ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::table_column("m", service::open_access::entities::OpenMqttEntity::column_name<"last_success_at">()) }) }, { "last_failure_at", ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::table_column("m", service::open_access::entities::OpenMqttEntity::column_name<"last_failure_at">()) }) }, { "last_error", ruvia::db_expr::table_column("m", service::open_access::entities::OpenMqttEntity::column_name<"last_error">()) }, { "created_at", ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::table_column("m", service::open_access::entities::OpenMqttEntity::column_name<"created_at">()) }) }, { "updated_at", ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::table_column("m", service::open_access::entities::OpenMqttEntity::column_name<"updated_at">()) }) } }).template join<service::open_access::entities::OpenAccessKeyEntity>(ruvia::db_join_type::inner, "k", ruvia::db_expr::table_column("k", service::open_access::entities::OpenAccessKeyEntity::column_name<"id">()) == ruvia::db_expr::table_column("m", service::open_access::entities::OpenMqttEntity::column_name<"access_key_id">())).where(ruvia::db_expr::table_column("m", service::open_access::entities::OpenMqttEntity::column_name<"deleted_at">()).is_null()).and_where(ruvia::db_expr::table_column("k", service::open_access::entities::OpenAccessKeyEntity::column_name<"deleted_at">()).is_null()).order_by(ruvia::db_expr::table_column("m", service::open_access::entities::OpenMqttEntity::column_name<"created_at">()), ruvia::order_direction::desc);
        if (!actor.superadmin) {
            const auto aclActor = co_await service::auth::ResourceAcl::loadActor(c, c.userId);
            const auto keyOwner = ruvia::db_expr::table_column("k", service::open_access::entities::OpenAccessKeyEntity::column_name<"created_by">()) == sql::uuid(actor.userId);
            const auto keyGrant = ruvia::db_expr::binary(
                                      ruvia::db_expr::table_column("k", service::open_access::entities::OpenAccessKeyEntity::column_name<"id">()).cast(ruvia::db_data_type::text),
                                      ruvia::db_binary_operator::in,
                                      ruvia::db_expr::subquery(service::auth::ResourceAcl::accessibleIdsQuery(aclActor, "open_access_key", "read"))
            )
                                      .is_true();
            qBuilder.and_where(keyOwner || keyGrant);
        }
        if (const auto& key = filters.get<"accessKeyId">(); key) {
            qBuilder.and_where(ruvia::db_expr::table_column("m", service::open_access::entities::OpenMqttEntity::column_name<"access_key_id">()) == sql::uuid(key->view()));
        }
        const auto rows = co_await qBuilder.get_raw_many();
        ruvia::boxed_array<MqttItem> result;
        for (const auto& row : rows) {
            auto& item = result.emplace_back();
            const auto field = [&row](std::size_t i) {
                return row[i].template as<std::string_view>().value_or(std::string_view{});
            };
            item.set<"id">(field(0)).template set<"accessKeyId">(field(1)).template set<"accessKeyName">(field(2)).template set<"name">(field(3)).template set<"brokerUrl">(field(4)).template set<"status">(field(5)).template set<"timeoutSeconds">(row[6].template as<std::int64_t>().value_or(5)).template set<"hasPassword">(row[9].template as<bool>().value_or(false)).template set<"createdAt">(field(14)).template set<"updatedAt">(field(15));
            ruvia::array<ruvia::string> events;
            for (const auto& event : parseStringArray(field(7))) {
                events.push_back(ruvia::string(event));
            }
            item.set<"eventTypes">(std::move(events));
            const auto nullable = [&]<ruvia::fixed_string Name>(std::size_t index) {
                if (const auto value = row[index].template as<std::string_view>()) {
                    item.template set<Name>(*value);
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
        std::string existingCiphertext;
        if (id) {
            auto currentBuilder = db(c).template repository<service::open_access::entities::OpenMqttEntity>().query_builder();
            currentBuilder.select({ { "password", ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"password">()) }, { "access_key_id", sql::text(ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"access_key_id">())) } }).where((ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"id">()) == sql::uuid(*id)) && ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"deleted_at">()).is_null());
            const auto rows = co_await currentBuilder.get_raw_many();
            if (rows.empty()) {
                service::common::fail(19001, "MQTT 配置不存在", 404);
            }
            const auto existingKeyId = rows.front()[1].template as<std::string_view>().value_or(std::string_view{});
            if (existingKeyId != keyId) {
                (void)co_await requireKey(c, existingKeyId);
            }
            const auto storedPassword = rows.front()[0].template as<std::string_view>().value_or(std::string_view{});
            if (!storedPassword.empty()) {
                password = service::common::decryptPersistedSecret(
                    service::common::masterSecretKey(c),
                    "open_mqtt:password:" + std::string(*id),
                    storedPassword
                );
                existingCiphertext = std::string(storedPassword);
            }
        }
        const bool passwordProvided = payload.template is_present<"password">();
        if (passwordProvided) {
            password = payload.get<"password">() ? std::string(payload.get<"password">()->view()) : "";
        }
        const auto username = payload.get<"username">() ? std::string(payload.get<"username">()->view()) : "";
        if (!service::utils::mqtt::validText(username) || password.size() > 65535 || (!password.empty() && username.empty())) {
            service::common::fail(19002, "MQTT 凭据无效；设置密码时必须提供用户名", 400);
        }
        const auto name = service::utils::trim(payload.get<"name">().view());
        auto duplicateBuilder = db(c).template repository<service::open_access::entities::OpenMqttEntity>().query_builder();
        duplicateBuilder.select({ { "value0", ruvia::db_expr::value(1) } }).where((ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"access_key_id">()) == sql::uuid(keyId)) && (ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"name">()) == ruvia::db_expr::value(name)) && ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"deleted_at">()).is_null());
        if (id) {
            duplicateBuilder.and_where(ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"id">()) != sql::uuid(*id));
        }
        const auto duplicateRows = co_await duplicateBuilder.get_raw_many();
        if (!duplicateRows.empty()) {
            service::common::fail(19003, "同一调用配置下的 MQTT 名称已存在", 409);
        }
        const auto targetId = id ? std::string(*id) : service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>());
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
                auto update = transaction.template repository<service::open_access::entities::OpenMqttEntity>().update_builder();
                update.set(service::open_access::entities::OpenMqttEntity::column<"access_key_id">().set(sql::uuid(keyId))).set(service::open_access::entities::OpenMqttEntity::column<"name">().set(name)).set(service::open_access::entities::OpenMqttEntity::column<"broker_url">().set(payload.get<"brokerUrl">().view())).set(service::open_access::entities::OpenMqttEntity::column<"username">().set(userValue)).set(service::open_access::entities::OpenMqttEntity::column<"password">().set(passwordValue)).set(service::open_access::entities::OpenMqttEntity::column<"status">().set(payload.get<"status">().view())).set(service::open_access::entities::OpenMqttEntity::column<"timeout_seconds">().set(payload.get<"timeoutSeconds">())).set(service::open_access::entities::OpenMqttEntity::column<"event_types">().set(eventValue)).set(service::open_access::entities::OpenMqttEntity::column<"updated_at">().set_now()).where(ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"id">()) == sql::uuid(targetId));
                (void)co_await update.execute();
            } else {
                const std::array<std::string_view, 9> qColumns{ service::open_access::entities::OpenMqttEntity::column_name<"id">(), service::open_access::entities::OpenMqttEntity::column_name<"access_key_id">(), service::open_access::entities::OpenMqttEntity::column_name<"name">(), service::open_access::entities::OpenMqttEntity::column_name<"broker_url">(), service::open_access::entities::OpenMqttEntity::column_name<"username">(), service::open_access::entities::OpenMqttEntity::column_name<"password">(), service::open_access::entities::OpenMqttEntity::column_name<"status">(), service::open_access::entities::OpenMqttEntity::column_name<"timeout_seconds">(), service::open_access::entities::OpenMqttEntity::column_name<"event_types">() };
                auto qBuilder = transaction.template repository<service::open_access::entities::OpenMqttEntity>().insert_builder();
                ruvia::db_values_builder qValues(qColumns);
                qValues.row({ sql::uuid(targetId), sql::uuid(keyId), ruvia::db_expr::value(name), ruvia::db_expr::value(payload.get<"brokerUrl">().view()), userValue, passwordValue, ruvia::db_expr::value(payload.get<"status">().view()), ruvia::db_expr::value(payload.get<"timeoutSeconds">()), eventValue });
                qBuilder.insert_from(qColumns, qValues.query());
                (void)co_await qBuilder.execute();
            }
            co_await service::system::OutboxService::enqueueConfigEvent(transaction, "mqtt", id ? "updated" : "created", targetId, service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>()));
        });
        co_await service::system::OutboxService::notifyCommitted(c);
    }

    template <typename Context>
    ruvia::task<void> removeMqtt(Context& c, std::string_view id) {
        auto lookup = db(c).template repository<service::open_access::entities::OpenMqttEntity>().query_builder();
        lookup.select({ { "access_key_id", sql::text(ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"access_key_id">())) } }).where((ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"id">()) == sql::uuid(id)) && ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"deleted_at">()).is_null()).limit(1);
        const auto lookupRows = co_await lookup.get_raw_many();
        if (lookupRows.empty()) {
            service::common::fail(19001, "MQTT 配置不存在", 404);
        }
        (void)co_await requireKey(c, lookupRows.front()[0].template as<std::string_view>().value_or(std::string_view{}));
        co_await db(c).in_transaction([&](ruvia::db_transaction& transaction) -> ruvia::task<void> {
            auto qBuilder = transaction.template repository<service::open_access::entities::OpenMqttEntity>().update_builder();
            qBuilder.set(service::open_access::entities::OpenMqttEntity::column<"deleted_at">().set_now()).set(service::open_access::entities::OpenMqttEntity::column<"updated_at">().set_now()).where((ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"id">()) == sql::uuid(id)) && ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"deleted_at">()).is_null()).returning({ { "id", ruvia::db_expr::column(service::open_access::entities::OpenMqttEntity::column_name<"id">()) } });
            const auto existingRows = co_await qBuilder.get_raw_many();
            if (existingRows.empty()) {
                service::common::fail(19001, "MQTT 配置不存在", 404);
            }
            co_await service::system::OutboxService::enqueueConfigEvent(transaction, "mqtt", "deleted", id, service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>()));
        });
        co_await service::system::OutboxService::notifyCommitted(c);
    }

    template <typename Context>
    ruvia::task<std::string> listLogs(Context& c, const AccessLogParams& filters) {
        const auto actor = co_await service::device::DeviceAccessService::instance().actor(c, c.userId);
        const auto pageNumber = filters.get<"page">();
        const auto pageSize = filters.get<"pageSize">();
        if (pageNumber - 1 > (std::numeric_limits<std::int64_t>::max)() / pageSize) {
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
            auto predicate = sql::boolean(true);
            const auto addUuid = [&](std::string_view value, std::string_view column) {
                if (!value.empty()) {
                    predicate = ruvia::db_expr::binary(
                        predicate,
                        ruvia::db_binary_operator::and_,
                        ruvia::db_expr::binary(ruvia::db_expr::table_column(alias, column), ruvia::db_binary_operator::equal, sql::uuid(value))
                    );
                }
            };
            const auto addText = [&](const std::optional<std::string_view>& value,
                                     std::string_view column) {
                if (value && !value->empty()) {
                    predicate = ruvia::db_expr::binary(
                        predicate,
                        ruvia::db_binary_operator::and_,
                        ruvia::db_expr::binary(ruvia::db_expr::table_column(alias, column), ruvia::db_binary_operator::equal, ruvia::db_expr::value(*value))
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
            query.where(predicate.is_true());
        };
        ruvia::db_query counted;
        counted.select(ruvia::db_expr::count())
            .from(service::open_access::entities::OpenAccessLogEntity::table_name(), "log");
        if (!actor.superadmin) {
            counted.join(ruvia::db_join_type::left, service::open_access::entities::OpenAccessKeyEntity::table_name(), "owner_key", ruvia::db_expr::binary(ruvia::db_expr::table_column("owner_key", service::open_access::entities::OpenAccessKeyEntity::column_name<"id">()), ruvia::db_binary_operator::equal, ruvia::db_expr::table_column("log", service::open_access::entities::OpenAccessLogEntity::column_name<"access_key_id">())));
        }
        applyFilters(counted, "log");
        std::optional<service::auth::AclActor> aclActor;
        auto logScopePredicate = [&](const service::auth::AclActor& scopeActor) {
            const auto keyOwner = ruvia::db_expr::table_column("owner_key", service::open_access::entities::OpenAccessKeyEntity::column_name<"created_by">()) == sql::uuid(actor.userId);
            const auto keyGrant = ruvia::db_expr::binary(
                                      ruvia::db_expr::table_column("owner_key", service::open_access::entities::OpenAccessKeyEntity::column_name<"id">()).cast(ruvia::db_data_type::text),
                                      ruvia::db_binary_operator::in,
                                      ruvia::db_expr::subquery(service::auth::ResourceAcl::accessibleIdsQuery(scopeActor, "open_access_key", "read"))
            )
                                      .is_true();
            const auto webhookGrant = ruvia::db_expr::binary(
                                          ruvia::db_expr::table_column("log", service::open_access::entities::OpenAccessLogEntity::column_name<"webhook_id">()).cast(ruvia::db_data_type::text),
                                          ruvia::db_binary_operator::in,
                                          ruvia::db_expr::subquery(service::auth::ResourceAcl::accessibleIdsQuery(scopeActor, "open_webhook", "read"))
            )
                                          .is_true();
            return (keyOwner || keyGrant) || webhookGrant;
        };
        if (!actor.superadmin) {
            aclActor.emplace(co_await service::auth::ResourceAcl::loadActor(c, c.userId));
            counted.and_where(logScopePredicate(*aclActor));
        }
        ruvia::db_query pageRows;
        pageRows.select(ruvia::db_selection::star("log")).from(service::open_access::entities::OpenAccessLogEntity::table_name(), "log");
        if (!actor.superadmin) {
            pageRows.join(ruvia::db_join_type::left, service::open_access::entities::OpenAccessKeyEntity::table_name(), "owner_key", ruvia::db_expr::binary(ruvia::db_expr::table_column("owner_key", service::open_access::entities::OpenAccessKeyEntity::column_name<"id">()), ruvia::db_binary_operator::equal, ruvia::db_expr::table_column("log", service::open_access::entities::OpenAccessLogEntity::column_name<"access_key_id">())));
        }
        applyFilters(pageRows, "log");
        if (!actor.superadmin) {
            pageRows.and_where(logScopePredicate(*aclActor));
        }
        pageRows.order_by(ruvia::db_expr::table_column("log", service::open_access::entities::OpenAccessLogEntity::column_name<"created_at">()), ruvia::order_direction::desc)
            .add_order_by(ruvia::db_expr::table_column("log", service::open_access::entities::OpenAccessLogEntity::column_name<"id">()), ruvia::order_direction::desc)
            .limit(static_cast<std::uint64_t>(pagination.pageSize))
            .offset(static_cast<std::uint64_t>(pagination.offset));
        ruvia::db_query page;
        page.select({ ruvia::db_selection::star("page_rows"), ruvia::db_expr::table_column("key", service::open_access::entities::OpenAccessKeyEntity::column_name<"name">()).as("access_key_name"), ruvia::db_expr::table_column("webhook", service::open_access::entities::OpenWebhookEntity::column_name<"name">()).as("webhook_name"), ruvia::db_expr::table_column("mqtt", service::open_access::entities::OpenMqttEntity::column_name<"name">()).as("mqtt_name") })
            .from(pageRows, "page_rows")
            .join(ruvia::db_join_type::left, service::open_access::entities::OpenAccessKeyEntity::table_name(), "key", ruvia::db_expr::binary(ruvia::db_expr::table_column("key", service::open_access::entities::OpenAccessKeyEntity::column_name<"id">()), ruvia::db_binary_operator::equal, ruvia::db_expr::table_column("page_rows", service::open_access::entities::OpenAccessLogEntity::column_name<"access_key_id">())))
            .join(ruvia::db_join_type::left, service::open_access::entities::OpenWebhookEntity::table_name(), "webhook", ruvia::db_expr::binary(ruvia::db_expr::table_column("webhook", service::open_access::entities::OpenWebhookEntity::column_name<"id">()), ruvia::db_binary_operator::equal, ruvia::db_expr::table_column("page_rows", service::open_access::entities::OpenAccessLogEntity::column_name<"webhook_id">())))
            .join(ruvia::db_join_type::left, service::open_access::entities::OpenMqttEntity::table_name(), "mqtt", ruvia::db_expr::binary(ruvia::db_expr::table_column("mqtt", service::open_access::entities::OpenMqttEntity::column_name<"id">()), ruvia::db_binary_operator::equal, ruvia::db_expr::table_column("page_rows", service::open_access::entities::OpenAccessLogEntity::column_name<"mqtt_id">())));
        auto queryBuilder = db(c).template repository<service::open_access::entities::OpenAccessLogEntity>().query_builder("page");
        queryBuilder.with("counted", counted).with("page_rows", pageRows).with("page", page);
        const auto total = ruvia::db_expr::subquery(counted);
        const auto item = ruvia::pg_expr::jsonb_build_object({ sql::text("id"), sql::text(ruvia::db_expr::table_column("page", service::open_access::entities::OpenAccessLogEntity::column_name<"id">())), sql::text("accessKeyId"), sql::text(ruvia::db_expr::table_column("page", service::open_access::entities::OpenAccessLogEntity::column_name<"access_key_id">())), sql::text("accessKeyName"), ruvia::db_expr::table_column("page", "access_key_name"), sql::text("webhookId"), sql::text(ruvia::db_expr::table_column("page", service::open_access::entities::OpenAccessLogEntity::column_name<"webhook_id">())), sql::text("webhookName"), ruvia::db_expr::table_column("page", "webhook_name"), sql::text("mqttId"), sql::text(ruvia::db_expr::table_column("page", service::open_access::entities::OpenAccessLogEntity::column_name<"mqtt_id">())), sql::text("mqttName"), ruvia::db_expr::table_column("page", "mqtt_name"), sql::text("direction"), ruvia::db_expr::table_column("page", service::open_access::entities::OpenAccessLogEntity::column_name<"direction">()), sql::text("action"), ruvia::db_expr::table_column("page", service::open_access::entities::OpenAccessLogEntity::column_name<"action">()), sql::text("eventType"), ruvia::db_expr::table_column("page", service::open_access::entities::OpenAccessLogEntity::column_name<"event_type">()), sql::text("status"), ruvia::db_expr::table_column("page", service::open_access::entities::OpenAccessLogEntity::column_name<"status">()), sql::text("httpMethod"), ruvia::db_expr::table_column("page", service::open_access::entities::OpenAccessLogEntity::column_name<"http_method">()), sql::text("target"), ruvia::db_expr::table_column("page", service::open_access::entities::OpenAccessLogEntity::column_name<"target">()), sql::text("requestIp"), ruvia::db_expr::table_column("page", service::open_access::entities::OpenAccessLogEntity::column_name<"request_ip">()), sql::text("httpStatus"), ruvia::db_expr::table_column("page", service::open_access::entities::OpenAccessLogEntity::column_name<"http_status">()), sql::text("deviceId"), sql::text(ruvia::db_expr::table_column("page", service::open_access::entities::OpenAccessLogEntity::column_name<"device_id">())), sql::text("deviceCode"), ruvia::db_expr::table_column("page", service::open_access::entities::OpenAccessLogEntity::column_name<"device_code">()), sql::text("message"), ruvia::db_expr::table_column("page", service::open_access::entities::OpenAccessLogEntity::column_name<"message">()), sql::text("requestPayload"), ruvia::db_expr::table_column("page", service::open_access::entities::OpenAccessLogEntity::column_name<"request_payload">()), sql::text("responsePayload"), ruvia::db_expr::table_column("page", service::open_access::entities::OpenAccessLogEntity::column_name<"response_payload">()), sql::text("createdAt"), ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::table_column("page", service::open_access::entities::OpenAccessLogEntity::column_name<"created_at">()) }) });
        const std::array<ruvia::db_order_term, 2> logOrder{ { ruvia::db_order_term{ ruvia::db_expr::table_column("page", service::open_access::entities::OpenAccessLogEntity::column_name<"created_at">()),
                                                                                    ruvia::order_direction::desc,
                                                                                    ruvia::db_nulls_order::default_ },
                                                              ruvia::db_order_term{ ruvia::db_expr::table_column("page", service::open_access::entities::OpenAccessLogEntity::column_name<"id">()), ruvia::order_direction::desc, ruvia::db_nulls_order::default_ } } };
        const auto list = ruvia::db_expr::coalesce(
            { ruvia::pg_expr::jsonb_agg(item, logOrder),
              emptyJsonArray() }
        );
        const auto totalPages = ruvia::db_expr::call("ceil", { ruvia::db_expr::binary(ruvia::db_expr(total).cast(ruvia::db_data_type::numeric), ruvia::db_binary_operator::divide, ruvia::db_expr::value(pagination.pageSize).cast(ruvia::db_data_type::numeric)) }).cast(ruvia::db_data_type::big_int);
        queryBuilder.select({ { "value0", ruvia::pg_expr::jsonb_build_object({ sql::text("list"), list, sql::text("total"), total, sql::text("page"), ruvia::db_expr::value(pagination.page).cast(ruvia::db_data_type::big_int), sql::text("pageSize"), ruvia::db_expr::value(pagination.pageSize).cast(ruvia::db_data_type::big_int), sql::text("totalPages"), totalPages }).cast(ruvia::db_data_type::text) } }).from_cte("page");
        co_return firstJson(co_await queryBuilder.get_raw_many());
    }

    ruvia::task<AccessSession> authenticate(ruvia::context& c, std::string_view requiredScope);
    ruvia::task<void> audit(ruvia::context& c, std::string_view action, const AccessSession& session, std::string_view deviceId = {}, std::string_view requestPayload = "{}", std::string_view responsePayload = "{}");
    ruvia::task<std::string> publicDevices(ruvia::context& c, const AccessSession& session);
    ruvia::task<std::string> publicRealtime(ruvia::context& c, const AccessSession& session, std::string_view deviceId);
    ruvia::task<std::string> publicHistory(ruvia::context& c, const AccessSession& session, std::string_view deviceId);
    ruvia::task<service::device::DeviceCommandCreateDto> publicCommand(ruvia::context& c, const AccessSession& session, const service::device::DeviceCommandBody& body);
    ruvia::task<std::string> publicAlerts(ruvia::context& c, const AccessSession& session);

    template <typename Context>
    ruvia::task<std::string> realtimeData(Context& c, std::string_view deviceId) {
        const auto device = co_await loadRealtimeDevice(c, deviceId);
        if (!device) {
            service::common::fail(19001, "设备不存在", 404);
        }
        const auto latest = co_await redis(c).command("HGETALL", service::message::telemetry::latestKey(device->id));
        std::map<std::string_view, std::string_view, std::less<>> latestFields;
        if (latest.kind() == ruvia::redis_value::kind_type::array) {
            const auto values = latest.array();
            for (std::size_t index = 0; index + 1 < values.size(); index += 2) {
                if (values[index].is_string() &&
                    values[index + 1].is_string()) {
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
                    const auto json = ruvia::json_value::parse(data->second).value();
                    const auto dataType = json.template get<ruvia::string>("dataType").take_value();
                    if (const auto current = json.template get<ruvia::json_value>("value").take_value()) {
                        value = service::message::telemetry::canonicalPointJson(
                            current->view(),
                            dataType ? dataType->view() : std::string_view{}
                        );
                    }
                    if (const auto observed =
                            json.template get<std::int64_t>("observedAt").take_value()) {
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
    static ruvia::db_expr emptyJsonArray();

    template <typename Context>
    static ruvia::task<void> refreshProjection(Context& c) {
        co_await service::common::requirePort<service::common::AccessControlPort>(c, "Access control port is not registered")
            .refresh(service::common::connectionContext(c));
    }

    static ruvia::task<std::optional<service::message::access::session::Entry>> loadSession(ruvia::context& c, std::string_view rawKey);
    static std::string_view projectionField(const ruvia::redis_value& value, std::string_view operation, std::string_view field);
    static ruvia::task<std::optional<service::message::realtime::Device>> loadRealtimeDevice(ruvia::context& c, std::string_view deviceId);

    struct KeyState final {
        std::string name;
        std::string status;
        std::string createdBy;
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
        std::optional<std::string> storedSecret;
    };

    static std::string requestAccessKey(const ruvia::context_request& request);

    template <typename Rows>
    static std::string firstJson(const Rows& rows) {
        if (rows.empty() || rows.front().empty() || rows.front()[0].is_null()) {
            return "[]";
        }
        return rows.front()[0].template as<std::string>().value_or(std::string{});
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

    static std::set<std::string, std::less<>> parseStringArray(std::string_view json);

    template <typename Context>
    ruvia::task<void> ensureDevicesAccessible(Context& c, const std::vector<std::string>& ids, bool requireOperate) {
        const auto actor = co_await service::device::DeviceAccessService::instance().actor(c, c.userId);
        auto queryBuilder = db(c).template repository<service::device::entities::DeviceEntity>().query_builder("scoped_device");
        service::device::DeviceAccessService::addScopedDevicesCtes(queryBuilder, actor);
        std::vector<ruvia::db_expr> deviceIds;
        deviceIds.reserve(ids.size());
        for (const auto& id : ids) {
            deviceIds.push_back(sql::uuid(id));
        }

        queryBuilder.select({ { "value0", ruvia::db_expr::count() } }).from_cte("scoped_device").where(ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">()), ruvia::db_binary_operator::in, ruvia::db_expr::list(deviceIds)).is_true() && (ruvia::db_expr::column("access_rank") >= sql::integer(requireOperate ? 2 : 1)));
        const auto rows = co_await queryBuilder.get_raw_many();
        const auto visible = rows.front()[0].template as<std::int64_t>().value_or(-1);
        if (visible != static_cast<std::int64_t>(ids.size())) {
            service::common::fail(19011, requireOperate ? "所选设备中包含无控制权限的设备" : "所选设备中包含无访问权限的设备", 403);
        }
    }

    static ruvia::task<void> replaceDevices(ruvia::db_transaction& transaction, std::string_view keyId, const std::vector<std::string>& devices);

    template <typename Context>
    ruvia::task<void> ensureKeyNameAvailable(Context& c, std::string_view name, std::optional<std::string_view> except) {
        auto predicate = sql::andAll(
            ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"name">()), ruvia::db_binary_operator::equal, ruvia::db_expr::value(name)),
            ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"deleted_at">()))
        );
        if (except) {
            predicate = ruvia::db_expr::binary(
                predicate,
                ruvia::db_binary_operator::and_,
                ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"id">()), ruvia::db_binary_operator::not_equal, sql::uuid(*except))
            );
        }
        auto queryBuilder = db(c).template repository<service::open_access::entities::OpenAccessKeyEntity>().query_builder();
        queryBuilder.select({ { "value0", sql::integer(1) } }).where(predicate.is_true()).limit(1);
        const auto rows = co_await queryBuilder.get_raw_many();
        if (!rows.empty()) {
            service::common::fail(19003, "调用配置名称已存在", 409);
        }
    }

    template <typename Context>
    ruvia::task<void> ensureWebhookNameAvailable(Context& c, std::string_view accessKeyId, std::string_view name, std::optional<std::string_view> except) {
        auto predicate = sql::andAll(
            ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"access_key_id">()), ruvia::db_binary_operator::equal, sql::uuid(accessKeyId)),
            ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"name">()), ruvia::db_binary_operator::equal, ruvia::db_expr::value(name)),
            ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"deleted_at">()))
        );
        if (except) {
            predicate = ruvia::db_expr::binary(
                predicate,
                ruvia::db_binary_operator::and_,
                ruvia::db_expr::binary(ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"id">()), ruvia::db_binary_operator::not_equal, sql::uuid(*except))
            );
        }
        auto queryBuilder = db(c).template repository<service::open_access::entities::OpenWebhookEntity>().query_builder();
        queryBuilder.select({ { "value0", sql::integer(1) } }).where(predicate.is_true()).limit(1);
        const auto rows = co_await queryBuilder.get_raw_many();
        if (!rows.empty()) {
            service::common::fail(19003, "同一调用配置下的 Webhook 名称已存在", 409);
        }
    }

    template <typename Context>
    ruvia::task<KeyState> requireKey(Context& c, std::string_view id, std::string_view requiredAction = "write") {
        const auto actor = co_await service::auth::ResourceAcl::loadActor(c, c.userId);
        auto queryBuilder = db(c).template repository<service::open_access::entities::OpenAccessKeyEntity>().query_builder();
        queryBuilder.select({ { "name", ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"name">()) }, { "status", sql::text(ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"status">())) }, { "scopes", sql::text(ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"scopes">())) }, { "expires_at", ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"expires_at">()) }) }, { "remark", ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"remark">()) }, { "created_by", sql::text(ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"created_by">())) } }).where((ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"id">()) == sql::uuid(id)) && ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyEntity::column_name<"deleted_at">()).is_null()).limit(1);
        const auto rows = co_await queryBuilder.get_raw_many();
        if (rows.empty()) {
            service::common::fail(19001, "调用配置不存在", 404);
        }
        const auto& row = rows.front();
        KeyState state;
        state.name = row[0].template as<std::string>().value_or(std::string{});
        state.status = row[1].template as<std::string>().value_or(std::string{});
        state.scopes = parseStringArray(row[2].template as<std::string_view>().value_or(std::string_view{}));
        if (!row[3].is_null()) {
            state.expiresAt = row[3].template as<std::string>().value_or(std::string{});
        }
        if (!row[4].is_null()) {
            state.remark = row[4].template as<std::string>().value_or(std::string{});
        }
        state.createdBy = row[5].template as<std::string>().value_or(std::string{});
        if (!actor.superadmin && state.createdBy != actor.userId &&
            !co_await service::auth::ResourceAcl::hasAccess(c, actor, "open_access_key", id, requiredAction)) {
            service::common::fail(19011, "无权访问该调用配置", 403);
        }
        auto devicesQueryBuilder = db(c).template repository<service::open_access::entities::OpenAccessKeyDeviceEntity>().query_builder();
        devicesQueryBuilder.select({ { "device_id", sql::text(ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyDeviceEntity::column_name<"device_id">())) } }).where(ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyDeviceEntity::column_name<"access_key_id">()) == sql::uuid(id)).order_by(ruvia::db_expr::column(service::open_access::entities::OpenAccessKeyDeviceEntity::column_name<"device_id">()));
        const auto devices = co_await devicesQueryBuilder.get_raw_many();
        for (const auto& device : devices) {
            state.deviceIds.emplace_back(device[0].template as<std::string_view>().value_or(std::string_view{}));
        }
        co_return state;
    }

    template <typename Context>
    ruvia::task<WebhookState> requireWebhook(Context& c, std::string_view id, std::string_view requiredAction = "write") {
        auto queryBuilder = db(c).template repository<service::open_access::entities::OpenWebhookEntity>().query_builder();
        queryBuilder.select({ { "access_key_id", sql::text(ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"access_key_id">())) }, { "name", ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"name">()) }, { "url", ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"url">()) }, { "status", sql::text(ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"status">())) }, { "timeout_seconds", ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"timeout_seconds">()) }, { "skip_tls_verify", ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"skip_tls_verify">()) }, { "headers", sql::text(ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"headers">())) }, { "event_types", sql::text(ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"event_types">())) }, { "secret", ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"secret">()) } }).where((ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"id">()) == sql::uuid(id)) && ruvia::db_expr::column(service::open_access::entities::OpenWebhookEntity::column_name<"deleted_at">()).is_null()).limit(1);
        const auto rows = co_await queryBuilder.get_raw_many();
        if (rows.empty()) {
            service::common::fail(19001, "Webhook 不存在", 404);
        }
        const auto& row = rows.front();
        WebhookState state;
        state.accessKeyId = row[0].template as<std::string>().value_or(std::string{});
        state.name = row[1].template as<std::string>().value_or(std::string{});
        state.url = row[2].template as<std::string>().value_or(std::string{});
        state.status = row[3].template as<std::string>().value_or(std::string{});
        state.timeout = row[4].template as<std::int64_t>().value_or(state.timeout);
        state.skipTlsVerify = row[5].template as<bool>().value_or(false);
        state.headers = row[6].template as<std::string>().value_or(std::string{});
        state.events = parseStringArray(row[7].template as<std::string_view>().value_or(std::string_view{}));
        if (const auto rawSecret = row[8].template as<std::string_view>(); rawSecret && !rawSecret->empty()) {
            state.storedSecret = std::string(*rawSecret);
            state.secret = service::common::decryptPersistedSecret(
                service::common::masterSecretKey(c),
                "open_webhook:secret:" + std::string(id),
                *rawSecret
            );
        }
        const auto actor = co_await service::auth::ResourceAcl::loadActor(c, c.userId);
        if (!actor.superadmin &&
            !co_await service::auth::ResourceAcl::hasAccess(c, actor, "open_webhook", id, requiredAction)) {
            (void)co_await requireKey(c, state.accessKeyId, requiredAction);
        }
        co_return state;
    }

    static ruvia::task<void> requireSessionDevice(ruvia::context& c, const AccessSession& session, std::string_view deviceId);

  public:
    // 第三方 /api 历史输出形状（device + points，过滤 JPEG）与 DeviceService::historyQuery 不同，不可复用。
    template <typename Database>
    static auto publicHistoryQuery(Database&& database, std::string_view deviceId, std::string_view start, std::string_view end, std::int64_t pageSize, std::int64_t offset, std::int64_t page)
        -> decltype(database.template repository<service::device::entities::DeviceDataAcquisitionEntity>().query_builder()) {
        using Acquisition = service::device::entities::DeviceDataAcquisitionEntity;
        using Data = service::device::entities::DeviceDataEntity;
        const auto timestamp = [](std::string_view value) {
            return ruvia::db_expr::value(value).cast(ruvia::db_data_type::timestamp_tz);
        };
        const auto emptyArray = []() {
            return ruvia::db_expr::value("[]").cast(ruvia::db_data_type::jsonb);
        };

        ruvia::db_query deviceRef;
        const auto deviceParams = ruvia::db_expr::table_column("device", service::device::entities::DeviceEntity::column_name<"protocol_params">());
        deviceRef
            .select({ ruvia::db_expr::table_column("device", service::device::entities::DeviceEntity::column_name<"id">()), ruvia::db_expr(ruvia::pg_expr::json_get_text(deviceParams, "device_code")).as("code"), ruvia::db_expr::table_column("device", service::device::entities::DeviceEntity::column_name<"name">()) })
            .from(service::device::entities::DeviceEntity::table_name(), "device")
            .where((ruvia::db_expr::table_column("device", service::device::entities::DeviceEntity::column_name<"id">()) == sql::uuid(deviceId)) && ruvia::db_expr::table_column("device", service::device::entities::DeviceEntity::column_name<"deleted_at">()).is_null());

        const auto inRange = (ruvia::db_expr::table_column("record", Acquisition::column_name<"device_id">()) == sql::uuid(deviceId)) &&
            (ruvia::db_expr::table_column("record", Acquisition::column_name<"report_time">()) >= timestamp(start)) &&
            (ruvia::db_expr::table_column("record", Acquisition::column_name<"report_time">()) <= timestamp(end));

        ruvia::db_query counted;
        counted
            .select(ruvia::db_expr::count())
            .from(Acquisition::table_name(), "record")
            .where(inRange);

        ruvia::db_query filtered;
        filtered
            .select({ ruvia::db_expr::table_column("record", Acquisition::column_name<"id">()), ruvia::db_expr::table_column("record", Acquisition::column_name<"device_id">()), ruvia::db_expr::table_column("record", Acquisition::column_name<"report_time">()) })
            .from(Acquisition::table_name(), "record")
            .where(inRange)
            .order_by(ruvia::db_expr::table_column("record", Acquisition::column_name<"report_time">()), ruvia::order_direction::desc)
            .add_order_by(ruvia::db_expr::table_column("record", Acquisition::column_name<"id">()), ruvia::order_direction::desc)
            .limit(static_cast<std::uint64_t>(pageSize))
            .offset(static_cast<std::uint64_t>(offset));

        const auto pointIdCol = ruvia::db_expr::table_column("point", Data::column_name<"point_id">());
        const auto pointNameCol = ruvia::db_expr::table_column("point", Data::column_name<"point_name">());
        const auto pointUnitCol = ruvia::db_expr::table_column("point", Data::column_name<"unit">());
        const auto itemPoint = ruvia::pg_expr::jsonb_build_object({ sql::text("id"), pointIdCol, sql::text("name"), ruvia::db_expr::coalesce({ ruvia::db_expr::null_if(pointNameCol, sql::text("")), pointIdCol }), sql::text("value"), service::device::DeviceService::columnarPointJson("point"), sql::text("unit"), pointUnitCol, sql::text("time"), ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::table_column("filtered", Acquisition::column_name<"report_time">()) }) });
        const std::array<ruvia::db_order_term, 1> pointOrder{ { ruvia::db_order_term{ pointIdCol, ruvia::order_direction::asc, ruvia::db_nulls_order::default_ } } };
        const auto points = ruvia::db_expr::coalesce(
            { ruvia::pg_expr::filter(ruvia::pg_expr::jsonb_agg(itemPoint, pointOrder), pointIdCol.is_not_null()),
              emptyArray() }
        );
        const auto item = ruvia::pg_expr::jsonb_build_object({ sql::text("device"), ruvia::pg_expr::jsonb_build_object({ sql::text("id"), ruvia::db_expr::table_column("device_ref", service::device::entities::DeviceEntity::column_name<"id">()).cast(ruvia::db_data_type::uuid), sql::text("code"), ruvia::db_expr::table_column("device_ref", "code"), sql::text("name"), ruvia::db_expr::table_column("device_ref", service::device::entities::DeviceEntity::column_name<"name">()) }), sql::text("points"), points });
        const auto pointJoinCond = (ruvia::db_expr::table_column("point", Data::column_name<"device_id">()) == ruvia::db_expr::table_column("filtered", Acquisition::column_name<"device_id">())) &&
            (ruvia::db_expr::table_column("point", Data::column_name<"report_time">()) == ruvia::db_expr::table_column("filtered", Acquisition::column_name<"report_time">())) &&
            (ruvia::db_expr::table_column("point", Data::column_name<"acquisition_id">()) == ruvia::db_expr::table_column("filtered", Acquisition::column_name<"id">())) &&
            (ruvia::db_expr::table_column("point", Data::column_name<"value_type">()) != sql::text("media"));

        ruvia::db_query items;
        items
            .select({ ruvia::db_expr::table_column("filtered", Acquisition::column_name<"report_time">()), ruvia::db_expr::table_column("filtered", Acquisition::column_name<"id">()), ruvia::db_expr(item).as("item") })
            .from("filtered")
            .join(ruvia::db_join_type::cross, "device_ref", "device_ref", {})
            .join(ruvia::db_join_type::left, Data::table_name(), "point", pointJoinCond)
            .group_by({ ruvia::db_expr::table_column("filtered", Acquisition::column_name<"report_time">()), ruvia::db_expr::table_column("filtered", Acquisition::column_name<"id">()), ruvia::db_expr::table_column("device_ref", service::device::entities::DeviceEntity::column_name<"id">()), ruvia::db_expr::table_column("device_ref", "code"), ruvia::db_expr::table_column("device_ref", service::device::entities::DeviceEntity::column_name<"name">()) });

        auto queryBuilder = database.template repository<Acquisition>().query_builder("items");
        queryBuilder.with("device_ref", deviceRef).with("counted", counted).with("filtered", filtered).with("items", items);
        const auto total = ruvia::db_expr::coalesce(
            { ruvia::db_expr::subquery(counted), ruvia::db_expr::value(0).cast(ruvia::db_data_type::big_int) }
        );
        const std::array<ruvia::db_order_term, 2> historyOrder{ { ruvia::db_order_term{ ruvia::db_expr::table_column("items", Acquisition::column_name<"report_time">()),
                                                                                        ruvia::order_direction::desc,
                                                                                        ruvia::db_nulls_order::default_ },
                                                                  ruvia::db_order_term{ ruvia::db_expr::table_column("items", Acquisition::column_name<"id">()), ruvia::order_direction::desc, ruvia::db_nulls_order::default_ } } };
        const auto list = ruvia::db_expr::coalesce(
            { ruvia::pg_expr::jsonb_agg(ruvia::db_expr::table_column("items", "item"), historyOrder),
              emptyArray() }
        );
        const auto totalPages = ruvia::db_expr::call("ceil", { ruvia::db_expr::binary(ruvia::db_expr(total).cast(ruvia::db_data_type::numeric), ruvia::db_binary_operator::divide, ruvia::db_expr::value(pageSize).cast(ruvia::db_data_type::numeric)) }).cast(ruvia::db_data_type::big_int);
        queryBuilder.select({ { "value0", ruvia::pg_expr::jsonb_build_object({ sql::text("list"), list, sql::text("total"), total, sql::text("page"), ruvia::db_expr::value(page).cast(ruvia::db_data_type::big_int), sql::text("pageSize"), ruvia::db_expr::value(pageSize).cast(ruvia::db_data_type::big_int), sql::text("totalPages"), totalPages }).cast(ruvia::db_data_type::text) } }).from_cte("items");
        return queryBuilder;
    }
};

} // namespace service::open_access
