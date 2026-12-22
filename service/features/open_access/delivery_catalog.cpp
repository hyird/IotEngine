#include "service/features/open_access/delivery_catalog.h"

#include <array>
#include <cstdint>
#include <iterator>
#include <optional>
#include <string>
#include <type_traits>
#include <utility>

#include <ruvia/db_installer.h>
#include <ruvia/db_pg_repository.h>
#include <ruvia/db_repository.h>

#include "service/common/security/secret_key.h"
#include "service/features/messaging/messaging.processor.h"
#include "service/features/open_access/access.entity.h"
#include "service/modules/device/device.tables.entity.h"
#include "service/modules/open_access/open_access.tables.entity.h"

namespace service::access::delivery {

ruvia::task<BoundDevices> loadBoundDevices(ruvia::web_worker_context& context) {
    using Binding = service::open_access::entities::OpenAccessKeyDeviceEntity;
    auto query = ruvia::db(context).repository<Binding>().query_builder();
    query.select({ { "device_id", Binding::column<"device_id">().to_expr().cast(ruvia::db_data_type::text) } }).distinct();
    auto ids = co_await query.get_scalars<std::string>();
    co_return BoundDevices(std::make_move_iterator(ids.begin()), std::make_move_iterator(ids.end()));
}

template <typename Entity>
ruvia::task<void> loadTargets(ruvia::web_worker_context& context, Catalog& result, std::span<const std::string_view> deviceIds, std::span<const std::string_view> targetIds) {
    constexpr bool mqtt = std::is_same_v<Entity, service::open_access::entities::OpenMqttEntity>;
    const auto option = [&]<bool enabled>(std::string_view column) {
        if constexpr (enabled) {
            return ruvia::db_expr::coalesce({ ruvia::db_expr::table_column("webhook", column), ruvia::db_expr::value("") });
        } else {
            return ruvia::db_expr::value("");
        }
    };
    const auto url = [&] {
        if constexpr (mqtt) {
            return Entity::template column<"broker_url">("webhook").to_expr();
        } else {
            return Entity::template column<"url">("webhook").to_expr();
        }
    }();
    const auto skipTls = [&] {
        if constexpr (mqtt) {
            return ruvia::db_expr::value(false);
        } else {
            return Entity::template column<"skip_tls_verify">("webhook").to_expr();
        }
    }();
    const auto headers = [&] {
        if constexpr (mqtt) {
            return ruvia::db_expr::value("{}");
        } else {
            return (Entity::template column<"headers">("webhook").to_expr()).cast(ruvia::db_data_type::text);
        }
    }();
    const auto expiresAtMs = (ruvia::pg_expr::extract(ruvia::pg_date_part::epoch, service::open_access::entities::OpenAccessKeyEntity::column<"expires_at">("key").to_expr()) * ruvia::db_expr::value(std::int64_t{ 1000 })).cast(ruvia::db_data_type::big_int);
    const auto eventTypes = ruvia::db_expr::call(
        "jsonb_array_elements_text",
        { ruvia::db_expr::case_when(
            { { ruvia::db_expr::call("jsonb_typeof", { Entity::template column<"event_types">("webhook").to_expr() }) == "array",
                Entity::template column<"event_types">("webhook").to_expr() } },
            (ruvia::db_expr::value("[]")).cast(ruvia::db_data_type::jsonb)
        ) }
    );
    auto catalogBuilder = ruvia::db(context).template repository<Entity>().query_builder("webhook");

    const std::array<ruvia::pg_source_column, 1> sourceColumns1{ { { .name_ = "value" } } };
    ruvia::pg_query_builder(catalogBuilder.select({ { "device_id", (service::open_access::entities::OpenAccessKeyDeviceEntity::column<"device_id">("binding").to_expr()).cast(ruvia::db_data_type::text) }, service::device::entities::DeviceEntity::column<"name">("device").as("device_name"), { "device_code", ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get_text(service::device::entities::DeviceEntity::column<"protocol_params">("device").to_expr(), "device_code"), ruvia::db_expr::value("") }) }, { "id", (Entity::template column<"id">("webhook").to_expr()).cast(ruvia::db_data_type::text) }, { "access_key_id", (Entity::template column<"access_key_id">("webhook").to_expr()).cast(ruvia::db_data_type::text) }, { "url", url }, { "secret", option.template operator()<!mqtt>("secret") }, { "headers", headers }, Entity::template column<"timeout_seconds">("webhook").select(), { "skip_tls_verify", skipTls }, { "expires_at_ms", expiresAtMs }, { "event_type", ruvia::db_expr::table_column("event_type", "value") }, { "username", option.template operator()<mqtt>("username") }, { "password", option.template operator()<mqtt>("password") } }).template join<service::open_access::entities::OpenAccessKeyEntity>(ruvia::db_join_type::inner, "key", service::open_access::entities::OpenAccessKeyEntity::column<"id">("key") == Entity::template column<"access_key_id">("webhook")).template join<service::open_access::entities::OpenAccessKeyDeviceEntity>(ruvia::db_join_type::inner, "binding", service::open_access::entities::OpenAccessKeyDeviceEntity::column<"access_key_id">("binding") == service::open_access::entities::OpenAccessKeyEntity::column<"id">("key")).template join<service::device::entities::DeviceEntity>(ruvia::db_join_type::inner, "device", service::device::entities::DeviceEntity::column<"id">("device") == service::open_access::entities::OpenAccessKeyDeviceEntity::column<"device_id">("binding"))).join_function(ruvia::pg_join_type::cross, eventTypes, "event_type", {}, { .lateral_ = true, .columns_ = sourceColumns1 }).builder().where(Entity::template column<"deleted_at">("webhook").is_null()).and_where(Entity::template column<"status">("webhook").to_expr() == ruvia::db_expr::value("enabled")).and_where(service::open_access::entities::OpenAccessKeyEntity::column<"deleted_at">("key").is_null()).and_where(service::open_access::entities::OpenAccessKeyEntity::column<"status">("key") == "enabled").and_where(service::open_access::entities::OpenAccessKeyEntity::column<"expires_at">("key").is_null() || service::open_access::entities::OpenAccessKeyEntity::column<"expires_at">("key").to_expr() > ruvia::db_expr::now()).and_where(service::device::entities::DeviceEntity::column<"deleted_at">("device").is_null()).order_by(service::open_access::entities::OpenAccessKeyDeviceEntity::column<"device_id">("binding").asc()).add_order_by(ruvia::db_expr::table_column("event_type", "value")).add_order_by(Entity::template column<"id">("webhook").asc());
    catalogBuilder.and_where(service::open_access::entities::OpenAccessKeyDeviceEntity::column<"device_id">("binding").in(deviceIds));
    if (!targetIds.empty()) {
        catalogBuilder.and_where(Entity::template column<"id">("webhook").in(targetIds));
    }
    const auto scope = ruvia::db_expr::case_when({ { ruvia::db_expr::binary(ruvia::db_expr::table_column("event_type", "value"), ruvia::db_binary_operator::in, ruvia::db_expr::list({ ruvia::db_expr::value("device.alert.triggered"), ruvia::db_expr::value("device.alert.resolved") })), ruvia::db_expr::value("alert:read") }, { ruvia::db_expr::binary(ruvia::db_expr::table_column("event_type", "value"), ruvia::db_binary_operator::in, ruvia::db_expr::list({ ruvia::db_expr::value("device.command.accepted"), ruvia::db_expr::value("device.command.updated") })), ruvia::db_expr::value("device:command") } }, ruvia::db_expr::value("device:realtime"));
    catalogBuilder.and_where(ruvia::db_expr::call("jsonb_exists", { service::open_access::entities::OpenAccessKeyEntity::column<"scopes">("key").to_expr(), scope }).is_true());
    auto rows = co_await catalogBuilder.template get_many<persistence::DeliveryTarget>();
    const auto masterKey = rows.empty() ? std::string_view{} : service::common::masterSecretKey(context);
    for (auto& row : rows) {
        auto& device = result[row.template get<"device_id">()];
        device.name = std::move(row).template take<"device_name">();
        device.code = std::move(row).template take<"device_code">();
        const auto timeout = row.template get<"timeout_seconds">();
        const auto expiration = row.template has_value<"expires_at_ms">() ? row.template get<"expires_at_ms">() : 0;
        const auto& targetId = row.template get<"id">();
        const auto& rawSecret = row.template get<"secret">();
        auto decryptedSecret = (!mqtt && !rawSecret.empty())
            ? service::common::decryptPersistedSecret(masterKey, "open_webhook:secret:" + targetId, rawSecret)
            : std::string{};
        auto& targets = device.targets[row.template has_value<"event_type">() ? std::move(row).template take<"event_type">() : std::string{}];
        targets.push_back({ std::move(row).template take<"id">(), std::move(row).template take<"access_key_id">(), std::move(row).template take<"url">(), std::move(decryptedSecret), std::move(row).template take<"headers">(), timeout > 0 ? timeout : std::int64_t{ 5 }, row.template get<"skip_tls_verify">(), expiration, std::nullopt });
        if constexpr (mqtt) {
            auto& target = targets.back();
            const auto& rawPassword = row.template get<"password">();
            auto decryptedPassword = !rawPassword.empty()
                ? service::common::decryptPersistedSecret(masterKey, "open_mqtt:password:" + target.id, rawPassword)
                : std::string{};
            target.mqtt = MqttDestination{ std::move(row).template take<"username">(), std::move(decryptedPassword) };
        }
    }
    co_return;
}

ruvia::task<Catalog> loadCatalog(ruvia::web_worker_context& context, std::span<const std::string_view> deviceIds, std::span<const std::string_view> targetIds) {
    Catalog result;
    if (!deviceIds.empty()) {
        co_await loadTargets<service::open_access::entities::OpenWebhookEntity>(context, result, deviceIds, targetIds);
        co_await loadTargets<service::open_access::entities::OpenMqttEntity>(context, result, deviceIds, targetIds);
    }
    co_return result;
}

ruvia::task<BoundDevices> reloadCatalog(ruvia::web_worker_context& context, std::string_view receiptConsumer, const std::vector<message::StreamMessage>& messages) {
    const auto eventIds = service::messaging::idempotency::eventIds(messages);
    auto devices = co_await loadBoundDevices(context);
    co_await service::messaging::idempotency::markProcessed(context, receiptConsumer, eventIds);
    co_return devices;
}

} // namespace service::access::delivery
