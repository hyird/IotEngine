#include "service/features/open_access/delivery_catalog.h"

#include <algorithm>
#include <array>
#include <cstdint>
#include <iterator>
#include <memory>
#include <stdexcept>
#include <string>
#include <utility>

#include <ruvia/db_installer.h>
#include <ruvia/db_pg_repository.h>
#include <ruvia/db_repository.h>

#include "service/common/access/access.message.h"
#include "service/common/database/expression.h"
#include "service/common/security/secret_key.h"
#include "service/features/messaging/messaging.processor.h"
#include "service/features/open_access/access.entity.h"
#include "service/modules/device/device.tables.entity.h"
#include "service/modules/open_access/open_access.tables.entity.h"

namespace service::access::delivery {

namespace {

namespace sql = service::common::database;
using Binding = service::open_access::entities::OpenAccessKeyDeviceEntity;
using Key = service::open_access::entities::OpenAccessKeyEntity;
using Entity = service::open_access::entities::OpenDeliveryTargetEntity;
using Device = service::device::entities::DeviceEntity;

auto targetQuery(ruvia::web_worker_context& context, std::span<const std::string_view> deviceIds, std::span<const std::string_view> targetIds) {
    const auto expiration = (ruvia::pg_expr::extract(ruvia::pg_date_part::epoch, Key::column<"expires_at">("key").to_expr()) * ruvia::db_expr::value(std::int64_t{ 1000 })).cast(ruvia::db_data_type::big_int);
    auto query = ruvia::db(context).repository<Entity>().query_builder("t");
    query.select({ { "device_id", sql::text(Binding::column<"device_id">("binding").to_expr()) }, Device::column<"name">("device").as("device_name"), { "device_code", ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get_text(Device::column<"protocol_params">("device").to_expr(), "device_code"), ruvia::db_expr::value("") }) }, { "id", sql::text(Entity::column<"id">("t").to_expr()) }, { "access_key_id", sql::text(Entity::column<"access_key_id">("t").to_expr()) }, Entity::column<"kind">("t").select(), Entity::column<"url">("t").select(), Entity::column<"secret">("t").select(), { "headers", sql::text(Entity::column<"headers">("t").to_expr()) }, Entity::column<"timeout_seconds">("t").select(), Entity::column<"skip_tls_verify">("t").select(), { "expires_at_ms", expiration }, { "event_types", sql::text(Entity::column<"event_types">("t").to_expr()) }, { "scopes", sql::text(Key::column<"scopes">("key").to_expr()) }, Entity::column<"username">("t").select(), Entity::column<"password">("t").select() }).join<Key>(ruvia::db_join_type::inner, "key", Key::column<"id">("key") == Entity::column<"access_key_id">("t")).join<Binding>(ruvia::db_join_type::inner, "binding", Binding::column<"access_key_id">("binding") == Key::column<"id">("key")).join<Device>(ruvia::db_join_type::inner, "device", Device::column<"id">("device") == Binding::column<"device_id">("binding")).where(Binding::column<"device_id">("binding").in(deviceIds)).and_where(Entity::column<"deleted_at">("t").is_null()).and_where(Entity::column<"status">("t") == "enabled").and_where(Key::column<"deleted_at">("key").is_null()).and_where(Key::column<"status">("key") == "enabled").and_where(Key::column<"expires_at">("key").is_null() || Key::column<"expires_at">("key").to_expr() > ruvia::db_expr::now()).and_where(Device::column<"deleted_at">("device").is_null()).order_by(Entity::column<"id">("t").asc());
    if (!targetIds.empty()) {
        query.and_where(Entity::column<"id">("t").in(targetIds));
    }
    return query;
}

std::shared_ptr<const Target> decodeTarget(persistence::DeliveryTarget& row, std::string_view masterKey) {
    auto target = std::make_shared<Target>();
    target->id = std::move(row).take<"id">();
    target->accessKeyId = std::move(row).take<"access_key_id">();
    target->url = std::move(row).take<"url">();
    target->timeout = row.get<"timeout_seconds">();
    if (row.has_value<"expires_at_ms">()) {
        target->expiresAtMs = row.get<"expires_at_ms">();
    }
    if (row.get<"kind">() == "mqtt") {
        auto& mqtt = target->mqtt.emplace();
        if (row.has_value<"username">()) {
            mqtt.username = std::move(row).take<"username">();
        }
        if (row.has_value<"password">()) {
            mqtt.password = service::common::decryptPersistedSecret(masterKey, "open_delivery_target:mqtt:password:" + target->id, row.get<"password">());
        }
    } else if (row.get<"kind">() == "webhook") {
        target->headers = std::move(row).take<"headers">();
        target->skipTlsVerify = row.get<"skip_tls_verify">();
        if (row.has_value<"secret">()) {
            target->secret = service::common::decryptPersistedSecret(masterKey, "open_delivery_target:webhook:secret:" + target->id, row.get<"secret">());
        }
    } else {
        throw std::invalid_argument("invalid open access delivery target kind");
    }
    return target;
}

} // namespace

ruvia::task<BoundDevices> loadBoundDevices(ruvia::web_worker_context& context) {
    auto query = ruvia::db(context).repository<Binding>().query_builder();
    query.select({ { "device_id", sql::text(Binding::column<"device_id">().to_expr()) } }).distinct();
    auto ids = co_await query.get_scalars<std::string>();
    co_return BoundDevices(std::make_move_iterator(ids.begin()), std::make_move_iterator(ids.end()));
}

ruvia::task<Catalog> loadCatalog(ruvia::web_worker_context& context, std::span<const std::string_view> deviceIds, std::span<const std::string_view> targetIds) {
    Catalog catalog;
    if (deviceIds.empty()) {
        co_return catalog;
    }
    auto query = targetQuery(context, deviceIds, targetIds);
    auto rows = co_await query.get_many<persistence::DeliveryTarget>();
    const auto masterKey = rows.empty() ? std::string_view{} : service::common::masterSecretKey(context);
    // 按目标分组；同一目标的订阅、授权和凭据只解析一次，事件数不放大数据库结果集。
    for (std::size_t begin = 0, end = 0; begin < rows.size(); begin = end) {
        auto& first = rows[begin];
        end = begin + 1;
        while (end < rows.size() && rows[end].get<"id">() == first.get<"id">()) {
            ++end;
        }
        const auto scopes = message::access::session::parseStringArray(first.get<"scopes">());
        const auto events = message::access::session::parseStringArray(first.get<"event_types">());
        std::array<std::string_view, message::kWebhookEvents.size()> allowed;
        std::size_t count = 0;
        for (const auto event : message::kWebhookEvents) {
            const std::string_view scope = event.starts_with("device.alert.") ? "alert:read" : event.starts_with("device.command.") ? "device:command"
                                                                                                                                    : "device:realtime";
            if (std::ranges::find(events, event) != events.end() && std::ranges::find(scopes, scope) != scopes.end()) {
                allowed[count++] = event;
            }
        }
        if (count == 0) {
            continue;
        }
        const auto target = decodeTarget(first, masterKey);
        for (std::size_t index = begin; index < end; ++index) {
            auto& row = rows[index];
            auto [device, inserted] = catalog.try_emplace(std::move(row).take<"device_id">());
            if (inserted) {
                device->second.name = std::move(row).take<"device_name">();
                device->second.code = std::move(row).take<"device_code">();
            }
            for (const auto event : std::span(allowed).first(count)) {
                device->second.targets[event].push_back(target);
            }
        }
    }
    co_return catalog;
}

ruvia::task<BoundDevices> reloadCatalog(ruvia::web_worker_context& context, std::string_view receiptConsumer, const std::vector<message::StreamMessage>& messages) {
    const auto eventIds = service::messaging::idempotency::eventIds(messages);
    auto devices = co_await loadBoundDevices(context);
    co_await service::messaging::idempotency::markProcessed(context, receiptConsumer, eventIds);
    co_return devices;
}

} // namespace service::access::delivery
