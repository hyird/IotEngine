#pragma once

#include <algorithm>
#include <array>
#include <cstdint>
#include <db_query.h>
#include <db_repository.h>
#include <memory>
#include <model.h>
#include <optional>
#include <redis_executor.h>
#include <set>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <task.h>
#include <type_traits>
#include <vector>
#include <web_worker.h>

#include "service/common/http.h"
#include "service/common/message.h"
#include "service/common/timestamp.h"
#include "service/common/uuid.h"
#include "service/common/worker.h"
#include "service/features/access/access.entity.h"
#include "service/features/access/access.types.h"
#include "service/features/configuration/configuration.entity.h"
#include "service/features/live/live.service.h"
#include "service/features/messaging/messaging.service.h"
#include "service/features/messaging/messaging.transport.h"
#include "service/utils/json.h"
#include "service/utils/mqtt.h"
#include "service/utils/number.h"
#include "service/utils/redis.h"
#include "service/utils/text.h"
#include "service/utils/uuid.h"

namespace service::access::session {

template <typename Context>
ruvia::task<void> refresh(Context& context, bool onlyIfMissing = false) {
    // Serialize the database snapshot and Redis pointer swap across service instances.
    // The lock is held only by cold-path configuration projection, never by API reads.
    auto transaction = co_await context.db().begin_transaction();
    co_await transaction.advisory_lock(service::message::lock::kAccessSessionProjection);
    if (onlyIfMissing) {
        const std::vector<std::string> activeArguments{ "GET", std::string(service::message::access::session::kActiveVersionKey) };
        const auto active = co_await context.redis().command(std::vector<std::string_view>(activeArguments.begin(), activeArguments.end()));
        if (!active.is_null()) {
            if (active.kind() != ruvia::redis_value::kind_type::string) {
                service::utils::redis::throwValue(
                    "read active access-session projection",
                    active
                );
            }
            co_await transaction.commit();
            co_return;
        }
    }
    ruvia::db_query snapshot;
    const auto expiresAtMs = (ruvia::db_expr::coalesce({ (ruvia::db_expr::binary((service::access::persistence::OpenAccessKeyEntity::column<"expires_at">("key").to_expr()).extract(ruvia::db_date_part::epoch), ruvia::db_binary_operator::multiply, ruvia::db_expr::value(std::int64_t{ 1000 }))).cast(ruvia::db_data_type::big_int), ruvia::db_expr::value(std::int64_t{ 0 }) })).cast(ruvia::db_data_type::text);
    const std::array bindingOrder{
        ruvia::db_order_term{ service::access::persistence::OpenAccessKeyDeviceEntity::column<"device_id">("binding").to_expr() }
    };
    const auto bindingIds = ruvia::db_expr::aggregate(
        "jsonb_agg",
        { (service::access::persistence::OpenAccessKeyDeviceEntity::column<"device_id">("binding").to_expr()).cast(ruvia::db_data_type::text) },
        false,
        bindingOrder
    );
    const auto bindingIdsOrEmpty = ruvia::db_expr::coalesce({ (bindingIds).filter(ruvia::db_predicate((ruvia::db_expr::unary(ruvia::db_unary_operator::is_not_null, service::access::persistence::OpenAccessKeyDeviceEntity::column<"device_id">("binding").to_expr())).owned())), (ruvia::db_expr::value("[]")).cast(ruvia::db_data_type::jsonb) });
    auto snapshotBuilder = transaction.template repository<service::access::persistence::OpenAccessKeyEntity>().query_builder("key");
    snapshotBuilder.select({ { "access_key_hash", service::access::persistence::OpenAccessKeyEntity::column<"access_key_hash">("key").to_expr() }, { "id", (service::access::persistence::OpenAccessKeyEntity::column<"id">("key").to_expr()).cast(ruvia::db_data_type::text) }, { "name", service::access::persistence::OpenAccessKeyEntity::column<"name">("key").to_expr() }, { "status", (service::access::persistence::OpenAccessKeyEntity::column<"status">("key").to_expr()).cast(ruvia::db_data_type::text) }, { "value4", expiresAtMs }, { "scopes", (service::access::persistence::OpenAccessKeyEntity::column<"scopes">("key").to_expr()).cast(ruvia::db_data_type::text) }, { "value6", (bindingIdsOrEmpty).cast(ruvia::db_data_type::text) } }).template join<service::access::persistence::OpenAccessKeyDeviceEntity>(ruvia::db_join_type::left, "binding", ruvia::db_predicate((ruvia::db_expr::binary(service::access::persistence::OpenAccessKeyDeviceEntity::column<"access_key_id">("binding").to_expr(), ruvia::db_binary_operator::equal, service::access::persistence::OpenAccessKeyEntity::column<"id">("key").to_expr())).owned())).where(ruvia::db_predicate((ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, service::access::persistence::OpenAccessKeyEntity::column<"deleted_at">("key").to_expr())).owned())).group_by({ service::access::persistence::OpenAccessKeyEntity::column<"id">("key").to_expr() }).order_by(service::access::persistence::OpenAccessKeyEntity::column<"id">("key").to_expr());
    const auto rows = co_await snapshotBuilder.get_raw_many();

    const auto version = service::utils::nextUuid(context.template worker_state<service::common::UuidV7State>());
    const auto versionKey = std::string(service::message::access::session::kVersionPrefix) + version;
    constexpr std::size_t chunkSize = 128;
    for (std::size_t offset = 0; offset < rows.size(); offset += chunkSize) {
        const auto end = std::min(rows.size(), offset + chunkSize);
        std::vector<std::string> command{ "HSET", versionKey };
        command.reserve(2 + (end - offset) * 2);
        for (std::size_t index = offset; index < end; ++index) {
            const auto& row = rows[index];
            command.emplace_back(row[0].value().value_or(std::string_view{}));
            command.push_back(service::message::access::session::encode(row[1].value().value_or(std::string_view{}), row[2].value().value_or(std::string_view{}), row[3].value().value_or(std::string_view{}), row[4].value().value_or(std::string_view{}), row[5].value().value_or(std::string_view{}), row[6].value().value_or(std::string_view{})));
        }
        (void)co_await context.redis().command(std::vector<std::string_view>(command.begin(), command.end()));
    }
    if (rows.empty()) {
        const std::vector<std::string> readyArguments{ "HSET", versionKey, "__ready", "1" };
        (void)co_await context.redis().command(std::vector<std::string_view>(readyArguments.begin(), readyArguments.end()));
    }
    const std::vector<std::string> expireArguments{ "EXPIRE", versionKey, "600" };
    (void)co_await context.redis().command(std::vector<std::string_view>(expireArguments.begin(), expireArguments.end()));

    const std::string activeKey(service::message::access::session::kActiveVersionKey);
    const std::string_view keys[]{ activeKey, versionKey };
    const std::string prefix(service::message::access::session::kVersionPrefix);
    const std::string grace = "120";
    const std::string_view args[]{ version, prefix, grace };
    const auto reply = co_await context.redis().eval(persistence::kSessionActivateScript, keys, args);
    if (reply.kind() != ruvia::redis_value::kind_type::string) {
        service::utils::redis::throwValue("activate access-session projection", reply);
    }
    co_await transaction.commit();
    co_await service::live::publish(context.redis(), context.template worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, service::message::live::topic::kAccess);
}

template <typename Context>
ruvia::task<void> ensure(Context& context) {
    const std::vector<std::string> activeArguments{ "GET", std::string(service::message::access::session::kActiveVersionKey) };
    const auto active = co_await context.redis().command(std::vector<std::string_view>(activeArguments.begin(), activeArguments.end()));
    if (!active.is_null()) {
        if (active.kind() != ruvia::redis_value::kind_type::string) {
            service::utils::redis::throwValue(
                "read active access-session projection",
                active
            );
        }
        co_return;
    }
    co_await refresh(context, true);
}

// 消费访问会话变更：存在未处理且影响会话的事件（access_key、device）时重建会话投影，随后持久化消费回执。
inline ruvia::task<void> applyChanges(ruvia::web_worker_context& context, std::string_view receiptConsumer, const std::vector<message::StreamMessage>& messages) {
    const auto eventIds = service::messaging::idempotency::eventIds(messages);
    const auto pendingIds = co_await service::messaging::idempotency::pending(context, receiptConsumer, eventIds);
    const bool changed = std::ranges::any_of(messages, [&pendingIds](const message::StreamMessage& message) {
        const auto aggregate = message.get("aggregate");
        return service::messaging::idempotency::shouldProcess(message, pendingIds) &&
            (aggregate == "access_key" || aggregate == "device");
    });
    if (changed) {
        co_await refresh(context);
    }
    co_await service::messaging::idempotency::markProcessed(context, receiptConsumer, eventIds);
}

} // namespace service::access::session

namespace service::access::delivery {

template <typename Entity>
ruvia::task<void> loadTargets(ruvia::web_worker_context& context, Catalog& result) {
    constexpr bool mqtt = std::is_same_v<Entity, service::access::persistence::OpenMqttEntity>;
    ruvia::db_query catalog;
    const auto option = [&]<bool enabled>(std::string_view column) {
        if constexpr (enabled) {
            return ruvia::db_expr::coalesce({ ruvia::db_expr::column(column, "webhook"), ruvia::db_expr::value("") });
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
            return ruvia::db_expr::value("0");
        } else {
            return ruvia::db_expr::case_when({ { Entity::template column<"skip_tls_verify">("webhook").to_expr(), ruvia::db_expr::value("1") } }, ruvia::db_expr::value("0"));
        }
    }();
    const auto headers = [&] {
        if constexpr (mqtt) {
            return ruvia::db_expr::value("{}");
        } else {
            return (Entity::template column<"headers">("webhook").to_expr()).cast(ruvia::db_data_type::text);
        }
    }();
    const auto expiresAtMs = (ruvia::db_expr::coalesce({ (ruvia::db_expr::binary((service::access::persistence::OpenAccessKeyEntity::column<"expires_at">("key").to_expr()).extract(ruvia::db_date_part::epoch), ruvia::db_binary_operator::multiply, ruvia::db_expr::value(std::int64_t{ 1000 }))).cast(ruvia::db_data_type::big_int), ruvia::db_expr::value(std::int64_t{ 0 }) })).cast(ruvia::db_data_type::text);
    const auto eventTypes = ruvia::db_expr::call(
        "jsonb_array_elements_text",
        { ruvia::db_expr::case_when(
            { { ruvia::db_expr::binary(
                    ruvia::db_expr::call("jsonb_typeof", { Entity::template column<"event_types">("webhook").to_expr() }),
                    ruvia::db_binary_operator::equal,
                    ruvia::db_expr::value("array")
                ),
                Entity::template column<"event_types">("webhook").to_expr() } },
            (ruvia::db_expr::value("[]")).cast(ruvia::db_data_type::jsonb)
        ) }
    );
    auto catalogBuilder = context.db().template repository<Entity>().query_builder("webhook");

    const std::array<ruvia::db_source_column, 1> sourceColumns1{ { { .name_ = "value" } } };
    catalogBuilder.select({ { "device_id", (service::access::persistence::OpenAccessKeyDeviceEntity::column<"device_id">("binding").to_expr()).cast(ruvia::db_data_type::text) }, { "name", service::configuration::persistence::DeviceEntity::column<"name">("device").to_expr() }, { "protocol_params", ruvia::db_expr::coalesce({ ruvia::db_expr::binary(service::configuration::persistence::DeviceEntity::column<"protocol_params">("device").to_expr(), ruvia::db_binary_operator::json_get_text, ruvia::db_expr::value("device_code")), ruvia::db_expr::value("") }) }, { "id", (Entity::template column<"id">("webhook").to_expr()).cast(ruvia::db_data_type::text) }, { "access_key_id", (Entity::template column<"access_key_id">("webhook").to_expr()).cast(ruvia::db_data_type::text) }, { "value5", url }, { "value6", option.template operator()<!mqtt>("secret") }, { "value7", headers }, { "timeout_seconds", (Entity::template column<"timeout_seconds">("webhook").to_expr()).cast(ruvia::db_data_type::text) }, { "value9", skipTls }, { "value10", expiresAtMs }, { "value", ruvia::db_expr::column("value", "event_type") }, { "value12", option.template operator()<mqtt>("username") }, { "value13", option.template operator()<mqtt>("password") } }).template join<service::access::persistence::OpenAccessKeyEntity>(ruvia::db_join_type::inner, "key", ruvia::db_predicate((ruvia::db_expr::binary(service::access::persistence::OpenAccessKeyEntity::column<"id">("key").to_expr(), ruvia::db_binary_operator::equal, Entity::template column<"access_key_id">("webhook").to_expr())).owned())).template join<service::access::persistence::OpenAccessKeyDeviceEntity>(ruvia::db_join_type::inner, "binding", ruvia::db_predicate((ruvia::db_expr::binary(service::access::persistence::OpenAccessKeyDeviceEntity::column<"access_key_id">("binding").to_expr(), ruvia::db_binary_operator::equal, service::access::persistence::OpenAccessKeyEntity::column<"id">("key").to_expr())).owned())).template join<service::configuration::persistence::DeviceEntity>(ruvia::db_join_type::inner, "device", ruvia::db_predicate((ruvia::db_expr::binary(service::configuration::persistence::DeviceEntity::column<"id">("device").to_expr(), ruvia::db_binary_operator::equal, service::access::persistence::OpenAccessKeyDeviceEntity::column<"device_id">("binding").to_expr())).owned())).join_function(ruvia::db_join_type::cross, eventTypes, "event_type", {}, { .lateral_ = true, .columns_ = sourceColumns1 }).where(ruvia::db_predicate((ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, Entity::template column<"deleted_at">("webhook").to_expr())).owned())).and_where(ruvia::db_predicate((ruvia::db_expr::binary(Entity::template column<"status">("webhook").to_expr(), ruvia::db_binary_operator::equal, ruvia::db_expr::value("enabled"))).owned())).and_where(ruvia::db_predicate((ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, service::access::persistence::OpenAccessKeyEntity::column<"deleted_at">("key").to_expr())).owned())).and_where(ruvia::db_predicate((ruvia::db_expr::binary(service::access::persistence::OpenAccessKeyEntity::column<"status">("key").to_expr(), ruvia::db_binary_operator::equal, ruvia::db_expr::value("enabled"))).owned())).and_where(ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, service::access::persistence::OpenAccessKeyEntity::column<"expires_at">("key").to_expr()), ruvia::db_binary_operator::or_, ruvia::db_expr::binary(service::access::persistence::OpenAccessKeyEntity::column<"expires_at">("key").to_expr(), ruvia::db_binary_operator::greater, ruvia::db_expr::call("now")))).owned())).and_where(ruvia::db_predicate((ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, service::configuration::persistence::DeviceEntity::column<"deleted_at">("device").to_expr())).owned())).order_by(service::access::persistence::OpenAccessKeyDeviceEntity::column<"device_id">("binding").to_expr()).add_order_by(ruvia::db_expr::column("value", "event_type")).add_order_by(Entity::template column<"id">("webhook").to_expr());
    if constexpr (mqtt) {
        const auto scope = ruvia::db_expr::case_when({ { ruvia::db_expr::binary(ruvia::db_expr::column("value", "event_type"), ruvia::db_binary_operator::in, ruvia::db_expr::list({ ruvia::db_expr::value("device.alert.triggered"), ruvia::db_expr::value("device.alert.resolved") })), ruvia::db_expr::value("alert:read") }, { ruvia::db_expr::binary(ruvia::db_expr::column("value", "event_type"), ruvia::db_binary_operator::in, ruvia::db_expr::list({ ruvia::db_expr::value("device.command.accepted"), ruvia::db_expr::value("device.command.updated") })), ruvia::db_expr::value("device:command") } }, ruvia::db_expr::value("device:realtime"));
        catalogBuilder.and_where(ruvia::db_predicate((ruvia::db_expr::call("jsonb_exists", { service::access::persistence::OpenAccessKeyEntity::column<"scopes">("key").to_expr(), scope })).owned()));
    }
    const auto rows = co_await catalogBuilder.get_raw_many();
    for (const auto& row : rows) {
        const std::string deviceId(row[0].value().value_or(std::string_view{}));
        auto& device = result[deviceId];
        device.name.assign(row[1].value().value_or(std::string_view{}));
        device.code.assign(row[2].value().value_or(std::string_view{}));
        const auto timeout =
            service::utils::parseInt64(std::optional<std::string_view>{ row[8].value().value_or(std::string_view{}) })
                .value_or(5);
        const auto expiresAtMs =
            service::utils::parseInt64(std::optional<std::string_view>{ row[10].value().value_or(std::string_view{}) })
                .value_or(0);
        device.targets[std::string(row[11].value().value_or(std::string_view{}))].push_back(
            { std::string(row[3].value().value_or(std::string_view{})), std::string(row[4].value().value_or(std::string_view{})), std::string(row[5].value().value_or(std::string_view{})), std::string(row[6].value().value_or(std::string_view{})), std::string(row[7].value().value_or(std::string_view{})), timeout > 0 ? timeout : std::int64_t{ 5 }, row[9].value().value_or(std::string_view{}) == "1", expiresAtMs, std::nullopt }
        );
        if constexpr (mqtt) {
            auto& target = device.targets[std::string(row[11].value().value_or(std::string_view{}))].back();
            target.mqtt = MqttDestination{ std::string(row[12].value().value_or(std::string_view{})),
                                           std::string(row[13].value().value_or(std::string_view{})) };
        }
    }
    co_return;
}

inline ruvia::task<Catalog> loadCatalog(ruvia::web_worker_context& context) {
    Catalog result;
    co_await loadTargets<service::access::persistence::OpenWebhookEntity>(context, result);
    co_await loadTargets<service::access::persistence::OpenMqttEntity>(context, result);
    co_return result;
}

// 每批消费都按当前授权重新加载投递目录（各实例独立消费共享数据），随后持久化目录变更事件的消费回执。
inline ruvia::task<Catalog> reloadCatalog(ruvia::web_worker_context& context, std::string_view receiptConsumer, const std::vector<message::StreamMessage>& messages) {
    const auto eventIds = service::messaging::idempotency::eventIds(messages);
    auto catalog = co_await loadCatalog(context);
    co_await service::messaging::idempotency::markProcessed(context, receiptConsumer, eventIds);
    co_return catalog;
}

template <typename Entity>
ruvia::task<void> persistTargetResults(
    ruvia::web_worker_context& context,
    const std::vector<message::StreamMessage>& messages
) {
    constexpr bool mqtt = std::is_same_v<Entity, service::access::persistence::OpenMqttEntity>;
    using Log = service::access::persistence::OpenAccessLogEntity;
    if (messages.empty()) {
        co_return;
    }
    ruvia::db_query incoming;
    for (std::size_t index = 0; index < messages.size(); ++index) {
        const auto httpStatus = service::utils::parseInt64(
            std::optional<std::string_view>(messages[index].get("http_status"))
        );
        const auto completedAt = service::utils::parseInt64(
            std::optional<std::string_view>(messages[index].get("completed_at_ms"))
        );
        incoming.values({ (ruvia::db_expr::value(static_cast<std::int64_t>(index))).cast(ruvia::db_data_type::big_int), (ruvia::db_expr::value(messages[index].get("log_id"))).cast(ruvia::db_data_type::uuid), (ruvia::db_expr::value(messages[index].get("access_key_id"))).cast(ruvia::db_data_type::uuid), (ruvia::db_expr::value(messages[index].get(mqtt ? "mqtt_id" : "webhook_id"))).cast(ruvia::db_data_type::uuid), (ruvia::db_expr::value(messages[index].get("event_type"))).cast(ruvia::db_data_type::text), (ruvia::db_expr::value(messages[index].get("status"))).cast(ruvia::db_data_type::text), (ruvia::db_expr::value(messages[index].get("target"))).cast(ruvia::db_data_type::text), (ruvia::db_expr::value(httpStatus.value_or(0))).cast(ruvia::db_data_type::big_int), (ruvia::db_expr::value(messages[index].get("device_id"))).cast(ruvia::db_data_type::uuid), (ruvia::db_expr::value(messages[index].get("device_code"))).cast(ruvia::db_data_type::text), (ruvia::db_expr::value(messages[index].get("message"))).cast(ruvia::db_data_type::text), (ruvia::db_expr::value(messages[index].get("request_payload"))).cast(ruvia::db_data_type::jsonb), (ruvia::db_expr::value(messages[index].get("response_payload"))).cast(ruvia::db_data_type::jsonb), (ruvia::db_expr::value(completedAt.value_or(service::message::utcNowMilliseconds()))).cast(ruvia::db_data_type::big_int) });
    }
    ruvia::db_query latest;
    latest
        .select(ruvia::db_expr::star())
        .distinct_on({ ruvia::db_expr::column("target_id", "incoming") })
        .from("incoming", "incoming")
        .order_by(ruvia::db_expr::column("target_id", "incoming"))
        .add_order_by(ruvia::db_expr::column("completed_at_ms", "incoming"), ruvia::order_direction::desc)
        .add_order_by(ruvia::db_expr::column("sequence", "incoming"), ruvia::order_direction::desc);

    ruvia::db_query summary;
    const auto successfulAt = (ruvia::db_expr::aggregate("max", { ruvia::db_expr::column("completed_at_ms", "incoming") })).filter(ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::column("status", "incoming"), ruvia::db_binary_operator::equal, ruvia::db_expr::value("success"))).owned()));
    const auto failedAt = (ruvia::db_expr::aggregate("max", { ruvia::db_expr::column("completed_at_ms", "incoming") })).filter(ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::column("status", "incoming"), ruvia::db_binary_operator::equal, ruvia::db_expr::value("failed"))).owned()));
    summary
        .select({ ruvia::db_expr::column("target_id", "incoming"), (successfulAt).as("last_success_ms"), (failedAt).as("last_failure_ms") })
        .from("incoming", "incoming")
        .group_by({ ruvia::db_expr::column("target_id", "incoming") });

    ruvia::db_query updated;
    const auto asTimestamp = [&updated](ruvia::db_expr milliseconds) {
        return ruvia::db_expr::call(
            "to_timestamp",
            { ruvia::db_expr::binary(
                (milliseconds).cast(ruvia::db_data_type::double_),
                ruvia::db_binary_operator::divide,
                ruvia::db_expr::value(1000.0)
            ) }
        );
    };
    const auto epoch = ruvia::db_expr::call("to_timestamp", { ruvia::db_expr::value(0.0) });
    const auto latestTimestamp = asTimestamp(
        ruvia::db_expr::column("completed_at_ms", "latest")
    );
    const auto successTimestamp = asTimestamp(
        ruvia::db_expr::column("last_success_ms", "summary")
    );
    const auto failureTimestamp = asTimestamp(
        ruvia::db_expr::column("last_failure_ms", "summary")
    );
    const auto latestIsNewer = ruvia::db_expr::binary(
        ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, Entity::template column<"last_triggered_at">("webhook").to_expr()),
        ruvia::db_binary_operator::or_,
        ruvia::db_expr::binary(Entity::template column<"last_triggered_at">("webhook").to_expr(), ruvia::db_binary_operator::less_equal, latestTimestamp)
    );
    updated
        .update(Entity::table_name(), "webhook")
        .set({ Entity::template column<"last_triggered_at">().name(), ruvia::db_expr::greatest({ ruvia::db_expr::coalesce({ Entity::template column<"last_triggered_at">("webhook").to_expr(), epoch }), latestTimestamp }) })
        .set({ Entity::template column<"last_success_at">().name(), ruvia::db_expr::case_when({ { ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column("last_success_ms", "summary")), Entity::template column<"last_success_at">("webhook").to_expr() } }, ruvia::db_expr::greatest({ ruvia::db_expr::coalesce({ Entity::template column<"last_success_at">("webhook").to_expr(), epoch }), successTimestamp })) })
        .set({ Entity::template column<"last_failure_at">().name(), ruvia::db_expr::case_when({ { ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column("last_failure_ms", "summary")), Entity::template column<"last_failure_at">("webhook").to_expr() } }, ruvia::db_expr::greatest({ ruvia::db_expr::coalesce({ Entity::template column<"last_failure_at">("webhook").to_expr(), epoch }), failureTimestamp })) })
        .set({ Entity::template column<"last_error">().name(), ruvia::db_expr::case_when({ { latestIsNewer, ruvia::db_expr::null_if(ruvia::db_expr::column("message", "latest"), ruvia::db_expr::value("")) } }, Entity::template column<"last_error">("webhook").to_expr()) })
        .set({ Entity::template column<"updated_at">().name(), ruvia::db_expr::call("now") })
        .update_from("summary", "summary")
        .join(ruvia::db_join_type::inner, "latest", ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::column("target_id", "latest"), ruvia::db_binary_operator::equal, ruvia::db_expr::column("target_id", "summary"))).owned()), "latest")
        .where(ruvia::db_predicate((ruvia::db_expr::binary(Entity::template column<"id">("webhook").to_expr(), ruvia::db_binary_operator::equal, ruvia::db_expr::column("target_id", "summary"))).owned()))
        .and_where(ruvia::db_predicate((ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, Entity::template column<"deleted_at">("webhook").to_expr())).owned()))
        .returning({ Entity::template column<"id">("webhook").to_expr() });
    if constexpr (!mqtt) {
        updated.set({ Entity::template column<"last_http_status">().name(), ruvia::db_expr::case_when({ { latestIsNewer, ruvia::db_expr::null_if(ruvia::db_expr::column("http_status", "latest"), ruvia::db_expr::value(std::int64_t{ 0 })) } }, Entity::template column<"last_http_status">("webhook").to_expr()) });
    }

    ruvia::db_query logRows;
    logRows
        .select({ ruvia::db_expr::column("log_id", "incoming"), ruvia::db_expr::column("access_key_id", "incoming"), mqtt ? ruvia::db_expr::null() : ruvia::db_expr::column("target_id", "incoming"), mqtt ? ruvia::db_expr::column("target_id", "incoming") : ruvia::db_expr::null(), ruvia::db_expr::value("push"), ruvia::db_expr::value(mqtt ? "mqtt" : "webhook"), ruvia::db_expr::column("event_type", "incoming"), ruvia::db_expr::column("status", "incoming"), ruvia::db_expr::value(mqtt ? "PUBLISH" : "POST"), ruvia::db_expr::column("target", "incoming"), ruvia::db_expr::null_if(ruvia::db_expr::column("http_status", "incoming"), ruvia::db_expr::value(std::int64_t{ 0 })), ruvia::db_expr::column("device_id", "incoming"), ruvia::db_expr::null_if(ruvia::db_expr::column("device_code", "incoming"), ruvia::db_expr::value("")), ruvia::db_expr::null_if(ruvia::db_expr::column("message", "incoming"), ruvia::db_expr::value("")), ruvia::db_expr::column("request_payload", "incoming"), ruvia::db_expr::column("response_payload", "incoming") })
        .from("incoming", "incoming");

    const std::array<std::string_view, 16> writeColumns{ Log::column<"id">().name(), Log::column<"access_key_id">().name(), Log::column<"webhook_id">().name(), Log::column<"mqtt_id">().name(), Log::column<"direction">().name(), Log::column<"action">().name(), Log::column<"event_type">().name(), Log::column<"status">().name(), Log::column<"http_method">().name(), Log::column<"target">().name(), Log::column<"http_status">().name(), Log::column<"device_id">().name(), Log::column<"device_code">().name(), Log::column<"message">().name(), Log::column<"request_payload">().name(), Log::column<"response_payload">().name() };
    auto writeBuilder = context.db().template repository<service::access::persistence::OpenAccessLogEntity>().insert_builder();

    const std::array<ruvia::borrowed_text, 14> sourceColumns2{ { "sequence", "log_id", "access_key_id", "target_id", "event_type", "status", "target", "http_status", "device_id", "device_code", "message", "request_payload", "response_payload", "completed_at_ms" } };
    const std::array<ruvia::borrowed_text, 1> conflictColumns3{ { Log::column<"id">().name() } };
    writeBuilder.with("incoming", incoming, { .columns_ = sourceColumns2 }).with("latest", latest).with("summary", summary).with("updated", updated).insert_from(writeColumns, logRows).on_conflict({ .conflict_target_ = conflictColumns3, .do_nothing_ = true });
    (void)co_await writeBuilder.execute();
}

inline ruvia::task<void> persistResults(ruvia::web_worker_context& context, const std::vector<message::StreamMessage>& messages) {
    std::vector<message::StreamMessage> webhooks, mqtt;
    for (const auto& message : messages) {
        if (message.get("mqtt_id").empty()) {
            webhooks.push_back(message);
        } else {
            mqtt.push_back(message);
        }
    }
    co_await persistTargetResults<service::access::persistence::OpenWebhookEntity>(context, webhooks);
    co_await persistTargetResults<service::access::persistence::OpenMqttEntity>(context, mqtt);
}

inline ruvia::task<void> persistAudits(
    ruvia::web_worker_context& context,
    const std::vector<message::StreamMessage>& messages
) {
    using Log = service::access::persistence::OpenAccessLogEntity;
    if (messages.empty()) {
        co_return;
    }
    ruvia::db_query incoming;
    for (std::size_t index = 0; index < messages.size(); ++index) {
        const auto httpStatus = service::utils::parseInt64(
            std::optional<std::string_view>(messages[index].get("http_status"))
        );
        const auto usedAt = service::utils::parseInt64(
            std::optional<std::string_view>(messages[index].get("used_at_ms"))
        );
        incoming.values({ (ruvia::db_expr::value(static_cast<std::int64_t>(index))).cast(ruvia::db_data_type::big_int), (ruvia::db_expr::value(messages[index].get("log_id"))).cast(ruvia::db_data_type::uuid), (ruvia::db_expr::value(messages[index].get("access_key_id"))).cast(ruvia::db_data_type::uuid), (ruvia::db_expr::value(messages[index].get("action"))).cast(ruvia::db_data_type::text), (ruvia::db_expr::value(messages[index].get("http_method"))).cast(ruvia::db_data_type::text), (ruvia::db_expr::value(messages[index].get("target"))).cast(ruvia::db_data_type::text), (ruvia::db_expr::value(messages[index].get("request_ip"))).cast(ruvia::db_data_type::text), (ruvia::db_expr::value(httpStatus.value_or(0))).cast(ruvia::db_data_type::integer), (ruvia::db_expr::null_if(ruvia::db_expr::value(messages[index].get("device_id")), ruvia::db_expr::value(""))).cast(ruvia::db_data_type::uuid), (ruvia::db_expr::value(messages[index].get("request_payload"))).cast(ruvia::db_data_type::jsonb), (ruvia::db_expr::value(messages[index].get("response_payload"))).cast(ruvia::db_data_type::jsonb), (ruvia::db_expr::value(usedAt.value_or(service::message::utcNowMilliseconds()))).cast(ruvia::db_data_type::big_int) });
    }
    ruvia::db_query latestUsage;
    latestUsage
        .select({ ruvia::db_expr::column("access_key_id", "incoming"), ruvia::db_expr::column("request_ip", "incoming"), ruvia::db_expr::column("used_at_ms", "incoming") })
        .distinct_on({ ruvia::db_expr::column("access_key_id", "incoming") })
        .from("incoming", "incoming")
        .order_by(ruvia::db_expr::column("access_key_id", "incoming"))
        .add_order_by(ruvia::db_expr::column("used_at_ms", "incoming"), ruvia::order_direction::desc)
        .add_order_by(ruvia::db_expr::column("sequence", "incoming"), ruvia::order_direction::desc);

    ruvia::db_query usageUpdated;
    const auto latestTimestamp = ruvia::db_expr::call(
        "to_timestamp",
        { ruvia::db_expr::binary(
            (ruvia::db_expr::column("used_at_ms", "latest")).cast(ruvia::db_data_type::double_),
            ruvia::db_binary_operator::divide,
            ruvia::db_expr::value(1000.0)
        ) }
    );
    usageUpdated
        .update(service::access::persistence::OpenAccessKeyEntity::table_name(), "key")
        .set({ service::access::persistence::OpenAccessKeyEntity::column<"last_used_at">().name(), latestTimestamp })
        .set({ service::access::persistence::OpenAccessKeyEntity::column<"last_used_ip">().name(), ruvia::db_expr::null_if(ruvia::db_expr::column("request_ip", "latest"), ruvia::db_expr::value("")) })
        .update_from("latest_usage", "latest")
        .where(ruvia::db_predicate((ruvia::db_expr::binary(service::access::persistence::OpenAccessKeyEntity::column<"id">("key").to_expr(), ruvia::db_binary_operator::equal, ruvia::db_expr::column("access_key_id", "latest"))).owned()))
        .and_where(ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, service::access::persistence::OpenAccessKeyEntity::column<"last_used_at">("key").to_expr()), ruvia::db_binary_operator::or_, ruvia::db_expr::binary(service::access::persistence::OpenAccessKeyEntity::column<"last_used_at">("key").to_expr(), ruvia::db_binary_operator::less_equal, latestTimestamp))).owned()))
        .returning({ service::access::persistence::OpenAccessKeyEntity::column<"id">("key").to_expr() });

    ruvia::db_query updateBarrier;
    updateBarrier
        .select((ruvia::db_expr::aggregate("count", { ruvia::db_expr::star() })).as("updated_count"))
        .from("usage_updated");

    ruvia::db_query logRows;
    logRows
        .select({ ruvia::db_expr::column("log_id", "incoming"), ruvia::db_expr::column("access_key_id", "incoming"), ruvia::db_expr::value("pull"), ruvia::db_expr::column("action", "incoming"), ruvia::db_expr::value("success"), ruvia::db_expr::null_if(ruvia::db_expr::column("http_method", "incoming"), ruvia::db_expr::value("")), ruvia::db_expr::null_if(ruvia::db_expr::column("target", "incoming"), ruvia::db_expr::value("")), ruvia::db_expr::null_if(ruvia::db_expr::column("request_ip", "incoming"), ruvia::db_expr::value("")), ruvia::db_expr::null_if(ruvia::db_expr::column("http_status", "incoming"), ruvia::db_expr::value(std::int64_t{ 0 })), ruvia::db_expr::column("device_id", "incoming"), ruvia::db_expr::column("request_payload", "incoming"), ruvia::db_expr::column("response_payload", "incoming") })
        .from("incoming", "incoming")
        .join(ruvia::db_join_type::cross, updateBarrier, {}, "update_barrier")
        .where(ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::column("updated_count", "update_barrier"), ruvia::db_binary_operator::greater_equal, ruvia::db_expr::value(std::int64_t{ 0 }))).owned()));

    const std::array<std::string_view, 12> writeColumns{ Log::column<"id">().name(), Log::column<"access_key_id">().name(), Log::column<"direction">().name(), Log::column<"action">().name(), Log::column<"status">().name(), Log::column<"http_method">().name(), Log::column<"target">().name(), Log::column<"request_ip">().name(), Log::column<"http_status">().name(), Log::column<"device_id">().name(), Log::column<"request_payload">().name(), Log::column<"response_payload">().name() };
    auto writeBuilder = context.db().template repository<service::access::persistence::OpenAccessLogEntity>().insert_builder();

    const std::array<ruvia::borrowed_text, 12> sourceColumns4{ { "sequence", "log_id", "access_key_id", "action", "http_method", "target", "request_ip", "http_status", "device_id", "request_payload", "response_payload", "used_at_ms" } };
    const std::array<ruvia::borrowed_text, 1> conflictColumns5{ { Log::column<"id">().name() } };
    writeBuilder.with("incoming", incoming, { .columns_ = sourceColumns4 }).with("latest_usage", latestUsage, { .materialization_ = ruvia::db_materialization::materialized }).with("usage_updated", usageUpdated).insert_from(writeColumns, logRows).on_conflict({ .conflict_target_ = conflictColumns5, .do_nothing_ = true });
    (void)co_await writeBuilder.execute();
}

class DeliveryService final {
  public:
    static std::string deviceReference(std::string_view id, std::string_view code, std::string_view name) {
        return "{\"id\":" + service::utils::jsonQuoted(id) + ",\"code\":" + service::utils::jsonQuoted(code) +
            ",\"name\":" + service::utils::jsonQuoted(name) + "}";
    }

    static std::string jsonFieldOr(const ruvia::json_value& object, std::string_view field, std::string_view fallback) {
        const auto value = object.get<ruvia::json_value>(field).value();
        return value ? std::string(value->view()) : std::string(fallback);
    }

    static std::string mergeEventData(std::string_view deviceJson, std::string_view rawData) {
        std::string result = "{\"device\":" + std::string(deviceJson);
        // 历史事件正文损坏时仍保留可信设备身份。
        const auto parsed = ruvia::json_value::parse(rawData);
        if (parsed.has_value() && parsed.value().is_object()) {
            (void)parsed.value().for_each_field(
                [&](std::string_view name, const ruvia::json_value& value) {
                    if (name != "device") {
                        result += "," + service::utils::jsonQuoted(name) + ":" + std::string(value.view());
                    }
                    return true;
                }
            );
        }
        result.push_back('}');
        return result;
    }

    static std::string imageEventData(std::string_view deviceJson, std::string_view rawData, std::string_view occurredAt) {
        const auto parsed = ruvia::json_value::parse(rawData);
        if (!parsed.has_value()) {
            return mergeEventData(deviceJson, "{}");
        }
        if (!parsed.value().is_object()) {
            return mergeEventData(deviceJson, "{}");
        }
        const auto values = parsed.value().get<ruvia::json_value>("values").value();
        if (!values || !values->is_object()) {
            return mergeEventData(deviceJson, rawData);
        }

        std::string image;
        (void)values->for_each_field(
            [&](std::string_view id, const ruvia::json_value& item) {
                if (!image.empty()) {
                    return true;
                }
                if (!item.is_object()) {
                    return true;
                }
                const auto type = item.get<ruvia::string>("type").value();
                const auto value = item.get<ruvia::json_value>("value").value();
                const auto text = item.get<ruvia::string>("value").value();
                const bool jpeg = type && type->view() == "JPEG";
                const bool dataUrl = text && text->view().starts_with("data:image/");
                if (!value || (!jpeg && !dataUrl)) {
                    return true;
                }
                const auto name = item.get<ruvia::string>("name").value();
                image = "{\"id\":" + service::utils::jsonQuoted(id) + ",\"name\":" +
                    service::utils::jsonQuoted(name ? name->view() : std::string_view("image")) +
                    ",\"data\":" + std::string(value->view()) +
                    ",\"time\":" + service::utils::jsonQuoted(occurredAt) + "}";
                return true;
            }
        );
        if (image.empty()) {
            return mergeEventData(deviceJson, rawData);
        }
        return "{\"device\":" + std::string(deviceJson) + ",\"image\":" + image + "}";
    }

    static std::string commandEventData(std::string_view deviceJson, const ruvia::json_value& payload) {
        return "{\"device\":" + std::string(deviceJson) + ",\"command\":{\"id\":" +
            jsonFieldOr(payload, "commandId", "null") + ",\"status\":" +
            jsonFieldOr(payload, "status", "null") + ",\"reason\":" +
            jsonFieldOr(payload, "reason", "null") + ",\"elements\":" +
            jsonFieldOr(payload, "elements", "[]") + ",\"actual_values\":" +
            jsonFieldOr(payload, "actualValues", "[]") + "}}";
    }

    static ruvia::task<std::string> realtimeData(ruvia::web_worker_context& context, std::string_view deviceId, const DeviceCatalog& device) {
        const std::vector<std::string> arguments{ "HGETALL", service::message::telemetry::latestKey(deviceId) };
        const auto reply = co_await context.redis().command(std::vector<std::string_view>(arguments.begin(), arguments.end()));
        auto record = LatestValuesRecord::decode(reply);
        std::vector<LatestValuesRecord::Point> points;
        points.reserve(record.latest.size());
        for (auto& [id, point] : record.latest) {
            if ((!record.hasConfigured || record.configured.contains(id)) && point.encode != "JPEG") {
                points.push_back(std::move(point));
            }
        }
        std::ranges::sort(points, [](const LatestValuesRecord::Point& left, const LatestValuesRecord::Point& right) {
            return left.sort == right.sort ? left.id < right.id : left.sort < right.sort;
        });
        std::string body = "{\"device\":" + deviceReference(deviceId, device.code, device.name) +
            ",\"points\":[";
        for (std::size_t index = 0; index < points.size(); ++index) {
            if (index != 0) {
                body.push_back(',');
            }
            const auto time = points[index].observedAt > 0
                ? service::utils::jsonQuoted(service::common::utcTimestampFromMilliseconds(points[index].observedAt))
                : std::string("null");
            body += "{\"id\":" + service::utils::jsonQuoted(points[index].id) +
                ",\"name\":" + service::utils::jsonQuoted(points[index].name) +
                ",\"access\":" + service::utils::jsonQuoted(points[index].access) +
                ",\"value\":" + points[index].value +
                ",\"unit\":" + service::utils::jsonQuoted(points[index].unit) +
                ",\"time\":" + time + "}";
        }
        body += "]}";
        co_return body;
    }

    static ruvia::task<Delivery> buildDelivery(ruvia::web_worker_context& context, const message::StreamMessage& message, const DeviceCatalog& catalog) {
        Delivery delivery;
        delivery.id = message.get("event_id").empty() ? service::utils::nextUuid(context.template worker_state<service::common::UuidV7State>())
                                                      : std::string(message.get("event_id"));
        delivery.eventType = std::string(message.get("event_type"));
        delivery.deviceId = std::string(message.get("device_id"));
        delivery.deviceCode = std::string(message.get("device_code"));
        const auto occurredAt = service::utils::parseInt64(
            std::optional<std::string_view>(message.get("occurred_at_ms"))
        );
        delivery.occurredAt = occurredAt ? service::common::utcTimestampFromMilliseconds(*occurredAt) : service::common::utcTimestampNow();

        const auto device =
            deviceReference(delivery.deviceId, delivery.deviceCode, catalog.name);
        const auto rawData = message.get("data_json");
        std::string data;
        if (delivery.eventType == "device.data.reported") {
            data = co_await realtimeData(context, delivery.deviceId, catalog);
        } else if (delivery.eventType == "device.image.reported") {
            data = imageEventData(device, rawData, delivery.occurredAt);
        } else if (delivery.eventType == "device.command.accepted" || delivery.eventType == "device.command.updated") {
            const auto parsedPayload = ruvia::json_value::parse(rawData);
            if (!parsedPayload.has_value()) {
                throw std::invalid_argument("invalid command event payload");
            }
            const auto& payload = parsedPayload.value();
            data = payload.is_object()
                ? commandEventData(device, payload)
                : mergeEventData(device, rawData);
        } else {
            data = mergeEventData(device, rawData);
        }
        delivery.body =
            service::message::webhookEnvelope(delivery.eventType, delivery.occurredAt, delivery.id, data);
        co_return delivery;
    }

    static constexpr std::int64_t kDeliveryProgressTtlSeconds = 7 * 24 * 60 * 60;

    template <typename Redis>
    static ruvia::task<std::set<std::string, std::less<>>>
    completedTargets(const Redis& redis, const Delivery& delivery) {
        const std::vector<std::string> replyArguments{ "HKEYS", DeliveryProgressRecord::key(delivery.eventType, delivery.id) };
        const auto reply = co_await redis.command(std::vector<std::string_view>(replyArguments.begin(), replyArguments.end()));
        if (reply.kind() != ruvia::redis_value::kind_type::array) {
            utils::redis::throwValue("read webhook delivery progress", reply);
        }
        co_return DeliveryProgressRecord::decode(reply).completedTargets;
    }

    static ruvia::task<void> enqueueResult(ruvia::web_worker_context& context, const Target& target, const Delivery& delivery, const DeliveryResponse& response, bool success) {
        const auto error = service::utils::sanitize(response.error, 1000);
        const auto status = success ? "success" : "failed";
        const auto logId = service::utils::nextUuid(context.template worker_state<service::common::UuidV7State>());
        const auto responseJson = (target.mqtt ? std::string("{\"qos\":1,\"acknowledged\":") + (success ? "true" : "false") : "{\"httpStatus\":" + std::to_string(response.status)) +
            ",\"body\":" + service::utils::jsonQuoted(service::utils::sanitize(response.body, 2000)) +
            (error.empty() ? "" : ",\"error\":" + service::utils::jsonQuoted(error)) + "}";
        const auto resultStream = service::message::access::stream::deliveryResult();
        const auto wakeStream = service::message::workerWakeStream(std::nullopt, context.worker_state<std::optional<common::WorkerIdentity>>().value().instanceId);
        const std::vector<std::string> keyStore{
            resultStream,
            DeliveryProgressRecord::key(delivery.eventType, delivery.id),
            wakeStream,
            service::message::consumer::inputChannel(context.worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, resultStream),
            service::message::consumer::inputChannel(context.worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, wakeStream)
        };
        const std::vector<std::string> argumentStore{
            target.id,
            "100000",
            std::to_string(kDeliveryProgressTtlSeconds),
            std::to_string(service::message::kWorkerWakeCapacity),
            std::string(service::message::workerStreamTaskName(service::message::WorkerStreamTask::Webhook)),
            (success || !target.mqtt) ? "1" : "0",
            "log_id",
            logId,
            "access_key_id",
            target.accessKeyId,
            target.mqtt ? "mqtt_id" : "webhook_id",
            target.id,
            "event_type",
            delivery.eventType,
            "status",
            status,
            "target",
            target.mqtt ? target.url + "/" + service::message::openMqttTopic(delivery.deviceId) : target.url,
            "http_status",
            std::to_string(response.status),
            "device_id",
            delivery.deviceId,
            "device_code",
            delivery.deviceCode,
            "message",
            error,
            "request_payload",
            delivery.body,
            "response_payload",
            responseJson,
            "completed_at_ms",
            std::to_string(service::message::utcNowMilliseconds()),
        };
        const std::vector<std::string_view> keys(keyStore.begin(), keyStore.end());
        const std::vector<std::string_view> arguments(argumentStore.begin(), argumentStore.end());
        const auto reply = co_await context.redis().eval(service::access::persistence::kDeliveryResultScript, keys, arguments);
        if (!reply.is_null() && reply.kind() != ruvia::redis_value::kind_type::string) {
            utils::redis::throwValue("enqueue webhook result", reply);
        }
    }
};

} // namespace service::access::delivery

namespace service::access::event {

// 将一条开放接入事件按 service::message::access::stream 契约加入 pipeline（scriptSha 为 kPublishEventScript）。
template <typename Pipeline>
void queue(Pipeline& pipeline, const service::message::RedisChannelScope& scope, std::string_view scriptSha, std::string_view eventId, std::string_view eventType, std::string_view deviceId, std::string_view deviceCode, std::int64_t occurredAtMs, std::string_view dataJson, std::string_view instanceId) {
    const auto publication = service::message::access::stream::eventPublication(
        scope,
        eventId,
        eventType,
        deviceId,
        deviceCode,
        occurredAtMs,
        dataJson,
        instanceId
    );
    std::array<std::string_view, 24> command{ "EVALSHA", scriptSha, "5" };
    std::ranges::copy(publication.keys, command.begin() + 3);
    std::ranges::copy(publication.arguments, command.begin() + 8);
    pipeline.command(std::span<const std::string_view>(command));
}

template <typename Redis>
ruvia::task<void> publishMany(
    const Redis& redis,
    const service::message::RedisChannelScope& scope,
    const std::vector<message::ParsedDeviceMessage>& messages,
    std::string_view instanceId
) {
    if (messages.empty()) {
        co_return;
    }
    const auto scriptSha = co_await redis.script_load(service::access::persistence::kPublishEventScript);
    auto pipeline = redis.pipeline();
    for (const auto& parsed : messages) {
        const auto eventType =
            parsed.eventKind == "image"
            ? "device.image.reported"
            : "device.data.reported";
        queue(pipeline, scope, scriptSha, parsed.messageId, eventType, parsed.deviceId, parsed.deviceCode, parsed.observedAtMs, parsed.valuesJson, instanceId);
    }
    const auto replies = co_await std::move(pipeline).exec();
    utils::redis::requirePipelineSuccess("publish open-access events", replies);
}

} // namespace service::access::event

namespace service::access::audit {

inline constexpr std::size_t kCapacity = 100000;

template <typename Redis>
ruvia::task<void> publish(const Redis& redis, const service::message::RedisChannelScope& scope, std::string_view logId, std::string_view action, std::string_view accessKeyId, std::string_view method, std::string_view target, std::string_view requestIp, std::int64_t httpStatus, std::string_view instanceId, std::string_view deviceId = {}, std::string_view requestPayload = "{}", std::string_view responsePayload = "{}") {
    const std::vector<service::message::StreamField> fields{
        { "log_id", std::string(logId) },
        { "access_key_id", std::string(accessKeyId) },
        { "action", std::string(action) },
        { "http_method", std::string(method) },
        { "target", std::string(target) },
        { "request_ip", std::string(requestIp) },
        { "http_status", std::to_string(httpStatus) },
        { "device_id", std::string(deviceId) },
        { "request_payload", std::string(requestPayload) },
        { "response_payload", std::string(responsePayload) },
        { "used_at_ms", std::to_string(service::message::utcNowMilliseconds()) },
    };
    (void)co_await service::messaging::stream::addAndWake(
        redis,
        scope,
        service::message::access::stream::audit(),
        fields,
        std::nullopt,
        service::message::WorkerStreamTask::Webhook,
        kCapacity,
        instanceId
    );
}

} // namespace service::access::audit

namespace service::access {

class AccessOperationService final {
  public:
    static ruvia::task<std::string> executeOperation(ruvia::web_worker_context& context, std::string_view operation, std::string_view payload, ruvia::stop_token stop) {
        if (stop.stop_requested()) {
            service::common::fail(10004, "Access projection cancelled", 503);
        }
        if (operation == "refresh") {
            co_await session::refresh(context);
            co_return "{}";
        }
        if (operation == "audit") {
            const auto parsedRequest = ruvia::parse_json<service::message::access::AuditRequest>(payload);
            if (!parsedRequest.has_value()) {
                throw std::invalid_argument("invalid access audit request");
            }
            const auto& request = parsedRequest.value();

            const auto text = [](const std::optional<ruvia::string>& value) {
                return value ? std::string(value->view()) : std::string{};
            };
            const auto json = [](const std::optional<ruvia::json_value>& value) {
                return value ? std::string(value->view()) : std::string("{}");
            };
            const auto& httpStatus = request.get<"httpStatus">();
            const std::int64_t status = httpStatus ? static_cast<std::int64_t>(*httpStatus) : 200;
            const auto action = text(request.get<"action">());
            const auto accessKeyId = text(request.get<"accessKeyId">());
            const auto method = text(request.get<"method">());
            const auto target = text(request.get<"target">());
            const auto requestIp = text(request.get<"requestIp">());
            const auto deviceId = text(request.get<"deviceId">());
            const auto requestPayload = json(request.get<"requestPayload">());
            const auto responsePayload = json(request.get<"responsePayload">());
            co_await audit::publish(context.redis(), context.worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, service::utils::nextUuid(context.template worker_state<service::common::UuidV7State>()), action, accessKeyId, method, target, requestIp, status, context.worker_state<std::optional<service::common::WorkerIdentity>>().value().instanceId, deviceId, requestPayload, responsePayload);
            co_return "{}";
        }
        service::common::fail(10002, "Unknown access operation", 400);
    }
};

} // namespace service::access
