#pragma once

#include <algorithm>
#include <array>
#include <cstdint>
#include <memory>
#include <optional>
#include <set>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <type_traits>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/db_pg.h>
#include <ruvia/db_repository.h>
#include <ruvia/model_json.h>
#include <ruvia/redis_executor.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/common/advisory_lock.h"
#include "service/common/http.h"
#include "service/common/message_access.h"
#include "service/common/message_collector.h"
#include "service/common/message_envelope.h"
#include "service/common/message_live.h"
#include "service/common/redis_scope.h"
#include "service/common/secret_key.h"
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
    const bool refreshed = co_await db(context).in_transaction([&context, onlyIfMissing](ruvia::db_transaction& transaction) -> ruvia::task<bool> {
        co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kAccessSessionProjection);
        if (onlyIfMissing) {
            const auto active = co_await redis(context).command("GET", service::message::access::session::kActiveVersionKey);
            if (!active.is_null()) {
                if (!active.is_string()) {
                    service::utils::redis::throwValue(
                        "read active access-session projection",
                        active
                    );
                }
                co_return false;
            }
        }
        const auto expiresAtMs = (ruvia::db_expr::coalesce({ (ruvia::db_expr::binary(ruvia::pg_expr::extract(ruvia::pg_date_part::epoch, (service::access::persistence::OpenAccessKeyEntity::column<"expires_at">("key").to_expr())), ruvia::db_binary_operator::multiply, ruvia::db_expr::value(std::int64_t{ 1000 }))).cast(ruvia::db_data_type::big_int), ruvia::db_expr::value(std::int64_t{ 0 }) })).cast(ruvia::db_data_type::text);
        const std::array bindingOrder{
            ruvia::db_order_term{ service::access::persistence::OpenAccessKeyDeviceEntity::column<"device_id">("binding").to_expr() }
        };
        const auto bindingIds = ruvia::pg_expr::jsonb_agg(
            service::access::persistence::OpenAccessKeyDeviceEntity::column<"device_id">("binding").to_expr().cast(ruvia::db_data_type::text),
            bindingOrder
        );
        const auto bindingIdsOrEmpty = ruvia::db_expr::coalesce({ ruvia::pg_expr::filter(bindingIds, service::access::persistence::OpenAccessKeyDeviceEntity::column<"device_id">("binding").is_not_null()), (ruvia::db_expr::value("[]")).cast(ruvia::db_data_type::jsonb) });
        auto snapshotBuilder = transaction.template repository<service::access::persistence::OpenAccessKeyEntity>().query_builder("key");
        snapshotBuilder.select({ { "access_key_hash", service::access::persistence::OpenAccessKeyEntity::column<"access_key_hash">("key").to_expr() }, { "id", (service::access::persistence::OpenAccessKeyEntity::column<"id">("key").to_expr()).cast(ruvia::db_data_type::text) }, { "name", service::access::persistence::OpenAccessKeyEntity::column<"name">("key").to_expr() }, { "status", (service::access::persistence::OpenAccessKeyEntity::column<"status">("key").to_expr()).cast(ruvia::db_data_type::text) }, { "value4", expiresAtMs }, { "scopes", (service::access::persistence::OpenAccessKeyEntity::column<"scopes">("key").to_expr()).cast(ruvia::db_data_type::text) }, { "value6", (bindingIdsOrEmpty).cast(ruvia::db_data_type::text) } }).template join<service::access::persistence::OpenAccessKeyDeviceEntity>(ruvia::db_join_type::left, "binding", service::access::persistence::OpenAccessKeyDeviceEntity::column<"access_key_id">("binding").to_expr() == service::access::persistence::OpenAccessKeyEntity::column<"id">("key").to_expr()).where(service::access::persistence::OpenAccessKeyEntity::column<"deleted_at">("key").is_null()).group_by({ service::access::persistence::OpenAccessKeyEntity::column<"id">("key").to_expr() }).order_by(service::access::persistence::OpenAccessKeyEntity::column<"id">("key").to_expr());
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
                command.emplace_back(row[0].template as<std::string_view>().value_or(std::string_view{}));
                command.push_back(service::message::access::session::encode(row[1].template as<std::string_view>().value_or(std::string_view{}), row[2].template as<std::string_view>().value_or(std::string_view{}), row[3].template as<std::string_view>().value_or(std::string_view{}), row[4].template as<std::string_view>().value_or(std::string_view{}), row[5].template as<std::string_view>().value_or(std::string_view{}), row[6].template as<std::string_view>().value_or(std::string_view{})));
            }
            (void)co_await redis(context).command(std::vector<std::string_view>(command.begin(), command.end()));
        }
        if (rows.empty()) {
            (void)co_await redis(context).command("HSET", versionKey, "__ready", "1");
        }
        (void)co_await redis(context).command("EXPIRE", versionKey, "600");

        const std::string_view keys[]{ service::message::access::session::kActiveVersionKey, versionKey };
        const std::string_view args[]{ version, service::message::access::session::kVersionPrefix, "120" };
        const auto reply = co_await redis(context).eval(persistence::kSessionActivateScript, keys, args);
        if (!reply.is_string()) {
            service::utils::redis::throwValue("activate access-session projection", reply);
        }
        co_return true;
    });
    if (refreshed) {
        co_await service::live::publish(redis(context), context.template worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, service::message::live::topic::kAccess);
    }
}

template <typename Context>
ruvia::task<void> ensure(Context& context) {
    const auto active = co_await redis(context).command("GET", service::message::access::session::kActiveVersionKey);
    if (!active.is_null()) {
        if (!active.is_string()) {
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
    const auto expiresAtMs = ruvia::db_expr::binary(ruvia::pg_expr::extract(ruvia::pg_date_part::epoch, service::access::persistence::OpenAccessKeyEntity::column<"expires_at">("key").to_expr()), ruvia::db_binary_operator::multiply, ruvia::db_expr::value(std::int64_t{ 1000 })).cast(ruvia::db_data_type::big_int);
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
    auto catalogBuilder = ruvia::db(context).template repository<Entity>().query_builder("webhook");

    const std::array<ruvia::pg_source_column, 1> sourceColumns1{ { { .name_ = "value" } } };
    ruvia::pg_query_builder(catalogBuilder.select({ { "device_id", (service::access::persistence::OpenAccessKeyDeviceEntity::column<"device_id">("binding").to_expr()).cast(ruvia::db_data_type::text) }, { "name", service::configuration::persistence::DeviceEntity::column<"name">("device").to_expr() }, { "protocol_params", ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get_text(service::configuration::persistence::DeviceEntity::column<"protocol_params">("device").to_expr(), "device_code"), ruvia::db_expr::value("") }) }, { "id", (Entity::template column<"id">("webhook").to_expr()).cast(ruvia::db_data_type::text) }, { "access_key_id", (Entity::template column<"access_key_id">("webhook").to_expr()).cast(ruvia::db_data_type::text) }, { "value5", url }, { "value6", option.template operator()<!mqtt>("secret") }, { "value7", headers }, { "timeout_seconds", Entity::template column<"timeout_seconds">("webhook").to_expr() }, { "value9", skipTls }, { "value10", expiresAtMs }, { "value", ruvia::db_expr::table_column("event_type", "value") }, { "value12", option.template operator()<mqtt>("username") }, { "value13", option.template operator()<mqtt>("password") } }).template join<service::access::persistence::OpenAccessKeyEntity>(ruvia::db_join_type::inner, "key", service::access::persistence::OpenAccessKeyEntity::column<"id">("key").to_expr() == Entity::template column<"access_key_id">("webhook").to_expr()).template join<service::access::persistence::OpenAccessKeyDeviceEntity>(ruvia::db_join_type::inner, "binding", service::access::persistence::OpenAccessKeyDeviceEntity::column<"access_key_id">("binding").to_expr() == service::access::persistence::OpenAccessKeyEntity::column<"id">("key").to_expr()).template join<service::configuration::persistence::DeviceEntity>(ruvia::db_join_type::inner, "device", service::configuration::persistence::DeviceEntity::column<"id">("device").to_expr() == service::access::persistence::OpenAccessKeyDeviceEntity::column<"device_id">("binding").to_expr())).join_function(ruvia::pg_join_type::cross, eventTypes, "event_type", {}, { .lateral_ = true, .columns_ = sourceColumns1 }).builder().where(Entity::template column<"deleted_at">("webhook").is_null()).and_where(Entity::template column<"status">("webhook").to_expr() == ruvia::db_expr::value("enabled")).and_where(service::access::persistence::OpenAccessKeyEntity::column<"deleted_at">("key").is_null()).and_where(service::access::persistence::OpenAccessKeyEntity::column<"status">("key").to_expr() == ruvia::db_expr::value("enabled")).and_where(service::access::persistence::OpenAccessKeyEntity::column<"expires_at">("key").is_null() || service::access::persistence::OpenAccessKeyEntity::column<"expires_at">("key").to_expr() > ruvia::db_expr::call("now")).and_where(service::configuration::persistence::DeviceEntity::column<"deleted_at">("device").is_null()).order_by(service::access::persistence::OpenAccessKeyDeviceEntity::column<"device_id">("binding").to_expr()).add_order_by(ruvia::db_expr::table_column("event_type", "value")).add_order_by(Entity::template column<"id">("webhook").to_expr());
    if constexpr (mqtt) {
        const auto scope = ruvia::db_expr::case_when({ { ruvia::db_expr::binary(ruvia::db_expr::table_column("event_type", "value"), ruvia::db_binary_operator::in, ruvia::db_expr::list({ ruvia::db_expr::value("device.alert.triggered"), ruvia::db_expr::value("device.alert.resolved") })), ruvia::db_expr::value("alert:read") }, { ruvia::db_expr::binary(ruvia::db_expr::table_column("event_type", "value"), ruvia::db_binary_operator::in, ruvia::db_expr::list({ ruvia::db_expr::value("device.command.accepted"), ruvia::db_expr::value("device.command.updated") })), ruvia::db_expr::value("device:command") } }, ruvia::db_expr::value("device:realtime"));
        catalogBuilder.and_where(ruvia::db_expr::call("jsonb_exists", { service::access::persistence::OpenAccessKeyEntity::column<"scopes">("key").to_expr(), scope }).is_true());
    }
    const auto rows = co_await catalogBuilder.get_raw_many();
    const auto masterKey = rows.empty() ? std::string_view{} : service::common::masterSecretKey(context);
    for (const auto& row : rows) {
        const std::string deviceId(row[0].template as<std::string_view>().value_or(std::string_view{}));
        auto& device = result[deviceId];
        device.name.assign(row[1].template as<std::string_view>().value_or(std::string_view{}));
        device.code.assign(row[2].template as<std::string_view>().value_or(std::string_view{}));
        const auto timeout = row[8].template as<std::int64_t>().value_or(5);
        const auto expiration = row[10].template as<std::int64_t>().value_or(0);
        const std::string targetId(row[3].template as<std::string_view>().value_or(std::string_view{}));
        const auto rawSecret = row[6].template as<std::string_view>().value_or(std::string_view{});
        const auto decryptedSecret = (!mqtt && !rawSecret.empty())
            ? service::common::decryptPersistedSecret(masterKey, "open_webhook:secret:" + targetId, rawSecret)
            : std::string{};
        const auto eventTypeKey = row[11].template as<std::string>().value_or(std::string{});
        device.targets[eventTypeKey].push_back(
            { targetId, row[4].template as<std::string>().value_or(std::string{}), row[5].template as<std::string>().value_or(std::string{}), decryptedSecret, row[7].template as<std::string>().value_or(std::string{}), timeout > 0 ? timeout : std::int64_t{ 5 }, row[9].template as<bool>().value_or(false), expiration, std::nullopt }
        );
        if constexpr (mqtt) {
            auto& target = device.targets[eventTypeKey].back();
            const auto rawPassword = row[13].template as<std::string_view>().value_or(std::string_view{});
            const auto decryptedPassword = !rawPassword.empty()
                ? service::common::decryptPersistedSecret(masterKey, "open_mqtt:password:" + targetId, rawPassword)
                : std::string{};
            target.mqtt = MqttDestination{ row[12].template as<std::string>().value_or(std::string{}),
                                           decryptedPassword };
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

// 含事件或目录变更的每批消费都按当前授权重新加载投递目录（各实例独立消费共享数据），随后持久化目录变更事件的消费回执。
inline ruvia::task<Catalog> reloadCatalog(ruvia::web_worker_context& context, std::string_view receiptConsumer, const std::vector<message::StreamMessage>& messages) {
    const auto eventIds = service::messaging::idempotency::eventIds(messages);
    auto catalog = co_await loadCatalog(context);
    co_await service::messaging::idempotency::markProcessed(context, receiptConsumer, eventIds);
    co_return catalog;
}

// 查询组合放在普通函数中，协程只负责等待执行：MSVC 14.5x 对含大量临时表达式的协程
// 无法完成对称转移所需的尾调用（C4737）。builder 入口同步复制借用的列名与选项。
template <typename Entity>
auto targetResultsWrite(ruvia::web_worker_context& context, const std::vector<message::StreamMessage>& messages) {
    constexpr bool mqtt = std::is_same_v<Entity, service::access::persistence::OpenMqttEntity>;
    using Log = service::access::persistence::OpenAccessLogEntity;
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
    ruvia::pg_query latest;
    latest
        .select(ruvia::db_expr::star())
        .distinct_on({ ruvia::db_expr::table_column("incoming", "target_id") })
        .from("incoming", "incoming")
        .order_by(ruvia::db_expr::table_column("incoming", "target_id"))
        .add_order_by(ruvia::db_expr::table_column("incoming", "completed_at_ms"), ruvia::order_direction::desc)
        .add_order_by(ruvia::db_expr::table_column("incoming", "sequence"), ruvia::order_direction::desc);

    ruvia::db_query summary;
    const auto successfulAt = ruvia::pg_expr::filter(ruvia::db_expr::aggregate("max", { ruvia::db_expr::table_column("incoming", "completed_at_ms") }), ruvia::db_expr::table_column("incoming", "status") == ruvia::db_expr::value("success"));
    const auto failedAt = ruvia::pg_expr::filter(ruvia::db_expr::aggregate("max", { ruvia::db_expr::table_column("incoming", "completed_at_ms") }), ruvia::db_expr::table_column("incoming", "status") == ruvia::db_expr::value("failed"));
    summary
        .select({ ruvia::db_expr::table_column("incoming", "target_id"), (successfulAt).as("last_success_ms"), (failedAt).as("last_failure_ms") })
        .from("incoming", "incoming")
        .group_by({ ruvia::db_expr::table_column("incoming", "target_id") });

    ruvia::pg_query updated;
    const auto asTimestamp = [](ruvia::db_expr milliseconds) {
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
        ruvia::db_expr::table_column("latest", "completed_at_ms")
    );
    const auto successTimestamp = asTimestamp(
        ruvia::db_expr::table_column("summary", "last_success_ms")
    );
    const auto failureTimestamp = asTimestamp(
        ruvia::db_expr::table_column("summary", "last_failure_ms")
    );
    const auto latestIsNewer = ruvia::db_expr::binary(
        ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, Entity::template column<"last_triggered_at">("webhook").to_expr()),
        ruvia::db_binary_operator::or_,
        ruvia::db_expr::binary(Entity::template column<"last_triggered_at">("webhook").to_expr(), ruvia::db_binary_operator::less_equal, latestTimestamp)
    );
    updated
        .update(Entity::table_name(), "webhook")
        .set(Entity::template column<"last_triggered_at">().set(ruvia::db_expr::greatest({ ruvia::db_expr::coalesce({ Entity::template column<"last_triggered_at">("webhook").to_expr(), epoch }), latestTimestamp })))
        .set(Entity::template column<"last_success_at">().set(ruvia::db_expr::case_when({ { ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::table_column("summary", "last_success_ms")), Entity::template column<"last_success_at">("webhook").to_expr() } }, ruvia::db_expr::greatest({ ruvia::db_expr::coalesce({ Entity::template column<"last_success_at">("webhook").to_expr(), epoch }), successTimestamp }))))
        .set(Entity::template column<"last_failure_at">().set(ruvia::db_expr::case_when({ { ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::table_column("summary", "last_failure_ms")), Entity::template column<"last_failure_at">("webhook").to_expr() } }, ruvia::db_expr::greatest({ ruvia::db_expr::coalesce({ Entity::template column<"last_failure_at">("webhook").to_expr(), epoch }), failureTimestamp }))))
        .set(Entity::template column<"last_error">().set(ruvia::db_expr::case_when({ { latestIsNewer, ruvia::db_expr::null_if(ruvia::db_expr::table_column("latest", "message"), ruvia::db_expr::value("")) } }, Entity::template column<"last_error">("webhook").to_expr())))
        .set(Entity::template column<"updated_at">().set_now())
        .update_from("summary", "summary")
        .join(ruvia::db_join_type::inner, "latest", "latest", ruvia::db_expr::table_column("latest", "target_id") == ruvia::db_expr::table_column("summary", "target_id"))
        .where(Entity::template column<"id">("webhook").to_expr() == ruvia::db_expr::table_column("summary", "target_id"))
        .and_where(Entity::template column<"deleted_at">("webhook").is_null())
        .returning({ Entity::template column<"id">("webhook").to_expr() });
    if constexpr (!mqtt) {
        updated.set(Entity::template column<"last_http_status">().set(ruvia::db_expr::case_when({ { latestIsNewer, ruvia::db_expr::null_if(ruvia::db_expr::table_column("latest", "http_status"), ruvia::db_expr::value(std::int64_t{ 0 })) } }, Entity::template column<"last_http_status">("webhook").to_expr())));
    }

    ruvia::db_query logRows;
    logRows
        .select({ ruvia::db_expr::table_column("incoming", "log_id"), ruvia::db_expr::table_column("incoming", "access_key_id"), mqtt ? ruvia::db_expr::null() : ruvia::db_expr::table_column("incoming", "target_id"), mqtt ? ruvia::db_expr::table_column("incoming", "target_id") : ruvia::db_expr::null(), ruvia::db_expr::value("push"), ruvia::db_expr::value(mqtt ? "mqtt" : "webhook"), ruvia::db_expr::table_column("incoming", "event_type"), ruvia::db_expr::table_column("incoming", "status"), ruvia::db_expr::value(mqtt ? "PUBLISH" : "POST"), ruvia::db_expr::table_column("incoming", "target"), ruvia::db_expr::null_if(ruvia::db_expr::table_column("incoming", "http_status"), ruvia::db_expr::value(std::int64_t{ 0 })), ruvia::db_expr::table_column("incoming", "device_id"), ruvia::db_expr::null_if(ruvia::db_expr::table_column("incoming", "device_code"), ruvia::db_expr::value("")), ruvia::db_expr::null_if(ruvia::db_expr::table_column("incoming", "message"), ruvia::db_expr::value("")), ruvia::db_expr::table_column("incoming", "request_payload"), ruvia::db_expr::table_column("incoming", "response_payload") })
        .from("incoming", "incoming");

    const std::array<std::string_view, 16> writeColumns{ Log::column<"id">().name(), Log::column<"access_key_id">().name(), Log::column<"webhook_id">().name(), Log::column<"mqtt_id">().name(), Log::column<"direction">().name(), Log::column<"action">().name(), Log::column<"event_type">().name(), Log::column<"status">().name(), Log::column<"http_method">().name(), Log::column<"target">().name(), Log::column<"http_status">().name(), Log::column<"device_id">().name(), Log::column<"device_code">().name(), Log::column<"message">().name(), Log::column<"request_payload">().name(), Log::column<"response_payload">().name() };
    auto writeBuilder = ruvia::db(context).template repository<service::access::persistence::OpenAccessLogEntity>().insert_builder();

    const std::array<ruvia::borrowed_text, 14> sourceColumns2{ { "sequence", "log_id", "access_key_id", "target_id", "event_type", "status", "target", "http_status", "device_id", "device_code", "message", "request_payload", "response_payload", "completed_at_ms" } };
    const std::array<ruvia::borrowed_text, 1> conflictColumns3{ { Log::column<"id">().name() } };
    writeBuilder.with("incoming", incoming, { .columns_ = sourceColumns2 }).with("latest", latest.query()).with("summary", summary).with("updated", updated.query()).insert_from(writeColumns, logRows).on_conflict({ .conflict_target_ = conflictColumns3, .do_nothing_ = true });
    return writeBuilder;
}

template <typename Entity>
ruvia::task<void> persistTargetResults(ruvia::web_worker_context& context, const std::vector<message::StreamMessage>& messages) {
    if (messages.empty()) {
        co_return;
    }
    auto write = targetResultsWrite<Entity>(context, messages);
    (void)co_await write.execute();
    co_await service::live::notifyOutboxIfWorker(context);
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
    std::size_t validCount = 0;
    const auto boundText = [](std::string_view value, std::size_t limit) -> std::string_view {
        return value.size() > limit ? value.substr(0, limit) : value;
    };
    const auto validJsonOrEmpty = [](std::string_view value) -> std::string_view {
        if (value.empty()) {
            return "{}";
        }
        return ruvia::json_value::parse(value).has_value() ? value : std::string_view{ "{}" };
    };
    for (std::size_t index = 0; index < messages.size(); ++index) {
        const auto logId = messages[index].get("log_id");
        const auto accessKeyId = messages[index].get("access_key_id");
        if (!ruvia::uuid::try_parse(logId) || !ruvia::uuid::try_parse(accessKeyId)) {
            LOG_WARN << "skipping malformed open access audit message id=" << messages[index].id;
            continue;
        }
        auto deviceId = messages[index].get("device_id");
        if (!deviceId.empty() && !ruvia::uuid::try_parse(deviceId)) {
            deviceId = {};
        }
        const auto httpStatus = service::utils::parseInt64(
            std::optional<std::string_view>(messages[index].get("http_status"))
        );
        const auto usedAt = service::utils::parseInt64(
            std::optional<std::string_view>(messages[index].get("used_at_ms"))
        );
        const auto action = boundText(messages[index].get("action"), 64);
        const auto httpMethod = boundText(messages[index].get("http_method"), 16);
        const auto target = boundText(messages[index].get("target"), 255);
        const auto requestIp = boundText(messages[index].get("request_ip"), 64);
        const auto requestPayload = validJsonOrEmpty(messages[index].get("request_payload"));
        const auto responsePayload = validJsonOrEmpty(messages[index].get("response_payload"));
        incoming.values({ (ruvia::db_expr::value(static_cast<std::int64_t>(index))).cast(ruvia::db_data_type::big_int), (ruvia::db_expr::value(logId)).cast(ruvia::db_data_type::uuid), (ruvia::db_expr::value(accessKeyId)).cast(ruvia::db_data_type::uuid), (ruvia::db_expr::value(action)).cast(ruvia::db_data_type::text), (ruvia::db_expr::value(httpMethod)).cast(ruvia::db_data_type::text), (ruvia::db_expr::value(target)).cast(ruvia::db_data_type::text), (ruvia::db_expr::value(requestIp)).cast(ruvia::db_data_type::text), (ruvia::db_expr::value(httpStatus.value_or(0))).cast(ruvia::db_data_type::integer), (ruvia::db_expr::null_if(ruvia::db_expr::value(deviceId), ruvia::db_expr::value(""))).cast(ruvia::db_data_type::uuid), (ruvia::db_expr::value(requestPayload)).cast(ruvia::db_data_type::jsonb), (ruvia::db_expr::value(responsePayload)).cast(ruvia::db_data_type::jsonb), (ruvia::db_expr::value(usedAt.value_or(service::message::utcNowMilliseconds()))).cast(ruvia::db_data_type::big_int) });
        ++validCount;
    }
    if (validCount == 0) {
        co_return;
    }
    ruvia::pg_query latestUsage;
    latestUsage
        .select({ ruvia::db_expr::table_column("incoming", "access_key_id"), ruvia::db_expr::table_column("incoming", "request_ip"), ruvia::db_expr::table_column("incoming", "used_at_ms") })
        .distinct_on({ ruvia::db_expr::table_column("incoming", "access_key_id") })
        .from("incoming", "incoming")
        .order_by(ruvia::db_expr::table_column("incoming", "access_key_id"))
        .add_order_by(ruvia::db_expr::table_column("incoming", "used_at_ms"), ruvia::order_direction::desc)
        .add_order_by(ruvia::db_expr::table_column("incoming", "sequence"), ruvia::order_direction::desc);

    ruvia::pg_query usageUpdated;
    const auto latestTimestamp = ruvia::db_expr::call(
        "to_timestamp",
        { ruvia::db_expr::binary(
            (ruvia::db_expr::table_column("latest", "used_at_ms")).cast(ruvia::db_data_type::double_),
            ruvia::db_binary_operator::divide,
            ruvia::db_expr::value(1000.0)
        ) }
    );
    usageUpdated
        .update(service::access::persistence::OpenAccessKeyEntity::table_name(), "key")
        .set(service::access::persistence::OpenAccessKeyEntity::column<"last_used_at">().set(latestTimestamp))
        .set(service::access::persistence::OpenAccessKeyEntity::column<"last_used_ip">().set(ruvia::db_expr::null_if(ruvia::db_expr::table_column("latest", "request_ip"), ruvia::db_expr::value(""))))
        .update_from("latest_usage", "latest")
        .where(service::access::persistence::OpenAccessKeyEntity::column<"id">("key").to_expr() == ruvia::db_expr::table_column("latest", "access_key_id"))
        .and_where(service::access::persistence::OpenAccessKeyEntity::column<"last_used_at">("key").is_null() || service::access::persistence::OpenAccessKeyEntity::column<"last_used_at">("key").to_expr() <= latestTimestamp)
        .returning({ service::access::persistence::OpenAccessKeyEntity::column<"id">("key").to_expr() });

    ruvia::db_query updateBarrier;
    updateBarrier
        .select((ruvia::db_expr::aggregate("count", { ruvia::db_expr::star() })).as("updated_count"))
        .from("usage_updated");

    ruvia::db_query logRows;
    logRows
        .select({ ruvia::db_expr::table_column("incoming", "log_id"), ruvia::db_expr::table_column("incoming", "access_key_id"), ruvia::db_expr::value("pull"), ruvia::db_expr::table_column("incoming", "action"), ruvia::db_expr::value("success"), ruvia::db_expr::null_if(ruvia::db_expr::table_column("incoming", "http_method"), ruvia::db_expr::value("")), ruvia::db_expr::null_if(ruvia::db_expr::table_column("incoming", "target"), ruvia::db_expr::value("")), ruvia::db_expr::null_if(ruvia::db_expr::table_column("incoming", "request_ip"), ruvia::db_expr::value("")), ruvia::db_expr::null_if(ruvia::db_expr::table_column("incoming", "http_status"), ruvia::db_expr::value(std::int64_t{ 0 })), ruvia::db_expr::table_column("incoming", "device_id"), ruvia::db_expr::table_column("incoming", "request_payload"), ruvia::db_expr::table_column("incoming", "response_payload") })
        .from("incoming", "incoming")
        .join(ruvia::db_join_type::cross, updateBarrier, "update_barrier", {})
        .where(ruvia::db_expr::table_column("update_barrier", "updated_count") >= ruvia::db_expr::value(std::int64_t{ 0 }));

    const std::array<std::string_view, 12> writeColumns{ Log::column<"id">().name(), Log::column<"access_key_id">().name(), Log::column<"direction">().name(), Log::column<"action">().name(), Log::column<"status">().name(), Log::column<"http_method">().name(), Log::column<"target">().name(), Log::column<"request_ip">().name(), Log::column<"http_status">().name(), Log::column<"device_id">().name(), Log::column<"request_payload">().name(), Log::column<"response_payload">().name() };
    auto writeBuilder = ruvia::db(context).template repository<service::access::persistence::OpenAccessLogEntity>().insert_builder();

    const std::array<ruvia::borrowed_text, 12> sourceColumns4{ { "sequence", "log_id", "access_key_id", "action", "http_method", "target", "request_ip", "http_status", "device_id", "request_payload", "response_payload", "used_at_ms" } };
    const std::array<ruvia::borrowed_text, 1> conflictColumns5{ { Log::column<"id">().name() } };
    ruvia::pg_write_query_builder(writeBuilder).with("incoming", incoming, { .columns_ = sourceColumns4 }).with("latest_usage", latestUsage.query(), { .materialization_ = ruvia::pg_materialization::materialized }).with("usage_updated", usageUpdated.query()).builder().insert_from(writeColumns, logRows).on_conflict({ .conflict_target_ = conflictColumns5, .do_nothing_ = true });
    (void)co_await writeBuilder.execute();
    co_await service::live::notifyOutboxIfWorker(context);
}

class DeliveryService final {
  public:
    static std::string deviceReference(std::string_view id, std::string_view code, std::string_view name) {
        return "{\"id\":" + service::utils::jsonQuoted(id) + ",\"code\":" + service::utils::jsonQuoted(code) +
            ",\"name\":" + service::utils::jsonQuoted(name) + "}";
    }

    static std::string jsonFieldOr(const ruvia::json_value& object, std::string_view field, std::string_view fallback) {
        const auto value = object.get<ruvia::json_value>(field).take_value();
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
        const auto values = parsed.value().get<ruvia::json_value>("values").take_value();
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
                const auto type = item.get<ruvia::string>("type").take_value();
                const auto value = item.get<ruvia::json_value>("value").take_value();
                const auto text = item.get<ruvia::string>("value").take_value();
                const bool jpeg = type && type->view() == "JPEG";
                const bool dataUrl = text && text->view().starts_with("data:image/");
                if (!value || (!jpeg && !dataUrl)) {
                    return true;
                }
                const auto name = item.get<ruvia::string>("name").take_value();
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

    static std::string formatRealtimeData(std::string_view deviceId, const DeviceCatalog& device, const ruvia::redis_value& reply) {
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
        return body;
    }

    static ruvia::task<std::unordered_map<std::string, std::string>> loadRealtimeDataBatch(
        ruvia::web_worker_context& context,
        const std::vector<std::string>& deviceIds,
        const Catalog& catalog
    ) {
        std::unordered_map<std::string, std::string> result;
        if (deviceIds.empty()) {
            co_return result;
        }
        auto pipeline = ruvia::redis(context).pipeline();
        std::vector<std::pair<std::string_view, const DeviceCatalog*>> ordered;
        ordered.reserve(deviceIds.size());
        for (const auto& deviceId : deviceIds) {
            const auto found = catalog.find(deviceId);
            if (found == catalog.end()) {
                continue;
            }
            ordered.emplace_back(deviceId, &found->second);
            pipeline.command("HGETALL", service::message::telemetry::latestKey(deviceId));
        }
        if (ordered.empty()) {
            co_return result;
        }
        const auto replies = co_await std::move(pipeline).exec();
        utils::redis::requirePipelineSuccess("read open-access realtime snapshots", replies);
        for (std::size_t index = 0; index < ordered.size() && index < replies.size(); ++index) {
            const auto [deviceId, deviceCatalog] = ordered[index];
            result.emplace(deviceId, formatRealtimeData(deviceId, *deviceCatalog, replies[index]));
        }
        co_return result;
    }

    static ruvia::task<std::string> realtimeData(ruvia::web_worker_context& context, std::string_view deviceId, const DeviceCatalog& device) {
        const auto reply = co_await ruvia::redis(context).command("HGETALL", service::message::telemetry::latestKey(deviceId));
        co_return formatRealtimeData(deviceId, device, reply);
    }

    static ruvia::task<Delivery> buildDelivery(
        ruvia::web_worker_context& context,
        const message::StreamMessage& message,
        const DeviceCatalog& catalog,
        const std::unordered_map<std::string, std::string>* preloadedRealtime = nullptr
    ) {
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
            if (preloadedRealtime != nullptr) {
                if (const auto cached = preloadedRealtime->find(delivery.deviceId); cached != preloadedRealtime->end()) {
                    data = cached->second;
                }
            }
            if (data.empty()) {
                data = co_await realtimeData(context, delivery.deviceId, catalog);
            }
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
        const auto reply = co_await redis.command("HKEYS", DeliveryProgressRecord::key(delivery.eventType, delivery.id));
        if (reply.kind() != ruvia::redis_value::kind_type::array) {
            utils::redis::throwValue("read webhook delivery progress", reply);
        }
        co_return DeliveryProgressRecord::decode(reply).completedTargets;
    }

    static ruvia::task<void> enqueueResult(
        ruvia::web_worker_context& context,
        const Target& target,
        const Delivery& delivery,
        const DeliveryResponse& response,
        bool success,
        bool markCompleted = true
    ) {
        const auto error = service::utils::sanitize(response.error, 1000);
        const auto status = success ? std::string_view{ "success" } : std::string_view{ "failed" };
        const auto logId = service::utils::nextUuid(context.template worker_state<service::common::UuidV7State>());
        const auto responseJson = (target.mqtt ? std::string("{\"qos\":1,\"acknowledged\":") + (success ? "true" : "false") : "{\"httpStatus\":" + std::to_string(response.status)) +
            ",\"body\":" + service::utils::jsonQuoted(service::utils::sanitize(response.body, 2000)) +
            (error.empty() ? "" : ",\"error\":" + service::utils::jsonQuoted(error)) + "}";
        const auto& identity = context.worker_state<std::optional<common::WorkerIdentity>>().value();
        const auto resultStream = service::message::access::stream::deliveryResult();
        const auto progressKey = DeliveryProgressRecord::key(delivery.eventType, delivery.id);
        const auto wakeStream = service::message::workerWakeStream(std::nullopt, identity.instanceId);
        const auto resultInputChannel = service::message::consumer::inputChannel(identity.channels, resultStream);
        const auto wakeInputChannel = service::message::consumer::inputChannel(identity.channels, wakeStream);
        const std::string_view keys[]{
            resultStream,
            progressKey,
            wakeStream,
            resultInputChannel,
            wakeInputChannel
        };
        const auto ttlSeconds = std::to_string(kDeliveryProgressTtlSeconds);
        const auto wakeCapacity = std::to_string(service::message::kWorkerWakeCapacity);
        const auto targetUrl = target.mqtt ? target.url + "/" + service::message::openMqttTopic(delivery.deviceId) : target.url;
        const auto httpStatus = std::to_string(response.status);
        const auto completedAt = std::to_string(service::message::utcNowMilliseconds());
        const std::string_view arguments[]{
            target.id,
            "100000",
            ttlSeconds,
            wakeCapacity,
            service::message::workerStreamTaskName(service::message::WorkerStreamTask::Webhook),
            markCompleted ? "1" : "0",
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
            targetUrl,
            "http_status",
            httpStatus,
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
            completedAt,
        };
        const auto reply = co_await ruvia::redis(context).eval(service::access::persistence::kDeliveryResultScript, keys, arguments);
        if (!reply.is_null() && !reply.is_string()) {
            utils::redis::throwValue("enqueue webhook result", reply);
        }
    }

    // 失败投递自首次失败起保留 7 天（与投递进度一致），到期由 Redis 丢弃；每次失败后按指数退避排期。
    static constexpr std::chrono::milliseconds kRetryRetention = std::chrono::hours(7 * 24);
    static constexpr std::chrono::milliseconds kRetryInitialDelay{ 1000 };
    static constexpr std::chrono::milliseconds kRetryMaximumDelay = std::chrono::minutes(30);
    // 认领租约覆盖最长 30 秒的投递超时；认领者失联后条目到期，由其他 Worker 接手。
    static constexpr std::chrono::milliseconds kRetryClaimLease = std::chrono::minutes(2);
    // 一次认领的条目并发投递，与单事件目标并发上限一致。
    static constexpr std::size_t kRetryClaimLimit = 4;

    // 第 attempts 次失败后的等待：1 秒起逐次翻倍，封顶 30 分钟。
    static std::chrono::milliseconds retryDelay(std::int64_t attempts) {
        auto delay = kRetryInitialDelay;
        for (std::int64_t attempt = 1; attempt < attempts && delay < kRetryMaximumDelay; ++attempt) {
            delay *= 2;
        }
        return std::min(delay, kRetryMaximumDelay);
    }

    // 将失败的事件目标写入重试队列；同一事件目标已在队列中时保持原排期与保留期。
    static ruvia::task<void> scheduleRetry(ruvia::web_worker_context& context, const Target& target, const Delivery& delivery) {
        const auto now = service::message::utcNowMilliseconds();
        const auto id = DeliveryRetryRecord::retryId(delivery.eventType, delivery.id, target.id);
        const auto entryKey = DeliveryRetryRecord::entryKey(id);
        const std::string_view keys[]{ DeliveryRetryRecord::kScheduleKey, entryKey };
        const auto due = std::to_string(now + retryDelay(1).count());
        const auto expiresAt = std::to_string(now + kRetryRetention.count());
        const std::string_view arguments[]{
            id,
            due,
            expiresAt,
            "target_id",
            target.id,
            "attempts",
            "1",
            "event_id",
            delivery.id,
            "event_type",
            delivery.eventType,
            "device_id",
            delivery.deviceId,
            "device_code",
            delivery.deviceCode,
            "occurred_at",
            delivery.occurredAt,
            "body",
            delivery.body,
        };
        const auto reply = co_await ruvia::redis(context).eval(persistence::kScheduleRetryScript, keys, arguments);
        if (reply.kind() != ruvia::redis_value::kind_type::integer) {
            utils::redis::throwValue("schedule delivery retry", reply);
        }
    }

    struct RetryClaim final {
        std::vector<DeliveryRetryRecord> records;
        std::optional<std::int64_t> nextDueMs;
    };

    // 认领到期条目并返回队列中最近的到期时间，调用方据此按最近截止唤醒，不周期扫描。
    static ruvia::task<RetryClaim> claimRetries(ruvia::web_worker_context& context) {
        const auto now = service::message::utcNowMilliseconds();
        const std::string_view keys[]{ DeliveryRetryRecord::kScheduleKey };
        const auto nowText = std::to_string(now);
        const auto leaseText = std::to_string(now + kRetryClaimLease.count());
        const auto limitText = std::to_string(kRetryClaimLimit);
        const std::string_view arguments[]{ nowText, leaseText, limitText, DeliveryRetryRecord::kEntryPrefix };
        const auto reply = co_await ruvia::redis(context).eval(persistence::kClaimRetryScript, keys, arguments);
        if (reply.kind() != ruvia::redis_value::kind_type::array || reply.array().size() != 2 ||
            reply.array()[0].kind() != ruvia::redis_value::kind_type::array) {
            utils::redis::throwValue("claim delivery retries", reply);
        }
        RetryClaim claim;
        for (const auto& entry : reply.array()[0].array()) {
            if (entry.kind() != ruvia::redis_value::kind_type::array || entry.array().size() != 2 ||
                !entry.array()[0].is_string()) {
                utils::redis::throwValue("claim delivery retries", reply);
            }
            claim.records.push_back(DeliveryRetryRecord::decode(std::string(entry.array()[0].string()), entry.array()[1]));
        }
        const auto& next = reply.array()[1];
        if (next.is_string()) {
            claim.nextDueMs = service::utils::parseInt64(std::optional<std::string_view>(next.string()));
            if (!claim.nextDueMs) {
                utils::redis::throwValue("claim delivery retries", reply);
            }
        } else if (!next.is_null()) {
            utils::redis::throwValue("claim delivery retries", reply);
        }
        co_return claim;
    }

    // 投递成功或目标已失去授权时删除条目；失败时累加次数并按指数退避重新排期。
    static ruvia::task<void> settleRetry(ruvia::web_worker_context& context, const DeliveryRetryRecord& record, bool done) {
        const auto entryKey = DeliveryRetryRecord::entryKey(record.id);
        const std::string_view keys[]{ DeliveryRetryRecord::kScheduleKey, entryKey };
        const auto due = done ? std::string{} : std::to_string(service::message::utcNowMilliseconds() + retryDelay(record.attempts + 1).count());
        const std::string_view arguments[]{ record.id, due };
        const auto reply = co_await ruvia::redis(context).eval(persistence::kSettleRetryScript, keys, arguments);
        if (reply.kind() != ruvia::redis_value::kind_type::integer) {
            utils::redis::throwValue("settle delivery retry", reply);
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
    thread_local std::string publishSha1;
    (void)co_await service::utils::redis::evalShaPipeline(
        redis,
        publishSha1,
        service::access::persistence::kPublishEventScript,
        "publish open-access events",
        [&](auto& pipeline, std::string_view scriptSha) {
            for (const auto& parsed : messages) {
                const auto eventType =
                    parsed.eventKind == "image"
                    ? "device.image.reported"
                    : "device.data.reported";
                queue(pipeline, scope, scriptSha, parsed.messageId, eventType, parsed.deviceId, parsed.deviceCode, parsed.observedAtMs, parsed.valuesJson, instanceId);
            }
        }
    );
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
    template <typename Context>
    static ruvia::task<void> audit(Context& context, const service::message::access::AuditRequest& request) {
        const auto text = [](const std::optional<ruvia::string>& value) {
            return value ? std::string(value->view()) : std::string{};
        };
        const auto json = [](const std::optional<ruvia::json_value>& value) {
            return value ? std::string(value->view()) : std::string("{}");
        };
        const auto& httpStatus = request.get<"httpStatus">();
        const auto status = httpStatus.value_or(200);
        const auto action = text(request.get<"action">());
        const auto accessKeyId = text(request.get<"accessKeyId">());
        const auto method = text(request.get<"method">());
        const auto target = text(request.get<"target">());
        const auto requestIp = text(request.get<"requestIp">());
        const auto deviceId = text(request.get<"deviceId">());
        const auto requestPayload = json(request.get<"requestPayload">());
        const auto responsePayload = json(request.get<"responsePayload">());
        const auto& identity = context.template worker_state<std::optional<service::common::WorkerIdentity>>().value();
        co_await audit::publish(
            ruvia::redis(context),
            identity.channels,
            service::utils::nextUuid(context.template worker_state<service::common::UuidV7State>()),
            action,
            accessKeyId,
            method,
            target,
            requestIp,
            status,
            identity.instanceId,
            deviceId,
            requestPayload,
            responsePayload
        );
    }
};

} // namespace service::access
