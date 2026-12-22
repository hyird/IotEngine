#include "service/features/open_access/delivery_results.h"

#include <array>
#include <cstdint>
#include <optional>
#include <span>
#include <string_view>
#include <type_traits>

#include <ruvia/db_installer.h>
#include <ruvia/db_pg_repository.h>
#include <ruvia/db_repository.h>

#include "service/features/live/live.processor.h"
#include "service/modules/open_access/open_access.tables.entity.h"
#include "service/utils/number.h"

namespace service::access::delivery {

// 查询组合放在普通函数中，协程只负责等待执行：MSVC 14.5x 对含大量临时表达式的协程
// 无法完成对称转移所需的尾调用（C4737）。builder 入口同步复制借用的列名与选项。
template <typename Entity>
auto targetResultsWrite(ruvia::web_worker_context& context, std::span<const message::StreamMessage* const> messages) {
    constexpr bool mqtt = std::is_same_v<Entity, service::open_access::entities::OpenMqttEntity>;
    using Log = service::open_access::entities::OpenAccessLogEntity;
    ruvia::db_query incoming;
    for (std::size_t index = 0; index < messages.size(); ++index) {
        const auto httpStatus = service::utils::parseInt64(
            std::optional<std::string_view>(messages[index]->get("http_status"))
        );
        const auto completedAt = service::utils::parseInt64(
            std::optional<std::string_view>(messages[index]->get("completed_at_ms"))
        );
        incoming.values({ (ruvia::db_expr::value(static_cast<std::int64_t>(index))).cast(ruvia::db_data_type::big_int), (ruvia::db_expr::value(messages[index]->get("log_id"))).cast(ruvia::db_data_type::uuid), (ruvia::db_expr::value(messages[index]->get("access_key_id"))).cast(ruvia::db_data_type::uuid), (ruvia::db_expr::value(messages[index]->get(mqtt ? "mqtt_id" : "webhook_id"))).cast(ruvia::db_data_type::uuid), (ruvia::db_expr::value(messages[index]->get("event_type"))).cast(ruvia::db_data_type::text), (ruvia::db_expr::value(messages[index]->get("status"))).cast(ruvia::db_data_type::text), (ruvia::db_expr::value(messages[index]->get("target"))).cast(ruvia::db_data_type::text), (ruvia::db_expr::value(httpStatus.value_or(0))).cast(ruvia::db_data_type::big_int), (ruvia::db_expr::value(messages[index]->get("device_id"))).cast(ruvia::db_data_type::uuid), (ruvia::db_expr::value(messages[index]->get("device_code"))).cast(ruvia::db_data_type::text), (ruvia::db_expr::value(messages[index]->get("message"))).cast(ruvia::db_data_type::text), (ruvia::db_expr::value(messages[index]->get("request_payload"))).cast(ruvia::db_data_type::jsonb), (ruvia::db_expr::value(messages[index]->get("response_payload"))).cast(ruvia::db_data_type::jsonb), (ruvia::db_expr::value(completedAt.value_or(service::message::utcNowMilliseconds()))).cast(ruvia::db_data_type::big_int) });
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
    const auto successfulAt = ruvia::pg_expr::filter((ruvia::db_expr::max)(ruvia::db_expr::table_column("incoming", "completed_at_ms")), ruvia::db_expr::table_column("incoming", "status") == ruvia::db_expr::value("success"));
    const auto failedAt = ruvia::pg_expr::filter((ruvia::db_expr::max)(ruvia::db_expr::table_column("incoming", "completed_at_ms")), ruvia::db_expr::table_column("incoming", "status") == ruvia::db_expr::value("failed"));
    summary
        .select({ ruvia::db_expr::table_column("incoming", "target_id"), (successfulAt).as("last_success_ms"), (failedAt).as("last_failure_ms") })
        .from("incoming", "incoming")
        .group_by({ ruvia::db_expr::table_column("incoming", "target_id") });

    ruvia::pg_query updated;
    const auto asTimestamp = [](ruvia::db_expr milliseconds) {
        return ruvia::db_expr::call(
            "to_timestamp",
            { (milliseconds).cast(ruvia::db_data_type::double_) / 1000.0 }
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
    const auto latestIsNewer = Entity::template column<"last_triggered_at">("webhook").is_null() || (Entity::template column<"last_triggered_at">("webhook").to_expr() <= latestTimestamp);
    updated
        .update(Entity::table_name(), "webhook")
        .set(Entity::template column<"last_triggered_at">().set(ruvia::db_expr::greatest({ ruvia::db_expr::coalesce({ Entity::template column<"last_triggered_at">("webhook").to_expr(), epoch }), latestTimestamp })))
        .set(Entity::template column<"last_success_at">().set(ruvia::db_expr::case_when({ { ruvia::db_expr::table_column("summary", "last_success_ms").is_null(), Entity::template column<"last_success_at">("webhook").to_expr() } }, ruvia::db_expr::greatest({ ruvia::db_expr::coalesce({ Entity::template column<"last_success_at">("webhook").to_expr(), epoch }), successTimestamp }))))
        .set(Entity::template column<"last_failure_at">().set(ruvia::db_expr::case_when({ { ruvia::db_expr::table_column("summary", "last_failure_ms").is_null(), Entity::template column<"last_failure_at">("webhook").to_expr() } }, ruvia::db_expr::greatest({ ruvia::db_expr::coalesce({ Entity::template column<"last_failure_at">("webhook").to_expr(), epoch }), failureTimestamp }))))
        .set(Entity::template column<"last_error">().set(ruvia::db_expr::case_when({ { latestIsNewer, ruvia::db_expr::null_if(ruvia::db_expr::table_column("latest", "message"), ruvia::db_expr::value("")) } }, Entity::template column<"last_error">("webhook").to_expr())))
        .set(Entity::template column<"updated_at">().set_now())
        .update_from("summary", "summary")
        .join_using(ruvia::db_join_type::inner, "latest", { "target_id" })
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
    auto writeBuilder = ruvia::db(context).template repository<service::open_access::entities::OpenAccessLogEntity>().insert_builder();

    const std::array<ruvia::borrowed_text, 14> sourceColumns2{ { "sequence", "log_id", "access_key_id", "target_id", "event_type", "status", "target", "http_status", "device_id", "device_code", "message", "request_payload", "response_payload", "completed_at_ms" } };
    const std::array<ruvia::borrowed_text, 1> conflictColumns3{ { Log::column<"id">().name() } };
    writeBuilder.with("incoming", incoming, { .columns_ = sourceColumns2 }).with("latest", latest.query()).with("summary", summary).with("updated", updated.query()).insert_from(writeColumns, logRows).on_conflict({ .conflict_target_ = conflictColumns3, .do_nothing_ = true });
    return writeBuilder;
}

template <typename Entity>
ruvia::task<void> persistTargetResults(ruvia::web_worker_context& context, std::span<const message::StreamMessage* const> messages) {
    if (messages.empty()) {
        co_return;
    }
    auto write = targetResultsWrite<Entity>(context, messages);
    (void)co_await write.execute();
    co_await service::live::notifyOutboxIfWorker(context);
}

ruvia::task<void> persistResults(ruvia::web_worker_context& context, const std::vector<message::StreamMessage>& messages) {
    std::vector<const message::StreamMessage*> webhooks, mqtt;
    for (const auto& message : messages) {
        if (message.get("mqtt_id").empty()) {
            webhooks.push_back(&message);
        } else {
            mqtt.push_back(&message);
        }
    }
    co_await persistTargetResults<service::open_access::entities::OpenWebhookEntity>(context, webhooks);
    co_await persistTargetResults<service::open_access::entities::OpenMqttEntity>(context, mqtt);
}

} // namespace service::access::delivery
