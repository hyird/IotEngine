#pragma once
#include <algorithm>
#include <array>
#include <charconv>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <tuple>
#include <vector>

#include <ruvia/context.h>
#include <ruvia/db_executor.h>
#include <ruvia/db_pg.h>
#include <ruvia/db_repository.h>
#include <ruvia/model_value.h>
#include <ruvia/redis_executor.h>
#include <ruvia/redis_orm.h>
#include <ruvia/web_worker.h>

#include "service/common/advisory_lock.h"
#include "service/common/http.h"
#include "service/common/message_access.h"
#include "service/common/message_collector.h"
#include "service/common/message_envelope.h"
#include "service/common/message_live.h"
#include "service/common/redis_scope.h"
#include "service/common/worker.h"
#include "service/features/access/access.entity.h"
#include "service/features/live/live.service.h"
#include "service/features/messaging/messaging.config.h"
#include "service/features/messaging/messaging.entity.h"
#include "service/features/messaging/messaging.transport.h"
#include "service/features/observability/observability.service.h"
#include "service/utils/log.h"

namespace service::messaging::outbox {

template <typename Redis>
ruvia::task<void> publishConfigEnvelope(
    const Redis& redis,
    const service::message::RedisChannelScope& scope,
    std::string_view eventId,
    std::string_view eventType,
    std::string_view aggregate,
    std::string_view aggregateId,
    std::string_view action,
    std::string_view schemaVersion,
    std::string_view occurredAtMs,
    std::size_t serviceWorkerCount,
    std::string_view instance
) {
    const bool runtimeChange =
        aggregate == "link" || aggregate == "device" || aggregate == "protocol";
    const bool webhookChange = aggregate == "access_key" || aggregate == "webhook" || aggregate == "mqtt" ||
        aggregate == "device" || aggregate == "protocol";
    const bool accessSessionChange = aggregate == "access_key" || aggregate == "device";
    if (!runtimeChange && !webhookChange && !accessSessionChange) {
        co_return;
    }
    if (serviceWorkerCount == 0) {
        throw std::invalid_argument("invalid Service Worker count for config event");
    }
    const std::vector<service::message::StreamField> fields{
        { "message_id", std::string(eventId) },
        { "event_id", std::string(eventId) },
        { "event_type", std::string(eventType) },
        { "schema_version", std::string(schemaVersion) },
        { "aggregate", std::string(aggregate) },
        { "aggregate_type", std::string(aggregate) },
        { "action", std::string(action) },
        { "aggregate_id", std::string(aggregateId) },
        { "created_at_ms", std::string(occurredAtMs) },
        { "occurred_at_ms", std::string(occurredAtMs) }
    };
    thread_local std::string addAndWakeSha1;
    (void)co_await service::utils::redis::evalShaPipeline(
        redis,
        addAndWakeSha1,
        service::messaging::stream::kAddAndWakeScript,
        "publish config change",
        [&](auto& pipeline, std::string_view scriptSha) {
            if (runtimeChange) {
                service::messaging::stream::queueAddAndWake(
                    pipeline,
                    scriptSha,
                    scope,
                    service::message::configuration::runtimeChangesStream(),
                    fields,
                    std::nullopt,
                    service::message::WorkerStreamTask::Reconciler,
                    10000,
                    instance
                );
            }
            if (webhookChange) {
                // Every Worker owns an independent in-memory catalog, so each receives one
                // refresh event. Data events are claimed independently from their shared work queue.
                for (std::size_t workerIndex = 0; workerIndex < serviceWorkerCount;
                     ++workerIndex) {
                    service::messaging::stream::queueAddAndWake(
                        pipeline,
                        scriptSha,
                        scope,
                        service::message::access::stream::catalogChanges(workerIndex),
                        fields,
                        workerIndex,
                        service::message::WorkerStreamTask::Webhook,
                        10000,
                        instance
                    );
                }
            }
            if (accessSessionChange) {
                service::messaging::stream::queueAddAndWake(
                    pipeline,
                    scriptSha,
                    scope,
                    service::message::access::stream::sessionChanges(),
                    fields,
                    std::nullopt,
                    service::message::WorkerStreamTask::Webhook,
                    10000,
                    instance
                );
            }
        }
    );
    co_return;
}

} // namespace service::messaging::outbox

namespace service::messaging::idempotency {

inline std::vector<std::string>
eventIds(const std::vector<service::message::StreamMessage>& messages) {
    std::set<std::string, std::less<>> unique;
    for (const auto& message : messages) {
        const auto id = message.get("event_id");
        if (ruvia::uuid::try_parse(id)) {
            unique.emplace(id);
        }
    }
    return { unique.begin(), unique.end() };
}

inline ruvia::task<std::set<std::string, std::less<>>>
pending(ruvia::web_worker_context& context, std::string_view consumer, const std::vector<std::string>& eventIds) {
    std::set<std::string, std::less<>> result(eventIds.begin(), eventIds.end());
    if (eventIds.empty()) {
        co_return result;
    }

    std::vector<ruvia::db_expr> ids;
    ids.reserve(eventIds.size());
    for (const auto& id : eventIds) {
        ids.push_back((ruvia::db_expr::value(id)).cast(ruvia::db_data_type::uuid));
    }
    auto receiptsBuilder = ruvia::db(context).template repository<service::messaging::persistence::OutboxConsumerReceiptEntity>().query_builder();
    receiptsBuilder.select({ { "event_id", (ruvia::db_expr::column(service::messaging::persistence::OutboxConsumerReceiptEntity::column<"event_id">().name())).cast(ruvia::db_data_type::text) } }).and_where(ruvia::db_expr::column(service::messaging::persistence::OutboxConsumerReceiptEntity::column<"consumer_name">().name()) == ruvia::db_expr::value(consumer)).and_where(ruvia::db_expr::binary(ruvia::db_expr::column(service::messaging::persistence::OutboxConsumerReceiptEntity::column<"event_id">().name()), ruvia::db_binary_operator::in, ruvia::db_expr::list(ids)).is_true());
    const auto rows = co_await receiptsBuilder.get_raw_many();
    for (const auto& row : rows) {
        result.erase(std::string(row[0].value().value_or(std::string_view{})));
    }
    co_return result;
}

inline bool
shouldProcess(const service::message::StreamMessage& message, const std::set<std::string, std::less<>>& pendingIds) {
    const auto id = message.get("event_id");
    return !ruvia::uuid::try_parse(id) || pendingIds.contains(id);
}

inline ruvia::task<void>
markProcessed(ruvia::web_worker_context& context, std::string_view consumer, const std::vector<std::string>& eventIds) {
    if (eventIds.empty()) {
        co_return;
    }
    const std::array<std::string_view, 2> receiptsColumns{ "consumer_name", "event_id" };
    auto receiptsBuilder = ruvia::db(context).template repository<service::messaging::persistence::OutboxConsumerReceiptEntity>().insert_builder();
    ruvia::db_values_builder receiptsValues(receiptsColumns);
    ;
    for (const auto& id : eventIds) {
        receiptsValues.row({ ruvia::db_expr::value(consumer), (ruvia::db_expr::value(id)).cast(ruvia::db_data_type::uuid) });
    }

    const std::array<ruvia::borrowed_text, 2> conflictColumns1{ { "consumer_name", "event_id" } };
    receiptsBuilder.insert_from(receiptsColumns, receiptsValues.query()).on_conflict({ .conflict_target_ = conflictColumns1, .do_nothing_ = true });
    (void)co_await receiptsBuilder.execute();
}

} // namespace service::messaging::idempotency

namespace service::messaging::outbox {

class OutboxService {
  protected:
    struct Event {
        std::string id;
        std::string type;
        std::string aggregate;
        std::string aggregateId;
        std::string action;
        std::string schemaVersion;
        std::string occurredAtMs;
        std::string deviceCode;
        std::string data;
    };

    using Clock = std::chrono::steady_clock;

    OutboxService(observability::RuntimeDiagnostics& diagnostics, std::size_t collectors, std::size_t workers, Policy policy)
        : observability_(diagnostics), collectorWorkerCount_(collectors), serviceWorkerCount_(workers), policy_(policy) {}

    ruvia::task<std::optional<Clock::time_point>> nextAvailable(ruvia::web_worker_context& context) {
        // No periodic empty-queue scan. A timer is armed only for a durable
        // retry, or for eligible rows currently locked by another dispatcher.
        const auto delayMs = ruvia::db_expr::binary(
            (ruvia::db_expr::binary(ruvia::db_expr::aggregate("min", { ruvia::db_expr::column(service::messaging::persistence::OutboxEventEntity::column<"available_at">().name()) }), ruvia::db_binary_operator::subtract, ruvia::pg_expr::clock_timestamp())).extract(ruvia::db_date_part::epoch),
            ruvia::db_binary_operator::multiply,
            ruvia::db_expr::value(1000)
        );
        auto availableBuilder = ruvia::db(context).template repository<service::messaging::persistence::OutboxEventEntity>().query_builder();
        availableBuilder.select({ { "value0", ((ruvia::db_expr::call("ceil", { delayMs })).cast(ruvia::db_data_type::big_int)).cast(ruvia::db_data_type::text) } }).and_where(ruvia::db_expr::column(service::messaging::persistence::OutboxEventEntity::column<"published_at">().name()).is_null()).and_where(ruvia::db_expr::column(service::messaging::persistence::OutboxEventEntity::column<"dead_lettered_at">().name()).is_null());
        const auto rows = co_await availableBuilder.get_raw_many();
        if (rows.empty() || !rows.front()[0].value()) {
            co_return std::nullopt;
        }
        const auto delay = std::chrono::milliseconds(std::max<std::int64_t>(25, integer(*rows.front()[0].value())));
        co_return Clock::now() + delay;
    }

    // 查询组合放在普通函数中，协程只负责等待执行：MSVC 14.5x 对含大量临时表达式的协程
    // 无法完成对称转移所需的尾调用（C4737）。
    template <typename Transaction>
    static auto pendingOutboxQuery(Transaction& transaction) {
        const auto occurredAtMs = ruvia::db_expr::call("floor", { ruvia::db_expr::binary((ruvia::db_expr::column(service::messaging::persistence::OutboxEventEntity::column<"occurred_at">().name())).extract(ruvia::db_date_part::epoch), ruvia::db_binary_operator::multiply, ruvia::db_expr::value(1000)) });
        auto pendingBuilder = transaction.template repository<service::messaging::persistence::OutboxEventEntity>().query_builder();
        pendingBuilder.select({ { "id", (ruvia::db_expr::column(service::messaging::persistence::OutboxEventEntity::column<"id">().name())).cast(ruvia::db_data_type::text) } }).add_select({ { "event_type", ruvia::db_expr::column(service::messaging::persistence::OutboxEventEntity::column<"event_type">().name()) } }).add_select({ { "aggregate_type", ruvia::db_expr::column(service::messaging::persistence::OutboxEventEntity::column<"aggregate_type">().name()) } }).add_select({ { "aggregate_id", ruvia::db_expr::column(service::messaging::persistence::OutboxEventEntity::column<"aggregate_id">().name()) } }).add_select({ { "action", ruvia::db_expr::column(service::messaging::persistence::OutboxEventEntity::column<"action">().name()) } }).add_select({ { "schema_version", (ruvia::db_expr::column(service::messaging::persistence::OutboxEventEntity::column<"schema_version">().name())).cast(ruvia::db_data_type::text) } }).add_select({ { "value6", ((occurredAtMs).cast(ruvia::db_data_type::big_int)).cast(ruvia::db_data_type::text) } }).add_select({ { "device_code", ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get_text(ruvia::db_expr::column(service::messaging::persistence::OutboxEventEntity::column<"payload">().name()), "device_code"), ruvia::db_expr::value("") }) } }).add_select({ { "data", (ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get(ruvia::db_expr::column(service::messaging::persistence::OutboxEventEntity::column<"payload">().name()), "data"), (ruvia::db_expr::value("{}")).cast(ruvia::db_data_type::jsonb) })).cast(ruvia::db_data_type::text) } }).and_where(ruvia::db_expr::column(service::messaging::persistence::OutboxEventEntity::column<"published_at">().name()).is_null()).and_where(ruvia::db_expr::column(service::messaging::persistence::OutboxEventEntity::column<"dead_lettered_at">().name()).is_null()).and_where(ruvia::db_expr::column(service::messaging::persistence::OutboxEventEntity::column<"available_at">().name()) <= ruvia::db_expr::call("now")).add_order_by(ruvia::db_expr::column(service::messaging::persistence::OutboxEventEntity::column<"occurred_at">().name())).add_order_by(ruvia::db_expr::column(service::messaging::persistence::OutboxEventEntity::column<"id">().name())).lock({ .mode_ = ruvia::db_row_lock::update, .skip_locked_ = true }).limit(100);
        return pendingBuilder;
    }

    template <typename Transaction>
    static auto retryOutboxUpdate(Transaction& transaction, std::string_view eventId, std::string_view publishError) {
        const auto attempts = ruvia::db_expr::binary(ruvia::db_expr::column(service::messaging::persistence::OutboxEventEntity::column<"attempts">().name()), ruvia::db_binary_operator::add, ruvia::db_expr::value(1));
        const auto seconds = ruvia::db_expr::least({ ruvia::db_expr::value(300), (ruvia::db_expr::call("int8shl", { (ruvia::db_expr::value(1)).cast(ruvia::db_data_type::big_int), ruvia::db_expr::least({ ruvia::db_expr::column(service::messaging::persistence::OutboxEventEntity::column<"attempts">().name()), ruvia::db_expr::value(8) }) })).cast(ruvia::db_data_type::integer) });
        const std::vector<ruvia::pg_named_argument> intervalArgs{ { "secs", seconds } };
        auto retryBuilder = transaction.template repository<service::messaging::persistence::OutboxEventEntity>().update_builder();
        retryBuilder.set({ service::messaging::persistence::OutboxEventEntity::column<"attempts">().name(), attempts }).set({ service::messaging::persistence::OutboxEventEntity::column<"last_error">().name(), ruvia::db_expr::value(publishError) }).set({ service::messaging::persistence::OutboxEventEntity::column<"available_at">().name(), ruvia::db_expr::binary(ruvia::db_expr::call("now"), ruvia::db_binary_operator::add, ruvia::pg_expr::call("make_interval", {}, intervalArgs)) }).set({ service::messaging::persistence::OutboxEventEntity::column<"dead_lettered_at">().name(), ruvia::db_expr::case_when({ { ruvia::db_expr::binary(attempts, ruvia::db_binary_operator::greater_equal, ruvia::db_expr::value(20)), ruvia::db_expr::call("now") } }, ruvia::db_expr::column(service::messaging::persistence::OutboxEventEntity::column<"dead_lettered_at">().name())) }).and_where(ruvia::db_expr::column(service::messaging::persistence::OutboxEventEntity::column<"id">().name()) == (ruvia::db_expr::value(eventId)).cast(ruvia::db_data_type::uuid));
        return retryBuilder;
    }

    ruvia::task<bool> dispatch(ruvia::web_worker_context& context) {
        const auto& identity = context.worker_state<std::optional<service::common::WorkerIdentity>>().value();
        auto transaction = co_await ruvia::db(context).begin_transaction();
        auto pendingBuilder = pendingOutboxQuery(transaction);
        const auto rows = co_await pendingBuilder.get_raw_many();
        if (rows.empty()) {
            co_await transaction.commit();
            observability_.setGauge("iot_engine_outbox_last_batch_size", 0);
            co_return false;
        }

        std::vector<Event> events;
        events.reserve(rows.size());
        for (const auto& row : rows) {
            Event event;
            event.id = std::string(row[0].value().value_or(std::string_view{}));
            event.type = std::string(row[1].value().value_or(std::string_view{}));
            event.aggregate = std::string(row[2].value().value_or(std::string_view{}));
            event.aggregateId = std::string(row[3].value().value_or(std::string_view{}));
            event.action = std::string(row[4].value().value_or(std::string_view{}));
            event.schemaVersion = std::string(row[5].value().value_or(std::string_view{ "1" }));
            event.occurredAtMs = std::string(row[6].value().value_or(std::string_view{ "0" }));
            event.deviceCode = row[7].value().value_or(std::string_view{});
            event.data = row[8].value().value_or(std::string_view{});
            events.push_back(std::move(event));
        }

        auto markPublished = [&](const std::vector<ruvia::db_expr>& publishedIds) -> ruvia::task<void> {
            if (publishedIds.empty()) {
                co_return;
            }
            using Outbox = service::messaging::persistence::OutboxEventEntity;
            auto publishedBuilder = transaction.template repository<Outbox>().update_builder();
            publishedBuilder
                .set({ Outbox::column<"published_at">().name(), ruvia::db_expr::call("now") })
                .set({ Outbox::column<"attempts">().name(), ruvia::db_expr::binary(ruvia::db_expr::column(Outbox::column<"attempts">().name()), ruvia::db_binary_operator::add, ruvia::db_expr::value(1)) })
                .set({ Outbox::column<"last_error">().name(), ruvia::db_expr::null() })
                .and_where(ruvia::db_expr::binary(ruvia::db_expr::column(Outbox::column<"id">().name()), ruvia::db_binary_operator::in, ruvia::db_expr::list(publishedIds)).is_true());
            (void)co_await publishedBuilder.execute();
        };

        std::vector<ruvia::db_expr> publishedIds;
        publishedIds.reserve(events.size());
        for (const auto& event : events) {
            std::string publishError;
            try {
                if (event.type == "query.changed") {
                    // Schema 2 rows carry the changed entity ids; older rows
                    // carried table names and mean the whole topic changed.
                    std::vector<std::string> ids;
                    if (event.schemaVersion == "2") {
                        for (const auto id : service::message::live::splitIds(event.aggregateId)) {
                            ids.emplace_back(id);
                        }
                    }
                    co_await service::live::publish(ruvia::redis(context), identity.channels, event.aggregate, ids);
                    if (event.aggregate == service::message::live::topic::kEdgeIo) {
                        co_await service::messaging::stream::wakeWorker(ruvia::redis(context), identity.channels, std::nullopt, service::message::WorkerStreamTask::EdgeIoDeadline, identity.instanceId);
                    }
                } else if (event.aggregate == "command") {
                    const auto publication = service::message::access::stream::eventPublication(
                        identity.channels,
                        event.id,
                        event.type,
                        event.aggregateId,
                        event.deviceCode,
                        integer(event.occurredAtMs),
                        event.data,
                        identity.instanceId
                    );
                    const std::vector<std::string_view> keys(publication.keys.begin(), publication.keys.end());
                    const std::vector<std::string_view> arguments(publication.arguments.begin(), publication.arguments.end());
                    const auto reply = co_await ruvia::redis(context).eval(service::access::persistence::kPublishEventScript, keys, arguments);
                    if (!reply.is_null() && reply.kind() != ruvia::redis_value::kind_type::string) {
                        service::utils::redis::throwValue("publish open-access event", reply);
                    }
                    co_await service::messaging::stream::wakeWorker(ruvia::redis(context), identity.channels, std::nullopt, service::message::WorkerStreamTask::CommandResult, identity.instanceId);
                } else {
                    co_await publishConfigEnvelope(ruvia::redis(context), identity.channels, event.id, event.type, event.aggregate, event.aggregateId, event.action, event.schemaVersion, event.occurredAtMs, serviceWorkerCount_, identity.instanceId);
                }
            } catch (const std::exception& error) {
                publishError = error.what();
            } catch (...) {
                publishError = "unknown publish failure";
            }
            if (!publishError.empty()) {
                co_await markPublished(publishedIds);
                if (publishError.size() > 2000) {
                    publishError.resize(2000);
                }
                auto retryBuilder = retryOutboxUpdate(transaction, event.id, publishError);
                (void)co_await retryBuilder.execute();
                co_await transaction.commit();
                observability_.incrementCounter("iot_engine_outbox_publish_retries_total");
                co_return true;
            }
            publishedIds.push_back((ruvia::db_expr::value(event.id)).cast(ruvia::db_data_type::uuid));
        }
        co_await markPublished(publishedIds);
        co_await transaction.commit();
        observability_.incrementCounter("iot_engine_outbox_published_total", events.size());
        observability_.setGauge("iot_engine_outbox_last_batch_size", static_cast<std::int64_t>(events.size()));
        co_return true;
    }

    ruvia::task<void> collectMetrics(ruvia::web_worker_context& context) {
        const auto& identity = context.worker_state<std::optional<service::common::WorkerIdentity>>().value();
        const auto pending = ruvia::db_expr::column(service::messaging::persistence::OutboxEventEntity::column<"dead_lettered_at">().name()).is_null();
        const auto count = ruvia::db_expr::aggregate("count", { ruvia::db_expr::star() });
        const auto oldest = ruvia::pg_expr::filter(ruvia::db_expr::aggregate("min", { ruvia::db_expr::column(service::messaging::persistence::OutboxEventEntity::column<"occurred_at">().name()) }), pending);
        const auto ageMs = ruvia::db_expr::call("floor", { ruvia::db_expr::binary((ruvia::db_expr::binary(ruvia::db_expr::call("now"), ruvia::db_binary_operator::subtract, oldest)).extract(ruvia::db_date_part::epoch), ruvia::db_binary_operator::multiply, ruvia::db_expr::value(1000)) });
        auto metricsBuilder = ruvia::db(context).template repository<service::messaging::persistence::OutboxEventEntity>().query_builder();
        metricsBuilder.select({ { "value0", ruvia::pg_expr::filter(count, pending).cast(ruvia::db_data_type::text) } }).add_select({ { "value1", ((ruvia::db_expr::coalesce({ ageMs, ruvia::db_expr::value(0) })).cast(ruvia::db_data_type::big_int)).cast(ruvia::db_data_type::text) } }).add_select({ { "dead_lettered_at", ruvia::pg_expr::filter(count, ruvia::db_expr::column(service::messaging::persistence::OutboxEventEntity::column<"dead_lettered_at">().name()).is_not_null()).cast(ruvia::db_data_type::text) } }).and_where(ruvia::db_expr::column(service::messaging::persistence::OutboxEventEntity::column<"published_at">().name()).is_null());
        metricsBuilder.add_select({ { "value3", ((ruvia::db_expr::coalesce({ ruvia::db_expr::binary((oldest).extract(ruvia::db_date_part::epoch), ruvia::db_binary_operator::multiply, ruvia::db_expr::value(1000)), ruvia::db_expr::value(0) })).cast(ruvia::db_data_type::big_int)).cast(ruvia::db_data_type::text) } });
        const auto rows = co_await metricsBuilder.get_raw_many();
        if (!rows.empty()) {
            const auto pending =
                integer(rows.front()[0].value().value_or(std::string_view{}));
            const auto oldestAge =
                integer(rows.front()[1].value().value_or(std::string_view{}));
            const auto deadLettered =
                integer(rows.front()[2].value().value_or(std::string_view{}));
            oldestOutboxAtMs_ = integer(rows.front()[3].value().value_or(std::string_view{}));
            observability_.setGauge("iot_engine_outbox_pending", pending);
            observability_.setGauge("iot_engine_outbox_oldest_age_ms", oldestAge);
            observability_.setGauge("iot_engine_outbox_dead_lettered", deadLettered);
            updateAlert("outbox_pending", pending, policy_.pendingAlertThreshold);
            updateAgeAlert();
            updateAlert("outbox_dead_lettered", deadLettered, policy_.deadLetterAlertThreshold);
        }
        observability_.setGauge("iot_engine_outbox_receipt_retention_days", policy_.receiptRetentionDays);

        struct StreamMetricSpec final {
            std::string suffix;
            std::string stream;
            std::string_view group;
        };

        std::vector<StreamMetricSpec> streams;
        streams.reserve(4 + serviceWorkerCount_ + collectorWorkerCount_);
        streams.push_back({ "runtime_config", service::message::configuration::runtimeChangesStream(), "iot-engine:runtime-reconciler" });
        streams.push_back({ "access_session", service::message::access::stream::sessionChanges(), "iot-engine:open-webhook" });
        streams.push_back({ "telemetry", message::parsedStream(), "iot-engine:telemetry-persistence:dispatch" });
        streams.push_back({ "command_result", message::commandResultStream(), "iot-engine:command-result" });
        for (std::size_t index = 0; index < serviceWorkerCount_; ++index) {
            streams.push_back({ "webhook_config_" + std::to_string(index), service::message::access::stream::catalogChanges(index), "iot-engine:open-webhook" });
        }
        for (std::size_t index = 0; index < collectorWorkerCount_; ++index) {
            streams.push_back({ "dead_letter_" + std::to_string(index), message::deadLetterStream(index, identity.instanceId), {} });
        }
        auto pipeline = ruvia::redis(context).pipeline();
        for (const auto& spec : streams) {
            pipeline.command("XLEN", spec.stream);
            if (!spec.group.empty()) {
                pipeline.command("XPENDING", spec.stream, spec.group);
            }
        }
        const auto replies = co_await std::move(pipeline).exec();
        std::size_t replyIndex = 0;
        for (const auto& spec : streams) {
            if (replyIndex < replies.size() && replies[replyIndex].kind() == ruvia::redis_value::kind_type::integer) {
                observability_.setGauge("iot_engine_stream_" + spec.suffix + "_entries", replies[replyIndex].integer());
            }
            ++replyIndex;
            if (!spec.group.empty()) {
                if (replyIndex < replies.size()) {
                    const auto& pending = replies[replyIndex];
                    if (pending.kind() == ruvia::redis_value::kind_type::array &&
                        !pending.array().empty() &&
                        pending.array().front().kind() == ruvia::redis_value::kind_type::integer) {
                        observability_.setGauge("iot_engine_stream_" + spec.suffix + "_pending", pending.array().front().integer());
                    }
                }
                ++replyIndex;
            }
        }

        co_await publishDiagnostics(context);
    }

    template <typename Context>
    static ruvia::task<bool> tryAcquireOutboxLease(Context& context, std::string_view holderId) {
        const auto reply = co_await ruvia::redis(context).set(
            "iot:coordinator:outbox:lease",
            holderId,
            { .condition_ = ruvia::redis_set_condition::if_absent,
              .expiration_ = ruvia::redis_set_expiration::expires_after(std::chrono::milliseconds(5000)) }
        );
        co_return reply.applied();
    }

    template <typename Context>
    static ruvia::task<bool> renewOutboxLease(Context& context, std::string_view holderId) {
        static constexpr std::string_view kRenewScript = R"lua(
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
return redis.call('PEXPIRE', KEYS[1], ARGV[2])
)lua";
        const std::string_view keys[]{ "iot:coordinator:outbox:lease" };
        const std::string_view args[]{ holderId, "5000" };
        const auto reply = co_await ruvia::redis(context).eval(kRenewScript, keys, args);
        co_return reply.kind() == ruvia::redis_value::kind_type::integer&& reply.integer() == 1;
    }

    template <typename Context>
    static ruvia::task<void> releaseOutboxLease(Context& context, std::string_view holderId) {
        static constexpr std::string_view kReleaseScript = R"lua(
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
return redis.call('DEL', KEYS[1])
)lua";
        try {
            const std::string_view keys[]{ "iot:coordinator:outbox:lease" };
            const std::string_view args[]{ holderId };
            (void)co_await ruvia::redis(context).eval(kReleaseScript, keys, args);
        } catch (...) {
        }
    }

    // No aggregate business query on the health lease. Unchanged diagnostics
    // only extend the existing record; a real change or Redis recovery writes it.
    ruvia::task<void> publishDiagnostics(ruvia::web_worker_context& context) {
        const auto& identity = context.worker_state<std::optional<service::common::WorkerIdentity>>().value();
        const auto id = service::message::worker_metrics::snapshotId(identity.index, identity.instanceId);
        auto snapshots = ruvia::redis(context).repository<WorkerSnapshotEntity>();
        const auto revision = observability_.revision();
        if (snapshotRevision_ == revision && snapshotOldestAtMs_ == oldestOutboxAtMs_ &&
            co_await snapshots.expire_by_id(id, std::chrono::duration_cast<std::chrono::seconds>(service::message::worker_metrics::kSnapshotTtl))) {
            co_return;
        }
        WorkerSnapshotEntity snapshot;
        snapshot.set<"id">(id);
        snapshot.set<"metrics">(observability_.prometheus());
        snapshot.set<"ready">(observability_.areComponentsReady());
        snapshot.set<"health">(observability_.healthJson());
        snapshot.set<"outbox_oldest_at_ms">(oldestOutboxAtMs_);
        const ruvia::redis_write_options expiration{ .ttl_ = service::message::worker_metrics::kSnapshotTtl };
        (void)co_await snapshots.upsert(snapshot, expiration);
        snapshotRevision_ = revision;
        snapshotOldestAtMs_ = oldestOutboxAtMs_;
    }

    ruvia::task<void> retireDiagnostics(ruvia::web_worker_context& context) {
        const auto& identity = context.worker_state<std::optional<service::common::WorkerIdentity>>().value();
        const auto id = service::message::worker_metrics::snapshotId(identity.index, identity.instanceId);
        auto snapshots = ruvia::redis(context).repository<WorkerSnapshotEntity>();
        (void)co_await snapshots.delete_by_id(id);
        snapshotRevision_.reset();
    }

    [[nodiscard]] std::optional<Clock::time_point> nextAgeAlert() const {
        if (oldestOutboxAtMs_ == 0 || policy_.oldestAgeAlertMs <= 0 || ageAlertActive_) {
            return std::nullopt;
        }
        const auto delay = oldestOutboxAtMs_ + policy_.oldestAgeAlertMs - service::message::utcNowMilliseconds();
        return Clock::now() + std::chrono::milliseconds(std::max<std::int64_t>(0, delay));
    }

    void updateAgeAlert() {
        const auto age = oldestOutboxAtMs_ == 0 ? 0 : std::max<std::int64_t>(0, service::message::utcNowMilliseconds() - oldestOutboxAtMs_);
        ageAlertActive_ = policy_.oldestAgeAlertMs > 0 && age >= policy_.oldestAgeAlertMs;
        updateAlert("outbox_oldest_age", age, policy_.oldestAgeAlertMs);
    }

    static std::int64_t integer(std::string_view value) {
        std::int64_t result{};
        const auto [end, error] = std::from_chars(value.data(), value.data() + value.size(), result);
        return error == std::errc{} && end == value.data() + value.size() ? result : 0;
    }

    ruvia::task<Clock::time_point> cleanupReceipts(ruvia::web_worker_context& context) {
        auto transaction = co_await ruvia::db(context).begin_transaction();
        if (!co_await transaction.try_advisory_lock(service::message::lock::kOutboxReceiptCleanup)) {
            co_await transaction.commit();
            co_return Clock::now() + std::chrono::milliseconds(100);
        }
        using Receipt = service::messaging::persistence::OutboxConsumerReceiptEntity;
        constexpr auto processedAt = Receipt::column<"processed_at">().name();
        const std::vector<ruvia::pg_named_argument> intervalArgs{
            { "days", (ruvia::db_expr::value(policy_.receiptRetentionDays)).cast(ruvia::db_data_type::integer) }
        };
        auto expiredBuilder = transaction.template repository<Receipt>().delete_builder();
        expiredBuilder.and_where(ruvia::db_expr::column(processedAt) <= ruvia::db_expr::binary(ruvia::pg_expr::clock_timestamp(), ruvia::db_binary_operator::subtract, ruvia::pg_expr::call("make_interval", {}, intervalArgs)));
        (void)co_await expiredBuilder.execute();
        const std::vector<ruvia::pg_named_argument> retentionArgs{
            { "days", (ruvia::db_expr::value(policy_.receiptRetentionDays)).cast(ruvia::db_data_type::integer) }
        };
        const auto deadline = ruvia::db_expr::binary(ruvia::db_expr::aggregate("min", { ruvia::db_expr::column(processedAt) }), ruvia::db_binary_operator::add, ruvia::pg_expr::call("make_interval", {}, retentionArgs));
        const auto delay = ruvia::db_expr::binary((ruvia::db_expr::binary(deadline, ruvia::db_binary_operator::subtract, ruvia::pg_expr::clock_timestamp())).extract(ruvia::db_date_part::epoch), ruvia::db_binary_operator::multiply, ruvia::db_expr::value(1000));
        auto nextBuilder = transaction.template repository<Receipt>().query_builder();
        nextBuilder.select({ { "value0", ((ruvia::db_expr::call("ceil", { delay })).cast(ruvia::db_data_type::big_int)).cast(ruvia::db_data_type::text) } });
        const auto rows = co_await nextBuilder.get_raw_many();
        co_await transaction.commit();
        // New receipts cannot expire before now + retention. This is a bound
        // derived from their lifetime, not a fixed-period cleanup scan.
        const auto lifetime = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::hours(24 * policy_.receiptRetentionDays));
        const auto wait = rows.empty() || !rows.front()[0].value()
            ? lifetime
            : std::chrono::milliseconds(std::clamp<std::int64_t>(integer(*rows.front()[0].value()), 1, lifetime.count()));
        co_return Clock::now() + wait;
    }

    void updateAlert(std::string name, std::int64_t value, std::int64_t threshold) {
        const bool active = threshold > 0 && value >= threshold;
        const auto detail = "value=" + std::to_string(value) +
            ", threshold=" + std::to_string(threshold);
        if (observability_.setAlertState(name, active, detail)) {
            LOG_WARN << "operational alert " << (active ? "active" : "cleared")
                     << ": " << name << " (" << detail << ")";
        }
    }

    observability::RuntimeDiagnostics& observability_;
    std::size_t collectorWorkerCount_{};
    std::size_t serviceWorkerCount_{};
    Policy policy_;
    std::optional<std::uint64_t> snapshotRevision_;
    std::int64_t snapshotOldestAtMs_ = 0;
    std::int64_t oldestOutboxAtMs_ = 0;
    bool ageAlertActive_ = false;
};

} // namespace service::messaging::outbox
