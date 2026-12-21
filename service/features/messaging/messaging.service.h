#pragma once
#include <algorithm>
#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <optional>
#include <set>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/context.h>
#include <ruvia/db_executor.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/model_scalars.h>
#include <ruvia/redis_executor.h>
#include <ruvia/redis_repository.h>
#include <ruvia/timeout_duration.h>
#include <ruvia/web_worker.h>

#include "service/common/advisory_lock.h"
#include "service/common/feature_ports.h"
#include "service/common/http.h"
#include "service/common/message_access.h"
#include "service/common/message_collector.h"
#include "service/common/message_envelope.h"
#include "service/common/message_live.h"
#include "service/common/message_vpn.h"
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
    // Every Worker owns its catalog. Each destination occupies one stable retry slot.
    const auto catalogStart = static_cast<std::size_t>(runtimeChange);
    const auto catalogEnd = catalogStart + (webhookChange ? serviceWorkerCount : 0);
    (void)co_await service::utils::redis::evalShaPipeline(
        redis,
        service::messaging::stream::kAddAndWakeScript,
        "publish config change",
        catalogEnd + static_cast<std::size_t>(accessSessionChange),
        [&](auto& pipeline, std::string_view sha, std::size_t index) {
            using service::message::WorkerStreamTask;
            using service::messaging::stream::StreamWake;
            const auto queue = [&](std::string_view stream, StreamWake wake) {
                service::messaging::stream::encodeAddAndWake(scope, stream, fields, 10000, wake, instance, [&](const auto& keys, const auto& args) {
                    pipeline.eval_sha(sha, keys, args);
                });
            };
            if (index < catalogStart) {
                queue(service::message::configuration::runtimeChangesStream(), { std::nullopt, WorkerStreamTask::Reconciler });
            } else if (index < catalogEnd) {
                const auto worker = index - catalogStart;
                queue(service::message::access::stream::catalogChanges(worker), { worker, WorkerStreamTask::Webhook });
            } else {
                queue(service::message::access::stream::sessionChanges(), { std::nullopt, WorkerStreamTask::Webhook });
            }
        }
    );
    if (webhookChange) {
        (void)co_await redis.command("INCR", service::message::access::session::kCatalogRevisionKey);
    }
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

    using Receipt = persistence::OutboxConsumerReceiptEntity;
    auto receipts = ruvia::db(context).repository<Receipt>().query_builder();
    receipts.select({ { "event_id", Receipt::column<"event_id">().to_expr().cast(ruvia::db_data_type::text) } })
        .where(Receipt::column<"consumer_name">() == consumer)
        .and_where(Receipt::column<"event_id">().in(eventIds));
    const auto processed = co_await receipts.get_scalars<std::string>();
    for (const auto& id : processed) {
        result.erase(id);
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
    using Clock = std::chrono::steady_clock;

    OutboxService(observability::RuntimeDiagnostics& diagnostics, std::size_t collectors, std::size_t workers, Policy policy)
        : observability_(diagnostics), collectorWorkerCount_(collectors), serviceWorkerCount_(workers), policy_(policy) {}

    ruvia::task<std::optional<Clock::time_point>> nextAvailable(ruvia::web_worker_context& context) {
        // No periodic empty-queue scan. A timer is armed only for a durable
        // retry, or for eligible rows currently locked by another dispatcher.
        const auto delayMs = ruvia::pg_expr::extract(ruvia::pg_date_part::epoch, ((ruvia::db_expr::min)(ruvia::db_expr::column(service::messaging::persistence::OutboxEventEntity::column<"available_at">().name())) - ruvia::pg_expr::clock_timestamp())) * 1000;
        auto availableBuilder = ruvia::db(context).template repository<service::messaging::persistence::OutboxEventEntity>().query_builder();
        availableBuilder.select({ { "value0", ruvia::db_expr::call("ceil", { delayMs }).cast(ruvia::db_data_type::big_int) } }).and_where(ruvia::db_expr::column(service::messaging::persistence::OutboxEventEntity::column<"published_at">().name()).is_null()).and_where(ruvia::db_expr::column(service::messaging::persistence::OutboxEventEntity::column<"dead_lettered_at">().name()).is_null());
        const auto next = co_await availableBuilder.get_scalar<std::int64_t>();
        if (!next) {
            co_return std::nullopt;
        }
        const auto delay = std::chrono::milliseconds(std::max<std::int64_t>(25, *next));
        co_return ruvia::deadline_after(delay);
    }

    // 查询组合放在普通函数中，协程只负责等待执行：MSVC 14.5x 对含大量临时表达式的协程
    // 无法完成对称转移所需的尾调用（C4737）。
    template <typename Transaction>
    static auto pendingOutboxQuery(Transaction& transaction) {
        const auto occurredAtMs = ruvia::db_expr::call("floor", { ruvia::pg_expr::extract(ruvia::pg_date_part::epoch, (ruvia::db_expr::column(service::messaging::persistence::OutboxEventEntity::column<"occurred_at">().name()))) * 1000 });
        auto pendingBuilder = transaction.template repository<service::messaging::persistence::OutboxEventEntity>().query_builder();
        using Outbox = service::messaging::persistence::OutboxEventEntity;
        pendingBuilder.select({ { "id", Outbox::column<"id">().to_expr().cast(ruvia::db_data_type::text) } })
            .add_select({ Outbox::column<"event_type">().select() })
            .add_select({ Outbox::column<"aggregate_type">().select() })
            .add_select({ Outbox::column<"aggregate_id">().select() })
            .add_select({ Outbox::column<"action">().select() })
            .add_select({ Outbox::column<"schema_version">().select() })
            .add_select({ { "occurred_at_ms", occurredAtMs.cast(ruvia::db_data_type::big_int) } })
            .add_select({ { "device_code", ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get_text(Outbox::column<"payload">().to_expr(), "device_code"), ruvia::db_expr::value("") }) } })
            .add_select({ { "data", ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get(Outbox::column<"payload">().to_expr(), "data"), ruvia::db_expr::value("{}").cast(ruvia::db_data_type::jsonb) }).cast(ruvia::db_data_type::text) } })
            .and_where(Outbox::column<"published_at">().is_null())
            .and_where(Outbox::column<"dead_lettered_at">().is_null())
            .and_where(Outbox::column<"available_at">().to_expr() <= ruvia::db_expr::now())
            .add_order_by(Outbox::column<"occurred_at">().asc())
            .add_order_by(Outbox::column<"id">().asc())
            .lock({ .mode_ = ruvia::db_row_lock::update, .skip_locked_ = true })
            .limit(100);
        return pendingBuilder;
    }

    template <typename Transaction>
    static auto retryOutboxUpdate(Transaction& transaction, std::string_view eventId, std::string_view publishError) {
        using Outbox = service::messaging::persistence::OutboxEventEntity;
        const auto attempts = Outbox::column<"attempts">();
        const auto seconds = ruvia::db_expr::least({ ruvia::db_expr::value(300), (ruvia::db_expr::call("int8shl", { (ruvia::db_expr::value(1)).cast(ruvia::db_data_type::big_int), ruvia::db_expr::least({ attempts.to_expr(), ruvia::db_expr::value(8) }) })).cast(ruvia::db_data_type::integer) });
        const std::vector<ruvia::pg_named_argument> intervalArgs{ { "secs", seconds } };
        auto retryBuilder = transaction.template repository<Outbox>().update_builder();
        retryBuilder.set(attempts.increment(1)).set(Outbox::column<"last_error">().set(publishError)).set(Outbox::column<"available_at">().set(ruvia::db_expr::now() + ruvia::pg_expr::call("make_interval", {}, intervalArgs))).set(Outbox::column<"dead_lettered_at">().set(ruvia::db_expr::case_when({ { attempts.to_expr() + 1 >= 20, ruvia::db_expr::now() } }, ruvia::db_expr::column(Outbox::column<"dead_lettered_at">().name())))).and_where(ruvia::db_expr::column(Outbox::column<"id">().name()) == (ruvia::db_expr::value(eventId)).cast(ruvia::db_data_type::uuid));
        return retryBuilder;
    }

    template <typename Database>
    static ruvia::task<void> markPublished(Database& database, std::span<const std::string_view> publishedIds) {
        if (publishedIds.empty()) {
            co_return;
        }
        using Outbox = persistence::OutboxEventEntity;
        auto update = database.template repository<Outbox>().update_builder();
        update.set(Outbox::column<"published_at">().set_now())
            .set(Outbox::column<"attempts">().increment(1))
            .set(Outbox::column<"last_error">().set_null())
            .and_where(Outbox::column<"id">().in(publishedIds))
            .and_where(Outbox::column<"published_at">().is_null());
        (void)co_await update.execute();
    }

    ruvia::task<bool> dispatch(ruvia::web_worker_context& context) {
        const auto& identity = context.worker_state<std::optional<service::common::WorkerIdentity>>().value();

        struct DispatchResult {
            std::size_t published{};
            bool retry{};
            std::optional<persistence::PendingEvent> vpn{};
        };

        auto database = ruvia::db(context);
        auto result = co_await database.in_transaction([this, &context, &identity](ruvia::db_transaction& transaction) -> ruvia::task<DispatchResult> {
            auto pendingBuilder = pendingOutboxQuery(transaction);
            auto rows = co_await pendingBuilder.get_many<persistence::PendingEvent>();
            if (rows.empty()) {
                co_return DispatchResult{};
            }

            std::vector<std::string_view> publishedIds;
            publishedIds.reserve(rows.size());
            for (auto& row : rows) {
                const auto& eventId = row.get<"id">();
                const auto& eventType = row.get<"event_type">();
                const auto& aggregate = row.get<"aggregate_type">();
                if (aggregate == message::vpn::kRpcComponent && (eventType == message::vpn::kEdgeCapabilityOperation || eventType == message::vpn::kEdgeConfigResultOperation)) {
                    // VPN needs its own transactions. Convert the row lock to a
                    // recoverable lease before invoking the port, one event at a time.
                    using Outbox = persistence::OutboxEventEntity;
                    const std::array<ruvia::pg_named_argument, 1> interval{ { { "secs", ruvia::db_expr::value(60) } } };
                    auto claim = transaction.repository<Outbox>().update_builder();
                    claim.set(Outbox::column<"available_at">().set(ruvia::pg_expr::clock_timestamp() + ruvia::pg_expr::call("make_interval", {}, interval)))
                        .where(Outbox::column<"id">() == eventId);
                    (void)co_await claim.execute();
                    co_await markPublished(transaction, publishedIds);
                    co_return DispatchResult{ .published = publishedIds.size(), .vpn = std::move(row) };
                }
                const auto& aggregateId = row.get<"aggregate_id">();
                const auto schemaVersion = row.get<"schema_version">();
                const auto occurredAtMs = row.get<"occurred_at_ms">();
                std::string publishError;
                try {
                    if (eventType == "query.changed") {
                        // Schema 2 rows carry the changed entity ids; older rows
                        // carried table names and mean the whole topic changed.
                        std::vector<std::string> ids;
                        if (schemaVersion == 2) {
                            for (const auto id : service::message::live::splitIds(aggregateId)) {
                                ids.emplace_back(id);
                            }
                        }
                        co_await service::live::publish(ruvia::redis(context), identity.channels, aggregate, ids);
                        if (aggregate == service::message::live::topic::kEdgeIo) {
                            co_await service::messaging::stream::wakeWorker(ruvia::redis(context), identity.channels, std::nullopt, service::message::WorkerStreamTask::EdgeIoDeadline, identity.instanceId);
                        }
                    } else if (aggregate == "command") {
                        const auto reply = co_await service::message::access::stream::encodeEventPublication(
                            identity.channels,
                            eventId,
                            eventType,
                            aggregateId,
                            row.get<"device_code">(),
                            occurredAtMs,
                            row.get<"data">(),
                            identity.instanceId,
                            [&context](const auto& keys, const auto& args) {
                                return ruvia::redis(context).eval_script(service::access::persistence::publishEventScript(), keys, args);
                            }
                        );
                        if (!reply.is_null() && !reply.is_string()) {
                            service::utils::redis::throwValue("publish open-access event", reply);
                        }
                        co_await service::messaging::stream::wakeWorker(ruvia::redis(context), identity.channels, std::nullopt, service::message::WorkerStreamTask::CommandResult, identity.instanceId);
                    } else {
                        const auto version = std::to_string(schemaVersion);
                        const auto timestamp = std::to_string(occurredAtMs);
                        co_await publishConfigEnvelope(ruvia::redis(context), identity.channels, eventId, eventType, aggregate, aggregateId, row.get<"action">(), version, timestamp, serviceWorkerCount_, identity.instanceId);
                    }
                } catch (const std::exception& error) {
                    publishError = error.what();
                } catch (...) {
                    publishError = "unknown publish failure";
                }
                if (!publishError.empty()) {
                    co_await markPublished(transaction, publishedIds);
                    if (publishError.size() > 2000) {
                        publishError.resize(2000);
                    }
                    auto retryBuilder = retryOutboxUpdate(transaction, eventId, publishError);
                    (void)co_await retryBuilder.execute();
                    co_return DispatchResult{ .retry = true };
                }
                publishedIds.push_back(eventId);
            }
            co_await markPublished(transaction, publishedIds);
            co_return DispatchResult{ .published = rows.size() };
        });
        if (result.vpn) {
            const auto& event = *result.vpn;
            const auto& id = event.get<"id">();
            std::string failure;
            try {
                const auto& vpn = service::common::requirePort<service::common::VpnControlPort>(context, "VPN control port is not registered");
                (void)co_await vpn.notifyFromWorker(context, event.get<"event_type">(), event.get<"data">());
            } catch (const std::exception& error) {
                failure = error.what();
                result.retry = true;
            }
            if (result.retry) {
                auto retry = retryOutboxUpdate(database, id, failure);
                retry.and_where(persistence::OutboxEventEntity::column<"published_at">().is_null());
                (void)co_await retry.execute();
            } else {
                const std::array<std::string_view, 1> ids{ id };
                co_await markPublished(database, ids);
                ++result.published;
            }
        }
        if (result.retry) {
            observability_.incrementCounter("iot_engine_outbox_publish_retries_total");
            co_return true;
        }
        if (result.published == 0) {
            observability_.setGauge("iot_engine_outbox_last_batch_size", 0);
            co_return false;
        }
        observability_.incrementCounter("iot_engine_outbox_published_total", result.published);
        observability_.setGauge("iot_engine_outbox_last_batch_size", static_cast<std::int64_t>(result.published));
        co_return true;
    }

    ruvia::task<void> collectMetrics(ruvia::web_worker_context& context) {
        const auto& identity = context.worker_state<std::optional<service::common::WorkerIdentity>>().value();
        const auto pending = ruvia::db_expr::column(service::messaging::persistence::OutboxEventEntity::column<"dead_lettered_at">().name()).is_null();
        const auto count = ruvia::db_expr::count();
        const auto oldest = ruvia::pg_expr::filter((ruvia::db_expr::min)(ruvia::db_expr::column(service::messaging::persistence::OutboxEventEntity::column<"occurred_at">().name())), pending);
        const auto ageMs = ruvia::db_expr::call("floor", { ruvia::pg_expr::extract(ruvia::pg_date_part::epoch, (ruvia::db_expr::now() - oldest)) * 1000 });
        auto metricsBuilder = ruvia::db(context).template repository<service::messaging::persistence::OutboxEventEntity>().query_builder();
        metricsBuilder.select({ { "pending", ruvia::pg_expr::filter(count, pending) } }).add_select({ { "oldest_age_ms", ruvia::db_expr::coalesce({ ageMs, ruvia::db_expr::value(0) }).cast(ruvia::db_data_type::big_int) } }).add_select({ { "dead_lettered", ruvia::pg_expr::filter(count, ruvia::db_expr::column(service::messaging::persistence::OutboxEventEntity::column<"dead_lettered_at">().name()).is_not_null()) } }).and_where(ruvia::db_expr::column(service::messaging::persistence::OutboxEventEntity::column<"published_at">().name()).is_null());
        metricsBuilder.add_select({ { "oldest_at_ms", ruvia::db_expr::coalesce({ ruvia::pg_expr::extract(ruvia::pg_date_part::epoch, oldest) * 1000, ruvia::db_expr::value(0) }).cast(ruvia::db_data_type::big_int) } });
        const auto rows = co_await metricsBuilder.get_many<persistence::OutboxMetrics>();
        {
            const auto& metrics = rows.front();
            const auto pending = metrics.get<"pending">();
            const auto oldestAge = metrics.get<"oldest_age_ms">();
            const auto deadLettered = metrics.get<"dead_lettered">();
            oldestOutboxAtMs_ = metrics.get<"oldest_at_ms">();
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
        return ruvia::deadline_after(std::chrono::milliseconds(delay));
    }

    void updateAgeAlert() {
        const auto age = oldestOutboxAtMs_ == 0 ? 0 : std::max<std::int64_t>(0, service::message::utcNowMilliseconds() - oldestOutboxAtMs_);
        ageAlertActive_ = policy_.oldestAgeAlertMs > 0 && age >= policy_.oldestAgeAlertMs;
        updateAlert("outbox_oldest_age", age, policy_.oldestAgeAlertMs);
    }

    ruvia::task<Clock::time_point> cleanupReceipts(ruvia::web_worker_context& context) {
        const auto wait = co_await ruvia::db(context).in_transaction([this](ruvia::db_transaction& transaction) -> ruvia::task<std::chrono::milliseconds> {
            if (!co_await ruvia::pg_transaction(transaction).try_advisory_lock(service::message::lock::kOutboxReceiptCleanup)) {
                co_return std::chrono::milliseconds(100);
            }
            using Receipt = service::messaging::persistence::OutboxConsumerReceiptEntity;
            constexpr auto processedAt = Receipt::column<"processed_at">().name();
            const std::vector<ruvia::pg_named_argument> intervalArgs{
                { "days", (ruvia::db_expr::value(policy_.receiptRetentionDays)).cast(ruvia::db_data_type::integer) }
            };
            auto expiredBuilder = transaction.template repository<Receipt>().delete_builder();
            expiredBuilder.and_where(ruvia::db_expr::column(processedAt) <= ruvia::pg_expr::clock_timestamp() - ruvia::pg_expr::call("make_interval", {}, intervalArgs));
            (void)co_await expiredBuilder.execute();
            const auto deadline = (ruvia::db_expr::min)(ruvia::db_expr::column(processedAt)) + ruvia::pg_expr::call("make_interval", {}, intervalArgs);
            const auto delay = ruvia::pg_expr::extract(ruvia::pg_date_part::epoch, (deadline - ruvia::pg_expr::clock_timestamp())) * 1000;
            auto nextBuilder = transaction.template repository<Receipt>().query_builder();
            nextBuilder.select({ { "value0", ruvia::db_expr::call("ceil", { delay }).cast(ruvia::db_data_type::big_int) } });
            const auto next = co_await nextBuilder.get_scalar<std::int64_t>();
            // New receipts cannot expire before now + retention. This is a bound
            // derived from their lifetime, not a fixed-period cleanup scan.
            const auto lifetime = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::hours(24 * policy_.receiptRetentionDays));
            co_return next ? std::chrono::milliseconds(std::clamp<std::int64_t>(*next, 1, lifetime.count())) : lifetime;
        });
        co_return ruvia::deadline_after(wait);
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
