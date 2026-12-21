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
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/model_scalars.h>
#include <ruvia/redis_executor.h>
#include <ruvia/redis_repository.h>
#include <ruvia/stop_token.h>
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
#include "service/utils/uuid.h"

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
    std::size_t serviceWorkerCount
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
        service::messaging::stream::kAddStreamScript,
        "publish config change",
        catalogEnd + static_cast<std::size_t>(accessSessionChange),
        [&](auto& pipeline, std::string_view sha, std::size_t index) {
            const auto queue = [&](std::string_view stream) {
                service::messaging::stream::encodeAdd(scope, stream, fields, 10000, [&](const auto& keys, const auto& args) {
                    pipeline.eval_sha(sha, keys, args);
                });
            };
            if (index < catalogStart) {
                queue(service::message::configuration::runtimeChangesStream());
            } else if (index < catalogEnd) {
                const auto worker = index - catalogStart;
                queue(service::message::access::stream::catalogChanges(worker));
            } else {
                queue(service::message::access::stream::sessionChanges());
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

    enum class Lane : std::int32_t { Business,
                                     Refresh,
                                     Vpn };
    using Outbox = persistence::OutboxEventEntity;

    ruvia::task<std::optional<Clock::time_point>> nextAvailable(ruvia::web_worker_context& context, Lane lane) {
        const auto delayMs = ruvia::pg_expr::extract(ruvia::pg_date_part::epoch, (ruvia::db_expr::min)(Outbox::column<"available_at">().to_expr()) - ruvia::pg_expr::clock_timestamp()) * 1000;
        auto availableBuilder = ruvia::db(context).repository<Outbox>().query_builder();
        availableBuilder.select(ruvia::db_expr::call("ceil", { delayMs }).cast(ruvia::db_data_type::big_int), "delay")
            .where(Outbox::column<"lane">() == static_cast<std::int32_t>(lane))
            .and_where(Outbox::column<"published_at">().is_null())
            .and_where(Outbox::column<"dead_lettered_at">().is_null());
        const auto next = co_await availableBuilder.get_scalar<std::int64_t>();
        if (!next) {
            co_return std::nullopt;
        }
        const auto delay = std::chrono::milliseconds(std::max<std::int64_t>(25, *next));
        co_return ruvia::deadline_after(delay);
    }

    // 查询组合放在普通函数中，协程只负责等待执行：MSVC 14.5x 对含大量临时表达式的协程
    // 无法完成对称转移所需的尾调用（C4737）。
    static auto pendingOutboxQuery(ruvia::db_transaction& transaction, Lane lane) {
        const auto occurredAtMs = ruvia::db_expr::call("floor", { ruvia::pg_expr::extract(ruvia::pg_date_part::epoch, (ruvia::db_expr::column(service::messaging::persistence::OutboxEventEntity::column<"occurred_at">().name()))) * 1000 });
        auto pendingBuilder = transaction.template repository<service::messaging::persistence::OutboxEventEntity>().query_builder();
        pendingBuilder.select({ { "id", Outbox::column<"id">().to_expr().cast(ruvia::db_data_type::text) } })
            .add_select({ Outbox::column<"event_type">().select() })
            .add_select({ Outbox::column<"aggregate_type">().select() })
            .add_select({ Outbox::column<"aggregate_id">().select() })
            .add_select({ Outbox::column<"action">().select() })
            .add_select({ Outbox::column<"schema_version">().select() })
            .add_select({ { "occurred_at_ms", occurredAtMs.cast(ruvia::db_data_type::big_int) } })
            .add_select({ { "device_code", ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get_text(Outbox::column<"payload">().to_expr(), "device_code"), ruvia::db_expr::value("") }) } })
            .add_select({ { "data", ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get(Outbox::column<"payload">().to_expr(), "data"), ruvia::db_expr::value("{}").cast(ruvia::db_data_type::jsonb) }).cast(ruvia::db_data_type::text) } })
            .and_where(Outbox::column<"lane">() == static_cast<std::int32_t>(lane))
            .and_where(Outbox::column<"published_at">().is_null())
            .and_where(Outbox::column<"dead_lettered_at">().is_null())
            .and_where(Outbox::column<"available_at">().to_expr() <= ruvia::db_expr::now())
            .add_order_by(Outbox::column<"available_at">().asc())
            .add_order_by(Outbox::column<"occurred_at">().asc())
            .add_order_by(Outbox::column<"id">().asc())
            .lock({ .mode_ = ruvia::db_row_lock::update, .skip_locked_ = true })
            .limit(lane == Lane::Vpn ? 1 : 100);
        return pendingBuilder;
    }

    static auto ownsClaim(std::string_view claimId) {
        return (Outbox::column<"claim_id">() == claimId) && Outbox::column<"published_at">().is_null() &&
            Outbox::column<"dead_lettered_at">().is_null() && Outbox::column<"available_at">().to_expr() > ruvia::pg_expr::clock_timestamp();
    }

    template <typename Transaction>
    static auto retryOutboxUpdate(Transaction& transaction, std::string_view eventId, std::string_view publishError) {
        const auto attempts = Outbox::column<"attempts">();
        const auto seconds = ruvia::db_expr::least({ ruvia::db_expr::value(300), (ruvia::db_expr::call("int8shl", { (ruvia::db_expr::value(1)).cast(ruvia::db_data_type::big_int), ruvia::db_expr::least({ attempts.to_expr(), ruvia::db_expr::value(8) }) })).cast(ruvia::db_data_type::integer) });
        const std::vector<ruvia::pg_named_argument> intervalArgs{ { "secs", seconds } };
        auto retryBuilder = transaction.template repository<Outbox>().update_builder();
        retryBuilder.set(Outbox::column<"claim_id">().set_null()).set(attempts.increment(1)).set(Outbox::column<"last_error">().set(publishError)).set(Outbox::column<"available_at">().set(ruvia::db_expr::now() + ruvia::pg_expr::call("make_interval", {}, intervalArgs))).set(Outbox::column<"dead_lettered_at">().set(ruvia::db_expr::case_when({ { attempts.to_expr() + 1 >= 20, ruvia::db_expr::now() } }, ruvia::db_expr::column(Outbox::column<"dead_lettered_at">().name())))).and_where(ruvia::db_expr::column(Outbox::column<"id">().name()) == (ruvia::db_expr::value(eventId)).cast(ruvia::db_data_type::uuid));
        return retryBuilder;
    }

    ruvia::task<void> publishEvent(ruvia::web_worker_context& context, const persistence::PendingEvent& row) const {
        const auto& identity = context.worker_state<std::optional<service::common::WorkerIdentity>>().value();
        const auto& eventId = row.get<"id">();
        const auto& eventType = row.get<"event_type">();
        const auto& aggregate = row.get<"aggregate_type">();
        if (aggregate == message::vpn::kOutboxAggregate && eventType == message::vpn::kEdgeCapabilityOperation) {
            const auto parsed = ruvia::parse_json<message::vpn::EdgeCapability>(row.get<"data">());
            if (!parsed.has_value()) {
                throw std::invalid_argument("invalid edge capability request");
            }
            const auto& vpn = service::common::requirePort<service::common::VpnControlPort>(context, "VPN control port is not registered");
            co_await vpn.notifyEdgeCapability(context, parsed.value());
            co_return;
        }
        if (aggregate == message::vpn::kOutboxAggregate && eventType == message::vpn::kEdgeConfigResultOperation) {
            const auto parsed = ruvia::parse_json<message::vpn::EdgeConfigResult>(row.get<"data">());
            if (!parsed.has_value()) {
                throw std::invalid_argument("invalid edge configuration result");
            }
            const auto& vpn = service::common::requirePort<service::common::VpnControlPort>(context, "VPN control port is not registered");
            co_await vpn.notifyEdgeConfigResult(context, parsed.value());
            co_return;
        }
        const auto& aggregateId = row.get<"aggregate_id">();
        const auto schemaVersion = row.get<"schema_version">();
        const auto occurredAtMs = row.get<"occurred_at_ms">();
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
                co_await service::messaging::stream::publishWake(ruvia::redis(context), identity.channels, service::message::wake::kEdgeIoDeadline);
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
                [&context](const auto& keys, const auto& args) {
                    return ruvia::redis(context).eval_script(service::access::persistence::publishEventScript(), keys, args);
                }
            );
            if (!reply.is_null() && !reply.is_string()) {
                service::utils::redis::throwValue("publish open-access event", reply);
            }
            co_await service::messaging::stream::publishWake(ruvia::redis(context), identity.channels, service::message::wake::kCommandDispatch);
        } else {
            const auto version = std::to_string(schemaVersion);
            const auto timestamp = std::to_string(occurredAtMs);
            co_await publishConfigEnvelope(ruvia::redis(context), identity.channels, eventId, eventType, aggregate, aggregateId, row.get<"action">(), version, timestamp, serviceWorkerCount_);
        }
    }

    ruvia::task<bool> dispatch(ruvia::web_worker_context& context, Lane lane, ruvia::stop_token stop) {
        auto database = ruvia::db(context);
        const auto claimId = service::utils::nextUuid(context.worker_state<service::common::UuidV7State>());
        const auto claimStart = Clock::now();
        const auto lease = std::chrono::seconds(60);
        const auto rows = co_await database.in_transaction([lane, &claimId, lease](ruvia::db_transaction& transaction) -> ruvia::task<ruvia::entity_rows<persistence::PendingEvent>> {
            auto pending = pendingOutboxQuery(transaction, lane);
            auto batch = co_await pending.get_many<persistence::PendingEvent>();
            if (!batch.empty()) {
                std::vector<std::string_view> ids;
                ids.reserve(batch.size());
                for (const auto& row : batch) {
                    ids.push_back(row.get<"id">());
                }
                const std::array<ruvia::pg_named_argument, 1> interval{ { { "secs", ruvia::db_expr::value(lease.count()) } } };
                auto claim = transaction.repository<Outbox>().update_builder();
                claim.set(Outbox::column<"claim_id">().set(ruvia::db_expr::value(claimId).cast(ruvia::db_data_type::uuid)))
                    .set(Outbox::column<"available_at">().set(ruvia::pg_expr::clock_timestamp() + ruvia::pg_expr::call("make_interval", {}, interval)))
                    .where(Outbox::column<"id">().in(ids));
                (void)co_await claim.execute();
            }
            co_return batch;
        });
        if (rows.empty()) {
            co_return false;
        }
        // A failed delivery does not roll back a successful neighbour. A crashed
        // worker leaves the original event ids eligible at the lease deadline.
        std::vector<std::string_view> published;
        published.reserve(rows.size());
        for (const auto& row : rows) {
            if (stop.stop_requested() || Clock::now() >= claimStart + lease) {
                break;
            }
            std::optional<std::string> failure;
            try {
                co_await publishEvent(context, row);
            } catch (const std::exception& error) {
                failure.emplace(error.what());
            }
            if (failure) {
                auto retry = retryOutboxUpdate(database, row.get<"id">(), *failure);
                retry.and_where(ownsClaim(claimId));
                if ((co_await retry.execute()).affected_rows()) {
                    observability_.incrementCounter("iot_engine_outbox_publish_retries_total");
                }
            } else {
                published.push_back(row.get<"id">());
            }
        }
        if (!published.empty()) {
            auto ack = database.repository<Outbox>().update_builder();
            ack.set(Outbox::column<"published_at">().set_now())
                .set(Outbox::column<"claim_id">().set_null())
                .set(Outbox::column<"attempts">().increment(1))
                .set(Outbox::column<"last_error">().set_null())
                .where(Outbox::column<"id">().in(published))
                .and_where(ownsClaim(claimId));
            const auto count = (co_await ack.execute()).affected_rows();
            observability_.incrementCounter("iot_engine_outbox_published_total", count);
            observability_.setGauge("iot_engine_outbox_last_batch_size", static_cast<std::int64_t>(count));
        }
        co_return true;
    }

    ruvia::task<void> collectMetrics(ruvia::web_worker_context& context) {
        const auto& identity = context.worker_state<std::optional<service::common::WorkerIdentity>>().value();
        using Count = persistence::OutboxCountEntity;
        using Type = ruvia::db_data_type;
        ruvia::db_query oldest;
        oldest.select((ruvia::db_expr::min)(Outbox::column<"occurred_at">().to_expr())).from(Outbox::table_name()).where(Outbox::column<"published_at">().is_null()).and_where(Outbox::column<"dead_lettered_at">().is_null());
        const auto epoch = ruvia::pg_expr::extract(ruvia::pg_date_part::epoch, ruvia::db_expr::subquery(oldest)) * 1000;
        auto metricsBuilder = ruvia::db(context).repository<Count>().query_builder();
        metricsBuilder.select({ { "pending", ruvia::db_expr::sum(Count::column<"pending">().to_expr()).cast(Type::big_int) }, { "dead_lettered", ruvia::db_expr::sum(Count::column<"dead">().to_expr()).cast(Type::big_int) }, { "oldest_at_ms", ruvia::db_expr::coalesce({ epoch, ruvia::db_expr::value(0) }).cast(Type::big_int) } });
        const auto rows = co_await metricsBuilder.get_many<persistence::OutboxMetrics>();
        {
            const auto& metrics = rows.front();
            const auto pending = metrics.get<"pending">();
            const auto deadLettered = metrics.get<"dead_lettered">();
            oldestOutboxAtMs_ = metrics.get<"oldest_at_ms">();
            const auto oldestAge = oldestOutboxAtMs_ == 0 ? 0 : (std::max)(std::int64_t{ 0 }, service::message::utcNowMilliseconds() - oldestOutboxAtMs_);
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
            auto prune = transaction.repository<persistence::OutboxEventEntity>().query_builder();
            prune.from_nothing().select(ruvia::db_expr::call("prune_outbox", { ruvia::db_expr::value(static_cast<std::int32_t>(policy_.receiptRetentionDays)) }), "delay");
            const auto delay = co_await prune.get_scalar<std::int64_t>();
            co_return std::chrono::milliseconds(delay.value());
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
