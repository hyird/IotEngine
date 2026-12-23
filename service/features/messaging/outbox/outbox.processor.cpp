#include "service/features/messaging/outbox/outbox.processor.h"

#include <algorithm>
#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/context.h>
#include <ruvia/db_executor.h>
#include <ruvia/db_installer.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_pg_repository.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/decimal_text.h>
#include <ruvia/model_scalars.h>
#include <ruvia/operation_options.h>
#include <ruvia/redis_executor.h>
#include <ruvia/redis_repository.h>
#include <ruvia/stop_token.h>
#include <ruvia/timeout_duration.h>
#include <ruvia/web_worker.h>

#include "service/common/access/access.message.h"
#include "service/common/configuration/configuration.message.h"
#include "service/common/database/advisory_lock.h"
#include "service/common/edge/snapshot.port.h"
#include "service/common/live/live.message.h"
#include "service/common/messaging/envelope.h"
#include "service/common/messaging/redis_scope.h"
#include "service/common/messaging/stream.h"
#include "service/common/observability/observability.message.h"
#include "service/common/packet_log/packet_log.message.h"
#include "service/common/types/uuid.h"
#include "service/common/vpn/vpn.message.h"
#include "service/common/vpn/vpn.port.h"
#include "service/common/worker/identity.h"
#include "service/features/alert/alert.processor.h"
#include "service/features/live/live.processor.h"
#include "service/features/messaging/messaging.config.h"
#include "service/features/messaging/messaging.entity.h"
#include "service/features/messaging/messaging.transport.h"
#include "service/features/observability/runtime_diagnostics.h"
#include "service/features/packet_log/expiry/expiry.processor.h"
#include "service/infra/logging/log.h"
#include "service/infra/redis/commands.h"
#include "service/infra/redis/streams.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/modules/system/outbox/outbox.tables.entity.h"

namespace service::messaging::outbox {
namespace {
using Outbox = service::system::entities::OutboxEventEntity;
constexpr std::array<std::string_view, 3> kReportAggregates{ "telemetry", "command", "alert" };
constexpr auto kReportLease = std::chrono::seconds(5);
constexpr auto kClaimLease = std::chrono::seconds(60);

ruvia::task<void> publishConfigEnvelope(
    ruvia::redis_executor redis,
    const service::message::RedisChannelScope& scope,
    std::string_view eventId,
    std::string_view eventType,
    std::string_view aggregate,
    std::string_view aggregateId,
    std::string_view action,
    std::string_view schemaVersion,
    std::string_view occurredAtMs
) {
    const bool runtimeChange = aggregate == "link" || aggregate == "device" || aggregate == "protocol";
    const bool accessSessionChange = aggregate == "access_key" || aggregate == "device";
    const bool targetChange = accessSessionChange || aggregate == "webhook" || aggregate == "mqtt";
    const service::message::StreamField fields[]{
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
    std::vector<std::string> streams;
    if (runtimeChange) {
        streams.push_back(service::message::configuration::runtimeChangesStream());
    }
    if (accessSessionChange) {
        streams.push_back(service::message::access::stream::sessionChanges());
    }
    (void)co_await service::infra::redis::evalShaPipeline(
        redis,
        service::messaging::stream::kAddStreamScript,
        "publish config change",
        streams.size(),
        [&](auto& pipeline, std::string_view sha, std::size_t index) {
            service::messaging::stream::encodeAdd(scope, streams[index], fields, 10000, [&](const auto& keys, const auto& args) {
                pipeline.eval_sha(sha, keys, args);
            });
        }
    );
    if (targetChange) {
        co_await service::live::publish(redis, scope, service::message::live::topic::kDeliveryTarget);
    }
}

// 查询组合放在普通函数中，协程只负责等待执行：MSVC 14.5x 对含大量临时表达式的协程
// 无法完成对称转移所需的尾调用（C4737）。
auto claimOutboxQuery(ruvia::db_executor& database, bool vpn, int limit, std::string_view claimId) {
    using Type = ruvia::db_data_type;
    const auto events = database.repository<Outbox>();
    auto pendingBuilder = events.query_builder();
    pendingBuilder.select({ Outbox::column<"id">().select(), Outbox::column<"available_at">().select() })
        .and_where(Outbox::column<"vpn">() == vpn)
        .and_where(Outbox::column<"published_at">().is_null())
        .and_where(Outbox::column<"dead_lettered_at">().is_null())
        .and_where(Outbox::column<"available_at">().to_expr() <= ruvia::db_expr::now())
        .add_order_by(Outbox::column<"available_at">().asc())
        .add_order_by(Outbox::column<"occurred_at">().asc())
        .add_order_by(Outbox::column<"id">().asc())
        .lock({ .mode_ = ruvia::db_row_lock::update, .skip_locked_ = true })
        .limit(limit);
    // UPDATE RETURNING 不保证顺序，且 available_at 已被改为租约到期时间。
    // 只锁定候选键，返回认领前的截止时间，最终按原顺序投递。
    // 只有按事件 ID 原子去重的开放接入通知可快速重投，不缩短其他业务动作的执行窗口。
    const auto report = Outbox::column<"aggregate_type">("event").in(kReportAggregates);
    const auto seconds = ruvia::db_expr::case_when({ { report, ruvia::db_expr::value(kReportLease.count()).cast(Type::integer) } }, ruvia::db_expr::value(kClaimLease.count()));
    const std::array<ruvia::pg_named_argument, 1> interval{ { { "secs", seconds } } };
    auto claim = events.update_builder("event");
    claim.set(Outbox::column<"claim_id">().set(ruvia::db_expr::value(claimId).cast(Type::uuid)))
        .set(Outbox::column<"available_at">().set(ruvia::pg_expr::clock_timestamp() + ruvia::pg_expr::call("make_interval", {}, interval)));
    ruvia::pg_write_query_builder(claim).update_from_cte("pending").builder().where(Outbox::column<"id">("event") == Outbox::column<"id">("pending")).returning({
        Outbox::column<"id">("event").select(),
        Outbox::column<"event_type">("event").select(),
        Outbox::column<"aggregate_type">("event").select(),
        Outbox::column<"aggregate_id">("event").select(),
        Outbox::column<"action">("event").select(),
        Outbox::column<"schema_version">("event").select(),
        Outbox::column<"occurred_at">("event").select(),
        Outbox::column<"payload">("event").select(),
        Outbox::column<"available_at">("pending").select(),
    });
    auto result = events.query_builder("claimed");
    const auto occurredAtMs = ruvia::pg_expr::extract(ruvia::pg_date_part::epoch, Outbox::column<"occurred_at">("claimed").to_expr()) * 1000;
    const auto payload = Outbox::column<"payload">("claimed").to_expr();
    result.with("pending", pendingBuilder).with("claimed", claim).from_cte("claimed").select({
                                                                                                 { "id", Outbox::column<"id">("claimed").to_expr().cast(Type::text) },
                                                                                                 Outbox::column<"event_type">("claimed").select(),
                                                                                                 Outbox::column<"aggregate_type">("claimed").select(),
                                                                                                 Outbox::column<"aggregate_id">("claimed").select(),
                                                                                                 Outbox::column<"action">("claimed").select(),
                                                                                                 Outbox::column<"schema_version">("claimed").select(),
                                                                                                 { "occurred_at_ms", ruvia::db_expr::call("floor", { occurredAtMs }).cast(Type::big_int) },
                                                                                                 { "device_code", ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get_text(payload, "device_code"), ruvia::db_expr::value("") }) },
                                                                                                 { "data", ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get(payload, "data"), ruvia::pg_expr::jsonb_build_object({}) }).cast(Type::text) },
                                                                                             })
        .order_by(Outbox::column<"available_at">("claimed").asc())
        .add_order_by(Outbox::column<"occurred_at">("claimed").asc())
        .add_order_by(Outbox::column<"id">("claimed").asc());
    return result;
}

auto ownsClaim(std::string_view claimId) {
    return (Outbox::column<"claim_id">() == claimId) && Outbox::column<"published_at">().is_null() &&
        Outbox::column<"dead_lettered_at">().is_null() && Outbox::column<"available_at">().to_expr() > ruvia::pg_expr::clock_timestamp();
}

auto retryOutboxUpdate(ruvia::db_executor& transaction, std::string_view eventId, std::string_view publishError) {
    const auto attempts = Outbox::column<"attempts">();
    const auto seconds = ruvia::db_expr::least({ ruvia::db_expr::value(300), (ruvia::db_expr::call("int8shl", { (ruvia::db_expr::value(1)).cast(ruvia::db_data_type::big_int), ruvia::db_expr::least({ attempts.to_expr(), ruvia::db_expr::value(8) }) })).cast(ruvia::db_data_type::integer) });
    const std::vector<ruvia::pg_named_argument> intervalArgs{ { "secs", seconds } };
    auto retryBuilder = transaction.template repository<Outbox>().update_builder();
    retryBuilder.set(Outbox::column<"claim_id">().set_null()).set(attempts.increment(1)).set(Outbox::column<"last_error">().set(publishError)).set(Outbox::column<"available_at">().set(ruvia::db_expr::now() + ruvia::pg_expr::call("make_interval", {}, intervalArgs))).set(Outbox::column<"dead_lettered_at">().set(ruvia::db_expr::case_when({ { attempts.to_expr() + 1 >= 20, ruvia::db_expr::now() } }, ruvia::db_expr::column(Outbox::column<"dead_lettered_at">().name())))).and_where(ruvia::db_expr::column(Outbox::column<"id">().name()) == (ruvia::db_expr::value(eventId)).cast(ruvia::db_data_type::uuid));
    return retryBuilder;
}

// 待投递和死信各有部分索引，队列通常只有几行，直接计数即可。
auto outboxMetricsQuery(ruvia::db_executor database) {
    using Expr = ruvia::db_expr;
    using Type = ruvia::db_data_type;
    const auto count = [](const ruvia::db_predicate& filter) {
        ruvia::db_query rows;
        rows.select(Expr::count()).from(Outbox::table_name()).where(filter);
        return Expr::subquery(rows);
    };
    const auto pending = Outbox::column<"published_at">().is_null() && Outbox::column<"dead_lettered_at">().is_null();
    ruvia::db_query oldest;
    oldest.select((Expr::min)(Outbox::column<"occurred_at">().to_expr())).from(Outbox::table_name()).where(pending && Outbox::column<"event_type">() != message::packet_log::kExpireEvent);
    const auto epoch = ruvia::pg_expr::extract(ruvia::pg_date_part::epoch, Expr::subquery(oldest)) * 1000;
    auto query = database.repository<Outbox>().query_builder();
    query.from_nothing().select({ { "pending", count(pending) }, { "dead_lettered", count(Outbox::column<"dead_lettered_at">().is_not_null()) }, { "oldest_at_ms", Expr::coalesce({ epoch, Expr::value(0) }).cast(Type::big_int) } });
    return query;
}

// 入队和幂等标记由同一 Lua 完成。流满时不消费重试次数，原事件留在 Outbox。
ruvia::task<std::vector<ruvia::redis_value>> publishReports(ruvia::web_worker_context& context, const std::vector<const persistence::PendingEvent*>& reports) {
    const auto& scope = context.worker_state<std::optional<common::WorkerIdentity>>().value().channels;
    const auto redis = ruvia::redis(context);
    co_return co_await infra::redis::evalShaPipeline(redis, stream::publishEventScript(), "publish open-access events", reports.size(), [&](auto& pipeline, std::string_view script, std::size_t index) {
        const auto& row = *reports[index];
        message::access::stream::encodeEventPublication(scope, row.get<"id">(), row.get<"event_type">(), row.get<"aggregate_id">(), row.get<"device_code">(), row.get<"occurred_at_ms">(), row.get<"data">(), [&](const auto& keys, const auto& args) {
            pipeline.eval_sha(script, keys, args);
        });
    });
}

ruvia::task<void> publishEvent(ruvia::web_worker_context& context, const persistence::PendingEvent& row, std::string_view claimId) {
    const auto& identity = context.worker_state<std::optional<service::common::WorkerIdentity>>().value();
    const auto& eventId = row.get<"id">();
    const auto& eventType = row.get<"event_type">();
    const auto& aggregate = row.get<"aggregate_type">();
    if (eventType == message::packet_log::kExpireEvent) {
        co_await packet_log::expireDebug(context, eventId, claimId, aggregate, row.get<"aggregate_id">());
        co_return;
    }
    if (eventType == common::kEdgeSnapshotEvent && aggregate == "edge_node") {
        (void)co_await common::queueEdgeSnapshot(context, eventId);
        co_return;
    }
    if (eventType == message::live::kAuthRevoked) {
        const auto& target = row.get<"aggregate_id">();
        if (!ruvia::uuid::try_parse(target)) {
            throw std::invalid_argument("invalid revocation target");
        }
        const auto channel = message::live::authRevokeChannel(identity.channels);
        const auto payload = message::live::encodeAuthRevoke(aggregate, target);
        if (!(co_await ruvia::redis(context).publish(channel, payload))) {
            throw std::runtime_error("no active revocation subscriber");
        }
        co_return;
    }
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
    const auto version = std::to_string(schemaVersion);
    const auto timestamp = std::to_string(occurredAtMs);
    co_await publishConfigEnvelope(ruvia::redis(context), identity.channels, eventId, eventType, aggregate, aggregateId, row.get<"action">(), version, timestamp);
}

} // namespace

ruvia::task<std::optional<std::chrono::steady_clock::time_point>> OutboxProcessor::nextAvailable(ruvia::web_worker_context& context, Lane lane) {
    const auto delayMs = ruvia::pg_expr::extract(ruvia::pg_date_part::epoch, (ruvia::db_expr::min)(Outbox::column<"available_at">().to_expr()) - ruvia::pg_expr::clock_timestamp()) * 1000;
    auto availableBuilder = ruvia::db(context).repository<Outbox>().query_builder();
    availableBuilder.select(ruvia::db_expr::call("ceil", { delayMs }).cast(ruvia::db_data_type::big_int), "delay")
        .where(Outbox::column<"vpn">() == (lane == Lane::Vpn))
        .and_where(Outbox::column<"published_at">().is_null())
        .and_where(Outbox::column<"dead_lettered_at">().is_null());
    const auto next = co_await availableBuilder.get_scalar<std::int64_t>();
    if (!next) {
        co_return std::nullopt;
    }
    const auto delay = std::chrono::milliseconds(std::max<std::int64_t>(25, *next));
    co_return ruvia::deadline_after(delay);
}

ruvia::task<bool> OutboxProcessor::dispatch(ruvia::web_worker_context& context, Lane lane, ruvia::stop_token stop) {
    auto database = ruvia::db(context);
    const auto claimId = service::infra::nextUuidV7(context.worker_state<service::common::UuidV7State>());
    const ruvia::operation_deadline claimDeadline(kClaimLease);
    const ruvia::operation_deadline reportDeadline(kReportLease);
    auto claim = claimOutboxQuery(database, lane == Lane::Vpn, lane == Lane::Vpn ? 1 : 100, claimId);
    const auto rows = co_await claim.get_many<persistence::PendingEvent>();
    if (rows.empty()) {
        co_return false;
    }
    // A failed delivery does not roll back a successful neighbour. A crashed
    // worker leaves the original event ids eligible at the lease deadline.
    std::vector<std::string_view> published;
    published.reserve(rows.size());
    std::vector<const persistence::PendingEvent*> reports;
    for (const auto& row : rows) {
        if (stop.stop_requested() || claimDeadline.expired()) {
            break;
        }
        const auto& aggregate = row.get<"aggregate_type">();
        if (std::ranges::find(kReportAggregates, aggregate) != kReportAggregates.end()) {
            reports.push_back(&row);
            continue;
        }
        std::optional<std::string> failure;
        try {
            co_await publishEvent(context, row, claimId);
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
    if (!reports.empty() && !stop.stop_requested() && !reportDeadline.expired()) {
        const auto replies = co_await publishReports(context, reports);
        std::vector<std::string_view> blocked;
        bool commands = false;
        for (std::size_t index = 0; index < reports.size(); ++index) {
            const auto& reply = replies.at(index);
            const auto& id = reports[index]->get<"id">();
            if (reply.is_string() || reply.is_null()) {
                published.push_back(id);
            } else if (reply.is_integer() && reply.integer() == 0) {
                blocked.push_back(id);
            } else {
                infra::redis::throwReplyError("publish open-access event", reply);
            }
            commands |= reports[index]->get<"aggregate_type">() == "command";
        }
        if (commands) {
            const auto& identity = context.worker_state<std::optional<common::WorkerIdentity>>().value();
            co_await stream::publishWake(ruvia::redis(context), identity.channels, message::wake::kCommandDispatch);
        }
        if (!blocked.empty()) {
            const std::array<ruvia::pg_named_argument, 1> interval{ { { "secs", ruvia::db_expr::value(1) } } };
            auto defer = database.repository<Outbox>().update_builder();
            defer.set(Outbox::column<"claim_id">().set_null())
                .set(Outbox::column<"available_at">().set(ruvia::pg_expr::clock_timestamp() + ruvia::pg_expr::call("make_interval", {}, interval)))
                .where(Outbox::column<"id">().in(blocked))
                .and_where(ownsClaim(claimId));
            (void)co_await defer.execute();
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

ruvia::task<void> OutboxProcessor::refresh(ruvia::web_worker_context& context, const message::live::ChangeSet& changes) {
    const auto& scope = context.worker_state<std::optional<common::WorkerIdentity>>().value().channels;
    const auto redis = ruvia::redis(context);
    for (const auto& [topic, ids] : changes.topics) {
        const auto changed = ids ? std::vector<std::string>(ids->begin(), ids->end()) : std::vector<std::string>{};
        co_await live::publish(redis, scope, topic, changed);
        if (topic == message::live::topic::kEdgeIo) {
            co_await stream::publishWake(redis, scope, message::wake::kEdgeIoDeadline);
        }
    }
}

ruvia::task<void> OutboxProcessor::collectMetrics(ruvia::web_worker_context& context) {
    const auto& identity = context.worker_state<std::optional<service::common::WorkerIdentity>>().value();
    const auto metricsBuilder = outboxMetricsQuery(ruvia::db(context));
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
    observability_.setGauge("iot_engine_outbox_retention_days", policy_.retentionDays);

    struct StreamMetricSpec final {
        std::string suffix;
        std::string stream;
        std::string_view group;
    };

    std::vector<StreamMetricSpec> streams;
    streams.reserve(3 + collectorWorkerCount_);
    streams.push_back({ "runtime_config", service::message::configuration::runtimeChangesStream(), "iot-engine:runtime-reconciler" });
    streams.push_back({ "access_session", service::message::access::stream::sessionChanges(), "iot-engine:open-webhook" });
    streams.push_back({ "command_result", message::commandResultStream(), "iot-engine:command-result" });
    for (std::size_t index = 0; index < collectorWorkerCount_; ++index) {
        streams.push_back({ "dead_letter_" + std::to_string(index), message::deadLetterStream(index, identity.instanceId), {} });
    }
    // Dynamic XLEN/XPENDING slots have different reply shapes. A missing
    // group must not suppress the other streams' metrics.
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
        if (replyIndex < replies.size() && replies[replyIndex].is_integer()) {
            observability_.setGauge("iot_engine_stream_" + spec.suffix + "_entries", replies[replyIndex].integer());
        }
        ++replyIndex;
        if (!spec.group.empty()) {
            if (replyIndex < replies.size()) {
                const auto& pending = replies[replyIndex];
                if (pending.is_array() && !pending.array().empty() && pending.array().front().is_integer()) {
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
ruvia::task<void> OutboxProcessor::publishDiagnostics(ruvia::web_worker_context& context) {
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

ruvia::task<void> OutboxProcessor::retireDiagnostics(ruvia::web_worker_context& context) {
    const auto& identity = context.worker_state<std::optional<service::common::WorkerIdentity>>().value();
    const auto id = service::message::worker_metrics::snapshotId(identity.index, identity.instanceId);
    auto snapshots = ruvia::redis(context).repository<WorkerSnapshotEntity>();
    (void)co_await snapshots.delete_by_id(id);
    snapshotRevision_.reset();
}

std::optional<std::chrono::steady_clock::time_point> OutboxProcessor::nextAgeAlert() const {
    if (oldestOutboxAtMs_ == 0 || policy_.oldestAgeAlertMs <= 0 || ageAlertActive_) {
        return std::nullopt;
    }
    const auto delay = oldestOutboxAtMs_ + policy_.oldestAgeAlertMs - service::message::utcNowMilliseconds();
    return ruvia::deadline_after(std::chrono::milliseconds(delay));
}

void OutboxProcessor::updateAgeAlert() {
    const auto age = oldestOutboxAtMs_ == 0 ? 0 : std::max<std::int64_t>(0, service::message::utcNowMilliseconds() - oldestOutboxAtMs_);
    ageAlertActive_ = policy_.oldestAgeAlertMs > 0 && age >= policy_.oldestAgeAlertMs;
    updateAlert("outbox_oldest_age", age, policy_.oldestAgeAlertMs);
}

ruvia::task<std::optional<OutboxProcessor::Clock::time_point>> OutboxProcessor::checkOffline(ruvia::web_worker_context& context, ruvia::stop_token stop) {
    while (!stop.stop_requested()) {
        const auto deadline = co_await alert::OfflineMonitor::nextDeadline(context);
        if (!deadline) {
            co_return std::nullopt;
        }
        const auto delay = *deadline - message::utcNowMilliseconds();
        if (delay > 0) {
            co_return ruvia::deadline_after(std::chrono::milliseconds(delay));
        }
        co_await alert::OfflineMonitor::evaluateDue(context);
    }
    co_return std::nullopt;
}

ruvia::task<std::chrono::steady_clock::time_point> OutboxProcessor::cleanup(ruvia::web_worker_context& context) {
    const auto wait = co_await ruvia::db(context).in_transaction([this](ruvia::db_transaction& transaction) -> ruvia::task<std::chrono::milliseconds> {
        if (!co_await ruvia::pg_transaction(transaction).try_advisory_lock(service::message::lock::kOutboxCleanup)) {
            co_return std::chrono::milliseconds(100);
        }
        auto prune = transaction.repository<service::system::entities::OutboxEventEntity>().query_builder();
        const auto delayExpression = ruvia::db_expr::call("prune_outbox", { ruvia::db_expr::value(static_cast<std::int32_t>(policy_.retentionDays)) });
        prune.from_nothing().select(delayExpression, "delay");
        const auto delay = co_await prune.get_scalar<std::int64_t>();
        co_return std::chrono::milliseconds(delay.value());
    });
    co_return ruvia::deadline_after(wait);
}

void OutboxProcessor::updateAlert(std::string name, std::int64_t value, std::int64_t threshold) {
    const bool active = threshold > 0 && value >= threshold;
    const auto detail = "value=" + std::to_string(value) +
        ", threshold=" + std::to_string(threshold);
    if (observability_.setAlertState(name, active, detail)) {
        LOG_WARN << "operational alert " << (active ? "active" : "cleared")
                 << ": " << name << " (" << detail << ")";
    }
}

} // namespace service::messaging::outbox
