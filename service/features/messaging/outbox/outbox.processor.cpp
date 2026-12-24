#include "service/features/messaging/outbox/outbox.processor.h"

#include <algorithm>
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
#include "service/features/messaging/outbox/outbox.entity.h"
#include "service/features/observability/runtime_diagnostics.h"
#include "service/features/open_access/access_control.h"
#include "service/features/packet_log/expiry/expiry.processor.h"
#include "service/infra/logging/log.h"
#include "service/infra/redis/commands.h"
#include "service/infra/redis/streams.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/modules/system/outbox/outbox.tables.entity.h"

namespace service::messaging::outbox {
namespace {
using Outbox = service::system::entities::OutboxEventEntity;
constexpr int kBatchEvents = 512;
constexpr int kBatchActions = 100;
constexpr int kBatchBytes = 4 * 1024 * 1024;
constexpr auto kReportLease = std::chrono::seconds(5);
constexpr auto kClaimLease = std::chrono::seconds(60);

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

// 视图借用本批已提交的查询结果，直到最后一个 Redis 管道返回。
struct Report final {
    std::string_view id;
    std::string_view eventType;
    std::string_view aggregateId;
    std::string_view deviceCode;
    std::string_view data;
    std::int64_t occurredAt;
    bool command;
};

// 入队和幂等标记由同一 Lua 完成。流满时不消费重试次数，原事件留在 Outbox。
ruvia::task<std::vector<ruvia::redis_value>> publishReports(ruvia::web_worker_context& context, std::span<const Report> reports) {
    const auto& scope = context.worker_state<std::optional<common::WorkerIdentity>>().value().channels;
    const auto redis = ruvia::redis(context);
    co_return co_await infra::redis::evalShaPipeline(redis, stream::publishEventScript(), "publish open-access events", reports.size(), [&](auto& pipeline, std::string_view script, std::size_t index) {
        const auto& row = reports[index];
        message::access::stream::encodeEventPublication(scope, row.id, row.eventType, row.aggregateId, row.deviceCode, row.occurredAt, row.data, [&](const auto& keys, const auto& args) {
            pipeline.eval_sha(script, keys, args);
        });
    });
}

ruvia::task<void> publishEvent(ruvia::web_worker_context& context, ruvia::db_row row, std::string_view claimId) {
    const auto& identity = context.worker_state<std::optional<service::common::WorkerIdentity>>().value();
    const auto eventId = row.at("id").raw_text().value();
    const auto eventType = row.at("event_type").raw_text().value();
    const auto aggregate = row.at("aggregate_type").raw_text().value();
    const auto aggregateId = row.at("aggregate_id").raw_text().value();
    if (eventType == message::packet_log::kExpireEvent) {
        co_await packet_log::expireDebug(context, eventId, claimId, aggregate, aggregateId);
        co_return;
    }
    if (eventType == common::kEdgeSnapshotEvent && aggregate == "edge_node") {
        (void)co_await common::queueEdgeSnapshot(context, eventId);
        co_return;
    }
    if (eventType == message::live::kAuthRevoked) {
        if (!ruvia::uuid::try_parse(aggregateId)) {
            throw std::invalid_argument("invalid revocation target");
        }
        const auto channel = message::live::authRevokeChannel(identity.channels);
        const auto payload = message::live::encodeAuthRevoke(aggregate, aggregateId);
        if (!(co_await ruvia::redis(context).publish(channel, payload))) {
            throw std::runtime_error("no active revocation subscriber");
        }
        co_return;
    }
    if (aggregate == message::vpn::kOutboxAggregate && eventType == message::vpn::kEdgeCapabilityOperation) {
        const auto parsed = ruvia::parse_json<message::vpn::EdgeCapability>(row.at("data").raw_text().value_or("{}"));
        if (!parsed.has_value()) {
            throw std::invalid_argument("invalid edge capability request");
        }
        const auto& vpn = service::common::requirePort<service::common::VpnControlPort>(context, "VPN control port is not registered");
        co_await vpn.notifyEdgeCapability(context, parsed.value());
        co_return;
    }
    if (aggregate == message::vpn::kOutboxAggregate && eventType == message::vpn::kEdgeConfigResultOperation) {
        const auto parsed = ruvia::parse_json<message::vpn::EdgeConfigResult>(row.at("data").raw_text().value_or("{}"));
        if (!parsed.has_value()) {
            throw std::invalid_argument("invalid edge configuration result");
        }
        const auto& vpn = service::common::requirePort<service::common::VpnControlPort>(context, "VPN control port is not registered");
        co_await vpn.notifyEdgeConfigResult(context, parsed.value());
        co_return;
    }
    if (eventType != "config.changed") {
        throw std::invalid_argument("unsupported outbox event");
    }
    // 旧的配置通知已由启动快照覆盖。外部凭据撤权仍须确保 Redis 更新成功。
    if (aggregate == "access_key") {
        co_await access::session::refresh(context);
    }
}

} // namespace

ruvia::task<OutboxProcessor::Batch> OutboxProcessor::advance(ruvia::web_worker_context& context, Lane lane, Acknowledgements previous, bool admit) {
    Batch batch{};
    if (admit) {
        batch.claimId = infra::nextUuidV7(context.worker_state<common::UuidV7State>());
        observability_.incrementCounter("iot_engine_outbox_dispatch_checks_total");
    }
    const bool acknowledged = !previous.ids.empty();
    for (auto* array : { &previous.ids, &previous.blocked }) {
        if (array->empty()) {
            array->push_back('{');
        }
        array->push_back('}');
    }
    const auto claim = [](const std::string& id) {
        return id.empty() ? ruvia::db_value(nullptr) : ruvia::db_value(std::string_view(id));
    };
    const int limit = !admit ? 0 : lane == Lane::Vpn ? 1
                                                     : kBatchEvents;
    // 从发出请求前计时。即便连接池或同步提交耗时过长，也不能在租约后开始外部动作。
    batch.started = Clock::now();
    auto rows = co_await ruvia::db(context).query(kAdvanceOutbox, std::move(previous.ids), std::move(previous.blocked), claim(previous.claimId), lane == Lane::Vpn, limit, claim(batch.claimId), static_cast<int>(kReportLease.count()), static_cast<int>(kClaimLease.count()), kBatchBytes, kBatchActions);
    const auto first = rows.front();
    if (acknowledged) {
        const auto count = first.at("acked").as<std::int64_t>().value();
        observability_.incrementCounter("iot_engine_outbox_published_total", static_cast<std::uint64_t>(count));
        observability_.setGauge("iot_engine_outbox_last_batch_size", count);
    }
    if (!first.at("id").is_null()) {
        batch.rows.emplace(std::move(rows));
    } else if (const auto delay = first.at("delay").as<std::int64_t>()) {
        // 到期却未认领到的行被其他事务锁住，解锁本身没有通知。
        batch.deadline = ruvia::deadline_after(std::chrono::milliseconds((std::max)(std::int64_t{ 25 }, *delay)));
    }
    co_return batch;
}

ruvia::task<void> OutboxProcessor::publish(ruvia::web_worker_context& context, Batch& batch, Acknowledgements& published, const ruvia::stop_token& stop) {
    auto database = ruvia::db(context);
    const auto& rows = *batch.rows;
    published.claimId = std::move(batch.claimId);
    // 只有数据库返回的规范 UUID，直接拼为一个数组参数。行视图仅借用本批的结果缓冲区。
    published.ids.reserve(rows.size() * 37 + 1);
    const auto append = [](std::string& ids, std::string_view id) {
        ids.push_back(ids.empty() ? '{' : ',');
        ids.append(id);
    };
    std::vector<Report> reports;
    for (const auto row : rows) {
        if (row.at("report").as<bool>().value()) {
            if (reports.empty()) {
                reports.reserve(rows.size());
            }
            reports.push_back({
                .id = row.at("id").raw_text().value(),
                .eventType = row.at("event_type").raw_text().value(),
                .aggregateId = row.at("aggregate_id").raw_text().value(),
                .deviceCode = row.at("device_code").raw_text().value_or(""),
                .data = row.at("data").raw_text().value_or("{}"),
                .occurredAt = row.at("occurred_at_ms").as<std::int64_t>().value(),
                .command = row.at("aggregate_type").raw_text().value() == "command",
            });
            continue;
        }
        if (stop.stop_requested() || Clock::now() >= batch.started + kClaimLease) {
            break;
        }
        std::optional<std::string> failure;
        try {
            co_await publishEvent(context, row, published.claimId);
        } catch (const std::exception& error) {
            failure.emplace(error.what());
        }
        const auto id = row.at("id").raw_text().value();
        if (failure) {
            auto retry = retryOutboxUpdate(database, id, *failure);
            retry.and_where(ownsClaim(published.claimId));
            if ((co_await retry.execute()).affected_rows()) {
                observability_.incrementCounter("iot_engine_outbox_publish_retries_total");
            }
        } else {
            append(published.ids, id);
        }
    }

    // TOAST 可能压缩了数据库中的载荷。按展开后的字节数再切分 Redis 管道，超大单条独占一批。
    std::span<const Report> remaining(reports);
    while (!remaining.empty() && !stop.stop_requested() && Clock::now() < batch.started + kReportLease) {
        std::size_t count = 0;
        std::size_t bytes = 0;
        bool commands = false;
        for (const auto& row : remaining) {
            const auto size = row.data.size() + row.deviceCode.size() + row.aggregateId.size();
            if (count && bytes + size > kBatchBytes) {
                break;
            }
            ++count;
            bytes += size;
            commands |= row.command;
        }
        const auto part = remaining.first(count);
        const auto replies = co_await publishReports(context, part);
        if (commands) {
            const auto& identity = context.worker_state<std::optional<common::WorkerIdentity>>().value();
            co_await stream::publishWake(ruvia::redis(context), identity.channels, message::wake::kCommandDispatch);
        }
        for (std::size_t index = 0; index < count; ++index) {
            const auto& reply = replies.at(index);
            const auto id = part[index].id;
            if (reply.is_string() || reply.is_null()) {
                append(published.ids, id);
            } else if (reply.is_integer() && reply.integer() == 0) {
                append(published.blocked, id);
            } else {
                infra::redis::throwReplyError("publish open-access event", reply);
            }
        }
        remaining = remaining.subspan(count);
    }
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
    streams.reserve(1 + collectorWorkerCount_);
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
    auto prune = ruvia::db(context).repository<Outbox>().query_builder();
    const auto days = ruvia::db_expr::value(static_cast<std::int32_t>(policy_.retentionDays));
    prune.from_nothing().select(ruvia::db_expr::call("prune_outbox", { days }), "delay");
    const auto delay = co_await prune.get_scalar<std::int64_t>();
    co_return ruvia::deadline_after(std::chrono::milliseconds(delay.value()));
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
