#include "service/features/messaging/outbox/outbox.processor.h"

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <exception>
#include <optional>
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
#include <ruvia/stop_token.h>
#include <ruvia/timeout_duration.h>
#include <ruvia/web_worker.h>

#include "service/common/command/command.port.h"
#include "service/common/edge/operations.port.h"
#include "service/common/edge/snapshot.port.h"
#include "service/common/live/live.message.h"
#include "service/common/messaging/envelope.h"
#include "service/common/packet_log/packet_log.message.h"
#include "service/common/types/uuid.h"
#include "service/common/vpn/vpn.message.h"
#include "service/common/vpn/vpn.port.h"
#include "service/common/worker/identity.h"
#include "service/features/messaging/messaging.config.h"
#include "service/features/messaging/outbox/outbox.entity.h"
#include "service/features/observability/runtime_diagnostics.h"
#include "service/features/open_access/access_control.h"
#include "service/features/packet_log/expiry/expiry.processor.h"
#include "service/infra/database/commit.h"
#include "service/infra/logging/log.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/modules/system/outbox/outbox.tables.entity.h"

namespace service::messaging::outbox {
namespace {
using Outbox = service::system::entities::OutboxEventEntity;
constexpr int kBatchActions = 100;
constexpr int kBatchBytes = 4 * 1024 * 1024;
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
    if (eventType == common::kEdgeTaskEvent && aggregate == "edge_node") {
        co_await common::requirePort<common::EdgeNodePort>(context, "Edge operation port is not registered").deliverTask(context, aggregateId);
        co_return;
    }
    if (eventType == common::kDiscardEdgeCommand && aggregate == "edge_command") {
        co_await context.worker_state<common::CommandDispatchPort>().discard(context, aggregateId);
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
        co_await access::session::refresh(context, eventId);
    }
}

} // namespace

void OutboxProcessor::recordPublished(std::uint64_t count) {
    observability_.incrementCounter("iot_engine_outbox_published_total", count);
    observability_.setGauge("iot_engine_outbox_last_batch_size", static_cast<std::int64_t>(count));
    published();
}

ruvia::task<OutboxProcessor::Batch> OutboxProcessor::advance(ruvia::web_worker_context& context, Lane lane, Acknowledgements& previous, bool admit) {
    Batch batch{};
    if (admit) {
        batch.claimId = infra::nextUuidV7(context.worker_state<common::UuidV7State>());
        observability_.incrementCounter("iot_engine_outbox_dispatch_checks_total");
    }
    // 连接出错时仍按原 claim 和 ID 重试结算。只有读取到提交结果才释放这批确认。
    if (!previous.empty() && previous.ids.back() != '}') {
        previous.ids.push_back('}');
    }
    const auto claim = [](const std::string& id) {
        return id.empty() ? ruvia::db_value(nullptr) : ruvia::db_value(std::string_view(id));
    };
    const int limit = !admit ? 0 : lane == Lane::Vpn ? 1
                                                     : kBatchActions;
    // 从发出请求前计时。即便连接池或同步提交耗时过长，也不能在租约后开始外部动作。
    batch.started = Clock::now();
    const auto ids = previous.empty() ? std::string_view("{}") : std::string_view(previous.ids);
    auto rows = co_await ruvia::db(context).query(kAdvanceOutbox, ids, claim(previous.claimId), lane == Lane::Vpn, limit, claim(batch.claimId), static_cast<int>(kClaimLease.count()), kBatchBytes);
    const auto first = rows.front();
    if (!previous.empty()) {
        previous.ids.clear();
        recordPublished(static_cast<std::uint64_t>(first.at("acked").as<std::int64_t>().value()));
    }
    previous.claimId.clear();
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
    for (const auto row : rows) {
        if (stop.stop_requested() || Clock::now() >= batch.started + kClaimLease) {
            break;
        }
        std::optional<std::string> failure;
        try {
            co_await publishEvent(context, row, published.claimId);
        } catch (const std::exception& error) {
            if (!context.worker().accepting()) {
                throw;
            }
            failure.emplace(error.what());
        }
        const auto id = row.at("id").raw_text().value();
        if (failure) {
            auto retry = retryOutboxUpdate(database, id, *failure);
            retry.and_where(ownsClaim(published.claimId));
            try {
                if ((co_await retry.execute()).affected_rows()) {
                    observability_.incrementCounter("iot_engine_outbox_publish_retries_total");
                    queues_.metrics.request();
                }
            } catch (...) {
                // 最后一次失败可能已写成死信，此后再也没有派发截止。
                if (infra::database::commitUncertain(std::current_exception())) {
                    queues_.metrics.request();
                }
                throw;
            }
        } else {
            append(published.ids, id);
        }
    }
}

ruvia::task<OutboxProcessor::Deadline> OutboxProcessor::collectMetrics(ruvia::web_worker_context& context) {
    const auto metricsBuilder = outboxMetricsQuery(ruvia::db(context));
    const auto rows = co_await metricsBuilder.get_many<OutboxMetrics>();
    const auto& metrics = rows.front();
    const auto previous = queues_.sample.load();
    auto sample = std::make_shared<observability::OutboxSample>();
    sample->worker = observability_.workerIndex();
    sample->pending = metrics.get<"pending">();
    sample->deadLettered = metrics.get<"dead_lettered">();
    sample->oldestAtMs = metrics.get<"oldest_at_ms">();
    sample->retentionDays = policy_.retentionDays;
    const auto now = message::utcNowMilliseconds();
    const auto update = [&](const char* name, std::int64_t value, std::int64_t threshold) {
        const bool active = threshold > 0 && value >= threshold;
        auto& alert = sample->alerts[name];
        alert.active = active;
        alert.detail = "value=" + std::to_string(value) + ", threshold=" + std::to_string(threshold);
        const auto* old = previous ? &previous->alerts.at(name) : nullptr;
        if (old && old->active == active) {
            alert.changedAtMs = old->changedAtMs;
        } else {
            alert.changedAtMs = now;
            if (old || active) {
                LOG_WARN << "operational alert " << (active ? "active" : "cleared")
                         << ": " << name << " (" << alert.detail << ")";
            }
        }
    };
    const auto age = sample->oldestAtMs == 0 ? 0 : (std::max)(std::int64_t{ 0 }, now - sample->oldestAtMs);
    update("outbox_pending", sample->pending, policy_.pendingAlertThreshold);
    update("outbox_oldest_age", age, policy_.oldestAgeAlertMs);
    update("outbox_dead_lettered", sample->deadLettered, policy_.deadLetterAlertThreshold);
    Deadline deadline;
    if (sample->oldestAtMs != 0 && policy_.oldestAgeAlertMs > age) {
        deadline = ruvia::deadline_after(std::chrono::milliseconds(policy_.oldestAgeAlertMs - age));
    }
    queues_.sample.store(std::move(sample));
    co_return deadline;
}

ruvia::task<OutboxProcessor::Deadline> OutboxProcessor::cleanup(ruvia::web_worker_context& context) {
    auto prune = ruvia::db(context).repository<Outbox>().query_builder();
    const auto days = ruvia::db_expr::value(static_cast<std::int32_t>(policy_.retentionDays));
    prune.from_nothing().select(ruvia::db_expr::call("prune_outbox", { days }), "delay");
    const auto delay = co_await prune.get_scalar<std::int64_t>();
    co_return delay ? Deadline(ruvia::deadline_after(std::chrono::milliseconds(*delay))) : std::nullopt;
}

} // namespace service::messaging::outbox
