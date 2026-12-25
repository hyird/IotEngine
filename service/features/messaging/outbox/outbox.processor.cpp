#include "service/features/messaging/outbox/outbox.processor.h"

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <exception>
#include <map>
#include <memory>
#include <mutex>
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
#include <ruvia/model_json.h>
#include <ruvia/operation_options.h>
#include <ruvia/redis_executor.h>
#include <ruvia/stop_token.h>
#include <ruvia/timeout_duration.h>
#include <ruvia/web_worker.h>
#include <ruvia/worker_timer.h>

#include "service/common/command/command.port.h"
#include "service/common/edge/snapshot.port.h"
#include "service/common/live/live.message.h"
#include "service/common/messaging/envelope.h"
#include "service/common/packet_log/packet_log.message.h"
#include "service/common/types/uuid.h"
#include "service/common/vpn/vpn.message.h"
#include "service/common/vpn/vpn.port.h"
#include "service/common/worker/identity.h"
#include "service/entities/outbox.entity.h"
#include "service/features/messaging/messaging.config.h"
#include "service/features/messaging/outbox/outbox.entity.h"
#include "service/features/observability/runtime_diagnostics.h"
#include "service/features/open_access/access_control.h"
#include "service/features/packet_log/expiry/expiry.processor.h"
#include "service/infra/database/commit.h"
#include "service/infra/logging/log.h"
#include "service/infra/worker/task_group.h"
#include "service/infra/worker/uuid_v7.h"

namespace service::messaging::outbox {
namespace {
using Outbox = service::entities::OutboxEventEntity;
constexpr std::size_t kMaxActions = 100;
constexpr std::size_t kPage = 32;
constexpr std::size_t kBatchBytes = 4 * 1024 * 1024;
constexpr auto kClaimLease = std::chrono::seconds(60);

struct Action final {
    std::string id;
    std::string type;
    std::string aggregate;
    std::string target;
    std::string data;
};

RUVIA_MODEL(Outcome, RUVIA_REQUIRED_FIELD(id, ruvia::model_string), RUVIA_OPTIONAL_FIELD(error, ruvia::model_string));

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

ruvia::task<void> publishEvent(ruvia::web_worker_context& context, const Action& action, std::string_view claimId) {
    const auto& [eventId, eventType, aggregate, aggregateId, data] = action;
    if (eventType == message::packet_log::kExpireEvent) {
        co_await packet_log::expireDebug(context, eventId, claimId, aggregate, aggregateId);
        co_return;
    }
    if (eventType == common::kEdgeSnapshotEvent && aggregate == "edge_node") {
        if (const auto queued = co_await common::queueEdgeSnapshot(context, eventId); !queued) {
            throw std::runtime_error(queued.error().message);
        }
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
        const auto& identity = context.worker_state<std::optional<service::common::WorkerIdentity>>().value();
        const auto channel = message::live::authRevokeChannel(identity.channels);
        const auto payload = message::live::encodeAuthRevoke(aggregate, aggregateId);
        if (!(co_await ruvia::redis(context).publish(channel, payload))) {
            throw std::runtime_error("no active revocation subscriber");
        }
        co_return;
    }
    if (aggregate == message::vpn::kOutboxAggregate && eventType == message::vpn::kEdgeCapabilityOperation) {
        const auto parsed = ruvia::parse_json<message::vpn::EdgeCapability>(data);
        if (!parsed.has_value()) {
            throw std::invalid_argument("invalid edge capability request");
        }
        const auto& vpn = context.worker_state<service::common::VpnControlPort>();
        if (!vpn) {
            throw std::runtime_error("VPN control port is not registered");
        }
        co_await vpn.notifyEdgeCapability(context, parsed.value());
        co_return;
    }
    if (aggregate == message::vpn::kOutboxAggregate && eventType == message::vpn::kEdgeConfigResultOperation) {
        const auto parsed = ruvia::parse_json<message::vpn::EdgeConfigResult>(data);
        if (!parsed.has_value()) {
            throw std::invalid_argument("invalid edge configuration result");
        }
        const auto& vpn = context.worker_state<service::common::VpnControlPort>();
        if (!vpn) {
            throw std::runtime_error("VPN control port is not registered");
        }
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

struct OutboxProcessor::Batch final {
    std::string resource;
    std::string claim;
    Clock::time_point expires;
    std::vector<Action> rows;
    std::size_t bytes{};
    Queues::Actions* window{};

    // active 只借用稳定地址的 resource。包括 spawn 失败、取消和结算退出在内均归还名额。
    ~Batch() {
        if (window) {
            {
                const std::lock_guard lock(window->mutex);
                window->active.erase(resource);
                window->bytes -= bytes;
                window->count -= rows.size();
            }
            window->signal.request();
        }
    }
};

ruvia::task<OutboxProcessor::Deadline> OutboxProcessor::advance(ruvia::web_worker_context& context, Lane lane, ruvia::task_group& tasks, ruvia::stop_token stop) {
    auto& actions = lane == Lane::Business ? queues_.business : queues_.vpn;
    ruvia::model_array<ruvia::model_string> busy;
    std::size_t slots;
    std::size_t bytes;
    {
        const std::lock_guard lock(actions.mutex);
        if (actions.count >= kMaxActions || actions.bytes >= kBatchBytes) {
            co_return std::nullopt;
        }
        slots = (std::min)(kMaxActions - actions.count, kPage);
        bytes = kBatchBytes - actions.bytes;
        busy.reserve(actions.active.size());
        for (const auto key : actions.active) {
            busy.emplace_back(key);
        }
    }
    const auto claim = infra::nextUuidV7(context.worker_state<common::UuidV7State>());
    const auto excluded = ruvia::to_json(busy);
    constexpr auto contention = std::chrono::milliseconds(25);
    for (int offset = 0; !stop.stop_requested(); offset += static_cast<int>(slots)) {
        observability_.incrementCounter("iot_engine_outbox_dispatch_checks_total");
        const auto expires = Clock::now() + kClaimLease;
        const auto rows = co_await ruvia::db(context).query(kAdvanceOutbox, lane == Lane::Vpn, excluded, static_cast<int>(slots), claim, static_cast<int>(kClaimLease.count()), static_cast<std::int64_t>(bytes), busy.empty(), offset);
        if (rows.front().at("id").is_null()) {
            const auto delay = rows.front().at("delay").as<std::int64_t>();
            if (delay && rows.front().at("full_due").as<bool>().value()) {
                continue;
            }
            if (offset) {
                co_return Clock::now() + contention;
            }
            if (delay) {
                co_return ruvia::deadline_after((std::max)(contention, std::chrono::milliseconds(*delay)));
            }
            co_return std::nullopt;
        }

        std::map<std::string_view, std::unique_ptr<Batch>> groups;
        for (const auto row : rows) {
            const auto key = row.at("resource").raw_text().value();
            auto& group = groups[key];
            if (!group) {
                group = std::make_unique<Batch>();
                group->resource = key;
                group->claim = claim;
                group->expires = expires;
            }
            group->bytes += static_cast<std::size_t>(row.at("bytes").as<std::int32_t>().value());
            group->rows.push_back({ row.at("id").as<std::string>().value(), row.at("event_type").as<std::string>().value(), row.at("aggregate_type").as<std::string>().value(), row.at("aggregate_id").as<std::string>().value(), row.at("data").as<std::string>().value_or("") });
        }
        for (auto& [key, batch] : groups) {
            if (stop.stop_requested()) {
                break;
            }
            {
                const std::lock_guard lock(actions.mutex);
                actions.active.insert(batch->resource);
                actions.count += batch->rows.size();
                actions.bytes += batch->bytes;
                batch->window = &actions;
            }
            tasks.spawn(publish(context, std::move(batch), stop));
        }
        // 尚未取出的截止不依赖任何一组投递完成。
        co_return Clock::now();
    }
    co_return std::nullopt;
}

ruvia::task<void> OutboxProcessor::publish(ruvia::web_worker_context& context, std::unique_ptr<Batch> batch, ruvia::stop_token stop) {
    auto row = batch->rows.begin();
    while (row != batch->rows.end() && !stop.stop_requested() && Clock::now() < batch->expires) {
        ruvia::model_array<Outcome> completed;
        completed.reserve(static_cast<std::size_t>(batch->rows.end() - row));
        const auto flushAt = Clock::now() + std::chrono::milliseconds(5);
        do {
            auto& outcome = completed.emplace_back();
            outcome.set<"id">(row->id);
            try {
                co_await publishEvent(context, *row, batch->claim);
            } catch (const std::exception& error) {
                if (infra::workerCancelled(context, error)) {
                    co_return;
                }
                outcome.set<"error">(error.what());
            }
            ++row;
        } while (row != batch->rows.end() && !stop.stop_requested() && Clock::now() < (std::min)(flushAt, batch->expires));
        const auto receipts = ruvia::to_json(completed);
        bool uncertain = false;
        while (context.worker().accepting()) {
            try {
                const auto result = co_await ruvia::db(context).query(kSettleOutbox, receipts, batch->claim);
                const auto publishedCount = result.front().at("published").as<std::uint64_t>().value();
                const auto failed = result.front().at("failed").as<std::uint64_t>().value();
                if (publishedCount) {
                    recordPublished(publishedCount);
                } else if (uncertain) {
                    // 重交取得原事件行锁后才可重读；上次提交的成功/死信不会再出现在 RETURNING 中。
                    published();
                }
                if (failed) {
                    observability_.incrementCounter("iot_engine_outbox_publish_retries_total", failed);
                    queues_.metrics.request();
                }
                break;
            } catch (const std::exception& error) {
                if (infra::workerCancelled(context, error)) {
                    co_return;
                }
                uncertain |= infra::database::commitUncertain(std::current_exception());
                observability_.incrementCounter("iot_engine_outbox_dispatch_failures_total");
                LOG_WARN << "outbox settlement failed: " << error.what();
            }
            // 首次投递已完成，重试只提交原认领的结果。停机时允许最后一次写回。
            if (co_await ruvia::sleep_for(context.worker(), std::chrono::milliseconds(250), stop) != ruvia::sleep_status::elapsed) {
                co_return;
            }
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
