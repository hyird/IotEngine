#include "service/features/command/dispatch/command_dispatcher.h"

#include <algorithm>
#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <exception>
#include <functional>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <utility>
#include <vector>

#include <ruvia/binary_text_encoding.h>
#include <ruvia/db_installer.h>
#include <ruvia/db_pg_repository.h>
#include <ruvia/db_repository.h>
#include <ruvia/decimal_text.h>
#include <ruvia/model_json.h>
#include <ruvia/operation_options.h>
#include <ruvia/task_group.h>
#include <ruvia/worker_timer.h>

#include "service/common/command/command.message.h"
#include "service/common/database/advisory_lock.h"
#include "service/common/live/change.port.h"
#include "service/common/types/uuid.h"
#include "service/common/worker/identity.h"
#include "service/entities/command.entity.h"
#include "service/features/command/command.entity.h"
#include "service/features/command/command_events.h"
#include "service/features/command/dispatch/command_dispatcher.internal.h"
#include "service/features/command/result/result_projector.h"
#include "service/features/edge/session/session.processor.h"
#include "service/infra/database/commit.h"
#include "service/infra/logging/log.h"
#include "service/infra/redis/commands.h"

namespace service::command {
namespace {

using Operation = service::entities::CommandOperationEntity;
using Type = ruvia::db_data_type;

using detail::DispatchOutcome;
using Clock = std::chrono::steady_clock;
using Devices = std::span<const ruvia::uuid>;
using Local = collector::Commands::Local;
using namespace std::chrono_literals;

constexpr std::size_t kClaimBatch = 16;
constexpr std::size_t kExpiryBatch = 256;
constexpr auto kContention = 25ms;
constexpr auto kRetry = 250ms;

auto& commandsFor(ruvia::web_worker_context& context) {
    return *context.worker_state<std::shared_ptr<collector::Commands>>();
}

Local& localFor(ruvia::web_worker_context& context) {
    return commandsFor(context).local(context.worker_state<std::optional<common::WorkerIdentity>>().value().index);
}

auto databaseFor(ruvia::web_worker_context& context, ruvia::stop_token stop) {
    return db(context).with_options({ .timeout_ = 2s, .stop_token_ = std::move(stop) });
}

// deadline 只存在于有投递信息的操作；无投递记录的状态行不参与认领、过期或唤醒。
template <typename Executor>
auto activeDeliveries(ruvia::db_repository<Operation, Executor> operations) {
    auto builder = operations.query_builder("o");
    builder.where(Operation::column<"completed_at">("o").is_null())
        .and_where(Operation::column<"deadline">("o").is_not_null());
    return builder;
}

// 每台设备只取队首。SKIP LOCKED 不能绕过同设备正在认领的前项；
// 提交认领后 DISPATCHING 继续保护移交顺序，其他设备可同时前进。
auto candidates(ruvia::db_repository<Operation> operations, Devices devices) {
    const auto before = Operation::column<"created_at">("p").to_expr() < Operation::column<"created_at">("o").to_expr() ||
        ((Operation::column<"created_at">("p") == Operation::column<"created_at">("o")) &&
         (Operation::column<"id">("p").to_expr() < Operation::column<"id">("o").to_expr()));
    auto prior = operations.query_builder("p");
    prior.select({ Operation::column<"id">("p").select() })
        .where(Operation::column<"device_id">("p") == Operation::column<"device_id">("o"))
        .and_where(Operation::column<"completed_at">("p").is_null())
        .and_where(Operation::column<"deadline">("p").is_not_null())
        .and_where((Operation::column<"status">("p") == "DISPATCHING") || ((Operation::column<"status">("p") == "ACCEPTED") && Operation::column<"claimed_at">("p").is_null() && before));

    auto pending = activeDeliveries(operations);
    pending.and_where(Operation::column<"device_id">("o").in(devices))
        .and_where(Operation::column<"status">("o") == "ACCEPTED")
        .and_where(Operation::column<"claimed_at">("o").is_null())
        .and_where(Operation::column<"deadline">("o").to_expr() > ruvia::db_expr::now())
        .and_where(prior.not_exists());
    return pending;
}

// SKIP LOCKED 可跳过部分设备。只对仍看得见合格队首的设备退避，已经
// DISPATCHING 的前项靠实际结算或持久截止释放，不在等待期间反复查库。
ruvia::task<void> retrySkipped(ruvia::db_executor database, Local& local, Devices skipped) {
    auto pending = candidates(database.with_statement_policy(ruvia::db_statement_policy::unnamed_one_shot).repository<Operation>(), skipped);
    pending.select({ Operation::column<"device_id">("o").select() });
    const auto locked = co_await pending.get_scalars<ruvia::uuid>();
    const auto retry = ruvia::deadline_after(kContention);
    for (const auto device : locked) {
        local.dispatch.request(device, retry);
    }
}

// 一次原子认领，先按创建顺序锁定候选键，写入后再排序（RETURNING 不保证顺序）。
auto claimCommandsQuery(ruvia::db_repository<Operation> operations, Devices devices) {
    auto pending = candidates(operations, devices);
    pending.select({ Operation::column<"id">("o").select() })
        .order_by(Operation::column<"created_at">("o").asc())
        .add_order_by(Operation::column<"id">("o").asc())
        .lock({ .mode_ = ruvia::db_row_lock::update, .wait_ = ruvia::db_row_lock_wait::skip_locked })
        .limit(kClaimBatch);

    auto claim = operations.update_builder("o");
    claim.set(Operation::column<"claimed_at">().set_now())
        .set(Operation::column<"status">().set("DISPATCHING"));
    ruvia::pg_write_query_builder(claim)
        .update_from_cte("pending")
        .builder()
        .where(Operation::column<"id">("o") == Operation::column<"id">("pending"))
        .returning({
            Operation::column<"id">("o").select(),
            Operation::column<"created_at">("o").select(),
            Operation::column<"queue_key">("o").select(),
            Operation::column<"queue_kind">("o").select(),
            Operation::column<"payload">("o").select(),
            Operation::column<"node_id">("o").select(),
            Operation::column<"max_length">("o").select(),
            Operation::column<"device_id">("o").select(),
            Operation::column<"device_code">("o").select(),
            Operation::column<"protocol">("o").select(),
            Operation::column<"elements">("o").select(),
        });

    auto result = operations.query_builder("claimed");
    result.with("pending", pending).with("claimed", claim).from_cte("claimed").select({
                                                                                          { "id", Operation::column<"id">("claimed").to_expr().cast(Type::text) },
                                                                                          Operation::column<"queue_key">("claimed").select(),
                                                                                          Operation::column<"queue_kind">("claimed").select(),
                                                                                          { "payload", Operation::column<"payload">("claimed").to_expr().cast(Type::text) },
                                                                                          Operation::column<"node_id">("claimed").coalesce_text(),
                                                                                          Operation::column<"max_length">("claimed").select(),
                                                                                          { "device_id", Operation::column<"device_id">("claimed").to_expr().cast(Type::text) },
                                                                                          Operation::column<"device_code">("claimed").select(),
                                                                                          Operation::column<"protocol">("claimed").select(),
                                                                                          { "elements", Operation::column<"elements">("claimed").to_expr().cast(Type::text) },
                                                                                      })
        .order_by(Operation::column<"created_at">("claimed").asc())
        .add_order_by(Operation::column<"id">("claimed").asc());
    return result;
}

template <typename Executor>
auto outcomeOperationsUpdate(ruvia::db_repository<Operation, Executor> operations, const std::vector<DispatchOutcome>& outcomes) {
    ruvia::db_query incoming;
    for (const auto& outcome : outcomes) {
        incoming.values({
            ruvia::db_expr::value(outcome.id).cast(Type::uuid),
            ruvia::db_expr::value(outcome.status).cast(Type::text),
            ruvia::db_expr::value(outcome.failure).cast(Type::text),
        });
    }
    const std::array<ruvia::borrowed_text, 3> columns{ { "id", "status", "reason" } };
    const auto status = ruvia::db_expr::table_column("incoming", "status");
    const auto published = status == ruvia::db_expr::value("AWAITING_RESULT");
    const auto dispatching = Operation::column<"status">("o") == "DISPATCHING";
    // 即使 Redis 回包丢失，也可能在过期清理之后才完成 RPUSH。
    const auto expiredDuringPush = (status == ruvia::db_expr::value("UNKNOWN")) &&
        (Operation::column<"queue_kind">("o") == "list") &&
        (Operation::column<"status">("o") == "REJECTED") &&
        (Operation::column<"reason">("o") == "dispatch_deadline_expired");
    // 入队与记录结果之间可能已有回执或超时。此时只补投递时间，不覆盖终态。
    auto builder = operations.update_builder("o");
    builder.with("incoming", incoming, { .columns_ = columns })
        .set(Operation::column<"status">().set(ruvia::db_expr::case_when({ { dispatching, status } }, Operation::column<"status">("o").to_expr())))
        .set(Operation::column<"reason">().set(ruvia::db_expr::case_when({ { dispatching, ruvia::db_expr::table_column("incoming", "reason") } }, Operation::column<"reason">("o").to_expr())))
        .set(Operation::column<"completed_at">().set(ruvia::db_expr::case_when({ { published || expiredDuringPush, Operation::column<"completed_at">("o").to_expr() } }, ruvia::db_expr::now())))
        .set(Operation::column<"dispatched_at">().set(ruvia::db_expr::case_when({ { published, ruvia::db_expr::coalesce({ Operation::column<"dispatched_at">("o").to_expr(), ruvia::db_expr::now() }) } }, Operation::column<"dispatched_at">("o").to_expr())));
    ruvia::pg_write_query_builder(builder)
        .update_from_cte("incoming")
        .builder()
        .where(Operation::column<"id">("o").to_expr() == ruvia::db_expr::table_column("incoming", "id"))
        .and_where(dispatching || (published && Operation::column<"dispatched_at">("o").is_null()) || expiredDuringPush);
    return builder;
}

auto overdueOperationsUpdate(ruvia::db_transaction& expiry, Devices devices) {
    auto oneShot = expiry.with_statement_policy(ruvia::db_statement_policy::unnamed_one_shot);
    auto due = activeDeliveries(oneShot.repository<Operation>());
    due.select({ Operation::column<"id">("o").select() })
        .and_where(Operation::column<"device_id">("o").in(devices))
        .and_where(Operation::column<"deadline">("o").to_expr() <= ruvia::db_expr::now())
        .order_by(Operation::column<"deadline">("o").asc())
        .add_order_by(Operation::column<"id">("o").asc())
        .lock({ .mode_ = ruvia::db_row_lock::update, .wait_ = ruvia::db_row_lock_wait::skip_locked })
        .limit(kExpiryBatch);

    // 直连移交后可能已写；Edge 还须在发出前独占 sent_at，故该字段为空可证明未发。
    const auto unsent = Operation::column<"claimed_at">("o").is_null() ||
        ((Operation::column<"queue_kind">("o") == "list") && Operation::column<"sent_at">("o").is_null());
    const auto status = ruvia::db_expr::case_when({ { unsent, ruvia::db_expr::value(CommandDispatcher::expiredState(false)) } }, ruvia::db_expr::value(CommandDispatcher::expiredState(true)));
    const auto reason = ruvia::db_expr::case_when({ { unsent, ruvia::db_expr::value("dispatch_deadline_expired") } }, ruvia::db_expr::value("result_not_confirmed"));
    auto builder = oneShot.repository<Operation>().update_builder("o");
    builder.set(Operation::column<"status">().set(status))
        .set(Operation::column<"reason">().set(reason))
        .set(Operation::column<"completed_at">().set_now());
    ruvia::pg_write_query_builder(builder)
        .update_from(due, "due")
        .builder()
        .where(Operation::column<"id">("o") == Operation::column<"id">("due"));
    return builder;
}

void deliverLocal(collector::Commands& commands, std::string_view instanceId, const persistence::ClaimedCommand& row, DispatchOutcome& outcome) {
    const auto worker = ruvia::parse_integer<std::size_t>(row.get<"queue_key">());
    const auto delivery = ruvia::parse_json<persistence::LocalDelivery>(row.get<"payload">());
    if (!worker || !delivery || delivery->get<"executionVersion">().empty() || delivery->get<"connectionId">().empty() || delivery->get<"sessionEpoch">() == 0) {
        outcome.status = "REJECTED";
        outcome.failure = "command_invalid";
        return;
    }
    if (delivery->get<"instanceId">().view() != instanceId) {
        outcome.status = "REJECTED";
        outcome.failure = "stale_session_epoch";
        return;
    }
    const auto elements = ruvia::parse_json<ruvia::model_array<message::command::StoredCommandElement>>(row.get<"elements">());
    if (!elements || elements->empty()) {
        outcome.status = "REJECTED";
        outcome.failure = "command_invalid";
        return;
    }
    message::ProtocolTask task;
    task.messageId = outcome.id;
    task.deviceId = row.get<"device_id">();
    task.deviceCode = row.get<"device_code">();
    task.protocol = row.get<"protocol">();
    task.kind = "command";
    task.connectionId = delivery->get<"connectionId">().view();
    task.executionVersion = delivery->get<"executionVersion">().view();
    task.sessionEpoch = delivery->get<"sessionEpoch">();
    task.createdAtMs = delivery->get<"createdAtMs">();
    task.linkId = delivery->get<"linkId">().view();
    task.transport = delivery->get<"transport">().view();
    task.mqttMessageId = delivery->get<"mqttMessageId">().view();
    task.elements.reserve(elements->size());
    for (const auto& element : *elements) {
        task.elements.emplace_back(element.get<"elementId">().view(), element.get<"value">().view());
    }
    outcome.failure = commands.enqueue(*worker, delivery->get<"high">(), std::move(task), static_cast<std::size_t>(row.get<"max_length">()));
    outcome.status = outcome.failure.empty() ? "AWAITING_RESULT" : "REJECTED";
}

struct Settlement {
    std::vector<DispatchOutcome> outcomes;
    std::string ids;
    bool edge{};
    Clock::time_point retryAt{};
};

// 派发失败和到期都以 UPDATE RETURNING 为准。并发回执可先行完成；补写
// dispatched_at 不能再发一份终态事件，但要覆盖过期与 Redis 入队交错的清理。
ruvia::task<std::size_t> commitTransitions(ruvia::web_worker_context& context, ruvia::db_executor database, const Settlement* batch, Devices overdue = {}) {
    auto& uuid = context.worker_state<common::UuidV7State>();
    std::vector<ruvia::uuid> released;
    std::string changed;
    bool discard{};
    bool reports{};
    std::size_t count{};
    try {
        co_await database.in_transaction([&](ruvia::db_transaction& tx) -> ruvia::task<void> {
            auto update = batch ? outcomeOperationsUpdate(tx.repository<Operation>(), batch->outcomes) : overdueOperationsUpdate(tx, overdue);
            const auto remove = (Operation::column<"queue_kind">("o") == "list") && Operation::column<"sent_at">("o").is_null() &&
                ((Operation::column<"reason">("o") == "dispatch_deadline_expired") || (Operation::column<"status">("o") == "UNKNOWN"));
            update.returning({
                { "id", Operation::column<"id">("o").to_expr().cast(Type::text) },
                { "discard", remove },
                Operation::column<"status">("o").select(),
                Operation::column<"device_id">("o").select(),
                { "released", Operation::column<"dispatched_at">("o").is_null() },
            });
            const auto rows = co_await update.get_raw_many();
            std::vector<std::string_view> terminal;
            std::vector<std::string_view> stale;
            terminal.reserve(rows.size());
            changed.reserve(rows.size() * (ruvia::uuid::text_size + 1));
            for (const auto row : rows) {
                const auto id = row[0].raw_text().value();
                if (!changed.empty()) {
                    changed.push_back(',');
                }
                changed += id;
                if (!batch) {
                    terminal.push_back(id);
                    if (row[4].as<bool>().value()) {
                        released.push_back(row[3].as<ruvia::uuid>().value());
                    }
                } else {
                    const auto outcome = std::ranges::find(batch->outcomes, id, &DispatchOutcome::id);
                    if (outcome->status != "AWAITING_RESULT" && outcome->status == row[2].raw_text().value()) {
                        terminal.push_back(id);
                    }
                }
                if (row[1].as<bool>().value()) {
                    stale.push_back(id);
                }
            }
            if (!terminal.empty()) {
                co_await appendUpdatedEvents(tx, uuid, terminal);
                reports = true;
            }
            if (!stale.empty()) {
                co_await appendDiscardEvents(tx, uuid, stale);
                discard = true;
            }
            count = rows.size();
        });
    } catch (...) {
        if (count && infra::database::commitUncertain(std::current_exception())) {
            localFor(context).recheck({ .ids = std::move(changed), .discard = discard });
        }
        throw;
    }
    for (const auto device : released) {
        localFor(context).dispatch.request(device);
    }
    if (count) {
        common::changed(context, message::live::topic::kCommand, changed);
        if (reports) {
            common::reportsReady(context);
        }
        if (discard) {
            common::outboxReady(context);
        }
    }
    co_return count;
}

ruvia::task<void> persistDispatchOutcomes(ruvia::web_worker_context& context, ruvia::db_executor database, const Settlement& batch) {
    if (!batch.edge && std::ranges::all_of(batch.outcomes, [](const auto& outcome) {
            return outcome.status == "AWAITING_RESULT";
        })) {
        const auto update = outcomeOperationsUpdate(database.repository<Operation>(), batch.outcomes);
        if ((co_await update.execute()).affected_rows() != 0 || batch.retryAt != Clock::time_point{}) {
            common::changed(context, message::live::topic::kCommand, batch.ids);
        }
    } else {
        (void)co_await commitTransitions(context, database, &batch);
    }
}

auto deadlines(ruvia::db_executor database) {
    auto nearest = activeDeliveries(database.repository<Operation>());
    const auto deadline = ruvia::db_expr::call("min", { Operation::column<"deadline">("o").to_expr() });
    const auto delayMs = ruvia::pg_expr::extract(ruvia::pg_date_part::epoch, deadline - ruvia::pg_expr::clock_timestamp()) * 1000;
    nearest.select({
                       Operation::column<"device_id">("o").select(),
                       { "delay", ruvia::db_expr::call("ceil", { delayMs }).cast(Type::big_int) },
                   })
        .group_by({ Operation::column<"device_id">("o").to_expr() });
    return nearest;
}

// 只在启动时分页恢复全库的活跃设备。即使队首已被旧进程认领且再无新提交，
// 也要保留其到期事件；任何后续认领和清理都必须有明确设备范围。
ruvia::task<void> recoverDevices(ruvia::db_executor database, Local& local) {
    std::optional<ruvia::uuid> after;
    for (;;) {
        auto query = deadlines(database);
        if (after) {
            query.and_where(Operation::column<"device_id">("o").to_expr() > ruvia::db_expr::value(*after));
        }
        query.order_by(Operation::column<"device_id">("o").asc()).limit(kExpiryBatch);
        const auto rows = co_await query.get_raw_many();
        const auto now = Clock::now();
        for (const auto row : rows) {
            after = row[0].as<ruvia::uuid>().value();
            const auto delay = row[1].as<std::int64_t>().value();
            local.dispatch.request(*after, now);
            local.expiry.request(*after, delay > 0 ? now + std::chrono::milliseconds(delay) : now);
        }
        if (rows.size() < kExpiryBatch) {
            co_return;
        }
    }
}

std::string edgeFrame(std::string_view payload) {
    auto values = ruvia::parse_json<ruvia::model_array<ruvia::model_string>>(payload);
    if (!values || values->size() != 1) {
        return {};
    }
    auto wire = std::move((*values)[0]).take_string();
    const auto size = ruvia::decode_hex(wire, std::as_writable_bytes(std::span(wire)));
    if (!size) {
        return {};
    }
    wire.resize(*size);
    return wire;
}

using EdgeEntry = std::pair<std::string_view, std::size_t>;

// 同节点的分批写入不得交错。每个成功前缀都立即唤醒，因为下一次 RPUSH
// 完成之前接入 Worker 可能已排空上一个前缀。
ruvia::task<void> deliverNode(const ruvia::redis_executor& redis, std::span<const persistence::ClaimedCommand> claimed, std::span<const EdgeEntry> edge, std::span<DispatchOutcome> outcomes, const std::function<void(std::string_view)>& notifyNode) {
    constexpr std::size_t kMaxBatchBytes = 256 * 1024;
    for (std::size_t first = 0; first < edge.size();) {
        const auto [key, index] = edge[first];
        const auto maximum = claimed[index].get<"max_length">();
        std::size_t end = first + 1;
        auto bytes = claimed[index].get<"payload">().size();
        while (end < edge.size()) {
            const auto& row = claimed[edge[end].second];
            bytes += row.get<"payload">().size();
            if (row.get<"max_length">() != maximum || bytes > kMaxBatchBytes) {
                break;
            }
            ++end;
        }
        std::vector<std::string> storage;
        storage.reserve(end - first);
        std::vector<std::size_t> valid;
        valid.reserve(end - first);
        const auto capacity = std::to_string(maximum);
        std::vector<std::string_view> args{ capacity };
        args.reserve(end - first + 1);
        for (; first < end; ++first) {
            const auto position = edge[first].second;
            auto wire = edgeFrame(claimed[position].get<"payload">());
            if (wire.empty()) {
                outcomes[position].failure = "invalid command payload";
                continue;
            }
            args.push_back(storage.emplace_back(std::move(wire)));
            valid.push_back(position);
        }
        if (valid.empty()) {
            continue;
        }
        std::size_t accepted;
        try {
            static const ruvia::redis_script script{ persistence::kEdgeCommandBatch };
            const std::string_view keys[]{ key };
            const auto reply = co_await redis.eval_script(script, keys, args);
            if (reply.kind() != ruvia::redis_value::kind_type::integer || reply.integer() < 0 || std::cmp_greater(reply.integer(), valid.size())) {
                infra::redis::throwReplyError("dispatch edge command batch", reply);
            }
            accepted = static_cast<std::size_t>(reply.integer());
        } catch (const std::exception& error) {
            // 断线后无法知道是否已写入，UNKNOWN 必须保留，绝不再次提交 List。
            for (const auto position : valid) {
                outcomes[position].failure = error.what();
            }
            continue;
        }
        for (std::size_t offset = 0; offset < valid.size(); ++offset) {
            const auto position = valid[offset];
            auto& outcome = outcomes[position];
            if (offset >= accepted) {
                outcome.status = "REJECTED";
                outcome.failure = "queue_capacity_exceeded";
                continue;
            }
            outcome.status = "AWAITING_RESULT";
        }
        if (accepted) {
            notifyNode(claimed[valid.front()].get<"node_id">());
        }
    }
}

} // namespace

ruvia::task<std::vector<detail::DispatchOutcome>> detail::deliverClaimedCommands(const ruvia::redis_executor& redis, collector::Commands& commands, std::string_view instanceId, std::span<const persistence::ClaimedCommand> claimed, std::function<void(std::string_view)> notifyNode) {
    std::vector<DispatchOutcome> outcomes;
    outcomes.reserve(claimed.size());
    std::vector<EdgeEntry> edge;
    for (const auto& row : claimed) {
        auto& outcome = outcomes.emplace_back(DispatchOutcome{ .id = row.get<"id">(), .device = ruvia::uuid(row.get<"device_id">()) });
        if (row.get<"queue_kind">() == "local") {
            deliverLocal(commands, instanceId, row, outcome);
        } else {
            edge.emplace_back(row.get<"queue_key">(), outcomes.size() - 1);
        }
    }
    if (edge.empty()) {
        co_return outcomes;
    }
    // 每个节点最多一个在途写入，节点数受认领窗口约束。常见的单节点无需建组。
    std::ranges::sort(edge);
    if (edge.front().first == edge.back().first) {
        co_await deliverNode(redis, claimed, edge, outcomes, notifyNode);
    } else {
        ruvia::task_group nodes(redis.worker());
        std::exception_ptr failure;
        try {
            for (std::size_t first = 0; first < edge.size();) {
                auto end = first + 1;
                while (end < edge.size() && edge[end].first == edge[first].first) {
                    ++end;
                }
                nodes.spawn(deliverNode(redis, claimed, std::span(edge).subspan(first, end - first), outcomes, notifyNode));
                first = end;
            }
        } catch (...) {
            failure = std::current_exception();
        }
        co_await nodes.join();
        if (failure) {
            std::rethrow_exception(failure);
        }
    }
    co_return outcomes;
}

std::string_view CommandDispatcher::expiredState(bool claimPersisted) noexcept {
    return claimPersisted ? "UNKNOWN" : "REJECTED";
}

ruvia::task<void> CommandDispatcher::discard(ruvia::web_worker_context& context, std::string_view id) {
    auto query = db(context).repository<Operation>().query_builder();
    query.select({
                     Operation::column<"queue_key">().select(),
                     { "payload", Operation::column<"payload">().to_expr().cast(Type::text) },
                 })
        .where(Operation::column<"id">() == id)
        .and_where(Operation::column<"queue_kind">() == "list")
        .and_where(Operation::column<"sent_at">().is_null())
        .and_where(Operation::column<"completed_at">().is_not_null());
    const auto rows = co_await query.get_raw_many();
    if (rows.empty()) {
        co_return;
    }
    const auto row = rows.front();
    const auto frame = edgeFrame(row[1].raw_text().value());
    if (!frame.empty()) {
        // 只按原始字节删除本命令。与网关取件并发、重复处理和清空队列都安全。
        (void)co_await redis(context).lrem(row[0].raw_text().value(), 0, frame);
    }
}

namespace {

ruvia::task<Settlement> claimAndDeliver(ruvia::web_worker_context& context, ruvia::db_executor database, ruvia::stop_token stop, Devices devices) {
    Settlement batch;
    const auto claim = claimCommandsQuery(database.repository<Operation>(), devices);
    const auto claimed = co_await claim.get_many<persistence::ClaimedCommand>();
    if (claimed.empty() || stop.stop_requested()) {
        co_return batch;
    }
    // 认领已持久化才允许移交。即使响应丢失也不重新执行 DISPATCHING。
    batch.ids.reserve(claimed.size() * (ruvia::uuid::text_size + 1));
    for (const auto& row : claimed) {
        if (!batch.ids.empty()) {
            batch.ids.push_back(',');
        }
        batch.ids += row.get<"id">();
        batch.edge |= row.get<"queue_kind">() == "list";
    }
    common::changed(context, message::live::topic::kCommand, batch.ids);
    const auto& identity = context.worker_state<std::optional<common::WorkerIdentity>>().value();
    const auto client = redis(context).with_options({ .timeout_ = 2s, .stop_token_ = stop });
    batch.outcomes = co_await detail::deliverClaimedCommands(client, commandsFor(context), identity.instanceId, claimed.rows(), [&context](std::string_view node) {
        edge::dispatch::notifyNode(context, node, edge::Queue::Command);
    });
    co_return batch;
}

// 本地按认领顺序移交，避免后批越过同一节点尚未入队的前批。结算不再持有
// 物理帧，独立并发、完成即补位；在途与退避合计不得超过容量。
struct DispatchWindow final {
    static constexpr std::size_t kCapacity = 256;
    static constexpr std::size_t kConcurrentWrites = 4;

    ruvia::web_worker_context& context;
    ruvia::db_executor database;
    Local& local;
    infra::WakeLatch& wake;
    ruvia::stop_token stop;
    std::size_t active{};
    std::size_t inFlight{};
    std::deque<Settlement> deferred{};

    void postpone(Settlement batch) {
        const auto retryAt = ruvia::deadline_after(kRetry);
        if (batch.outcomes.size() == 1) {
            batch.retryAt = retryAt;
            deferred.push_back(std::move(batch));
            return;
        }
        // 一台设备失败，不能让同批的其他设备一直卡在 DISPATCHING。
        for (auto& outcome : batch.outcomes) {
            auto& retry = deferred.emplace_back();
            retry.ids = outcome.id;
            retry.edge = batch.edge;
            retry.retryAt = retryAt;
            retry.outcomes.push_back(std::move(outcome));
        }
    }

    ruvia::task<void> write(Settlement batch) {
        const auto count = batch.outcomes.size();
        try {
            co_await persistDispatchOutcomes(context, database, batch);
            // 后继可能由另一 Worker 在前项移交期间提交。必须在结算提交后复查。
            for (const auto& outcome : batch.outcomes) {
                local.dispatch.request(outcome.device);
            }
        } catch (const std::exception& error) {
            if (!stop.stop_requested() && !infra::workerCancelled(context, error)) {
                LOG_ERROR << "command dispatch settlement failed: " << error.what();
                postpone(std::move(batch));
            }
        }
        --active;
        inFlight -= count;
        wake.notify();
    }

    void start(ruvia::task_group& tasks, Settlement batch) {
        ++active;
        inFlight += batch.outcomes.size();
        tasks.spawn(write(std::move(batch)));
    }

    ruvia::task<void> run(ruvia::task_group& tasks) {
        std::array<ruvia::uuid, kClaimBatch> storage;
        bool freshFirst{};
        while (!stop.stop_requested()) {
            const auto available = kCapacity - deferred.size() - inFlight;
            const bool free = active < kConcurrentWrites;
            // 每次补位都直接查看通知内容，不能依赖进入 wait 才发现新设备。
            const auto now = Clock::now();
            auto next = free && available ? local.dispatch.next() : std::nullopt;
            const bool fresh = next && *next <= now;
            if (free && !deferred.empty() && deferred.front().retryAt <= now && !(freshFirst && fresh)) {
                auto batch = std::move(deferred.front());
                deferred.pop_front();
                start(tasks, std::move(batch));
                freshFirst = true;
                continue;
            }
            if (fresh) {
                freshFirst = false;
                const auto scope = local.dispatch.take(now, std::span(storage).first(std::min(available, kClaimBatch)));
                auto remaining = std::span(storage).first(scope.size());
                Settlement batch;
                try {
                    batch = co_await claimAndDeliver(context, database, stop, scope);
                    if (stop.stop_requested()) {
                        break;
                    }
                    if (batch.outcomes.size() == scope.size()) {
                        remaining = {};
                    } else if (!batch.outcomes.empty()) {
                        const auto removed = std::ranges::remove_if(remaining, [&](ruvia::uuid device) {
                            return std::ranges::find(batch.outcomes, device, &DispatchOutcome::device) != batch.outcomes.end();
                        });
                        remaining = remaining.first(static_cast<std::size_t>(removed.begin() - remaining.begin()));
                    }
                    if (!remaining.empty()) {
                        co_await retrySkipped(database, local, remaining);
                    }
                } catch (const std::exception& error) {
                    if (stop.stop_requested() || infra::workerCancelled(context, error)) {
                        break;
                    }
                    LOG_ERROR << "command claim failed: " << error.what();
                    const auto retry = ruvia::deadline_after(kRetry);
                    for (const auto device : remaining) {
                        local.dispatch.request(device, retry);
                    }
                }
                if (!batch.outcomes.empty()) {
                    start(tasks, std::move(batch));
                }
                continue;
            }
            if (free && !deferred.empty() && (!next || deferred.front().retryAt < *next)) {
                next = deferred.front().retryAt;
            }
            ruvia::operation_options options{ .stop_token_ = stop };
            if (next) {
                options.timeout_.emplace(*next);
            }
            const auto status = co_await wake.wait(std::move(options));
            if (status != ruvia::wait_status::value && status != ruvia::wait_status::timed_out) {
                break;
            }
        }
    }
};

ruvia::task<void> verifyCommit(ruvia::web_worker_context& context, ruvia::db_executor database, const collector::Commands::Verification& check) {
    // 新插入的行在 COMMIT 完成前不可见，先等原幂等事务退出。更新则以行锁为界；
    // 不在 WHERE 中过滤旧状态，否则 MVCC 可能在等待提交前就把它略过。
    const auto ids = message::live::splitIds(check.ids);
    const auto persisted = co_await database.in_transaction([&](ruvia::db_transaction& tx) -> ruvia::task<ruvia::db_rows> {
        if (!check.idempotencyLock.empty()) {
            co_await ruvia::pg_transaction(tx).advisory_lock(check.idempotencyLock, message::lock::kCommandIdempotencySeed);
        }
        auto query = tx.with_statement_policy(ruvia::db_statement_policy::unnamed_one_shot).repository<Operation>().query_builder();
        query.select({ Operation::column<"status">().select(), Operation::column<"device_id">().select() })
            .where(Operation::column<"id">().in(ids))
            .order_by(Operation::column<"id">().asc())
            .lock({ .mode_ = ruvia::db_row_lock::share });
        co_return co_await query.get_raw_many();
    });
    if (persisted.empty()) {
        co_return;
    }
    // 只使用原事务确实留下的设备。前项可能已经终结，也可能仍在等待失联的
    // 移交结果；后者只能恢复截止，不能重发已认领的操作。
    auto& local = localFor(context);
    for (const auto row : persisted) {
        const auto device = row[1].as<ruvia::uuid>().value();
        const auto status = row[0].raw_text().value();
        if (status != "DISPATCHING") {
            local.dispatch.request(device);
        }
        if (!message::command::terminalState(status)) {
            local.expiry.request(device);
        }
    }
    common::changed(context, message::live::topic::kCommand, check.ids);
    common::reportsReady(context);
    if (check.discard) {
        common::outboxReady(context);
    }
}

} // namespace

ruvia::task<void> CommandDispatcher::verify(ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop) {
    auto& local = localFor(context);
    const auto wake = local.verify.listen(context.worker());
    const auto database = databaseFor(context, stop);
    ready.markReady();
    while (!stop.stop_requested()) {
        const auto first = local.uncertain.begin();
        if (first == local.uncertain.end() || first->first > Clock::now()) {
            ruvia::operation_options wait{ .stop_token_ = stop };
            if (first != local.uncertain.end()) {
                wait.timeout_.emplace(first->first);
            }
            const auto status = co_await wake->wait(std::move(wait));
            if (status != ruvia::wait_status::value && status != ruvia::wait_status::timed_out) {
                break;
            }
            continue;
        }
        try {
            co_await verifyCommit(context, database, first->second);
            local.uncertain.erase(first);
        } catch (const std::exception& error) {
            if (stop.stop_requested() || infra::workerCancelled(context, error)) {
                break;
            }
            LOG_ERROR << "command commit verification failed: " << error.what();
            auto retry = local.uncertain.extract(first);
            retry.key() = ruvia::deadline_after(kRetry);
            local.uncertain.insert(std::move(retry));
        }
    }
}

ruvia::task<void> CommandDispatcher::settle(ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop) {
    auto& local = localFor(context);
    const auto wake = local.receipts.listen(context.worker());
    ready.markReady();
    while (context.worker().accepting()) {
        auto results = local.takeResults(Clock::now());
        if (results.empty()) {
            ruvia::operation_options options{ .stop_token_ = stop };
            if (const auto retry = local.nextRetry()) {
                options.timeout_.emplace(*retry);
            }
            const auto status = co_await wake->wait(std::move(options));
            if (status != ruvia::wait_status::value && status != ruvia::wait_status::timed_out) {
                break;
            }
            continue;
        }
        // 组件单独停止时排空已到达的回执；Worker 关闭会取消在途 I/O。
        const bool draining = stop.stop_requested();
        try {
            co_await ResultProjector::project(context, results, draining ? ruvia::stop_token{} : stop);
            commandsFor(context).settled(results);
        } catch (const std::exception& error) {
            local.retry(std::move(results), Clock::now());
            if (stop.stop_requested() || infra::workerCancelled(context, error)) {
                break;
            }
            LOG_ERROR << "command receipt settlement failed: " << error.what();
        }
    }
}

ruvia::task<void> CommandDispatcher::expire(ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop) {
    auto& local = localFor(context);
    const auto wake = local.expiry.listen(context.worker());
    const auto database = databaseFor(context, stop);
    if (commandsFor(context).recover()) {
        co_await recoverDevices(database, local);
    }
    ready.markReady();
    std::array<ruvia::uuid, kExpiryBatch> storage;
    std::vector<ruvia::uuid> due;
    while (!stop.stop_requested()) {
        const auto devices = local.expiry.take(Clock::now(), storage);
        if (devices.empty()) {
            ruvia::operation_options options{ .stop_token_ = stop };
            if (const auto next = local.expiry.next()) {
                options.timeout_.emplace(*next);
            }
            const auto status = co_await wake->wait(std::move(options));
            if (status != ruvia::wait_status::value && status != ruvia::wait_status::timed_out) {
                break;
            }
            continue;
        }
        try {
            auto query = deadlines(database.with_statement_policy(ruvia::db_statement_policy::unnamed_one_shot));
            query.and_where(Operation::column<"device_id">("o").in(devices));
            const auto rows = co_await query.get_raw_many();
            const auto now = Clock::now();
            due.clear();
            for (const auto row : rows) {
                const auto device = row[0].as<ruvia::uuid>().value();
                const auto delay = row[1].as<std::int64_t>().value();
                if (delay > 0) {
                    local.expiry.request(device, now + std::chrono::milliseconds(delay));
                } else {
                    due.push_back(device);
                }
            }
            if (!due.empty()) {
                const auto count = co_await commitTransitions(context, database, nullptr, due);
                // 消费后找下一条截止；全被行锁跳过时才退避。
                const auto next = count ? Clock::now() : ruvia::deadline_after(kContention);
                for (const auto device : due) {
                    local.expiry.request(device, next);
                }
            }
        } catch (const std::exception& error) {
            const auto retry = ruvia::deadline_after(kRetry);
            for (const auto device : devices) {
                local.expiry.request(device, retry);
            }
            if (stop.stop_requested() || infra::workerCancelled(context, error)) {
                break;
            }
            LOG_ERROR << "command expiry failed: " << error.what();
        }
    }
}

ruvia::task<void> CommandDispatcher::run(ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop) {
    auto& local = localFor(context);
    const auto wake = local.dispatch.listen(context.worker());
    ruvia::task_group tasks(context.worker());
    const ruvia::stop_group lifetime({ stop, tasks.token() });
    const auto token = lifetime.token();
    DispatchWindow window{ context, databaseFor(context, token), local, *wake, token };
    ready.markReady();

    std::exception_ptr failure;
    try {
        co_await window.run(tasks);
    } catch (...) {
        failure = std::current_exception();
    }
    tasks.request_stop();
    co_await tasks.join();
    if (failure) {
        std::rethrow_exception(failure);
    }
}

} // namespace service::command
