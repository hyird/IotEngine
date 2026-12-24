#include "service/features/command/dispatch/command_dispatcher.h"

#include <algorithm>
#include <array>
#include <cstdint>
#include <exception>
#include <memory>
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
#include <ruvia/worker_timer.h>

#include "service/common/command/command.message.h"
#include "service/common/live/change.port.h"
#include "service/common/types/uuid.h"
#include "service/common/worker/identity.h"
#include "service/features/command/command.entity.h"
#include "service/features/command/command_events.h"
#include "service/features/command/dispatch/command_dispatcher.internal.h"
#include "service/features/command/result/result_projector.h"
#include "service/features/edge/session/session.processor.h"
#include "service/infra/logging/log.h"
#include "service/infra/redis/commands.h"
#include "service/infra/worker/work_signal.h"
#include "service/modules/command/command.tables.entity.h"

namespace service::command {
namespace {

using Operation = entities::CommandOperationEntity;
using Type = ruvia::db_data_type;

using detail::DispatchOutcome;

// deadline 只存在于有投递信息的操作；无投递记录的状态行不参与认领、过期或唤醒。
auto activeDeliveries(ruvia::db_repository<Operation> operations) {
    auto builder = operations.query_builder("o");
    builder.where(Operation::column<"completed_at">("o").is_null())
        .and_where(Operation::column<"deadline">("o").is_not_null());
    return builder;
}

auto pendingDelivery() {
    return (Operation::column<"status">("o") == "ACCEPTED") && Operation::column<"claimed_at">("o").is_null();
}

// 一次原子认领，先按创建顺序锁定候选键，写入后再排序（RETURNING 不保证顺序）。
auto claimCommandsQuery(ruvia::db_repository<Operation> operations) {
    auto pending = activeDeliveries(operations);
    pending.select({ Operation::column<"id">("o").select() })
        .and_where(pendingDelivery())
        .and_where(Operation::column<"deadline">("o").to_expr() > ruvia::db_expr::now())
        .order_by(Operation::column<"created_at">("o").asc())
        .add_order_by(Operation::column<"id">("o").asc())
        .lock({ .mode_ = ruvia::db_row_lock::update, .skip_locked_ = true })
        .limit(16);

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

auto outcomeOperationsUpdate(ruvia::db_repository<Operation> operations, const std::vector<DispatchOutcome>& outcomes) {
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
    // 入队与记录结果之间可能已有回执或超时。此时只补投递时间，不覆盖终态。
    auto builder = operations.update_builder("o");
    builder.with("incoming", incoming, { .columns_ = columns })
        .set(Operation::column<"status">().set(ruvia::db_expr::case_when({ { dispatching, status } }, Operation::column<"status">("o").to_expr())))
        .set(Operation::column<"reason">().set(ruvia::db_expr::case_when({ { dispatching, ruvia::db_expr::table_column("incoming", "reason") } }, Operation::column<"reason">("o").to_expr())))
        .set(Operation::column<"completed_at">().set(ruvia::db_expr::case_when({ { published, Operation::column<"completed_at">("o").to_expr() } }, ruvia::db_expr::now())))
        .set(Operation::column<"dispatched_at">().set(ruvia::db_expr::case_when({ { published, ruvia::db_expr::coalesce({ Operation::column<"dispatched_at">("o").to_expr(), ruvia::db_expr::now() }) } }, Operation::column<"dispatched_at">("o").to_expr())));
    ruvia::pg_write_query_builder(builder)
        .update_from_cte("incoming")
        .builder()
        .where(Operation::column<"id">("o").to_expr() == ruvia::db_expr::table_column("incoming", "id"))
        .and_where(dispatching || (published && Operation::column<"dispatched_at">("o").is_null()));
    return builder;
}

auto overdueOperationsUpdate(ruvia::db_transaction& expiry) {
    auto due = activeDeliveries(expiry.repository<Operation>());
    due.select({ Operation::column<"id">("o").select(), Operation::column<"claimed_at">("o").select() })
        .and_where(Operation::column<"deadline">("o").to_expr() <= ruvia::db_expr::now())
        .order_by(Operation::column<"deadline">("o").asc())
        .add_order_by(Operation::column<"id">("o").asc())
        .lock({ .mode_ = ruvia::db_row_lock::update, .skip_locked_ = true })
        .limit(256);

    const auto unclaimed = Operation::column<"claimed_at">("due").is_null();
    const auto status = ruvia::db_expr::case_when({ { unclaimed, ruvia::db_expr::value(CommandDispatcher::expiredState(false)) } }, ruvia::db_expr::value(CommandDispatcher::expiredState(true)));
    const auto reason = ruvia::db_expr::case_when({ { unclaimed, ruvia::db_expr::value("dispatch_deadline_expired") } }, ruvia::db_expr::value("result_not_confirmed"));
    auto builder = expiry.repository<Operation>().update_builder("o");
    builder.set(Operation::column<"status">().set(status))
        .set(Operation::column<"reason">().set(reason))
        .set(Operation::column<"completed_at">().set_now());
    ruvia::pg_write_query_builder(builder)
        .update_from(due, "due")
        .builder()
        .where(Operation::column<"id">("o") == Operation::column<"id">("due"))
        .returning({ { "id", Operation::column<"id">("o").to_expr().cast(Type::text) } });
    return builder;
}

void deliverLocal(collector::Commands& commands, std::string_view instanceId, const persistence::ClaimedCommand& row, DispatchOutcome& outcome) {
    const auto worker = ruvia::parse_integer<std::size_t>(row.get<"queue_key">());
    const auto delivery = ruvia::parse_json<persistence::LocalDelivery>(row.get<"payload">());
    if (!worker || !delivery || delivery->get<"connectionId">().empty() || delivery->get<"sessionEpoch">() == 0) {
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

ruvia::task<void> persistDispatchOutcomes(ruvia::web_worker_context& context, const std::vector<DispatchOutcome>& outcomes, std::string_view claimedIds) {
    std::vector<std::string_view> unpublishedOpIds;
    for (const auto& outcome : outcomes) {
        if (outcome.status != "AWAITING_RESULT") {
            unpublishedOpIds.push_back(outcome.id);
        }
    }
    const auto database = db(context);
    if (unpublishedOpIds.empty()) {
        // 正常入队只需一次写入，不回传 ID，也不生成终态事件。
        const auto update = outcomeOperationsUpdate(database.repository<Operation>(), outcomes);
        if ((co_await update.execute()).affected_rows() != 0) {
            common::changed(context, message::live::topic::kCommand, claimedIds);
        }
        co_return;
    }
    const auto updated = co_await database.in_transaction([&](ruvia::db_transaction& update) -> ruvia::task<std::vector<std::string>> {
        auto outcomeBuilder = outcomeOperationsUpdate(update.repository<Operation>(), outcomes);
        // 只为本次确实改变了状态的命令写终态事件。
        outcomeBuilder.returning({ { "id", Operation::column<"id">("o").to_expr().cast(Type::text) } });
        auto changed = co_await outcomeBuilder.get_scalars<std::string>();
        std::erase_if(unpublishedOpIds, [&changed](std::string_view id) {
            return std::ranges::find(changed, id) == changed.end();
        });
        if (!unpublishedOpIds.empty()) {
            co_await appendUpdatedEvents(update, context.worker_state<common::UuidV7State>(), unpublishedOpIds);
        }
        co_return changed;
    });
    if (!updated.empty()) {
        common::changed(context, message::live::topic::kCommand, message::live::joinIds(updated));
    }
}

ruvia::task<void> expireOverdue(ruvia::web_worker_context& context) {
    const auto updated = co_await db(context).in_transaction([&context](ruvia::db_transaction& expiry) -> ruvia::task<std::vector<std::string>> {
        auto overdueBuilder = overdueOperationsUpdate(expiry);
        auto expired = co_await overdueBuilder.get_scalars<std::string>();
        if (!expired.empty()) {
            const std::vector<std::string_view> expiredIds(expired.begin(), expired.end());
            co_await appendUpdatedEvents(expiry, context.worker_state<common::UuidV7State>(), expiredIds);
        }
        co_return expired;
    });
    if (!updated.empty()) {
        common::changed(context, message::live::topic::kCommand, message::live::joinIds(updated));
    }
}

auto dispatchDelayQuery(ruvia::web_worker_context& context) {
    // 只有最近截止时间已到才开过期事务。待认领命令缩短休眠，不掩盖已过期的命令。
    const auto operations = db(context).repository<Operation>();
    auto pending = activeDeliveries(operations);
    pending.select({ Operation::column<"id">("o").select() }).and_where(pendingDelivery());
    auto nearest = activeDeliveries(operations);
    nearest.select({ Operation::column<"deadline">("o").select() }).order_by(Operation::column<"deadline">("o").asc()).limit(1);
    const auto delayMs = ruvia::pg_expr::extract(ruvia::pg_date_part::epoch, nearest.subquery() - ruvia::pg_expr::clock_timestamp()) * 1000;
    auto builder = operations.query_builder();
    const auto retry = ruvia::db_expr::case_when({ { pending.exists(), ruvia::db_expr::value(25).cast(Type::big_int) } }, ruvia::db_expr::null());
    builder.from_nothing().select(ruvia::db_expr::least({ ruvia::db_expr::call("ceil", { delayMs }).cast(Type::big_int), retry }), "delay");
    return builder;
}

} // namespace

ruvia::task<detail::DispatchResult> detail::deliverClaimedCommands(const ruvia::redis_executor& redis, collector::Commands& commands, std::string_view instanceId, std::span<const persistence::ClaimedCommand> claimed) {
    DispatchResult result;
    result.outcomes.reserve(claimed.size());
    std::vector<std::pair<std::string_view, std::size_t>> edge;
    for (const auto& row : claimed) {
        auto& outcome = result.outcomes.emplace_back(DispatchOutcome{ .id = row.get<"id">() });
        if (row.get<"queue_kind">() == "local") {
            deliverLocal(commands, instanceId, row, outcome);
        } else {
            edge.emplace_back(row.get<"queue_key">(), result.outcomes.size() - 1);
        }
    }

    // 同一节点按认领顺序写入，只发一个唤醒；限额变化时不能跨越边界合批。
    std::ranges::sort(edge);
    constexpr std::size_t kMaxBatchBytes = 256 * 1024;
    for (std::size_t first = 0; first < edge.size();) {
        const auto [key, index] = edge[first];
        const auto maximum = claimed[index].get<"max_length">();
        std::size_t end = first + 1;
        auto bytes = claimed[index].get<"payload">().size();
        while (end < edge.size() && edge[end].first == key) {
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
            auto values = ruvia::parse_json<ruvia::model_array<ruvia::model_string>>(claimed[position].get<"payload">());
            if (!values || values->size() != 1) {
                result.outcomes[position].failure = "invalid command list payload";
                continue;
            }
            auto wire = std::move((*values)[0]).take_string();
            const auto size = ruvia::decode_hex(wire, std::as_writable_bytes(std::span(wire)));
            if (!size || *size == 0) {
                result.outcomes[position].failure = "invalid command payload";
                continue;
            }
            wire.resize(*size);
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
                result.outcomes[position].failure = error.what();
            }
            continue;
        }
        for (std::size_t offset = 0; offset < valid.size(); ++offset) {
            const auto position = valid[offset];
            auto& outcome = result.outcomes[position];
            if (offset >= accepted) {
                outcome.status = "REJECTED";
                outcome.failure = "queue_capacity_exceeded";
                continue;
            }
            outcome.status = "AWAITING_RESULT";
            const auto& node = claimed[position].get<"node_id">();
            if (std::ranges::find(result.wakeNodes, node) == result.wakeNodes.end()) {
                result.wakeNodes.push_back(node);
            }
        }
    }
    co_return result;
}

std::string_view CommandDispatcher::expiredState(bool claimPersisted) noexcept {
    return claimPersisted ? "UNKNOWN" : "REJECTED";
}

// 先提交认领，再移交所有权。进程重启或提交响应不确定时，已认领命令只参与过期处理。
ruvia::task<std::optional<std::chrono::milliseconds>> CommandDispatcher::dispatch(ruvia::web_worker_context& context, ruvia::stop_token stop) {
    const auto claim = claimCommandsQuery(db(context).repository<Operation>());
    const auto claimed = co_await claim.get_many<persistence::ClaimedCommand>();
    if (!claimed.empty()) {
        std::string claimedIds;
        claimedIds.reserve(claimed.size() * (ruvia::uuid::text_size + 1));
        for (const auto& row : claimed) {
            if (!claimedIds.empty()) {
                claimedIds.push_back(',');
            }
            claimedIds += row.get<"id">();
        }
        common::changed(context, message::live::topic::kCommand, claimedIds);
        if (stop.stop_requested()) {
            co_return std::nullopt;
        }
        const auto& identity = context.worker_state<std::optional<common::WorkerIdentity>>().value();
        auto& commands = *context.worker_state<std::shared_ptr<collector::Commands>>();
        const auto result = co_await detail::deliverClaimedCommands(redis(context), commands, identity.instanceId, claimed.rows());
        if (!context.worker().accepting()) {
            co_return std::nullopt;
        }
        for (const auto node : result.wakeNodes) {
            edge::dispatch::notifyNode(context, node);
        }
        // 此后仅重试幂等的数据库结算，保留原条目和顺序，不能回到物理下发。
        for (;;) {
            try {
                co_await persistDispatchOutcomes(context, result.outcomes, claimedIds);
                break;
            } catch (const std::exception& error) {
                if (stop.stop_requested()) {
                    throw;
                }
                LOG_ERROR << "command dispatch settlement failed: " << error.what();
            }
            if (co_await ruvia::sleep_for(context.worker(), std::chrono::milliseconds(250), stop) != ruvia::sleep_status::elapsed) {
                co_return std::nullopt;
            }
        }
    }
    if (stop.stop_requested()) {
        co_return std::nullopt;
    }
    auto delayQueryBuilder = dispatchDelayQuery(context);
    auto delay = co_await delayQueryBuilder.get_scalar<std::int64_t>();
    if (delay && *delay <= 0 && !stop.stop_requested()) {
        co_await expireOverdue(context);
        if (!stop.stop_requested()) {
            delay = co_await delayQueryBuilder.get_scalar<std::int64_t>();
        }
    }
    if (!delay) {
        co_return std::nullopt;
    }
    co_return std::chrono::milliseconds(std::max<std::int64_t>(25, *delay));
}

ruvia::task<void> CommandDispatcher::run(ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop) {
    auto& commands = *context.worker_state<std::shared_ptr<collector::Commands>>();
    auto& uuidState = context.worker_state<common::UuidV7State>();
    auto& work = commands.dispatch;
    infra::WorkSignal::Waiter waiter(work.signal, context.worker());
    ready.markReady();

    std::optional<std::chrono::steady_clock::time_point> deadline;
    // 组件单独停止时仍可排空回执；Worker 关闭后，已认领但未确认的命令由原截止时间收口。
    while (co_await waiter.next(stop, deadline) || (stop.stop_requested() && context.worker().accepting() && waiter.tryTake())) {
        // 挂起结算期间提交的新请求由触发它的 Worker 在下一批认领。
        const bool requested = commands.takeDispatchRequest();
        auto& results = work.receipts;
        if (results.empty()) {
            results = commands.takeResults();
        }
        while (!results.empty()) {
            std::string ids;
            for (;;) {
                try {
                    ids = co_await ResultProjector::project(ruvia::db(context), uuidState, results);
                    break;
                } catch (const std::exception& error) {
                    if (infra::workerCancelled(context, error)) {
                        commands.notifyDispatch();
                        co_return;
                    }
                    LOG_ERROR << "command receipt settlement failed: " << error.what();
                }
                if (co_await ruvia::sleep_for(context.worker(), std::chrono::milliseconds(250), stop) != ruvia::sleep_status::elapsed) {
                    commands.notifyDispatch();
                    co_return;
                }
            }
            commands.settled(results);
            results.clear();
            if (!ids.empty()) {
                common::changed(context, message::live::topic::kCommand, ids);
            }
            if (!stop.stop_requested() || !context.worker().accepting()) {
                break;
            }
            results = commands.takeResults();
        }
        if (stop.stop_requested()) {
            if (requested) {
                commands.notifyDispatch();
            } else if (work.deadline) {
                work.signal.request();
            }
            co_return;
        }

        deadline = work.deadline;
        if (requested || (deadline && std::chrono::steady_clock::now() >= *deadline)) {
            try {
                const auto delay = co_await dispatch(context, stop);
                deadline = delay ? std::optional(ruvia::deadline_after(*delay)) : std::nullopt;
            } catch (const std::exception& error) {
                if (infra::workerCancelled(context, error)) {
                    commands.notifyDispatch();
                    co_return;
                }
                LOG_ERROR << "command processing failed: " << error.what();
                deadline = ruvia::deadline_after(std::chrono::milliseconds(250));
            }
            if (stop.stop_requested()) {
                commands.notifyDispatch();
            }
            work.deadline = deadline;
        }
    }
}

} // namespace service::command
