#include "service/features/command/dispatch/command_dispatcher.h"

#include <algorithm>
#include <array>
#include <cstdint>
#include <exception>
#include <set>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include <ruvia/db_installer.h>
#include <ruvia/db_pg_repository.h>
#include <ruvia/db_repository.h>
#include <ruvia/model_json.h>

#include "service/common/types/uuid.h"
#include "service/common/worker/identity.h"
#include "service/features/command/command.entity.h"
#include "service/features/command/command_events.h"
#include "service/features/edge/session/session.processor.h"
#include "service/features/live/live.processor.h"
#include "service/infra/redis/commands.h"
#include "service/modules/command/command.tables.entity.h"
#include "service/utils/hex.h"

namespace service::command {
namespace {

using Operation = entities::CommandOperationEntity;
using Type = ruvia::db_data_type;
using ClaimedCommands = ruvia::entity_rows<persistence::ClaimedCommand>;

struct DispatchOutcome final {
    std::string_view id;
    std::string_view nodeId;
    std::string_view status;
    std::string failure;
    bool published{ false };
};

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
        });

    auto result = operations.query_builder("claimed");
    result.with("pending", pending).with("claimed", claim).from_cte("claimed").select({
                                                                                          { "id", Operation::column<"id">("claimed").to_expr().cast(Type::text) },
                                                                                          Operation::column<"queue_key">("claimed").select(),
                                                                                          Operation::column<"queue_kind">("claimed").select(),
                                                                                          { "payload", Operation::column<"payload">("claimed").to_expr().cast(Type::text) },
                                                                                          Operation::column<"node_id">("claimed").coalesce_text(),
                                                                                          Operation::column<"max_length">("claimed").select(),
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
    // Redis 入队与记录结果之间可能已有回执或超时。此时只补投递时间，不覆盖终态。
    auto builder = operations.update_builder("o");
    builder.with("incoming", incoming, { .columns_ = columns })
        .set(Operation::column<"status">().set(ruvia::db_expr::case_when({ { dispatching, status } }, Operation::column<"status">("o").to_expr())))
        .set(Operation::column<"reason">().set(ruvia::db_expr::case_when({ { dispatching, ruvia::db_expr::table_column("incoming", "reason") } }, Operation::column<"reason">("o").to_expr())))
        .set(Operation::column<"completed_at">().set(ruvia::db_expr::case_when({ { published, Operation::column<"completed_at">("o").to_expr() } }, ruvia::db_expr::now())))
        .set(Operation::column<"dispatched_at">().set(ruvia::db_expr::case_when({ { published, ruvia::db_expr::now() } }, Operation::column<"dispatched_at">("o").to_expr())));
    ruvia::pg_write_query_builder(builder)
        .update_from_cte("incoming")
        .builder()
        .where(Operation::column<"id">("o").to_expr() == ruvia::db_expr::table_column("incoming", "id"))
        .and_where(dispatching || published);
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

ruvia::task<std::vector<DispatchOutcome>> deliverClaimedCommands(ruvia::web_worker_context& context, const ClaimedCommands& claimed) {
    std::vector<DispatchOutcome> outcomes;
    outcomes.reserve(claimed.size());
    for (const auto& row : claimed) {
        std::string failure;
        bool published = false;
        try {
            auto payload = ruvia::parse_json<ruvia::model_array<ruvia::model_string>>(row.get<"payload">());
            if (!payload.has_value()) {
                throw std::runtime_error("invalid command payload");
            }
            auto& values = payload.value();
            PendingDispatch item;
            item.task.messageId = row.get<"id">();
            const bool list = row.get<"queue_kind">() == "list";
            if (list) {
                if (values.size() != 1) {
                    throw std::runtime_error("invalid command list payload");
                }
                const auto bytes = utils::fromHex(values[0].view());
                item.listPayload.assign(reinterpret_cast<const char*>(bytes.data()), bytes.size());
            } else {
                if (values.size() % 2 != 0) {
                    throw std::runtime_error("invalid command stream payload");
                }
                item.streamFields.reserve(values.size() / 2);
                for (std::size_t index = 0; index < values.size(); index += 2) {
                    item.streamFields.push_back({ std::move(values[index]).take_string(), std::move(values[index + 1]).take_string() });
                }
            }
            published = co_await CommandDispatcher::enqueue(redis(context), context.worker_state<std::optional<common::WorkerIdentity>>().value().channels, row.get<"queue_key">(), list ? PendingQueueKind::List : PendingQueueKind::Stream, std::span{ &item, 1 }, static_cast<std::size_t>(row.get<"max_length">()));
            if (!published) {
                failure = "queue_capacity_exceeded";
            }
        } catch (const std::exception& error) {
            failure = error.what();
        }
        // A known capacity rejection is safe to report as rejected. Other failures can
        // occur after Redis committed the enqueue, so the outcome must stay unknown.
        const std::string_view next = published ? "AWAITING_RESULT" : failure == "queue_capacity_exceeded" ? "REJECTED"
                                                                                                           : "UNKNOWN";
        outcomes.push_back({ row.get<"id">(), row.get<"node_id">(), next, std::move(failure), published });
    }
    co_return outcomes;
}

ruvia::task<void> persistDispatchOutcomes(ruvia::web_worker_context& context, const std::vector<DispatchOutcome>& outcomes) {
    std::vector<std::string_view> unpublishedOpIds;
    for (const auto& outcome : outcomes) {
        if (!outcome.published) {
            unpublishedOpIds.push_back(outcome.id);
        }
    }
    if (unpublishedOpIds.empty()) {
        auto outcomeBuilder = outcomeOperationsUpdate(db(context).repository<Operation>(), outcomes);
        (void)co_await outcomeBuilder.execute();
    } else {
        co_await db(context).in_transaction([&](ruvia::db_transaction& update) -> ruvia::task<void> {
            auto outcomeBuilder = outcomeOperationsUpdate(update.repository<Operation>(), outcomes);
            // 只为本次确实改变了状态的命令写终态事件。
            outcomeBuilder.returning({ { "id", Operation::column<"id">("o").to_expr().cast(Type::text) } });
            const auto changed = co_await outcomeBuilder.get_scalars<std::string>();
            std::erase_if(unpublishedOpIds, [&changed](std::string_view id) {
                return std::ranges::find(changed, id) == changed.end();
            });
            if (!unpublishedOpIds.empty()) {
                co_await appendUpdatedEvents(update, context.worker_state<common::UuidV7State>(), unpublishedOpIds);
            }
        });
    }
    co_await service::live::notifyOutboxIfWorker(context);
    for (const auto& outcomeItem : outcomes) {
        if (outcomeItem.published && !outcomeItem.nodeId.empty()) {
            co_await edge::dispatch::notifyNode(redis(context), context.worker_state<std::optional<common::WorkerIdentity>>().value().channels, outcomeItem.nodeId);
        }
    }
}

ruvia::task<void> expireOverdue(ruvia::web_worker_context& context) {
    const bool changed = co_await db(context).in_transaction([&context](ruvia::db_transaction& expiry) -> ruvia::task<bool> {
        auto overdueBuilder = overdueOperationsUpdate(expiry);
        auto expired = co_await overdueBuilder.get_scalars<std::string>();
        if (expired.empty()) {
            co_return false;
        }
        const std::vector<std::string_view> expiredIds(expired.begin(), expired.end());
        co_await appendUpdatedEvents(expiry, context.worker_state<common::UuidV7State>(), expiredIds);
        co_return true;
    });
    if (changed) {
        co_await service::live::notifyOutboxIfWorker(context);
    }
}

auto dispatchDelayQuery(ruvia::web_worker_context& context) {
    // 有待认领命令时 EXISTS 命中即返回；否则只按最近截止唤醒，无在途命令时只等通知。
    const auto operations = db(context).repository<Operation>();
    auto pending = activeDeliveries(operations);
    pending.select({ Operation::column<"id">("o").select() }).and_where(pendingDelivery());
    auto nearest = activeDeliveries(operations);
    nearest.select({ Operation::column<"deadline">("o").select() }).order_by(Operation::column<"deadline">("o").asc()).limit(1);
    const auto delayMs = ruvia::pg_expr::extract(ruvia::pg_date_part::epoch, nearest.subquery() - ruvia::pg_expr::clock_timestamp()) * 1000;
    auto builder = operations.query_builder();
    builder.from_nothing().select(ruvia::db_expr::case_when({ { pending.exists(), ruvia::db_expr::value(0).cast(Type::big_int) } }, ruvia::db_expr::call("ceil", { delayMs }).cast(Type::big_int)), "delay");
    return builder;
}

} // namespace

std::string_view CommandDispatcher::expiredState(bool claimPersisted) noexcept {
    return claimPersisted ? "UNKNOWN" : "REJECTED";
}

ruvia::task<bool> CommandDispatcher::enqueue(const ruvia::redis_executor& redis, const message::RedisChannelScope& scope, std::string_view queueKey, PendingQueueKind kind, std::span<const PendingDispatch> dispatches, std::size_t maxLength) {
    if (queueKey.empty() || dispatches.empty() || maxLength == 0) {
        throw std::invalid_argument("pending command batch is incomplete");
    }
    std::set<std::string_view> commandIds;
    const auto capacity = std::to_string(maxLength);
    const auto count = std::to_string(dispatches.size());
    std::vector<std::string> fieldCounts;
    if (kind == PendingQueueKind::Stream) {
        fieldCounts.reserve(dispatches.size());
    }
    std::vector<std::string_view> arguments{ kind == PendingQueueKind::Stream ? "stream" : "list", capacity, count };
    for (const auto& dispatch : dispatches) {
        if (dispatch.task.messageId.empty() ||
            !commandIds.emplace(dispatch.task.messageId).second) {
            throw std::invalid_argument("pending command identity is invalid");
        }
        if (kind == PendingQueueKind::Stream) {
            if (dispatch.streamFields.empty()) {
                throw std::invalid_argument("empty command payload");
            }
            arguments.push_back(fieldCounts.emplace_back(std::to_string(dispatch.streamFields.size() * 2)));
            for (const auto& field : dispatch.streamFields) {
                arguments.push_back(field.name);
                arguments.push_back(field.value);
            }
        } else {
            if (dispatch.listPayload.empty()) {
                throw std::invalid_argument("empty command payload");
            }
            arguments.emplace_back("1");
            arguments.push_back(dispatch.listPayload);
        }
    }
    const auto inputChannel = kind == PendingQueueKind::Stream ? message::consumer::inputChannel(scope, queueKey) : std::string{};
    const std::string_view keyViews[]{ queueKey, inputChannel };
    static const ruvia::redis_script script{ persistence::kPendingBatchDispatchScript };
    const auto reply = co_await redis.eval_script(script, keyViews, arguments);
    if (reply.kind() == ruvia::redis_value::kind_type::integer && reply.integer() == 0) {
        co_return false;
    }
    if (reply.kind() != ruvia::redis_value::kind_type::integer ||
        reply.integer() != static_cast<std::int64_t>(dispatches.size())) {
        infra::redis::throwReplyError("dispatch pending command batch", reply);
    }
    co_return true;
}

// Claim is committed BEFORE touching the physical delivery path. A crashed or ambiguous
// attempt is never replayed automatically: old EdgeNode cannot promise durable deduplication.
ruvia::task<std::optional<std::chrono::milliseconds>> CommandDispatcher::dispatch(ruvia::web_worker_context& context) {
    auto claim = claimCommandsQuery(db(context).repository<Operation>());
    const auto claimed = co_await claim.get_many<persistence::ClaimedCommand>();
    if (!claimed.empty()) {
        co_await service::live::notifyOutboxIfWorker(context);
        const auto outcomes = co_await deliverClaimedCommands(context, claimed);
        co_await persistDispatchOutcomes(context, outcomes);
    }
    co_await expireOverdue(context);
    auto delayQueryBuilder = dispatchDelayQuery(context);
    const auto delay = co_await delayQueryBuilder.get_scalar<std::int64_t>();
    if (!delay) {
        co_return std::nullopt;
    }
    co_return std::chrono::milliseconds(std::max<std::int64_t>(25, *delay));
}

} // namespace service::command
