#include "service/features/command/dispatch/command_dispatcher.h"

#include <array>
#include <cstdint>
#include <exception>
#include <set>
#include <stdexcept>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/db_pg_repository.h>
#include <ruvia/db_repository.h>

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

using Attempt = entities::CommandAttemptEntity;
using Operation = entities::CommandOperationEntity;
using Type = ruvia::db_data_type;
using ClaimedAttempts = ruvia::entity_rows<Attempt>;

struct DispatchOutcome final {
    std::string_view id;
    std::string_view nodeId;
    std::string_view status;
    std::string failure;
    bool published{ false };
};

std::vector<std::string_view> claimedOperationIds(const ClaimedAttempts& claimed) {
    std::vector<std::string_view> ids;
    ids.reserve(claimed.size());
    for (const auto& row : claimed) {
        ids.push_back(row.get<"operation_id">());
    }
    return ids;
}

// 查询组合放在普通函数中，协程只负责等待执行：MSVC 14.5x 对含大量临时表达式的协程
// 无法完成对称转移所需的尾调用（C4737）。builder 入口同步复制借用的锁表与列名。
auto pendingAttemptsQuery(ruvia::db_transaction& tx) {
    auto pendingBuilder = tx.repository<Attempt>().query_builder("a");
    const std::array<ruvia::borrowed_text, 2> lockedTables{ { "a", "o" } };
    pendingBuilder.select({ { "operation_id", Attempt::column<"operation_id">("a").to_expr().cast(ruvia::db_data_type::text) }, Attempt::column<"queue_key">("a").select(), Attempt::column<"queue_kind">("a").select(), Attempt::column<"node_id">("a").select(), Attempt::column<"max_length">("a").select() })
        .join<Operation>(ruvia::db_join_type::inner, "o", Operation::column<"id">("o") == Attempt::column<"operation_id">("a"))
        .and_where(Attempt::column<"claimed_at">("a").is_null())
        .and_where(Attempt::column<"deadline">("a").to_expr() > ruvia::db_expr::now())
        .and_where(Operation::column<"status">("o") == "ACCEPTED")
        .add_order_by(Operation::column<"created_at">("o").asc());
    ruvia::pg_query_builder(pendingBuilder).lock({ .mode_ = ruvia::pg_row_lock::update, .skip_locked_ = true, .tables_ = lockedTables }).builder().limit(16);
    return pendingBuilder;
}

auto claimAttemptsUpdate(ruvia::db_transaction& tx, const std::vector<std::string_view>& claimedIds) {
    auto claimBuilder = tx.repository<Attempt>().update_builder();
    claimBuilder
        .set(Attempt::column<"claimed_at">().set_now())
        .and_where(Attempt::column<"operation_id">().in(claimedIds));
    return claimBuilder;
}

auto claimOperationsUpdate(ruvia::db_transaction& tx, const std::vector<std::string_view>& claimedIds) {
    auto operationBuilder = tx.repository<Operation>().update_builder();
    operationBuilder
        .set(Operation::column<"status">().set("DISPATCHING"))
        .and_where(Operation::column<"id">().in(claimedIds));
    return operationBuilder;
}

auto attemptPayloadsQuery(ruvia::web_worker_context& context, const ClaimedAttempts& claimed) {
    auto payloadBuilder = db(context).repository<Attempt>().query_builder("a");
    const std::array<ruvia::pg_source_column, 2> sourceColumns{ { { .name_ = "value" }, { .name_ = "idx" } } };
    ruvia::pg_query_builder(payloadBuilder
                                .select({ { "op_id", (Attempt::column<"operation_id">("a").to_expr()).cast(Type::text) }, { "value", ruvia::db_expr::table_column("p", "value") } }))
        .join_function(ruvia::pg_join_type::cross, ruvia::db_expr::call("jsonb_array_elements_text", { Attempt::column<"payload">("a").to_expr() }), "p", {}, { .with_ordinality_ = true, .columns_ = sourceColumns })
        .builder()
        .and_where(Attempt::column<"operation_id">("a").in(claimedOperationIds(claimed)))
        .add_order_by(Attempt::column<"operation_id">("a").asc())
        .add_order_by(ruvia::db_expr::table_column("p", "idx"));
    return payloadBuilder;
}

auto outcomeOperationsUpdate(ruvia::db_transaction& update, const std::vector<DispatchOutcome>& outcomes) {
    const auto opIdCol = ruvia::db_expr::column(Operation::column<"id">().name());
    std::vector<ruvia::db_case_branch> statusBranches;
    std::vector<ruvia::db_case_branch> reasonBranches;
    std::vector<std::string_view> opIds;
    statusBranches.reserve(outcomes.size());
    reasonBranches.reserve(outcomes.size());
    opIds.reserve(outcomes.size());
    for (const auto& outcomeItem : outcomes) {
        const auto opUuid = ruvia::db_expr::value(outcomeItem.id).cast(Type::uuid);
        statusBranches.emplace_back(opIdCol == opUuid, ruvia::db_expr::value(outcomeItem.status));
        reasonBranches.emplace_back(opIdCol == opUuid, ruvia::db_expr::value(outcomeItem.failure));
        opIds.push_back(outcomeItem.id);
    }
    const auto statusExpr = ruvia::db_expr::case_when(statusBranches);
    auto outcomeBuilder = update.repository<Operation>().update_builder();
    outcomeBuilder
        .set(Operation::column<"status">().set(statusExpr))
        .set(Operation::column<"reason">().set(ruvia::db_expr::case_when(reasonBranches)))
        .set(Operation::column<"completed_at">().set(ruvia::db_expr::case_when({ { statusExpr == ruvia::db_expr::value("AWAITING_RESULT"), ruvia::db_expr::null() } }, ruvia::db_expr::now())))
        .and_where(Operation::column<"id">().in(opIds))
        .and_where(ruvia::db_expr::column(Operation::column<"status">().name()) == ruvia::db_expr::value("DISPATCHING"));
    return outcomeBuilder;
}

auto dispatchedAttemptsUpdate(ruvia::db_transaction& update, const std::vector<std::string_view>& publishedOpIds) {
    auto dispatchedBuilder = update.repository<Attempt>().update_builder();
    dispatchedBuilder
        .set(Attempt::column<"dispatched_at">().set_now())
        .and_where(Attempt::column<"operation_id">().in(publishedOpIds));
    return dispatchedBuilder;
}

auto overdueOperationsUpdate(ruvia::db_transaction& expiry) {
    const auto unclaimed = Attempt::column<"claimed_at">("a").is_null();
    const auto status = ruvia::db_expr::case_when({ { unclaimed, ruvia::db_expr::value(CommandDispatcher::expiredState(false)) } }, ruvia::db_expr::value(CommandDispatcher::expiredState(true)));
    const auto reason = ruvia::db_expr::case_when({ { unclaimed, ruvia::db_expr::value("dispatch_deadline_expired") } }, ruvia::db_expr::value("result_not_confirmed"));
    auto builder = expiry.repository<Operation>().update_builder("o");
    builder.set(Operation::column<"status">().set(status))
        .set(Operation::column<"reason">().set(reason))
        .set(Operation::column<"completed_at">().set_now());
    ruvia::pg_write_query_builder(builder).update_from<Attempt>("a").builder().and_where(Operation::column<"id">("o") == Attempt::column<"operation_id">("a")).and_where(Attempt::column<"deadline">("a").to_expr() <= ruvia::db_expr::now()).and_where(Operation::column<"status">("o").in({ "ACCEPTED", "DISPATCHING", "AWAITING_RESULT" })).returning({ { "id", Operation::column<"id">("o").to_expr().cast(Type::text) } });
    return builder;
}

ruvia::task<ClaimedAttempts> claimPendingAttempts(ruvia::web_worker_context& context) {
    auto attempts = co_await db(context).in_transaction([](ruvia::db_transaction& tx) -> ruvia::task<ClaimedAttempts> {
        auto pendingBuilder = pendingAttemptsQuery(tx);
        auto claimed = co_await pendingBuilder.get_many();
        const auto claimedIds = claimedOperationIds(claimed);
        if (!claimedIds.empty()) {
            auto claimBuilder = claimAttemptsUpdate(tx, claimedIds);
            (void)co_await claimBuilder.execute();
            auto operationBuilder = claimOperationsUpdate(tx, claimedIds);
            (void)co_await operationBuilder.execute();
        }
        co_return claimed;
    });
    if (!attempts.empty()) {
        co_await service::live::notifyOutboxIfWorker(context);
    }
    co_return attempts;
}

ruvia::task<std::vector<DispatchOutcome>> deliverClaimedAttempts(ruvia::web_worker_context& context, const ClaimedAttempts& claimed) {
    std::unordered_map<std::string, std::vector<std::string>> payloadsByOp;
    payloadsByOp.reserve(claimed.size());
    auto payloadBuilder = attemptPayloadsQuery(context, claimed);
    for (auto rows = co_await payloadBuilder.get_many<persistence::AttemptPayload>(); auto& row : rows) {
        auto& values = payloadsByOp[std::move(row).take<"op_id">()];
        values.push_back(row.is_null<"value">() ? std::string{} : std::move(row).take<"value">());
    }

    std::vector<DispatchOutcome> outcomes;
    outcomes.reserve(claimed.size());
    for (const auto& row : claimed) {
        std::string failure;
        bool published = false;
        try {
            const auto it = payloadsByOp.find(row.get<"operation_id">());
            std::vector<std::string> emptyValues;
            auto& values = it != payloadsByOp.end() ? it->second : emptyValues;
            PendingDispatch item;
            item.task.messageId = row.get<"operation_id">();
            const bool list = row.get<"queue_kind">() == "list";
            if (list) {
                if (values.empty()) {
                    throw std::runtime_error("command list payload is empty");
                }
                const auto bytes = utils::fromHex(values.front());
                item.listPayload.assign(reinterpret_cast<const char*>(bytes.data()), bytes.size());
            } else {
                item.streamFields.reserve(values.size() / 2);
                for (std::size_t index = 0; index + 1 < values.size(); index += 2) {
                    item.streamFields.push_back({ std::move(values[index]), std::move(values[index + 1]) });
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
        outcomes.push_back({ row.get<"operation_id">(), row.get<"node_id">(), next, std::move(failure), published });
    }
    co_return outcomes;
}

ruvia::task<void> persistDispatchOutcomes(ruvia::web_worker_context& context, const std::vector<DispatchOutcome>& outcomes) {
    std::vector<std::string_view> publishedOpIds;
    std::vector<std::string_view> unpublishedOpIds;
    publishedOpIds.reserve(outcomes.size());
    for (const auto& outcome : outcomes) {
        (outcome.published ? publishedOpIds : unpublishedOpIds).push_back(outcome.id);
    }
    co_await db(context).in_transaction([&](ruvia::db_transaction& update) -> ruvia::task<void> {
        auto outcomeBuilder = outcomeOperationsUpdate(update, outcomes);
        (void)co_await outcomeBuilder.execute();
        if (!publishedOpIds.empty()) {
            auto dispatchedBuilder = dispatchedAttemptsUpdate(update, publishedOpIds);
            (void)co_await dispatchedBuilder.execute();
        }
        if (!unpublishedOpIds.empty()) {
            co_await appendUpdatedEvents(update, context.worker_state<common::UuidV7State>(), unpublishedOpIds);
        }
    });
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
    const auto claimable = ((Operation::column<"status">("o").to_expr() == "ACCEPTED") && Attempt::column<"claimed_at">("a").is_null()) && (Attempt::column<"deadline">("a").to_expr() > ruvia::db_expr::now());
    const auto deadlineMs = (ruvia::db_expr::call("ceil", { ruvia::pg_expr::extract(ruvia::pg_date_part::epoch, ((ruvia::db_expr::min)(Attempt::column<"deadline">("a").to_expr()) - ruvia::db_expr::now())) * 1000 })).cast(ruvia::db_data_type::big_int);
    auto delayQueryBuilder = db(context).repository<Attempt>().query_builder("a");
    delayQueryBuilder
        .select({ { "value0", ruvia::db_expr::case_when({ { ruvia::db_expr::count() == 0, ruvia::db_expr::null() }, { ruvia::pg_expr::bool_or(claimable), ruvia::db_expr::value(25) } }, ruvia::db_expr::greatest({ ruvia::db_expr::value(25), deadlineMs })) } })
        .join<Operation>(ruvia::db_join_type::inner, "o", Operation::column<"id">("o") == Attempt::column<"operation_id">("a"))
        .and_where(Operation::column<"status">("o").in({ "ACCEPTED", "DISPATCHING", "AWAITING_RESULT" }))
        .and_where(Attempt::column<"deadline">("a").is_not_null());
    return delayQueryBuilder;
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
    const auto claimed = co_await claimPendingAttempts(context);
    if (!claimed.empty()) {
        const auto outcomes = co_await deliverClaimedAttempts(context, claimed);
        co_await persistDispatchOutcomes(context, outcomes);
    }
    co_await expireOverdue(context);
    auto delayQueryBuilder = dispatchDelayQuery(context);
    const auto delay = co_await delayQueryBuilder.get_scalar<std::int64_t>();
    if (!delay) {
        co_return std::nullopt;
    }
    co_return std::chrono::milliseconds(*delay);
}

} // namespace service::command
