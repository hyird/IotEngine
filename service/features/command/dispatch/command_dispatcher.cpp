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

#include <ruvia/binary_text_encoding.h>
#include <ruvia/db_installer.h>
#include <ruvia/db_pg_repository.h>
#include <ruvia/db_repository.h>
#include <ruvia/model_json.h>

#include "service/common/types/uuid.h"
#include "service/common/worker/identity.h"
#include "service/features/command/command.entity.h"
#include "service/features/command/command_events.h"
#include "service/features/command/dispatch/command_dispatcher.internal.h"
#include "service/features/edge/session/session.processor.h"
#include "service/infra/database/commit.h"
#include "service/infra/redis/commands.h"
#include "service/modules/command/command.tables.entity.h"

namespace service::command {
namespace {

using Operation = entities::CommandOperationEntity;
using Type = ruvia::db_data_type;
using ClaimedCommands = ruvia::entity_rows<persistence::ClaimedCommand>;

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

enum class Admission { All,
                       Prefix };

struct QueueBatch final {
    using Values = ruvia::model_array<ruvia::model_string>;

    PendingQueueKind kind;
    // 每条命令只需保存一个字段数或一个解码后的 List 值。预留后短字符串的地址也保持稳定。
    std::vector<std::string> storage;
    std::vector<Values> streams;
    std::vector<std::string_view> arguments;

    QueueBatch(PendingQueueKind queueKind, std::size_t size) : kind(queueKind) {
        if (kind == PendingQueueKind::Stream) {
            storage.reserve(size);
        }
        arguments.reserve(4 + size);
        arguments.resize(4);
    }

    void beginStream(std::size_t size) {
        arguments.push_back(storage.emplace_back(std::to_string(size)));
    }

    // 直接借用解析后的 Stream 字段，不还原只在提交时需要的 ProtocolTask。
    std::string_view appendStored(std::string_view payload) {
        auto values = ruvia::parse_json<Values>(payload);
        if (!values) {
            return "invalid command payload";
        }
        if (kind == PendingQueueKind::List) {
            if (values->size() != 1) {
                return "invalid command list payload";
            }
            auto wire = std::move((*values)[0]).take_string();
            const auto size = ruvia::decode_hex(wire, std::as_writable_bytes(std::span(wire)));
            if (!size || *size == 0) {
                return "empty command payload";
            }
            wire.resize(*size);
            arguments.push_back(storage.emplace_back(std::move(wire)));
        } else {
            if (values->empty()) {
                return "empty command payload";
            }
            if (values->size() % 2 != 0) {
                return "invalid command stream payload";
            }
            beginStream(values->size());
            const auto& fields = streams.emplace_back(std::move(*values));
            for (const auto& value : fields) {
                arguments.push_back(value.view());
            }
        }
        return {};
    }

    ruvia::task<std::size_t> enqueue(const ruvia::redis_executor& redis, const message::RedisChannelScope& scope, std::string_view key, std::size_t maxLength, std::size_t count, Admission admission) {
        const auto capacity = std::to_string(maxLength);
        const auto size = std::to_string(count);
        const bool stream = kind == PendingQueueKind::Stream;
        arguments[0] = stream ? "stream" : "list";
        arguments[1] = capacity;
        arguments[2] = size;
        arguments[3] = admission == Admission::All ? std::string_view(size) : "1";
        const auto inputChannel = stream ? message::consumer::inputChannel(scope, key) : std::string{};
        const std::string_view keys[]{ key, inputChannel };
        static const ruvia::redis_script script{ persistence::kPendingBatchDispatchScript };
        const auto reply = co_await redis.eval_script(script, keys, arguments);
        if (reply.kind() != ruvia::redis_value::kind_type::integer || reply.integer() < 0 ||
            std::cmp_greater(reply.integer(), count) ||
            (admission == Admission::All && reply.integer() != 0 && !std::cmp_equal(reply.integer(), count))) {
            infra::redis::throwReplyError("dispatch pending command batch", reply);
        }
        co_return static_cast<std::size_t>(reply.integer());
    }
};

ruvia::task<void> persistDispatchOutcomes(ruvia::web_worker_context& context, const std::vector<DispatchOutcome>& outcomes) {
    std::vector<std::string_view> unpublishedOpIds;
    for (const auto& outcome : outcomes) {
        if (outcome.status != "AWAITING_RESULT") {
            unpublishedOpIds.push_back(outcome.id);
        }
    }
    co_await db(context).in_transaction([&](ruvia::db_transaction& update) -> ruvia::task<void> {
        (void)co_await update.query(infra::database::kDeferFlush);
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
    co_await infra::database::flushCommitted(db(context));
}

ruvia::task<void> expireOverdue(ruvia::web_worker_context& context) {
    co_await db(context).in_transaction([&context](ruvia::db_transaction& expiry) -> ruvia::task<void> {
        auto overdueBuilder = overdueOperationsUpdate(expiry);
        auto expired = co_await overdueBuilder.get_scalars<std::string>();
        if (expired.empty()) {
            co_return;
        }
        const std::vector<std::string_view> expiredIds(expired.begin(), expired.end());
        co_await appendUpdatedEvents(expiry, context.worker_state<common::UuidV7State>(), expiredIds);
    });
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

ruvia::task<detail::DispatchResult> detail::deliverClaimedCommands(const ruvia::redis_executor& redis, const message::RedisChannelScope& scope, std::span<const persistence::ClaimedCommand> claimed) {
    DispatchResult result;
    result.outcomes.reserve(claimed.size());
    // 只按物理队列归并，队列内保持认领顺序；限额或类型改变时必须截断，不能让后面的命令插队。
    std::vector<std::pair<std::string_view, std::size_t>> order;
    order.reserve(claimed.size());
    for (const auto& row : claimed) {
        order.emplace_back(row.get<"queue_key">(), result.outcomes.size());
        result.outcomes.push_back({ .id = row.get<"id">() });
    }
    std::ranges::sort(order);
    constexpr std::size_t kMaxBatchBytes = 256 * 1024;
    std::vector<std::size_t> valid;
    valid.reserve(claimed.size());
    for (std::size_t first = 0; first < order.size();) {
        const auto [key, index] = order[first];
        const auto& target = claimed[index];
        const auto& kind = target.get<"queue_kind">();
        const auto maximum = target.get<"max_length">();
        std::size_t end = first + 1;
        auto bytes = target.get<"payload">().size();
        while (end < order.size() && order[end].first == key) {
            const auto& row = claimed[order[end].second];
            if (row.get<"queue_kind">() != kind || row.get<"max_length">() != maximum || bytes + row.get<"payload">().size() > kMaxBatchBytes) {
                break;
            }
            bytes += row.get<"payload">().size();
            ++end;
        }

        QueueBatch batch(kind == "list" ? PendingQueueKind::List : PendingQueueKind::Stream, end - first);
        if (batch.kind == PendingQueueKind::List) {
            batch.storage.reserve(end - first);
        } else {
            batch.streams.reserve(end - first);
        }
        valid.clear();
        for (; first < end; ++first) {
            const auto position = order[first].second;
            const auto failure = batch.appendStored(claimed[position].get<"payload">());
            if (failure.empty()) {
                valid.push_back(position);
            } else {
                result.outcomes[position].failure = failure;
            }
        }
        if (valid.empty()) {
            continue;
        }
        std::size_t accepted;
        try {
            accepted = co_await batch.enqueue(redis, scope, key, static_cast<std::size_t>(maximum), valid.size(), Admission::Prefix);
        } catch (const std::exception& error) {
            // 断线或脚本中途出错时，部分写入可能已生效。不能据此拒绝或重发任何一条。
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
            if (!node.empty() && std::ranges::find(result.wakeNodes, node) == result.wakeNodes.end()) {
                result.wakeNodes.push_back(node);
            }
        }
    }
    co_return result;
}

std::string_view CommandDispatcher::expiredState(bool claimPersisted) noexcept {
    return claimPersisted ? "UNKNOWN" : "REJECTED";
}

ruvia::task<bool> CommandDispatcher::enqueue(const ruvia::redis_executor& redis, const message::RedisChannelScope& scope, std::string_view queueKey, PendingQueueKind kind, std::span<const PendingDispatch> dispatches, std::size_t maxLength) {
    if (queueKey.empty() || dispatches.empty() || maxLength == 0) {
        throw std::invalid_argument("pending command batch is incomplete");
    }
    std::set<std::string_view> commandIds;
    QueueBatch batch(kind, dispatches.size());
    for (const auto& dispatch : dispatches) {
        if (dispatch.task.messageId.empty() ||
            !commandIds.emplace(dispatch.task.messageId).second) {
            throw std::invalid_argument("pending command identity is invalid");
        }
        if (kind == PendingQueueKind::Stream) {
            if (dispatch.streamFields.empty()) {
                throw std::invalid_argument("empty command payload");
            }
            batch.beginStream(dispatch.streamFields.size() * 2);
            for (const auto& field : dispatch.streamFields) {
                batch.arguments.push_back(field.name);
                batch.arguments.push_back(field.value);
            }
        } else {
            if (dispatch.listPayload.empty()) {
                throw std::invalid_argument("empty command payload");
            }
            batch.arguments.push_back(dispatch.listPayload);
        }
    }
    co_return (co_await batch.enqueue(redis, scope, queueKey, maxLength, dispatches.size(), Admission::All)) != 0;
}

// Claim is committed BEFORE touching the physical delivery path. A crashed or ambiguous
// attempt is never replayed automatically: old EdgeNode cannot promise durable deduplication.
ruvia::task<std::optional<std::chrono::milliseconds>> CommandDispatcher::dispatch(ruvia::web_worker_context& context) {
    const auto claimed = co_await db(context).in_transaction([](ruvia::db_transaction& transaction) -> ruvia::task<ClaimedCommands> {
        (void)co_await transaction.query(infra::database::kDeferFlush);
        auto claim = claimCommandsQuery(transaction.repository<Operation>());
        co_return co_await claim.get_many<persistence::ClaimedCommand>();
    });
    if (!claimed.empty()) {
        co_await infra::database::flushCommitted(db(context));
        const auto& scope = context.worker_state<std::optional<common::WorkerIdentity>>().value().channels;
        const auto result = co_await detail::deliverClaimedCommands(redis(context), scope, claimed.rows());
        co_await persistDispatchOutcomes(context, result.outcomes);
        for (const auto node : result.wakeNodes) {
            co_await edge::dispatch::notifyNode(redis(context), scope, node);
        }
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
