#pragma once
#include <algorithm>
#include <array>
#include <charconv>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <set>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/db_pg.h>
#include <ruvia/db_repository.h>
#include <ruvia/model_json.h>
#include <ruvia/redis_executor.h>
#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/common/advisory_lock.h"
#include "service/common/http.h"
#include "service/common/message_collector.h"
#include "service/common/message_edge.h"
#include "service/common/message_envelope.h"
#include "service/common/redis_scope.h"
#include "service/common/uuid.h"
#include "service/features/collector/collector.config.h"
#include "service/features/collector/collector.protocol.h"
#include "service/features/collector/collector.types.h"
#include "service/features/command/command.entity.h"
#include "service/features/command/command.types.h"
#include "service/features/configuration/configuration.entity.h"
#include "service/features/configuration/configuration.service.h"
#include "service/features/edge/edge.config.h"
#include "service/features/edge/edge.entity.h"
#include "service/features/edge/edge.protocol.h"
#include "service/features/edge/session/session.service.h"
#include "service/features/live/live.service.h"
#include "service/features/messaging/messaging.entity.h"
#include "service/utils/json.h"
#include "service/utils/redis.h"
#include "service/utils/uuid.h"

namespace service::command {

template <typename Redis>
ruvia::task<bool> dispatchPendingBatch(const Redis& redis, const message::RedisChannelScope& scope, std::string_view queueKey, PendingQueueKind kind, const std::vector<PendingDispatch>& dispatches, std::size_t maxLength) {
    if (queueKey.empty() || dispatches.empty() || maxLength == 0) {
        throw std::invalid_argument("pending command batch is incomplete");
    }
    std::set<std::string, std::less<>> commandIds;
    std::vector<std::string> arguments{
        kind == PendingQueueKind::Stream ? "stream" : "list",
        std::to_string(maxLength),
        std::to_string(dispatches.size())
    };
    for (const auto& dispatch : dispatches) {
        if (dispatch.task.messageId.empty() ||
            !commandIds.emplace(dispatch.task.messageId).second) {
            throw std::invalid_argument("pending command identity is invalid");
        }
        if (kind == PendingQueueKind::Stream) {
            if (dispatch.streamFields.empty()) {
                throw std::invalid_argument("empty command payload");
            }
            arguments.push_back(std::to_string(dispatch.streamFields.size() * 2));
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
    std::vector<std::string_view> argumentViews(arguments.begin(), arguments.end());
    const auto reply = co_await redis.eval(persistence::kPendingBatchDispatchScript, keyViews, argumentViews);
    if (reply.kind() == ruvia::redis_value::kind_type::integer && reply.integer() == 0) {
        co_return false;
    }
    if (reply.kind() != ruvia::redis_value::kind_type::integer ||
        reply.integer() != static_cast<std::int64_t>(dispatches.size())) {
        utils::redis::throwValue("dispatch pending command batch", reply);
    }
    co_return true;
}

// 读取设备当前 Collector 路由；设备离线、租约失效或路由字段不完整时返回空。
template <typename Redis>
ruvia::task<std::optional<DeviceRoute>> deviceRoute(const Redis& redis, std::string_view deviceId) {
    const auto key = message::collector::connectionKey(deviceId);
    const std::string_view keys[]{ key };
    const std::string_view args[]{ message::collector::kLinkOwnerPrefix };
    const auto reply = co_await redis.eval(persistence::kDeviceRouteReadScript, keys, args);
    if (reply.kind() != ruvia::redis_value::kind_type::array) {
        utils::redis::throwValue("read device collector route", reply);
    }
    if (reply.array().size() != 6) {
        co_return std::nullopt;
    }
    for (const auto& value : reply.array()) {
        if (!value.is_string() || value.string().empty()) {
            co_return std::nullopt;
        }
    }
    const auto worker = reply.array()[0].string();
    const auto instance = reply.array()[1].string();
    const auto connection = reply.array()[2].string();
    const auto epoch = reply.array()[3].string();

    DeviceRoute route;
    const auto [workerEnd, workerError] =
        std::from_chars(worker.data(), worker.data() + worker.size(), route.workerIndex);
    const auto [epochEnd, epochError] =
        std::from_chars(epoch.data(), epoch.data() + epoch.size(), route.sessionEpoch);
    if (workerError != std::errc{} || workerEnd != worker.data() + worker.size() ||
        epochError != std::errc{} || epochEnd != epoch.data() + epoch.size() ||
        route.sessionEpoch == 0) {
        co_return std::nullopt;
    }
    route.connectionId = connection;
    route.instanceId = instance;
    co_return route;
}

// 在调用方事务内为命令状态变化批量追加 device.command.updated 外发事件（payload 取自 command_operation 当前行）。
template <typename Database>
ruvia::task<void> appendUpdatedEvents(
    Database& db,
    const std::vector<std::pair<std::string, std::string>>& commandAndEventIds
) {
    if (commandAndEventIds.empty()) {
        co_return;
    }
    using Op = ruvia::db_binary_operator;
    using Operation = persistence::CommandOperationEntity;
    using Outbox = service::messaging::persistence::OutboxEventEntity;
    const auto idCol = ruvia::db_expr::column(Operation::column<"id">().name());
    std::vector<ruvia::db_case_branch> eventBranches;
    std::vector<ruvia::db_expr> commandExprs;
    eventBranches.reserve(commandAndEventIds.size());
    commandExprs.reserve(commandAndEventIds.size());
    for (const auto& [commandId, eventId] : commandAndEventIds) {
        const auto cmdUuid = (ruvia::db_expr::value(commandId)).cast(ruvia::db_data_type::uuid);
        eventBranches.emplace_back(idCol == cmdUuid, (ruvia::db_expr::value(eventId)).cast(ruvia::db_data_type::uuid));
        commandExprs.push_back(cmdUuid);
    }
    ruvia::db_query operation;
    operation
        .select({ ruvia::db_expr::case_when(eventBranches), ruvia::db_expr::value("device.command.updated"), ruvia::db_expr::value("command"), (ruvia::db_expr::column(Operation::column<"device_id">().name())).cast(ruvia::db_data_type::text), ruvia::db_expr::value("updated"), ruvia::db_expr::value(2), ruvia::pg_expr::jsonb_build_object({ (ruvia::db_expr::value("device_code")).cast(ruvia::db_data_type::text), ruvia::db_expr::column(Operation::column<"device_code">().name()), (ruvia::db_expr::value("data")).cast(ruvia::db_data_type::text), ruvia::pg_expr::jsonb_build_object({ (ruvia::db_expr::value("commandId")).cast(ruvia::db_data_type::text), (idCol).cast(ruvia::db_data_type::text), (ruvia::db_expr::value("status")).cast(ruvia::db_data_type::text), ruvia::db_expr::column(Operation::column<"status">().name()), (ruvia::db_expr::value("reason")).cast(ruvia::db_data_type::text), ruvia::db_expr::column(Operation::column<"reason">().name()), (ruvia::db_expr::value("elements")).cast(ruvia::db_data_type::text), ruvia::db_expr::column(Operation::column<"elements">().name()), (ruvia::db_expr::value("actualValues")).cast(ruvia::db_data_type::text), ruvia::db_expr::column(Operation::column<"actual_values">().name()) }) }) })
        .from(Operation::table_name())
        .where(ruvia::db_expr::binary(idCol, Op::in, ruvia::db_expr::list(commandExprs)).is_true());
    const std::array<std::string_view, 7> outboxColumns{ Outbox::column<"id">().name(), Outbox::column<"event_type">().name(), Outbox::column<"aggregate_type">().name(), Outbox::column<"aggregate_id">().name(), Outbox::column<"action">().name(), Outbox::column<"schema_version">().name(), Outbox::column<"payload">().name() };
    auto outboxBuilder = db.template repository<Outbox>().insert_builder();
    outboxBuilder.insert_from(outboxColumns, operation);
    (void)co_await outboxBuilder.execute();
}

// 已接受命令的认领、物理下发与截止过期处理。
class CommandDispatchService final {
  public:
    // Claim is committed BEFORE touching the physical delivery path. A crashed or ambiguous
    // attempt is never replayed automatically: old EdgeNode cannot promise durable deduplication.
    template <typename Context>
    static ruvia::task<void> dispatch(Context& context) {
        const auto claimed = co_await claimPendingAttempts(context);
        if (!claimed.empty()) {
            const auto outcomes = co_await deliverClaimedAttempts(context, claimed);
            co_await persistDispatchOutcomes(context, outcomes);
        }
        co_await expireOverdue(context);
    }

  private:
    struct ClaimedAttemptRow final {
        std::string operationId;
        std::string queueKey;
        std::string queueKind;
        std::string nodeId;
        std::size_t maxLength;
        std::string deviceId;
        std::string deviceCode;
        std::string protocol;
        std::int64_t createdAt;
    };

    struct DispatchOutcome final {
        std::string id;
        std::string nodeId;
        std::string status;
        std::string failure;
        bool published{ false };
    };

    template <typename Transaction>
    static auto claimAttemptsUpdate(Transaction& tx, const std::vector<ruvia::db_expr>& claimedIdExprs) {
        using Op = ruvia::db_binary_operator;
        const auto idList = ruvia::db_expr::list(claimedIdExprs);
        auto claimBuilder = tx.template repository<service::command::persistence::CommandAttemptEntity>().update_builder();
        claimBuilder
            .set(service::command::persistence::CommandAttemptEntity::column<"claimed_at">().set_now())
            .and_where(ruvia::db_expr::binary(ruvia::db_expr::column(service::command::persistence::CommandAttemptEntity::column<"operation_id">().name()), Op::in, idList).is_true());
        return claimBuilder;
    }

    template <typename Transaction>
    static auto claimOperationsUpdate(Transaction& tx, const std::vector<ruvia::db_expr>& claimedIdExprs) {
        using Op = ruvia::db_binary_operator;
        const auto idList = ruvia::db_expr::list(claimedIdExprs);
        auto operationBuilder = tx.template repository<service::command::persistence::CommandOperationEntity>().update_builder();
        operationBuilder
            .set(service::command::persistence::CommandOperationEntity::column<"status">().set("DISPATCHING"))
            .and_where(ruvia::db_expr::binary(ruvia::db_expr::column(service::command::persistence::CommandOperationEntity::column<"id">().name()), Op::in, idList).is_true());
        return operationBuilder;
    }

    template <typename Context>
    static auto attemptPayloadsQuery(Context& context, const std::vector<ClaimedAttemptRow>& claimed) {
        using Op = ruvia::db_binary_operator;
        using Type = ruvia::db_data_type;
        std::vector<ruvia::db_expr> claimedIdExprs;
        claimedIdExprs.reserve(claimed.size());
        for (const auto& row : claimed) {
            claimedIdExprs.push_back(ruvia::db_expr::value(row.operationId).cast(Type::uuid));
        }
        auto payloadBuilder = db(context).template repository<service::command::persistence::CommandAttemptEntity>().query_builder("a");
        const std::array<ruvia::pg_source_column, 2> sourceColumns{ { { .name_ = "value" }, { .name_ = "idx" } } };
        ruvia::pg_query_builder(payloadBuilder
                                    .select({ { "op_id", (service::command::persistence::CommandAttemptEntity::column<"operation_id">("a").to_expr()).cast(Type::text) }, { "value", ruvia::db_expr::table_column("p", "value") } }))
            .join_function(ruvia::pg_join_type::cross, ruvia::db_expr::call("jsonb_array_elements_text", { service::command::persistence::CommandAttemptEntity::column<"payload">("a").to_expr() }), "p", {}, { .with_ordinality_ = true, .columns_ = sourceColumns })
            .builder()
            .and_where(ruvia::db_expr::binary(service::command::persistence::CommandAttemptEntity::column<"operation_id">("a").to_expr(), Op::in, ruvia::db_expr::list(claimedIdExprs)).is_true())
            .add_order_by(service::command::persistence::CommandAttemptEntity::column<"operation_id">("a").to_expr())
            .add_order_by(ruvia::db_expr::table_column("p", "idx"));
        return payloadBuilder;
    }

    template <typename Transaction>
    static auto outcomeOperationsUpdate(Transaction& update, const std::vector<DispatchOutcome>& outcomes, std::vector<ruvia::db_expr>& publishedOpIds) {
        using Operation = service::command::persistence::CommandOperationEntity;
        using Op = ruvia::db_binary_operator;
        using Type = ruvia::db_data_type;
        const auto opIdCol = ruvia::db_expr::column(Operation::column<"id">().name());
        std::vector<ruvia::db_case_branch> statusBranches;
        std::vector<ruvia::db_case_branch> reasonBranches;
        std::vector<ruvia::db_expr> opIds;
        statusBranches.reserve(outcomes.size());
        reasonBranches.reserve(outcomes.size());
        opIds.reserve(outcomes.size());
        for (const auto& outcomeItem : outcomes) {
            const auto opUuid = ruvia::db_expr::value(outcomeItem.id).cast(Type::uuid);
            statusBranches.emplace_back(opIdCol == opUuid, ruvia::db_expr::value(outcomeItem.status));
            reasonBranches.emplace_back(opIdCol == opUuid, ruvia::db_expr::value(outcomeItem.failure));
            opIds.push_back(opUuid);
            if (outcomeItem.published) {
                publishedOpIds.push_back(opUuid);
            }
        }
        const auto statusExpr = ruvia::db_expr::case_when(statusBranches);
        auto outcomeBuilder = update.template repository<Operation>().update_builder();
        outcomeBuilder
            .set(Operation::column<"status">().set(statusExpr))
            .set(Operation::column<"reason">().set(ruvia::db_expr::case_when(reasonBranches)))
            .set(Operation::column<"completed_at">().set(ruvia::db_expr::case_when({ { statusExpr == ruvia::db_expr::value("AWAITING_RESULT"), ruvia::db_expr::null() } }, ruvia::db_expr::call("now"))))
            .and_where(ruvia::db_expr::binary(opIdCol, Op::in, ruvia::db_expr::list(opIds)).is_true())
            .and_where(ruvia::db_expr::column(Operation::column<"status">().name()) == ruvia::db_expr::value("DISPATCHING"));
        return outcomeBuilder;
    }

    template <typename Transaction>
    static auto dispatchedAttemptsUpdate(Transaction& update, const std::vector<ruvia::db_expr>& publishedOpIds) {
        using Attempt = service::command::persistence::CommandAttemptEntity;
        using Op = ruvia::db_binary_operator;
        auto dispatchedBuilder = update.template repository<Attempt>().update_builder();
        dispatchedBuilder
            .set(Attempt::column<"dispatched_at">().set_now())
            .and_where(ruvia::db_expr::binary(ruvia::db_expr::column(Attempt::column<"operation_id">().name()), Op::in, ruvia::db_expr::list(publishedOpIds)).is_true());
        return dispatchedBuilder;
    }

    template <typename Context>
    static ruvia::task<std::vector<ClaimedAttemptRow>> claimPendingAttempts(Context& context) {
        using Type = ruvia::db_data_type;
        auto attempts = co_await db(context).in_transaction([](ruvia::db_transaction& tx) -> ruvia::task<std::vector<ClaimedAttemptRow>> {
            auto pendingBuilder = pendingAttemptsQuery(tx);
            const auto rows = co_await pendingBuilder.get_raw_many();
            std::vector<ClaimedAttemptRow> claimed;
            std::vector<ruvia::db_expr> claimedIdExprs;
            claimed.reserve(rows.size());
            claimedIdExprs.reserve(rows.size());
            for (const auto& row : rows) {
                const auto cell = [&](std::size_t index) {
                    return row[index].template as<std::string>().value_or(std::string{});
                };
                claimedIdExprs.push_back(ruvia::db_expr::value(row[0].template as<std::string_view>().value_or(std::string_view{})).cast(Type::uuid));
                claimed.push_back({
                    cell(0),
                    cell(1),
                    cell(2),
                    cell(3),
                    static_cast<std::size_t>(row[4].template as<std::int64_t>().value_or(1)),
                    cell(5),
                    cell(6),
                    cell(7),
                    row[8].template as<std::int64_t>().value_or(0),
                });
            }
            if (!claimedIdExprs.empty()) {
                auto claimBuilder = claimAttemptsUpdate(tx, claimedIdExprs);
                (void)co_await claimBuilder.execute();
                auto operationBuilder = claimOperationsUpdate(tx, claimedIdExprs);
                (void)co_await operationBuilder.execute();
            }
            co_return claimed;
        });
        if (!attempts.empty()) {
            co_await service::live::notifyOutboxIfWorker(context);
        }
        co_return attempts;
    }

    template <typename Context>
    static ruvia::task<std::vector<DispatchOutcome>> deliverClaimedAttempts(Context& context, const std::vector<ClaimedAttemptRow>& claimed) {
        std::unordered_map<std::string, std::vector<std::string>> payloadsByOp;
        auto payloadBuilder = attemptPayloadsQuery(context, claimed);
        const auto allPayloadRows = co_await payloadBuilder.get_raw_many();
        for (const auto& pRow : allPayloadRows) {
            payloadsByOp[pRow[0].template as<std::string>().value_or(std::string{})]
                .emplace_back(pRow[1].template as<std::string_view>().value_or(std::string_view{}));
        }

        std::vector<DispatchOutcome> outcomes;
        outcomes.reserve(claimed.size());
        for (const auto& row : claimed) {
            std::string failure;
            bool published = false;
            try {
                const auto it = payloadsByOp.find(row.operationId);
                const std::vector<std::string> emptyValues;
                const auto& values = it != payloadsByOp.end() ? it->second : emptyValues;
                PendingDispatch item;
                item.task.messageId = row.operationId;
                item.task.deviceId = row.deviceId;
                item.task.deviceCode = row.deviceCode;
                item.task.protocol = row.protocol;
                item.task.createdAtMs = row.createdAt;
                const bool list = row.queueKind == "list";
                if (list) {
                    if (values.empty()) {
                        throw std::runtime_error("command list payload is empty");
                    }
                    const auto bytes = message::fromHex(values.front());
                    item.listPayload.assign(reinterpret_cast<const char*>(bytes.data()), bytes.size());
                } else {
                    for (std::size_t index = 0; index + 1 < values.size(); index += 2) {
                        item.streamFields.push_back({ values[index], values[index + 1] });
                    }
                }
                const std::vector<PendingDispatch> pending{ std::move(item) };
                published = co_await dispatchPendingBatch(redis(context), context.template worker_state<std::optional<common::WorkerIdentity>>().value().channels, row.queueKey, list ? PendingQueueKind::List : PendingQueueKind::Stream, pending, row.maxLength);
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
            outcomes.push_back({ row.operationId, row.nodeId, std::string(next), std::move(failure), published });
        }
        co_return outcomes;
    }

    template <typename Context>
    static ruvia::task<void> persistDispatchOutcomes(Context& context, const std::vector<DispatchOutcome>& outcomes) {
        co_await db(context).in_transaction([&context, &outcomes](ruvia::db_transaction& update) -> ruvia::task<void> {
            std::vector<ruvia::db_expr> publishedOpIds;
            std::vector<std::pair<std::string, std::string>> updatedEvents;
            for (const auto& outcomeItem : outcomes) {
                if (!outcomeItem.published) {
                    updatedEvents.emplace_back(outcomeItem.id, service::utils::nextUuid(context.template worker_state<service::common::UuidV7State>()));
                }
            }
            auto outcomeBuilder = outcomeOperationsUpdate(update, outcomes, publishedOpIds);
            (void)co_await outcomeBuilder.execute();
            if (!publishedOpIds.empty()) {
                auto dispatchedBuilder = dispatchedAttemptsUpdate(update, publishedOpIds);
                (void)co_await dispatchedBuilder.execute();
            }
            if (!updatedEvents.empty()) {
                co_await appendUpdatedEvents(update, updatedEvents);
            }
        });
        co_await service::live::notifyOutboxIfWorker(context);
        for (const auto& outcomeItem : outcomes) {
            if (outcomeItem.published && !outcomeItem.nodeId.empty()) {
                co_await edge::dispatch::notifyNode(redis(context), context.template worker_state<std::optional<common::WorkerIdentity>>().value().channels, outcomeItem.nodeId);
            }
        }
    }

    template <typename Context>
    static ruvia::task<void> expireOverdue(Context& context) {
        const bool changed = co_await db(context).in_transaction([&context](ruvia::db_transaction& expiry) -> ruvia::task<bool> {
            auto overdueBuilder = overdueOperationsUpdate(expiry);
            const auto expired = co_await overdueBuilder.get_raw_many();
            std::vector<std::pair<std::string, std::string>> expiredEvents;
            expiredEvents.reserve(expired.size());
            for (const auto& row : expired) {
                expiredEvents.emplace_back(
                    row[0].template as<std::string>().value_or(std::string{}),
                    service::utils::nextUuid(context.template worker_state<service::common::UuidV7State>())
                );
            }
            co_await appendUpdatedEvents(expiry, expiredEvents);
            co_return !expiredEvents.empty();
        });
        if (changed) {
            co_await service::live::notifyOutboxIfWorker(context);
        }
    }

  public:
    // 查询组合放在普通函数中，协程只负责等待执行：MSVC 14.5x 对含大量临时表达式的协程
    // 无法完成对称转移所需的尾调用（C4737）。builder 入口同步复制借用的锁表与列名。
    template <typename Transaction>
    static auto pendingAttemptsQuery(Transaction& tx) {
        using Op = ruvia::db_binary_operator;
        using Type = ruvia::db_data_type;
        auto pendingBuilder = tx.template repository<service::command::persistence::CommandAttemptEntity>().query_builder("a");
        const std::array<ruvia::borrowed_text, 2> lockedTables1{ { "a", "o" } };
        ruvia::pg_query_builder(pendingBuilder.select({ { "operation_id", (service::command::persistence::CommandAttemptEntity::column<"operation_id">("a").to_expr()).cast(Type::text) }, { "queue_key", service::command::persistence::CommandAttemptEntity::column<"queue_key">("a").to_expr() }, { "queue_kind", service::command::persistence::CommandAttemptEntity::column<"queue_kind">("a").to_expr() }, { "node_id", service::command::persistence::CommandAttemptEntity::column<"node_id">("a").to_expr() }, { "max_length", service::command::persistence::CommandAttemptEntity::column<"max_length">("a").to_expr() }, { "device_id", (service::command::persistence::CommandOperationEntity::column<"device_id">("o").to_expr()).cast(Type::text) }, { "device_code", service::command::persistence::CommandOperationEntity::column<"device_code">("o").to_expr() }, { "protocol", service::command::persistence::CommandOperationEntity::column<"protocol">("o").to_expr() }, { "created_at", ruvia::db_expr::binary(ruvia::pg_expr::extract(ruvia::pg_date_part::epoch, service::command::persistence::CommandOperationEntity::column<"created_at">("o").to_expr()), Op::multiply, ruvia::db_expr::value(1000)).cast(Type::big_int) } }).template join<service::command::persistence::CommandOperationEntity>(ruvia::db_join_type::inner, "o", service::command::persistence::CommandOperationEntity::column<"id">("o").to_expr() == service::command::persistence::CommandAttemptEntity::column<"operation_id">("a").to_expr()).and_where(service::command::persistence::CommandAttemptEntity::column<"claimed_at">("a").is_null()).and_where(service::command::persistence::CommandAttemptEntity::column<"deadline">("a").to_expr() > ruvia::db_expr::call("now")).and_where(service::command::persistence::CommandOperationEntity::column<"status">("o").to_expr() == ruvia::db_expr::value("ACCEPTED")).add_order_by(service::command::persistence::CommandOperationEntity::column<"created_at">("o").to_expr())).lock({ .mode_ = ruvia::pg_row_lock::update, .skip_locked_ = true, .tables_ = lockedTables1 }).builder().limit(16);
        return pendingBuilder;
    }

    template <typename Transaction>
    static auto overdueOperationsUpdate(Transaction& expiry) {
        using Type = ruvia::db_data_type;
        const auto unclaimed = ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, service::command::persistence::CommandAttemptEntity::column<"claimed_at">("a").to_expr());
        auto overdueBuilder = expiry.template repository<service::command::persistence::CommandOperationEntity>().update_builder("o");
        ruvia::pg_write_query_builder(overdueBuilder.set(service::command::persistence::CommandOperationEntity::column<"status">().set(ruvia::db_expr::case_when({ { unclaimed, ruvia::db_expr::value(service::message::command::expiredDispatchState(false)) } }, ruvia::db_expr::value(service::message::command::expiredDispatchState(true))))).set(service::command::persistence::CommandOperationEntity::column<"reason">().set(ruvia::db_expr::case_when({ { unclaimed, ruvia::db_expr::value("dispatch_deadline_expired") } }, ruvia::db_expr::value("result_not_confirmed")))).set(service::command::persistence::CommandOperationEntity::column<"completed_at">().set_now())).template update_from<service::command::persistence::CommandAttemptEntity>("a").builder().and_where(service::command::persistence::CommandOperationEntity::column<"id">("o").to_expr() == service::command::persistence::CommandAttemptEntity::column<"operation_id">("a").to_expr()).and_where(service::command::persistence::CommandAttemptEntity::column<"deadline">("a").to_expr() <= ruvia::db_expr::call("now")).and_where(service::command::persistence::CommandOperationEntity::column<"status">("o").in({ "ACCEPTED", "DISPATCHING", "AWAITING_RESULT" })).returning({ { "id", (service::command::persistence::CommandOperationEntity::column<"id">("o").to_expr()).cast(Type::text) } });
        return overdueBuilder;
    }

    // 下一次需要认领或过期处理的等待时长；无待处理命令时为空。
    template <typename Context>
    static ruvia::task<std::optional<std::chrono::milliseconds>>
    nextDispatchDelay(Context& context) {
        using Op = ruvia::db_binary_operator;
        const auto claimable = ruvia::db_expr::binary(ruvia::db_expr::binary(ruvia::db_expr::binary(service::command::persistence::CommandOperationEntity::column<"status">("o").to_expr(), Op::equal, ruvia::db_expr::value("ACCEPTED")), Op::and_, ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, service::command::persistence::CommandAttemptEntity::column<"claimed_at">("a").to_expr())), Op::and_, ruvia::db_expr::binary(service::command::persistence::CommandAttemptEntity::column<"deadline">("a").to_expr(), Op::greater, ruvia::db_expr::call("now")));
        const auto deadlineMs = (ruvia::db_expr::call("ceil", { ruvia::db_expr::binary(ruvia::pg_expr::extract(ruvia::pg_date_part::epoch, (ruvia::db_expr::binary(ruvia::db_expr::aggregate("min", { service::command::persistence::CommandAttemptEntity::column<"deadline">("a").to_expr() }), Op::subtract, ruvia::db_expr::call("now")))), Op::multiply, ruvia::db_expr::value(1000)) })).cast(ruvia::db_data_type::big_int);
        auto delayQueryBuilder = db(context).template repository<service::command::persistence::CommandAttemptEntity>().query_builder("a");
        delayQueryBuilder.select({ { "value0", ruvia::db_expr::case_when({ { ruvia::db_expr::binary(ruvia::db_expr::aggregate("count", { ruvia::db_expr::star() }), Op::equal, ruvia::db_expr::value(0)), ruvia::db_expr::null() }, { ruvia::pg_expr::bool_or(claimable), ruvia::db_expr::value(25) } }, ruvia::db_expr::greatest({ ruvia::db_expr::value(25), deadlineMs })) } }).template join<service::command::persistence::CommandOperationEntity>(ruvia::db_join_type::inner, "o", service::command::persistence::CommandOperationEntity::column<"id">("o").to_expr() == service::command::persistence::CommandAttemptEntity::column<"operation_id">("a").to_expr()).and_where(service::command::persistence::CommandOperationEntity::column<"status">("o").in({ "ACCEPTED", "DISPATCHING", "AWAITING_RESULT" })).and_where(service::command::persistence::CommandAttemptEntity::column<"deadline">("a").is_not_null());
        const auto rows = co_await delayQueryBuilder.get_raw_many();
        if (rows.empty()) {
            co_return std::nullopt;
        }
        const auto delay = rows.front()[0].template as<std::int64_t>();
        if (!delay) {
            co_return std::nullopt;
        }
        co_return std::chrono::milliseconds(*delay);
    }
};

class CommandResultService final {
  public:
    template <typename Context>
    static ruvia::task<void> project(
        Context& context,
        const std::vector<message::StreamMessage>& messages
    ) {
        if (messages.empty()) {
            co_return;
        }

        struct ProjectItem final {
            std::string id;
            std::string deviceId;
            std::string state;
            std::string reason;
            std::string actual;
            bool mayResolveUnknown{ false };
        };

        std::vector<ProjectItem> pendingItems;
        pendingItems.reserve(messages.size());
        for (const auto& message : messages) {
            const auto id = message.get("command_id");
            const auto deviceId = message.get("device_id");
            if (!ruvia::uuid::try_parse(id) || !ruvia::uuid::try_parse(deviceId)) {
                continue;
            }
            const auto explicitState = message.get("result_state");
            const auto state = service::message::command::terminalState(explicitState)
                ? explicitState
                : service::message::command::collectorResultState(message.get("success") == "1", message.get("reason"));
            const auto actual = actualValuesJson(message);
            // A late verified success may resolve UNKNOWN. An ambiguous failure or an
            // unconfirmed rejection must never turn it into a definitive outcome.
            const bool mayResolveUnknown = state == "SUCCEEDED" && message.get("success") == "1";
            pendingItems.push_back({
                std::string(id),
                std::string(deviceId),
                std::string(state),
                std::string(message.get("reason")),
                std::move(actual),
                mayResolveUnknown,
            });
        }

        const bool changed = co_await db(context).in_transaction([&context, &pendingItems](ruvia::db_transaction& transaction) -> ruvia::task<bool> {
            // Group into waves with unique command IDs so batch UPDATE ... FROM VALUES never touches one row twice.
            using Op = ruvia::db_binary_operator;
            using Type = ruvia::db_data_type;
            using Operation = service::command::persistence::CommandOperationEntity;
            std::vector<std::size_t> cursorWave;
            cursorWave.reserve(pendingItems.size());
            for (std::size_t index = 0; index < pendingItems.size(); ++index) {
                cursorWave.push_back(index);
            }
            std::vector<std::pair<std::string, std::string>> allUpdatedEvents;
            std::vector<std::size_t> nextWave;
            while (!cursorWave.empty()) {
                std::unordered_set<std::string_view> seenIds;
                nextWave.clear();
                ruvia::db_query incoming;
                for (const auto index : cursorWave) {
                    const auto& item = pendingItems[index];
                    if (!seenIds.insert(item.id).second) {
                        nextWave.push_back(index);
                        continue;
                    }
                    incoming.values({
                        (ruvia::db_expr::value(item.id)).cast(Type::uuid),
                        (ruvia::db_expr::value(item.deviceId)).cast(Type::uuid),
                        (ruvia::db_expr::value(item.state)).cast(Type::text),
                        (ruvia::db_expr::value(item.reason)).cast(Type::text),
                        (ruvia::db_expr::value(item.actual)).cast(Type::jsonb),
                        (ruvia::db_expr::value(item.mayResolveUnknown)).cast(Type::boolean),
                    });
                }
                const std::array<ruvia::borrowed_text, 6> incomingCols{ { "id", "device_id", "next_status", "next_reason", "next_actual", "may_resolve_unknown" } };
                auto outcomeBuilder = transaction.template repository<Operation>().update_builder("o");
                ruvia::pg_write_query_builder(outcomeBuilder
                                                  .with("incoming", incoming, { .columns_ = incomingCols })
                                                  .set(Operation::column<"status">().set(ruvia::db_expr::table_column("incoming", "next_status")))
                                                  .set(Operation::column<"reason">().set(ruvia::db_expr::table_column("incoming", "next_reason")))
                                                  .set(Operation::column<"actual_values">().set(ruvia::db_expr::table_column("incoming", "next_actual")))
                                                  .set(Operation::column<"completed_at">().set_now()))
                    .update_from_cte("incoming", "incoming")
                    .builder()
                    .and_where(Operation::column<"id">("o").to_expr() == ruvia::db_expr::table_column("incoming", "id"))
                    .and_where(Operation::column<"device_id">("o").to_expr() == ruvia::db_expr::table_column("incoming", "device_id"))
                    .and_where(
                        ruvia::db_expr::binary(Operation::column<"status">("o").to_expr(), Op::in, ruvia::db_expr::list({ ruvia::db_expr::value(service::message::command::kResultAcceptingStatuses[0]), ruvia::db_expr::value(service::message::command::kResultAcceptingStatuses[1]) })).is_true() ||
                        (Operation::column<"status">("o").to_expr() == ruvia::db_expr::value("UNKNOWN") && ruvia::db_expr::table_column("incoming", "may_resolve_unknown").is_true())
                    )
                    .returning({ { "id", (Operation::column<"id">("o").to_expr()).cast(Type::text) } });
                const auto updated = co_await outcomeBuilder.get_raw_many();
                for (const auto& row : updated) {
                    allUpdatedEvents.emplace_back(
                        row[0].template as<std::string>().value_or(std::string{}),
                        service::utils::nextUuid(context.template worker_state<service::common::UuidV7State>())
                    );
                }
                cursorWave.swap(nextWave);
            }
            co_await appendUpdatedEvents(transaction, allUpdatedEvents);
            co_return !allUpdatedEvents.empty();
        });
        if (changed) {
            if (const auto& identity = context.template worker_state<std::optional<service::common::WorkerIdentity>>()) {
                co_await service::live::publishOutboxNotify(ruvia::redis(context), identity->channels);
            }
        }
    }

  private:
    static std::size_t actualValueCount(const message::StreamMessage& message) {
        const auto value = message.get("actual_value_count");
        std::size_t count{};
        const auto [end, error] =
            std::from_chars(value.data(), value.data() + value.size(), count);
        if (error != std::errc{} || end != value.data() + value.size()) {
            return 0;
        }
        return std::min<std::size_t>(count, 8);
    }

    static std::string actualValueField(std::size_t index, std::string_view name) {
        return "actual_value_" + std::to_string(index) + "_" + std::string(name);
    }

    static std::string actualValuesJson(const message::StreamMessage& message) {
        std::string output{ "[" };
        for (std::size_t index = 0; index < actualValueCount(message); ++index) {
            if (index != 0) {
                output.push_back(',');
            }
            output += "{\"elementId\":" + service::utils::jsonQuoted(message.get(actualValueField(index, "element_id"))) +
                ",\"name\":" + service::utils::jsonQuoted(message.get(actualValueField(index, "name"))) +
                ",\"kind\":" + service::utils::jsonQuoted(message.get(actualValueField(index, "kind"))) +
                ",\"value\":" + service::utils::jsonQuoted(message.get(actualValueField(index, "value"))) +
                ",\"unit\":" + service::utils::jsonQuoted(message.get(actualValueField(index, "unit"))) + "}";
        }
        output.push_back(']');
        return output;
    }
};

// 设备写指令提交的唯一实现：幂等校验、请求记录、设备共享锁、协议编译与
// operation/attempt/accepted 外发事件在同一事务内提交；管理接口经 RPC、数据同步在进程内调用。
class SubmissionService final {
    struct Prepared {
        std::string queue;
        PendingQueueKind kind;
        std::vector<PendingDispatch> dispatches;
        std::size_t maximum;
        std::string nodeId;
    };

  public:
    template <typename Context>
    static ruvia::task<service::message::command::SubmitResult> submitRequest(
        Context& context,
        const service::message::command::SubmitRequest& request,
        ruvia::stop_token stop = {}
    ) {
        if (stop.stop_requested()) {
            common::fail(service::common::kServiceUnavailableErrorCode, "Command submission cancelled", 503);
        }
        CommandSubmission submission{
            .actor = std::string(request.get<"actor">().view()),
            .idempotencyKey = std::string(request.get<"idempotencyKey">().view()),
            .deviceId = std::string(request.get<"deviceId">().view()),
            .mqttMessageId = request.get<"mqttMessageId">() ? std::string(request.get<"mqttMessageId">()->view()) : std::string{},
            .elements = {},
        };
        for (const auto& pair : request.get<"elements">()) {
            if (pair.size() != 2) {
                common::fail(24001, "Invalid command submission element", 400);
            }
            submission.elements.emplace_back(std::string(pair[0].view()), std::string(pair[1].view()));
        }
        const auto commandIds = co_await submit(context, submission, stop);
        ruvia::array<ruvia::string> ids;
        for (const auto& id : commandIds) {
            ids.emplace_back(id);
        }
        service::message::command::SubmitResult result;
        result.set<"commandIds">(std::move(ids));
        co_return result;
    }

    struct PrefetchedTarget final {
        std::optional<DeviceRoute> collectorRoute;
        std::string edgeNodeId;
        bool edgeOnline{ false };
    };

    template <typename Context>
    static ruvia::task<PrefetchedTarget> prefetchTarget(Context& context, std::string_view deviceId) {
        using Device = service::configuration::persistence::DeviceEntity;
        using Link = service::configuration::persistence::LinkEntity;
        using Type = ruvia::db_data_type;
        PrefetchedTarget result;
        if (!ruvia::uuid::try_parse(deviceId)) {
            co_return result;
        }
        auto edgeLookup = ruvia::db(context, "background").template repository<Device>().query_builder("d");
        edgeLookup
            .select({ { "edge_node_id", ruvia::db_expr::coalesce({ Link::column<"edge_node_id">("l").to_expr().cast(Type::text), ruvia::db_expr::value("") }) } })
            .template join<Link>(ruvia::db_join_type::inner, "l", Link::column<"id">("l").to_expr() == Device::column<"link_id">("d").to_expr())
            .where(Device::column<"id">("d").to_expr() == ruvia::db_expr::value(deviceId).cast(Type::uuid))
            .and_where(Device::column<"deleted_at">("d").is_null())
            .and_where(Link::column<"deleted_at">("l").is_null())
            .limit(1);
        const auto rows = co_await edgeLookup.get_raw_many();
        if (!rows.empty()) {
            const auto nodeId = rows.front()[0].template as<std::string_view>().value_or(std::string_view{});
            if (!nodeId.empty()) {
                result.edgeNodeId = std::string(nodeId);
                result.edgeOnline = co_await ruvia::redis(context).get(service::message::edge::sessionKey(nodeId)) != std::nullopt;
                co_return result;
            }
        }
        result.collectorRoute = co_await deviceRoute(ruvia::redis(context), deviceId);
        co_return result;
    }

    // 同一 actor 与幂等键重复提交时返回已接受的命令 ID；设备或负载不同则拒绝（18014）。
    template <typename Context>
    static ruvia::task<std::vector<std::string>> submit(Context& context, const CommandSubmission& submission, ruvia::stop_token stop) {
        if (submission.actor.empty() || !ruvia::uuid::try_parse(submission.idempotencyKey)) {
            common::fail(24001, "idempotency_key 必须是 UUID", 400);
        }
        if (!ruvia::uuid::try_parse(submission.deviceId) || (!submission.mqttMessageId.empty() && !ruvia::uuid::try_parse(submission.mqttMessageId))) {
            common::fail(24001, "Invalid command submission parameters", 400);
        }
        if (submission.elements.empty() || submission.elements.size() > 256) {
            common::fail(24001, "下发要素数量必须在 1 - 256 之间", 400);
        }
        const auto prefetched = co_await prefetchTarget(context, submission.deviceId);
        auto commandIds = co_await ruvia::db(context, "background").in_transaction([&context, &submission, &prefetched, stop](ruvia::db_transaction& transaction) {
            return submitInTransaction(context, transaction, submission, prefetched, stop);
        });
        if (!commandIds.empty()) {
            if (const auto& identity = context.template worker_state<std::optional<service::common::WorkerIdentity>>()) {
                co_await service::live::publishOutboxNotify(ruvia::redis(context), identity->channels);
            }
        }
        co_return commandIds;
    }

    template <typename Context>
    static ruvia::task<std::vector<std::string>> submitInTransaction(
        Context& context,
        ruvia::db_transaction& transaction,
        const CommandSubmission& submission,
        const PrefetchedTarget& prefetched,
        ruvia::stop_token stop
    ) {
        using Op = ruvia::db_binary_operator;
        using Type = ruvia::db_data_type;
        using Request = persistence::CommandRequestEntity;
        using Operation = persistence::CommandOperationEntity;
        using Device = service::configuration::persistence::DeviceEntity;
        if (submission.actor.empty() || !ruvia::uuid::try_parse(submission.idempotencyKey)) {
            common::fail(24001, "idempotency_key 必须是 UUID", 400);
        }
        if (!ruvia::uuid::try_parse(submission.deviceId) || (!submission.mqttMessageId.empty() && !ruvia::uuid::try_parse(submission.mqttMessageId))) {
            common::fail(24001, "Invalid command submission parameters", 400);
        }
        if (submission.elements.empty() || submission.elements.size() > 256) {
            common::fail(24001, "下发要素数量必须在 1 - 256 之间", 400);
        }
        const auto requestPayload = requestPayloadJson(submission);
        co_await ruvia::pg_transaction(transaction).advisory_lock(submission.actor + ":" + submission.idempotencyKey, service::message::lock::kCommandIdempotencySeed);

        const auto sameRequest = ruvia::db_expr::binary(
            ruvia::db_expr::binary(Request::column<"device_id">().to_expr(), Op::equal, (ruvia::db_expr::value(submission.deviceId)).cast(Type::uuid)),
            Op::and_,
            ruvia::db_expr::binary(Request::column<"payload">().to_expr(), Op::equal, (ruvia::db_expr::value(requestPayload)).cast(Type::jsonb))
        );
        auto priorBuilder = transaction.template repository<Request>().query_builder();
        priorBuilder.select({ { "id", (Request::column<"id">().to_expr()).cast(Type::text) }, { "same", sameRequest } })
            .where(Request::column<"actor">().to_expr() == ruvia::db_expr::value(submission.actor))
            .and_where(Request::column<"idempotency_key">().to_expr() == (ruvia::db_expr::value(submission.idempotencyKey)).cast(Type::uuid));
        const auto priorRows = co_await priorBuilder.get_raw_many();
        if (!priorRows.empty()) {
            if (!priorRows.front()[1].template as<bool>().value_or(false)) {
                common::fail(24004, "幂等键已用于不同的指令请求", 409);
            }
            auto acceptedBuilder = transaction.template repository<Operation>().query_builder();
            acceptedBuilder.select({ { "id", (Operation::column<"id">().to_expr()).cast(Type::text) } })
                .where(Operation::column<"request_id">().to_expr() == (ruvia::db_expr::value(priorRows.front()[0].template as<std::string_view>().value_or(std::string_view{}))).cast(Type::uuid))
                .order_by(Operation::column<"ordinal">().to_expr());
            std::vector<std::string> commandIds;
            for (const auto& row : co_await acceptedBuilder.get_raw_many()) {
                commandIds.emplace_back(row[0].template as<std::string_view>().value_or(std::string_view{}));
            }
            co_return commandIds;
        }

        // 设备共享锁与编译读取同属本事务：配置写入方的排他锁会等待命令提交完成。
        auto deviceLockBuilder = transaction.template repository<Device>().query_builder();
        deviceLockBuilder.select({ { "id", Device::column<"id">().to_expr() } })
            .where(Device::column<"id">().to_expr() == (ruvia::db_expr::value(submission.deviceId)).cast(Type::uuid))
            .lock({ .mode_ = ruvia::db_row_lock::share });
        (void)co_await deviceLockBuilder.get_raw_many();

        std::vector<service::collector::CommandElementValue> requested;
        requested.reserve(submission.elements.size());
        for (const auto& [elementId, value] : submission.elements) {
            requested.push_back({ elementId, value });
        }
        const auto prepared = co_await compileDevice(context, submission.deviceId, std::move(requested), transaction, submission.mqttMessageId, prefetched);

        const auto requestId = service::utils::nextUuid(context.template worker_state<service::common::UuidV7State>());
        const std::array<std::string_view, 5> requestColumns{ Request::column<"id">().name(), Request::column<"actor">().name(), Request::column<"idempotency_key">().name(), Request::column<"device_id">().name(), Request::column<"payload">().name() };
        ruvia::db_values_builder requestValues(requestColumns);
        requestValues.row({ (ruvia::db_expr::value(requestId)).cast(Type::uuid), ruvia::db_expr::value(submission.actor), (ruvia::db_expr::value(submission.idempotencyKey)).cast(Type::uuid), (ruvia::db_expr::value(submission.deviceId)).cast(Type::uuid), (ruvia::db_expr::value(requestPayload)).cast(Type::jsonb) });
        auto requestBuilder = transaction.template repository<Request>().insert_builder();
        requestBuilder.insert_from(requestColumns, requestValues.query());
        (void)co_await requestBuilder.execute();

        auto commandIds = co_await appendPrepared(context, transaction, prepared, requestId, submission);
        if (stop.stop_requested()) {
            common::fail(service::common::kServiceUnavailableErrorCode, "Command submission cancelled", 503);
        }
        co_return commandIds;
    }

  private:
    static std::string requestPayloadJson(const CommandSubmission& submission) {
        std::string pairs = "[";
        for (const auto& [elementId, value] : submission.elements) {
            if (pairs.size() > 1) {
                pairs += ',';
            }
            pairs += "[" + service::utils::jsonQuoted(elementId) + "," + service::utils::jsonQuoted(value) + "]";
        }
        pairs += ']';
        if (submission.mqttMessageId.empty()) {
            return pairs;
        }
        return "{\"elements\":" + pairs + ",\"mqttMessageId\":" + service::utils::jsonQuoted(submission.mqttMessageId) + "}";
    }

    template <typename Context>
    static ruvia::task<std::vector<std::string>> appendPrepared(Context& context, ruvia::db_transaction& transaction, const Prepared& prepared, std::string_view requestId, const CommandSubmission& submission) {
        using Type = ruvia::db_data_type;
        using Operation = persistence::CommandOperationEntity;
        using Attempt = persistence::CommandAttemptEntity;
        using Device = service::configuration::persistence::DeviceEntity;
        using IoSource = service::configuration::persistence::ExternalIoSourceEntity;
        using Outbox = service::messaging::persistence::OutboxEventEntity;
        if (prepared.dispatches.empty() || prepared.dispatches.size() > 256) {
            common::fail(service::common::kBadGatewayErrorCode, "Invalid prepared command batch", 502);
        }
        const std::string_view kind = prepared.kind == PendingQueueKind::List ? "list" : "stream";
        std::vector<std::string> commandIds;
        commandIds.reserve(prepared.dispatches.size());

        const std::array<std::string_view, 7> attemptColumns{ Attempt::column<"operation_id">().name(), Attempt::column<"queue_key">().name(), Attempt::column<"queue_kind">().name(), Attempt::column<"payload">().name(), Attempt::column<"submitted_by">().name(), Attempt::column<"node_id">().name(), Attempt::column<"max_length">().name() };
        ruvia::db_values_builder attemptValues(attemptColumns);
        ruvia::db_query operationInput;
        ruvia::db_query eventInput;
        std::int32_t ordinal = 0;
        for (const auto& dispatch : prepared.dispatches) {
            const auto& task = dispatch.task;
            if (!ruvia::uuid::try_parse(task.messageId) || task.deviceId != submission.deviceId) {
                common::fail(service::common::kBadGatewayErrorCode, "Invalid prepared command", 502);
            }
            std::string elements = "[";
            for (const auto& [elementId, value] : task.elements) {
                if (elements.size() > 1) {
                    elements += ',';
                }
                elements += "{\"elementId\":" + service::utils::jsonQuoted(elementId) + ",\"value\":" + service::utils::jsonQuoted(value) + "}";
            }
            elements += ']';
            std::string payload = "[";
            const auto appendPayload = [&payload](std::string_view value) {
                if (payload.size() > 1) {
                    payload += ',';
                }
                payload += service::utils::jsonQuoted(value);
            };
            if (prepared.kind == PendingQueueKind::List) {
                appendPayload(ruvia::encode_upper_hex(dispatch.listPayload));
            } else {
                for (const auto& field : dispatch.streamFields) {
                    appendPayload(field.name);
                    appendPayload(field.value);
                }
            }
            payload += ']';

            operationInput.values({
                (ruvia::db_expr::value(task.messageId)).cast(Type::uuid),
                (ruvia::db_expr::value(ordinal++)).cast(Type::integer),
                ruvia::db_expr::value(task.deviceCode),
                ruvia::db_expr::value(task.protocol),
                (ruvia::db_expr::value(elements)).cast(Type::jsonb),
            });
            attemptValues.row({
                (ruvia::db_expr::value(task.messageId)).cast(Type::uuid),
                ruvia::db_expr::value(prepared.queue),
                ruvia::db_expr::value(kind),
                (ruvia::db_expr::value(payload)).cast(Type::jsonb),
                ruvia::db_expr::value(submission.actor),
                ruvia::db_expr::value(prepared.nodeId),
                ruvia::db_expr::value(static_cast<std::int32_t>(prepared.maximum)),
            });
            const auto eventId = service::utils::nextUuid(context.template worker_state<service::common::UuidV7State>());
            eventInput.values({
                (ruvia::db_expr::value(task.messageId)).cast(Type::uuid),
                (ruvia::db_expr::value(eventId)).cast(Type::uuid),
            });
            commandIds.push_back(task.messageId);
        }

        ruvia::db_query ioModel;
        ioModel.select({ IoSource::column<"protocol_config_id">().to_expr() })
            .from(IoSource::table_name())
            .where(IoSource::column<"device_id">() == (ruvia::db_expr::value(submission.deviceId)).cast(Type::uuid))
            .limit(1);
        const auto modelId = ruvia::db_expr::case_when(
            { { ruvia::db_expr::table_column("incoming", "protocol") == ruvia::db_expr::value("ExternalIO"), ruvia::db_expr::subquery(ioModel) } },
            Device::column<"protocol_config_id">("d").to_expr()
        );
        ruvia::db_query operationSource;
        operationSource
            .select({
                ruvia::db_expr::table_column("incoming", "id"),
                (ruvia::db_expr::value(requestId)).cast(Type::uuid),
                ruvia::db_expr::table_column("incoming", "ordinal"),
                (ruvia::db_expr::value(submission.deviceId)).cast(Type::uuid),
                ruvia::db_expr::table_column("incoming", "device_code"),
                ruvia::db_expr::table_column("incoming", "protocol"),
                ruvia::db_expr::value("ACCEPTED"),
                ruvia::db_expr::table_column("incoming", "elements"),
                modelId,
            })
            .from("incoming", "incoming")
            .join(ruvia::db_join_type::inner, Device::table_name(), "d", Device::column<"id">("d").to_expr() == (ruvia::db_expr::value(submission.deviceId)).cast(Type::uuid));
        const std::array<std::string_view, 9> operationColumns{ Operation::column<"id">().name(), Operation::column<"request_id">().name(), Operation::column<"ordinal">().name(), Operation::column<"device_id">().name(), Operation::column<"device_code">().name(), Operation::column<"protocol">().name(), Operation::column<"status">().name(), Operation::column<"elements">().name(), Operation::column<"model_id">().name() };
        const std::array<ruvia::borrowed_text, 5> operationIncomingCols{ { "id", "ordinal", "device_code", "protocol", "elements" } };
        auto operationBuilder = transaction.template repository<Operation>().insert_builder();
        operationBuilder
            .with("incoming", operationInput, { .columns_ = operationIncomingCols })
            .insert_from(operationColumns, operationSource);
        (void)co_await operationBuilder.execute();

        auto attemptBuilder = transaction.template repository<Attempt>().insert_builder();
        attemptBuilder.insert_from(attemptColumns, attemptValues.query());
        (void)co_await attemptBuilder.execute();

        ruvia::db_query event;
        const auto key = [](std::string_view name) {
            return (ruvia::db_expr::value(name)).cast(Type::text);
        };
        event
            .select({
                ruvia::db_expr::table_column("ev", "event_id"),
                ruvia::db_expr::value("device.command.accepted"),
                ruvia::db_expr::value("command"),
                (Operation::column<"device_id">("op").to_expr()).cast(Type::text),
                ruvia::db_expr::value("updated"),
                ruvia::db_expr::value(std::int32_t{ 2 }),
                ruvia::pg_expr::jsonb_build_object({
                    key("device_code"),
                    Operation::column<"device_code">("op").to_expr(),
                    key("data"),
                    ruvia::pg_expr::jsonb_build_object({
                        key("commandId"),
                        (Operation::column<"id">("op").to_expr()).cast(Type::text),
                        key("status"),
                        Operation::column<"status">("op").to_expr(),
                        key("reason"),
                        Operation::column<"reason">("op").to_expr(),
                        key("elements"),
                        Operation::column<"elements">("op").to_expr(),
                        key("actualValues"),
                        Operation::column<"actual_values">("op").to_expr(),
                    }),
                }),
            })
            .from("ev", "ev")
            .join(ruvia::db_join_type::inner, Operation::table_name(), "op", Operation::column<"id">("op").to_expr() == ruvia::db_expr::table_column("ev", "operation_id"));
        const std::array<std::string_view, 7> eventColumns{ Outbox::column<"id">().name(), Outbox::column<"event_type">().name(), Outbox::column<"aggregate_type">().name(), Outbox::column<"aggregate_id">().name(), Outbox::column<"action">().name(), Outbox::column<"schema_version">().name(), Outbox::column<"payload">().name() };
        const std::array<ruvia::borrowed_text, 2> eventIncomingCols{ { "operation_id", "event_id" } };
        auto eventBuilder = transaction.template repository<Outbox>().insert_builder();
        eventBuilder
            .with("ev", eventInput, { .columns_ = eventIncomingCols })
            .insert_from(eventColumns, event);
        (void)co_await eventBuilder.execute();
        co_return commandIds;
    }

    template <typename Context>
    static ruvia::task<Prepared> compileDevice(Context& context, std::string_view deviceId, std::vector<service::collector::CommandElementValue> requested, ruvia::db_transaction& transaction, std::string_view mqttMessageId, const PrefetchedTarget& prefetched) {
        // 在提交事务内读取：调用方已持有设备共享锁。

        using Op = ruvia::db_binary_operator;
        using Type = ruvia::db_data_type;
        const auto parameters = service::configuration::persistence::DeviceEntity::column<"protocol_params">("d").to_expr();
        const auto text = [&](ruvia::db_expr object, std::string_view key) {
            return ruvia::pg_expr::json_get_text(object, key);
        };
        const auto boolean = [&](ruvia::db_expr value) {
            return ruvia::db_expr::binary(ruvia::db_expr::call("lower", { ruvia::db_expr::coalesce({ value, ruvia::db_expr::value("") }) }), Op::in, ruvia::db_expr::list({ ruvia::db_expr::value("true"), ruvia::db_expr::value("t"), ruvia::db_expr::value("1"), ruvia::db_expr::value("yes"), ruvia::db_expr::value("y"), ruvia::db_expr::value("on") }));
        };
        const auto nodeConfig = ruvia::pg_expr::json_get(service::edge::persistence::EdgeNodeEntity::column<"status">("n").to_expr(), "config");
        const auto version = [&](std::string_view key) {
            const auto value = text(nodeConfig, key);
            return ruvia::db_expr::coalesce({ ruvia::db_expr::case_when({ { ruvia::pg_expr::regex(ruvia::db_expr::coalesce({ value, ruvia::db_expr::value("") }), "^-?[0-9]{1,18}$"), (value).cast(Type::big_int) } }), ruvia::db_expr::value(0) });
        };
        auto applied = ruvia::db_expr::binary(service::configuration::persistence::LinkEntity::column<"status">("l").to_expr(), Op::equal, ruvia::db_expr::value("enabled"));
        applied = ruvia::db_expr::binary(applied, Op::and_, ruvia::db_expr::binary(service::edge::persistence::EdgeNodeEntity::column<"enrollment_status">("n").to_expr(), Op::equal, ruvia::db_expr::value("approved")));
        applied = ruvia::db_expr::binary(applied, Op::and_, boolean(text(service::edge::persistence::EdgeNodeEntity::column<"capability">("n").to_expr(), "deviceConfig")));
        applied = ruvia::db_expr::binary(applied, Op::and_, ruvia::db_expr::binary(ruvia::db_expr::coalesce({ text(nodeConfig, "state"), ruvia::db_expr::value("idle") }), Op::equal, ruvia::db_expr::value("applied")));
        applied = ruvia::db_expr::binary(applied, Op::and_, ruvia::db_expr::binary(version("activeVersion"), Op::equal, version("desiredVersion")));
        auto routeQueryBuilder = transaction.template repository<service::configuration::persistence::DeviceEntity>().query_builder("d");
        routeQueryBuilder.select({ { "edge_node_id", ruvia::db_expr::coalesce({ (service::configuration::persistence::LinkEntity::column<"edge_node_id">("l").to_expr()).cast(Type::text), ruvia::db_expr::value("") }) }, { "value1", ruvia::db_expr::case_when({ { ruvia::pg_expr::json_has_key(parameters, "remote_control"), boolean(text(parameters, "remote_control")) } }, ruvia::db_expr::value(true)) }, { "value2", ruvia::db_expr::coalesce({ applied, ruvia::db_expr::value(false) }) } }).template join<service::configuration::persistence::LinkEntity>(ruvia::db_join_type::inner, "l", service::configuration::persistence::LinkEntity::column<"id">("l").to_expr() == service::configuration::persistence::DeviceEntity::column<"link_id">("d").to_expr()).template join<service::configuration::persistence::DeviceModelEntity>(ruvia::db_join_type::inner, "p", service::configuration::persistence::DeviceModelEntity::column<"device_id">("p").to_expr() == service::configuration::persistence::DeviceEntity::column<"id">("d").to_expr()).template join<service::edge::persistence::EdgeNodeEntity>(ruvia::db_join_type::left, "n", service::edge::persistence::EdgeNodeEntity::column<"id">("n").to_expr() == service::configuration::persistence::LinkEntity::column<"edge_node_id">("l").to_expr()).and_where(service::configuration::persistence::DeviceEntity::column<"id">("d").to_expr() == (ruvia::db_expr::value(deviceId)).cast(Type::uuid)).and_where(service::configuration::persistence::DeviceEntity::column<"deleted_at">("d").is_null()).and_where(service::configuration::persistence::DeviceEntity::column<"status">("d").to_expr() == ruvia::db_expr::value("enabled")).and_where(service::configuration::persistence::LinkEntity::column<"deleted_at">("l").is_null()).and_where(service::configuration::persistence::DeviceModelEntity::column<"deleted_at">("p").is_null()).and_where(service::configuration::persistence::DeviceModelEntity::column<"enabled">("p").is_true()).limit(1);
        const auto edge = co_await routeQueryBuilder.get_raw_many();
        if (!edge.empty() && !edge.front()[0].template as<std::string_view>().value_or(std::string_view{}).empty()) {
            if (!mqttMessageId.empty()) {
                service::common::fail(24001, "MQTT 消息选择不适用于边缘协议", 400);
            }
            if (!edge.front()[2].template as<bool>().value_or(false)) {
                service::common::fail(24003, "边缘节点设备配置尚未生效", 409);
            }
            co_return co_await enqueueEdgeDevice(context, deviceId, std::move(requested), edge.front()[0].template as<std::string_view>().value_or(std::string_view{}), edge.front()[1].template as<bool>().value_or(false), transaction, prefetched);
        }

        auto devices = co_await service::configuration::loadDeviceDefinitions(transaction, deviceId);
        if (devices.empty()) {
            service::common::fail(24003, "设备、链路或协议配置未启用", 409);
        }
        const auto device = devices.begin();
        try {
            (void)service::collector::command::resolve(*device, requested, mqttMessageId);
        } catch (const std::invalid_argument& error) {
            service::common::fail(24001, error.what(), 400);
        }

        const auto& route = prefetched.collectorRoute;
        if (!route) {
            service::common::fail(24003, "设备离线或没有可用的南桥连接", 409);
        }
        const auto& definition = service::collector::protocolDefinition(device->protocol);
        auto tasks = service::collector::command::groupElements(definition, std::move(requested));

        std::vector<PendingDispatch> dispatches;
        dispatches.reserve(tasks.size());
        for (const auto& elements : tasks) {
            PendingDispatch dispatch;
            auto& task = dispatch.task;
            task.messageId = service::utils::nextUuid(context.template worker_state<service::common::UuidV7State>());
            task.groupKey = "device:" + device->id;
            task.protocol = device->protocol;
            task.transport = definition.commandTransport == service::collector::CommandTransport::DeviceConfigured
                ? device->modbusMode
                : "RAW";
            task.kind = "command";
            task.mqttMessageId = mqttMessageId;
            task.linkId = device->linkId;
            task.deviceId = device->id;
            task.deviceCode = device->code;
            task.responseTimeoutMs = 5000;
            task.maxAttempts = 1;
            task.connectionId = route->connectionId;
            task.sessionEpoch = route->sessionEpoch;
            task.createdAtMs = message::utcNowMilliseconds();
            for (const auto& element : elements) {
                task.elements.emplace_back(element.elementId, element.value);
            }
            dispatch.streamFields = message::protocolTaskFields(task);
            dispatches.push_back(std::move(dispatch));
        }
        co_return Prepared{
            .queue = message::commandStream(route->workerIndex, true, route->instanceId),
            .kind = PendingQueueKind::Stream,
            .dispatches = std::move(dispatches),
            .maximum = 10000
        };
    }

    template <typename Context>
    static ruvia::task<Prepared>
    enqueueEdgeDevice(Context& context, std::string_view deviceId, std::vector<service::collector::CommandElementValue> requested, std::string_view nodeId, bool remoteControl, ruvia::db_transaction& transaction, const PrefetchedTarget& prefetched) {
        if (!remoteControl) {
            service::common::fail(18005, "设备未开启远程控制", 403);
        }
        if (!prefetched.edgeOnline || prefetched.edgeNodeId != nodeId) {
            service::common::fail(24003, "边缘节点离线，无法下发设备命令", 409);
        }

        using Device = service::configuration::persistence::DeviceEntity;
        using Link = service::configuration::persistence::LinkEntity;
        auto query = service::configuration::deviceModelsQuery(transaction);
        query.and_where(Device::column<"id">("d").to_expr() == (ruvia::db_expr::value(deviceId)).cast(ruvia::db_data_type::uuid))
            .and_where(Link::column<"execution">("l").to_expr() == ruvia::db_expr::value("edge"))
            .and_where(Link::column<"edge_node_id">("l").to_expr() == (ruvia::db_expr::value(nodeId)).cast(ruvia::db_data_type::uuid))
            .and_where(Link::column<"deleted_at">("l").is_null());
        auto models = co_await service::configuration::loadDeviceModels(transaction, query);
        if (models.empty()) {
            service::common::fail(24001, "边缘设备协议配置不可用", 400);
        }
        if (models.front().configurationInvalid) {
            service::common::fail(24001, "边缘设备 SL651 协议配置无效", 400);
        }
        const auto& device = models.front().device;
        const auto& ioPoints = models.front().externalIo;
        const auto ioPoint = std::find_if(ioPoints.begin(), ioPoints.end(), [&](const auto& point) {
            return std::ranges::any_of(requested, [&](const auto& value) {
                return value.elementId == point.id;
            });
        });
        if (ioPoint != ioPoints.end()) {
            if (requested.size() != 1 || requested.front().elementId != ioPoint->id || ioPoint->kind != "DO") {
                service::common::fail(24001, "外部 IO 命令必须单独选择一个可写 DO 点位", 400);
            }
            auto value = requested.front().value;
            if (value == "true") {
                value = "1";
            }
            if (value == "false") {
                value = "0";
            }
            if (value != "0" && value != "1") {
                service::common::fail(24001, "DO 值必须为 0 或 1", 400);
            }
            using Node = service::edge::persistence::EdgeNodeEntity;
            auto capabilityBuilder = transaction.template repository<Node>().query_builder();
            capabilityBuilder.select({ { "capability", Node::column<"capability">().to_expr() } })
                .where((Node::column<"id">() == nodeId));
            const auto rows = co_await capabilityBuilder.get_raw_many();
            if (rows.empty()) {
                service::common::fail(24001, "边缘节点不存在", 400);
            }
            const auto parsedRoot = ruvia::json_value::parse(rows.front()[0].template as<std::string_view>().value_or("{}"));
            if (!parsedRoot.has_value()) {
                throw std::runtime_error("invalid external IO capability");
            }
            const auto& root = parsedRoot.value();
            const auto io = root.template get<ruvia::json_value>("externalIo").take_value();
            bool allowed = false;
            if (io && io->template get<bool>("supported").take_value().value_or(false)) {
                if (const auto channels = io->template get<ruvia::json_value>("channels").take_value()) {
                    (void)channels->for_each_element([&](const ruvia::json_value& channel) {
                        const auto name = channel.get<ruvia::string>("channel").take_value();
                        const auto kind = channel.get<ruvia::string>("kind").take_value();
                        allowed = allowed || (name && kind && name->view() == ioPoint->channel && kind->view() == "DO" && channel.get<bool>("available").take_value().value_or(false) && channel.get<bool>("controllable").take_value().value_or(false));
                        return true;
                    });
                }
            }
            if (!allowed) {
                service::common::fail(24005, "节点未声明可用的外部 IO 输出", 409);
            }
            PendingDispatch dispatch;
            auto& task = dispatch.task;
            task.messageId = service::utils::nextUuid(context.template worker_state<service::common::UuidV7State>());
            task.groupKey = "device:" + device.id;
            task.protocol = "ExternalIO";
            task.transport = "EDGE";
            task.kind = "command";
            task.deviceId = device.id;
            task.deviceCode = device.code;
            task.responseTimeoutMs = 5000;
            task.maxAttempts = 1;
            task.createdAtMs = message::utcNowMilliseconds();
            task.elements.emplace_back(ioPoint->id, value);
            auto envelope = service::edge::protocol::outbound(service::utils::nextUuid(context.template worker_state<service::common::UuidV7State>()), task.createdAtMs, context.template worker_state<service::edge::config::PlatformIdentity>().id, nodeId);
            auto* command = envelope.mutable_command_request();
            if (!setUuid(command->mutable_command_id(), task.messageId) || !setUuid(command->mutable_device_id(), task.deviceId)) {
                service::common::fail(24006, "边缘命令标识无效", 500);
            }
            command->set_external_io(true);
            command->set_timeout_ms(5000);
            command->set_readback_count(1);
            auto* element = command->add_values();
            element->set_element_id(ioPoint->id);
            element->mutable_expected()->set_kind(service::edge::pb::VALUE_STRING);
            element->mutable_expected()->set_string_value(value);
            dispatch.listPayload = service::edge::protocol::encode(envelope);
            if (dispatch.listPayload.empty()) {
                service::common::fail(24006, "边缘命令编码失败", 500);
            }
            co_return Prepared{ .queue = service::message::edge::commandQueueKey(nodeId), .kind = PendingQueueKind::List, .dispatches = { std::move(dispatch) }, .maximum = 1024, .nodeId = std::string(nodeId) };
        }
        service::collector::command::ResolvedCommand resolved;
        try {
            resolved = service::collector::command::resolve(device, requested);
        } catch (const std::invalid_argument& error) {
            service::common::fail(24001, error.what(), 400);
        }
        if (device.protocol == "SL651" && resolved.elements.size() > 8) {
            service::common::fail(24001, "SL651 边缘命令最多包含 8 个要素", 400);
        }

        auto tasks = service::collector::command::groupElements(
            service::collector::protocolDefinition(device.protocol),
            std::move(requested)
        );

        std::vector<PendingDispatch> dispatches;
        dispatches.reserve(tasks.size());
        for (const auto& elements : tasks) {
            PendingDispatch dispatch;
            auto& task = dispatch.task;
            task.messageId = service::utils::nextUuid(context.template worker_state<service::common::UuidV7State>());
            task.groupKey = "device:" + device.id;
            task.protocol = device.protocol;
            task.transport = "EDGE";
            task.kind = "command";
            task.deviceId = device.id;
            task.deviceCode = device.code;
            task.responseTimeoutMs = 5000;
            task.maxAttempts = 1;
            task.createdAtMs = message::utcNowMilliseconds();
            for (const auto& element : elements) {
                task.elements.emplace_back(element.elementId, element.value);
            }

            auto envelope = service::edge::protocol::outbound(service::utils::nextUuid(context.template worker_state<service::common::UuidV7State>()), service::message::utcNowMilliseconds(), context.template worker_state<service::edge::config::PlatformIdentity>().id, nodeId);
            auto* command = envelope.mutable_command_request();
            if (!setUuid(command->mutable_command_id(), task.messageId) ||
                !setUuid(command->mutable_device_id(), task.deviceId)) {
                service::common::fail(24006, "边缘命令标识无效", 500);
            }
            command->set_timeout_ms(5000);
            command->set_readback_count(1);
            command->set_fast_read_duration_sec(static_cast<std::uint32_t>(device.commandFastReadDuration));
            command->set_fast_read_interval_sec(static_cast<std::uint32_t>(device.commandFastReadInterval));
            for (const auto& element : elements) {
                if (element.elementId.size() > 64 || element.value.size() > 128) {
                    service::common::fail(24001, "边缘命令要素 ID 最长 64 字符、值最长 128 字符", 400);
                }
                auto* value = command->add_values();
                value->set_element_id(element.elementId);
                auto* expected = value->mutable_expected();
                expected->set_kind(service::edge::pb::VALUE_STRING);
                expected->set_string_value(element.value);
            }
            dispatch.listPayload = service::edge::protocol::encode(envelope);
            if (dispatch.listPayload.empty()) {
                service::common::fail(24006, "边缘命令编码失败", 500);
            }
            dispatches.push_back(std::move(dispatch));
        }
        co_return Prepared{
            .queue = service::message::edge::commandQueueKey(nodeId),
            .kind = PendingQueueKind::List,
            .dispatches = std::move(dispatches),
            .maximum = 1024,
            .nodeId = std::string(nodeId)
        };
    }

    static bool setUuid(std::string* output, std::string_view text) {
        const auto id = ruvia::uuid::try_parse(text);
        if (!id) {
            return false;
        }
        output->assign(ruvia::as_chars(id->bytes()));
        return true;
    }
};

} // namespace service::command
