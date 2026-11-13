#pragma once
#include <algorithm>
#include <array>
#include <charconv>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <memory_resource>
#include <optional>
#include <set>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include <ruvia/core/stop_token.h>
#include <ruvia/core/task.h>
#include <ruvia/web/db/db_query.h>
#include <ruvia/web/db/db_repository.h>
#include <ruvia/web/web_worker.h>

#include "service/common/http.h"
#include "service/common/message.h"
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
#include "service/features/messaging/messaging.entity.h"
#include "service/utils/json.h"
#include "service/utils/number.h"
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
        if (value.kind() != ruvia::redis_value::kind_type::string || value.string().empty()) {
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

// 在调用方事务内为命令状态变化追加 device.command.updated 外发事件（payload 取自 command_operation 当前行）。
template <typename Database>
ruvia::task<void> appendUpdatedEvent(Database& db, std::string_view commandId, std::string_view eventId) {
    using Operation = persistence::CommandOperationEntity;
    using Outbox = service::messaging::persistence::OutboxEventEntity;
    ruvia::db_query operation;
    operation.select({ operation.cast(operation.value(eventId), ruvia::db_data_type::uuid), operation.value("device.command.updated"), operation.value("command"), operation.cast(operation.column(Operation::column_name<"device_id">()), ruvia::db_data_type::text), operation.value("updated"), operation.value(2), operation.call("jsonb_build_object", { operation.cast(operation.value("device_code"), ruvia::db_data_type::text), operation.column(Operation::column_name<"device_code">()), operation.cast(operation.value("data"), ruvia::db_data_type::text), operation.call("jsonb_build_object", { operation.cast(operation.value("commandId"), ruvia::db_data_type::text), operation.cast(operation.column(Operation::column_name<"id">()), ruvia::db_data_type::text), operation.cast(operation.value("status"), ruvia::db_data_type::text), operation.column(Operation::column_name<"status">()), operation.cast(operation.value("reason"), ruvia::db_data_type::text), operation.column(Operation::column_name<"reason">()), operation.cast(operation.value("elements"), ruvia::db_data_type::text), operation.column(Operation::column_name<"elements">()), operation.cast(operation.value("actualValues"), ruvia::db_data_type::text), operation.column(Operation::column_name<"actual_values">()) }) }) })
        .from(Operation::table_name())
        .and_where(operation.binary(operation.column(Operation::column_name<"id">()), ruvia::db_binary_operator::equal, operation.cast(operation.value(commandId), ruvia::db_data_type::uuid)));
    const std::array<std::string_view, 7> outboxColumns{ Outbox::column_name<"id">(), Outbox::column_name<"event_type">(), Outbox::column_name<"aggregate_type">(), Outbox::column_name<"aggregate_id">(), Outbox::column_name<"action">(), Outbox::column_name<"schema_version">(), Outbox::column_name<"payload">() };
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
        auto tx = co_await context.db().begin_transaction();
        using Op = ruvia::db_binary_operator;
        using Type = ruvia::db_data_type;
        ruvia::db_query pending;
        auto pendingBuilder = tx.template repository<service::command::persistence::CommandAttemptEntity>().query_builder("a");

        const std::array<ruvia::borrowed_text, 2> lockedTables1{ { "a", "o" } };
        pendingBuilder.select({ { "operation_id", pending.cast(service::command::persistence::CommandAttemptEntity::column<"operation_id">().expression(pending, "a"), Type::text) }, { "queue_key", service::command::persistence::CommandAttemptEntity::column<"queue_key">().expression(pending, "a") }, { "queue_kind", service::command::persistence::CommandAttemptEntity::column<"queue_kind">().expression(pending, "a") }, { "node_id", service::command::persistence::CommandAttemptEntity::column<"node_id">().expression(pending, "a") }, { "max_length", pending.cast(service::command::persistence::CommandAttemptEntity::column<"max_length">().expression(pending, "a"), Type::text) }, { "device_id", pending.cast(service::command::persistence::CommandOperationEntity::column<"device_id">().expression(pending, "o"), Type::text) }, { "device_code", service::command::persistence::CommandOperationEntity::column<"device_code">().expression(pending, "o") }, { "protocol", service::command::persistence::CommandOperationEntity::column<"protocol">().expression(pending, "o") }, { "created_at", pending.cast(pending.cast(pending.binary(pending.extract(ruvia::db_date_part::epoch, service::command::persistence::CommandOperationEntity::column<"created_at">().expression(pending, "o")), Op::multiply, pending.value(1000)), Type::big_int), Type::text) } }).template join<service::command::persistence::CommandOperationEntity>(ruvia::db_join_type::inner, "o", pending.binary(service::command::persistence::CommandOperationEntity::column<"id">().expression(pending, "o"), Op::equal, service::command::persistence::CommandAttemptEntity::column<"operation_id">().expression(pending, "a"))).and_where(pending.unary(ruvia::db_unary_operator::is_null, service::command::persistence::CommandAttemptEntity::column<"claimed_at">().expression(pending, "a"))).and_where(pending.binary(service::command::persistence::CommandAttemptEntity::column<"deadline">().expression(pending, "a"), Op::greater, pending.call("now"))).and_where(pending.binary(service::command::persistence::CommandOperationEntity::column<"status">().expression(pending, "o"), Op::equal, pending.value("ACCEPTED"))).add_order_by(service::command::persistence::CommandOperationEntity::column<"created_at">().expression(pending, "o")).set_lock({ .mode_ = ruvia::db_row_lock::update, .skip_locked_ = true, .tables_ = lockedTables1 }).limit(16);
        const auto rows = co_await pendingBuilder.get_raw_many();
        for (const auto& row : rows) {
            const auto id = row[0].value().value_or(std::string_view{});
            ruvia::db_query claim;
            auto claimBuilder = tx.template repository<service::command::persistence::CommandAttemptEntity>().update_builder();
            claimBuilder.set(service::command::persistence::CommandAttemptEntity::column_name<"claimed_at">(), claim.call("now")).and_where(claim.binary(claim.column(service::command::persistence::CommandAttemptEntity::column_name<"operation_id">()), Op::equal, claim.cast(claim.value(id), Type::uuid)));
            (void)co_await claimBuilder.execute();
            ruvia::db_query operation;
            auto operationBuilder = tx.template repository<service::command::persistence::CommandOperationEntity>().update_builder();
            operationBuilder.set(service::command::persistence::CommandOperationEntity::column_name<"status">(), operation.value("DISPATCHING")).and_where(operation.binary(operation.column(service::command::persistence::CommandOperationEntity::column_name<"id">()), Op::equal, operation.cast(operation.value(id), Type::uuid)));
            (void)co_await operationBuilder.execute();
        }
        co_await tx.commit();
        for (const auto& row : rows) {
            const auto cell = [&](std::size_t index) {
                return row[index].value().value_or(std::string_view{});
            };
            std::string failure;
            bool published = false;
            try {
                ruvia::db_query payload;
                auto payloadBuilder = context.db().template repository<service::command::persistence::CommandAttemptEntity>().query_builder();

                const std::array<ruvia::db_source_column, 2> sourceColumns2{ { { .name_ = "value" }, { .name_ = "idx" } } };
                payloadBuilder.select({ { "value", payload.column("value") } }).join_function(ruvia::db_join_type::cross, payload.call("jsonb_array_elements_text", { payload.column(service::command::persistence::CommandAttemptEntity::column_name<"payload">()) }), "p", {}, { .with_ordinality_ = true, .columns_ = sourceColumns2 }).and_where(payload.binary(payload.column(service::command::persistence::CommandAttemptEntity::column_name<"operation_id">()), Op::equal, payload.cast(payload.value(cell(0)), Type::uuid))).add_order_by(payload.column("idx"));
                const auto values = co_await payloadBuilder.get_raw_many();
                PendingDispatch item;
                item.task.messageId = cell(0);
                item.task.deviceId = cell(5);
                item.task.deviceCode = cell(6);
                item.task.protocol = cell(7);
                item.task.createdAtMs = utils::parseInt64(cell(8)).value_or(0);
                const bool list = cell(2) == "list";
                if (list) {
                    const auto bytes = message::fromHex(values.front()[0].value().value_or(std::string_view{}));
                    item.listPayload.assign(reinterpret_cast<const char*>(bytes.data()), bytes.size());
                } else {
                    for (std::size_t index = 0; index + 1 < values.size(); index += 2) {
                        item.streamFields.push_back({ std::string(values[index][0].value().value_or(std::string_view{})), std::string(values[index + 1][0].value().value_or(std::string_view{})) });
                    }
                }
                const std::vector<PendingDispatch> pending{ std::move(item) };
                published = co_await dispatchPendingBatch(context.redis(), context.template worker_state<std::optional<common::WorkerIdentity>>().value().channels, cell(1), list ? PendingQueueKind::List : PendingQueueKind::Stream, pending, static_cast<std::size_t>(utils::parseInt64(cell(4)).value_or(1)));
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
            auto update = co_await context.db().begin_transaction();
            ruvia::db_query outcome;
            auto outcomeBuilder = update.template repository<service::command::persistence::CommandOperationEntity>().update_builder();
            outcomeBuilder.set(service::command::persistence::CommandOperationEntity::column_name<"status">(), outcome.value(next)).set(service::command::persistence::CommandOperationEntity::column_name<"reason">(), outcome.value(failure)).set(service::command::persistence::CommandOperationEntity::column_name<"completed_at">(), outcome.case_when({ { outcome.binary(outcome.value(next), Op::equal, outcome.value("AWAITING_RESULT")), outcome.null_value() } }, outcome.call("now"))).and_where(outcome.binary(outcome.column(service::command::persistence::CommandOperationEntity::column_name<"id">()), Op::equal, outcome.cast(outcome.value(cell(0)), Type::uuid))).and_where(outcome.binary(outcome.column(service::command::persistence::CommandOperationEntity::column_name<"status">()), Op::equal, outcome.value("DISPATCHING")));
            (void)co_await outcomeBuilder.execute();
            if (published) {
                ruvia::db_query dispatched;
                auto dispatchedBuilder = update.template repository<service::command::persistence::CommandAttemptEntity>().update_builder();
                dispatchedBuilder.set(service::command::persistence::CommandAttemptEntity::column_name<"dispatched_at">(), dispatched.call("now")).and_where(dispatched.binary(dispatched.column(service::command::persistence::CommandAttemptEntity::column_name<"operation_id">()), Op::equal, dispatched.cast(dispatched.value(cell(0)), Type::uuid)));
                (void)co_await dispatchedBuilder.execute();
            } else {
                co_await appendUpdatedEvent(update, cell(0), service::utils::nextUuid(context.template worker_state<service::common::UuidV7State>()));
            }
            co_await update.commit();
            if (published && !cell(3).empty()) {
                co_await edge::dispatch::notifyNode(context.redis(), context.template worker_state<std::optional<common::WorkerIdentity>>().value().channels, cell(3));
            }
        }
        auto expiry = co_await context.db().begin_transaction();
        ruvia::db_query overdue;
        const auto unclaimed = overdue.unary(ruvia::db_unary_operator::is_null, service::command::persistence::CommandAttemptEntity::column<"claimed_at">().expression(overdue, "a"));
        auto overdueBuilder = expiry.template repository<service::command::persistence::CommandOperationEntity>().update_builder("o");
        overdueBuilder.set(service::command::persistence::CommandOperationEntity::column_name<"status">(), overdue.case_when({ { unclaimed, overdue.value(service::message::command::expiredDispatchState(false)) } }, overdue.value(service::message::command::expiredDispatchState(true)))).set(service::command::persistence::CommandOperationEntity::column_name<"reason">(), overdue.case_when({ { unclaimed, overdue.value("dispatch_deadline_expired") } }, overdue.value("result_not_confirmed"))).set(service::command::persistence::CommandOperationEntity::column_name<"completed_at">(), overdue.call("now")).template update_from<service::command::persistence::CommandAttemptEntity>("a").and_where(overdue.binary(service::command::persistence::CommandOperationEntity::column<"id">().expression(overdue, "o"), Op::equal, service::command::persistence::CommandAttemptEntity::column<"operation_id">().expression(overdue, "a"))).and_where(overdue.binary(service::command::persistence::CommandAttemptEntity::column<"deadline">().expression(overdue, "a"), Op::less_equal, overdue.call("now"))).and_where(overdue.binary(service::command::persistence::CommandOperationEntity::column<"status">().expression(overdue, "o"), Op::in, overdue.list({ overdue.value("ACCEPTED"), overdue.value("DISPATCHING"), overdue.value("AWAITING_RESULT") }))).returning({ { "id", overdue.cast(service::command::persistence::CommandOperationEntity::column<"id">().expression(overdue, "o"), Type::text) } });
        const auto expired = co_await overdueBuilder.get_raw_many();
        for (const auto& row : expired) {
            co_await appendUpdatedEvent(expiry, row[0].value().value_or(std::string_view{}), service::utils::nextUuid(context.template worker_state<service::common::UuidV7State>()));
        }
        co_await expiry.commit();
    }

    // 下一次需要认领或过期处理的等待时长；无待处理命令时为空。
    template <typename Context>
    static ruvia::task<std::optional<std::chrono::milliseconds>>
    nextDispatchDelay(Context& context) {
        using Op = ruvia::db_binary_operator;
        ruvia::db_query delayQuery;
        const auto claimable = delayQuery.binary(delayQuery.binary(delayQuery.binary(service::command::persistence::CommandOperationEntity::column<"status">().expression(delayQuery, "o"), Op::equal, delayQuery.value("ACCEPTED")), Op::and_value, delayQuery.unary(ruvia::db_unary_operator::is_null, service::command::persistence::CommandAttemptEntity::column<"claimed_at">().expression(delayQuery, "a"))), Op::and_value, delayQuery.binary(service::command::persistence::CommandAttemptEntity::column<"deadline">().expression(delayQuery, "a"), Op::greater, delayQuery.call("now")));
        const auto deadlineMs = delayQuery.cast(delayQuery.call("ceil", { delayQuery.binary(delayQuery.extract(ruvia::db_date_part::epoch, delayQuery.binary(delayQuery.aggregate("min", { service::command::persistence::CommandAttemptEntity::column<"deadline">().expression(delayQuery, "a") }), Op::subtract, delayQuery.call("now"))), Op::multiply, delayQuery.value(1000)) }), ruvia::db_data_type::big_int);
        auto delayQueryBuilder = context.db().template repository<service::command::persistence::CommandAttemptEntity>().query_builder("a");
        delayQueryBuilder.select({ { "value0", delayQuery.cast(delayQuery.case_when({ { delayQuery.binary(delayQuery.aggregate("count", { delayQuery.star() }), Op::equal, delayQuery.value(0)), delayQuery.null_value() }, { delayQuery.aggregate("bool_or", { claimable }), delayQuery.value(25) } }, delayQuery.greatest({ delayQuery.value(25), deadlineMs })), ruvia::db_data_type::text) } }).template join<service::command::persistence::CommandOperationEntity>(ruvia::db_join_type::inner, "o", delayQuery.binary(service::command::persistence::CommandOperationEntity::column<"id">().expression(delayQuery, "o"), Op::equal, service::command::persistence::CommandAttemptEntity::column<"operation_id">().expression(delayQuery, "a"))).and_where(delayQuery.binary(service::command::persistence::CommandOperationEntity::column<"status">().expression(delayQuery, "o"), Op::in, delayQuery.list({ delayQuery.value("ACCEPTED"), delayQuery.value("DISPATCHING"), delayQuery.value("AWAITING_RESULT") }))).and_where(delayQuery.unary(ruvia::db_unary_operator::is_not_null, service::command::persistence::CommandAttemptEntity::column<"deadline">().expression(delayQuery, "a")));
        const auto rows = co_await delayQueryBuilder.get_raw_many();
        if (rows.empty()) {
            co_return std::nullopt;
        }
        const auto value = rows.front()[0].value();
        if (!value) {
            co_return std::nullopt;
        }
        const auto delay = utils::parseInt64(std::optional<std::string_view>{ *value });
        if (!delay) {
            throw std::runtime_error("invalid command dispatch deadline delay");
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
        auto transaction = co_await context.db().begin_transaction();
        for (const auto& message : messages) {
            const auto id = message.get("command_id");
            const auto deviceId = message.get("device_id");
            if (!common::isUuid(id) || !common::isUuid(deviceId)) {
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
            using Op = ruvia::db_binary_operator;
            ruvia::db_query outcome;
            auto outcomeBuilder = transaction.template repository<service::command::persistence::CommandOperationEntity>().update_builder();
            outcomeBuilder.set(service::command::persistence::CommandOperationEntity::column_name<"status">(), outcome.value(state)).set(service::command::persistence::CommandOperationEntity::column_name<"reason">(), outcome.value(message.get("reason"))).set(service::command::persistence::CommandOperationEntity::column_name<"actual_values">(), outcome.cast(outcome.value(actual), ruvia::db_data_type::jsonb)).set(service::command::persistence::CommandOperationEntity::column_name<"completed_at">(), outcome.call("now")).and_where(outcome.binary(outcome.column(service::command::persistence::CommandOperationEntity::column_name<"id">()), Op::equal, outcome.cast(outcome.value(id), ruvia::db_data_type::uuid))).and_where(outcome.binary(outcome.column(service::command::persistence::CommandOperationEntity::column_name<"device_id">()), Op::equal, outcome.cast(outcome.value(deviceId), ruvia::db_data_type::uuid))).and_where(outcome.binary(outcome.binary(outcome.column(service::command::persistence::CommandOperationEntity::column_name<"status">()), Op::in, outcome.list({ outcome.value(service::message::command::kResultAcceptingStatuses[0]), outcome.value(service::message::command::kResultAcceptingStatuses[1]) })), Op::or_value, outcome.binary(outcome.binary(outcome.column(service::command::persistence::CommandOperationEntity::column_name<"status">()), Op::equal, outcome.value("UNKNOWN")), Op::and_value, outcome.value(mayResolveUnknown)))).returning({ { "id", outcome.cast(outcome.column(service::command::persistence::CommandOperationEntity::column_name<"id">()), ruvia::db_data_type::text) } });
            const auto updated = co_await outcomeBuilder.get_raw_many();
            if (!updated.empty()) {
                co_await appendUpdatedEvent(transaction, id, service::utils::nextUuid(context.template worker_state<service::common::UuidV7State>()));
            }
        }
        co_await transaction.commit();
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
    static ruvia::task<std::string> executeOperation(ruvia::web_worker_context& context, std::string_view operation, std::string_view payload, ruvia::stop_token stop) {
        if (stop.stop_requested()) {
            common::fail(10004, "Command submission cancelled", 503);
        }
        if (operation != "submit") {
            common::fail(18010, "Unknown command operation", 400);
        }
        const auto request = ruvia::from_json<service::message::command::SubmitRequest>(payload, { .resource_ = ruvia::process_resource() });
        CommandSubmission submission{
            .actor = std::string(request.get<"actor">().view()),
            .idempotencyKey = std::string(request.get<"idempotencyKey">().view()),
            .deviceId = std::string(request.get<"deviceId">().view()),
            .mqttMessageId = request.get<"mqttMessageId">() ? std::string(request.get<"mqttMessageId">()->view()) : std::string{},
            .elements = {},
        };
        for (const auto& pair : request.get<"elements">()) {
            if (pair.size() != 2) {
                common::fail(18010, "Invalid command submission element", 400);
            }
            submission.elements.emplace_back(std::string(pair[0].view()), std::string(pair[1].view()));
        }
        const auto commandIds = co_await submit(context, submission, stop);
        const ruvia::model_options options{ .resource_ = ruvia::process_resource() };
        ruvia::array<ruvia::string> ids(options);
        for (const auto& id : commandIds) {
            ids.emplace_back(id);
        }
        service::message::command::SubmitResult result(options);
        result.set<"commandIds">(std::move(ids));
        co_return service::message::rpc::encode(result, ruvia::process_resource());
    }

    // 同一 actor 与幂等键重复提交时返回已接受的命令 ID；设备或负载不同则拒绝（18014）。
    static ruvia::task<std::vector<std::string>> submit(ruvia::web_worker_context& context, const CommandSubmission& submission, ruvia::stop_token stop) {
        using Op = ruvia::db_binary_operator;
        using Type = ruvia::db_data_type;
        using Request = persistence::CommandRequestEntity;
        using Operation = persistence::CommandOperationEntity;
        using Device = service::configuration::persistence::DeviceEntity;
        if (submission.actor.empty() || !common::isUuid(submission.idempotencyKey)) {
            common::fail(18010, "idempotency_key 必须是 UUID", 400);
        }
        if (!common::isUuid(submission.deviceId) || (!submission.mqttMessageId.empty() && !common::isUuid(submission.mqttMessageId))) {
            common::fail(18010, "Invalid command submission parameters", 400);
        }
        if (submission.elements.empty() || submission.elements.size() > 256) {
            common::fail(18010, "下发要素数量必须在 1 - 256 之间", 400);
        }
        const auto requestPayload = requestPayloadJson(submission);
        auto transaction = co_await context.db("control").begin_transaction();
        co_await transaction.advisory_lock(submission.actor + ":" + submission.idempotencyKey, service::message::lock::kCommandIdempotencySeed);

        ruvia::db_query prior;
        const auto sameRequest = prior.binary(
            prior.binary(Request::column<"device_id">().expression(prior), Op::equal, prior.cast(prior.value(submission.deviceId), Type::uuid)),
            Op::and_value,
            prior.binary(Request::column<"payload">().expression(prior), Op::equal, prior.cast(prior.value(requestPayload), Type::jsonb))
        );
        auto priorBuilder = transaction.template repository<Request>().query_builder();
        priorBuilder.select({ { "id", prior.cast(Request::column<"id">().expression(prior), Type::text) }, { "same", sameRequest } })
            .where(prior.binary(Request::column<"actor">().expression(prior), Op::equal, prior.value(submission.actor)))
            .and_where(prior.binary(Request::column<"idempotency_key">().expression(prior), Op::equal, prior.cast(prior.value(submission.idempotencyKey), Type::uuid)));
        const auto priorRows = co_await priorBuilder.get_raw_many();
        if (!priorRows.empty()) {
            if (priorRows.front()[1].value().value_or(std::string_view{}) != "t") {
                common::fail(18014, "幂等键已用于不同的指令请求", 409);
            }
            ruvia::db_query accepted;
            auto acceptedBuilder = transaction.template repository<Operation>().query_builder();
            acceptedBuilder.select({ { "id", accepted.cast(Operation::column<"id">().expression(accepted), Type::text) } })
                .where(accepted.binary(Operation::column<"request_id">().expression(accepted), Op::equal, accepted.cast(accepted.value(priorRows.front()[0].value().value_or(std::string_view{})), Type::uuid)))
                .order_by(Operation::column<"ordinal">().expression(accepted));
            std::vector<std::string> commandIds;
            for (const auto& row : co_await acceptedBuilder.get_raw_many()) {
                commandIds.emplace_back(row[0].value().value_or(std::string_view{}));
            }
            co_await transaction.commit();
            co_return commandIds;
        }

        const auto requestId = service::utils::nextUuid(context.template worker_state<service::common::UuidV7State>());
        ruvia::db_query requestRow;
        const std::array<std::string_view, 5> requestColumns{ Request::column_name<"id">(), Request::column_name<"actor">(), Request::column_name<"idempotency_key">(), Request::column_name<"device_id">(), Request::column_name<"payload">() };
        ruvia::db_values_builder requestValues(requestColumns);
        requestValues.row({ requestRow.cast(requestRow.value(requestId), Type::uuid), requestRow.value(submission.actor), requestRow.cast(requestRow.value(submission.idempotencyKey), Type::uuid), requestRow.cast(requestRow.value(submission.deviceId), Type::uuid), requestRow.cast(requestRow.value(requestPayload), Type::jsonb) });
        auto requestBuilder = transaction.template repository<Request>().insert_builder();
        requestBuilder.insert_from(requestColumns, requestValues.query());
        (void)co_await requestBuilder.execute();

        // 设备共享锁与编译读取同属本事务：配置写入方的排他锁会等待命令提交完成。
        ruvia::db_query deviceLock;
        auto deviceLockBuilder = transaction.template repository<Device>().query_builder();
        deviceLockBuilder.select({ { "id", Device::column<"id">().expression(deviceLock) } })
            .where(deviceLock.binary(Device::column<"id">().expression(deviceLock), Op::equal, deviceLock.cast(deviceLock.value(submission.deviceId), Type::uuid)))
            .set_lock({ .mode_ = ruvia::db_row_lock::share });
        (void)co_await deviceLockBuilder.get_raw_many();

        std::vector<service::collector::CommandElementValue> requested;
        requested.reserve(submission.elements.size());
        for (const auto& [elementId, value] : submission.elements) {
            requested.push_back({ elementId, value });
        }
        const auto prepared = co_await compileDevice(context, submission.deviceId, std::move(requested), transaction, submission.mqttMessageId);
        auto commandIds = co_await appendPrepared(context, transaction, prepared, requestId, submission);
        if (stop.stop_requested()) {
            common::fail(10004, "Command submission cancelled", 503);
        }
        co_await transaction.commit();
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

    static ruvia::task<std::vector<std::string>> appendPrepared(ruvia::web_worker_context& context, ruvia::db_transaction& transaction, const Prepared& prepared, std::string_view requestId, const CommandSubmission& submission) {
        using Op = ruvia::db_binary_operator;
        using Type = ruvia::db_data_type;
        using Operation = persistence::CommandOperationEntity;
        using Attempt = persistence::CommandAttemptEntity;
        using Device = service::configuration::persistence::DeviceEntity;
        using IoSource = service::configuration::persistence::ExternalIoSourceEntity;
        using Outbox = service::messaging::persistence::OutboxEventEntity;
        if (prepared.dispatches.empty() || prepared.dispatches.size() > 256) {
            common::fail(10004, "Invalid prepared command batch", 502);
        }
        const std::string_view kind = prepared.kind == PendingQueueKind::List ? "list" : "stream";
        std::vector<std::string> commandIds;
        commandIds.reserve(prepared.dispatches.size());
        std::int32_t ordinal = 0;
        for (const auto& dispatch : prepared.dispatches) {
            const auto& task = dispatch.task;
            if (!common::isUuid(task.messageId) || task.deviceId != submission.deviceId) {
                common::fail(10004, "Invalid prepared command", 502);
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
                const auto* begin = reinterpret_cast<const std::uint8_t*>(dispatch.listPayload.data());
                appendPayload(message::toHex(std::vector<std::uint8_t>(begin, begin + dispatch.listPayload.size())));
            } else {
                for (const auto& field : dispatch.streamFields) {
                    appendPayload(field.name);
                    appendPayload(field.value);
                }
            }
            payload += ']';

            ruvia::db_query ioModel;
            ioModel.select({ IoSource::column<"protocol_config_id">().expression(ioModel) })
                .from(IoSource::table_name())
                .where((IoSource::column<"device_id">() == submission.deviceId).expression(ioModel));
            ruvia::db_query operationSource;
            const auto modelId = task.protocol == "ExternalIO"
                ? operationSource.subquery(ioModel)
                : Device::column<"protocol_config_id">().expression(operationSource);
            operationSource
                .select({ operationSource.cast(operationSource.value(task.messageId), Type::uuid), operationSource.cast(operationSource.value(requestId), Type::uuid), operationSource.value(ordinal++), operationSource.cast(operationSource.value(submission.deviceId), Type::uuid), operationSource.value(task.deviceCode), operationSource.value(task.protocol), operationSource.value("ACCEPTED"), operationSource.cast(operationSource.value(elements), Type::jsonb), modelId })
                .from(Device::table_name())
                .where(operationSource.binary(Device::column<"id">().expression(operationSource), Op::equal, operationSource.cast(operationSource.value(submission.deviceId), Type::uuid)));
            const std::array<std::string_view, 9> operationColumns{ Operation::column_name<"id">(), Operation::column_name<"request_id">(), Operation::column_name<"ordinal">(), Operation::column_name<"device_id">(), Operation::column_name<"device_code">(), Operation::column_name<"protocol">(), Operation::column_name<"status">(), Operation::column_name<"elements">(), Operation::column_name<"model_id">() };
            auto operationBuilder = transaction.template repository<Operation>().insert_builder();
            operationBuilder.insert_from(operationColumns, operationSource);
            (void)co_await operationBuilder.execute();

            ruvia::db_query attempt;
            const std::array<std::string_view, 7> attemptColumns{ Attempt::column_name<"operation_id">(), Attempt::column_name<"queue_key">(), Attempt::column_name<"queue_kind">(), Attempt::column_name<"payload">(), Attempt::column_name<"submitted_by">(), Attempt::column_name<"node_id">(), Attempt::column_name<"max_length">() };
            ruvia::db_values_builder attemptValues(attemptColumns);
            attemptValues.row({ attempt.cast(attempt.value(task.messageId), Type::uuid), attempt.value(prepared.queue), attempt.value(kind), attempt.cast(attempt.value(payload), Type::jsonb), attempt.value(submission.actor), attempt.value(prepared.nodeId), attempt.value(static_cast<std::int32_t>(prepared.maximum)) });
            auto attemptBuilder = transaction.template repository<Attempt>().insert_builder();
            attemptBuilder.insert_from(attemptColumns, attemptValues.query());
            (void)co_await attemptBuilder.execute();

            const auto eventId = service::utils::nextUuid(context.template worker_state<service::common::UuidV7State>());
            ruvia::db_query event;
            const auto key = [&event](std::string_view name) {
                return event.cast(event.value(name), Type::text);
            };
            event.select({ event.cast(event.value(eventId), Type::uuid), event.value("device.command.accepted"), event.value("command"), event.cast(Operation::column<"device_id">().expression(event), Type::text), event.value("updated"), event.value(std::int32_t{ 2 }), event.call("jsonb_build_object", { key("device_code"), Operation::column<"device_code">().expression(event), key("data"), event.call("jsonb_build_object", { key("commandId"), event.cast(Operation::column<"id">().expression(event), Type::text), key("status"), Operation::column<"status">().expression(event), key("reason"), Operation::column<"reason">().expression(event), key("elements"), Operation::column<"elements">().expression(event), key("actualValues"), Operation::column<"actual_values">().expression(event) }) }) })
                .from(Operation::table_name())
                .where(event.binary(Operation::column<"id">().expression(event), Op::equal, event.cast(event.value(task.messageId), Type::uuid)));
            const std::array<std::string_view, 7> eventColumns{ Outbox::column_name<"id">(), Outbox::column_name<"event_type">(), Outbox::column_name<"aggregate_type">(), Outbox::column_name<"aggregate_id">(), Outbox::column_name<"action">(), Outbox::column_name<"schema_version">(), Outbox::column_name<"payload">() };
            auto eventBuilder = transaction.template repository<Outbox>().insert_builder();
            eventBuilder.insert_from(eventColumns, event);
            (void)co_await eventBuilder.execute();
            commandIds.push_back(task.messageId);
        }
        co_return commandIds;
    }

    static ruvia::task<Prepared> compileDevice(ruvia::web_worker_context& context, std::string_view deviceId, std::vector<service::collector::CommandElementValue> requested, ruvia::db_transaction& transaction, std::string_view mqttMessageId) {
        // 在提交事务内读取：调用方已持有设备共享锁。

        using Op = ruvia::db_binary_operator;
        using Type = ruvia::db_data_type;
        ruvia::db_query routeQuery;
        const auto parameters = service::configuration::persistence::DeviceEntity::column<"protocol_params">().expression(routeQuery, "d");
        const auto text = [&](ruvia::db_expression object, std::string_view key) {
            return routeQuery.binary(object, Op::json_get_text, routeQuery.value(key));
        };
        const auto boolean = [&](ruvia::db_expression value) {
            return routeQuery.binary(routeQuery.call("lower", { routeQuery.coalesce({ value, routeQuery.value("") }) }), Op::in, routeQuery.list({ routeQuery.value("true"), routeQuery.value("t"), routeQuery.value("1"), routeQuery.value("yes"), routeQuery.value("y"), routeQuery.value("on") }));
        };
        const auto nodeConfig = routeQuery.binary(service::edge::persistence::EdgeNodeEntity::column<"status">().expression(routeQuery, "n"), Op::json_get, routeQuery.value("config"));
        const auto version = [&](std::string_view key) {
            const auto value = text(nodeConfig, key);
            return routeQuery.coalesce({ routeQuery.case_when({ { routeQuery.binary(routeQuery.coalesce({ value, routeQuery.value("") }), Op::regex, routeQuery.value("^-?[0-9]{1,18}$")), routeQuery.cast(value, Type::big_int) } }), routeQuery.value(0) });
        };
        auto applied = routeQuery.binary(service::configuration::persistence::LinkEntity::column<"status">().expression(routeQuery, "l"), Op::equal, routeQuery.value("enabled"));
        applied = routeQuery.binary(applied, Op::and_value, routeQuery.binary(service::edge::persistence::EdgeNodeEntity::column<"enrollment_status">().expression(routeQuery, "n"), Op::equal, routeQuery.value("approved")));
        applied = routeQuery.binary(applied, Op::and_value, boolean(text(service::edge::persistence::EdgeNodeEntity::column<"capability">().expression(routeQuery, "n"), "deviceConfig")));
        applied = routeQuery.binary(applied, Op::and_value, routeQuery.binary(routeQuery.coalesce({ text(nodeConfig, "state"), routeQuery.value("idle") }), Op::equal, routeQuery.value("applied")));
        applied = routeQuery.binary(applied, Op::and_value, routeQuery.binary(version("activeVersion"), Op::equal, version("desiredVersion")));
        auto routeQueryBuilder = transaction.template repository<service::configuration::persistence::DeviceEntity>().query_builder("d");
        routeQueryBuilder.select({ { "edge_node_id", routeQuery.coalesce({ routeQuery.cast(service::configuration::persistence::LinkEntity::column<"edge_node_id">().expression(routeQuery, "l"), Type::text), routeQuery.value("") }) }, { "value1", routeQuery.case_when({ { routeQuery.binary(parameters, Op::json_has_key, routeQuery.value("remote_control")), boolean(text(parameters, "remote_control")) } }, routeQuery.value(true)) }, { "value2", routeQuery.coalesce({ applied, routeQuery.value(false) }) } }).template join<service::configuration::persistence::LinkEntity>(ruvia::db_join_type::inner, "l", routeQuery.binary(service::configuration::persistence::LinkEntity::column<"id">().expression(routeQuery, "l"), Op::equal, service::configuration::persistence::DeviceEntity::column<"link_id">().expression(routeQuery, "d"))).template join<service::configuration::persistence::DeviceModelEntity>(ruvia::db_join_type::inner, "p", routeQuery.binary(service::configuration::persistence::DeviceModelEntity::column<"device_id">().expression(routeQuery, "p"), Op::equal, service::configuration::persistence::DeviceEntity::column<"id">().expression(routeQuery, "d"))).template join<service::edge::persistence::EdgeNodeEntity>(ruvia::db_join_type::left, "n", routeQuery.binary(service::edge::persistence::EdgeNodeEntity::column<"id">().expression(routeQuery, "n"), Op::equal, service::configuration::persistence::LinkEntity::column<"edge_node_id">().expression(routeQuery, "l"))).and_where(routeQuery.binary(service::configuration::persistence::DeviceEntity::column<"id">().expression(routeQuery, "d"), Op::equal, routeQuery.cast(routeQuery.value(deviceId), Type::uuid))).and_where(routeQuery.unary(ruvia::db_unary_operator::is_null, service::configuration::persistence::DeviceEntity::column<"deleted_at">().expression(routeQuery, "d"))).and_where(routeQuery.binary(service::configuration::persistence::DeviceEntity::column<"status">().expression(routeQuery, "d"), Op::equal, routeQuery.value("enabled"))).and_where(routeQuery.unary(ruvia::db_unary_operator::is_null, service::configuration::persistence::LinkEntity::column<"deleted_at">().expression(routeQuery, "l"))).and_where(routeQuery.unary(ruvia::db_unary_operator::is_null, service::configuration::persistence::DeviceModelEntity::column<"deleted_at">().expression(routeQuery, "p"))).and_where(service::configuration::persistence::DeviceModelEntity::column<"enabled">().expression(routeQuery, "p")).limit(1);
        const auto edge = co_await routeQueryBuilder.get_raw_many();
        if (!edge.empty() && !edge.front()[0].value().value_or(std::string_view{}).empty()) {
            if (!mqttMessageId.empty()) {
                service::common::fail(18010, "MQTT 消息选择不适用于边缘协议", 400);
            }
            if (edge.front()[2].value().value_or(std::string_view{}) != "t") {
                service::common::fail(18013, "边缘节点设备配置尚未生效", 409);
            }
            co_return co_await enqueueEdgeDevice(context, deviceId, std::move(requested), edge.front()[0].value().value_or(std::string_view{}), edge.front()[1].value().value_or(std::string_view{}) == "t", transaction);
        }

        auto devices = co_await service::configuration::loadDeviceDefinitions(transaction, deviceId);
        if (devices.empty()) {
            service::common::fail(18011, "设备、链路或协议配置未启用", 409);
        }
        const auto device = devices.begin();
        try {
            (void)service::collector::command::resolve(*device, requested, mqttMessageId);
        } catch (const std::invalid_argument& error) {
            service::common::fail(18010, error.what(), 400);
        }

        const auto route = co_await deviceRoute(context.redis(), device->id);
        if (!route) {
            service::common::fail(18013, "设备离线或没有可用的南桥连接", 409);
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

    static ruvia::task<Prepared>
    enqueueEdgeDevice(ruvia::web_worker_context& context, std::string_view deviceId, std::vector<service::collector::CommandElementValue> requested, std::string_view nodeId, bool remoteControl, ruvia::db_transaction& transaction) {
        if (!remoteControl) {
            service::common::fail(18005, "设备未开启远程控制", 403);
        }
        if (!co_await context.redis().get(service::message::edge::sessionKey(nodeId))) {
            service::common::fail(18013, "边缘节点离线，无法下发设备命令", 409);
        }

        using Device = service::configuration::persistence::DeviceEntity;
        using Link = service::configuration::persistence::LinkEntity;
        ruvia::db_query queryExpressions;
        auto query = service::configuration::deviceModelsQuery(transaction);
        query.and_where(queryExpressions.binary(Device::column<"id">().expression(queryExpressions, "d"), ruvia::db_binary_operator::equal, queryExpressions.cast(queryExpressions.value(deviceId), ruvia::db_data_type::uuid)))
            .and_where(queryExpressions.binary(Link::column<"execution">().expression(queryExpressions, "l"), ruvia::db_binary_operator::equal, queryExpressions.value("edge")))
            .and_where(queryExpressions.binary(Link::column<"edge_node_id">().expression(queryExpressions, "l"), ruvia::db_binary_operator::equal, queryExpressions.cast(queryExpressions.value(nodeId), ruvia::db_data_type::uuid)))
            .and_where(queryExpressions.unary(ruvia::db_unary_operator::is_null, Link::column<"deleted_at">().expression(queryExpressions, "l")));
        auto models = co_await service::configuration::loadDeviceModels(transaction, query);
        if (models.empty()) {
            service::common::fail(18010, "边缘设备协议配置不可用", 400);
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
                service::common::fail(18010, "外部 IO 命令必须单独选择一个可写 DO 点位", 400);
            }
            auto value = requested.front().value;
            if (value == "true") {
                value = "1";
            }
            if (value == "false") {
                value = "0";
            }
            if (value != "0" && value != "1") {
                service::common::fail(18010, "DO 值必须为 0 或 1", 400);
            }
            using Node = service::edge::persistence::EdgeNodeEntity;
            ruvia::db_query capability;
            auto capabilityBuilder = transaction.template repository<Node>().query_builder();
            capabilityBuilder.select({ { "capability", Node::column<"capability">().expression(capability) } })
                .where((Node::column<"id">() == nodeId).expression(capability));
            const auto rows = co_await capabilityBuilder.get_raw_many();
            if (rows.empty()) {
                service::common::fail(18010, "边缘节点不存在", 400);
            }
            const auto root = ruvia::json_value::parse(rows.front()[0].value().value_or("{}"));
            const auto io = root.get<ruvia::json_value>("externalIo").value();
            bool allowed = false;
            if (io && io->get<ruvia::bool_value>("supported").value().value_or(ruvia::bool_value{ false }).value_) {
                if (const auto channels = io->get<ruvia::json_value>("channels").value()) {
                    (void)channels->for_each_element([&](const ruvia::json_value& channel) {
                        const auto name = channel.get<ruvia::string>("channel").value();
                        const auto kind = channel.get<ruvia::string>("kind").value();
                        allowed = allowed || (name && kind && name->view() == ioPoint->channel && kind->view() == "DO" && channel.get<ruvia::bool_value>("available").value().value_or(ruvia::bool_value{ false }).value_ && channel.get<ruvia::bool_value>("controllable").value().value_or(ruvia::bool_value{ false }).value_);
                        return true;
                    });
                }
            }
            if (!allowed) {
                service::common::fail(18010, "节点未声明可用的外部 IO 输出", 409);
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
                service::common::fail(18010, "边缘命令标识无效", 500);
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
                service::common::fail(18010, "边缘命令编码失败", 500);
            }
            co_return Prepared{ .queue = service::message::edge::commandQueueKey(nodeId), .kind = PendingQueueKind::List, .dispatches = { std::move(dispatch) }, .maximum = 1024, .nodeId = std::string(nodeId) };
        }
        service::collector::command::ResolvedCommand resolved;
        try {
            resolved = service::collector::command::resolve(device, requested);
        } catch (const std::invalid_argument& error) {
            service::common::fail(18010, error.what(), 400);
        }
        if (device.protocol == "SL651" && resolved.elements.size() > 8) {
            service::common::fail(18010, "SL651 边缘命令最多包含 8 个要素", 400);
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
                service::common::fail(18010, "边缘命令标识无效", 500);
            }
            command->set_timeout_ms(5000);
            command->set_readback_count(1);
            command->set_fast_read_duration_sec(static_cast<std::uint32_t>(device.commandFastReadDuration));
            command->set_fast_read_interval_sec(static_cast<std::uint32_t>(device.commandFastReadInterval));
            for (const auto& element : elements) {
                if (element.elementId.size() > 64 || element.value.size() > 128) {
                    service::common::fail(
                        18010,
                        "边缘命令要素 ID 最长 64 字符、值最长 128 字符",
                        400
                    );
                }
                auto* value = command->add_values();
                value->set_element_id(element.elementId);
                auto* expected = value->mutable_expected();
                expected->set_kind(service::edge::pb::VALUE_STRING);
                expected->set_string_value(element.value);
            }
            dispatch.listPayload = service::edge::protocol::encode(envelope);
            if (dispatch.listPayload.empty()) {
                service::common::fail(18010, "边缘命令编码失败", 500);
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
        std::uint8_t value[16]{};
        if (!service::common::uuidBytes(text, value)) {
            return false;
        }
        output->assign(service::edge::protocol::bytes(value, sizeof(value)));
        return true;
    }
};

} // namespace service::command
