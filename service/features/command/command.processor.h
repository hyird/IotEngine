#pragma once
#include <array>
#include <charconv>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/db_pg_repository.h>
#include <ruvia/db_repository.h>
#include <ruvia/model_json.h>
#include <ruvia/redis_executor.h>
#include <ruvia/stop_token.h>
#include <ruvia/task.h>

#include "service/common/collector/collector.message.h"
#include "service/common/command/command.message.h"
#include "service/common/database/advisory_lock.h"
#include "service/common/edge/edge.message.h"
#include "service/common/http/http.h"
#include "service/common/messaging/redis_scope.h"
#include "service/common/messaging/stream.h"
#include "service/common/types/uuid.h"
#include "service/common/worker/identity.h"
#include "service/features/collector/collector.types.h"
#include "service/features/command/command.entity.h"
#include "service/features/command/command.types.h"
#include "service/features/edge/edge.config.h"
#include "service/features/edge/session/session.processor.h"
#include "service/features/live/live.processor.h"
#include "service/infra/redis/commands.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/modules/command/command.tables.entity.h"
#include "service/modules/device/device.tables.entity.h"
#include "service/modules/link/link.tables.entity.h"
#include "service/modules/system/outbox/outbox.tables.entity.h"
#include "service/utils/hex.h"

namespace service::command {

inline constexpr std::array<std::string_view, 2> kResultAcceptingStatuses{ "DISPATCHING", "AWAITING_RESULT" };

constexpr std::string_view expiredDispatchState(bool claimPersisted) {
    return claimPersisted ? "UNKNOWN" : "REJECTED";
}

// 超时或回读失败不能证明物理写入没有发生。
constexpr std::string_view collectorResultState(bool success, std::string_view reason) {
    if (!success && reason.starts_with("device_negative_ack:")) {
        return "FAILED";
    }
    if (reason.find("write_ack_missing") != std::string_view::npos) {
        return "UNKNOWN";
    }
    if (reason.find("readback_mismatch") != std::string_view::npos) {
        return "READBACK_MISMATCH";
    }
    if (reason.find("readback") != std::string_view::npos) {
        return "UNKNOWN";
    }
    if (success) {
        return "SUCCEEDED";
    }
    if (reason == "command_invalid" || reason.starts_with("command_invalid:") || reason == "stale_session_epoch" ||
        reason == "dispatch_deadline_expired" || reason == "connection_route_missing" || reason.ends_with("_device_offline")) {
        return "REJECTED";
    }
    return "UNKNOWN";
}

template <typename Redis>
ruvia::task<bool> dispatchPendingBatch(const Redis& redis, const message::RedisChannelScope& scope, std::string_view queueKey, PendingQueueKind kind, const std::vector<PendingDispatch>& dispatches, std::size_t maxLength) {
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

// 读取设备当前 Collector 路由；设备离线、租约失效或路由字段不完整时返回空。
template <typename Redis>
ruvia::task<std::optional<DeviceRoute>> deviceRoute(const Redis& redis, const message::RedisChannelScope& scope, std::string_view deviceId) {
    const auto key = message::collector::connectionKey(deviceId);
    const auto presence = message::collector::presenceChannel(scope, {});
    const std::string_view keys[]{ key };
    const std::string_view args[]{ message::collector::kLinkOwnerPrefix, presence };
    static const ruvia::redis_script script{ persistence::kDeviceRouteReadScript };
    const auto reply = co_await redis.eval_script(script, keys, args);
    if (reply.kind() != ruvia::redis_value::kind_type::array) {
        infra::redis::throwReplyError("read device collector route", reply);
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
    using Operation = service::command::entities::CommandOperationEntity;
    using Outbox = service::system::entities::OutboxEventEntity;
    const auto idCol = ruvia::db_expr::column(Operation::column<"id">().name());
    std::vector<ruvia::db_case_branch> eventBranches;
    std::vector<std::string_view> commandIds;
    eventBranches.reserve(commandAndEventIds.size());
    commandIds.reserve(commandAndEventIds.size());
    for (const auto& [commandId, eventId] : commandAndEventIds) {
        const auto cmdUuid = (ruvia::db_expr::value(commandId)).cast(ruvia::db_data_type::uuid);
        eventBranches.emplace_back(idCol == cmdUuid, (ruvia::db_expr::value(eventId)).cast(ruvia::db_data_type::uuid));
        commandIds.push_back(commandId);
    }
    ruvia::db_query operation;
    operation
        .select({ ruvia::db_expr::case_when(eventBranches), ruvia::db_expr::value("device.command.updated"), ruvia::db_expr::value("command"), (ruvia::db_expr::column(Operation::column<"device_id">().name())).cast(ruvia::db_data_type::text), ruvia::db_expr::value("updated"), ruvia::db_expr::value(2), ruvia::pg_expr::jsonb_build_object({ (ruvia::db_expr::value("device_code")).cast(ruvia::db_data_type::text), ruvia::db_expr::column(Operation::column<"device_code">().name()), (ruvia::db_expr::value("data")).cast(ruvia::db_data_type::text), ruvia::pg_expr::jsonb_build_object({ (ruvia::db_expr::value("commandId")).cast(ruvia::db_data_type::text), (idCol).cast(ruvia::db_data_type::text), (ruvia::db_expr::value("status")).cast(ruvia::db_data_type::text), ruvia::db_expr::column(Operation::column<"status">().name()), (ruvia::db_expr::value("reason")).cast(ruvia::db_data_type::text), ruvia::db_expr::column(Operation::column<"reason">().name()), (ruvia::db_expr::value("elements")).cast(ruvia::db_data_type::text), ruvia::db_expr::column(Operation::column<"elements">().name()), (ruvia::db_expr::value("actualValues")).cast(ruvia::db_data_type::text), ruvia::db_expr::column(Operation::column<"actual_values">().name()) }) }) })
        .from(Operation::table_name())
        .where(Operation::column<"id">().in(commandIds));
    const std::array<std::string_view, 7> outboxColumns{ Outbox::column<"id">().name(), Outbox::column<"event_type">().name(), Outbox::column<"aggregate_type">().name(), Outbox::column<"aggregate_id">().name(), Outbox::column<"action">().name(), Outbox::column<"schema_version">().name(), Outbox::column<"payload">().name() };
    auto outboxBuilder = db.template repository<Outbox>().insert_builder();
    outboxBuilder.insert_from(outboxColumns, operation);
    (void)co_await outboxBuilder.execute();
}

// 已接受命令的认领、物理下发与截止过期处理。
class CommandDispatchProcessor final {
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
    using ClaimedAttempts = ruvia::entity_rows<service::command::entities::CommandAttemptEntity>;

    struct DispatchOutcome final {
        std::string id;
        std::string nodeId;
        std::string status;
        std::string failure;
        bool published{ false };
    };

    template <typename Transaction>
    static auto claimAttemptsUpdate(Transaction& tx, const std::vector<std::string_view>& claimedIds) {
        auto claimBuilder = tx.template repository<service::command::entities::CommandAttemptEntity>().update_builder();
        claimBuilder
            .set(service::command::entities::CommandAttemptEntity::column<"claimed_at">().set_now())
            .and_where(service::command::entities::CommandAttemptEntity::column<"operation_id">().in(claimedIds));
        return claimBuilder;
    }

    template <typename Transaction>
    static auto claimOperationsUpdate(Transaction& tx, const std::vector<std::string_view>& claimedIds) {
        auto operationBuilder = tx.template repository<service::command::entities::CommandOperationEntity>().update_builder();
        operationBuilder
            .set(service::command::entities::CommandOperationEntity::column<"status">().set("DISPATCHING"))
            .and_where(service::command::entities::CommandOperationEntity::column<"id">().in(claimedIds));
        return operationBuilder;
    }

    static std::vector<std::string_view> claimedOperationIds(const ClaimedAttempts& claimed);

    template <typename Context>
    static auto attemptPayloadsQuery(Context& context, const ClaimedAttempts& claimed) {
        using Type = ruvia::db_data_type;
        auto payloadBuilder = db(context).template repository<service::command::entities::CommandAttemptEntity>().query_builder("a");
        const std::array<ruvia::pg_source_column, 2> sourceColumns{ { { .name_ = "value" }, { .name_ = "idx" } } };
        ruvia::pg_query_builder(payloadBuilder
                                    .select({ { "op_id", (service::command::entities::CommandAttemptEntity::column<"operation_id">("a").to_expr()).cast(Type::text) }, { "value", ruvia::db_expr::table_column("p", "value") } }))
            .join_function(ruvia::pg_join_type::cross, ruvia::db_expr::call("jsonb_array_elements_text", { service::command::entities::CommandAttemptEntity::column<"payload">("a").to_expr() }), "p", {}, { .with_ordinality_ = true, .columns_ = sourceColumns })
            .builder()
            .and_where(service::command::entities::CommandAttemptEntity::column<"operation_id">("a").in(claimedOperationIds(claimed)))
            .add_order_by(service::command::entities::CommandAttemptEntity::column<"operation_id">("a").asc())
            .add_order_by(ruvia::db_expr::table_column("p", "idx"));
        return payloadBuilder;
    }

    template <typename Transaction>
    static auto outcomeOperationsUpdate(Transaction& update, const std::vector<DispatchOutcome>& outcomes, std::vector<std::string_view>& publishedOpIds) {
        using Operation = service::command::entities::CommandOperationEntity;
        using Type = ruvia::db_data_type;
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
            if (outcomeItem.published) {
                publishedOpIds.push_back(outcomeItem.id);
            }
        }
        const auto statusExpr = ruvia::db_expr::case_when(statusBranches);
        auto outcomeBuilder = update.template repository<Operation>().update_builder();
        outcomeBuilder
            .set(Operation::column<"status">().set(statusExpr))
            .set(Operation::column<"reason">().set(ruvia::db_expr::case_when(reasonBranches)))
            .set(Operation::column<"completed_at">().set(ruvia::db_expr::case_when({ { statusExpr == ruvia::db_expr::value("AWAITING_RESULT"), ruvia::db_expr::null() } }, ruvia::db_expr::now())))
            .and_where(Operation::column<"id">().in(opIds))
            .and_where(ruvia::db_expr::column(Operation::column<"status">().name()) == ruvia::db_expr::value("DISPATCHING"));
        return outcomeBuilder;
    }

    template <typename Transaction>
    static auto dispatchedAttemptsUpdate(Transaction& update, const std::vector<std::string_view>& publishedOpIds) {
        using Attempt = service::command::entities::CommandAttemptEntity;
        auto dispatchedBuilder = update.template repository<Attempt>().update_builder();
        dispatchedBuilder
            .set(Attempt::column<"dispatched_at">().set_now())
            .and_where(Attempt::column<"operation_id">().in(publishedOpIds));
        return dispatchedBuilder;
    }

    template <typename Context>
    static ruvia::task<ClaimedAttempts> claimPendingAttempts(Context& context) {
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

    template <typename Context>
    static ruvia::task<std::vector<DispatchOutcome>> deliverClaimedAttempts(Context& context, const ClaimedAttempts& claimed) {
        std::unordered_map<std::string, std::vector<std::string>> payloadsByOp;
        payloadsByOp.reserve(claimed.size());
        auto payloadBuilder = attemptPayloadsQuery(context, claimed);
        for (auto rows = co_await payloadBuilder.template get_many<persistence::AttemptPayload>(); auto& row : rows) {
            auto& values = payloadsByOp[std::move(row).template take<"op_id">()];
            values.push_back(row.template is_null<"value">() ? std::string{} : std::move(row).template take<"value">());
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
                std::vector<PendingDispatch> pending(1);
                auto& item = pending.front();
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
                published = co_await dispatchPendingBatch(redis(context), context.template worker_state<std::optional<common::WorkerIdentity>>().value().channels, row.get<"queue_key">(), list ? PendingQueueKind::List : PendingQueueKind::Stream, pending, static_cast<std::size_t>(row.get<"max_length">()));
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
            outcomes.push_back({ row.get<"operation_id">(), row.get<"node_id">(), std::string(next), std::move(failure), published });
        }
        co_return outcomes;
    }

    template <typename Context>
    static ruvia::task<void> persistDispatchOutcomes(Context& context, const std::vector<DispatchOutcome>& outcomes) {
        co_await db(context).in_transaction([&context, &outcomes](ruvia::db_transaction& update) -> ruvia::task<void> {
            std::vector<std::string_view> publishedOpIds;
            std::vector<std::pair<std::string, std::string>> updatedEvents;
            for (const auto& outcomeItem : outcomes) {
                if (!outcomeItem.published) {
                    updatedEvents.emplace_back(outcomeItem.id, service::infra::nextUuidV7(context.template worker_state<service::common::UuidV7State>()));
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
            auto expired = co_await overdueBuilder.template get_scalars<std::string>();
            std::vector<std::pair<std::string, std::string>> expiredEvents;
            expiredEvents.reserve(expired.size());
            for (auto& id : expired) {
                expiredEvents.emplace_back(
                    std::move(id),
                    service::infra::nextUuidV7(context.template worker_state<service::common::UuidV7State>())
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
        using Attempt = service::command::entities::CommandAttemptEntity;
        using Operation = service::command::entities::CommandOperationEntity;
        auto pendingBuilder = tx.template repository<Attempt>().query_builder("a");
        const std::array<ruvia::borrowed_text, 2> lockedTables{ { "a", "o" } };
        pendingBuilder.select({ { "operation_id", Attempt::column<"operation_id">("a").to_expr().cast(ruvia::db_data_type::text) }, Attempt::column<"queue_key">("a").select(), Attempt::column<"queue_kind">("a").select(), Attempt::column<"node_id">("a").select(), Attempt::column<"max_length">("a").select() })
            .template join<Operation>(ruvia::db_join_type::inner, "o", Operation::column<"id">("o") == Attempt::column<"operation_id">("a"))
            .and_where(Attempt::column<"claimed_at">("a").is_null())
            .and_where(Attempt::column<"deadline">("a").to_expr() > ruvia::db_expr::now())
            .and_where(Operation::column<"status">("o") == "ACCEPTED")
            .add_order_by(Operation::column<"created_at">("o").asc());
        ruvia::pg_query_builder(pendingBuilder).lock({ .mode_ = ruvia::pg_row_lock::update, .skip_locked_ = true, .tables_ = lockedTables }).builder().limit(16);
        return pendingBuilder;
    }

    template <typename Transaction>
    static auto overdueOperationsUpdate(Transaction& expiry) {
        using Type = ruvia::db_data_type;
        const auto unclaimed = service::command::entities::CommandAttemptEntity::column<"claimed_at">("a").is_null();
        auto overdueBuilder = expiry.template repository<service::command::entities::CommandOperationEntity>().update_builder("o");
        ruvia::pg_write_query_builder(overdueBuilder.set(service::command::entities::CommandOperationEntity::column<"status">().set(ruvia::db_expr::case_when({ { unclaimed, ruvia::db_expr::value(expiredDispatchState(false)) } }, ruvia::db_expr::value(expiredDispatchState(true))))).set(service::command::entities::CommandOperationEntity::column<"reason">().set(ruvia::db_expr::case_when({ { unclaimed, ruvia::db_expr::value("dispatch_deadline_expired") } }, ruvia::db_expr::value("result_not_confirmed")))).set(service::command::entities::CommandOperationEntity::column<"completed_at">().set_now())).template update_from<service::command::entities::CommandAttemptEntity>("a").builder().and_where(service::command::entities::CommandOperationEntity::column<"id">("o") == service::command::entities::CommandAttemptEntity::column<"operation_id">("a")).and_where(service::command::entities::CommandAttemptEntity::column<"deadline">("a").to_expr() <= ruvia::db_expr::now()).and_where(service::command::entities::CommandOperationEntity::column<"status">("o").in({ "ACCEPTED", "DISPATCHING", "AWAITING_RESULT" })).returning({ { "id", (service::command::entities::CommandOperationEntity::column<"id">("o").to_expr()).cast(Type::text) } });
        return overdueBuilder;
    }

    // 下一次需要认领或过期处理的等待时长；无待处理命令时为空。
    template <typename Context>
    static ruvia::task<std::optional<std::chrono::milliseconds>>
    nextDispatchDelay(Context& context) {
        const auto claimable = ((service::command::entities::CommandOperationEntity::column<"status">("o").to_expr() == "ACCEPTED") && service::command::entities::CommandAttemptEntity::column<"claimed_at">("a").is_null()) && (service::command::entities::CommandAttemptEntity::column<"deadline">("a").to_expr() > ruvia::db_expr::now());
        const auto deadlineMs = (ruvia::db_expr::call("ceil", { ruvia::pg_expr::extract(ruvia::pg_date_part::epoch, ((ruvia::db_expr::min)(service::command::entities::CommandAttemptEntity::column<"deadline">("a").to_expr()) - ruvia::db_expr::now())) * 1000 })).cast(ruvia::db_data_type::big_int);
        auto delayQueryBuilder = db(context).template repository<service::command::entities::CommandAttemptEntity>().query_builder("a");
        delayQueryBuilder.select({ { "value0", ruvia::db_expr::case_when({ { ruvia::db_expr::count() == 0, ruvia::db_expr::null() }, { ruvia::pg_expr::bool_or(claimable), ruvia::db_expr::value(25) } }, ruvia::db_expr::greatest({ ruvia::db_expr::value(25), deadlineMs })) } }).template join<service::command::entities::CommandOperationEntity>(ruvia::db_join_type::inner, "o", service::command::entities::CommandOperationEntity::column<"id">("o") == service::command::entities::CommandAttemptEntity::column<"operation_id">("a")).and_where(service::command::entities::CommandOperationEntity::column<"status">("o").in({ "ACCEPTED", "DISPATCHING", "AWAITING_RESULT" })).and_where(service::command::entities::CommandAttemptEntity::column<"deadline">("a").is_not_null());
        const auto delay = co_await delayQueryBuilder.template get_scalar<std::int64_t>();
        if (!delay) {
            co_return std::nullopt;
        }
        co_return std::chrono::milliseconds(*delay);
    }
};

class CommandResultProcessor final {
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
                : collectorResultState(message.get("success") == "1", message.get("reason"));
            auto actual = actualValuesJson(message);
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
            using Type = ruvia::db_data_type;
            using Operation = service::command::entities::CommandOperationEntity;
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
                        Operation::column<"status">("o").in(kResultAcceptingStatuses) ||
                        (Operation::column<"status">("o") == "UNKNOWN" && ruvia::db_expr::table_column("incoming", "may_resolve_unknown").is_true())
                    )
                    .returning({ { "id", (Operation::column<"id">("o").to_expr()).cast(Type::text) } });
                for (auto updated = co_await outcomeBuilder.template get_scalars<std::string>(); auto& id : updated) {
                    allUpdatedEvents.emplace_back(
                        std::move(id),
                        service::infra::nextUuidV7(context.template worker_state<service::common::UuidV7State>())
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
    static std::string actualValuesJson(const message::StreamMessage& message);
};

// 设备写指令提交的唯一实现：幂等校验、请求记录、设备共享锁、协议编译与
// operation/attempt/accepted 外发事件在同一事务内提交；管理接口经 RPC、数据同步在进程内调用。
class CommandSubmitter final {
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
        ruvia::model_array<ruvia::model_string> ids;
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
        using Device = service::device::entities::DeviceEntity;
        using Link = service::link::entities::LinkEntity;
        using Type = ruvia::db_data_type;
        PrefetchedTarget result;
        if (!ruvia::uuid::try_parse(deviceId)) {
            co_return result;
        }
        auto edgeLookup = ruvia::db(context, "background").template repository<Device>().query_builder("d");
        edgeLookup
            .select({ { "edge_node_id", Link::column<"edge_node_id">("l").to_expr().cast(Type::text) } })
            .template join<Link>(ruvia::db_join_type::inner, "l", Link::column<"id">("l") == Device::column<"link_id">("d"))
            .where(Device::column<"id">("d").to_expr() == ruvia::db_expr::value(deviceId).cast(Type::uuid))
            .and_where(Device::column<"deleted_at">("d").is_null())
            .and_where(Link::column<"deleted_at">("l").is_null());
        if (auto nodeId = co_await edgeLookup.template get_scalar<std::string>()) {
            result.edgeNodeId = std::move(*nodeId);
            result.edgeOnline = co_await ruvia::redis(context).get(service::message::edge::sessionKey(result.edgeNodeId)) != std::nullopt;
            co_return result;
        }
        const auto& scope = context.template worker_state<std::optional<common::WorkerIdentity>>().value().channels;
        result.collectorRoute = co_await deviceRoute(ruvia::redis(context), scope, deviceId);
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
        using Type = ruvia::db_data_type;
        using Request = persistence::CommandRequestEntity;
        using Operation = service::command::entities::CommandOperationEntity;
        using Device = service::device::entities::DeviceEntity;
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

        const auto sameRequest = (Request::column<"device_id">().to_expr() == (ruvia::db_expr::value(submission.deviceId)).cast(Type::uuid)) && (Request::column<"payload">().to_expr() == (ruvia::db_expr::value(requestPayload)).cast(Type::jsonb));
        auto priorBuilder = transaction.template repository<Request>().query_builder();
        priorBuilder.select({ { "id", (Request::column<"id">().to_expr()).cast(Type::text) }, { "same", sameRequest } })
            .where(Request::column<"actor">().to_expr() == ruvia::db_expr::value(submission.actor))
            .and_where(Request::column<"idempotency_key">().to_expr() == (ruvia::db_expr::value(submission.idempotencyKey)).cast(Type::uuid));
        if (const auto prior = co_await priorBuilder.template get_first<persistence::PriorRequest>()) {
            if (!prior->template get<"same">()) {
                common::fail(24004, "幂等键已用于不同的指令请求", 409);
            }
            auto acceptedBuilder = transaction.template repository<Operation>().query_builder();
            acceptedBuilder.select({ { "id", (Operation::column<"id">().to_expr()).cast(Type::text) } })
                .where(Operation::column<"request_id">().to_expr() == ruvia::db_expr::value(prior->template get<"id">()).cast(Type::uuid))
                .order_by(Operation::column<"ordinal">().asc());
            co_return co_await acceptedBuilder.template get_scalars<std::string>();
        }

        // 设备共享锁与编译读取同属本事务：配置写入方的排他锁会等待命令提交完成。
        auto deviceLockBuilder = transaction.template repository<Device>().query_builder();
        deviceLockBuilder.select({ Device::column<"id">().select() })
            .where(Device::column<"id">().to_expr() == (ruvia::db_expr::value(submission.deviceId)).cast(Type::uuid))
            .lock({ .mode_ = ruvia::db_row_lock::share });
        (void)co_await deviceLockBuilder.template get_scalar<ruvia::uuid>();

        std::vector<service::collector::CommandElementValue> requested;
        requested.reserve(submission.elements.size());
        for (const auto& [elementId, value] : submission.elements) {
            requested.push_back({ elementId, value });
        }
        auto routeQueryBuilder = edgeRouteQuery(transaction, submission.deviceId);
        const auto edge = co_await routeQueryBuilder.template get_first<persistence::EdgeRoute>();
        const bool edgeDevice = edge && !edge->template get<"edge_node_id">().empty();
        if (edgeDevice) {
            if (!submission.mqttMessageId.empty()) {
                service::common::fail(24001, "MQTT 消息选择不适用于边缘协议", 400);
            }
            if (!edge->template get<"applied">()) {
                service::common::fail(24003, "边缘节点设备配置尚未生效", 409);
            }
        }
        auto& uuidState = context.template worker_state<service::common::UuidV7State>();
        const auto prepared = co_await (edgeDevice ? enqueueEdgeDevice(uuidState, context.template worker_state<service::edge::config::PlatformIdentity>().id, submission.deviceId, std::move(requested), edge->template get<"edge_node_id">(), edge->template get<"remote_control">(), transaction, prefetched) : compileCollectorDevice(uuidState, submission.deviceId, std::move(requested), transaction, submission.mqttMessageId, prefetched));

        const auto requestId = service::infra::nextUuidV7(uuidState);
        const std::array<std::string_view, 5> requestColumns{ Request::column<"id">().name(), Request::column<"actor">().name(), Request::column<"idempotency_key">().name(), Request::column<"device_id">().name(), Request::column<"payload">().name() };
        ruvia::db_values_builder requestValues(requestColumns);
        requestValues.row({ (ruvia::db_expr::value(requestId)).cast(Type::uuid), ruvia::db_expr::value(submission.actor), (ruvia::db_expr::value(submission.idempotencyKey)).cast(Type::uuid), (ruvia::db_expr::value(submission.deviceId)).cast(Type::uuid), (ruvia::db_expr::value(requestPayload)).cast(Type::jsonb) });
        auto requestBuilder = transaction.template repository<Request>().insert_builder();
        requestBuilder.insert_from(requestColumns, requestValues.query());
        (void)co_await requestBuilder.execute();

        auto commandIds = co_await appendPrepared(uuidState, transaction, prepared, requestId, submission);
        if (stop.stop_requested()) {
            common::fail(service::common::kServiceUnavailableErrorCode, "Command submission cancelled", 503);
        }
        co_return commandIds;
    }

  private:
    static std::string requestPayloadJson(const CommandSubmission& submission);

    static ruvia::task<std::vector<std::string>> appendPrepared(service::common::UuidV7State& uuidState, ruvia::db_transaction& transaction, const Prepared& prepared, std::string_view requestId, const CommandSubmission& submission);

    static ruvia::db_query_builder<service::device::entities::DeviceEntity> edgeRouteQuery(ruvia::db_transaction& transaction, std::string_view deviceId);

    static ruvia::task<Prepared> compileCollectorDevice(service::common::UuidV7State& uuidState, std::string_view deviceId, std::vector<service::collector::CommandElementValue> requested, ruvia::db_transaction& transaction, std::string_view mqttMessageId, const PrefetchedTarget& prefetched);

    static ruvia::task<Prepared> enqueueEdgeDevice(service::common::UuidV7State& uuidState, std::string_view platformId, std::string_view deviceId, std::vector<service::collector::CommandElementValue> requested, std::string_view nodeId, bool remoteControl, ruvia::db_transaction& transaction, const PrefetchedTarget& prefetched);
};

} // namespace service::command
