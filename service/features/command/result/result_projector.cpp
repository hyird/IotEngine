#include "service/features/command/result/result_projector.h"

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include <ruvia/db_installer.h>
#include <ruvia/db_pg_repository.h>
#include <ruvia/db_repository.h>

#include "service/common/command/command.message.h"
#include "service/common/live/change.port.h"
#include "service/common/types/uuid.h"
#include "service/common/worker/identity.h"
#include "service/features/collector/command/inbox.h"
#include "service/features/command/command_events.h"
#include "service/infra/database/commit.h"
#include "service/modules/command/command.tables.entity.h"

namespace service::command {
namespace {

struct ProjectItem final {
    std::size_t first;
    std::string_view state;
    const message::CommandResult* confirmed{};
};

std::optional<ruvia::db_query> projectionInput(std::span<const message::CommandResult> messages) {
    using Type = ruvia::db_data_type;
    using Expr = ruvia::db_expr;
    // 按 UUID 而不是文本分组。错误设备的回执不能抢占正确设备的首条结果。
    std::map<std::pair<ruvia::uuid, ruvia::uuid>, ProjectItem> items;
    for (std::size_t index = 0; index < messages.size(); ++index) {
        const auto& message = messages[index];
        const auto id = ruvia::uuid::try_parse(message.commandId);
        const auto deviceId = ruvia::uuid::try_parse(message.deviceId);
        if (!id || !deviceId) {
            continue;
        }
        const auto state = service::message::command::terminalState(message.state)
            ? std::string_view(message.state)
            : ResultProjector::collectorState(message.success, message.reason);
        auto& item = items.try_emplace({ *id, *deviceId }, ProjectItem{ index, state }).first->second;
        if (!item.confirmed && message.success && state == "SUCCEEDED") {
            item.confirmed = &message;
        }
    }
    if (items.empty()) {
        return std::nullopt;
    }

    ruvia::db_query incoming;
    for (const auto& [key, item] : items) {
        // 在途命令取首条，首条 UNKNOWN 可直接折叠为首次可信成功。
        // 数据库若已是 UNKNOWN，即使首条为失败也要保留后续可信成功。
        const auto* first = &messages[item.first];
        const auto* confirmed = item.confirmed;
        if (confirmed && (first == confirmed || item.state == "UNKNOWN")) {
            first = nullptr;
        }
        incoming.values({
            Expr::value(key.first).cast(Type::uuid),
            Expr::value(key.second).cast(Type::uuid),
            Expr::value(static_cast<std::int64_t>(item.first)).cast(Type::big_int),
            (first ? Expr::value(item.state) : Expr::null()).cast(Type::text),
            (first ? Expr::value(first->reason) : Expr::null()).cast(Type::text),
            (first ? Expr::value(first->actualValues) : Expr::null()).cast(Type::jsonb),
            (confirmed ? Expr::value(confirmed->reason) : Expr::null()).cast(Type::text),
            (confirmed ? Expr::value(confirmed->actualValues) : Expr::null()).cast(Type::jsonb),
        });
    }
    return incoming;
}

using Operation = entities::CommandOperationEntity;
const std::array<ruvia::borrowed_text, 8> incomingCols{ { "id", "device_id", "ordinal", "first_status", "first_reason", "first_actual", "confirmed_reason", "confirmed_actual" } };

auto matchesReceipt() {
    return (Operation::column<"id">("o").to_expr() == ruvia::db_expr::table_column("incoming", "id")) &&
        (Operation::column<"device_id">("o").to_expr() == ruvia::db_expr::table_column("incoming", "device_id"));
}

auto resultUpdate(ruvia::db_transaction& transaction, const ruvia::db_query& incoming) {
    using Expr = ruvia::db_expr;
    const auto status = Operation::column<"status">("o");
    const auto firstStatus = Expr::table_column("incoming", "first_status");
    const auto confirmedActual = Expr::table_column("incoming", "confirmed_actual");
    const auto useConfirmed = (status == "UNKNOWN") || firstStatus.is_null();
    auto outcomeBuilder = transaction.repository<Operation>().update_builder("o");
    outcomeBuilder.with("incoming", incoming, { .columns_ = incomingCols })
        .set(Operation::column<"status">().set(Expr::case_when({ { useConfirmed, Expr::value("SUCCEEDED") } }, firstStatus)))
        .set(Operation::column<"reason">().set(Expr::case_when({ { useConfirmed, Expr::table_column("incoming", "confirmed_reason") } }, Expr::table_column("incoming", "first_reason"))))
        .set(Operation::column<"actual_values">().set(Expr::case_when({ { useConfirmed, confirmedActual } }, Expr::table_column("incoming", "first_actual"))))
        .set(Operation::column<"completed_at">().set_now());
    ruvia::pg_write_query_builder(outcomeBuilder)
        .update_from_cte("incoming", "incoming")
        .builder()
        .and_where(matchesReceipt())
        .and_where(status.in(ResultProjector::kAcceptingStatuses) || ((status == "UNKNOWN") && confirmedActual.is_not_null()))
        .returning({
            { "ordinal", Expr::table_column("incoming", "ordinal") },
            { "released", Operation::column<"dispatched_at">("o").is_null() },
        });
    return outcomeBuilder;
}

template <typename Context>
ruvia::task<void> settle(Context& context, ruvia::db_executor database, std::span<const message::CommandResult> messages) {
    const auto incoming = projectionInput(messages);
    if (!incoming) {
        co_return;
    }
    auto& uuidState = context.template worker_state<common::UuidV7State>();
    std::string changed;
    bool prepared{};
    std::vector<ruvia::uuid> released;
    const auto local = [&]() -> collector::Commands::Local& {
        const auto index = context.template worker_state<std::optional<common::WorkerIdentity>>().value().index;
        return context.template worker_state<std::shared_ptr<collector::Commands>>()->local(index);
    };
    try {
        co_await database.in_transaction([&](ruvia::db_transaction& transaction) -> ruvia::task<void> {
            auto outcome = resultUpdate(transaction, *incoming);
            const auto rows = co_await outcome.get_raw_many();
            if (!rows.empty()) {
                std::vector<std::int64_t> updated;
                updated.reserve(rows.size());
                for (const auto row : rows) {
                    updated.push_back(row[0].template as<std::int64_t>().value());
                    if (row[1].template as<bool>().value()) {
                        released.emplace_back(messages[static_cast<std::size_t>(updated.back())].deviceId);
                    }
                }
                // RETURNING 不保证顺序，按首个匹配回执分配事件 ID。
                std::ranges::sort(updated);
                std::vector<std::string_view> ids;
                ids.reserve(updated.size());
                for (const auto index : updated) {
                    ids.push_back(messages[static_cast<std::size_t>(index)].commandId);
                }
                co_await appendUpdatedEvents(transaction, uuidState, ids);
            }
            if (rows.size() == messages.size()) {
                changed.reserve(messages.size() * (ruvia::uuid::text_size + 1));
                for (const auto& message : messages) {
                    if (!changed.empty()) {
                        changed.push_back(',');
                    }
                    changed += message.commandId;
                }
            } else {
                // 幂等重投可能是上一次 COMMIT 丢失回包。只复查匹配设备的终态，
                // 唤醒已经落盘的报告，不再次写入事件或覆盖现有状态。
                auto existing = transaction.repository<Operation>().query_builder("o");
                existing.with("incoming", *incoming, { .columns_ = incomingCols })
                    .select(Operation::column<"id">("o").to_expr().cast(ruvia::db_data_type::text), "id")
                    .join_cte(ruvia::db_join_type::inner, "incoming", "incoming", matchesReceipt())
                    .where(Operation::column<"completed_at">("o").is_not_null());
                changed = message::live::joinIds(co_await existing.get_scalars<std::string>());
            }
            prepared = true;
        });
    } catch (...) {
        if (prepared && !changed.empty() && infra::database::commitUncertain(std::current_exception())) {
            local().recheck({ .ids = std::move(changed) });
        }
        throw;
    }
    // 入队后、补写 dispatched_at 前进程可能退出。只有这种提前回执才可能
    // 释放 DISPATCHING 队首，不能指望原派发协程继续认领它的后继。
    for (const auto device : released) {
        local().dispatch.request(device);
    }
    if (!changed.empty()) {
        common::changed(context, message::live::topic::kCommand, changed);
        common::reportsReady(context);
    }
}

} // namespace

// 超时或回读失败不能证明物理写入没有发生。
std::string_view ResultProjector::collectorState(bool success, std::string_view reason) noexcept {
    // 协议结论只识别完整内部码，不能在 MQTT 原文或诊断信息中搜索子串。
    if (reason == "write_ack_missing" || reason.starts_with("write_ack_missing:") ||
        reason == "modbus_readback_timeout" || reason == "s7_readback_timeout" || reason == "polling_readback_timeout") {
        return "UNKNOWN";
    }
    if (reason == "modbus_readback_mismatch" || reason == "s7_readback_mismatch" || reason == "polling_readback_mismatch") {
        return "READBACK_MISMATCH";
    }
    if (success) {
        return "SUCCEEDED";
    }
    if (reason.starts_with("device_negative_ack:")) {
        return "FAILED";
    }
    if (reason == "command_invalid" || reason.starts_with("command_invalid:") || reason == "stale_session_epoch" ||
        reason == "dispatch_deadline_expired" || reason == "connection_route_missing" || reason == "queue_capacity_exceeded" ||
        reason == "s7_prepare_failed" || reason == "sl651_reconnect_required" || reason.ends_with("_device_offline")) {
        return "REJECTED";
    }
    return "UNKNOWN";
}

ruvia::task<void> ResultProjector::project(ruvia::upgraded_context& context, std::span<const message::CommandResult> messages) {
    return settle(context, ruvia::db(context), messages);
}

ruvia::task<void> ResultProjector::project(ruvia::web_worker_context& context, std::span<const message::CommandResult> messages, ruvia::stop_token stop) {
    return settle(context, ruvia::db(context).with_options({ .timeout_ = std::chrono::seconds(1), .stop_token_ = std::move(stop) }), messages);
}

} // namespace service::command
