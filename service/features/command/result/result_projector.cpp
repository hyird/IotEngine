#include "service/features/command/result/result_projector.h"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <map>
#include <optional>
#include <utility>
#include <vector>

#include <ruvia/db_pg_repository.h>
#include <ruvia/db_repository.h>

#include "service/common/command/command.message.h"
#include "service/common/types/uuid.h"
#include "service/features/command/command_events.h"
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

auto resultUpdate(ruvia::db_transaction& transaction, const ruvia::db_query& incoming) {
    using Expr = ruvia::db_expr;
    using Operation = entities::CommandOperationEntity;
    const std::array<ruvia::borrowed_text, 8> incomingCols{ { "id", "device_id", "ordinal", "first_status", "first_reason", "first_actual", "confirmed_reason", "confirmed_actual" } };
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
        .and_where(Operation::column<"id">("o").to_expr() == Expr::table_column("incoming", "id"))
        .and_where(Operation::column<"device_id">("o").to_expr() == Expr::table_column("incoming", "device_id"))
        .and_where(status.in(ResultProjector::kAcceptingStatuses) || ((status == "UNKNOWN") && confirmedActual.is_not_null()))
        .returning({ { "ordinal", Expr::table_column("incoming", "ordinal") } });
    return outcomeBuilder;
}

} // namespace

// 超时或回读失败不能证明物理写入没有发生。
std::string_view ResultProjector::collectorState(bool success, std::string_view reason) noexcept {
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

ruvia::task<std::string> ResultProjector::project(ruvia::db_executor database, common::UuidV7State& uuidState, std::span<const message::CommandResult> messages) {
    const auto incoming = projectionInput(messages);
    if (!incoming) {
        co_return std::string{};
    }
    co_return co_await database.in_transaction([&uuidState, &incoming, messages](ruvia::db_transaction& transaction) -> ruvia::task<std::string> {
        auto outcomeBuilder = resultUpdate(transaction, *incoming);
        auto updated = co_await outcomeBuilder.get_scalars<std::int64_t>();
        if (updated.empty()) {
            co_return std::string{};
        }
        // RETURNING 不保证顺序，按每条命令首个匹配回执的顺序分配事件 ID。
        std::ranges::sort(updated);
        std::vector<std::string_view> ids;
        ids.reserve(updated.size());
        std::string changed;
        changed.reserve(updated.size() * (ruvia::uuid::text_size + 1));
        for (const auto index : updated) {
            const auto& id = messages[static_cast<std::size_t>(index)].commandId;
            ids.push_back(id);
            if (!changed.empty()) {
                changed.push_back(',');
            }
            changed += id;
        }
        co_await appendUpdatedEvents(transaction, uuidState, ids);
        co_return changed;
    });
}

} // namespace service::command
