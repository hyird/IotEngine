#include "service/features/command/result/result_projector.h"

#include <algorithm>
#include <charconv>
#include <cstddef>
#include <string>
#include <system_error>
#include <unordered_set>
#include <utility>
#include <vector>

#include <ruvia/db_installer.h>
#include <ruvia/db_pg_repository.h>
#include <ruvia/db_repository.h>
#include <ruvia/model_json.h>

#include "service/common/command/command.message.h"
#include "service/common/types/uuid.h"
#include "service/features/command/command_events.h"
#include "service/features/live/live.processor.h"
#include "service/modules/command/command.tables.entity.h"

namespace service::command {
namespace {

std::size_t actualValueCount(const message::StreamMessage& message) {
    const auto value = message.get("actual_value_count");
    if (value.empty()) {
        return 0;
    }
    std::size_t count{};
    const auto [end, error] =
        std::from_chars(value.data(), value.data() + value.size(), count);
    if (error != std::errc{} || end != value.data() + value.size()) {
        return 0;
    }
    return std::min<std::size_t>(count, 8);
}

std::string actualValueField(std::size_t index, std::string_view name) {
    return "actual_value_" + std::to_string(index) + "_" + std::string(name);
}

RUVIA_MODEL(StoredActualValue, RUVIA_REQUIRED_FIELD(elementId, ruvia::model_string), RUVIA_REQUIRED_FIELD(name, ruvia::model_string), RUVIA_REQUIRED_FIELD(kind, ruvia::model_string), RUVIA_REQUIRED_FIELD(value, ruvia::model_string), RUVIA_REQUIRED_FIELD(unit, ruvia::model_string));

std::string actualValuesJson(const message::StreamMessage& message) {
    ruvia::model_array<StoredActualValue> output;
    const auto count = actualValueCount(message);
    output.reserve(count);
    for (std::size_t index = 0; index < count; ++index) {
        output.emplace_back()
            .set<"elementId">(message.get(actualValueField(index, "element_id")))
            .set<"name">(message.get(actualValueField(index, "name")))
            .set<"kind">(message.get(actualValueField(index, "kind")))
            .set<"value">(message.get(actualValueField(index, "value")))
            .set<"unit">(message.get(actualValueField(index, "unit")));
    }
    return ruvia::to_json(output);
}

struct ProjectItem final {
    std::string_view id;
    std::string_view deviceId;
    std::string_view state;
    std::string_view reason;
    std::string actual;
    bool mayResolveUnknown{ false };
};

std::vector<ProjectItem> projectionItems(std::span<const message::StreamMessage> messages) {
    std::vector<ProjectItem> pendingItems;
    pendingItems.reserve(messages.size());
    for (const auto& message : messages) {
        const auto id = message.get("command_id");
        const auto deviceId = message.get("device_id");
        if (!ruvia::uuid::try_parse(id) || !ruvia::uuid::try_parse(deviceId)) {
            continue;
        }
        const auto explicitState = message.get("result_state");
        const bool success = message.get("success") == "1";
        const auto reason = message.get("reason");
        const auto state = service::message::command::terminalState(explicitState)
            ? explicitState
            : ResultProjector::collectorState(success, reason);

        // A late verified success may resolve UNKNOWN. An ambiguous failure or an
        // unconfirmed rejection must never turn it into a definitive outcome.
        const bool mayResolveUnknown = state == "SUCCEEDED" && success;
        pendingItems.push_back({
            id,
            deviceId,
            state,
            reason,
            actualValuesJson(message),
            mayResolveUnknown,
        });
    }
    return pendingItems;
}

auto resultUpdate(ruvia::db_transaction& transaction, const ruvia::db_query& incoming) {
    using Type = ruvia::db_data_type;
    using Operation = service::command::entities::CommandOperationEntity;
    const std::array<ruvia::borrowed_text, 6> incomingCols{ { "id", "device_id", "next_status", "next_reason", "next_actual", "may_resolve_unknown" } };
    auto outcomeBuilder = transaction.repository<Operation>().update_builder("o");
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
            Operation::column<"status">("o").in(ResultProjector::kAcceptingStatuses) ||
            (Operation::column<"status">("o") == "UNKNOWN" && ruvia::db_expr::table_column("incoming", "may_resolve_unknown").is_true())
        )
        .returning({ { "id", (Operation::column<"id">("o").to_expr()).cast(Type::text) } });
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

ruvia::task<void> ResultProjector::project(ruvia::web_worker_context& context, std::span<const message::StreamMessage> messages) {
    const auto pendingItems = projectionItems(messages);
    if (pendingItems.empty()) {
        co_return;
    }
    const bool changed = co_await db(context).in_transaction([&context, &pendingItems](ruvia::db_transaction& transaction) -> ruvia::task<bool> {
        // Group into waves with unique command IDs so batch UPDATE ... FROM VALUES never touches one row twice.
        using Type = ruvia::db_data_type;
        std::vector<std::size_t> cursorWave;
        cursorWave.reserve(pendingItems.size());
        for (std::size_t index = 0; index < pendingItems.size(); ++index) {
            cursorWave.push_back(index);
        }
        std::vector<std::string> updatedIds;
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
            auto outcomeBuilder = resultUpdate(transaction, incoming);
            for (auto updated = co_await outcomeBuilder.get_scalars<std::string>(); auto& id : updated) {
                updatedIds.push_back(std::move(id));
            }
            cursorWave.swap(nextWave);
        }
        if (updatedIds.empty()) {
            co_return false;
        }
        const std::vector<std::string_view> ids(updatedIds.begin(), updatedIds.end());
        co_await appendUpdatedEvents(transaction, context.worker_state<common::UuidV7State>(), ids);
        co_return true;
    });
    if (changed) {
        co_await service::live::notifyOutboxIfWorker(context);
    }
}

} // namespace service::command
