#include "service/features/command/command_events.h"

#include <array>
#include <cstdint>
#include <vector>

#include <ruvia/db_pg_repository.h>
#include <ruvia/db_repository.h>

#include "service/infra/worker/uuid_v7.h"
#include "service/modules/command/command.tables.entity.h"
#include "service/modules/system/outbox/outbox.tables.entity.h"

namespace service::command {
namespace {

using Operation = entities::CommandOperationEntity;
using Outbox = service::system::entities::OutboxEventEntity;
using Type = ruvia::db_data_type;

const std::array<std::string_view, 7> eventColumns{ Outbox::column<"id">().name(), Outbox::column<"event_type">().name(), Outbox::column<"aggregate_type">().name(), Outbox::column<"aggregate_id">().name(), Outbox::column<"action">().name(), Outbox::column<"schema_version">().name(), Outbox::column<"payload">().name() };

ruvia::db_query eventQuery(const ruvia::db_expr& id, std::string_view type) {
    ruvia::db_query event;
    const auto key = [](std::string_view name) {
        return (ruvia::db_expr::value(name)).cast(Type::text);
    };
    event
        .select({
            id,
            ruvia::db_expr::value(type),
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
        });
    return event;
}

} // namespace

ruvia::task<void> appendAcceptedEvents(ruvia::db_transaction& transaction, common::UuidV7State& uuidState, std::span<const std::string> ids) {
    ruvia::db_query eventInput;
    for (const auto& commandId : ids) {
        const auto eventId = service::infra::nextUuidV7(uuidState);
        eventInput.values({
            (ruvia::db_expr::value(commandId)).cast(Type::uuid),
            (ruvia::db_expr::value(eventId)).cast(Type::uuid),
        });
    }
    auto event = eventQuery(ruvia::db_expr::table_column("ev", "event_id"), "device.command.accepted");
    event.from("ev", "ev")
        .join(ruvia::db_join_type::inner, Operation::table_name(), "op", Operation::column<"id">("op").to_expr() == ruvia::db_expr::table_column("ev", "operation_id"));
    const std::array<ruvia::borrowed_text, 2> eventIncomingCols{ { "operation_id", "event_id" } };
    auto eventBuilder = transaction.repository<Outbox>().insert_builder();
    eventBuilder
        .with("ev", eventInput, { .columns_ = eventIncomingCols })
        .insert_from(eventColumns, event);
    (void)co_await eventBuilder.execute();
}

ruvia::task<void> appendUpdatedEvents(ruvia::db_transaction& transaction, common::UuidV7State& uuidState, const std::vector<std::string_view>& ids) {
    // 同批次的迟到结果可能再次更新同一命令；按最终状态只写一条事件。
    const auto id = Operation::column<"id">("op").to_expr();
    std::vector<ruvia::db_case_branch> eventBranches;
    eventBranches.reserve(ids.size());
    for (const auto& commandId : ids) {
        const auto eventId = service::infra::nextUuidV7(uuidState);
        eventBranches.emplace_back(id == ruvia::db_expr::value(commandId).cast(Type::uuid), ruvia::db_expr::value(eventId).cast(Type::uuid));
    }
    auto event = eventQuery(ruvia::db_expr::case_when(eventBranches), "device.command.updated");
    event.from(Operation::table_name(), "op").where(Operation::column<"id">("op").in(ids));
    auto builder = transaction.repository<Outbox>().insert_builder();
    builder.insert_from(eventColumns, event);
    (void)co_await builder.execute();
}

} // namespace service::command
