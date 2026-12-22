#include "service/features/messaging/messaging.processor.h"

#include <array>

#include <ruvia/db_installer.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/model_scalars.h>

#include "service/common/messaging/stream.h"
#include "service/features/messaging/messaging.entity.h"

namespace service::messaging::idempotency {

std::vector<std::string>
eventIds(const std::vector<service::message::StreamMessage>& messages) {
    std::set<std::string, std::less<>> unique;
    for (const auto& message : messages) {
        const auto id = message.get("event_id");
        if (ruvia::uuid::try_parse(id)) {
            unique.emplace(id);
        }
    }
    return { unique.begin(), unique.end() };
}

ruvia::task<std::set<std::string, std::less<>>>
pending(ruvia::web_worker_context& context, std::string_view consumer, const std::vector<std::string>& eventIds) {
    std::set<std::string, std::less<>> result(eventIds.begin(), eventIds.end());
    if (eventIds.empty()) {
        co_return result;
    }

    using Receipt = persistence::OutboxConsumerReceiptEntity;
    auto receipts = ruvia::db(context).repository<Receipt>().query_builder();
    receipts.select({ { "event_id", Receipt::column<"event_id">().to_expr().cast(ruvia::db_data_type::text) } })
        .where(Receipt::column<"consumer_name">() == consumer)
        .and_where(Receipt::column<"event_id">().in(eventIds));
    const auto processed = co_await receipts.get_scalars<std::string>();
    for (const auto& id : processed) {
        result.erase(id);
    }
    co_return result;
}

bool shouldProcess(const service::message::StreamMessage& message, const std::set<std::string, std::less<>>& pendingIds) {
    const auto id = message.get("event_id");
    return !ruvia::uuid::try_parse(id) || pendingIds.contains(id);
}

ruvia::task<void>
markProcessed(ruvia::web_worker_context& context, std::string_view consumer, const std::vector<std::string>& eventIds) {
    if (eventIds.empty()) {
        co_return;
    }
    const std::array<std::string_view, 2> receiptsColumns{ "consumer_name", "event_id" };
    auto receiptsBuilder = ruvia::db(context).template repository<service::messaging::persistence::OutboxConsumerReceiptEntity>().insert_builder();
    ruvia::db_values_builder receiptsValues(receiptsColumns);
    ;
    for (const auto& id : eventIds) {
        receiptsValues.row({ ruvia::db_expr::value(consumer), (ruvia::db_expr::value(id)).cast(ruvia::db_data_type::uuid) });
    }

    const std::array<ruvia::borrowed_text, 2> conflictColumns1{ { "consumer_name", "event_id" } };
    receiptsBuilder.insert_from(receiptsColumns, receiptsValues.query()).on_conflict({ .conflict_target_ = conflictColumns1, .do_nothing_ = true });
    (void)co_await receiptsBuilder.execute();
}

} // namespace service::messaging::idempotency
