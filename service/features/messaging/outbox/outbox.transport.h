#pragma once

#include <functional>
#include <optional>
#include <string_view>

#include <ruvia/db_config.h>
#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/worker_ref.h>

namespace service::messaging::outbox {

// Borrow the worker and config until the coordinator joins its task group.
// Both cancellation and wake run on that Worker; wake follows each successful
// LISTEN (nullopt, including reconnects), then carries each committed payload.
ruvia::task<void> listenForOutboxChanges(
    const ruvia::worker_ref& worker,
    const ruvia::db_config& database,
    ruvia::stop_token stop,
    std::function<void(std::optional<std::string_view>)> wake
);

} // namespace service::messaging::outbox
