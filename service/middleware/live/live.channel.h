#pragma once

#include <functional>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include <ruvia/model_json.h>
#include <ruvia/task.h>

#include "service/common/live/live.message.h"
#include "service/middleware/request_context.h"

namespace service::middleware {

template <typename Model>
std::string modelJson(const Model& model) {
    return ruvia::to_json(model);
}

// Envelopes take already serialized JSON values, not strings to quote.
std::string dataJson(std::string_view value);
std::string deltaJson(std::string_view upsertArray, std::string_view removeArray);
std::string idArrayJson(const std::vector<std::string>& ids);

// One named event of a page connection. The owning module chooses which
// changes matter and computes the authorized view for this connection only.
struct LiveChannel {
    std::string event;
    std::vector<std::string> topics;
    // Initial subscription, recovery and changes that cannot be narrowed to rows.
    std::function<ruvia::task<std::string>(RequestContext&)> snapshot;
    // Receives only this channel's topics. nullopt means no visible change;
    // channels without this callback use snapshot for every relevant change.
    std::function<ruvia::task<std::optional<std::string>>(RequestContext&, const service::message::live::ChangeSet&)> update;
    // Dedicated streams can close after reporting a 403 or 404 event.
    bool closeOnDenied = false;
    bool closeOnNotFound = false;
    // Distinguishes the same event with different filters across scope updates.
    std::string scopeKey{};
};

} // namespace service::middleware
