#pragma once

#include <chrono>
#include <functional>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include <ruvia/task.h>

#include "service/common/http/http.h"
#include "service/common/live/live.message.h"
#include "service/middleware/request_context.h"

namespace service::middleware {

// One named event of a page connection. The owning module chooses which
// changes matter and computes the authorized view for this connection only.
struct LiveChannel {
    std::string event;
    std::vector<std::string> topics;
    // Initial subscription, recovery and changes that cannot be narrowed to rows.
    std::function<ruvia::task<service::common::Result<std::string>>(RequestContext&)> snapshot;
    // Receives only this channel's topics. nullopt means no visible change;
    // channels without this callback use snapshot for every relevant change.
    std::function<ruvia::task<service::common::Result<std::optional<std::string>>>(RequestContext&, const service::message::live::ChangeSet&)> update;
    // Dedicated streams can close after reporting a 403 or 404 event.
    bool closeOnDenied = false;
    bool closeOnNotFound = false;
    // Distinguishes the same event with different filters across scope updates.
    std::string scopeKey{};
    // May narrow the audience before enqueueing as well as at query time.
    std::function<bool(std::string_view topic, std::string_view id)> acceptsId{};
    // In addition to session authorization, only this resource change can
    // reopen a denied channel. Ordinary updates must not retry it.
    std::string_view accessTopic{};
    std::function<void()> onDenied{};
    std::function<ruvia::task<void>(ruvia::context&)> renewLease{};
    std::function<std::chrono::steady_clock::time_point()> refreshAt{};

    // Owned by the accepting stream, retained across unchanged scope keys.
    bool paused{};
    std::chrono::steady_clock::time_point nextRenewal = std::chrono::steady_clock::time_point::max();

    [[nodiscard]] bool interested(std::string_view topic, std::string_view payload) const;
};

} // namespace service::middleware
