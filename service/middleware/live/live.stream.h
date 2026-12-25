#pragma once

#include <chrono>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/context.h>
#include <ruvia/move_only_function.h>
#include <ruvia/streaming.h>
#include <ruvia/task.h>

#include "service/common/http/http.h"
#include "service/common/live/session.port.h"
#include "service/middleware/live/live.channel.h"
#include "service/middleware/live/live.collection.h"
#include "service/middleware/live/live.subscription.h"

namespace service::middleware {

// Numbered snapshots defer the HTTP response until the initial query succeeds.
// Recheck credentials at their actual expiry, independently of comment heartbeats.
struct SnapshotStream final {
    std::chrono::steady_clock::duration lifetime;
    ruvia::move_only_function<service::common::Result<std::chrono::steady_clock::time_point>()> credentialDeadline;
};

ruvia::task<void> serveNumberedSnapshots(ruvia::stream_context& context, LiveChannel channel, SnapshotStream policy);

// Negotiate before acquiring connection-bound resources such as a VPN lease.
struct EventStreamRequest final {
    [[nodiscard]] static service::common::Result<EventStreamRequest> negotiate(ruvia::stream_context& source);

    [[nodiscard]] ruvia::stream_context& context() const noexcept { return *context_; }

  private:
    explicit EventStreamRequest(ruvia::stream_context& source) noexcept : context_(&source) {}

    ruvia::stream_context* context_;
};

namespace live_detail {

// The cold stream task owns the channel closures and hooks across every await.
struct StreamOptions final {
    std::string userId;
    std::vector<LiveChannel> channels;
    std::optional<std::string> sessionId;
    std::string endpointName;
    ruvia::move_only_function<ruvia::task<std::vector<LiveChannel>>(ruvia::context&, std::string_view)> resolveChannels;
    ruvia::move_only_function<service::common::Result<void>()> checkToken;
    std::optional<SnapshotStream> numbered{};
};

ruvia::task<void> serve(ruvia::stream_context& context, StreamOptions options, std::vector<std::string> extraTopics);
ruvia::task<service::common::Result<void>> publishScope(ruvia::context& context, service::common::LiveSessionRef session, std::string scope);

} // namespace live_detail

template <typename Model>
ruvia::task<service::common::Result<void>> updateLiveScope(ruvia::context& context, service::common::LiveSessionRef session, const Model& scope) {
    return live_detail::publishScope(context, session, ruvia::to_json(scope));
}

inline ruvia::task<void> serveLive(
    EventStreamRequest live,
    std::string userId,
    std::vector<LiveChannel> channels,
    ruvia::move_only_function<service::common::Result<void>()> checkToken = {}
) {
    live_detail::StreamOptions options{};
    options.userId = std::move(userId);
    options.channels = std::move(channels);
    options.checkToken = std::move(checkToken);
    return live_detail::serve(live.context(), std::move(options), {});
}

inline ruvia::task<void> serveLiveDynamic(
    EventStreamRequest live,
    std::string userId,
    std::string sessionId,
    std::string_view endpointName,
    std::vector<std::string> extraTopics,
    std::vector<LiveChannel> initialChannels,
    ruvia::move_only_function<ruvia::task<std::vector<LiveChannel>>(ruvia::context&, std::string_view)> resolveChannels,
    ruvia::move_only_function<service::common::Result<void>()> checkToken = {}
) {
    live_detail::StreamOptions options{
        std::move(userId),
        std::move(initialChannels),
        std::move(sessionId),
        std::string(endpointName),
        std::move(resolveChannels),
        std::move(checkToken)
    };
    return live_detail::serve(live.context(), std::move(options), std::move(extraTopics));
}

} // namespace service::middleware
