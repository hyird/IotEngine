#pragma once

#include <chrono>
#include <cstddef>
#include <optional>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include <ruvia/context.h>
#include <ruvia/move_only_function.h>
#include <ruvia/streaming.h>
#include <ruvia/task.h>

#include "service/common/live/session.port.h"
#include "service/middleware/live/live.channel.h"
#include "service/middleware/live/live.collection.h"
#include "service/middleware/live/live.subscription.h"

namespace service::middleware {

// Numbered snapshots defer the HTTP response until the initial query succeeds.
// Recheck credentials at their actual expiry, independently of comment heartbeats.
struct SnapshotStream final {
    std::chrono::steady_clock::duration lifetime;
    ruvia::move_only_function<std::chrono::steady_clock::time_point()> credentialDeadline;
};

ruvia::task<void> serveNumberedSnapshots(ruvia::context& context, LiveChannel channel, SnapshotStream policy);

// Negotiate before acquiring connection-bound resources such as a VPN lease.
struct EventStreamRequest final {
    explicit EventStreamRequest(ruvia::context& source);
    ruvia::context& context;
};

namespace live_detail {

// The cold stream task owns the channel closures and hooks across every await.
struct StreamOptions final {
    std::string userId;
    std::vector<LiveChannel> channels;
    std::optional<std::string> sessionId;
    std::string endpointName;
    ruvia::move_only_function<ruvia::task<std::vector<LiveChannel>>(ruvia::context&, std::string_view)> resolveChannels;
    ruvia::move_only_function<void()> checkToken;
    ruvia::move_only_function<void()> keepalive{};
    ruvia::move_only_function<ruvia::task<void>()> asyncKeepalive{};
    std::optional<SnapshotStream> numbered{};
};

ruvia::task<void> serve(ruvia::context& context, StreamOptions options, std::vector<std::string> extraTopics);
ruvia::task<void> publishScope(ruvia::context& context, service::common::LiveSessionRef session, std::string scope);

} // namespace live_detail

template <typename Model>
ruvia::task<void> updateLiveScope(ruvia::context& context, service::common::LiveSessionRef session, const Model& scope) {
    return live_detail::publishScope(context, session, ruvia::to_json(scope));
}

template <typename CheckToken, typename OnKeepalive, typename ResolveChannels>
ruvia::task<void> serveLiveImpl(
    EventStreamRequest live,
    std::string userId,
    std::vector<LiveChannel> channels,
    std::optional<std::string> sessionId,
    std::string_view endpointName,
    std::vector<std::string> extraTopics,
    ResolveChannels resolveChannels,
    CheckToken checkToken,
    OnKeepalive onKeepalive
) {
    live_detail::StreamOptions options{
        std::move(userId),
        std::move(channels),
        std::move(sessionId),
        std::string(endpointName),
        std::move(resolveChannels),
        std::move(checkToken)
    };
    if constexpr (std::is_invocable_r_v<ruvia::task<void>, OnKeepalive&>) {
        options.asyncKeepalive = std::move(onKeepalive);
    } else if constexpr (!std::is_null_pointer_v<OnKeepalive>) {
        options.keepalive = std::move(onKeepalive);
    }
    return live_detail::serve(live.context, std::move(options), std::move(extraTopics));
}

template <typename CheckToken, typename OnKeepalive = std::nullptr_t>
ruvia::task<void> serveLive(EventStreamRequest live, std::string userId, std::vector<LiveChannel> channels, CheckToken checkToken, OnKeepalive onKeepalive = nullptr) {
    return serveLiveImpl(live, std::move(userId), std::move(channels), std::nullopt, {}, {}, nullptr, std::move(checkToken), std::move(onKeepalive));
}

template <typename CheckToken, typename ResolveChannels, typename OnKeepalive = std::nullptr_t>
ruvia::task<void> serveLiveDynamic(
    EventStreamRequest live,
    std::string userId,
    std::string sessionId,
    std::string_view endpointName,
    std::vector<std::string> extraTopics,
    std::vector<LiveChannel> initialChannels,
    ResolveChannels resolveChannels,
    CheckToken checkToken,
    OnKeepalive onKeepalive = nullptr
) {
    return serveLiveImpl(
        live,
        std::move(userId),
        std::move(initialChannels),
        std::move(sessionId),
        endpointName,
        std::move(extraTopics),
        std::move(resolveChannels),
        std::move(checkToken),
        std::move(onKeepalive)
    );
}

} // namespace service::middleware
