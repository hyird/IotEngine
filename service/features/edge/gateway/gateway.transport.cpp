#include "service/features/edge/gateway/gateway.transport.h"

namespace service::edge::gateway::transport {
namespace {

#ifdef IOT_ENGINE_TESTING
constexpr auto kProbeInterval = std::chrono::milliseconds(1200);
constexpr auto kPongTimeout = std::chrono::milliseconds(240);
// Allow three native probes even with the server's one-second connection scan.
constexpr auto kHeartbeatTimeout = std::chrono::seconds(8);
constexpr auto kConfigurationTimeout = std::chrono::milliseconds(1500);
constexpr auto kVpnInFlightTimeout = std::chrono::milliseconds(600);
#else
constexpr auto kProbeInterval = std::chrono::seconds(300);
constexpr auto kPongTimeout = std::chrono::seconds(60);
constexpr auto kHeartbeatTimeout = std::chrono::seconds(930);
constexpr auto kConfigurationTimeout = std::chrono::seconds(30);
constexpr auto kVpnInFlightTimeout = std::chrono::seconds(60);
#endif

constexpr auto kLifecycle = ruvia::websocket_lifecycle_options{
    .heartbeat_ = { .ping_interval_ = kProbeInterval, .pong_timeout_ = kPongTimeout },
    // Ruvia checks idle expiry before sending its Ping. The default five-minute
    // idle deadline would preempt our five-minute probe on a quiet connection.
    .idle_timeout_ = std::nullopt,
};
static_assert(
    !kLifecycle.idle_timeout_ || kLifecycle.idle_timeout_->value() > kProbeInterval + kPongTimeout,
    "Edge WebSocket idle expiry must not preempt Ping/Pong"
);

} // namespace

std::chrono::milliseconds heartbeatTimeout() noexcept {
    return kHeartbeatTimeout;
}

std::chrono::milliseconds configurationTimeout() noexcept {
    return kConfigurationTimeout;
}

std::chrono::milliseconds vpnInFlightTimeout() noexcept {
    return kVpnInFlightTimeout;
}

ruvia::websocket_route_config webSocketOptions() {
    return {
        .lifecycle_ = kLifecycle,
        .deflate_ = {
            .enabled_ = false,
        },
    };
}

} // namespace service::edge::gateway::transport
