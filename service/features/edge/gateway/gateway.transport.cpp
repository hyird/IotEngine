#include "service/features/edge/gateway/gateway.transport.h"

namespace service::edge::gateway::transport {
namespace {

#ifdef IOT_ENGINE_TESTING
constexpr auto kProbeInterval = std::chrono::milliseconds(1200);
constexpr auto kPongTimeout = std::chrono::milliseconds(240);
#else
constexpr auto kProbeInterval = std::chrono::seconds(300);
constexpr auto kPongTimeout = std::chrono::seconds(60);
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

Connection::Connection(ruvia::websocket& socket) : socket_(socket), probeInterval_(kProbeInterval) {}

ruvia::websocket_route_config webSocketOptions() {
    return {
        .lifecycle_ = kLifecycle,
        .deflate_ = {
            .enabled_ = true,
            .context_takeover_ = true,
            .deflater_ = { .compression_level_ = 9 },
        },
    };
}

} // namespace service::edge::gateway::transport
