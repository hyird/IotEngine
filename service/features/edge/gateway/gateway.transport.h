#pragma once

#include <chrono>
#include <stdexcept>

#include <ruvia/controller.h>
#include <ruvia/websocket.h>

namespace service::edge::gateway::transport {

std::chrono::milliseconds heartbeatTimeout() noexcept;
std::chrono::milliseconds configurationTimeout() noexcept;
std::chrono::milliseconds vpnInFlightTimeout() noexcept;

// The assembly binds exactly this connection entry, not a component plugin or
// cross-Worker dispatcher. The binding is immutable for the Worker's lifetime.
struct ConnectionDriver final {
    ruvia::task<void> (*const run)(ruvia::upgraded_context&, ruvia::websocket&);

    explicit ConnectionDriver(ruvia::task<void> (*entry)(ruvia::upgraded_context&, ruvia::websocket&)) : run(entry) {
        if (!entry) {
            throw std::invalid_argument("gateway connection driver is required");
        }
    }
};

ruvia::websocket_route_config webSocketOptions();

} // namespace service::edge::gateway::transport

namespace service::edge {

class GatewayTransport final {
  public:
    RUVIA_CONTROLLER_GROUP("/edge/v1")
    RUVIA_ROUTES_BEGIN(GatewayTransport)
    RUVIA_GET_WS("/connect", connect, gateway::transport::webSocketOptions());
    RUVIA_ROUTES_END

  private:
    ruvia::task<void> connect(ruvia::upgraded_context& c, ruvia::websocket& socket) {
        return c.worker_state<gateway::transport::ConnectionDriver>().run(c, socket);
    }
};

} // namespace service::edge
