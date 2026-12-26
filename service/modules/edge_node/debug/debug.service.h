#pragma once

#include <any>
#include <chrono>
#include <cstdint>
#include <initializer_list>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>

#include <ruvia/async_semaphore.h>
#include <ruvia/context.h>
#include <ruvia/model_json.h>
#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/task_group.h>
#include <ruvia/websocket.h>

#include "service/common/http/http.h"
#include "service/common/live/live.port.h"
#include "service/infra/worker/wake.h"
#include "service/middleware/auth.h"
#include "service/middleware/request_context.h"
#include "service/modules/edge_node/debug/events.internal.h"
#include "service/modules/edge_node/edge_node.types.h"

namespace service::edge_node::debug {

inline ruvia::websocket_route_config routeConfig() {
    return {
        .lifecycle_ = {
            .heartbeat_ = { .ping_interval_ = std::chrono::seconds(30), .pong_timeout_ = std::chrono::seconds(15) },
            .close_handshake_timeout_ = std::chrono::seconds(5) },
        .max_message_bytes_ = ruvia::protocol_byte_limit::limited(64U * 1024U)
    };
}

// Retain verified claims, not the bearer credential. Each operation owns its
// check across I/O; reauthentication may replace this identity while it waits.
struct SessionIdentity final {
    const std::string connectionId;
    service::middleware::AccessTokenCheck principal{};
    std::uint64_t revision{};
};

// Event operations borrow the upgraded session only on its accepting Worker.
class EventContext final : public service::middleware::RequestContext {
  public:
    EventContext(ruvia::upgraded_context& connection, SessionIdentity& identity, const Request& request, ruvia::stop_token cancellation, ConnectionResources& resources, std::any& state)
        : RequestContext(connection, {}, std::move(cancellation)), connection(connection), identity(identity), request(request), resources(resources), state(state) {}

    ruvia::upgraded_context& connection;
    SessionIdentity& identity;
    const Request& request;
    ConnectionResources& resources;
    std::any& state;

    // Adds one connection resource's lifetime to this invocation's cancellation.
    // The group lives with this context, which outlives every operation of the
    // invocation that observes `stop`.
    void bindLifetime(const ruvia::stop_source& lifetime) {
        if (lifetimeStop_) {
            throw std::logic_error("edge debug event is already bound to a resource lifetime");
        }
        lifetimeStop_.emplace(std::initializer_list<ruvia::stop_token>{ stop, lifetime.token() });
        stop = lifetimeStop_->token();
    }

  private:
    std::optional<ruvia::stop_group> lifetimeStop_;
};

template <typename Body>
service::common::Result<Body> parseEventBody(EventContext& context) {
    if (!context.connection.worker().is_current()) {
        throw std::logic_error("event invoked outside its accepting worker");
    }
    if (context.stop.stop_requested()) {
        return service::common::err(10002, "操作已取消", 409);
    }
    auto parsed = ruvia::from_json<Body>(context.request.data);
    if (!parsed.has_value()) {
        return service::common::err(10001, "事件参数格式无效", 400);
    }
    return std::move(parsed).value();
}

// Registry invoker of one typed event (member-function form for stateful handlers/tests).
template <typename Handlers, auto Handler, typename Body>
ruvia::task<service::common::Result<EventResult>> invokeEvent(void* handlers, EventContext& context) {
    auto body = parseEventBody<Body>(context);
    if (!body) {
        co_return service::common::err(std::move(body.error()));
    }
    co_return co_await (static_cast<Handlers*>(handlers)->*Handler)(context, *body);
}

// Registry invoker of one typed event (static-function form for stateless services).
template <auto Handler, typename Body>
ruvia::task<service::common::Result<EventResult>> invokeStaticEvent(void*, EventContext& context) {
    auto body = parseEventBody<Body>(context);
    if (!body) {
        co_return service::common::err(std::move(body.error()));
    }
    co_return co_await Handler(context, std::move(*body));
}

} // namespace service::edge_node::debug

namespace service::edge_node {

class DebugService final {
  public:
    static ruvia::task<service::common::Result<debug::EventResult>> authenticateDebugConnection(debug::EventContext& c, const DebugAuthenticationBody& body);
};

// One edge debug WebSocket on its accepting Worker: request
// multiplexing, authorization re-checks, resource cleanup and directed waits
// for the subscription topics its handlers return.
class DebugConnection final {
  public:
    DebugConnection(ruvia::upgraded_context& context, ruvia::websocket& socket, const debug::EventRegistry<debug::EventContext>& registry);

    ruvia::task<void> run();

  private:
    ruvia::task<void> close(ruvia::websocket_close_options options);

    ruvia::task<void> reply(std::string wire, ruvia::stop_token stop = {});

    ruvia::task<void> reject(std::string_view id, std::int64_t code, std::string_view message, ruvia::stop_token stop = {});

    ruvia::task<void> accept(debug::Request request);

    ruvia::task<void> execute(std::shared_ptr<debug::Operation> operation);

    ruvia::task<service::common::Result<void>> closeResource(const std::string& key, debug::ConnectionResource& resource);

    ruvia::task<void> closeResources(std::string_view retainedOwner);

    void nodeChanged(std::string_view ids);

    ruvia::task<void> watchNodeSessions();

    ruvia::task<void> watchResourceAuthorization(
        service::infra::WakeLatch& confirmWake,
        const service::common::LivePort::Watcher& watcher
    );

    ruvia::upgraded_context& context_;
    ruvia::websocket& socket_;
    ruvia::async_semaphore writes_{ 1 };
    service::infra::WakeLatch authWake_;
    service::infra::WakeLatch nodeWake_;
    ruvia::task_group tasks_;
    // Connection and task cancellation for handles derived from context_.
    const ruvia::stop_group stop_;
    const debug::EventRegistry<debug::EventContext>& registry_;
    debug::ConnectionResources resources_;
    debug::SessionIdentity identity_;
    std::unordered_map<std::string, std::shared_ptr<debug::Operation>> operations_;
    std::unordered_set<std::string> seen_;
    bool closing_{};
};

} // namespace service::edge_node
